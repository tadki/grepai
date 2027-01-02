package cli

import (
	"context"
	"hash/fnv"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

// wtEnv carries every external interaction of the watcher so the lifecycle
// state machine is testable without a filesystem, git, Multica or Postgres.
type wtEnv struct {
	statFunc           func(string) (os.FileInfo, error)
	lockHeldFunc       func(taskDir string) (bool, error)
	daemonActiveFunc   func(rootSlash string) bool
	originOfFunc       func(rootSlash string) (string, error)
	allowedOrigins     func() map[string]bool
	hasProjectData     func(rootSlash string) (bool, error)
	sleepFunc          func(ctx context.Context, d time.Duration) error
	nowFunc            func() time.Time
	reconcileFunc      func(ctx context.Context, rootSlash string) error
	recycleFunc        func(ctx context.Context, rootSlash string) error
	candidatesFunc     func() []string
	registryStatesFunc func() (map[string]string, bool)
	touchFunc          func(roots []string) error
	rearmFunc          func(rootSlash string) error
	registryDeleteFunc func(rootSlash string) error
	idleSweepFunc      func(ctx context.Context) error
}

// wtTrackState is the per-worktree bookkeeping: the time the last reconcile
// was dispatched (stamped when a worker slot is taken, not when the task
// completes) drives the active/idle cadence, and missingObserved is the
// first half of the two-step directory-vanished confirmation.
type wtTrackState struct {
	lastReconcileAt time.Time
	missingObserved bool
}

type wtWatcher struct {
	scanRoot          string
	scanInterval      time.Duration
	idleInterval      time.Duration
	confirmInterval   time.Duration
	discoveryRounds   int
	idleSweepInterval time.Duration
	idleTTL           time.Duration
	touchInterval     time.Duration
	env               wtEnv

	// Non-blocking dispatch (§SEE-1808 H1 goal 1): round() never waits for a
	// running reconcile. inflight marks scopes with a task in progress so a
	// scope is never re-entered; sem caps the concurrent tasks and persists
	// across rounds, so remaining due scopes are picked up by the next tick.
	mu            sync.Mutex
	tracked       map[string]*wtTrackState
	seenCount     map[string]int
	inflight      map[string]bool
	sem           chan struct{}
	lastIdleSweep time.Time
	lastTouchAt   time.Time
}

func (w *wtWatcher) isTaskActive(root string) bool {
	if w.env.lockHeldFunc != nil {
		held, err := w.env.lockHeldFunc(taskDirForRoot(root))
		if err == nil && held {
			return true
		}
	}
	if w.env.daemonActiveFunc != nil {
		return w.env.daemonActiveFunc(root)
	}
	return false
}

// registryHasData maps a registry state to the watcher's "does this scope
// hold index data" answer: pending and ready scopes have (or are getting)
// data; recycled and unknown scopes have none. With this answer the discovery
// loop never needs to open a store just to probe (§SEE-1808 R1 HIGH-1).
func registryHasData(states map[string]string, root string) bool {
	state := states[root]
	return state == store.WorktreeStatePending || state == store.WorktreeStateReady
}

// untrackRecycledLocked drops tracked scopes whose registry state is
// recycled — the sweep (or an earlier round) took their data, and only a
// real use brings them back.
func (w *wtWatcher) untrackRecycledLocked(states map[string]string) {
	for root := range w.tracked {
		if states[root] == store.WorktreeStateRecycled {
			delete(w.tracked, root)
			log.Printf("watch-worktrees: %s is recycled, dropping from tracking until reused", root)
		}
	}
}

// round runs one scan cycle over the union of discovered candidates and
// currently tracked roots: it refreshes last-used for active tasks, runs the
// 24-hour idle sweep at its bounded cadence, drops recycled scopes from
// tracking, adopts new worktrees, and dispatches due reconciliations with
// newly discovered and pending scopes first.
func (w *wtWatcher) round(ctx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()

	allowed := w.env.allowedOrigins()
	now := w.env.nowFunc()
	states, statesOK := w.prepareRoundRegistryLocked()
	w.touchActiveLocked(now)
	states = w.idleSweepLocked(ctx, now, states)
	states = w.dropUnadoptablePendingLocked(states, statesOK, allowed)
	due, ok := w.classifyRootsLocked(ctx, states, statesOK, allowed)
	if !ok {
		return
	}
	w.dispatchDueLocked(ctx, due)
}

// wtDueScope is one dispatch candidate for this round (§SEE-1808 H2
// §SPEC-017): priority scopes (a freshly adopted worktree or a pending
// scope) go before regular reconciles; among regular reconciles an active
// worktree (its task is live, the fast cadence) goes before the idle herd's
// steady state, so a fresh edit is never queued behind a whole round of
// idle-scope reconciles (§SEE-1812 H4 §SPEC-032); within the same class the
// scope that has gone longest without a reconcile is dispatched first.
type wtDueScope struct {
	root     string
	priority bool
	active   bool
	since    time.Time
}

// sortDueScopes orders dispatch candidates: priority first, then active
// before idle, then oldest last-reconcile time (zero = never), then root
// path for determinism.
func sortDueScopes(due []wtDueScope) {
	sort.SliceStable(due, func(i, j int) bool {
		if due[i].priority != due[j].priority {
			return due[i].priority
		}
		if due[i].active != due[j].active {
			return due[i].active
		}
		if !due[i].since.Equal(due[j].since) {
			return due[i].since.Before(due[j].since)
		}
		return due[i].root < due[j].root
	})
}

// wtIdleScopePhase returns a deterministic per-scope phase in
// [-half, +half) with half = idleInterval/5. Idle scopes dispatched in the
// same round — or adopted at the same restart instant — get distinct next-due
// moments instead of a synchronized volley one idle interval later
// (§SEE-1812 H4 §SPEC-032). The phase is symmetric around the cadence, so the
// average idle cadence across scopes stays exactly idleInterval and never
// gets denser; the window stays narrow enough that every idle scope is still
// due inside the cadence's usual slack (an elapsed idle interval plus a
// minute is always past the threshold).
func wtIdleScopePhase(root string, idleInterval time.Duration) time.Duration {
	if idleInterval <= 0 {
		return 0
	}
	half := idleInterval / 5
	h := fnv.New64a()
	_, _ = h.Write([]byte(root))
	//nolint:gosec // G115: idleInterval is a validated positive duration, so 2*half is a small non-negative int64.
	return time.Duration(h.Sum64()%uint64(2*half)) - half
}

// prepareRoundRegistryLocked reads the registry states once per round and
// drops recycled scopes from tracking. Registry states drive the data-or-not
// answer, pending-scope rebuild adoption and due-list priority; one read per
// round keeps all three cheap. The bool is false when the registry is
// unavailable and the round must fall back to (capped) store probes.
func (w *wtWatcher) prepareRoundRegistryLocked() (map[string]string, bool) {
	var registryStates map[string]string
	statesOK := false
	if w.env.registryStatesFunc != nil {
		registryStates, statesOK = w.env.registryStatesFunc()
	}
	// A recycled scope is out of the lifecycle until something uses it again
	// (a query flips it to pending, or its task reactivates): drop it from
	// tracking so the reconcile cadence cannot silently rebuild it forever
	// (§SEE-1808 R1 MEDIUM-1a).
	if statesOK {
		w.untrackRecycledLocked(registryStates)
	}
	return registryStates, statesOK
}

// touchActiveLocked refreshes last_used_at for the tracked scopes whose
// owning task is still active ("in use") so the idle sweep can never recycle
// them while their task runs: one set-based statement per window, never one
// per scope per tick. Caller must hold w.mu.
func (w *wtWatcher) touchActiveLocked(now time.Time) {
	if w.env.touchFunc != nil {
		var activeRoots []string
		for root := range w.tracked {
			if w.isTaskActive(root) {
				activeRoots = append(activeRoots, root)
			}
		}
		if len(activeRoots) > 0 && (w.lastTouchAt.IsZero() || now.Sub(w.lastTouchAt) >= w.touchInterval) {
			w.lastTouchAt = now
			if err := w.env.touchFunc(activeRoots); err != nil {
				log.Printf("watch-worktrees: last-used refresh failed: %v", err)
			}
		}
	}
}

// idleSweepLocked runs the 24-hour fallback sweep, bounded to one run per
// sweep window and independent of the discovery tick speed. The sweep may
// have recycled scopes during this very round; the registry is re-read
// afterwards so a due-but-now-recycled scope is untracked and never
// dispatched into a rebuild (§SEE-1808 R2 MEDIUM-4). Returns the states the
// rest of the round reads. Caller must hold w.mu.
func (w *wtWatcher) idleSweepLocked(ctx context.Context, now time.Time, states map[string]string) map[string]string {
	if w.env.idleSweepFunc != nil && (w.lastIdleSweep.IsZero() || now.Sub(w.lastIdleSweep) >= w.idleSweepInterval) {
		w.lastIdleSweep = now
		if err := w.env.idleSweepFunc(ctx); err != nil {
			log.Printf("watch-worktrees: idle sweep failed: %v", err)
		}
		if freshStates, ok := w.env.registryStatesFunc(); ok {
			w.untrackRecycledLocked(freshStates)
			return freshStates
		}
	}
	return states
}

// dropUnadoptablePendingLocked removes query-created pending rows for scopes
// the watcher can never adopt (directory missing, origin not allowed): they
// would make every later query answer "worktree_indexing" forever, so
// dropping them returns those queries to worktree_not_indexed_or_recycled
// (§SEE-1808 R2 LOW-3). Caller must hold w.mu.
func (w *wtWatcher) dropUnadoptablePendingLocked(states map[string]string, statesOK bool, allowed map[string]bool) map[string]string {
	if statesOK && w.env.registryDeleteFunc != nil {
		for root, state := range states {
			if state != store.WorktreeStatePending {
				continue
			}
			drop := false
			if _, err := w.env.statFunc(root); err != nil {
				drop = true
			} else if origin, err := w.env.originOfFunc(root); err != nil || origin == "" || !allowed[origin] {
				drop = true
			}
			if drop {
				if err := w.env.registryDeleteFunc(root); err != nil {
					log.Printf("watch-worktrees: dropping unadoptable registry row for %s failed: %v", root, err)
					continue
				}
				delete(states, root)
				log.Printf("watch-worktrees: dropped unadoptable pending row for %s", root)
			}
		}
	}
	return states
}

// classifyRootsLocked walks the union of discovered candidates and tracked
// roots once: it confirms vanished directories (two-step, with the confirm
// sleep), rejects foreign origins, refreshes per-root reconcile cadence, and
// adopts new worktrees. It returns the due lists — newly discovered and
// pending scopes first; ok is false when the confirm sleep was interrupted
// and the round must abort without dispatching. Caller must hold w.mu.
func (w *wtWatcher) classifyRootsLocked(ctx context.Context, states map[string]string, statesOK bool, allowed map[string]bool) (due []wtDueScope, ok bool) {
	ok = true

	roots := map[string]bool{}
	for _, r := range w.env.candidatesFunc() {
		roots[r] = true
	}
	for r := range w.tracked {
		roots[r] = true
	}
	names := make([]string, 0, len(roots))
	for r := range roots {
		names = append(names, r)
	}
	sort.Strings(names)

	// When the registry is unavailable the watcher falls back to the store
	// probe, capped per round so a broken registry cannot turn the 1s tick
	// into a store-opening storm.
	probesUsed := 0
	probeData := func(root string) bool {
		if statesOK {
			return registryHasData(states, root)
		}
		if probesUsed >= wtMaxDataProbes || w.env.hasProjectData == nil {
			return false
		}
		probesUsed++
		hasData, err := w.env.hasProjectData(root)
		if err != nil {
			log.Printf("watch-worktrees: data probe for %s failed: %v", root, err)
			return false
		}
		return hasData
	}

	for _, root := range names {
		if _, err := w.env.statFunc(root); err != nil {
			ts, tracked := w.tracked[root]
			if !tracked {
				delete(w.seenCount, root)
				continue
			}
			if !ts.missingObserved {
				// First sighting of a vanished directory: only observe, the
				// confirmation (and its sleep) happens on the next round.
				ts.missingObserved = true
				log.Printf("watch-worktrees: %s missing, awaiting confirmation", root)
				continue
			}
			if err := w.env.sleepFunc(ctx, w.confirmInterval); err != nil {
				return nil, false
			}
			now := w.env.nowFunc()
			if _, err := w.env.statFunc(root); err == nil {
				ts.missingObserved = false
				ts.lastReconcileAt = now
				log.Printf("watch-worktrees: %s restored, keeping its index", root)
				continue
			}
			if err := w.env.recycleFunc(ctx, root); err != nil {
				log.Printf("watch-worktrees: recycle %s failed: %v", root, err)
				continue
			}
			log.Printf("watch-worktrees: recycled index for vanished %s", root)
			delete(w.tracked, root)
			delete(w.seenCount, root)
			continue
		}

		origin, err := w.env.originOfFunc(root)
		if err != nil || origin == "" || !allowed[origin] {
			// Only workspace-registered origins may ever be indexed; foreign
			// directories are ignored even while their task lock is held.
			delete(w.seenCount, root)
			continue
		}

		active := w.isTaskActive(root)
		now := w.env.nowFunc()
		if ts, tracked := w.tracked[root]; tracked {
			ts.missingObserved = false
			interval := w.idleInterval
			if active {
				interval = w.scanInterval
			} else {
				// Idle scopes carry a deterministic per-scope phase so a batch
				// stamped at one instant does not come due together one idle
				// interval later (§SEE-1812 H4 §SPEC-032); the phase is
				// symmetric, so the average idle cadence stays idleInterval.
				interval += wtIdleScopePhase(root, w.idleInterval)
			}
			if ts.lastReconcileAt.IsZero() || now.Sub(ts.lastReconcileAt) >= interval {
				// Due — but do NOT stamp lastReconcileAt here: the stamp
				// happens only when the scope actually gets a worker slot
				// (§SEE-1808 H2 §SPEC-017). A due scope that misses this
				// round's slots stays due for the very next tick.
				due = append(due, wtDueScope{
					root:     root,
					priority: states[root] == store.WorktreeStatePending,
					active:   active,
					since:    ts.lastReconcileAt,
				})
			}
			continue
		}

		if !active {
			// Restart rebuild semantics: an untracked, inactive directory is
			// adopted when the registry says it holds data (pending/ready) or
			// when its state is pending (a recycled-then-queried scope whose
			// rebuild was requested by the query side); history directories
			// without either are never indexed. No store probe while the
			// registry answers.
			hasData := probeData(root)
			if !hasData {
				delete(w.seenCount, root)
				continue
			}
			// lastReconcileAt stays zero until the dispatch actually happens,
			// keeping an un-served admission due on every tick (§SPEC-017).
			w.tracked[root] = &wtTrackState{}
			log.Printf("watch-worktrees: adopted existing index for %s (idle, state: %s)", root, states[root])
			if states[root] == store.WorktreeStatePending {
				// The rebuild was already requested — run it this round.
				due = append(due, wtDueScope{root: root, priority: true})
			}
			continue
		}

		// Active but untracked: debounce fresh checkouts for discoveryRounds
		// sightings so a half-written directory is never indexed.
		w.seenCount[root]++
		if w.seenCount[root] < w.discoveryRounds {
			continue
		}
		// A recycled scope whose task reactivated is re-armed at this adoption
		// point — one of only two re-arm triggers (the other is the query
		// path). Re-arm counts as a use, so the rebuild cannot be re-recycled
		// mid-flight (§SEE-1808 R2 MEDIUM-4).
		if statesOK && states[root] == store.WorktreeStateRecycled && w.env.rearmFunc != nil {
			if err := w.env.rearmFunc(root); err != nil {
				log.Printf("watch-worktrees: re-arm for %s failed: %v", root, err)
				continue
			}
			states[root] = store.WorktreeStatePending
			log.Printf("watch-worktrees: re-armed %s (task reactivated)", root)
		}
		// Adopted with a zero lastReconcileAt: due until a worker slot
		// actually dispatches it (§SPEC-017).
		w.tracked[root] = &wtTrackState{}
		log.Printf("watch-worktrees: adopted %s (active, state: %s)", root, states[root])
		due = append(due, wtDueScope{root: root, priority: true})
	}
	return due, ok
}

// dispatchDueLocked dispatches the due scopes without waiting: each task
// takes one of the wtMaxConcurrent persistent worker slots (acquired
// non-blocking — when none are free, remaining due scopes stay due and are
// picked up by the next tick) and marks its scope inflight so the same scope
// is never re-entered. Slotted tasks released the marker on every exit path,
// panics included, and the discovery loop keeps ticking while embeds run
// (§SEE-1808 H1 goal 1). Caller must hold w.mu.
func (w *wtWatcher) dispatchDueLocked(ctx context.Context, due []wtDueScope) {
	// Priority scopes first, oldest-last-reconcile first within a priority
	// (§SPEC-017): a due scope that misses the slots keeps its un-stamped
	// lastReconcileAt and is picked up by the next tick.
	sortDueScopes(due)
	for _, d := range due {
		if w.inflight[d.root] {
			continue
		}
		select {
		case w.sem <- struct{}{}:
		default:
			// All worker slots are busy; the rest of the due list stays due
			// for the next tick instead of queueing behind long embeds.
			return
		}
		w.inflight[d.root] = true
		// Stamp only what was actually dispatched — never at classify time
		// (§SPEC-017).
		if ts, ok := w.tracked[d.root]; ok {
			ts.lastReconcileAt = w.env.nowFunc()
		}
		go func(r string) {
			defer func() {
				if p := recover(); p != nil {
					log.Printf("watch-worktrees: reconcile %s panicked: %v", r, p)
				}
				w.mu.Lock()
				delete(w.inflight, r)
				w.mu.Unlock()
				<-w.sem
			}()
			if err := w.env.reconcileFunc(ctx, r); err != nil {
				log.Printf("watch-worktrees: reconcile %s failed: %v", r, err)
			}
		}(d.root)
	}
}

// rebuildTracked reconstructs the tracked set after a process restart: every
// discovered directory that still exists and is either active or holds index
// data per the registry (capped store probes only when the registry is
// unavailable) is adopted without triggering scans.
func (w *wtWatcher) rebuildTracked(ctx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()

	allowed := w.env.allowedOrigins()
	now := w.env.nowFunc()
	var registryStates map[string]string
	statesOK := false
	if w.env.registryStatesFunc != nil {
		registryStates, statesOK = w.env.registryStatesFunc()
	}
	probesUsed := 0
	for _, root := range w.env.candidatesFunc() {
		if _, err := w.env.statFunc(root); err != nil {
			continue
		}
		origin, err := w.env.originOfFunc(root)
		if err != nil || origin == "" || !allowed[origin] {
			continue
		}
		active := w.isTaskActive(root)
		var hasData bool
		if statesOK {
			hasData = registryHasData(registryStates, root)
		} else if w.env.hasProjectData != nil && probesUsed < wtMaxDataProbes {
			probesUsed++
			hasData, err = w.env.hasProjectData(root)
			if err != nil {
				log.Printf("watch-worktrees: data probe for %s failed: %v", root, err)
				continue
			}
		}
		if !active && !hasData {
			continue
		}
		// Same re-arm trigger as round(): a recycled scope whose task is
		// active again comes back to life here, not inside reconcile.
		if statesOK && registryStates[root] == store.WorktreeStateRecycled && w.env.rearmFunc != nil {
			if err := w.env.rearmFunc(root); err != nil {
				log.Printf("watch-worktrees: re-arm for %s failed: %v", root, err)
				continue
			}
		}
		w.tracked[root] = &wtTrackState{lastReconcileAt: now}
		log.Printf("watch-worktrees: rebuilt tracking for %s (active: %v, data: %v)", root, active, hasData)
	}
}

func (w *wtWatcher) trackedRoots() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]string, 0, len(w.tracked))
	for r := range w.tracked {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

// discoverWorktreeRoots walks the scan root (depth-limited) and returns every
// first-level subdirectory of any directory named workdir, which matches both
// the single-layer */workdir/* and two-layer */*/workdir/* Multica layouts.
func discoverWorktreeRoots(scanRoot string) []string {
	roots := []string{}
	cleaned := filepath.Clean(scanRoot)
	walkErr := filepath.WalkDir(cleaned, func(path string, d os.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(cleaned, path)
		if err == nil && rel != "." && strings.Count(filepath.ToSlash(rel), "/") >= 3 {
			return filepath.SkipDir
		}
		if d.Name() != "workdir" {
			return nil
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			log.Printf("watch-worktrees: cannot read %s: %v", path, err)
			return filepath.SkipDir
		}
		for _, entry := range entries {
			if entry.IsDir() {
				roots = append(roots, filepath.ToSlash(filepath.Clean(filepath.Join(path, entry.Name()))))
			}
		}
		return filepath.SkipDir
	})
	if walkErr != nil {
		log.Printf("watch-worktrees: scan-root walk failed: %v", walkErr)
	}
	sort.Strings(roots)
	return roots
}
