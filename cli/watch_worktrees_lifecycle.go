package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/indexer"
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

// wtTrackState is the per-worktree bookkeeping: the last completed reconcile
// time drives the active/idle cadence, and missingObserved is the first half
// of the two-step directory-vanished confirmation.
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

	mu            sync.Mutex
	tracked       map[string]*wtTrackState
	seenCount     map[string]int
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

// taskDirForRoot derives <...>/<task-dir> from <...>/<task-dir>/workdir/<repo>;
// the Multica .task_lock and .task_owner live in that task directory.
func taskDirForRoot(rootSlash string) string {
	idx := strings.LastIndex(rootSlash, "/")
	if idx <= 0 {
		return rootSlash
	}
	second := strings.LastIndex(rootSlash[:idx], "/")
	if second < 0 {
		return rootSlash
	}
	return rootSlash[:second]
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

	// Registry states drive the data-or-not answer, pending-scope rebuild
	// adoption and due-list priority; one read per round keeps all three
	// cheap. When the registry is unavailable the watcher falls back to the
	// store probe, capped per round so a broken registry cannot turn the 1s
	// tick into a store-opening storm.
	var registryStates map[string]string
	statesOK := false
	if w.env.registryStatesFunc != nil {
		registryStates, statesOK = w.env.registryStatesFunc()
	}
	probesUsed := 0
	probeData := func(root string) bool {
		if statesOK {
			return registryHasData(registryStates, root)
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

	// A recycled scope is out of the lifecycle until something uses it again
	// (a query flips it to pending, or its task reactivates): drop it from
	// tracking so the reconcile cadence cannot silently rebuild it forever
	// (§SEE-1808 R1 MEDIUM-1a).
	if statesOK {
		w.untrackRecycledLocked(registryStates)
	}

	// A worktree whose owning task is still active is "in use": refresh its
	// last_used_at so the idle sweep can never recycle it while its task
	// runs. One set-based statement per window, never one per scope per tick.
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

	// Idle sweep: bounded to one run per sweep window, independent of the
	// discovery tick speed.
	if w.env.idleSweepFunc != nil && (w.lastIdleSweep.IsZero() || now.Sub(w.lastIdleSweep) >= w.idleSweepInterval) {
		w.lastIdleSweep = now
		if err := w.env.idleSweepFunc(ctx); err != nil {
			log.Printf("watch-worktrees: idle sweep failed: %v", err)
		}
		// The sweep may have recycled scopes during this very round; re-read
		// the registry so a due-but-now-recycled scope is untracked and never
		// dispatched into a rebuild (§SEE-1808 R2 MEDIUM-4).
		if freshStates, ok := w.env.registryStatesFunc(); ok {
			registryStates = freshStates
			w.untrackRecycledLocked(registryStates)
		}
	}

	// Query-created pending rows for scopes the watcher can never adopt
	// (directory missing, origin not allowed) would make every later query
	// answer "worktree_indexing" forever — drop them so those queries return
	// to worktree_not_indexed_or_recycled (§SEE-1808 R2 LOW-3).
	if statesOK && w.env.registryDeleteFunc != nil {
		for root, state := range registryStates {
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
				delete(registryStates, root)
				log.Printf("watch-worktrees: dropped unadoptable pending row for %s", root)
			}
		}
	}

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

	var duePriority, dueRest []string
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
				return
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
			}
			if ts.lastReconcileAt.IsZero() || now.Sub(ts.lastReconcileAt) >= interval {
				ts.lastReconcileAt = now
				if registryStates[root] == store.WorktreeStatePending {
					duePriority = append(duePriority, root)
				} else {
					dueRest = append(dueRest, root)
				}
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
			w.tracked[root] = &wtTrackState{lastReconcileAt: now}
			log.Printf("watch-worktrees: adopted existing index for %s (idle, state: %s)", root, registryStates[root])
			if registryStates[root] == store.WorktreeStatePending {
				// The rebuild was already requested — run it this round.
				duePriority = append(duePriority, root)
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
		if statesOK && registryStates[root] == store.WorktreeStateRecycled && w.env.rearmFunc != nil {
			if err := w.env.rearmFunc(root); err != nil {
				log.Printf("watch-worktrees: re-arm for %s failed: %v", root, err)
				continue
			}
			registryStates[root] = store.WorktreeStatePending
			log.Printf("watch-worktrees: re-armed %s (task reactivated)", root)
		}
		// The adoption round runs the first scan itself; stamping
		// lastReconcileAt now keeps the active/idle cadence correct after it.
		w.tracked[root] = &wtTrackState{lastReconcileAt: now}
		log.Printf("watch-worktrees: adopted %s (active, state: %s)", root, registryStates[root])
		duePriority = append(duePriority, root)
	}

	// Global scan concurrency cap; rounds are sequential so each worktree is
	// reconciled by at most one goroutine at a time. Priority scopes (new
	// discoveries and pending builds) take the first dispatch slots so a
	// fresh worktree never queues behind steady-state reconciliations.
	due := append(append([]string(nil), duePriority...), dueRest...)
	sem := make(chan struct{}, wtMaxConcurrent)
	var wg sync.WaitGroup
	for _, root := range due {
		wg.Add(1)
		sem <- struct{}{}
		go func(r string) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := w.env.reconcileFunc(ctx, r); err != nil {
				log.Printf("watch-worktrees: reconcile %s failed: %v", r, err)
			}
		}(root)
	}
	wg.Wait()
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

func (w *wtWatcher) isTracked(root string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.tracked[root]
	return ok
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

// normalizeGitOrigin collapses https/ssh/scp spellings of the same repository
// into one lowercase comparable key, so an https worktree still matches an
// ssh main checkout. Non-URL local paths are returned trimmed and case-saved.
func normalizeGitOrigin(raw string) string {
	trimmed := strings.TrimSpace(raw)
	trimmed = strings.TrimSuffix(trimmed, "/")
	trimmed = strings.TrimSuffix(strings.TrimSuffix(trimmed, ".git"), "/")
	if trimmed == "" {
		return ""
	}
	if strings.Contains(trimmed, "://") {
		u, err := url.Parse(trimmed)
		if err != nil || u.Host == "" {
			return strings.ToLower(trimmed)
		}
		return strings.ToLower(u.Host) + "/" + strings.Trim(strings.TrimSuffix(u.Path, ".git"), "/")
	}
	if at := strings.Index(trimmed, "@"); at >= 0 && strings.Contains(trimmed, ":") {
		rest := trimmed[at+1:]
		if colon := strings.Index(rest, ":"); colon >= 0 {
			rest = rest[:colon] + "/" + rest[colon+1:]
		}
		return strings.ToLower(rest)
	}
	if colon := strings.Index(trimmed, ":"); colon > 0 {
		host := strings.ToLower(trimmed[:colon])
		path := strings.Trim(strings.TrimSuffix(trimmed[colon+1:], ".git"), "/")
		if path != "" {
			return host + "/" + path
		}
	}
	return trimmed
}

func wtGitRemoteURL(path string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "git", "-C", path, "remote", "get-url", "origin").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// wtOriginResolver resolves worktree origins against the workspace's
// registered projects with a 10 minute refresh window.
type wtOriginResolver struct {
	ws      *config.Workspace
	mu      sync.Mutex
	cache   map[string]string
	allowed map[string]bool
	fetched time.Time
}

func newWTOriginResolver(ws *config.Workspace) *wtOriginResolver {
	return &wtOriginResolver{ws: ws, cache: map[string]string{}}
}

func (o *wtOriginResolver) refreshLocked(now time.Time) {
	if o.allowed != nil && now.Sub(o.fetched) < 10*time.Minute {
		return
	}
	allowed := map[string]bool{}
	for _, p := range o.ws.Projects {
		if norm := normalizeGitOrigin(wtGitRemoteURL(p.Path)); norm != "" {
			allowed[norm] = true
		}
	}
	o.allowed = allowed
	o.fetched = now
}

func (o *wtOriginResolver) originOf(rootSlash string) (string, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.refreshLocked(time.Now())
	if v, ok := o.cache[rootSlash]; ok {
		return v, nil
	}
	norm := normalizeGitOrigin(wtGitRemoteURL(filepath.FromSlash(rootSlash)))
	o.cache[rootSlash] = norm
	return norm, nil
}

func (o *wtOriginResolver) allowedOrigins() map[string]bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.refreshLocked(time.Now())
	out := make(map[string]bool, len(o.allowed))
	for k, v := range o.allowed {
		out[k] = v
	}
	return out
}

func (o *wtOriginResolver) baselineProjectPath(rootSlash string) string {
	if p := o.baselineProjectEntry(rootSlash); p != nil {
		return p.Path
	}
	return ""
}

// baselineProjectEntry returns the workspace project whose git origin matches
// the worktree's origin — its Name provides the baseline file_path prefix
// (Seed/<Name>/...) the SQL seed matches against.
func (o *wtOriginResolver) baselineProjectEntry(rootSlash string) *config.ProjectEntry {
	norm, err := o.originOf(rootSlash)
	if err != nil || norm == "" {
		return nil
	}
	for i := range o.ws.Projects {
		if normalizeGitOrigin(wtGitRemoteURL(o.ws.Projects[i].Path)) == norm {
			return &o.ws.Projects[i]
		}
	}
	return nil
}

// wtDaemonChecker answers "is the owning Multica task still active" by
// matching <task-dir>/.task_owner's task_id against the daemon's active task
// list, refreshing that list at most every 10 seconds.
type wtDaemonChecker struct {
	mu      sync.Mutex
	taskIDs []string
	fetched time.Time
}

func (d *wtDaemonChecker) isActive(rootSlash string) bool {
	taskID := wtTaskOwnerID(taskDirForRoot(rootSlash))
	if taskID == "" {
		return false
	}
	for _, id := range d.snapshot() {
		if id == taskID {
			return true
		}
	}
	return false
}

func (d *wtDaemonChecker) snapshot() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.taskIDs != nil && time.Since(d.fetched) < 10*time.Second {
		return d.taskListLocked()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "multica", "daemon", "status", "--output", "json").Output()
	if err != nil {
		log.Printf("watch-worktrees: multica daemon status unavailable: %v", err)
		d.taskIDs = nil
		d.fetched = time.Now()
		return d.taskListLocked()
	}
	var status struct {
		ActiveTasks []struct {
			TaskID string `json:"task_id"`
		} `json:"active_tasks"`
	}
	if err := json.Unmarshal(out, &status); err != nil {
		log.Printf("watch-worktrees: cannot parse daemon status: %v", err)
		d.taskIDs = nil
		d.fetched = time.Now()
		return d.taskListLocked()
	}
	ids := make([]string, 0, len(status.ActiveTasks))
	for _, t := range status.ActiveTasks {
		ids = append(ids, t.TaskID)
	}
	d.taskIDs = ids
	d.fetched = time.Now()
	return ids
}

func (d *wtDaemonChecker) taskListLocked() []string {
	return append([]string(nil), d.taskIDs...)
}

func wtTaskOwnerID(taskDir string) string {
	if taskDir == "" {
		return ""
	}
	data, err := os.ReadFile(filepath.Join(taskDir, ".task_owner"))
	if err != nil {
		return ""
	}
	var owner struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(data, &owner); err != nil {
		return ""
	}
	return owner.TaskID
}

// wtIndexRunner holds the production reconcile/recycle implementations.
type wtIndexRunner struct {
	ws      *config.Workspace
	origins *wtOriginResolver
	idleTTL time.Duration

	mu          sync.Mutex
	registry    *store.WorktreeRegistry
	registryErr error
}

// registryAccessor lazily opens one shared registry connection so the
// per-second discovery tick, the touch refreshes and the sweep do not churn
// connection pools.
func (r *wtIndexRunner) registryAccessor() (*store.WorktreeRegistry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.registry != nil || r.registryErr != nil {
		return r.registry, r.registryErr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	reg, err := store.NewWorktreeRegistry(ctx, r.ws.Store.Postgres.DSN)
	if err != nil {
		r.registryErr = err
		return nil, err
	}
	r.registry = reg
	return reg, nil
}

// registryStates answers the round loop's pending-detection, data-or-not and
// dispatch priority questions from the small registry table. The bool is
// false when the registry cannot be read at all — the watcher may then fall
// back to (capped) store probes.
func (r *wtIndexRunner) registryStates() (map[string]string, bool) {
	reg, err := r.registryAccessor()
	if err != nil {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	states, err := reg.States(ctx)
	if err != nil {
		log.Printf("watch-worktrees: registry states query failed: %v", err)
		return nil, false
	}
	return states, true
}

// touch refreshes last_used_at for the set of scopes whose owning task is
// still active (the watcher-side "use" signal) in one statement.
func (r *wtIndexRunner) touch(roots []string) error {
	reg, err := r.registryAccessor()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return reg.TouchAll(ctx, roots, time.Now())
}

// rearm re-arms a recycled scope at the task-reactivation adoption point.
func (r *wtIndexRunner) rearm(rootSlash string) error {
	reg, err := r.registryAccessor()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return reg.Rearm(ctx, rootSlash, time.Now())
}

// registryDelete removes a registry row the watcher can never adopt.
func (r *wtIndexRunner) registryDelete(rootSlash string) error {
	reg, err := r.registryAccessor()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return reg.Delete(ctx, rootSlash)
}

// idleSweep implements the 24-hour fallback: every registry scope whose last
// use (query or active task) is older than idleTTL gets its data recycled
// and its registry row flipped to recycled, regardless of whether the
// directory still exists.
func (r *wtIndexRunner) idleSweep(ctx context.Context) error {
	reg, err := r.registryAccessor()
	if err != nil {
		return fmt.Errorf("failed to open registry for idle sweep: %w", err)
	}
	now := time.Now()
	expiry := now.Add(-r.idleTTL)
	ids, err := reg.IdleProjects(ctx, r.idleTTL, now)
	if err != nil {
		return fmt.Errorf("failed to list idle worktrees: %w", err)
	}
	for _, id := range ids {
		inner, err := r.openWorktreeStore(ctx, id)
		if err != nil {
			return err
		}
		err = inner.RecycleIdleProject(ctx, id, expiry, now)
		_ = inner.Close()
		if err != nil {
			return fmt.Errorf("failed to recycle idle worktree %s: %w", id, err)
		}
		log.Printf("watch-worktrees: recycled idle worktree %s (unused for %s)", id, r.idleTTL)
	}
	return nil
}

func (r *wtIndexRunner) openWorktreeStore(ctx context.Context, rootSlash string) (*store.WorktreePostgresStore, error) {
	inner, err := store.NewWorktreePostgresStore(ctx, r.ws.Store.Postgres.DSN, rootSlash,
		r.ws.Embedder.GetDimensions(), r.ws.Embedder.CacheNamespace())
	if err != nil {
		return nil, fmt.Errorf("failed to open worktree store for %s: %w", rootSlash, err)
	}
	return inner, nil
}

func (r *wtIndexRunner) buildChunkerScanner(rootSlash string) (*indexer.Chunker, *indexer.Scanner, error) {
	// Chunking and ignore rules come from the baseline main checkout's
	// .grepai/config.yaml so a worktree indexes with the same face as the
	// project it mirrors; store/embedder always stay on workspace config.
	rootPath := filepath.FromSlash(rootSlash)
	cfg := config.DefaultConfig()
	if baseline := r.origins.baselineProjectPath(rootSlash); baseline != "" && config.Exists(baseline) {
		loaded, err := config.Load(baseline)
		if err != nil {
			return nil, nil, fmt.Errorf("baseline config %s: %w", baseline, err)
		}
		cfg = loaded
	}
	ignore, err := indexer.NewIgnoreMatcher(rootPath, cfg.Ignore, cfg.ExternalGitignore, cfg.Security.Allow)
	if err != nil {
		return nil, nil, fmt.Errorf("ignore matcher for %s: %w", rootPath, err)
	}
	scanner := indexer.NewScanner(rootPath, ignore).
		WithCustomExtensions(r.ws.Chunking.CustomExtensions).
		WithCustomExtensions(cfg.Chunking.CustomExtensions)
	chunker := indexer.NewChunker(cfg.Chunking.Size, cfg.Chunking.Overlap)
	return chunker, scanner, nil
}

func (r *wtIndexRunner) reconcile(ctx context.Context, rootSlash string) error {
	inner, err := r.openWorktreeStore(ctx, rootSlash)
	if err != nil {
		return err
	}
	defer func() { _ = inner.Close() }()

	emb, err := embedder.NewFromWorkspaceConfig(r.ws)
	if err != nil {
		return fmt.Errorf("failed to create embedder: %w", err)
	}
	defer func() { _ = emb.Close() }()

	chunker, scanner, err := r.buildChunkerScanner(rootSlash)
	if err != nil {
		return err
	}

	wtStore := newWorktreePrefixStore(inner, rootSlash, "workspace:"+r.ws.Name)
	registry := inner.Registry()
	now := time.Now()

	// Lifecycle bookkeeping: first contact registers the scope as pending.
	// A reconcile is deliberately NOT a "use": refreshing last_used_at here
	// would keep every directory-backed scope forever young and the 24-hour
	// idle sweep would never fire (§SEE-1808 R2 HIGH-2). Re-arm is not this
	// function's job either — a recycled scope that comes due is skipped;
	// re-arm happens only at its two real triggers, the query path and the
	// task-reactivation adoption (§SEE-1808 R2 MEDIUM-4).
	switch state, stateErr := registry.State(ctx, rootSlash); {
	case stateErr != nil:
		return fmt.Errorf("failed to read registry state for %s: %w", rootSlash, stateErr)
	case state == "":
		if err := registry.EnsureEntry(ctx, rootSlash, now); err != nil {
			return fmt.Errorf("failed to register worktree %s: %w", rootSlash, err)
		}
	case state == store.WorktreeStateRecycled:
		log.Printf("watch-worktrees: %s is recycled, skipping reconcile until reused", rootSlash)
		return nil
	}

	// Seed from the baseline before the first reconcile: an INSERT..SELECT
	// inside Postgres copies the vectors verbatim (no network, no embedder),
	// and the seeded document hashes make the indexer skip every unchanged
	// file. The seeded marker keeps this a one-time cost per worktree.
	if seeded, err := wtStore.GetDocument(ctx, wtSeededMarkerRel); err != nil {
		return fmt.Errorf("failed to check seed marker for %s: %w", rootSlash, err)
	} else if seeded == nil {
		if entry := r.origins.baselineProjectEntry(rootSlash); entry != nil {
			prefix := r.ws.Name + "/" + entry.Name + "/"
			chunkN, docN, seedErr := inner.SeedFromBaseline(ctx, "workspace:"+r.ws.Name, prefix)
			if seedErr != nil {
				return fmt.Errorf("failed to seed %s from baseline: %w", rootSlash, seedErr)
			}
			log.Printf("watch-worktrees: seeded %s from baseline prefix %s (%d chunks, %d docs)", rootSlash, prefix, chunkN, docN)
			marker := store.Document{
				Path:     wtSeededMarkerRel,
				Hash:     wtSeededMarkerHash,
				ModTime:  time.Now(),
				ChunkIDs: []string{},
			}
			if err := wtStore.SaveDocument(ctx, marker); err != nil {
				return fmt.Errorf("failed to write seed marker for %s: %w", rootSlash, err)
			}
		} else {
			log.Printf("watch-worktrees: no baseline project matches %s origin, skipping seed", rootSlash)
		}
	}

	ready, err := reconcileWorktreeIndex(ctx, wtStore, filepath.FromSlash(rootSlash), emb, chunker, scanner)
	if err != nil {
		return err
	}
	if ready {
		if err := registry.SetState(ctx, rootSlash, store.WorktreeStateReady, time.Now()); err != nil {
			return fmt.Errorf("failed to mark worktree %s ready: %w", rootSlash, err)
		}
	}
	log.Printf("watch-worktrees: reconciled %s (ready: %v)", rootSlash, ready)
	return nil
}

func (r *wtIndexRunner) recycle(ctx context.Context, rootSlash string) error {
	inner, err := r.openWorktreeStore(ctx, rootSlash)
	if err != nil {
		return err
	}
	defer func() { _ = inner.Close() }()
	if err := inner.DeleteProjectData(ctx, rootSlash); err != nil {
		return fmt.Errorf("failed to recycle %s: %w", rootSlash, err)
	}
	return nil
}

// validatePruneScanRoot normalizes --prune-all's scan root and refuses
// oversized values: pruning deletes every project row beneath the root, so an
// empty, relative or root path must fail loud instead of wiping the store.
func validatePruneScanRoot(root string) (string, error) {
	trimmed := strings.TrimSpace(root)
	if trimmed == "" {
		return "", fmt.Errorf("--scan-root must not be empty for --prune-all")
	}
	if !filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("--scan-root %q must be an absolute path", trimmed)
	}
	cleaned := filepath.Clean(trimmed)
	if filepath.ToSlash(cleaned) == "/" {
		return "", fmt.Errorf("refusing --scan-root %q: pruning from the filesystem root is not allowed", cleaned)
	}
	return filepath.ToSlash(cleaned), nil
}

// pruneAllWorktreeData deletes every non-workspace project's rows in the
// dedicated worktree tables (chunks, documents and the registry row) whose
// project id lies strictly inside the scan root. It connects with pgx
// directly and never creates the dimension-carrying chunk table: on a
// database where the worktree tables don't exist there is nothing to prune.
func pruneAllWorktreeData(ctx context.Context, dsn string, scanRoot string) (int, error) {
	scanRootSlash, err := validatePruneScanRoot(scanRoot)
	if err != nil {
		return 0, err
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return 0, fmt.Errorf("failed to connect for prune: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	var chunksTable, docsTable, regTable string
	if err := conn.QueryRow(ctx,
		`SELECT COALESCE(to_regclass('public.grepai_worktree_chunks')::text, ''),
		        COALESCE(to_regclass('public.grepai_worktree_documents')::text, ''),
		        COALESCE(to_regclass('public.grepai_worktree_registry')::text, '')`,
	).Scan(&chunksTable, &docsTable, &regTable); err != nil {
		return 0, fmt.Errorf("failed to check worktree tables for prune: %w", err)
	}
	if chunksTable == "" && docsTable == "" {
		return 0, nil
	}

	rows, err := conn.Query(ctx,
		`SELECT DISTINCT project_id FROM grepai_worktree_chunks
		 UNION
		 SELECT DISTINCT project_id FROM grepai_worktree_documents`)
	if err != nil {
		return 0, fmt.Errorf("failed to enumerate projects for prune: %w", err)
	}
	var candidates []string
	for rows.Next() {
		var pid string
		if err := rows.Scan(&pid); err != nil {
			rows.Close()
			return 0, fmt.Errorf("failed to scan project id: %w", err)
		}
		if pid == "" || strings.HasPrefix(pid, "workspace:") {
			continue
		}
		if strings.HasPrefix(pid, scanRootSlash+"/") {
			candidates = append(candidates, pid)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("failed to enumerate projects for prune: %w", err)
	}

	removed := 0
	for _, pid := range candidates {
		if err := pruneOneWorktreeProject(ctx, conn, pid, regTable != ""); err != nil {
			return removed, err
		}
		log.Printf("watch-worktrees: pruned project %s", pid)
		removed++
	}
	return removed, nil
}

// pruneOneWorktreeProject commits one project's prune inside its own scope.
// The three deletes share one transaction per project: a partial prune
// (data gone, registry row left) would leave the lifecycle state machine
// claiming a scope whose index rows are already deleted.
func pruneOneWorktreeProject(ctx context.Context, conn *pgx.Conn, pid string, hasRegistry bool) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin prune transaction for %q: %w", pid, err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	if _, err := tx.Exec(ctx, `DELETE FROM grepai_worktree_chunks WHERE project_id = $1`, pid); err != nil {
		return fmt.Errorf("failed to prune chunks for %q: %w", pid, err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM grepai_worktree_documents WHERE project_id = $1`, pid); err != nil {
		return fmt.Errorf("failed to prune documents for %q: %w", pid, err)
	}
	if hasRegistry {
		if _, err := tx.Exec(ctx, `DELETE FROM grepai_worktree_registry WHERE project_id = $1`, pid); err != nil {
			return fmt.Errorf("failed to prune registry row for %q: %w", pid, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit prune for %q: %w", pid, err)
	}
	return nil
}
