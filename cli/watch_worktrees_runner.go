package cli

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
)

// wtIndexRunner holds the production reconcile/recycle implementations.
type wtIndexRunner struct {
	ws      *config.Workspace
	origins *wtOriginResolver
	idleTTL time.Duration

	mu          sync.Mutex
	registry    *store.WorktreeRegistry
	registryErr error

	// Dedicated catch-up executor (§SEE-1808 H1 goal 2): after a seed-fast
	// ready, the diff catch-up runs here — the per-file pass in
	// catchUpWorktreeIndex, not an IndexAll — with concurrency 1, separate
	// from the watcher's regular reconcile slots, so a long delta embed never
	// starves fresh worktrees of reconcile capacity. scopeBusy mutually
	// excludes catch-up and regular reconcile on the same scope.
	catchupOnce   sync.Once
	catchupCh     chan string
	catchupDone   chan string // one signal per finished catch-up (test observability)
	scopeBusyMu   sync.Mutex
	scopeBusy     map[string]bool
	catchupQueued map[string]bool

	// Cross-pass zero-chunk memory per scope (path -> content hash).
	// IndexFile writes no document when a file yields zero chunks, so the
	// document summary alone cannot tell a later pass that the file was
	// already seen; this memory prevents re-queueing unchanged content.
	// Only the pass holding the scope touches its inner map.
	zeroChunkMu sync.Mutex
	zeroChunk   map[string]map[string]string

	// Bounded regular pass knobs (§SEE-1808 H2 §SPEC-018/§SPEC-026): a regular
	// worker slot only indexes fresh edits (at or after the scope's freshness
	// watermark) up to regularPassMaxFiles files / regularPassMaxDuration of
	// wall time, and hands everything else to the catch-up executor. Zero
	// falls back to the defaults (tests set small values for determinism).
	regularPassMaxFiles    int
	regularPassMaxDuration time.Duration

	// Freshness watermarks (§SEE-1808 H2 §SPEC-026/§SPEC-027): per scope, the
	// start time of the most recent regular pass AND the moment its seed
	// completed — the freshness boundary is the LATER of the two (with a
	// small slack), so a checkout's pre-seed diff files are never "fresh".
	// processEpoch is the watcher's start time (set by newWTWatcher): on
	// first contact after a restart it seeds the boundary, keeping an edit
	// made after the restart fresh.
	watermarkMu  sync.Mutex
	watermarks   map[string]time.Time
	seedDoneMu   sync.Mutex
	seedDone     map[string]time.Time
	processEpoch time.Time

	// inlineFileTimeout caps a single inline embed in the regular slot
	// (§SPEC-028); zero falls back to wtInlineFileTimeout.
	inlineFileTimeout time.Duration
}

// errScopeTaskBusy is returned by recycle when an index task currently holds
// the scope: the recycle is deferred to a later round (§SPEC-020).
var errScopeTaskBusy = errors.New("scope index task in flight; recycle deferred")

const (
	// wtDefaultRegularPassFiles / wtDefaultRegularPassDuration bound the work
	// a regular reconcile slot may do before handing the backlog to catch-up.
	// The wall-clock cap stays small (§SPEC-026): a regular slot must never be
	// occupied long enough to starve a fresh worktree's seed.
	wtDefaultRegularPassFiles    = 8
	wtDefaultRegularPassDuration = 5 * time.Second
	// wtFreshEditSlack widens the freshness watermark against scheduling
	// skew; kept small (§SPEC-027: at most 2 seconds) so a checkout's
	// pre-seed diff files are never mistaken for fresh edits.
	wtFreshEditSlack = 2 * time.Second
	// wtInlineFileTimeout caps a single inline embed in the regular slot
	// (§SPEC-028): a hung embed must not hold the slot until the Ollama
	// client's 60s timeout; the timed-out file is handed to catch-up.
	wtInlineFileTimeout = 5 * time.Second
)

// inlineFileBudget returns the per-inline-embed timeout.
func (r *wtIndexRunner) inlineFileBudget() time.Duration {
	if r.inlineFileTimeout > 0 {
		return r.inlineFileTimeout
	}
	return wtInlineFileTimeout
}

// markSeedCompleted records the moment a scope's baseline seed finished: the
// authoritative freshness boundary for a just-seeded worktree (§SPEC-027) —
// checkout-written diff files predate it and are backlog, edits after it are
// fresh.
func (r *wtIndexRunner) markSeedCompleted(rootSlash string, at time.Time) {
	r.seedDoneMu.Lock()
	defer r.seedDoneMu.Unlock()
	if r.seedDone == nil {
		r.seedDone = map[string]time.Time{}
	}
	if at.After(r.seedDone[rootSlash]) {
		r.seedDone[rootSlash] = at
	}
}

func (r *wtIndexRunner) seedCompletedAt(rootSlash string) (time.Time, bool) {
	r.seedDoneMu.Lock()
	defer r.seedDoneMu.Unlock()
	at, ok := r.seedDone[rootSlash]
	return at, ok
}

// beginPassWindow records this regular pass's start as the scope's new
// freshness watermark and returns the boundary a file must be at/after to
// count as a fresh edit: the LATER of the previous regular pass's start and
// the scope's seed completion (process start on first contact), widened by
// the slack. That covers every §SPEC-026/§SPEC-027 start point: a freshly
// seeded worktree (boundary = seed completion, so checkout-written diff
// files are backlog and post-seed edits are fresh), a scope first seen after
// a process restart (boundary = process start), and a scope whose previous
// pass left fresh files unprocessed (boundary = that pass's start).
func (r *wtIndexRunner) beginPassWindow(rootSlash string) time.Time {
	now := time.Now()
	r.watermarkMu.Lock()
	defer r.watermarkMu.Unlock()
	if r.watermarks == nil {
		r.watermarks = map[string]time.Time{}
	}
	previous, ok := r.watermarks[rootSlash]
	if !ok {
		previous = r.processEpoch
		if previous.IsZero() {
			previous = now
		}
	}
	boundary := previous
	if seedAt, hasSeed := r.seedCompletedAt(rootSlash); hasSeed && seedAt.After(boundary) {
		boundary = seedAt
	}
	r.watermarks[rootSlash] = now
	return boundary.Add(-wtFreshEditSlack)
}

func (r *wtIndexRunner) regularPassBudget() (int, time.Duration) {
	maxFiles := r.regularPassMaxFiles
	if maxFiles <= 0 {
		maxFiles = wtDefaultRegularPassFiles
	}
	maxDuration := r.regularPassMaxDuration
	if maxDuration <= 0 {
		maxDuration = wtDefaultRegularPassDuration
	}
	return maxFiles, maxDuration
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
		// Recycle is mutually exclusive with any index task on the scope
		// (§SPEC-020): a running task defers this scope to the next sweep.
		if !r.tryAcquireScope(id) {
			log.Printf("watch-worktrees: idle recycle for %s deferred, index task in flight", id)
			continue
		}
		if err := r.recycleIdleScope(ctx, id, expiry, now); err != nil {
			return err
		}
		log.Printf("watch-worktrees: recycled idle worktree %s (unused for %s)", id, r.idleTTL)
	}
	return nil
}

// recycleIdleScope recycles one idle scope while holding the scope mutex.
// The flag is released via defer, so even a panic mid-recycle cannot strand
// the scope as busy (§SPEC-020); on the normal return paths this is the same
// release the caller used to do inline.
func (r *wtIndexRunner) recycleIdleScope(ctx context.Context, id string, expiry, now time.Time) error {
	defer r.releaseScope(id)
	inner, err := r.openWorktreeStore(ctx, id)
	if err != nil {
		return err
	}
	err = inner.RecycleIdleProject(ctx, id, expiry, now)
	_ = inner.Close()
	if err != nil {
		return fmt.Errorf("failed to recycle idle worktree %s: %w", id, err)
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

// tryAcquireScope marks a scope busy so a catch-up task and a regular
// reconcile can never run on it at the same time (§SEE-1808 H1 goal 2).
func (r *wtIndexRunner) tryAcquireScope(rootSlash string) bool {
	r.scopeBusyMu.Lock()
	defer r.scopeBusyMu.Unlock()
	if r.scopeBusy == nil {
		r.scopeBusy = map[string]bool{}
	}
	if r.scopeBusy[rootSlash] {
		return false
	}
	r.scopeBusy[rootSlash] = true
	return true
}

func (r *wtIndexRunner) releaseScope(rootSlash string) {
	r.scopeBusyMu.Lock()
	delete(r.scopeBusy, rootSlash)
	r.scopeBusyMu.Unlock()
}

// enqueueCatchup hands a scope to the dedicated catch-up executor. The
// executor is started lazily on the first enqueue; a scope already queued or
// running is not queued again.
func (r *wtIndexRunner) enqueueCatchup(rootSlash string) {
	if r.catchupCh == nil {
		r.catchupCh = make(chan string, 256)
	}
	r.catchupOnce.Do(func() {
		r.catchupDone = make(chan string, 64)
		go func() {
			for root := range r.catchupCh {
				r.runCatchup(root)
			}
		}()
	})
	r.scopeBusyMu.Lock()
	if r.catchupQueued == nil {
		r.catchupQueued = map[string]bool{}
	}
	if r.catchupQueued[rootSlash] {
		r.scopeBusyMu.Unlock()
		return
	}
	r.catchupQueued[rootSlash] = true
	r.scopeBusyMu.Unlock()

	select {
	case r.catchupCh <- rootSlash:
	default:
		// Queue full: forget the queued mark so a later enqueue retries.
		r.scopeBusyMu.Lock()
		delete(r.catchupQueued, rootSlash)
		r.scopeBusyMu.Unlock()
		log.Printf("watch-worktrees: catch-up queue full, %s will be reconciled by the regular cadence", rootSlash)
	}
}

// runCatchup converges one scope's diff in the background. Errors are logged
// only — the seeded index stays queryable — and a catch-up is never a "use":
// last_used_at is untouched (§SEE-1808 H1 goal 2).
func (r *wtIndexRunner) runCatchup(rootSlash string) {
	acquired := r.tryAcquireScope(rootSlash)
	defer func() {
		if p := recover(); p != nil {
			log.Printf("watch-worktrees: catch-up %s panicked: %v", rootSlash, p)
		}
		r.scopeBusyMu.Lock()
		if acquired {
			// Only the holder releases (§SPEC-020): a skipped catch-up must
			// not clear the flag a regular reconcile still holds.
			delete(r.scopeBusy, rootSlash)
		}
		delete(r.catchupQueued, rootSlash) // re-enqueue is possible once the task ends (§SPEC-021)
		r.scopeBusyMu.Unlock()
		if r.catchupDone != nil {
			select {
			case r.catchupDone <- rootSlash:
			default:
			}
		}
	}()
	if !acquired {
		// A regular reconcile holds the scope; it converges the same delta.
		log.Printf("watch-worktrees: catch-up for %s skipped, regular reconcile holds the scope", rootSlash)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	r.catchUpWorktreeIndex(ctx, rootSlash)
}

// wtScopeGuard builds the guard both the catch-up and the regular reconcile
// pass consult before every write and before the ready marker (§SPEC-020):
// it reports false once the registry row is gone or recycled, or the
// worktree directory has vanished.
func wtScopeGuard(ctx context.Context, registry *store.WorktreeRegistry, rootSlash string) func() bool {
	rootPath := filepath.FromSlash(rootSlash)
	return func() bool {
		current, err := registry.State(ctx, rootSlash)
		if err != nil || current == "" || current == store.WorktreeStateRecycled {
			return false
		}
		if _, err := os.Stat(rootPath); err != nil {
			return false
		}
		return true
	}
}

// catchUpWorktreeIndex converges a scope whose seed made it queryable
// early: the rescanning per-file pass keeps new edits ahead of the backlog,
// never deletes the ready marker before it, never touches last_used_at, and
// stops writing the moment the scope vanishes or is recycled — a vanished
// row, a recycled state or a missing directory aborts the pass without
// writing chunks, documents, the ready marker or a registry state
// (§SEE-1808 H2 §SPEC-018/§SPEC-020).
func (r *wtIndexRunner) catchUpWorktreeIndex(ctx context.Context, rootSlash string) {
	inner, err := r.openWorktreeStore(ctx, rootSlash)
	if err != nil {
		log.Printf("watch-worktrees: catch-up %s failed to open store: %v", rootSlash, err)
		return
	}
	defer func() { _ = inner.Close() }()

	registry := inner.Registry()
	state, err := registry.State(ctx, rootSlash)
	if err != nil {
		log.Printf("watch-worktrees: catch-up %s failed to read registry state: %v", rootSlash, err)
		return
	}
	switch state {
	case "":
		// The registry row is gone (directory-confirmed recycle): the scope
		// no longer exists — never resurrect it.
		log.Printf("watch-worktrees: catch-up %s skipped, scope is gone", rootSlash)
		return
	case store.WorktreeStateRecycled:
		log.Printf("watch-worktrees: catch-up %s skipped, scope is recycled", rootSlash)
		return
	}

	emb, err := embedder.NewFromWorkspaceConfig(r.ws)
	if err != nil {
		log.Printf("watch-worktrees: catch-up %s failed to create embedder: %v", rootSlash, err)
		return
	}
	defer func() { _ = emb.Close() }()

	chunker, scanner, err := r.buildChunkerScanner(rootSlash)
	if err != nil {
		log.Printf("watch-worktrees: catch-up %s failed to build chunker/scanner: %v", rootSlash, err)
		return
	}

	rootPath := filepath.FromSlash(rootSlash)
	guard := wtScopeGuard(ctx, registry, rootSlash)
	if !guard() {
		log.Printf("watch-worktrees: catch-up %s aborted, scope vanished before start", rootSlash)
		return
	}

	wtStore := newWorktreePrefixStore(inner, rootSlash, "workspace:"+r.ws.Name)
	res, err := runWorktreePass(ctx, wtStore, rootPath, emb, chunker, scanner, wtPassOptions{rescan: true, guard: guard, zeroChunk: r.zeroChunkFor(rootSlash)})
	if err != nil {
		log.Printf("watch-worktrees: catch-up %s failed (seeded index kept): %v", rootSlash, err)
		return
	}
	if res.aborted {
		log.Printf("watch-worktrees: catch-up %s aborted, scope vanished or was recycled; no state written", rootSlash)
		return
	}
	if !res.ready {
		log.Printf("watch-worktrees: catch-up %s finished without ready marker (embed errors or backlog), seeded index kept", rootSlash)
		return
	}
	if !guard() {
		log.Printf("watch-worktrees: catch-up %s finished but scope vanished; ready state not written", rootSlash)
		return
	}
	if err := registry.SetState(ctx, rootSlash, store.WorktreeStateReady, time.Now()); err != nil {
		log.Printf("watch-worktrees: catch-up %s failed to refresh ready state: %v", rootSlash, err)
		return
	}
	log.Printf("watch-worktrees: catch-up converged %s (ready: true)", rootSlash)
}

func (r *wtIndexRunner) reconcile(ctx context.Context, rootSlash string) error {
	if !r.tryAcquireScope(rootSlash) {
		// A background catch-up is converging this scope; nothing to do now,
		// the regular cadence picks up whatever remains.
		log.Printf("watch-worktrees: %s busy with catch-up, skipping reconcile", rootSlash)
		return nil
	}
	released := false
	defer func() {
		if !released {
			r.releaseScope(rootSlash)
		}
	}()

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
		// A vanished directory with no registry row is a recycled scope that
		// must stay gone (§SEE-1808 H2 §SPEC-020): do not register it again.
		if _, statErr := os.Stat(filepath.FromSlash(rootSlash)); statErr != nil {
			log.Printf("watch-worktrees: %s is gone, skipping reconcile", rootSlash)
			return nil
		}
		if err := registry.EnsureEntry(ctx, rootSlash, now); err != nil {
			return fmt.Errorf("failed to register worktree %s: %w", rootSlash, err)
		}
	case state == store.WorktreeStateRecycled:
		log.Printf("watch-worktrees: %s is recycled, skipping reconcile until reused", rootSlash)
		return nil
	}

	// Record this pass's start as the scope's freshness watermark before any
	// seed work, so a worktree seeded by THIS pass counts the seed as its
	// previous watermark (§SPEC-026 case "just seeded").
	freshSince := r.beginPassWindow(rootSlash)

	// Seed from the baseline before the first reconcile: an INSERT..SELECT
	// inside Postgres copies the vectors verbatim (no network, no embedder),
	// and the seeded document hashes make the indexer skip every unchanged
	// file. The seeded marker keeps this a one-time cost per worktree.
	seeded, err := wtStore.GetDocument(ctx, wtSeededMarkerRel)
	if err != nil {
		return fmt.Errorf("failed to check seed marker for %s: %w", rootSlash, err)
	}
	if seeded == nil && r.origins.baselineProjectEntry(rootSlash) != nil {
		prefix := r.ws.Name + "/" + r.origins.baselineProjectEntry(rootSlash).Name + "/"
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
		// The seed completion moment is the just-seeded scope's freshness
		// watermark (§SPEC-027): checkout-written diff files predate it and
		// are backlog, not fresh edits.
		r.markSeedCompleted(rootSlash, time.Now())
		// Fast ready (§SEE-1808 H1 goal 2): when the baseline had rows for
		// this prefix, the copied corpus already matches the baseline exactly
		// — release queries immediately and let the dedicated catch-up slot
		// converge the diff (new/changed/deleted files) in the background.
		// With an empty baseline prefix there is nothing to serve early, so
		// the bounded pass below applies: ready only once that pass, or the
		// catch-up it hands off to, has indexed the whole tree without
		// embedding errors.
		if chunkN > 0 {
			readyMarker := store.Document{
				Path:     wtReadyMarkerRel,
				Hash:     wtReadyMarkerHash,
				ModTime:  time.Now(),
				ChunkIDs: []string{},
			}
			if err := wtStore.SaveDocument(ctx, readyMarker); err != nil {
				return fmt.Errorf("failed to write worktree ready marker for %s: %w", rootSlash, err)
			}
			if err := registry.SetState(ctx, rootSlash, store.WorktreeStateReady, time.Now()); err != nil {
				return fmt.Errorf("failed to mark worktree %s ready: %w", rootSlash, err)
			}
			log.Printf("watch-worktrees: %s queryable after seed (%d chunks, %d docs); diff catch-up queued", rootSlash, chunkN, docN)
			released = true
			r.releaseScope(rootSlash)
			r.enqueueCatchup(rootSlash)
			return nil
		}
	} else if seeded == nil {
		log.Printf("watch-worktrees: no baseline project matches %s origin, skipping seed", rootSlash)
	}

	// Regular reconcile slots do bounded work only (§SEE-1808 H2 §SPEC-018):
	// the per-file pass indexes at most a bounded number of files / wall
	// time (newest edits first) and hands any remaining backlog to the
	// dedicated catch-up executor, so a long diff can never occupy a regular
	// worker slot for minutes.
	maxFiles, maxDuration := r.regularPassBudget()
	rootPath := filepath.FromSlash(rootSlash)
	guard := wtScopeGuard(ctx, registry, rootSlash)
	res, err := runWorktreePass(ctx, wtStore, rootPath, emb, chunker, scanner, wtPassOptions{
		maxFiles:      maxFiles,
		maxDuration:   maxDuration,
		inlineTimeout: r.inlineFileBudget(),
		freshSince:    freshSince,
		guard:         guard,
		zeroChunk:     r.zeroChunkFor(rootSlash),
	})
	if err != nil {
		return err
	}
	if res.aborted {
		log.Printf("watch-worktrees: reconcile %s aborted, scope vanished or was recycled", rootSlash)
		return nil
	}
	if res.remaining > 0 {
		log.Printf("watch-worktrees: reconcile %s handed %d file(s) to catch-up", rootSlash, res.remaining)
		released = true
		r.releaseScope(rootSlash)
		r.enqueueCatchup(rootSlash)
		return nil
	}
	if res.ready {
		if err := registry.SetState(ctx, rootSlash, store.WorktreeStateReady, time.Now()); err != nil {
			return fmt.Errorf("failed to mark worktree %s ready: %w", rootSlash, err)
		}
	}
	log.Printf("watch-worktrees: reconciled %s (ready: %v)", rootSlash, res.ready)
	return nil
}

// zeroChunkFor returns the scope's cross-pass zero-chunk memory, creating it
// on first use. Only one pass runs per scope at a time (scopeBusy), so the
// inner map needs no lock of its own; forgetScope never mutates inner maps.
func (r *wtIndexRunner) zeroChunkFor(rootSlash string) map[string]string {
	r.zeroChunkMu.Lock()
	defer r.zeroChunkMu.Unlock()
	if r.zeroChunk == nil {
		r.zeroChunk = map[string]map[string]string{}
	}
	m := r.zeroChunk[rootSlash]
	if m == nil {
		m = map[string]string{}
		r.zeroChunk[rootSlash] = m
	}
	return m
}

// forgetScope drops a recycled scope's bookmark state (§SPEC-027 LOW: the
// watermark maps would otherwise keep a recycled scope forever).
func (r *wtIndexRunner) forgetScope(rootSlash string) {
	r.zeroChunkMu.Lock()
	delete(r.zeroChunk, rootSlash)
	r.zeroChunkMu.Unlock()
	r.watermarkMu.Lock()
	delete(r.watermarks, rootSlash)
	r.watermarkMu.Unlock()
	r.seedDoneMu.Lock()
	delete(r.seedDone, rootSlash)
	r.seedDoneMu.Unlock()
}

func (r *wtIndexRunner) recycle(ctx context.Context, rootSlash string) error {
	// Recycle is mutually exclusive with any index task on the scope
	// (§SPEC-020): a running task defers the recycle to a later round.
	if !r.tryAcquireScope(rootSlash) {
		return errScopeTaskBusy
	}
	defer r.releaseScope(rootSlash)
	inner, err := r.openWorktreeStore(ctx, rootSlash)
	if err != nil {
		return err
	}
	defer func() { _ = inner.Close() }()
	if err := inner.DeleteProjectData(ctx, rootSlash); err != nil {
		return fmt.Errorf("failed to recycle %s: %w", rootSlash, err)
	}
	r.forgetScope(rootSlash)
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
