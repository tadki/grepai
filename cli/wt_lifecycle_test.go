package cli

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// wtFakeEnv replaces every external interaction of the worktree watcher with
// test-controlled fakes: stat/lock/daemon/origin answers, a manual clock, an
// instant sleep, and recording reconcile/recycle sinks.
type wtFakeEnv struct {
	mu sync.Mutex

	dirs       map[string]bool
	lockHeld   map[string]bool
	daemonLive map[string]bool
	origins    map[string]string // root -> normalized origin
	allowed    map[string]bool   // normalized origins that may be indexed
	withData   map[string]bool

	registryStates    map[string]string // root -> lifecycle state (nil = no registry)
	statesUnavailable bool              // simulate a broken registry (probe fallback)
	probes            int               // hasProjectData invocations
	touches           []string
	touchCalls        int
	rearms            []string
	deletes           []string
	sweeps            int
	sweepHook         func() // optional in-sweep behavior (test hook)

	// reconciledCh is signaled once per completed reconcile dispatch, so
	// tests can wait for async dispatches deterministically (H1: round()
	// no longer waits for reconciles).
	reconciledCh chan string

	// appendGates optionally block a reconcile right after its dispatch is
	// recorded, so tests can observe which roots took the dispatch slots.
	appendGates map[string]func(rootSlash string)

	now     time.Time
	recn    []string
	recyc   []string
	sleeps  []time.Duration
	statErr map[string]error
}

func newWTFakeEnv() *wtFakeEnv {
	return &wtFakeEnv{
		dirs:           map[string]bool{},
		lockHeld:       map[string]bool{},
		daemonLive:     map[string]bool{},
		origins:        map[string]string{},
		allowed:        map[string]bool{},
		withData:       map[string]bool{},
		registryStates: map[string]string{},
		statErr:        map[string]error{},
		reconciledCh:   make(chan string, 256),
		now:            time.Date(2026, 12, 24, 2, 0, 0, 0, time.UTC),
	}
}

func (e *wtFakeEnv) stat(p string) (os.FileInfo, error) {
	if err, ok := e.statErr[p]; ok {
		return nil, err
	}
	if e.dirs[p] {
		return statInfoOnly{name: filepath.Base(p)}, nil
	}
	return nil, os.ErrNotExist
}

func (e *wtFakeEnv) lockHeldFn(taskDir string) (bool, error) {
	return e.lockHeld[taskDir], nil
}

func (e *wtFakeEnv) daemonLiveFn(rootSlash string) bool {
	return e.daemonLive[rootSlash]
}

func (e *wtFakeEnv) originOfFn(rootSlash string) (string, error) {
	return e.origins[rootSlash], nil
}

func (e *wtFakeEnv) allowedOriginsFn() map[string]bool {
	out := map[string]bool{}
	for k, v := range e.allowed {
		out[k] = v
	}
	return out
}

func (e *wtFakeEnv) hasProjectDataFn(rootSlash string) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.probes++
	return e.withData[rootSlash], nil
}

func (e *wtFakeEnv) probeCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.probes
}

func (e *wtFakeEnv) sleepFn(_ context.Context, d time.Duration) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.sleeps = append(e.sleeps, d)
	e.now = e.now.Add(d)
	return nil
}

func (e *wtFakeEnv) nowFn() time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.now
}

func (e *wtFakeEnv) reconcileFn(_ context.Context, rootSlash string) error {
	e.mu.Lock()
	e.recn = append(e.recn, rootSlash)
	ch := e.reconciledCh
	gate := e.appendGates[rootSlash]
	e.mu.Unlock()
	if ch != nil {
		select {
		case ch <- rootSlash:
		default:
		}
	}
	if gate != nil {
		// Deterministic dispatch observation: the gate signals the append and
		// then blocks until the test releases it, freezing a dispatch slot.
		gate(rootSlash)
	}
	return nil
}

func (e *wtFakeEnv) recycleFn(_ context.Context, rootSlash string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.recyc = append(e.recyc, rootSlash)
	return nil
}

func (e *wtFakeEnv) candidatesFn() []string {
	var roots []string
	for d := range e.dirs {
		roots = append(roots, d)
	}
	sort.Strings(roots)
	return roots
}

func (e *wtFakeEnv) registryStatesFn() (map[string]string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.statesUnavailable {
		return nil, false
	}
	out := make(map[string]string, len(e.registryStates))
	for k, v := range e.registryStates {
		out[k] = v
	}
	return out, true
}

func (e *wtFakeEnv) touchFn(roots []string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.touchCalls++
	e.touches = append(e.touches, roots...)
	return nil
}

func (e *wtFakeEnv) rearmFn(rootSlash string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rearms = append(e.rearms, rootSlash)
	return nil
}

func (e *wtFakeEnv) registryDeleteFn(rootSlash string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.deletes = append(e.deletes, rootSlash)
	delete(e.registryStates, rootSlash)
	return nil
}

func (e *wtFakeEnv) rearmed(root string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, r := range e.rearms {
		if r == root {
			n++
		}
	}
	return n
}

func (e *wtFakeEnv) idleSweepFn(_ context.Context) error {
	e.mu.Lock()
	e.sweeps++
	hook := e.sweepHook
	e.mu.Unlock()
	if hook != nil {
		hook()
	}
	return nil
}

func (e *wtFakeEnv) sweepCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sweeps
}

func (e *wtFakeEnv) touched(root string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, r := range e.touches {
		if r == root {
			n++
		}
	}
	return n
}

func (e *wtFakeEnv) reconcileCount(root string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, r := range e.recn {
		if r == root {
			n++
		}
	}
	return n
}

func (e *wtFakeEnv) recycled(root string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range e.recyc {
		if r == root {
			return true
		}
	}
	return false
}

// statInfoOnly is a minimal os.FileInfo for existence-only stat answers.
type statInfoOnly struct{ name string }

func (s statInfoOnly) Name() string       { return s.name }
func (s statInfoOnly) Size() int64        { return 0 }
func (s statInfoOnly) Mode() os.FileMode  { return 0o750 }
func (s statInfoOnly) ModTime() time.Time { return time.Time{} }
func (s statInfoOnly) IsDir() bool        { return true }
func (s statInfoOnly) Sys() any           { return nil }

// wtWaitReconciled waits for n async reconcile dispatches (channel sync, no
// timing guesses) and returns the roots in completion order.
func wtWaitReconciled(t *testing.T, env *wtFakeEnv, n int) []string {
	t.Helper()
	var got []string
	deadline := time.After(5 * time.Second)
	for len(got) < n {
		select {
		case root := <-env.reconciledCh:
			got = append(got, root)
		case <-deadline:
			t.Fatalf("timed out waiting for %d dispatches, got %v", n, got)
		}
	}
	return got
}

// wtWaitReconciledRoot waits until the named root is dispatched, absorbing
// any other roots' signals that arrive first (channel sync, no timing
// guesses), and returns those other roots in arrival order.
func wtWaitReconciledRoot(t *testing.T, env *wtFakeEnv, root string) []string {
	t.Helper()
	var others []string
	deadline := time.After(5 * time.Second)
	for {
		select {
		case got := <-env.reconciledCh:
			if got == root {
				return others
			}
			others = append(others, got)
		case <-deadline:
			t.Fatalf("timed out waiting for dispatch of %s, others=%v", root, others)
		}
	}
}

func wtNewTestWatcher(scanRoot string, env *wtFakeEnv) *wtWatcher {
	return &wtWatcher{
		scanRoot:          scanRoot,
		scanInterval:      10 * time.Second,
		idleInterval:      5 * time.Minute,
		confirmInterval:   5 * time.Second,
		discoveryRounds:   2,
		idleSweepInterval: 60 * time.Second,
		idleTTL:           24 * time.Hour,
		touchInterval:     60 * time.Second,
		env: wtEnv{
			statFunc:           env.stat,
			lockHeldFunc:       env.lockHeldFn,
			daemonActiveFunc:   env.daemonLiveFn,
			originOfFunc:       env.originOfFn,
			allowedOrigins:     env.allowedOriginsFn,
			hasProjectData:     env.hasProjectDataFn,
			sleepFunc:          env.sleepFn,
			nowFunc:            env.nowFn,
			reconcileFunc:      env.reconcileFn,
			recycleFunc:        env.recycleFn,
			candidatesFunc:     env.candidatesFn,
			registryStatesFunc: env.registryStatesFn,
			touchFunc:          env.touchFn,
			rearmFunc:          env.rearmFn,
			registryDeleteFunc: env.registryDeleteFn,
			idleSweepFunc:      env.idleSweepFn,
		},
		tracked:   map[string]*wtTrackState{},
		seenCount: map[string]int{},
		inflight:  map[string]bool{},
		sem:       make(chan struct{}, wtMaxConcurrent),
	}
}

// TestWTWorktreeDiscoveryLifecycleAndTracking covers SEE-1801 §SPEC-010's
// build/update/keep semantics: new active directories are adopted only after
// the debounce rounds and then get their first scan; directories with a
// foreign origin never get indexed even while locked; inactive directories
// without data are never adopted; and a tracked-but-idle worktree reconciles
// only at the low-frequency interval while its data is kept.
func TestWTWorktreeDiscoveryLifecycleAndTracking(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))

	rootA := scanRoot + "/task-a/workdir/repo-a"
	rootB := scanRoot + "/task-b/workdir/repo-b"
	rootC := scanRoot + "/task-c/workdir/repo-c"
	rootD := scanRoot + "/task-d/workdir/repo-foreign"
	for _, r := range []string{rootA, rootB, rootC, rootD} {
		env.dirs[r] = true
	}
	env.lockHeld[taskDirFor(rootA)] = true
	env.daemonLive[rootB] = true
	env.lockHeld[taskDirFor(rootD)] = true
	env.origins[rootA] = "github.com/tadki/dev-forge"
	env.origins[rootB] = "github.com/tadki/dev-forge"
	env.origins[rootC] = "github.com/tadki/dev-forge"
	env.origins[rootD] = "example.org/not-registered"
	env.allowed["github.com/tadki/dev-forge"] = true

	w := wtNewTestWatcher(scanRoot, env)

	// Round 1: both active worktrees are seen for the first time — the
	// debounce must not adopt anything yet.
	w.round(context.Background())
	if got := w.trackedRoots(); len(got) != 0 {
		t.Fatalf("debounce round 1 must not adopt any worktree, tracked=%v", got)
	}
	if env.reconcileCount(rootA) != 0 {
		t.Fatal("first scan must not run before the debounce rounds complete")
	}

	// Round 2: repo-a reaches the debounce threshold and gets its first scan;
	// repo-b carries existing data and is adopted immediately with a
	// reconciliation of its own.
	env.withData[rootB] = true
	w.round(context.Background())
	wtWaitReconciled(t, env, 2) // H1: dispatch is async (repo-a + repo-b)
	if env.reconcileCount(rootA) != 1 {
		t.Fatalf("repo-a must get its first scan after %d discovery rounds, count=%d", 2, env.reconcileCount(rootA))
	}
	if env.reconcileCount(rootB) != 1 {
		t.Fatalf("repo-b (active with data) must reconcile on adoption, count=%d", env.reconcileCount(rootB))
	}

	// repo-c (exists, inactive, no data) and repo-foreign (locked but origin
	// not registered in the workspace) are never tracked.
	if w.isTracked(rootC) {
		t.Fatal("inactive history directory without data must not be adopted")
	}
	if w.isTracked(rootD) {
		t.Fatal("foreign-origin directory must not be adopted even while locked")
	}
	if env.reconcileCount(rootC) != 0 || env.reconcileCount(rootD) != 0 {
		t.Fatal("unadopted directories must never be reconciled")
	}

	// repo-a's task ends: the worktree stays tracked and its data is kept,
	// but reconciliation drops to the idle interval.
	env.lockHeld[taskDirFor(rootA)] = false
	env.now = env.now.Add(31 * time.Second) // past the active interval, before idle
	before := env.reconcileCount(rootA)
	w.round(context.Background())
	if env.reconcileCount(rootA) != before {
		t.Fatal("an idle worktree must not reconcile at the active cadence")
	}
	env.now = env.now.Add(6 * time.Minute) // past the idle interval
	w.round(context.Background())
	// rootB is also due here (its active cadence elapsed); wait for rootA
	// specifically, absorbing rootB's signal.
	wtWaitReconciledRoot(t, env, rootA)
	if env.reconcileCount(rootA) != before+1 {
		t.Fatalf("an idle tracked worktree must reconcile at the idle cadence, count=%d", env.reconcileCount(rootA))
	}
	if !w.isTracked(rootA) {
		t.Fatal("an idle worktree whose directory still exists must remain tracked")
	}
}

// TestWTSLifecycleDirVanishRecycles covers §SPEC-009(a)'s directory-aligned
// recycle: deletion needs two consecutive missing observations with the
// confirm interval in between (a directory restored in between survives),
// recycling touches only the vanished worktree, and a restart rebuild adopts
// exactly the active or already indexed directories that still exist on disk.
func TestWTSLifecycleDirVanishRecycles(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))

	rootA := scanRoot + "/task-a/workdir/repo-a"
	rootB := scanRoot + "/task-b/workdir/repo-b"
	for _, r := range []string{rootA, rootB} {
		env.dirs[r] = true
	}
	env.lockHeld[taskDirFor(rootA)] = true
	env.lockHeld[taskDirFor(rootB)] = true
	env.origins[rootA] = "github.com/tadki/dev-forge"
	env.origins[rootB] = "github.com/tadki/dev-forge"
	env.allowed["github.com/tadki/dev-forge"] = true

	w := wtNewTestWatcher(scanRoot, env)
	w.round(context.Background()) // sighting 1
	w.round(context.Background()) // sighting 2: debounce completes, both adopted
	if !w.isTracked(rootA) || !w.isTracked(rootB) {
		t.Fatalf("both worktrees must be tracked after the debounce: %v", w.trackedRoots())
	}
	env.lockHeld[taskDirFor(rootA)] = false
	env.lockHeld[taskDirFor(rootB)] = false
	env.now = env.now.Add(1 * time.Hour)
	w.round(context.Background())

	if !w.isTracked(rootA) || !w.isTracked(rootB) {
		t.Fatalf("both worktrees must be tracked before deletion: %v", w.trackedRoots())
	}

	// First missing observation: repo-a's directory disappears. No delete yet.
	delete(env.dirs, rootA)
	w.round(context.Background())
	if env.recycled(rootA) {
		t.Fatal("a single missing observation must not delete the worktree index")
	}
	if !w.isTracked(rootA) {
		t.Fatal("the worktree must stay tracked after the first missing observation")
	}

	// Confirmation pass restores the directory in between: nothing is deleted.
	env.dirs[rootA] = true
	w.round(context.Background())
	if env.recycled(rootA) {
		t.Fatal("a directory restored before confirmation must not be recycled")
	}

	// Now it disappears and stays gone across the confirmation window.
	delete(env.dirs, rootA)
	w.round(context.Background()) // first observation
	env.dirs[rootB] = false       // keep candidates stable; rootB still tracked
	w.round(context.Background()) // second observation triggers confirmation
	if len(env.sleeps) == 0 || env.sleeps[len(env.sleeps)-1] != 5*time.Second {
		t.Fatalf("confirmation must sleep the confirm interval, sleeps=%v", env.sleeps)
	}
	if !env.recycled(rootA) {
		t.Fatal("two consecutive missing observations must recycle the worktree index")
	}
	if w.isTracked(rootA) {
		t.Fatal("a recycled worktree must be removed from tracking")
	}
	if env.recycled(rootB) {
		t.Fatal("recycling must be scoped to the vanished worktree only")
	}
	if !w.isTracked(rootB) {
		t.Fatal("the surviving worktree must stay tracked")
	}

	// Restart rebuild: a fresh watcher adopts exactly the directories that
	// are active or already hold project data and still exist.
	env2 := newWTFakeEnv()
	env2.dirs[rootB] = true
	env2.dirs[rootA] = false // vanished on disk
	env2.daemonLive[rootB] = true
	env2.origins[rootB] = "github.com/tadki/dev-forge"
	env2.allowed["github.com/tadki/dev-forge"] = true
	deadDir := scanRoot + "/task-dead/workdir/repo-dead"
	env2.dirs[deadDir] = true // inactive, no data: must stay untracked
	env2.origins[deadDir] = "github.com/tadki/dev-forge"
	dataGone := scanRoot + "/task-gone/workdir/repo-gone"
	env2.dirs[dataGone] = false // has data but no directory: must stay untracked
	env2.withData[dataGone] = true
	env2.origins[dataGone] = "github.com/tadki/dev-forge"

	w2 := wtNewTestWatcher(scanRoot, env2)
	w2.rebuildTracked(context.Background())
	got := w2.trackedRoots()
	if len(got) != 1 || got[0] != rootB {
		t.Fatalf("restart rebuild must adopt only the live active worktree, got %v", got)
	}
	if len(env2.recn) != 0 {
		t.Fatalf("restart rebuild must not trigger scans by itself, reconciles=%v", env2.recn)
	}
}

func taskDirFor(rootSlash string) string {
	// rootSlash is <...>/<task-dir>/workdir/<repo>; the .task_lock lives one
	// level above the workdir directory.
	parts := strings.Split(rootSlash, "/")
	if len(parts) < 2 {
		return rootSlash
	}
	return strings.Join(parts[:len(parts)-2], "/")
}

// TestWTSLifecycleLastUsedRefreshedByQueryOrActiveTask covers §SPEC-009(c)'s
// watcher face: every round the watcher refreshes last_used_at for worktrees
// whose owning task is still active, and never for idle ones — the query-side
// refresh is covered by the mcp package's TestWTSQueryTouchUpdatesLastUsed.
func TestWTSLifecycleLastUsedRefreshedByQueryOrActiveTask(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	rootActive := scanRoot + "/task-live/workdir/repo-live"
	rootIdle := scanRoot + "/task-done/workdir/repo-done"
	for _, r := range []string{rootActive, rootIdle} {
		env.dirs[r] = true
		env.origins[r] = "github.com/tadki/dev-forge"
	}
	env.allowed["github.com/tadki/dev-forge"] = true
	env.lockHeld[taskDirFor(rootActive)] = true
	env.withData[rootIdle] = true // adopted as idle history worktree

	w := wtNewTestWatcher(scanRoot, env)
	w.round(context.Background()) // sighting 1 (debounce)
	w.round(context.Background()) // rootActive adopted; its reconcile is its own use
	w.round(context.Background()) // first round where the tracked root is touched

	if env.touched(rootActive) == 0 {
		t.Fatal("an active worktree must have its last_used_at refreshed every round")
	}
	if env.touched(rootIdle) != 0 {
		t.Fatal("an idle worktree must not refresh last_used_at from the watcher")
	}

	// The refresh follows the live task, not just tracking: once the task
	// ends, touching stops.
	env.lockHeld[taskDirFor(rootActive)] = false
	w.round(context.Background())
	if got := env.touched(rootActive); got != 1 {
		t.Fatalf("after the task ends the worktree must not be touched again, touches=%d", got)
	}
}

// TestWTSLifecycleRecycledScopeRebuildsOnUse covers §SPEC-009(d)'s watcher
// face: a recycled scope that was queried (registry flipped to pending) is
// adopted and rebuilt even though its task is inactive and its data rows are
// gone — the query itself is the use that brings the index back.
func TestWTSLifecycleRecycledScopeRebuildsOnUse(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	rootQueried := scanRoot + "/task-old/workdir/repo-queried"
	rootUntouched := scanRoot + "/task-old2/workdir/repo-untouched"
	for _, r := range []string{rootQueried, rootUntouched} {
		env.dirs[r] = true
		env.origins[r] = "github.com/tadki/dev-forge"
	}
	env.allowed["github.com/tadki/dev-forge"] = true
	// Both scopes were recycled: no data, no active task. Only the queried
	// one has its registry row flipped to pending by the query.
	env.registryStates = map[string]string{
		rootQueried:   "pending",
		rootUntouched: "recycled",
	}

	w := wtNewTestWatcher(scanRoot, env)
	w.round(context.Background())
	wtWaitReconciledRoot(t, env, rootQueried) // H1: dispatch is async

	if !w.isTracked(rootQueried) || env.reconcileCount(rootQueried) != 1 {
		t.Fatal("a pending (recycled-then-queried) scope must be adopted and rebuilt")
	}
	if w.isTracked(rootUntouched) || env.reconcileCount(rootUntouched) != 0 {
		t.Fatal("a recycled scope nobody queried must stay dormant")
	}
}
