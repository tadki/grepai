package cli

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// TestWTSSchedulingNoStoreProbePerCandidate covers the R1 HIGH-1 fix: the
// 1-second discovery loop must answer "does this candidate hold data" from
// the per-round registry read — never by opening a store per candidate. With
// the registry available, hasProjectData (the only store-opening path) is
// invoked zero times per round and in rebuildTracked; only a broken registry
// may fall back to probing, and even then at most wtMaxDataProbes per round.
func TestWTSSchedulingNoStoreProbePerCandidate(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	// 6 history candidates (inactive, no data, no registry row) plus one
	// ready scope: adoption decisions must come from the registry alone.
	var roots []string
	for i := 0; i < 6; i++ {
		root := scanRoot + "/task-old" + string(rune('a'+i)) + "/workdir/repo-old"
		env.dirs[root] = true
		env.origins[root] = "github.com/tadki/dev-forge"
		roots = append(roots, root)
	}
	rootReady := scanRoot + "/task-ready/workdir/repo-ready"
	env.dirs[rootReady] = true
	env.origins[rootReady] = "github.com/tadki/dev-forge"
	env.registryStates[rootReady] = "ready"
	env.allowed["github.com/tadki/dev-forge"] = true

	w := wtNewTestWatcher(scanRoot, env)
	w.round(context.Background())
	w.round(context.Background())

	if got := env.probeCount(); got != 0 {
		t.Fatalf("the discovery loop must not probe store data while the registry answers, probes=%d", got)
	}
	if !w.isTracked(rootReady) {
		t.Fatal("the ready scope must be adopted from the registry state alone")
	}
	for _, r := range roots {
		if w.isTracked(r) {
			t.Fatalf("a no-data candidate must not be adopted: %s", r)
		}
	}

	// Restart rebuild follows the same rule.
	w2 := wtNewTestWatcher(scanRoot, env)
	w2.rebuildTracked(context.Background())
	if got := env.probeCount(); got != 0 {
		t.Fatalf("rebuildTracked must not probe store data while the registry answers, probes=%d", got)
	}
	if !w2.isTracked(rootReady) {
		t.Fatal("rebuildTracked must adopt the ready scope from the registry state")
	}

	// Broken registry: the capped probe fallback is allowed, but bounded.
	env.statesUnavailable = true
	env.mu.Lock()
	for _, r := range roots {
		env.dirs[r] = true
	}
	// 12 unknown candidates to exceed the cap of 8.
	for i := 0; i < 6; i++ {
		root := scanRoot + "/task-far" + string(rune('a'+i)) + "/workdir/repo-far"
		env.dirs[root] = true
		env.origins[root] = "github.com/tadki/dev-forge"
		roots = append(roots, root)
	}
	env.mu.Unlock()

	w3 := wtNewTestWatcher(scanRoot, env)
	w3.round(context.Background())
	if got := env.probeCount(); got > wtMaxDataProbes {
		t.Fatalf("the probe fallback must be capped at %d per round, got %d", wtMaxDataProbes, got)
	}
}

// TestWTSLifecycleRecycledStaysRecycledWithoutUse covers the R1 MEDIUM-1a
// fix: a scope the idle sweep recycled leaves the tracked set and stays
// recycled — the reconcile cadence must not silently rebuild it, and nothing
// about its state or data changes until a real use (query or active task)
// re-arms it.
func TestWTSLifecycleRecycledStaysRecycledWithoutUse(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	root := scanRoot + "/task-idle/workdir/repo-idle"
	env.dirs[root] = true
	env.origins[root] = "github.com/tadki/dev-forge"
	env.allowed["github.com/tadki/dev-forge"] = true
	env.registryStates[root] = "recycled" // the sweep already recycled this scope

	w := wtNewTestWatcher(scanRoot, env)
	w.tracked[root] = &wtTrackState{lastReconcileAt: env.now}
	probesBefore := env.probeCount()

	w.round(context.Background())
	if w.isTracked(root) {
		t.Fatal("a recycled scope must be dropped from tracking")
	}

	// Advance past the idle reconcile cadence several times: without a use,
	// the scope stays recycled and is never reconciled back to life.
	for i := 0; i < 3; i++ {
		env.now = env.now.Add(6 * time.Minute)
		w.round(context.Background())
	}

	if env.reconcileCount(root) != 0 {
		t.Fatal("a recycled scope with no use must never be reconciled")
	}
	if env.probeCount() != probesBefore {
		t.Fatal("the recycled scope's data must be judged from the registry, not probed")
	}
	if env.registryStates[root] != "recycled" {
		t.Fatalf("the recycled state must survive without a use, got %q", env.registryStates[root])
	}
}

// TestWTSLifecycleLastUsedThrottleAndReacquire — the per-round last-used
// refresh for active scopes is one batched statement at most once per
// 60-second window (R1 LOW), and picking up again after a window elapses
// touches the still-active scope again.
func TestWTSLifecycleLastUsedThrottleAndReacquire(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	rootActive := scanRoot + "/task-live/workdir/repo-live"
	env.dirs[rootActive] = true
	env.origins[rootActive] = "github.com/tadki/dev-forge"
	env.allowed["github.com/tadki/dev-forge"] = true
	env.lockHeld[taskDirFor(rootActive)] = true

	w := wtNewTestWatcher(scanRoot, env)
	w.round(context.Background()) // sighting 1
	w.round(context.Background()) // adopted (touch loop saw no tracked scope yet)
	w.round(context.Background()) // first touch of the tracked active scope

	if got := env.touched(rootActive); got != 1 {
		t.Fatalf("the tracked active scope must be touched once per window, touches=%d", got)
	}

	// Many rounds within the same 60s window: still exactly one touch.
	for i := 0; i < 10; i++ {
		env.now = env.now.Add(1 * time.Second)
		w.round(context.Background())
	}
	if got := env.touched(rootActive); got != 1 {
		t.Fatalf("rounds inside the touch window must not refresh again, touches=%d", got)
	}

	// After the window elapses the active scope is touched again.
	env.now = env.now.Add(61 * time.Second)
	w.round(context.Background())
	if got := env.touched(rootActive); got != 2 {
		t.Fatalf("a new touch window must refresh the active scope again, touches=%d", got)
	}
	if env.touchCalls != 2 {
		t.Fatalf("touches must be batched into one call per window, calls=%d", env.touchCalls)
	}
}
