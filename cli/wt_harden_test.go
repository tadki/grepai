package cli

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

// TestWTSHardenDropsPendingRowWhenStatFails covers the R2 LOW-3 stat face the
// origin-only test cannot reach: a query-created pending row whose directory
// stat itself fails must be dropped even while its (stale) origin still
// resolves to an allowed project. The stat branch of dropUnadoptablePending
// is independent of the origin branch — with a allowed origin the row would
// otherwise survive every round and keep answering worktree_indexing forever.
func TestWTSHardenDropsPendingRowWhenStatFails(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	root := scanRoot + "/task-gone/workdir/repo-statfail"
	env.origins[root] = "github.com/tadki/dev-forge"
	env.allowed["github.com/tadki/dev-forge"] = true
	env.registryStates[root] = "pending"
	env.statErr[root] = errors.New("stat boom")

	// A healthy control root proves the stat branch is not a blanket drop.
	rootOk := scanRoot + "/task-ok/workdir/repo-ok"
	env.dirs[rootOk] = true
	env.origins[rootOk] = "github.com/tadki/dev-forge"
	env.registryStates[rootOk] = "pending"

	w := wtNewTestWatcher(scanRoot, env)
	w.round(context.Background())
	wtWaitReconciled(t, env, 1) // H1: dispatch is async

	if env.registryStates[root] != "" {
		t.Fatalf("a pending row whose stat fails must be dropped even with an allowed origin, states=%v", env.registryStates)
	}
	if w.isTracked(root) {
		t.Fatal("a stat-failing scope must not be tracked")
	}
	if env.registryStates[rootOk] != "pending" {
		t.Fatalf("the healthy adoptable row must survive the round, states=%v", env.registryStates)
	}
	if !w.isTracked(rootOk) || env.reconcileCount(rootOk) != 1 {
		t.Fatal("the healthy pending scope must still be adopted and rebuilt")
	}
}

// TestWTSHardenIdleSweepFiresExactlyAtWindowBoundary pins the sweep window's
// inclusive boundary: with a 60s sweep window driven by 1s rounds, the second
// sweep must land on the round where exactly 60 seconds have elapsed. A
// strict-greater window condition would miss that boundary and first fire one
// round later (61s), which this test's fixed 61-round horizon exposes.
func TestWTSHardenIdleSweepFiresExactlyAtWindowBoundary(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	root := scanRoot + "/task-x/workdir/repo-boundary"
	env.dirs[root] = true
	env.origins[root] = "github.com/tadki/dev-forge"
	env.allowed["github.com/tadki/dev-forge"] = true
	env.lockHeld[taskDirFor(root)] = true

	w := wtNewTestWatcher(scanRoot, env)
	for i := 0; i < 61; i++ {
		w.round(context.Background())
		env.now = env.now.Add(1 * time.Second)
	}

	if got := env.sweepCount(); got != 2 {
		t.Fatalf("61 one-second rounds must fire exactly 2 sweeps (window start + the exact 60s boundary), got %d", got)
	}
	wtWaitReconciledRoot(t, env, root) // H1: dispatch is async
	if env.reconcileCount(root) < 1 {
		t.Fatal("the active worktree must still reconcile during the window")
	}
}

// TestWTSHardenReconcileSkipsRecycledScope drives the real wtIndexRunner
// reconcile against a recycled scope: the runner-side skip — not just the
// watcher's untracking — must leave a recycled scope dormant. A reconcile of
// a recycled scope must not rebuild it, must not flip its state back to
// ready, and must not refresh last_used_at; only a real use re-arms it.
func TestWTSHardenReconcileSkipsRecycledScope(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	fx := wtNewSeedReconcileFixture(t, ctx, dsn)
	ns := fx.ws.Embedder.CacheNamespace()

	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}

	st, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, fx.rootSlash)
	})

	old := time.Now().Add(-25 * time.Hour)
	if err := st.Registry().Touch(ctx, fx.rootSlash, old); err != nil {
		t.Fatalf("backdate last_used: %v", err)
	}
	if err := st.Registry().SetState(ctx, fx.rootSlash, store.WorktreeStateRecycled, old); err != nil {
		t.Fatalf("mark recycled: %v", err)
	}

	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("recycled reconcile: %v", err)
	}

	entry, err := st.Registry().Get(ctx, fx.rootSlash)
	if err != nil || entry == nil {
		t.Fatalf("registry entry after recycled reconcile: entry=%v err=%v", entry, err)
	}
	if entry.State != store.WorktreeStateRecycled {
		t.Fatalf("a recycled scope must stay recycled through a reconcile, got %q", entry.State)
	}
	if entry.LastUsedAt.After(old.Add(5 * time.Minute)) {
		t.Fatalf("the recycled skip must not refresh last_used_at: got %v (backdated %v)", entry.LastUsedAt, old)
	}
}
