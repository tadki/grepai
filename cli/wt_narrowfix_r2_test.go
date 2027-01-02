package cli

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

// TestWTSLifecycleReconcileDoesNotCountAsUse covers the R2 HIGH-2 fix with
// the real wtIndexRunner.reconcile: a steady reconcile of a ready,
// task-inactive scope must NOT refresh last_used_at — reconcile is not a
// use — so the 24-hour idle sweep actually fires for scopes whose directory
// still exists.
func TestWTSLifecycleReconcileDoesNotCountAsUse(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	fx := wtNewSeedReconcileFixture(t, ctx, dsn)
	ns := fx.ws.Embedder.CacheNamespace()

	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}

	// Serialize the seed-triggered catch-up first: production never recycles
	// a scope mid-catch-up (a just-used scope cannot be 24h idle), so the
	// artificial backdate below happens only after the catch-up converged.
	select {
	case <-runner.catchupDone:
	case <-time.After(30 * time.Second):
		t.Fatal("the seed catch-up never finished")
	}

	// Backdate last_used far past the TTL, then run a steady reconcile round.
	st, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	old := time.Now().Add(-25 * time.Hour)
	if err := st.Registry().Touch(ctx, fx.rootSlash, old); err != nil {
		t.Fatalf("backdate last_used: %v", err)
	}
	_ = st.Close()

	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("steady reconcile: %v", err)
	}

	st2, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("reopen worktree store: %v", err)
	}
	defer st2.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st2.DeleteProjectData(cctx, fx.rootSlash)
	})

	entry, err := st2.Registry().Get(ctx, fx.rootSlash)
	if err != nil || entry == nil {
		t.Fatalf("registry entry after steady reconcile: entry=%v err=%v", entry, err)
	}
	if entry.State != "ready" {
		t.Fatalf("the scope must stay ready across a steady reconcile, got %q", entry.State)
	}
	if entry.LastUsedAt.After(old.Add(5 * time.Minute)) {
		t.Fatalf("a reconcile must not count as use: last_used_at refreshed to %v (backdated %v)", entry.LastUsedAt, old)
	}

	// The sweep therefore fires for the directory-backed scope.
	if err := runner.idleSweep(ctx); err != nil {
		t.Fatalf("idleSweep: %v", err)
	}
	entryAfter, err := st2.Registry().Get(ctx, fx.rootSlash)
	if err != nil || entryAfter == nil {
		t.Fatalf("registry entry after sweep: entry=%v err=%v", entryAfter, err)
	}
	if entryAfter.State != "recycled" {
		t.Fatalf("the 24-hour sweep must recycle the unused scope, got %q", entryAfter.State)
	}
	stats, err := st2.GetStats(ctx)
	if err != nil {
		t.Fatalf("stats after sweep: %v", err)
	}
	if stats.TotalChunks != 0 || stats.TotalFiles != 0 {
		t.Fatalf("the recycled scope's data must be cleared: %+v", stats)
	}
}

// TestWTSLifecycleSweepRoundDoesNotRebuild covers the R2 MEDIUM-4 fix: a
// scope the idle sweep recycled during this very round is untracked from the
// re-read registry before dispatch — it is never reconciled back to life and
// never re-armed, no matter that it was due in the same round.
func TestWTSLifecycleSweepRoundDoesNotRebuild(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	root := scanRoot + "/task-i/workdir/repo-idle"
	env.dirs[root] = true
	env.origins[root] = "github.com/tadki/dev-forge"
	env.allowed["github.com/tadki/dev-forge"] = true
	env.registryStates[root] = "ready"
	env.withData[root] = true

	// The sweep acts inside this round and recycles the due scope.
	env.mu.Lock()
	env.sweepHook = func() {
		env.registryStates[root] = "recycled"
	}
	env.mu.Unlock()

	w := wtNewTestWatcher(scanRoot, env)
	w.tracked[root] = &wtTrackState{lastReconcileAt: env.now.Add(-6 * time.Minute)} // due now

	w.round(context.Background())

	if env.reconcileCount(root) != 0 {
		t.Fatal("a scope recycled in the same round must not be reconciled back to life")
	}
	if env.rearmed(root) != 0 {
		t.Fatal("a scope recycled in the same round must not be re-armed")
	}
	if w.isTracked(root) {
		t.Fatal("the recycled scope must leave the tracked set in the sweep round")
	}
	if env.registryStates[root] != "recycled" {
		t.Fatalf("the recycled state must survive the round, got %q", env.registryStates[root])
	}
}

// TestWTSSchedulingDropsUnadoptableRows covers the R2 LOW-3 fix: query-
// created pending rows for scopes the watcher can never adopt (directory
// missing, origin not allowed) are dropped each round, so later queries
// return to worktree_not_indexed_or_recycled instead of worktree_indexing
// forever.
func TestWTSSchedulingDropsUnadoptableRows(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	rootMissing := scanRoot + "/task-gone/workdir/repo-gone" // no directory
	rootForeign := scanRoot + "/task-f/workdir/repo-foreign" // foreign origin
	rootOk := scanRoot + "/task-o/workdir/repo-ok"           // adoptable
	env.dirs[rootForeign] = true
	env.origins[rootForeign] = "example.org/not-registered"
	env.dirs[rootOk] = true
	env.origins[rootOk] = "github.com/tadki/dev-forge"
	env.allowed["github.com/tadki/dev-forge"] = true
	env.registryStates[rootMissing] = "pending"
	env.registryStates[rootForeign] = "pending"
	env.registryStates[rootOk] = "pending"

	w := wtNewTestWatcher(scanRoot, env)
	w.round(context.Background())
	wtWaitReconciledRoot(t, env, rootOk) // H1: dispatch is async

	if env.registryStates[rootMissing] != "" || env.registryStates[rootForeign] != "" {
		t.Fatalf("unadoptable pending rows must be dropped, states=%v", env.registryStates)
	}
	if env.registryStates[rootOk] != "pending" {
		t.Fatalf("the adoptable pending row must survive, states=%v", env.registryStates)
	}
	if !w.isTracked(rootOk) || env.reconcileCount(rootOk) != 1 {
		t.Fatal("the adoptable pending scope must still be adopted and rebuilt")
	}
	if w.isTracked(rootMissing) || w.isTracked(rootForeign) {
		t.Fatal("unadoptable scopes must not be tracked")
	}
}

// TestWTSLifecycleRearmRefreshesLastUsed covers the R2 re-arm placement: a
// recycled scope whose task reactivates is re-armed at the adoption point
// (not inside reconcile — reconcile skips recycled scopes outright), and the
// re-armed rebuild is dispatched in the same round.
func TestWTSLifecycleRearmRefreshesLastUsed(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	root := scanRoot + "/task-back/workdir/repo-back"
	env.dirs[root] = true
	env.origins[root] = "github.com/tadki/dev-forge"
	env.allowed["github.com/tadki/dev-forge"] = true
	env.registryStates[root] = "recycled"
	env.lockHeld[taskDirFor(root)] = true // the task came back

	w := wtNewTestWatcher(scanRoot, env)
	w.round(context.Background())      // sighting 1
	w.round(context.Background())      // adoption: re-arm + rebuild dispatched
	wtWaitReconciledRoot(t, env, root) // H1: dispatch is async

	if env.rearmed(root) != 1 {
		t.Fatalf("the adoption of a task-reactivated recycled scope must re-arm it, rearms=%d", env.rearmed(root))
	}
	if env.reconcileCount(root) != 1 {
		t.Fatalf("the re-armed rebuild must be dispatched, reconciles=%d", env.reconcileCount(root))
	}
	if !w.isTracked(root) {
		t.Fatal("the re-armed scope must be tracked again")
	}
}
