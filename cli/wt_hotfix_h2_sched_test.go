package cli

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// TestWTSSchedulingDueScopeStaysDueUntilDispatched covers §SPEC-017: a scope
// whose reconcile is due but misses the worker slots must NOT be stamped as
// reconciled — it stays due and is dispatched on the very next tick once a
// slot frees (no waiting a full cadence). Within one priority the scope that
// went longest without a reconcile goes first; pending scopes outrank
// regular reconciles.
func TestWTSSchedulingDueScopeStaysDueUntilDispatched(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	rootPending := scanRoot + "/task-p/workdir/repo-pending"
	rootOld := scanRoot + "/task-1/workdir/repo-old"
	rootMid := scanRoot + "/task-2/workdir/repo-mid"
	rootNew := scanRoot + "/task-3/workdir/repo-new"
	for _, r := range []string{rootPending, rootOld, rootMid, rootNew} {
		env.dirs[r] = true
		env.origins[r] = "github.com/tadki/dev-forge"
	}
	env.allowed["github.com/tadki/dev-forge"] = true
	env.registryStates[rootPending] = "pending"
	env.registryStates[rootOld] = "ready"
	env.registryStates[rootMid] = "ready"
	env.registryStates[rootNew] = "ready"

	// Every dispatch blocks until the test sends a release token, so the
	// worker slots stay frozen and we can observe exactly what got stamped.
	started := make(chan string, 8)
	release := make(chan struct{}, 8)
	env.mu.Lock()
	env.appendGates = map[string]func(string){}
	for _, r := range []string{rootPending, rootOld, rootMid, rootNew} {
		env.appendGates[r] = func(root string) {
			started <- root
			<-release
		}
	}
	env.mu.Unlock()

	w := wtNewTestWatcher(scanRoot, env)
	w.tracked[rootPending] = &wtTrackState{lastReconcileAt: env.now.Add(-10 * time.Minute)}
	w.tracked[rootOld] = &wtTrackState{lastReconcileAt: env.now.Add(-30 * time.Minute)}
	w.tracked[rootMid] = &wtTrackState{lastReconcileAt: env.now.Add(-20 * time.Minute)}
	w.tracked[rootNew] = &wtTrackState{lastReconcileAt: env.now.Add(-10 * time.Minute)}
	midBefore := w.tracked[rootMid].lastReconcileAt
	newBefore := w.tracked[rootNew].lastReconcileAt

	// Round 1: two slots (wtMaxConcurrent). The pending scope takes the
	// priority slot, then the oldest regular scope; the younger two stay
	// due — and un-stamped.
	w.round(context.Background())
	first := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case r := <-started:
			first[r] = true
		case <-time.After(5 * time.Second):
			t.Fatal("expected two dispatches in round 1")
		}
	}
	if !first[rootPending] || !first[rootOld] {
		t.Fatalf("round 1 must dispatch the pending scope and the oldest regular scope, got %v", first)
	}
	if !w.tracked[rootMid].lastReconcileAt.Equal(midBefore) {
		t.Fatal("a due scope that missed the slots must not be stamped as reconciled")
	}
	if !w.tracked[rootNew].lastReconcileAt.Equal(newBefore) {
		t.Fatal("a due scope that missed the slots must not be stamped as reconciled")
	}

	// waitInflight waits (bounded, polling the watcher's own state) until the
	// number of in-flight scopes matches — the semaphore slot is freed right
	// after the inflight marker is dropped.
	waitInflight := func(expect int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			w.mu.Lock()
			n := len(w.inflight)
			w.mu.Unlock()
			if n == expect {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for inflight=%d (still %d)", expect, n)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}

	// No clock advance: free one slot and tick — the age-ordered next scope
	// must be dispatched immediately (not after a full interval).
	release <- struct{}{}
	waitInflight(1)
	w.round(context.Background())
	select {
	case r := <-started:
		if r != rootMid {
			t.Fatalf("the oldest remaining due scope must be dispatched next, got %q", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a due scope must be dispatched on the next tick after a slot frees")
	}
	if !w.tracked[rootNew].lastReconcileAt.Equal(newBefore) {
		t.Fatal("the last scope still has no slot: it must stay due and un-stamped")
	}

	// Free the remaining two slots: the last scope goes on the next tick.
	release <- struct{}{}
	release <- struct{}{}
	waitInflight(0)
	w.round(context.Background())
	select {
	case r := <-started:
		if r != rootNew {
			t.Fatalf("the last due scope must be dispatched once a slot frees, got %q", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the last due scope never dispatched")
	}
	// Drain the last gate so its goroutine finishes cleanly: a second round
	// with nothing due must not re-dispatch any of them.
	release <- struct{}{}
	w.round(context.Background())
	select {
	case r := <-started:
		t.Fatalf("no scope should be re-dispatched while its fresh stamp holds: got %q", r)
	case <-time.After(100 * time.Millisecond):
	}
}
