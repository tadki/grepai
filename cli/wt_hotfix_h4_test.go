package cli

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// wtWaitSlots polls (bounded) until the worker semaphore holds exactly the
// expected number of occupied slots — the token count, unlike the inflight
// map, reflects a slot's release no matter which guard is in place.
func wtWaitSlots(t *testing.T, w *wtWatcher, expect int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if len(w.sem) == expect {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d occupied slots (currently %d)", expect, len(w.sem))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestWTSSchedulingActiveScopeBeatsIdleHerd covers §SPEC-032(a): when dozens
// of idle worktrees are due at the same moment and an active worktree's
// regular reconcile is also due (its 10-second cadence elapsed since the last
// reconcile), the active worktree takes the first slot that frees — ahead of
// every idle scope — instead of queueing behind the whole idle herd.
func TestWTSSchedulingActiveScopeBeatsIdleHerd(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	env.allowed["github.com/tadki/dev-forge"] = true

	const herdSize = 30
	herd := make([]string, 0, herdSize)
	for i := 0; i < herdSize; i++ {
		r := fmt.Sprintf("%s/task-idle-%02d/workdir/repo-idle-%02d", scanRoot, i, i)
		herd = append(herd, r)
		env.dirs[r] = true
		env.origins[r] = "github.com/tadki/dev-forge"
		env.registryStates[r] = "ready"
	}
	rootActive := scanRoot + "/task-active/workdir/repo-active"
	env.dirs[rootActive] = true
	env.origins[rootActive] = "github.com/tadki/dev-forge"
	env.registryStates[rootActive] = "ready"
	env.lockHeld[taskDirFor(rootActive)] = true // the owning task is live

	// Every dispatch blocks until the test releases its token, so the worker
	// slots stay exactly as occupied as the test makes them.
	started := make(chan string, herdSize+8)
	release := make(chan struct{}, herdSize+8)
	env.mu.Lock()
	env.appendGates = map[string]func(string){}
	for _, r := range append(append([]string{}, herd...), rootActive) {
		env.appendGates[r] = func(root string) {
			started <- root
			<-release
		}
	}
	env.mu.Unlock()
	t.Cleanup(func() { close(release) })

	w := wtNewTestWatcher(scanRoot, env)
	env.mu.Lock()
	t0 := env.now
	env.mu.Unlock()
	// The idle herd is long due (last reconciled 20 minutes ago); the active
	// scope was reconciled just now, so only the herd is due at first.
	for _, r := range herd {
		w.tracked[r] = &wtTrackState{lastReconcileAt: t0.Add(-20 * time.Minute)}
	}
	w.tracked[rootActive] = &wtTrackState{lastReconcileAt: t0}

	// Wave 1: both worker slots are taken by idle-herd scopes.
	w.round(context.Background())
	first := wtWaitDispatched(t, started, 2)
	for _, r := range first {
		if r == rootActive {
			t.Fatalf("the active scope is not due yet; the idle herd must fill the first two slots, got %v", first)
		}
	}
	wtWaitSlots(t, w, 2)

	// Ten seconds on: the active scope's 10-second cadence has elapsed — it
	// is due now, while the herd is still due and both slots are still held.
	env.mu.Lock()
	env.now = env.now.Add(10 * time.Second)
	env.mu.Unlock()
	w.round(context.Background())
	select {
	case r := <-started:
		t.Fatalf("no slot is free: nothing may be dispatched, got %q", r)
	default:
	}

	// Free one slot: the very next dispatch must be the active scope, ahead
	// of every due idle scope.
	release <- struct{}{}
	wtWaitSlots(t, w, 1)
	w.round(context.Background())
	select {
	case r := <-started:
		if r != rootActive {
			t.Fatalf("with a slot free the due active scope must be dispatched first, before every idle scope; got %q", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no scope was dispatched after a slot freed")
	}
}

// idleOffsetsFrom drives 1-second rounds until every listed scope has had its
// first dispatch, and returns each root's dispatch time measured from t0.
func idleOffsetsFrom(t *testing.T, w *wtWatcher, env *wtFakeEnv, roots []string, t0 time.Time, idleInterval time.Duration) map[string]time.Duration {
	t.Helper()
	remaining := map[string]bool{}
	for _, r := range roots {
		remaining[r] = true
	}
	dispatchedAt := map[string]time.Time{}
	limit := int((2*idleInterval + 2*time.Minute) / time.Second)
	for i := 0; i < limit && len(remaining) > 0; i++ {
		w.round(context.Background())
		// Wait (bounded wall-clock) for the dispatched tasks to free their
		// slots before advancing the fake clock: fake ticks advance instantly,
		// so an async slot release would otherwise surface as fake-time noise
		// in the observed due offsets.
		wtWaitSlots(t, w, 0)
		w.mu.Lock()
		for r := range remaining {
			if ts, ok := w.tracked[r]; ok && !ts.lastReconcileAt.IsZero() && ts.lastReconcileAt.After(t0) {
				dispatchedAt[r] = ts.lastReconcileAt
				delete(remaining, r)
			}
		}
		w.mu.Unlock()
		env.mu.Lock()
		env.now = env.now.Add(time.Second)
		env.mu.Unlock()
	}
	if len(remaining) > 0 {
		t.Fatalf("timed out waiting for %d idle scopes to dispatch, never due: %v", len(remaining), remaining)
	}
	offsets := map[string]time.Duration{}
	for r, at := range dispatchedAt {
		offsets[r] = at.Sub(t0)
	}
	return offsets
}

// wtAssertIdleDueStaggered checks one batch's observed idle due offsets: the
// next idle due moments must be staggered (not all on the same tick), stay
// within the symmetric phase window around the cadence, and keep the average
// at the cadence (not denser, not sparser).
func wtAssertIdleDueStaggered(t *testing.T, label string, offsets map[string]time.Duration, idleInterval time.Duration) {
	t.Helper()
	halfWindow := idleInterval / 5 // matches wtIdleScopePhase's ±idleInterval/5
	var minOff, maxOff, sum time.Duration
	first := true
	for r, off := range offsets {
		if off < idleInterval-halfWindow-time.Second || off > idleInterval+halfWindow+30*time.Second {
			t.Fatalf("%s: %s came due %s after the batch stamp, want within [%s, %s]",
				label, r, off, idleInterval-halfWindow, idleInterval+halfWindow)
		}
		if first || off < minOff {
			minOff = off
		}
		if first || off > maxOff {
			maxOff = off
		}
		first = false
		sum += off
	}
	if spread := maxOff - minOff; spread < idleInterval/5 {
		t.Fatalf("%s: the idle batch came due clustered: spread %s over %d scopes (min %s, max %s), want ≥ %s staggered",
			label, spread, len(offsets), minOff, maxOff, idleInterval/5)
	}
	mean := sum / time.Duration(len(offsets))
	if mean < idleInterval-25*time.Second || mean > idleInterval+25*time.Second {
		t.Fatalf("%s: the average idle due offset is %s, want it at the cadence %s (±25s) so the average cadence never gets denser",
			label, mean, idleInterval)
	}
}

// TestWTSSchedulingIdleDueStaggered covers §SPEC-032(b): a batch of idle
// scopes adopted at one restart instant, or reconciled in the same round,
// must not come due together one idle interval later. Each idle scope carries
// a deterministic symmetric per-scope phase (±idleInterval/5), so the next
// due moments are staggered while the average cadence across scopes stays
// exactly idleInterval — the phase widens nothing on average and never makes
// the idle cadence denser.
func TestWTSSchedulingIdleDueStaggered(t *testing.T) {
	const idleInterval = 5 * time.Minute
	const batchSize = 32

	t.Run("same round batch", func(t *testing.T) {
		env := newWTFakeEnv()
		scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
		env.allowed["github.com/tadki/dev-forge"] = true
		roots := make([]string, 0, batchSize)
		for i := 0; i < batchSize; i++ {
			r := fmt.Sprintf("%s/task-batch-%02d/workdir/repo-batch-%02d", scanRoot, i, i)
			roots = append(roots, r)
			env.dirs[r] = true
			env.origins[r] = "github.com/tadki/dev-forge"
			env.registryStates[r] = "ready"
		}
		w := wtNewTestWatcher(scanRoot, env)
		env.mu.Lock()
		t0 := env.now
		env.mu.Unlock()
		// One round dispatched the whole batch: every scope was stamped with
		// the same instant.
		for _, r := range roots {
			w.tracked[r] = &wtTrackState{lastReconcileAt: t0}
		}
		offsets := idleOffsetsFrom(t, w, env, roots, t0, idleInterval)
		wtAssertIdleDueStaggered(t, "same-round batch", offsets, idleInterval)
	})

	t.Run("restart adoption", func(t *testing.T) {
		env := newWTFakeEnv()
		scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
		env.allowed["github.com/tadki/dev-forge"] = true
		roots := make([]string, 0, batchSize)
		for i := 0; i < batchSize; i++ {
			r := fmt.Sprintf("%s/task-restart-%02d/workdir/repo-restart-%02d", scanRoot, i, i)
			roots = append(roots, r)
			env.dirs[r] = true
			env.origins[r] = "github.com/tadki/dev-forge"
			env.registryStates[r] = "ready"
		}
		w := wtNewTestWatcher(scanRoot, env)
		env.mu.Lock()
		t0 := env.now
		env.mu.Unlock()
		// A restart adopts every idle scope with the same instant stamp.
		w.rebuildTracked(context.Background())
		for _, r := range roots {
			if ts, ok := w.tracked[r]; !ok || !ts.lastReconcileAt.Equal(t0) {
				t.Fatalf("premise: restart adoption must track %s with the restart instant, tracked=%v", r, ok)
			}
		}
		offsets := idleOffsetsFrom(t, w, env, roots, t0, idleInterval)
		wtAssertIdleDueStaggered(t, "restart adoption", offsets, idleInterval)
	})
}
