package cli

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// wtDispatchGate returns a gate that records the root into done (once) and
// then blocks until release is closed — freezing one of the concurrency
// slots so a test can observe exactly which roots filled them.
func wtDispatchGate(done chan<- string, release <-chan struct{}) func(string) {
	var once sync.Once
	return func(root string) {
		once.Do(func() { done <- root })
		<-release
	}
}

// wtWaitDispatched waits for n dispatch records with a timeout and returns
// them.
func wtWaitDispatched(t *testing.T, done <-chan string, n int) []string {
	t.Helper()
	var got []string
	deadline := time.After(5 * time.Second)
	for len(got) < n {
		select {
		case root := <-done:
			got = append(got, root)
		case <-deadline:
			t.Fatalf("timed out waiting for %d dispatches, got %v", n, got)
		}
	}
	return got
}

// TestWTSSchedulingNewWorktreeFirst covers §SPEC-010's priority face: newly
// discovered worktrees and pending (not-yet-built) scopes take the dispatch
// slots before ready ones, so a fresh worktree never queues behind
// steady-state reconciliations. The gates freeze the first two slots, making
// the set of roots that filled them deterministic.
func TestWTSSchedulingNewWorktreeFirst(t *testing.T) {
	// Scenario A: a new discovery competing in a round where two ready
	// worktrees are already due — the new one must fill a first-slot pair.
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	rootReady1 := scanRoot + "/task-1/workdir/repo-ready1"
	rootReady2 := scanRoot + "/task-2/workdir/repo-ready2"
	rootNew := scanRoot + "/task-3/workdir/repo-new"
	for _, r := range []string{rootReady1, rootReady2, rootNew} {
		env.dirs[r] = true
		env.origins[r] = "github.com/tadki/dev-forge"
	}
	env.allowed["github.com/tadki/dev-forge"] = true
	env.withData[rootReady1] = true
	env.withData[rootReady2] = true
	// Under the registry-driven adoption rule the established scopes answer
	// "holds data" through their ready state, not through a store probe.
	env.registryStates[rootReady1] = "ready"
	env.registryStates[rootReady2] = "ready"
	env.lockHeld[taskDirFor(rootNew)] = true

	w := wtNewTestWatcher(scanRoot, env)
	w.round(context.Background()) // debounce sighting 1; ready pair adopted idle at t0

	// Advance past the idle cadence, then run the round where rootNew's
	// debounce completes: the new discovery and the two ready reconciliations
	// compete in the SAME round, and the new one must take a first dispatch
	// slot.
	env.now = env.now.Add(6 * time.Minute)

	release := make(chan struct{})
	done := make(chan string, 3)
	env.mu.Lock()
	env.appendGates = map[string]func(string){
		rootNew:    wtDispatchGate(done, release),
		rootReady1: wtDispatchGate(done, release),
		rootReady2: wtDispatchGate(done, release),
	}
	env.mu.Unlock()

	roundDone := make(chan struct{})
	go func() {
		w.round(context.Background())
		close(roundDone)
	}()

	firstTwo := wtWaitDispatched(t, done, 2)
	close(release)
	<-roundDone

	firstTwoSet := map[string]bool{firstTwo[0]: true, firstTwo[1]: true}
	if !firstTwoSet[rootNew] {
		t.Fatalf("the newly discovered worktree must fill one of the first two dispatch slots, first two=%v", firstTwo)
	}
	if firstTwoSet[rootReady2] {
		t.Fatalf("the ready worktree %s must not be dispatched before the new discovery, first two=%v", rootReady2, firstTwo)
	}

	// Scenario B: a pending tracked scope must precede ready ones even with
	// no new discovery this round.
	envB := newWTFakeEnv()
	scanRootB := filepath.ToSlash(filepath.Clean(t.TempDir()))
	rootPending := scanRootB + "/task-4/workdir/repo-pending"
	rootReadyB := scanRootB + "/task-5/workdir/repo-ready"
	rootReadyB2 := scanRootB + "/task-6/workdir/repo-ready2"
	for _, r := range []string{rootPending, rootReadyB, rootReadyB2} {
		envB.dirs[r] = true
		envB.origins[r] = "github.com/tadki/dev-forge"
		envB.withData[r] = true
	}
	envB.allowed["github.com/tadki/dev-forge"] = true
	envB.registryStates = map[string]string{
		rootPending: "pending",
		rootReadyB:  "ready",
		rootReadyB2: "ready",
	}

	wB := wtNewTestWatcher(scanRootB, envB)
	wB.round(context.Background()) // all three adopted (inactive, with data)
	envB.now = envB.now.Add(6 * time.Minute)

	releaseB := make(chan struct{})
	doneB := make(chan string, 3)
	envB.mu.Lock()
	envB.appendGates = map[string]func(string){
		rootPending: wtDispatchGate(doneB, releaseB),
		rootReadyB:  wtDispatchGate(doneB, releaseB),
		rootReadyB2: wtDispatchGate(doneB, releaseB),
	}
	envB.mu.Unlock()

	roundDoneB := make(chan struct{})
	go func() {
		wB.round(context.Background())
		close(roundDoneB)
	}()

	firstTwoB := wtWaitDispatched(t, doneB, 2)
	close(releaseB)
	<-roundDoneB

	setB := map[string]bool{firstTwoB[0]: true, firstTwoB[1]: true}
	if !setB[rootPending] {
		t.Fatalf("the pending scope must fill one of the first two dispatch slots, first two=%v", firstTwoB)
	}
	if setB[rootReadyB2] {
		t.Fatalf("the ready worktree %s must not be dispatched before the pending scope, first two=%v", rootReadyB2, firstTwoB)
	}
}

// TestWTSSchedulingIntervalsDefaults covers §SPEC-010's cadence face: the
// discovery tick defaults to 1s, the active reconcile cadence to 10s, the
// idle cadence to 5m, and the idle-TTL fallback to 24h; non-positive values
// for the cadence flags are rejected before any store connection.
func TestWTSSchedulingIntervalsDefaults(t *testing.T) {
	cases := []struct {
		flag string
		want time.Duration
	}{
		{"discovery-interval", 1 * time.Second},
		{"scan-interval", 10 * time.Second},
		{"idle-interval", 5 * time.Minute},
		{"confirm-interval", 5 * time.Second},
		{"idle-ttl", 24 * time.Hour},
	}
	for _, tc := range cases {
		f := watchWorktreesCmd.Flags().Lookup(tc.flag)
		if f == nil {
			t.Fatalf("--%s flag missing on watch-worktrees", tc.flag)
		}
		got, err := time.ParseDuration(f.DefValue)
		if err != nil {
			t.Fatalf("--%s default %q is not a duration: %v", tc.flag, f.DefValue, err)
		}
		if got != tc.want {
			t.Fatalf("--%s default = %s, want %s", tc.flag, got, tc.want)
		}
	}

	// Non-positive cadences fail loud before any workspace/store setup: run
	// against a sandbox HOME with no workspace config so a guard bypass would
	// surface as a config error instead of the expected duration error.
	t.Setenv("HOME", t.TempDir())
	t.Setenv("USERPROFILE", t.TempDir())
	for _, tc := range []struct {
		flag  string
		value string
	}{
		{"scan-interval", "0s"},
		{"idle-interval", "-1s"},
		{"confirm-interval", "0s"},
		{"discovery-interval", "0s"},
		{"idle-ttl", "0s"},
	} {
		var out bytes.Buffer
		rootCmd.SetOut(&out)
		rootCmd.SetErr(&out)
		rootCmd.SetArgs([]string{"watch-worktrees", "--" + tc.flag, tc.value})
		err := rootCmd.Execute()
		rootCmd.SetArgs(nil)
		rootCmd.SetOut(nil)
		rootCmd.SetErr(nil)
		if err == nil {
			t.Fatalf("--%s %s must be rejected", tc.flag, tc.value)
		}
		if !strings.Contains(err.Error(), "positive duration") {
			t.Fatalf("--%s %s must fail with the duration guard, got: %v", tc.flag, tc.value, err)
		}
		if strings.Contains(err.Error(), "workspace config") {
			t.Fatalf("--%s %s must be rejected before config loading, got: %v", tc.flag, tc.value, err)
		}
	}
}

// TestWTSSchedulingIdleSweepCadence covers §SPEC-010's sweep face: the idle
// sweep runs at most once per sweep window (60s) even when rounds tick every
// second, so the registry is polled for 24-hour-idle scopes at a bounded
// cadence.
func TestWTSSchedulingIdleSweepCadence(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	env.allowed["github.com/tadki/dev-forge"] = true
	// A scope that stays visible and active for the whole window.
	root := scanRoot + "/task-x/workdir/repo-x"
	env.dirs[root] = true
	env.origins[root] = "github.com/tadki/dev-forge"
	env.lockHeld[taskDirFor(root)] = true

	w := wtNewTestWatcher(scanRoot, env)
	for i := 0; i < 70; i++ { // 70 rounds at 1s each spans the 60s window twice
		w.round(context.Background())
		env.now = env.now.Add(1 * time.Second)
	}

	if got := env.sweepCount(); got != 2 {
		t.Fatalf("70 one-second rounds must trigger exactly 2 sweeps (window start + first 60s boundary), got %d", got)
	}
	wtWaitReconciledRoot(t, env, root) // H1: dispatch is async
	if env.reconcileCount(root) < 1 {
		t.Fatal("the active worktree must still reconcile during the window")
	}
}
