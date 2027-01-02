package mcp

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"
)

// W5 maintenance step budget tests.
//
// Timing-sensitive expectations use the injected s.maint.mergeSlice /
// s.maint.incrementalVacuum seams, so CI load cannot flake them: Go timers never
// fire early, so an injected slice that sleeps D cannot finish before D. A step
// reads the database before its first slice, which took 60ms+ under load, so
// test budgets are 300ms-900ms and injected work is sized so the budget is
// provably spent by the time a slice ends (or the test holds the slice until it
// is). Real SQLite merge/vacuum statements only appear in convergence, rollback
// and recovery tests, whose bounds guard against livelock only.

const (
	// wtMaintW5BudgetDefault is the specified default soft step budget.
	wtMaintW5BudgetDefault = 5 * time.Second
	// wtMaintW5LogInterval is the specified step-log throttle interval.
	wtMaintW5LogInterval = 10 * time.Second
)

func wtMaintW5StepLogLines(out string) []string {
	var lines []string
	for _, ln := range strings.Split(out, "\n") {
		if strings.Contains(ln, "worktree lexical maintenance: step ") {
			lines = append(lines, ln)
		}
	}
	return lines
}

// wtMaintW5ChurnedSyncer builds a small churned lexical DB for budget tests.
func wtMaintW5ChurnedSyncer(t *testing.T, ctx context.Context) *worktreeFTSSyncer {
	t.Helper()
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, t.TempDir()+"/worktrees_fts.sqlite")
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	wtMaintChurn(t, ctx, s)
	return s
}

func wtMaintW5AssertNoStepLine(t *testing.T, lb *lockedLogBuffer, why string) {
	t.Helper()
	if lines := wtMaintW5StepLogLines(lb.String()); len(lines) != 0 {
		t.Fatalf("%s: no step line may be logged, got %v", why, lines)
	}
}

func TestWTFTSMaintainW5BudgetDefaults(t *testing.T) {
	if wtFTSMaintStepBudget != wtMaintW5BudgetDefault || wtFTSMaintStepLogInterval != wtMaintW5LogInterval {
		t.Fatalf("constants not as specified: budget=%v logInterval=%v", wtFTSMaintStepBudget, wtFTSMaintStepLogInterval)
	}
	if wtFTSMaintMergeSliceHardTimeout < 10*time.Second || wtFTSMaintMergeSliceHardTimeout > 5*time.Minute {
		t.Fatalf("slice hard timeout must be a generous backstop, got %v", wtFTSMaintMergeSliceHardTimeout)
	}
	var zero wtFTSMaintState
	if zero.stepBudgetFn() != wtFTSMaintStepBudget {
		t.Fatalf("zero stepBudgetFn = %v, want %v", zero.stepBudgetFn(), wtFTSMaintStepBudget)
	}
	if zero.sliceHardTimeoutFn() != wtFTSMaintMergeSliceHardTimeout {
		t.Fatalf("zero sliceHardTimeoutFn = %v, want %v", zero.sliceHardTimeoutFn(), wtFTSMaintMergeSliceHardTimeout)
	}
	if zero.incrementalVacuumFn() == nil {
		t.Fatal("zero incrementalVacuumFn must fall back to the real vacuum")
	}
	custom := wtFTSMaintState{stepBudget: time.Second, sliceHardTimeout: 2 * time.Second}
	if custom.stepBudgetFn() != time.Second || custom.sliceHardTimeoutFn() != 2*time.Second {
		t.Fatalf("explicit values ignored: (%v, %v)", custom.stepBudgetFn(), custom.sliceHardTimeoutFn())
	}
}

// TestWTFTSMaintainW5DefaultStepBudgetBoundsSliceCount: with the default
// settings the step must stop starting slices once the default budget is
// spent. Without a budget (code before W5) all four slices start.
func TestWTFTSMaintainW5DefaultStepBudgetBoundsSliceCount(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	s.maint.mergeSlicesPerStep = 4
	s.maint.mergePages = 16
	calls := 0
	s.maint.mergeSlice = func(c context.Context, _ *sql.Conn, _ int, _ bool) (bool, error) {
		calls++
		time.Sleep(1800 * time.Millisecond) // starts at >=0, 1.8s, 3.6s (<5s budget); the 4th would start at >=5.4s
		return false, c.Err()
	}

	if err := s.maintainOnce(ctx); err != nil {
		t.Fatalf("budget yield must not be an error: %v", err)
	}
	if calls < 2 || calls >= s.maint.mergeSlicesPerStep {
		t.Fatalf("default soft budget did not bound slice starts: got %d calls, want >=2 and <4", calls)
	}
	sp := wtMaintReadSpace(t, ctx, s)
	if sp.CycleSlices != int64(calls) || !s.maint.maintRetryAt.IsZero() {
		t.Fatalf("ledger must record completed slices and a budget yield must not back off: %+v calls=%d", sp, calls)
	}
}

func TestWTFTSMaintainW5StepBudgetStopsStartingSlicesWhenSpent(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	s.maint.mergeSlicesPerStep = 10
	s.maint.mergePages = 16
	s.maint.stepBudget = 900 * time.Millisecond
	calls := 0
	s.maint.mergeSlice = func(context.Context, *sql.Conn, int, bool) (bool, error) {
		calls++
		time.Sleep(200 * time.Millisecond) // slice k starts at >=(k-1)*200ms: the 6th (>=1s) never starts in 900ms
		return false, nil
	}

	if err := s.maintainOnce(ctx); err != nil {
		t.Fatalf("budget yield must not be an error: %v", err)
	}
	// Slice 1 always starts (the budget is 900ms, far above step setup); it ends
	// at >=200ms, so slice 2 starts as long as setup took less than ~700ms.
	// Slices never start past the budget, so the 6th can never start.
	if calls < 2 || calls > 5 {
		t.Fatalf("expected the 900ms budget to allow 2-5 slices out of 10, got %d", calls)
	}
	sp := wtMaintReadSpace(t, ctx, s)
	if !sp.Compacting || sp.CycleSlices != int64(calls) {
		t.Fatalf("ledger must record exactly the finished slices and keep the cycle open: %+v calls=%d", sp, calls)
	}
	if !s.maint.maintRetryAt.IsZero() {
		t.Fatalf("budget yield must not arm the error backoff: maintRetryAt=%v", s.maint.maintRetryAt)
	}
}

// wtMaintW5HoldFirstSlice installs a merge stub whose first slice signals when
// it starts, stays in flight until released, and then reports the context error
// it saw. calls counts every slice the step started.
func wtMaintW5HoldFirstSlice(s *worktreeFTSSyncer) (started, release chan struct{}, inFlightErr <-chan error, calls *int) {
	n := 0
	started, release = make(chan struct{}), make(chan struct{})
	errc := make(chan error, 1)
	s.maint.mergeSlice = func(c context.Context, _ *sql.Conn, _ int, _ bool) (bool, error) {
		n++
		if n == 1 {
			close(started)
			select { // stay in flight until the test has let the budget pass
			case <-release:
			case <-time.After(10 * time.Second):
				return false, errors.New("test: in-flight slice was never released")
			}
			errc <- c.Err()
		}
		return false, nil
	}
	return started, release, errc, &n
}

func TestWTFTSMaintainW5StepBudgetDoesNotInterruptInFlightSlice(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	s.maint.mergeSlicesPerStep = 4
	s.maint.mergePages = 16
	s.maint.stepBudget = 400 * time.Millisecond
	started, release, inFlightErr, calls := wtMaintW5HoldFirstSlice(s)

	done := make(chan error, 1)
	go func() { done <- s.maintainOnce(ctx) }()
	select {
	case <-started:
	case <-time.After(15 * time.Second):
		t.Fatal("the first slice never started")
	}
	time.Sleep(900 * time.Millisecond) // the 400ms budget started before the slice, so it has now expired
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the in-flight slice must finish without seeing the budget expire: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("maintainOnce did not return after releasing the in-flight slice")
	}
	if err := <-inFlightErr; err != nil {
		t.Fatalf("the in-flight slice saw its own context canceled by the soft budget: %v", err)
	}
	if *calls != 1 {
		t.Fatalf("expected exactly one slice in this budgeted step, got %d", *calls)
	}
	if sp := wtMaintReadSpace(t, ctx, s); sp.CycleSlices != 1 {
		t.Fatalf("the finished in-flight slice must be recorded in the ledger: %+v", sp)
	}
}

func TestWTFTSMaintainW5StepBudgetYieldsAndConvergesCycle(t *testing.T) {
	ctx := wtCompactCtx(t, 90*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	s.maint.mergeSlicesPerStep = 50
	s.maint.mergePages = 4
	s.maint.stepBudget = 20 * time.Millisecond
	realMerge := s.maint.mergeSliceFn()
	s.maint.mergeSlice = func(c context.Context, conn *sql.Conn, pages int, first bool) (bool, error) {
		time.Sleep(5 * time.Millisecond) // at most ~4 slices fit one 20ms window
		return realMerge(c, conn, pages, first)
	}

	mark := wtMaintReadSpace(t, ctx, s).DeletedBytes
	steps := 0
	for steps = 1; steps <= 2000; steps++ {
		if err := s.maintainOnce(ctx); err != nil {
			t.Fatalf("step %d: budget yield must not be an error: %v", steps, err)
		}
		if !wtMaintReadSpace(t, ctx, s).Compacting {
			break
		}
	}
	sp := wtMaintReadSpace(t, ctx, s)
	t.Logf("cycle completed in %d budgeted steps", steps)
	if sp.Compacting {
		t.Fatalf("cycle must complete across budgeted steps: %+v", sp)
	}
	if steps < 2 {
		t.Fatalf("a 20ms budget must force more than one step for this cycle, got %d", steps)
	}
	if sp.CompactedDeletedBytes != mark || sp.CycleSlices != 0 {
		t.Fatalf("finished cycle must close the ledger over its mark: %+v (mark %d)", sp, mark)
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
}

// A slice running past the per-slice hard timeout fails the step with an
// identifiable timeout error, goes through logError only, arms the existing
// error backoff (no tight retry loop) and leaves the ledger untouched; after
// the backoff the cycle completes.
// wtMaintW5AssertBackoffThenClose: nothing runs during the error backoff; once
// it passes, the cycle closes with a finishing slice. calls counts slices.
func wtMaintW5AssertBackoffThenClose(t *testing.T, ctx, mctx context.Context, s *worktreeFTSSyncer, clock *time.Time, calls *int) {
	t.Helper()
	s.maint.mergeSlice = func(context.Context, *sql.Conn, int, bool) (bool, error) {
		*calls++
		return true, nil
	}
	s.maintainStep(mctx)
	if *calls != 1 {
		t.Fatalf("merge ran during the error backoff: calls=%d, want 1", *calls)
	}
	*clock = clock.Add(wtFTSMaintErrorRetryInterval + time.Second)
	s.maintainStep(mctx)
	if *calls != 2 {
		t.Fatalf("merge must resume after the backoff: calls=%d, want 2", *calls)
	}
	if sp := wtMaintReadSpace(t, ctx, s); sp.Compacting {
		t.Fatalf("cycle must close once its slice reports finished: %+v", sp)
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
}

// A slice running past the per-slice hard timeout fails the step with an
// identifiable timeout error, goes through logError only, arms the existing
// error backoff (no tight retry loop) and leaves the ledger untouched; after
// the backoff the cycle completes.
func TestWTFTSMaintainW5MergeSliceHardTimeoutBacksOffAndRecovers(t *testing.T) {
	ctx := wtCompactCtx(t, 120*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	s.maint.mergeSlicesPerStep = 1
	s.maint.mergePages = 16
	s.maint.sliceHardTimeout = 10 * time.Second
	if err := s.maintainOnce(ctx); err != nil {
		t.Fatalf("open cycle: %v", err)
	}
	opened := wtMaintReadSpace(t, ctx, s)

	clock := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	s.maint.now = func() time.Time { return clock }
	s.maint.sliceHardTimeout = 30 * time.Millisecond
	calls := 0
	endedByCtx := false
	s.maint.mergeSlice = func(c context.Context, _ *sql.Conn, _ int, _ bool) (bool, error) {
		calls++
		select { // only the hard timeout may end this slice; without one the test fails instead of hanging
		case <-c.Done():
			endedByCtx = true
			return false, c.Err()
		case <-time.After(2 * time.Second):
			return false, errors.New("test: the slice context was never capped")
		}
	}

	lb := captureSee1827Log(t)
	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.maintainStep(mctx)
	if calls != 1 || !endedByCtx {
		t.Fatalf("the slice must be ended by its own hard-capped context (calls=%d endedByCtx=%v)", calls, endedByCtx)
	}
	logged := lb.String()
	if !strings.Contains(logged, "worktree lexical maintenance failed") || !strings.Contains(logged, "merge slice hard timeout") {
		t.Fatalf("a hard-cap failure must be logged by logError as a merge slice hard timeout, got %q", logged)
	}
	wtMaintW5AssertNoStepLine(t, lb, "failed step")
	if s.maint.maintRetryAt.IsZero() || !s.maint.maintRetryAt.After(clock) {
		t.Fatalf("a hard-capped slice must arm the error backoff: maintRetryAt=%v", s.maint.maintRetryAt)
	}
	if after := wtMaintReadSpace(t, ctx, s); after != opened {
		t.Fatalf("a failed slice must leave the ledger untouched: %+v -> %+v", opened, after)
	}
	wtMaintW5AssertBackoffThenClose(t, ctx, mctx, s, &clock, &calls)
}

func TestWTFTSMaintainW5ParentCancelDuringSliceDoesNotBackOffOrLog(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	s.maint.mergeSlicesPerStep = 1
	s.maint.mergePages = 16
	s.maint.sliceHardTimeout = 5 * time.Second

	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.maint.mergeSlice = func(context.Context, *sql.Conn, int, bool) (bool, error) {
		cancel() // stop() cancels the maintenance context while the slice runs
		return false, errors.New("driver: statement interrupted")
	}

	lb := captureSee1827Log(t)
	s.maintainStep(mctx)
	if !s.maint.maintRetryAt.IsZero() {
		t.Fatalf("parent cancellation must not arm the error backoff: maintRetryAt=%v", s.maint.maintRetryAt)
	}
	if strings.Contains(lb.String(), "worktree lexical maintenance failed") {
		t.Fatalf("parent cancellation must not be logged as a failure: %q", lb.String())
	}
	wtMaintW5AssertNoStepLine(t, lb, "canceled step")
	if sp := wtMaintReadSpace(t, ctx, s); sp.CycleSlices != 0 {
		t.Fatalf("an aborted slice must not be recorded as progress: %+v", sp)
	}
}

// Incremental vacuum keeps the pages it already returned when interrupted, so
// it runs under the step budget: when the budget expires maintainStep returns
// cleanly, logs the step as yielded (never as a failure) and does not back off.
// wtMaintW5AssertRealVacuumStillWorks drops the vacuum stub and runs one real
// incremental vacuum on the same file.
func wtMaintW5AssertRealVacuumStillWorks(t *testing.T, ctx, mctx context.Context, s *worktreeFTSSyncer) {
	t.Helper()
	s.maint.incrementalVacuum = nil
	s.maint.stepBudget = 10 * time.Second
	if err := s.maintainOnce(mctx); err != nil {
		t.Fatalf("real incremental vacuum after a budget yield failed: %v", err)
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
}

func TestWTFTSMaintainW5BudgetInterruptsVacuumWithoutError(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	wtCompactApplyRevision(t, ctx, s, 0, 10, 99, 600) // shrinks scope 0, leaving free pages
	wtCompactCheckpoint(t, ctx, s.db)
	wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
	if free := wtMaintStats(t, ctx, s).FreelistPages; free < 2 {
		t.Fatalf("need free pages above the floor for this test, freelist=%d", free)
	}
	s.maint.vacuumFloorPages = 1
	s.maint.vacuumPages = 500
	s.maint.stepBudget = 400 * time.Millisecond

	vacCalls := 0
	s.maint.incrementalVacuum = func(c context.Context, _ *sql.Conn, _ int64) error {
		vacCalls++
		select { // bounded so a missing budget fails fast instead of hanging
		case <-c.Done():
			return c.Err()
		case <-time.After(10 * time.Second):
			return errors.New("test: the vacuum context was never bounded by the step budget")
		}
	}
	clock := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	s.maint.now = func() time.Time { return clock }

	lb := captureSee1827Log(t)
	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.maintainStep(mctx)

	if vacCalls != 1 {
		t.Fatalf("expected the incremental vacuum to run once, got %d", vacCalls)
	}
	lines := wtMaintW5StepLogLines(lb.String())
	if len(lines) != 1 || !strings.Contains(lines[0], "yielded=true") || !strings.Contains(lines[0], "vacuum_pages=") {
		t.Fatalf("expected one yielded step line carrying vacuum_pages=, got %v", lines)
	}
	if strings.Contains(lb.String(), "worktree lexical maintenance failed") || !s.maint.maintRetryAt.IsZero() {
		t.Fatalf("a vacuum budget timeout is a yield, not a failure: log=%q maintRetryAt=%v", lb.String(), s.maint.maintRetryAt)
	}
	wtMaintW5AssertRealVacuumStillWorks(t, ctx, mctx, s)
}

func TestWTFTSMaintainW5LegacyUpgradeOutlivesStepBudget(t *testing.T) {
	ctx := wtCompactCtx(t, 120*time.Second)
	path := wtMaintLegacyWithFreePages(t, ctx)
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, path)
	wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
	s.maint.stepBudget = 40 * time.Millisecond

	probes := 0
	s.maint.freeDiskBytes = func(string) (int64, error) {
		probes++
		time.Sleep(150 * time.Millisecond) // the step outlives its 40ms budget before VACUUM starts
		return 1 << 40, nil
	}
	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.maintainOnce(mctx); err != nil {
		t.Fatalf("legacy upgrade must not fail because of the step budget: %v", err)
	}
	if probes != 1 {
		t.Fatalf("upgrade must run once, probed %d times", probes)
	}
	mode, err := wtFTSAutoVacuumMode(ctx, s.db)
	if err != nil {
		t.Fatalf("read auto_vacuum: %v", err)
	}
	if mode != 2 || s.maint.autoVacuumUpgradeFailed {
		t.Fatalf("legacy upgrade must complete regardless of the step budget: mode=%d failed=%v", mode, s.maint.autoVacuumUpgradeFailed)
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
}

func TestWTFTSMaintainW5StepLogsTimedWorkOncePerInterval(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	s.maint.mergeSlicesPerStep = 1
	s.maint.mergePages = 16
	s.maint.mergeSlice = func(context.Context, *sql.Conn, int, bool) (bool, error) {
		return false, nil // instant slice that never finishes the cycle: every step does work
	}
	clock := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	s.maint.now = func() time.Time { return clock }

	lb := captureSee1827Log(t)
	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.maintainStep(mctx)
	s.maintainStep(mctx)
	s.maintainStep(mctx)

	lines := wtMaintW5StepLogLines(lb.String())
	if len(lines) != 1 {
		t.Fatalf("expected 1 maintenance step line within one log interval, got %d", len(lines))
	}
	for _, field := range []string{"elapsed_ms=", "slices=", "vacuum_pages=", "budget_ms=", "kind=", "yielded="} {
		if !strings.Contains(lines[0], field) {
			t.Fatalf("step log line missing %q: %s", field, lines[0])
		}
	}

	clock = clock.Add(wtMaintW5LogInterval + time.Second)
	s.maintainStep(mctx)
	if got := len(wtMaintW5StepLogLines(lb.String())); got != 2 {
		t.Fatalf("after the log interval expected 2 step lines, got %d", got)
	}
}

func TestWTFTSMaintainW5StepLogReportsBudgetYieldThrottled(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	s.maint.mergeSlicesPerStep = 8
	s.maint.mergePages = 16
	s.maint.stepBudget = 300 * time.Millisecond
	s.maint.mergeSlice = func(context.Context, *sql.Conn, int, bool) (bool, error) {
		time.Sleep(500 * time.Millisecond) // > 300ms budget, so each step yields after exactly one slice
		return false, nil
	}
	clock := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	s.maint.now = func() time.Time { return clock }

	lb := captureSee1827Log(t)
	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := 0; i < 3; i++ { // fake clock stays fixed: all 3 yields fall inside one log interval
		s.maintainStep(mctx)
	}
	lines := wtMaintW5StepLogLines(lb.String())
	if len(lines) != 1 {
		t.Fatalf("3 yielding steps inside one log interval must log once, got %d lines: %v", len(lines), lines)
	}
	for _, want := range []string{"kind=merge", "yielded=true", "slices=1", "budget_ms=300", "elapsed_ms=", "vacuum_pages="} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("yield line missing %q: %s", want, lines[0])
		}
	}
	if strings.Contains(lb.String(), "worktree lexical maintenance failed") {
		t.Fatalf("a budget yield must not be logged as a failure: %s", lb.String())
	}
}

func TestWTFTSMaintainW5StepIdleStepsDoNotLog(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, t.TempDir()+"/worktrees_fts.sqlite")
	wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
	wtCompactApplyRevision(t, ctx, s, 0, 10, 0, 300)
	s.maint.freeDiskBytes = func(string) (int64, error) { return 1 << 40, nil }

	lb := captureSee1827Log(t)
	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	s.maint.now = func() time.Time { return clock }
	for i := 0; i < 20; i++ {
		s.maintainStep(mctx)
		clock = clock.Add(time.Hour)
	}
	wtMaintW5AssertNoStepLine(t, lb, "idle steps")
}

// A step skipped because of the error backoff must never log a step line built
// from the previous step's stats, even once the log interval has passed.
func TestWTFTSMaintainW5BackoffStepDoesNotLogStaleStats(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	s.maint.mergeSlicesPerStep = 4
	s.maint.mergePages = 16
	s.maint.stepBudget = 300 * time.Millisecond
	s.maint.mergeSlice = func(context.Context, *sql.Conn, int, bool) (bool, error) {
		time.Sleep(500 * time.Millisecond) // yields with slices=1 logged on the first step
		return false, nil
	}
	clock := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	s.maint.now = func() time.Time { return clock }

	lb := captureSee1827Log(t)
	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.maintainStep(mctx)
	first := wtMaintW5StepLogLines(lb.String())
	if len(first) != 1 || !strings.Contains(first[0], "slices=1") {
		t.Fatalf("expected the first step to log one step line with slices=1, got %v", first)
	}

	clock = clock.Add(wtMaintW5LogInterval + time.Minute) // log throttle would let a line out
	s.maint.maintRetryAt = clock.Add(wtFTSMaintErrorRetryInterval)
	s.maintainStep(mctx)
	if lines := wtMaintW5StepLogLines(lb.String()); len(lines) != 1 {
		t.Fatalf("a step skipped by error backoff must not log stale step stats, got lines: %v", lines)
	}
}

// kind names the stage that yielded or worked: a vacuum-only step that yields
// during vacuum is logged as kind=vacuum with slices=0.
func TestWTFTSMaintainW5StepLogKindNamesYieldingStage(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	wtCompactApplyRevision(t, ctx, s, 0, 10, 99, 600) // free pages for vacuum
	wtCompactCheckpoint(t, ctx, s.db)
	wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio) // compaction not due
	s.maint.vacuumFloorPages = 1
	s.maint.vacuumPages = 500
	s.maint.stepBudget = 400 * time.Millisecond
	s.maint.incrementalVacuum = func(c context.Context, _ *sql.Conn, _ int64) error {
		select {
		case <-c.Done():
			return c.Err()
		case <-time.After(10 * time.Second):
			return errors.New("test: the vacuum context was never bounded by the step budget")
		}
	}
	clock := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	s.maint.now = func() time.Time { return clock }

	lb := captureSee1827Log(t)
	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.maintainStep(mctx)
	lines := wtMaintW5StepLogLines(lb.String())
	if len(lines) != 1 {
		t.Fatalf("expected one yielded vacuum step line, got %v", lines)
	}
	for _, want := range []string{"kind=vacuum", "slices=0", "yielded=true"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("vacuum yield line missing %q: %s", want, lines[0])
		}
	}
}

// yield keeps the first stage recorded on the step (so work done in merge then a
// yield in vacuum logs kind=merge) and always marks yielded=true.
func TestWTFTSMaintainW5YieldKeepsFirstStage(t *testing.T) {
	cases := []struct {
		name      string
		stageDone string
		yieldIn   string
		wantKind  string
	}{
		{"yield in first stage", "", "vacuum", "vacuum"},
		{"merge ran, vacuum yielded", "merge", "vacuum", "merge"},
		{"vacuum ran, vacuum yielded", "vacuum", "vacuum", "vacuum"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := wtFTSMaintState{}
			if tc.stageDone != "" {
				m.lastStep.kind = tc.stageDone
			}
			m.yield(tc.yieldIn)
			if m.lastStep.kind != tc.wantKind || !m.lastStep.yielded {
				t.Fatalf("yield(%q) after kind=%q gave (%q, yielded=%t), want (%q, true)",
					tc.yieldIn, tc.stageDone, m.lastStep.kind, m.lastStep.yielded, tc.wantKind)
			}
		})
	}
}

// A maintenance step entered with an already-canceled context (shutdown) does
// nothing and logs nothing.
func TestWTFTSMaintainW5CancelledStepDoesNoWork(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := wtMaintW5ChurnedSyncer(t, ctx)
	calls := 0
	s.maint.mergeSlice = func(context.Context, *sql.Conn, int, bool) (bool, error) { calls++; return false, nil }
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	lb := captureSee1827Log(t)
	s.maintainStep(cctx)
	if calls != 0 {
		t.Fatalf("a step with an already canceled context must do nothing, ran %d merge slices", calls)
	}
	if lb.String() != "" {
		t.Fatalf("a step with an already canceled context must not log, got %q", lb.String())
	}
}
