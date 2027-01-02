package mcp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	wtMaintTestFloorBytes = 64 << 10 // 64 KiB of estimated stale index
	wtMaintTestRatioPM    = 5        // or 5‰ of live bytes, whichever is larger
	// wtMaintNeverDue* keep compactionDue false for every test-sized ledger, so
	// tests about the legacy upgrade never reach the compaction space guard
	// (which probes free disk space through the same function).
	wtMaintNeverDueFloor = 1 << 30
	wtMaintNeverDueRatio = 1000
)

// wtMaintSetThresholds gives a syncer small, explicit non-zero compaction
// thresholds so tests never fall back to the 128 MiB production default.
func wtMaintSetThresholds(s *worktreeFTSSyncer, floor, ratioPermille int64) {
	s.compactFloorStaleBytes = floor
	s.compactRatioPermille = ratioPermille
}

func wtMaintReadSpace(t *testing.T, ctx context.Context, s *worktreeFTSSyncer) wtFTSSpace {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	sp, err := s.readSpaceLocked(ctx)
	if err != nil {
		t.Fatalf("readSpaceLocked: %v", err)
	}
	return sp
}

func wtMaintStats(t *testing.T, ctx context.Context, s *worktreeFTSSyncer) wtFTSPageStats {
	t.Helper()
	st, err := wtFTSReadPageStats(ctx, s.db)
	if err != nil {
		t.Fatalf("wtFTSReadPageStats: %v", err)
	}
	return st
}

func wtMaintMaintain(t *testing.T, ctx context.Context, s *worktreeFTSSyncer) {
	t.Helper()
	if err := s.maintainOnce(ctx); err != nil {
		t.Fatalf("maintainOnce: %v", err)
	}
}

// wtMaintDrain drives maintainOnce until no cycle is running and returns the
// number of steps taken. It fails on exceeding maxSteps instead of spinning.
func wtMaintDrain(t *testing.T, ctx context.Context, s *worktreeFTSSyncer, maxSteps int) int {
	t.Helper()
	for steps := 1; steps <= maxSteps; steps++ {
		wtMaintMaintain(t, ctx, s)
		if !wtMaintReadSpace(t, ctx, s).Compacting {
			return steps
		}
	}
	t.Fatalf("compaction cycle still running after %d maintainOnce steps", maxSteps)
	return maxSteps
}

// The standard bloat workload: wtMaintChurnScopes scopes of wtMaintChurnRows
// rows rewritten one scope per round through the product's delete+insert
// update path. Sized so the race-enabled test build stays fast.
const (
	wtMaintChurnScopes         = 3
	wtMaintChurnRows           = 50
	wtMaintChurnRoundsDefault  = 4
	wtMaintHeadlineChurnRounds = 8
)

// wtMaintChurn runs the default round count of the standard bloat workload.
func wtMaintChurn(t *testing.T, ctx context.Context, s *worktreeFTSSyncer) (cleanFile, cleanIndex, churnFile, churnIndex int64) {
	t.Helper()
	return wtMaintChurnRounds(t, ctx, s, wtMaintChurnRoundsDefault)
}

// wtMaintChurnRounds is wtMaintChurn with an explicit number of rounds.
func wtMaintChurnRounds(t *testing.T, ctx context.Context, s *worktreeFTSSyncer, rounds int) (cleanFile, cleanIndex, churnFile, churnIndex int64) {
	t.Helper()
	const rowBytes = 600
	for scope := 0; scope < wtMaintChurnScopes; scope++ {
		wtCompactApplyRevision(t, ctx, s, scope, wtMaintChurnRows, 0, rowBytes)
	}
	wtCompactCheckpoint(t, ctx, s.db)
	cleanFile, cleanIndex = wtCompactFileBytes(t, s.dbPath), wtCompactIndexBytes(t, ctx, s.db)
	for r := 1; r <= rounds; r++ {
		wtCompactApplyRevision(t, ctx, s, r%wtMaintChurnScopes, wtMaintChurnRows, r, rowBytes)
	}
	wtCompactCheckpoint(t, ctx, s.db)
	churnFile, churnIndex = wtCompactFileBytes(t, s.dbPath), wtCompactIndexBytes(t, ctx, s.db)
	t.Logf("churn: clean file=%d index=%d -> churned file=%d index=%d (%.2fx clean index)",
		cleanFile, cleanIndex, churnFile, churnIndex, float64(churnIndex)/float64(cleanIndex))
	return cleanFile, cleanIndex, churnFile, churnIndex
}

func TestWTFTSMaintainStateDefaults(t *testing.T) {
	var zero wtFTSMaintState
	if zero.freeDiskFn() == nil {
		t.Fatal("zero state must fall back to the real free-space probe")
	}
	if zero.mergeSliceCount() != wtFTSMaintMergeSlicesPerStep || zero.mergePageCount() != wtFTSMergePagesPerSlice || zero.vacuumPageCount() != wtFTSVacuumPagesPerStep {
		t.Fatalf("zero state defaults = (%d, %d, %d), want (%d, %d, %d)", zero.mergeSliceCount(), zero.mergePageCount(), zero.vacuumPageCount(),
			wtFTSMaintMergeSlicesPerStep, wtFTSMergePagesPerSlice, wtFTSVacuumPagesPerStep)
	}
	custom := wtFTSMaintState{mergeSlicesPerStep: 1, mergePages: 8, vacuumPages: 9}
	if custom.mergeSliceCount() != 1 || custom.mergePageCount() != 8 || custom.vacuumPageCount() != 9 {
		t.Fatalf("explicit values ignored: (%d, %d, %d)", custom.mergeSliceCount(), custom.mergePageCount(), custom.vacuumPageCount())
	}
	if got := wtFTSMaintErrorKey(fmt.Errorf("worktree lexical merge slice (%d pages): driver: interrupted", 16)); got != "worktree lexical merge slice" {
		t.Fatalf("wtFTSMaintErrorKey = %q", got)
	}
}

func TestWTFTSMaintainDoesNotRunBelowThreshold(t *testing.T) {
	ctx := wtCompactCtx(t, 120*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, 256<<10, wtMaintTestRatioPM)

	for scope := 0; scope < 3; scope++ {
		wtCompactApplyRevision(t, ctx, s, scope, 40, 0, 800)
	}
	wtCompactCheckpoint(t, ctx, s.db)
	// Shrinking scope 0 to 6 rows retires 34 rows (about 109 KiB of estimated
	// stale index): above nothing, below the 256 KiB floor.
	wtCompactApplyRevision(t, ctx, s, 0, 6, 1, 800)

	beforeSpace := wtMaintReadSpace(t, ctx, s)
	beforeStats := wtMaintStats(t, ctx, s)
	if s.compactionDue(beforeSpace, beforeStats.LiveBytes()) {
		t.Fatalf("test premise: ledger must be below the threshold, got %+v", beforeSpace)
	}
	probes := 0
	s.maint.freeDiskBytes = func(string) (int64, error) { probes++; return 1 << 40, nil }

	wtMaintMaintain(t, ctx, s)

	if afterSpace := wtMaintReadSpace(t, ctx, s); afterSpace != beforeSpace {
		t.Fatalf("space ledger changed below threshold: %+v -> %+v", beforeSpace, afterSpace)
	}
	if afterStats := wtMaintStats(t, ctx, s); afterStats != beforeStats {
		t.Fatalf("page stats changed below threshold: %+v -> %+v", beforeStats, afterStats)
	}
	if probes != 0 {
		t.Fatalf("free disk probed %d times below threshold, want 0", probes)
	}
}

func TestWTFTSMaintainCompactsAndReclaimsPages(t *testing.T) {
	ctx := wtCompactCtx(t, 240*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	s.maint.mergePages = 32
	s.maint.mergeSlicesPerStep = 2

	scopes, rowsPerScope := wtMaintChurnScopes, wtMaintChurnRows
	rounds := wtMaintHeadlineChurnRounds
	cleanFile, cleanIndex, churnFile, churnIndex := wtMaintChurnRounds(t, ctx, s, rounds)
	if churnIndex <= cleanIndex*12/10 {
		t.Fatalf("workload did not bloat index: clean=%d churn=%d", cleanIndex, churnIndex)
	}
	spBefore := wtMaintReadSpace(t, ctx, s)
	if !s.compactionDue(spBefore, wtMaintStats(t, ctx, s).LiveBytes()) {
		t.Fatalf("test premise: ledger must be due, got %+v", spBefore)
	}
	liveRev := make([]int, scopes)
	for r := 1; r <= rounds; r++ {
		liveRev[r%scopes] = r
	}
	idsBefore := wtCompactDumpRowIDs(t, ctx, s.db)

	// First step must start a cycle that outlives the step.
	wtMaintMaintain(t, ctx, s)
	spStarted := wtMaintReadSpace(t, ctx, s)
	if !spStarted.Compacting || spStarted.CycleSlices == 0 {
		t.Fatalf("expected a running cycle after the first step, got %+v", spStarted)
	}
	if spStarted.CycleDeletedMark != spBefore.DeletedBytes {
		t.Fatalf("cycle_deleted_mark = %d, want deleted_bytes %d at start", spStarted.CycleDeletedMark, spBefore.DeletedBytes)
	}
	steps := wtMaintDrain(t, ctx, s, 2000)
	if steps < 1 {
		t.Fatal("expected at least one continuation step after the step that started the cycle")
	}

	spAfter := wtMaintReadSpace(t, ctx, s)
	if spAfter.Compacting || spAfter.CycleSlices != 0 {
		t.Fatalf("cycle state not cleared after completion: %+v", spAfter)
	}
	if spAfter.CompactedDeletedBytes != spStarted.CycleDeletedMark {
		t.Fatalf("compacted_deleted_bytes = %d, want cycle_deleted_mark %d", spAfter.CompactedDeletedBytes, spStarted.CycleDeletedMark)
	}
	if spAfter.pendingDeletedBytes() != 0 {
		t.Fatalf("pending deleted bytes = %d, want 0", spAfter.pendingDeletedBytes())
	}

	finalIndex := wtCompactIndexBytes(t, ctx, s.db)
	finalFile := wtCompactFileBytes(t, dbPath)
	stAfter := wtMaintStats(t, ctx, s)
	t.Logf("maintenance: steps=%d file %d -> %d (clean %d, %.3fx), index %d -> %d (clean %d, %.3fx), freelist=%d",
		steps+1, churnFile, finalFile, cleanFile, float64(finalFile)/float64(cleanFile),
		churnIndex, finalIndex, cleanIndex, float64(finalIndex)/float64(cleanIndex), stAfter.FreelistPages)
	if finalIndex > cleanIndex*13/10 {
		t.Fatalf("index after maintenance = %d, want <= 1.3x clean %d", finalIndex, cleanIndex)
	}
	if finalFile > cleanFile*15/10 {
		t.Fatalf("file after maintenance = %d, want <= 1.5x clean %d", finalFile, cleanFile)
	}
	if finalFile >= churnFile {
		t.Fatalf("file did not shrink on disk: churn=%d after=%d", churnFile, finalFile)
	}

	idsAfter := wtCompactDumpRowIDs(t, ctx, s.db)
	if !slices.Equal(idsBefore, idsAfter) {
		t.Fatal("rowids changed across maintenance")
	}
	for scope := 0; scope < scopes; scope++ {
		for r := 0; r < liveRev[scope]; r++ {
			if n := wtCompactMatchCount(t, ctx, s.db, wtCompactMarker(fmt.Sprintf("c%d", scope), r)); n != 0 {
				t.Fatalf("rewritten-away marker (scope %d rev %d) still matches %d rows", scope, r, n)
			}
		}
		if n := wtCompactMatchCount(t, ctx, s.db, wtCompactMarker(fmt.Sprintf("c%d", scope), liveRev[scope])); n != rowsPerScope {
			t.Fatalf("live marker (scope %d rev %d) matches %d rows, want %d", scope, liveRev[scope], n, rowsPerScope)
		}
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
}

func TestWTFTSCompactionMinFreeBytes(t *testing.T) {
	cases := []struct{ live, want int64 }{
		{live: 4 << 20, want: 256 << 20},            // small file governed by the floor
		{live: 1 << 30, want: 256 << 20},            // 0.25x of 1 GiB is exactly 256 MiB
		{live: 2 << 30, want: 512 << 20},            // larger files: 0.25x live bytes
		{live: 10_300_000_000, want: 2_575_000_000}, // Mac-scale file: ~2.6 GB, not 10.3 GB
	}
	for _, tc := range cases {
		if got := wtFTSCompactionMinFreeBytes(tc.live); got != tc.want {
			t.Fatalf("wtFTSCompactionMinFreeBytes(%d) = %d, want %d", tc.live, got, tc.want)
		}
	}
}

func TestWTFTSMaintainSpaceGuardBlocksAndRecovers(t *testing.T) {
	ctx := wtCompactCtx(t, 180*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	wtMaintChurn(t, ctx, s)
	// One small slice per step, so a started cycle is observable mid-flight.
	s.maint.mergePages = 16
	s.maint.mergeSlicesPerStep = 1

	before := wtMaintReadSpace(t, ctx, s)
	live := wtMaintStats(t, ctx, s).LiveBytes()
	need := wtFTSCompactionMinFreeBytes(live)
	if !s.compactionDue(before, live) || need != wtFTSMaintMinFreeBytesCompact {
		t.Fatalf("test premise: ledger due and floor governs, got due=%v need=%d", s.compactionDue(before, live), need)
	}

	free := int64(0)
	s.maint.freeDiskBytes = func(string) (int64, error) { return free, nil }
	for name, value := range map[string]int64{
		"zero free bytes":                 0,
		"0.3x live bytes below the floor": int64(0.3 * float64(live)),
		"one byte below the floor":        need - 1,
	} {
		free = value
		if free >= need {
			t.Fatalf("%s: test setup value %d is not below %d", name, free, need)
		}
		wtMaintMaintain(t, ctx, s)
		if afterSkip := wtMaintReadSpace(t, ctx, s); afterSkip != before {
			t.Fatalf("%s: space guard let a cycle start: before=%+v after=%+v", name, before, afterSkip)
		}
	}

	free = need
	wtMaintMaintain(t, ctx, s)
	afterStart := wtMaintReadSpace(t, ctx, s)
	if !afterStart.Compacting || afterStart.CycleSlices != 1 {
		t.Fatalf("cycle did not start once disk space met max(256 MiB, 0.25x live): %+v", afterStart)
	}
	wtMaintDrain(t, ctx, s, 2000)
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
}

func TestWTFTSMaintainBacksOffAfterSliceFailureWithoutLosingCycle(t *testing.T) {
	ctx := wtCompactCtx(t, 180*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	wtMaintChurn(t, ctx, s)
	s.maint.mergePages = 16
	s.maint.mergeSlicesPerStep = 1

	clock := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	s.maint.now = func() time.Time { return clock }
	calls := 0
	fail := false
	var firstArgs []bool
	s.maint.mergeSlice = func(c context.Context, conn *sql.Conn, pages int, first bool) (bool, error) {
		calls++
		firstArgs = append(firstArgs, first)
		if fail {
			return false, errors.New("disk full")
		}
		return wtFTSMergeSlice(c, conn, pages, first)
	}

	// One real slice so progress (cycle_slices) exists before the failure.
	wtMaintMaintain(t, ctx, s)
	beforeFail := wtMaintReadSpace(t, ctx, s)
	if !beforeFail.Compacting || beforeFail.CycleSlices == 0 {
		t.Fatalf("test premise: cycle running with progress, got %+v", beforeFail)
	}

	fail = true
	err := s.maintainOnce(ctx)
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("expected disk full error from maintainOnce, got %v", err)
	}
	afterFail := wtMaintReadSpace(t, ctx, s)
	if !afterFail.Compacting || afterFail.CycleSlices != beforeFail.CycleSlices || afterFail.CycleDeletedMark != beforeFail.CycleDeletedMark {
		t.Fatalf("failed slice must leave cycle state untouched: before=%+v after=%+v", beforeFail, afterFail)
	}
	callsAfterFail := calls
	if len(firstArgs) == 0 || firstArgs[len(firstArgs)-1] != false {
		t.Fatalf("resumed slices must use a positive merge argument, first args so far: %v", firstArgs)
	}

	// Before the 5-minute backoff expires: nil, and not a single slice runs.
	for _, step := range []time.Duration{0, 4 * time.Minute} {
		clock = clock.Add(step)
		if err := s.maintainOnce(ctx); err != nil {
			t.Fatalf("maintainOnce during backoff returned %v, want nil", err)
		}
		if calls != callsAfterFail {
			t.Fatalf("merge slice ran during backoff (calls %d -> %d)", callsAfterFail, calls)
		}
	}

	// After the window it resumes (positive argument) and completes.
	clock = clock.Add(2 * time.Minute) // total 6 minutes since failure
	fail = false
	wtMaintDrain(t, ctx, s, 5000)
	for i, first := range firstArgs {
		if i > 0 && first {
			t.Fatalf("negative merge argument used again at slice %d: %v", i, firstArgs)
		}
	}
	if sp := wtMaintReadSpace(t, ctx, s); sp.Compacting {
		t.Fatalf("cycle still running after backoff drain: %+v", sp)
	}
	// Positive slice is a no-op once finished.
	conn := wtCompactPin(t, ctx, s.db)
	if done, err := wtFTSMergeSlice(ctx, conn, 16, false); err != nil || !done {
		t.Fatalf("positive slice after backoff resume reported work: done=%v err=%v", done, err)
	}
	if rows := wtCompactContentRows(t, ctx, s.db); rows != wtMaintChurnScopes*wtMaintChurnRows {
		t.Fatalf("live rows = %d, want %d", rows, wtMaintChurnScopes*wtMaintChurnRows)
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
}

func TestWTFTSMaintainNoBackoffOnContextCancellation(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	wtMaintChurn(t, ctx, s)
	s.maint.mergePages = 16
	s.maint.mergeSlicesPerStep = 1
	wtMaintMaintain(t, ctx, s) // start a cycle

	mctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.maint.mergeSlice = func(context.Context, *sql.Conn, int, bool) (bool, error) {
		cancel()
		return false, context.Canceled
	}
	if err := s.maintainOnce(mctx); err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if !s.maint.maintRetryAt.IsZero() {
		t.Fatalf("context cancellation must not arm the error backoff, maintRetryAt=%v", s.maint.maintRetryAt)
	}
}

func TestWTFTSMaintainResumesCycleAcrossReopen(t *testing.T) {
	ctx := wtCompactCtx(t, 180*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	_, cleanIndex, _, churnIndex := wtMaintChurn(t, ctx, s)
	s.maint.mergePages = 16
	s.maint.mergeSlicesPerStep = 1

	wtMaintMaintain(t, ctx, s)
	spMid := wtMaintReadSpace(t, ctx, s)
	if !spMid.Compacting || spMid.CycleSlices != 1 {
		t.Fatalf("expected a one-slice-old cycle persisted before restart, got %+v", spMid)
	}
	idsBefore := wtCompactDumpRowIDs(t, ctx, s.db)
	if err := s.close(); err != nil {
		t.Fatalf("close before reopen: %v", err)
	}

	s2 := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s2, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	s2.maint.mergePages = 16
	s2.maint.mergeSlicesPerStep = 1
	spReload := wtMaintReadSpace(t, ctx, s2)
	if !spReload.Compacting || spReload.CycleSlices != spMid.CycleSlices || spReload.CycleDeletedMark != spMid.CycleDeletedMark {
		t.Fatalf("reloaded cycle state = %+v, want %+v", spReload, spMid)
	}
	steps := wtMaintDrain(t, ctx, s2, 50000)
	if steps < 1 {
		t.Fatal("expected continuation steps after reopen")
	}
	spDone := wtMaintReadSpace(t, ctx, s2)
	if spDone.CompactedDeletedBytes != spMid.CycleDeletedMark {
		t.Fatalf("resumed cycle compacted_deleted_bytes = %d, want original mark %d", spDone.CompactedDeletedBytes, spMid.CycleDeletedMark)
	}
	// The index is fully merged after resuming: a following positive slice is a no-op.
	conn := wtCompactPin(t, ctx, s2.db)
	if done, err := wtFTSMergeSlice(ctx, conn, 16, false); err != nil || !done {
		t.Fatalf("positive slice after resumed cycle reported work: done=%v err=%v", done, err)
	}
	idsAfter := wtCompactDumpRowIDs(t, ctx, s2.db)
	if !slices.Equal(idsBefore, idsAfter) {
		t.Fatal("rowids changed while resuming compaction across reopen")
	}
	if finalIndex := wtCompactIndexBytes(t, ctx, s2.db); finalIndex > cleanIndex*13/10 || churnIndex <= cleanIndex {
		t.Fatalf("resumed cycle left index at %d (clean %d, churned %d)", finalIndex, cleanIndex, churnIndex)
	}
	wtCompactAssertIntegrity(t, ctx, s2.db)
	wtCompactAssertLedgerIntegrity(t, ctx, s2.db)
}

func TestWTFTSMaintainKeepsDeletionsDuringCycleForNextCycle(t *testing.T) {
	ctx := wtCompactCtx(t, 180*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	wtMaintChurn(t, ctx, s)
	s.maint.mergePages = 16
	s.maint.mergeSlicesPerStep = 1

	wtMaintMaintain(t, ctx, s)
	spStart := wtMaintReadSpace(t, ctx, s)
	if !spStart.Compacting {
		t.Fatalf("expected a running cycle, got %+v", spStart)
	}
	mark := spStart.CycleDeletedMark

	// Deletions while the cycle is mid-flight belong to the next one.
	wtCompactApplyRevision(t, ctx, s, wtMaintChurnScopes-1, wtMaintChurnRows, 99, 600)
	wantPending := wtMaintReadSpace(t, ctx, s).DeletedBytes - mark
	if wantPending <= 0 {
		t.Fatalf("expected new deletions during the cycle, mark=%d", mark)
	}

	wtMaintDrain(t, ctx, s, 50000)
	spDone := wtMaintReadSpace(t, ctx, s)
	if spDone.CompactedDeletedBytes != mark {
		t.Fatalf("compacted_deleted_bytes = %d, want mark %d", spDone.CompactedDeletedBytes, mark)
	}
	if got := spDone.pendingDeletedBytes(); got != wantPending {
		t.Fatalf("pendingDeletedBytes after cycle = %d, want deletions during cycle %d", got, wantPending)
	}
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
}

func TestWTFTSSyncOnceWithoutPoolReturnsError(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, filepath.Join(t.TempDir(), "worktrees_fts.sqlite"))
	if err := s.syncOnce(ctx); err == nil {
		t.Fatal("syncOnce without postgres pool must return an error")
	}
}

func TestWTFTSMaintainReturnsFreePagesBelowFloorAfterCycle(t *testing.T) {
	ctx := wtCompactCtx(t, 180*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, 16<<10, 1)
	const mergePages = 16
	s.maint.mergePages = mergePages
	s.maint.mergeSlicesPerStep = 1

	wtCompactApplyRevision(t, ctx, s, 0, 60, 0, 700)
	for r := 1; r <= 3; r++ {
		wtCompactApplyRevision(t, ctx, s, 0, 60, r, 700)
	}
	wtCompactCheckpoint(t, ctx, s.db)
	beforeFile := wtCompactFileBytes(t, dbPath)
	spBefore := wtMaintReadSpace(t, ctx, s)
	if !s.compactionDue(spBefore, wtMaintStats(t, ctx, s).LiveBytes()) {
		t.Fatalf("test premise: ledger must be due, got %+v", spBefore)
	}

	// Control: the same file merged without any page return shows how many
	// free pages the finished cycle leaves, and that they all sit below the
	// vacuum floor (the "freelist above the floor" rule alone would strand them).
	data, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read churned file: %v", err)
	}
	ctrlPath := filepath.Join(t.TempDir(), "control.sqlite")
	if err := os.WriteFile(ctrlPath, data, 0o600); err != nil {
		t.Fatalf("write control copy: %v", err)
	}
	ctrl, err := sql.Open("sqlite", ctrlPath)
	if err != nil {
		t.Fatalf("open control copy: %v", err)
	}
	defer ctrl.Close()
	ctrlConn := wtCompactPin(t, ctx, ctrl)
	done := false
	for i := 0; i < 5000 && !done; i++ {
		if done, err = wtFTSMergeSlice(ctx, ctrlConn, mergePages, i == 0); err != nil {
			t.Fatalf("control merge slice %d: %v", i, err)
		}
	}
	if !done {
		t.Fatal("control merge cycle did not finish")
	}
	ctrlSt, err := wtFTSReadPageStats(ctx, ctrl)
	if err != nil {
		t.Fatalf("control page stats: %v", err)
	}
	if ctrlSt.FreelistPages == 0 || ctrlSt.FreelistPages >= wtFTSVacuumFloor(ctrlSt) {
		t.Fatalf("control must leave free pages below the vacuum floor: %+v floor=%d", ctrlSt, wtFTSVacuumFloor(ctrlSt))
	}

	// Complement on the control copy: once the cycle is recorded as already
	// done (no cycle just finished, ledger not due), those below-floor free
	// pages are kept for reuse rather than vacuumed away.
	if _, err := ctrl.ExecContext(ctx, `UPDATE wt_fts_space SET compacting = 0, compacted_deleted_bytes = deleted_bytes, cycle_slices = 0 WHERE id = 1`); err != nil {
		t.Fatalf("mark control cycle done in ledger: %v", err)
	}
	ctrlFileBefore := wtCompactFileBytes(t, ctrlPath)
	ctrlSyncer := wtCompactSyncerFor(ctrlPath, ctrl)
	wtMaintSetThresholds(ctrlSyncer, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
	if err := ctrlSyncer.maintainOnce(ctx); err != nil {
		t.Fatalf("maintainOnce on control with pages below floor: %v", err)
	}
	if keptSt := wtMaintStats(t, ctx, ctrlSyncer); keptSt.FreelistPages != ctrlSt.FreelistPages || wtCompactFileBytes(t, ctrlPath) != ctrlFileBefore {
		t.Fatalf("below-floor free pages not kept for reuse when no cycle just finished: %+v -> %+v", ctrlSt, keptSt)
	}

	steps := 0
	for ; steps < 5000; steps++ {
		if sp := wtMaintReadSpace(t, ctx, s); !sp.Compacting && sp.CompactedDeletedBytes == spBefore.DeletedBytes {
			break
		}
		wtMaintMaintain(t, ctx, s)
	}
	if steps == 5000 {
		t.Fatal("cycle did not finish within bound")
	}
	afterFile := wtCompactFileBytes(t, dbPath)
	stAfter := wtMaintStats(t, ctx, s)
	t.Logf("floor trap: control freelist=%d of %d pages (floor %d); product pages=%d freelist=%d; main file %d -> %d",
		ctrlSt.FreelistPages, ctrlSt.PageCount, wtFTSVacuumFloor(ctrlSt), stAfter.PageCount, stAfter.FreelistPages, beforeFile, afterFile)

	// The product file is the merged control minus exactly its free pages,
	// landed in the main file by the passive checkpoint (no reader involved).
	wantPages := ctrlSt.PageCount - ctrlSt.FreelistPages
	if stAfter.PageCount != wantPages || stAfter.FreelistPages != 0 {
		t.Fatalf("pages after maintenance = %d (freelist %d), want %d (control %d minus %d free)",
			stAfter.PageCount, stAfter.FreelistPages, wantPages, ctrlSt.PageCount, ctrlSt.FreelistPages)
	}
	if afterFile != wantPages*stAfter.PageSize {
		t.Fatalf("main file on disk = %d, want %d pages x %d = %d", afterFile, wantPages, stAfter.PageSize, wantPages*stAfter.PageSize)
	}
	if afterFile >= beforeFile {
		t.Fatalf("main file did not shrink after the cycle: before=%d after=%d", beforeFile, afterFile)
	}
}

func TestWTFTSLoopRunsMaintenanceWithoutPool(t *testing.T) {
	ctx := wtCompactCtx(t, 120*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	wtMaintChurn(t, ctx, s)
	s.maint.mergePages = 64
	s.maint.mergeSlicesPerStep = 2
	spStart := wtMaintReadSpace(t, ctx, s)
	if !s.compactionDue(spStart, wtMaintStats(t, ctx, s).LiveBytes()) {
		t.Fatalf("test premise: ledger must be due before the loop, got %+v", spStart)
	}

	s.pollInterval = 20 * time.Millisecond
	s.start()

	// Read from an independent handle; only the background loop runs maintenance.
	roDB, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro")
	if err != nil {
		t.Fatalf("open read-only handle: %v", err)
	}
	defer roDB.Close()

	deadline := time.Now().Add(60 * time.Second)
	completed := false
	var last wtFTSSpace
	for time.Now().Before(deadline) {
		var compacting int
		err := roDB.QueryRow(`SELECT compacting, compacted_deleted_bytes, cycle_slices, cycle_deleted_mark FROM wt_fts_space WHERE id = 1`).
			Scan(&compacting, &last.CompactedDeletedBytes, &last.CycleSlices, &last.CycleDeletedMark)
		if err == nil {
			last.Compacting = compacting != 0
			if !last.Compacting && last.CompactedDeletedBytes == spStart.DeletedBytes {
				completed = true
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !completed {
		t.Fatalf("background loop did not complete compaction within 60s; last ledger=%+v", last)
	}
	// stop() must close stopChan, end the loop and close the db cleanly; a
	// second stop() is a no-op.
	s.stop()
	s.stop()
}

func TestWTFTSMaintainStepSwallowsAndRateLimitsErrors(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	clock := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	s.maint.now = func() time.Time { return clock }
	if _, err := s.db.ExecContext(ctx, `DROP TABLE wt_fts_space`); err != nil {
		t.Fatalf("drop space ledger: %v", err)
	}
	mctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Must not panic and must not block: a broken ledger is logged, not fatal,
	// and the error backoff suppresses immediate retries.
	s.maintainStep(mctx)
	s.maintainStep(mctx)
	if err := s.maintainOnce(mctx); err != nil {
		t.Fatalf("during error backoff maintainOnce must return nil, got %v", err)
	}
	clock = clock.Add(wtFTSMaintErrorRetryInterval + time.Second)
	if err := s.maintainOnce(mctx); err == nil {
		t.Fatal("after the backoff window the ledger error must surface again")
	}
}

func TestWTFTSMaintainFuseClosesRunawayCycleWithoutMerging(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
	wtCompactApplyRevision(t, ctx, s, 0, 10, 0, 300)

	if _, err := s.db.ExecContext(ctx, `UPDATE wt_fts_space SET compacting = 1, cycle_deleted_mark = deleted_bytes, cycle_slices = ? WHERE id = 1`, wtFTSMaintMaxCycleSlices+1); err != nil {
		t.Fatalf("seed runaway cycle: %v", err)
	}
	calls := 0
	s.maint.mergeSlice = func(context.Context, *sql.Conn, int, bool) (bool, error) {
		calls++
		return false, nil
	}
	wtMaintMaintain(t, ctx, s)
	sp := wtMaintReadSpace(t, ctx, s)
	if sp.Compacting || sp.CycleSlices != 0 || calls != 0 {
		t.Fatalf("fuse must close the runaway cycle without running merge slices: %+v, slice calls=%d", sp, calls)
	}
	if sp.CompactedDeletedBytes != sp.CycleDeletedMark {
		t.Fatalf("fuse closed cycle must record its mark: %+v", sp)
	}
}

func TestWTFTSMaintainProbeErrorDefersWithoutBackoff(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)
	wtMaintChurn(t, ctx, s)
	before := wtMaintReadSpace(t, ctx, s)

	s.maint.freeDiskBytes = func(string) (int64, error) { return 0, os.ErrPermission }
	wtMaintMaintain(t, ctx, s) // a probe error is a deferral (nil), never an error

	if after := wtMaintReadSpace(t, ctx, s); after != before {
		t.Fatalf("ledger changed when the free-space probe failed: %+v -> %+v", before, after)
	}
	if !s.maint.maintRetryAt.IsZero() {
		t.Fatalf("space deferral must not arm the error backoff, maintRetryAt=%v", s.maint.maintRetryAt)
	}
}
