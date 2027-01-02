package mcp

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// Driver-semantics guards the step budget relies on. They use real SQLite
// statements on purpose and only bound wall time to catch hangs.

// wtMaintW5InterruptFirstMergeSlices runs the negative first merge slice under
// rising deadlines and returns how many of them interrupted it mid-merge.
//
// A deadline that lands mid-merge must roll the slice back whole and leave no
// transaction open. Once a deadline lands after the statement already
// committed, the driver may still report DeadlineExceeded: modernc sqlite's
// stmt.exec overwrites its result with ctx.Err() whenever its watcher saw the
// context end. That is a committed merge, not a partial one, so the sweep then
// checks consistency and stops.
func wtMaintW5InterruptFirstMergeSlices(t *testing.T, ctx context.Context, s *worktreeFTSSyncer, conn *sql.Conn) int {
	t.Helper()
	ftsState := func() (rows, dataBytes int64) {
		t.Helper()
		if err := conn.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(LENGTH(block)), 0) FROM chunks_fts_data`).Scan(&rows, &dataBytes); err != nil {
			t.Fatal(err)
		}
		return rows, dataBytes
	}
	rolledBack := 0
	for _, deadline := range []time.Duration{time.Millisecond, 3 * time.Millisecond, 10 * time.Millisecond, 40 * time.Millisecond, 150 * time.Millisecond, 600 * time.Millisecond} {
		rowsBefore, bytesBefore := ftsState()
		cctx, cancel := context.WithTimeout(context.Background(), deadline)
		start := time.Now()
		_, err := wtFTSMergeSlice(cctx, conn, wtFTSMergePagesPerSlice, true)
		overrun := time.Since(start) - deadline
		cancel()
		if err == nil {
			t.Logf("deadline %v: slice finished normally before the deadline", deadline)
			break
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected merge error: %v", err)
		}
		if overrun > 2*time.Second {
			t.Fatalf("interrupt took %v beyond the deadline to take effect", overrun)
		}
		if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
			t.Fatalf("BEGIN IMMEDIATE after interrupt failed (open transaction left on the connection?): %v", err)
		}
		if _, err := conn.ExecContext(ctx, `ROLLBACK`); err != nil {
			t.Fatalf("ROLLBACK: %v", err)
		}
		rowsAfter, bytesAfter := ftsState()
		if rowsBefore != rowsAfter || bytesBefore != bytesAfter {
			t.Logf("deadline %v: reported %v after the merge had already committed: rows %d->%d bytes %d->%d",
				deadline, err, rowsBefore, rowsAfter, bytesBefore, bytesAfter)
			wtCompactAssertIntegrity(t, ctx, s.db)
			break
		}
		rolledBack++
		t.Logf("deadline %v: interrupted, overrun %v, FTS data unchanged (rows=%d bytes=%d), connection clean",
			deadline, overrun.Round(time.Millisecond), rowsAfter, bytesAfter)
	}
	return rolledBack
}

// TestWTFTSMaintainGuardMergeSliceRollbackOnInterrupt: an FTS5 merge slice
// whose context expires mid-merge is rolled back whole, leaves no transaction
// open on the pinned connection, and leaves the index consistent and able to
// converge.
func TestWTFTSMaintainGuardMergeSliceRollbackOnInterrupt(t *testing.T) {
	ctx := wtCompactCtx(t, 150*time.Second)
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, filepath.Join(t.TempDir(), "worktrees_fts.sqlite"))
	for rev := 0; rev < 4; rev++ {
		for scope := 0; scope < 3; scope++ {
			wtCompactApplyRevision(t, ctx, s, scope, 120, rev, 1500)
		}
	}
	wtCompactCheckpoint(t, ctx, s.db)
	conn := wtCompactPin(t, ctx, s.db)

	if rolledBack := wtMaintW5InterruptFirstMergeSlices(t, ctx, s, conn); rolledBack < 2 {
		t.Fatalf("expected the small deadlines to interrupt and roll back real merge slices, got %d rollbacks", rolledBack)
	}
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)

	n := wtCompactRunCycle(t, ctx, conn, wtFTSMergePagesPerSlice, 10000)
	wtCompactAssertIntegrity(t, ctx, s.db)
	if got := wtCompactMatchCount(t, ctx, s.db, wtCompactMarker("c0", 3)); got != 120 {
		t.Fatalf("content lost after interrupted merges: want 120 rows for latest marker, got %d", got)
	}
	t.Logf("index converged after %d more slices", n)
}

// TestWTFTSMaintainGuardIncrementalVacuumInterruptKeepsProgress: PRAGMA
// incremental_vacuum commits page by page, so an interrupt keeps the pages it
// already returned and leaves file and connection consistent.
func TestWTFTSMaintainGuardIncrementalVacuumInterruptKeepsProgress(t *testing.T) {
	ctx := wtCompactCtx(t, 120*time.Second)
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, filepath.Join(t.TempDir(), "worktrees_fts.sqlite"))
	for rev := 0; rev < 2; rev++ {
		wtCompactApplyRevision(t, ctx, s, 0, 240, rev, 3500)
	}
	wtCompactApplyRevision(t, ctx, s, 0, 20, 2, 3500) // shrinks the scope, leaving free pages
	wtCompactCheckpoint(t, ctx, s.db)
	before := wtMaintStats(t, ctx, s).FreelistPages
	if before < 200 {
		t.Fatalf("freelist too small for an interrupt test: %d pages", before)
	}
	conn := wtCompactPin(t, ctx, s.db)

	vctx, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
	start := time.Now()
	err := wtFTSIncrementalVacuum(vctx, conn, before)
	elapsed := time.Since(start)
	cancel()
	after := wtMaintStats(t, ctx, s).FreelistPages
	t.Logf("interrupted incremental_vacuum(%d): err=%v after %v; freelist %d -> %d", before, err, elapsed.Round(time.Millisecond), before, after)

	if !errors.Is(err, context.DeadlineExceeded) || elapsed > 2*time.Second {
		t.Fatalf("expected a prompt interrupt of the vacuum, got err=%v after %v", err, elapsed)
	}
	if after >= before {
		t.Fatalf("interrupted vacuum must keep the pages it already returned: freelist %d -> %d", before, after)
	}
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		t.Fatalf("BEGIN IMMEDIATE after vacuum interrupt failed: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ROLLBACK`); err != nil {
		t.Fatalf("ROLLBACK: %v", err)
	}
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
	if err := wtFTSIncrementalVacuum(ctx, conn, 1<<20); err != nil {
		t.Fatalf("follow-up incremental_vacuum failed: %v", err)
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
}
