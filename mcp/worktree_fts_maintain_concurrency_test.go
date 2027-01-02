package mcp

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/search"
)

// wtMaintLogicalBytes is the database size as SQLite reports it (WAL included).
func wtMaintLogicalBytes(t *testing.T, ctx context.Context, st wtFTSPageStats) int64 {
	t.Helper()
	return st.PageCount * st.PageSize
}

// TestWTFTSMaintainKeepsVacuumFloorPages pins the vacuum floor's meaning: a
// step triggered by a freelist above the floor returns only the excess, so
// later inserts keep a pool of free pages to reuse instead of regrowing the
// file. Only a just-finished compaction cycle may take everything.
func TestWTFTSMaintainKeepsVacuumFloorPages(t *testing.T) {
	ctx := wtCompactCtx(t, 240*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
	// An explicit small floor stands in for the production 1024-page floor so
	// the fixture stays small; S2's tests pin the floor formula itself.
	s.maint.vacuumFloorPages = 4

	const scopes, rowsPerScope, rowBytes = 3, 80, 900
	for scope := 0; scope < scopes; scope++ {
		wtCompactApplyRevision(t, ctx, s, scope, rowsPerScope, 0, rowBytes)
	}
	if err := s.removeScopeLocked(ctx, "/wt/c0"); err != nil {
		t.Fatalf("remove scope 0: %v", err)
	}
	wtCompactCheckpoint(t, ctx, s.db)
	before := wtMaintStats(t, ctx, s)
	floor := int64(4)
	t.Logf("freelist before=%d of %d pages (floor %d)", before.FreelistPages, before.PageCount, floor)
	if before.FreelistPages <= floor {
		t.Fatalf("test premise: freelist %d must exceed the floor %d", before.FreelistPages, floor)
	}

	beforeStart := before.FreelistPages
	// Drive steps until the freelist stops shrinking: each step may return at
	// most vacuumPages, more than this whole freelist.
	prev := before.FreelistPages
	for step := 0; step < 50; step++ {
		wtMaintMaintain(t, ctx, s)
		now := wtMaintStats(t, ctx, s).FreelistPages
		if now == prev {
			break
		}
		prev = now
	}
	final := wtMaintStats(t, ctx, s)
	t.Logf("freelist after=%d (floor %d, before %d)", final.FreelistPages, floor, beforeStart)
	if final.FreelistPages != floor {
		t.Fatalf("freelist after vacuum = %d, want the floor %d kept (only the excess returned; a step that drained it all would leave 0)", final.FreelistPages, floor)
	}
	if got := wtCompactFileBytes(t, dbPath); got != wtMaintLogicalBytes(t, ctx, final) {
		t.Fatalf("main file = %d bytes, want the logical size %d", got, wtMaintLogicalBytes(t, ctx, final))
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
}

// TestWTFTSMaintainLandsTruncationAfterReaderLeaves covers a reader that keeps
// a WAL snapshot open while maintenance truncates the file: SQLite records the
// smaller size in the WAL, but the main file only shrinks when a checkpoint
// can run. Maintenance must keep landing it on later steps, or the file keeps
// its old size on disk forever once the freelist is empty.
func TestWTFTSMaintainLandsTruncationAfterReaderLeaves(t *testing.T) {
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
	fileBefore := wtCompactFileBytes(t, dbPath)

	// A reader holds a read snapshot for the whole cycle (production readers
	// use the same mode=ro handles, just for a shorter time).
	roDB, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer roDB.Close()
	snapshot, err := roDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin reader snapshot: %v", err)
	}
	var snapshotRows int
	if err := snapshot.QueryRowContext(ctx, `SELECT COUNT(*) FROM wt_fts_meta`).Scan(&snapshotRows); err != nil {
		t.Fatalf("read inside reader snapshot: %v", err)
	}

	steps := 0
	for ; steps < 2000; steps++ {
		sp := wtMaintReadSpace(t, ctx, s)
		if !sp.Compacting && sp.CompactedDeletedBytes == sp.DeletedBytes && steps > 0 {
			break
		}
		wtMaintMaintain(t, ctx, s)
	}
	wtMaintMaintain(t, ctx, s) // the cycle-finished step that vacuums
	blocked := wtMaintStats(t, ctx, s)
	if blocked.FreelistPages != 0 {
		t.Fatalf("cycle finished but %d free pages remain", blocked.FreelistPages)
	}
	logical := wtMaintLogicalBytes(t, ctx, blocked)
	if onDisk := wtCompactFileBytes(t, dbPath); onDisk <= logical {
		t.Fatalf("test premise: with the reader holding the WAL the truncation must still be pending, got %d on disk for %d logical bytes", onDisk, logical)
	}

	// The reader leaves; the next step has nothing left to vacuum and must
	// still land the pending truncation.
	if err := snapshot.Rollback(); err != nil {
		t.Fatalf("release reader snapshot: %v", err)
	}
	wtMaintMaintain(t, ctx, s)
	if onDisk := wtCompactFileBytes(t, dbPath); onDisk != logical {
		t.Fatalf("main file = %d bytes after the reader left, want the logical size %d (pending truncation never landed)", onDisk, logical)
	}
	if onDisk := wtCompactFileBytes(t, dbPath); onDisk >= fileBefore {
		t.Fatalf("file did not shrink: before=%d after=%d", fileBefore, onDisk)
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
}

// TestWTFTSMaintainServesRealQueriesDuringCompaction runs the production
// lexical query path (scope lookup, rowid-span MATCH, rowid fetch) against the
// file while maintenance merges the index and vacuums: WAL readers are never
// blocked, and because a merge never moves a rowid every answer stays exact.
func TestWTFTSMaintainServesRealQueriesDuringCompaction(t *testing.T) {
	ctx := wtCompactCtx(t, 240*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	wtMaintSetThresholds(s, wtMaintTestFloorBytes, wtMaintTestRatioPM)

	const scopes, rowsPerScope, rounds = 3, 40, 8
	liveRev := make([]int, scopes)
	for scope := 0; scope < scopes; scope++ {
		wtCompactApplyRevision(t, ctx, s, scope, rowsPerScope, 0, 600)
	}
	wtCompactCheckpoint(t, ctx, s.db)
	cleanIndex := wtCompactIndexBytes(t, ctx, s.db)
	for r := 1; r <= rounds; r++ {
		scope := r % scopes
		wtCompactApplyRevision(t, ctx, s, scope, rowsPerScope, r, 600)
		liveRev[scope] = r
	}
	churnIndex := wtCompactIndexBytes(t, ctx, s.db)
	if churnIndex <= cleanIndex {
		t.Fatalf("test premise: churn must bloat the index, clean=%d churned=%d", cleanIndex, churnIndex)
	}
	spStart := wtMaintReadSpace(t, ctx, s)
	if !s.compactionDue(spStart, wtMaintStats(t, ctx, s).LiveBytes()) {
		t.Fatalf("test premise: ledger must be due, got %+v", spStart)
	}

	lex, err := search.NewLexicalSearcher(config.HybridConfig{Backend: config.HybridBackendFTS5, SqlitePath: dbPath}, nil)
	if err != nil {
		t.Fatalf("production lexical searcher: %v", err)
	}
	defer lex.Close()
	query := func(scope int) (int, error) {
		qctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		results, err := lex.Search(qctx, wtCompactMarker(fmt.Sprintf("c%d", scope), liveRev[scope]), 4*rowsPerScope, fmt.Sprintf("/wt/c%d", scope))
		if err != nil {
			return 0, err
		}
		return len(results), nil
	}
	for scope := 0; scope < scopes; scope++ {
		if n, err := query(scope); err != nil || n != rowsPerScope {
			t.Fatalf("baseline scope %d: rows=%d err=%v, want %d rows", scope, n, err, rowsPerScope)
		}
	}

	// Small slices make the cycle span many maintenance steps. The first merge
	// slice blocks until a full round of production queries has run *while* a
	// merge is in flight, so overlap is guaranteed without timing assumptions.
	s.maint.mergePages = 16
	s.maint.mergeSlicesPerStep = 1

	var mu sync.Mutex
	var failures []string
	queries := 0
	var queryRounds int64 // full query rounds completed by the reader goroutine
	stop := make(chan struct{})
	done := make(chan struct{})
	roundTick := make(chan struct{}, 1)
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			failed := false
			for scope := 0; scope < scopes; scope++ {
				n, err := query(scope)
				mu.Lock()
				queries++
				if err != nil {
					failures = append(failures, fmt.Sprintf("scope %d: %v", scope, err))
				} else if n != rowsPerScope {
					failures = append(failures, fmt.Sprintf("scope %d: %d rows, want %d", scope, n, rowsPerScope))
				}
				failed = len(failures) > 0
				mu.Unlock()
				if failed {
					return
				}
			}
			atomic.AddInt64(&queryRounds, 1)
			select {
			case roundTick <- struct{}{}:
			default:
			}
		}
	}()

	mergeStarted := false
	s.maint.mergeSlice = func(c context.Context, conn *sql.Conn, pages int, first bool) (bool, error) {
		if !mergeStarted {
			mergeStarted = true
			// Hold the merge open until the reader finishes a round that began
			// after this moment, so the overlap does not depend on scheduling.
			base := atomic.LoadInt64(&queryRounds)
			for atomic.LoadInt64(&queryRounds) == base {
				select {
				case <-roundTick:
				case <-c.Done():
					return false, c.Err()
				case <-time.After(60 * time.Second):
					mu.Lock()
					defer mu.Unlock()
					return false, fmt.Errorf("reader finished no query round during the first merge slice (failures: %v)", failures)
				}
			}
		}
		return wtFTSMergeSlice(c, conn, pages, first)
	}

	steps := 0
	for ; steps < 5000; steps++ {
		if sp := wtMaintReadSpace(t, ctx, s); !sp.Compacting && sp.CompactedDeletedBytes == spStart.DeletedBytes && steps > 0 {
			break
		}
		wtMaintMaintain(t, ctx, s)
	}
	wtMaintMaintain(t, ctx, s) // let the vacuum step run under the reader too
	close(stop)
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(failures) > 0 {
		t.Fatalf("production queries failed during %d maintenance steps (first: %s); all: %v", steps, failures[0], failures)
	}
	if !mergeStarted {
		t.Fatal("maintenance never ran a merge slice; the overlap case was not exercised")
	}
	if queries < scopes {
		t.Fatalf("only %d queries ran during %d maintenance steps, want at least one full round during a merge", queries, steps)
	}
	if final := wtCompactIndexBytes(t, ctx, s.db); final > cleanIndex*13/10 {
		t.Fatalf("index after maintenance = %d, want <= 1.3x clean %d (churned %d)", final, cleanIndex, churnIndex)
	}
	t.Logf("maintenance steps=%d, queries during maintenance=%d, index %d -> %d (clean %d)", steps, queries, churnIndex, wtCompactIndexBytes(t, ctx, s.db), cleanIndex)
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
	wtCompactAssertIntegrity(t, ctx, s.db)
}
