package mcp

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

// wtSpaceTestContents are lexical chunk contents mixing ASCII and multi-byte
// (CJK) text: deleted bytes must be counted in bytes, never in characters.
var wtSpaceTestContents = []string{
	"package main\n\nfunc handler() string { return \"hello\" }\n",
	"// 宿主等待上限 pinned orchestrator\n宿主等待上限 = 3\n",
	"func 等待(上限 int) {} // mixed 中文 and ascii\n",
}

// wtSpaceDesired builds one scope's desired-row set from its chunk contents,
// one file per chunk, keyed like the indexer's chunk ids.
func wtSpaceDesired(projectID string, contents ...string) map[string]wtFtsRow {
	desired := make(map[string]wtFtsRow, len(contents))
	for i, content := range contents {
		sum := sha256.Sum256([]byte(content))
		id := fmt.Sprintf("%s/src/f%d.go_0", projectID, i)
		desired[id] = wtFtsRow{
			id:        id,
			filePath:  fmt.Sprintf("%s/src/f%d.go", projectID, i),
			startLine: 1,
			endLine:   4,
			content:   content,
			sha:       hex.EncodeToString(sum[:]),
		}
	}
	return desired
}

// wtSpaceDesiredForIndices is wtSpaceDesired restricted to given indices of
// wtSpaceTestContents, each keeping its own key f<i> regardless of the others.
func wtSpaceDesiredForIndices(projectID string, indices ...int) map[string]wtFtsRow {
	all := wtSpaceDesired(projectID, wtSpaceTestContents...)
	desired := make(map[string]wtFtsRow, len(indices))
	for _, i := range indices {
		key := fmt.Sprintf("%s/src/f%d.go_0", projectID, i)
		desired[key] = all[key]
	}
	return desired
}

// wtSpaceApplySync mirrors syncScopeLocked's SQLite half: classify the desired
// set against the ledger and write the delta through the product write path.
func wtSpaceApplySync(t *testing.T, ctx context.Context, s *worktreeFTSSyncer, projectID string, desired map[string]wtFtsRow) {
	t.Helper()
	meta, err := s.readWtFtsMeta(ctx, projectID)
	if err != nil {
		t.Fatalf("read wt_fts_meta for %q: %v", projectID, err)
	}
	inserts, updates, deletes := classifyWtFtsDelta(desired, meta)
	if err := s.applyWtFtsDelta(ctx, projectID, inserts, updates, deletes); err != nil {
		t.Fatalf("applyWtFtsDelta for %q: %v", projectID, err)
	}
}

// wtSpaceRaw reads the space ledger straight from the file, independently of
// the production reader.
func wtSpaceRaw(t *testing.T, dbPath string) wtFTSSpace {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open lexical file %s: %v", dbPath, err)
	}
	defer db.Close()
	var sp wtFTSSpace
	var compacting int
	err = db.QueryRow(`SELECT deleted_bytes, compacted_deleted_bytes, compacting, cycle_deleted_mark, cycle_slices
		FROM wt_fts_space WHERE id = 1`).Scan(&sp.DeletedBytes, &sp.CompactedDeletedBytes, &compacting, &sp.CycleDeletedMark, &sp.CycleSlices)
	if err != nil {
		t.Fatalf("read wt_fts_space from %s: %v", dbPath, err)
	}
	sp.Compacting = compacting != 0
	return sp
}

func wtSpaceRowCount(t *testing.T, dbPath, query string, args ...any) int {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open lexical file %s: %v", dbPath, err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("count rows (%s): %v", query, err)
	}
	return n
}

// wtSpaceDeletedContentBytes turns an estimated-stale-index byte count back
// into the deleted content bytes that estimate to exactly that much.
func wtSpaceDeletedContentBytes(staleIndexBytes int64) int64 {
	return staleIndexBytes * wtFTSIndexOverContentDen / wtFTSIndexOverContentNum
}

func TestWtFTSEstimatedStaleBytesUsesMeasuredIndexAmplification(t *testing.T) {
	cases := []struct{ deleted, want int64 }{
		{0, 0},
		{1, 3}, // 16/5 floors on odd fifths
		{5, 16},
		{wtSpaceDeletedContentBytes(wtFTSCompactFloorStaleBytes), wtFTSCompactFloorStaleBytes},
		{1 << 40, 3518437208883},
	}
	for _, tc := range cases {
		if got := wtFTSEstimatedStaleBytes(tc.deleted); got != tc.want {
			t.Errorf("wtFTSEstimatedStaleBytes(%d) = %d, want %d", tc.deleted, got, tc.want)
		}
	}
}

func TestWtFTSCompactionDueThresholds(t *testing.T) {
	const (
		floor     = 128 << 20
		ratio     = 100 // per mille of the live file bytes, i.e. 10%
		live10G   = 10 << 30
		liveSmall = 100 << 20
	)
	cases := []struct {
		name       string
		space      wtFTSSpace
		liveBytes  int64
		floorBytes int64
		ratio      int64
		want       bool
	}{
		{"nothing retired yet", wtFTSSpace{}, live10G, floor, ratio, false},
		{"one byte of content short of the floor", wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(floor) - 1}, 0, floor, ratio, false},
		{"exactly at the floor triggers", wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(floor)}, 0, floor, ratio, true},
		{"ratio threshold dominates on a large file", wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(live10G / 10)}, live10G, floor, ratio, true},
		{"ratio threshold not reached", wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(live10G/10) - 1}, live10G, floor, ratio, false},
		{"above the floor but below the ratio threshold", wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(floor)}, live10G, floor, ratio, false},
		{"floor dominates on a small file", wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(floor)}, liveSmall, floor, ratio, true},
		{"floor not reached on a small file", wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(liveSmall / 10)}, liveSmall, floor, ratio, false},
		{"only bytes retired since the last cycle count", wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(floor) + 500, CompactedDeletedBytes: 500}, 0, floor, ratio, true},
		{"watermark leaves the cycle short", wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(floor) + 500, CompactedDeletedBytes: 501}, 0, floor, ratio, false},
		{"a cycle already in progress is not re-triggered", wtFTSSpace{DeletedBytes: 1 << 40, Compacting: true}, live10G, floor, ratio, false},
		{"watermark ahead of the counter never goes due", wtFTSSpace{DeletedBytes: 10, CompactedDeletedBytes: 100}, live10G, floor, ratio, false},
		{"degenerate zero thresholds still need retired bytes", wtFTSSpace{}, 0, 0, 0, false},
		{"degenerate zero thresholds go due once bytes were retired", wtFTSSpace{DeletedBytes: 1}, 0, 0, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := wtFTSCompactionDue(tc.space, tc.liveBytes, tc.floorBytes, tc.ratio); got != tc.want {
				t.Fatalf("wtFTSCompactionDue(%+v, live=%d, floor=%d, ratio=%d) = %v, want %v",
					tc.space, tc.liveBytes, tc.floorBytes, tc.ratio, got, tc.want)
			}
		})
	}
}

func TestWtFTSSyncerCompactionDueUsesTunableThresholds(t *testing.T) {
	atFloor := wtFTSSpace{DeletedBytes: wtSpaceDeletedContentBytes(wtFTSCompactFloorStaleBytes)}
	zero := &worktreeFTSSyncer{}
	defaults := newWorktreeFTSSyncer("", filepath.Join(t.TempDir(), "unused.sqlite"))
	if defaults.compactFloorStaleBytes != wtFTSCompactFloorStaleBytes || defaults.compactRatioPermille != wtFTSCompactRatioPermille {
		t.Fatalf("newWorktreeFTSSyncer thresholds = (%d, %d), want the package constants (%d, %d)",
			defaults.compactFloorStaleBytes, defaults.compactRatioPermille, wtFTSCompactFloorStaleBytes, wtFTSCompactRatioPermille)
	}
	for name, s := range map[string]*worktreeFTSSyncer{"zero value": zero, "constructor": defaults} {
		if !s.compactionDue(atFloor, 0) {
			t.Fatalf("%s syncer must fall back to the package floor and go due at exactly the floor", name)
		}
		if s.compactionDue(wtFTSSpace{DeletedBytes: atFloor.DeletedBytes - 1}, 0) {
			t.Fatalf("%s syncer must stay idle one content byte below the floor", name)
		}
	}

	// Both knobs are honored: a floor far below the package default lets a
	// tiny ledger go due, and the ratio alone decides when the floor is passed.
	tuned := newWorktreeFTSSyncer("", filepath.Join(t.TempDir(), "unused.sqlite"))
	tuned.compactFloorStaleBytes = 1000
	tuned.compactRatioPermille = 500
	if !tuned.compactionDue(wtFTSSpace{DeletedBytes: 1000}, 0) {
		t.Fatal("tuned syncer must go due: estimated stale 3200 reaches the tuned floor 1000")
	}
	if tuned.compactionDue(wtFTSSpace{DeletedBytes: 1250000}, 8<<20) {
		t.Fatal("tuned syncer must stay idle: estimated stale 4,000,000 is below 500 permille of 8 MiB")
	}
	tuned.compactRatioPermille = 1
	if !tuned.compactionDue(wtFTSSpace{DeletedBytes: 1250000}, 8<<20) {
		t.Fatal("tuned syncer must go due: estimated stale 4,000,000 reaches 1 permille of 8 MiB")
	}
}

func TestWtFTSSpaceLedgerBootstrapsOnceAndSurvivesReopen(t *testing.T) {
	ctx := wtLexicalTestContext(t)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")

	db, err := openWorktreeLexicalFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("openWorktreeLexicalFile: %v", err)
	}
	if _, err := db.Exec(`UPDATE wt_fts_space SET deleted_bytes = 123, compacted_deleted_bytes = 100, cycle_slices = 7, compacting = 1 WHERE id = 1`); err != nil {
		t.Fatalf("seed space ledger: %v", err)
	}
	_ = db.Close()

	if sp := wtSpaceRaw(t, dbPath); sp != (wtFTSSpace{DeletedBytes: 123, CompactedDeletedBytes: 100, Compacting: true, CycleSlices: 7}) {
		t.Fatalf("seeded ledger reads back as %+v", sp)
	}

	reopened, err := openWorktreeLexicalFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("reopenWorktreeLexicalFile: %v", err)
	}
	_ = reopened.Close()

	if n := wtSpaceRowCount(t, dbPath, `SELECT COUNT(*) FROM wt_fts_space`); n != 1 {
		t.Fatalf("reopening must keep exactly one ledger row, found %d", n)
	}
	if sp := wtSpaceRaw(t, dbPath); sp != (wtFTSSpace{DeletedBytes: 123, CompactedDeletedBytes: 100, Compacting: true, CycleSlices: 7}) {
		t.Fatalf("reopening must not reset the ledger, read back %+v", sp)
	}
}

func TestWtFTSSpaceLedgerUpgradesLegacyFileWithoutTouchingLexicalRows(t *testing.T) {
	ctx := wtLexicalTestContext(t)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")

	const projectID = "/legacy/wt"
	legacy := map[string]string{
		"41": wtSpaceTestContents[1], // CJK on purpose: the byte count must not be a character count
		"77": wtSpaceTestContents[0],
	}
	old, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open legacy file: %v", err)
	}
	// The pre-ledger file shape: every table but wt_fts_space.
	for _, stmt := range []string{
		`PRAGMA journal_mode=wal`,
		wtChunksFtsDDL,
		`CREATE TABLE IF NOT EXISTS wt_fts_meta (chunk_key TEXT PRIMARY KEY, project_id TEXT NOT NULL, rowid INTEGER NOT NULL, sha TEXT NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS idx_wt_fts_meta_project ON wt_fts_meta(project_id)`,
		`CREATE TABLE IF NOT EXISTS wt_sync_digest (project_id TEXT PRIMARY KEY, chunk_version INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS wt_fts_ledger (id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER NOT NULL)`,
	} {
		if _, err := old.Exec(stmt); err != nil {
			old.Close()
			t.Fatalf("build legacy file: %v", err)
		}
	}
	for rowid, content := range legacy {
		key := fmt.Sprintf("%s/src/f%s.go_0", projectID, rowid)
		if _, err := old.Exec(`INSERT INTO chunks_fts (rowid, chunk_key, file_path, start_line, end_line, project, content)
			VALUES (?, ?, ?, 1, 4, ?, ?)`, rowid, key, projectID+"/src/f"+rowid+".go", projectID, content); err != nil {
			old.Close()
			t.Fatalf("seed legacy lexical row %s: %v", rowid, err)
		}
		if _, err := old.Exec(`INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES (?, ?, ?, 'legacy-sha')`, key, projectID, rowid); err != nil {
			old.Close()
			t.Fatalf("seed legacy ledger row %s: %v", rowid, err)
		}
	}
	if _, err := old.Exec(`INSERT INTO wt_sync_digest (project_id, chunk_version) VALUES (?, 9)`, projectID); err != nil {
		old.Close()
		t.Fatalf("seed legacy digest: %v", err)
	}
	_ = old.Close()
	if n := wtSpaceRowCount(t, dbPath, `SELECT COUNT(*) FROM sqlite_master WHERE name = 'wt_fts_space'`); n != 0 {
		t.Fatalf("the legacy fixture must not carry wt_fts_space, found %d", n)
	}
	// snapshot renders every lexical row and ledger row, rowids included.
	snapshot := func() (string, int) {
		db, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatalf("open lexical file: %v", err)
		}
		defer db.Close()
		var sb strings.Builder
		rows, err := db.Query(`SELECT rowid, chunk_key, file_path, start_line, end_line, project, content FROM chunks_fts ORDER BY rowid`)
		if err != nil {
			t.Fatalf("read legacy lexical rows: %v", err)
		}
		for rows.Next() {
			var rowid, start, end int
			var key, path, project, content string
			if err := rows.Scan(&rowid, &key, &path, &start, &end, &project, &content); err != nil {
				t.Fatalf("scan legacy lexical row: %v", err)
			}
			fmt.Fprintf(&sb, "%d|%s|%s|%d|%d|%s|%s\n", rowid, key, path, start, end, project, content)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate legacy lexical rows: %v", err)
		}
		var maxRowid int
		if err := db.QueryRow(`SELECT COALESCE(MAX(rowid), 0) FROM chunks_fts`).Scan(&maxRowid); err != nil {
			t.Fatalf("read max rowid: %v", err)
		}
		mrows, err := db.Query(`SELECT chunk_key, project_id, rowid, sha FROM wt_fts_meta ORDER BY chunk_key`)
		if err != nil {
			t.Fatalf("read legacy ledger rows: %v", err)
		}
		for mrows.Next() {
			var key, project, sha string
			var rowid int
			if err := mrows.Scan(&key, &project, &rowid, &sha); err != nil {
				t.Fatalf("scan legacy ledger row: %v", err)
			}
			fmt.Fprintf(&sb, "%s|%s|%d|%s\n", key, project, rowid, sha)
		}
		mrows.Close()
		if err := mrows.Err(); err != nil {
			t.Fatalf("iterate legacy ledger rows: %v", err)
		}
		return sb.String(), maxRowid
	}
	lexicalBefore, maxRowidBefore := snapshot()
	if maxRowidBefore != 77 {
		t.Fatalf("legacy fixture max rowid = %d, want 77", maxRowidBefore)
	}

	db, err := openWorktreeLexicalFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("openWorktreeLexicalFile on a legacy file: %v", err)
	}
	_ = db.Close()

	if sp := wtSpaceRaw(t, dbPath); sp != (wtFTSSpace{}) {
		t.Fatalf("a legacy file must start with an all-zero ledger, got %+v", sp)
	}
	lexicalAfter, maxRowidAfter := snapshot()
	if lexicalAfter != lexicalBefore || maxRowidAfter != maxRowidBefore {
		t.Fatalf("opening a legacy file changed its lexical rows or rowids:\nbefore (max %d):\n%s\nafter (max %d):\n%s",
			maxRowidBefore, lexicalBefore, maxRowidAfter, lexicalAfter)
	}
	if n := wtSpaceRowCount(t, dbPath, `SELECT COUNT(*) FROM wt_fts_meta WHERE project_id = ?`, projectID); n != len(legacy) {
		t.Fatalf("legacy ledger rows after upgrade = %d, want %d", n, len(legacy))
	}

	// Accounting starts at zero: the first real deletion is the first entry.
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	if sp, err := s.readSpaceLocked(ctx); err != nil {
		t.Fatalf("readSpaceLocked on upgraded file: %v", err)
	} else if sp != (wtFTSSpace{}) {
		t.Fatalf("readSpaceLocked on upgraded file = %+v, want all zero", sp)
	}
	if s.digest[projectID].version != 9 {
		t.Fatalf("legacy digest row must survive the upgrade, got %+v", s.digest)
	}
	if err := s.applyWtFtsDelta(ctx, projectID, nil, nil, []int64{41}); err != nil {
		t.Fatalf("delete legacy row 41: %v", err)
	}
	if sp := wtSpaceRaw(t, dbPath); sp.DeletedBytes != int64(len(wtSpaceTestContents[1])) {
		t.Fatalf("after deleting legacy row 41 the ledger is %+v, want DeletedBytes %d (bytes, not runes)", sp, len(wtSpaceTestContents[1]))
	}
}

func TestWtFTSSpaceAccountsDeletedBytesThroughWritePaths(t *testing.T) {
	ctx := wtLexicalTestContext(t)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)

	const scopeA, scopeB, scopeC = "/wt/a", "/wt/b", "/wt/c"
	contentA := wtSpaceTestContents
	contentB := []string{wtSpaceTestContents[2], "x"}
	rewrittenA0 := "package main // rewritten 更新\n"

	wtSpaceApplySync(t, ctx, s, scopeA, wtSpaceDesired(scopeA, contentA...))
	wtSpaceApplySync(t, ctx, s, scopeB, wtSpaceDesired(scopeB, contentB...))
	if got := wtSpaceRaw(t, dbPath).DeletedBytes; got != 0 {
		t.Fatalf("inserting rows must not touch the ledger, DeletedBytes = %d", got)
	}

	// A rewrite is delete-old + insert-new: the old content's bytes are retired.
	rewritten := wtSpaceDesired(scopeA, contentA...)
	rewrittenRow := rewritten[scopeA+"/src/f0.go_0"]
	rewrittenRow.content = rewrittenA0
	sum := sha256.Sum256([]byte(rewrittenA0))
	rewrittenRow.sha = hex.EncodeToString(sum[:])
	rewritten[scopeA+"/src/f0.go_0"] = rewrittenRow
	wtSpaceApplySync(t, ctx, s, scopeA, rewritten)
	wantDeleted := int64(len(contentA[0]))
	if got := wtSpaceRaw(t, dbPath).DeletedBytes; got != wantDeleted {
		t.Fatalf("after rewriting a0: DeletedBytes = %d, want %d", got, wantDeleted)
	}

	// A pure delete retires exactly the removed row.
	wtSpaceApplySync(t, ctx, s, scopeB, wtSpaceDesired(scopeB, contentB[0]))
	wantDeleted += int64(len(contentB[1]))
	if got := wtSpaceRaw(t, dbPath).DeletedBytes; got != wantDeleted {
		t.Fatalf("after deleting b1: DeletedBytes = %d, want %d", got, wantDeleted)
	}

	// Ledger rows pointing at another scope's live row or at nothing retire
	// zero bytes and never delete the other scope's row.
	var b0Rowid int64
	if err := s.db.QueryRow(`SELECT rowid FROM wt_fts_meta WHERE project_id = ? AND chunk_key = ?`, scopeB, scopeB+"/src/f0.go_0").Scan(&b0Rowid); err != nil {
		t.Fatalf("read b0 rowid: %v", err)
	}
	for key, rowid := range map[string]int64{scopeC + "/src/hijack.go_0": b0Rowid, scopeC + "/src/dangling.go_0": 1 << 30} {
		if _, err := s.db.Exec(`INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES (?, ?, ?, 'stale')`, key, scopeC, rowid); err != nil {
			t.Fatalf("seed stale ledger row %q: %v", key, err)
		}
	}
	if err := s.removeScopeLocked(ctx, scopeC); err != nil {
		t.Fatalf("removeScopeLocked for a scope holding only stale ledger rows: %v", err)
	}
	if got := wtSpaceRaw(t, dbPath).DeletedBytes; got != wantDeleted {
		t.Fatalf("stale ledger rows must retire zero bytes: DeletedBytes = %d, want %d", got, wantDeleted)
	}
	if n := wtSpaceRowCount(t, dbPath, `SELECT COUNT(*) FROM chunks_fts WHERE rowid = ?`, b0Rowid); n != 1 {
		t.Fatalf("the hijacked row must survive, chunks_fts rows at rowid %d = %d", b0Rowid, n)
	}
	if n := wtSpaceRowCount(t, dbPath, `SELECT COUNT(*) FROM wt_fts_meta WHERE project_id = ?`, scopeC); n != 0 {
		t.Fatalf("stale ledger rows of %q must be dropped, %d left", scopeC, n)
	}

	// Removing a whole scope retires the bytes of its live rows only.
	if err := s.removeScopeLocked(ctx, scopeA); err != nil {
		t.Fatalf("removeScopeLocked for %q: %v", scopeA, err)
	}
	wantDeleted += int64(len(rewrittenA0) + len(contentA[1]) + len(contentA[2]))
	got, err := s.readSpaceLocked(ctx)
	if err != nil {
		t.Fatalf("readSpaceLocked: %v", err)
	}
	if got.DeletedBytes != wantDeleted || got != wtSpaceRaw(t, dbPath) {
		t.Fatalf("after removing scope A: ledger = %+v (raw %+v), want DeletedBytes %d", got, wtSpaceRaw(t, dbPath), wantDeleted)
	}
	if n := wtSpaceRowCount(t, dbPath, `SELECT COUNT(*) FROM wt_fts_meta WHERE project_id = ?`, scopeA); n != 0 {
		t.Fatalf("scope A ledger rows left: %d", n)
	}
	if n := wtSpaceRowCount(t, dbPath, `SELECT COUNT(*) FROM wt_fts_meta WHERE project_id = ?`, scopeB); n != 1 {
		t.Fatalf("scope B must be untouched by the removal of A and C, ledger rows = %d", n)
	}
}

func TestWtFTSSpaceLedgerSumsAcrossBatches(t *testing.T) {
	ctx := wtLexicalTestContext(t)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)

	const scope, rows = "/wt/batched", 501 // two delete batches under the 500-row cap
	contents := make([]string, rows)
	var want int64
	for i := range contents {
		contents[i] = fmt.Sprintf("chunk %04d 等待上限", i)
		want += int64(len(contents[i]))
	}
	wtSpaceApplySync(t, ctx, s, scope, wtSpaceDesired(scope, contents...))
	if err := s.removeScopeLocked(ctx, scope); err != nil {
		t.Fatalf("removeScopeLocked: %v", err)
	}
	if got := wtSpaceRaw(t, dbPath).DeletedBytes; got != want {
		t.Fatalf("DeletedBytes after %d rows in two batches = %d, want %d", rows, got, want)
	}
}

func TestWtFTSSpaceLedgerRollsBackWithItsBatch(t *testing.T) {
	ctx := wtLexicalTestContext(t)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)

	const scope = "/wt/rollback"
	wtSpaceApplySync(t, ctx, s, scope, wtSpaceDesired(scope, wtSpaceTestContents...))
	var rowid0 int64
	if err := s.db.QueryRow(`SELECT rowid FROM wt_fts_meta WHERE project_id = ? AND chunk_key = ?`, scope, scope+"/src/f0.go_0").Scan(&rowid0); err != nil {
		t.Fatalf("read rowid: %v", err)
	}
	// Fail the ledger statement itself: the lexical delete of the same
	// transaction must roll back with it.
	if _, err := s.db.Exec(`CREATE TRIGGER wt_space_test_boom BEFORE UPDATE OF deleted_bytes ON wt_fts_space
		BEGIN SELECT RAISE(ABORT, 'ledger boom'); END`); err != nil {
		t.Fatalf("install failing ledger trigger: %v", err)
	}
	if err := s.applyWtFtsDelta(ctx, scope, nil, nil, []int64{rowid0}); err == nil {
		t.Fatal("a delete batch whose ledger statement fails must return the error")
	} else if !strings.Contains(err.Error(), "ledger boom") {
		t.Fatalf("returned error must carry the ledger failure, got %v", err)
	}
	if got := wtSpaceRaw(t, dbPath).DeletedBytes; got != 0 {
		t.Fatalf("a rolled-back batch must leave no ledger trace, DeletedBytes = %d", got)
	}
	if n := wtSpaceRowCount(t, dbPath, `SELECT COUNT(*) FROM chunks_fts WHERE rowid = ?`, rowid0); n != 1 {
		t.Fatalf("the lexical row must be restored by the rollback, rows at rowid %d = %d", rowid0, n)
	}
	if n := wtSpaceRowCount(t, dbPath, `SELECT COUNT(*) FROM wt_fts_meta WHERE project_id = ?`, scope); n != len(wtSpaceTestContents) {
		t.Fatalf("the ledger row must be restored by the rollback, meta rows = %d", n)
	}

	if _, err := s.db.Exec(`DROP TRIGGER wt_space_test_boom`); err != nil {
		t.Fatalf("drop failing ledger trigger: %v", err)
	}
	if err := s.applyWtFtsDelta(ctx, scope, nil, nil, []int64{rowid0}); err != nil {
		t.Fatalf("retry delete after the ledger works again: %v", err)
	}
	if got := wtSpaceRaw(t, dbPath).DeletedBytes; got != int64(len(wtSpaceTestContents[0])) {
		t.Fatalf("retried delete: DeletedBytes = %d, want %d", got, len(wtSpaceTestContents[0]))
	}
}

func TestWtFTSSpaceCompactionStateTransitionsPersist(t *testing.T) {
	ctx := wtLexicalTestContext(t)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)

	const scope = "/wt/cycle"
	wtSpaceApplySync(t, ctx, s, scope, wtSpaceDesiredForIndices(scope, 0, 1, 2))
	wtSpaceApplySync(t, ctx, s, scope, wtSpaceDesiredForIndices(scope, 0, 1)) // retire f2 only
	retiredFirst := int64(len(wtSpaceTestContents[2]))

	if s.compactionDue(wtFTSSpace{DeletedBytes: retiredFirst}, 0) {
		t.Fatal("the default floor must keep a tiny file from compacting")
	}
	if err := s.markCompactionStartedLocked(ctx); err != nil {
		t.Fatalf("markCompactionStartedLocked: %v", err)
	}
	started, err := s.readSpaceLocked(ctx)
	if err != nil {
		t.Fatalf("readSpaceLocked: %v", err)
	}
	if want := (wtFTSSpace{DeletedBytes: retiredFirst, Compacting: true, CycleDeletedMark: retiredFirst}); started != want {
		t.Fatalf("after start = %+v, want %+v", started, want)
	}
	if err := s.markCompactionProgressLocked(ctx, 3); err != nil {
		t.Fatalf("markCompactionProgressLocked: %v", err)
	}
	if err := s.markCompactionProgressLocked(ctx, 2); err != nil {
		t.Fatalf("markCompactionProgressLocked: %v", err)
	}
	if s.compactionDue(wtFTSSpace{DeletedBytes: retiredFirst, Compacting: true}, 0) ||
		s.compactionDue(wtFTSSpace{DeletedBytes: 1 << 40, Compacting: true}, 0) {
		t.Fatal("a cycle in progress must never be reported due again")
	}

	// Bytes retired while the cycle runs belong to the next one.
	wtSpaceApplySync(t, ctx, s, scope, wtSpaceDesiredForIndices(scope, 0))
	if err := s.markCompactionDoneLocked(ctx); err != nil {
		t.Fatalf("markCompactionDoneLocked: %v", err)
	}
	done, err := s.readSpaceLocked(ctx)
	if err != nil {
		t.Fatalf("readSpaceLocked: %v", err)
	}
	if want := (wtFTSSpace{
		DeletedBytes:          retiredFirst + int64(len(wtSpaceTestContents[1])),
		CompactedDeletedBytes: retiredFirst,
		CycleDeletedMark:      retiredFirst,
	}); done != want {
		t.Fatalf("after done = %+v, want %+v", done, want)
	}
	if got := done.pendingDeletedBytes(); got != int64(len(wtSpaceTestContents[1])) {
		t.Fatalf("pendingDeletedBytes after the cycle = %d, want only the bytes retired during it (%d)", got, len(wtSpaceTestContents[1]))
	}

	// A new cycle starts its own slice count from zero, not from a stale one.
	if _, err := s.db.ExecContext(ctx, `UPDATE wt_fts_space SET cycle_slices = 9 WHERE id = 1`); err != nil {
		t.Fatalf("plant stale cycle_slices: %v", err)
	}
	// A restart in the middle of a cycle keeps its progress and watermark.
	if err := s.markCompactionStartedLocked(ctx); err != nil {
		t.Fatalf("markCompactionStartedLocked: %v", err)
	}
	if err := s.markCompactionProgressLocked(ctx, 4); err != nil {
		t.Fatalf("markCompactionProgressLocked: %v", err)
	}
	before, err := s.readSpaceLocked(ctx)
	if err != nil {
		t.Fatalf("readSpaceLocked: %v", err)
	}
	if err := s.close(); err != nil {
		t.Fatalf("close syncer: %v", err)
	}
	reopened := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	after, err := reopened.readSpaceLocked(ctx)
	if err != nil {
		t.Fatalf("readSpaceLocked after reopen: %v", err)
	}
	if after != before {
		t.Fatalf("compaction state must survive a reopen: before %+v, after %+v", before, after)
	}
	if !after.Compacting || after.CycleSlices != 4 || after.CycleDeletedMark != done.DeletedBytes {
		t.Fatalf("reopened cycle state = %+v, want in progress with 4 slices and mark %d", after, done.DeletedBytes)
	}
}
