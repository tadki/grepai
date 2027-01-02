package mcp

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func wtCompactCtx(t *testing.T, timeout time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	return ctx
}

// wtCompactContent builds deterministic code-like text whose tokens vary with
// (scope, index, revision) so trigram postings stay diverse.
func wtCompactContent(scopeTag string, idx, rev, minBytes int) string {
	var b strings.Builder
	b.Grow(minBytes + 256)
	fmt.Fprintf(&b, "package worker%d\nfunc handle%s_%d_rev_%d(req string) (string, error) {\n", idx%7, scopeTag, idx, rev)
	for line := 0; b.Len() < minBytes; line++ {
		fmt.Fprintf(&b, "\tresult%d := compute%s_%d_%d_%d(input, %d, value_%s_%d_%d)\n",
			line%13, scopeTag, idx, rev, line, idx*31+line, scopeTag, rev, line*7)
	}
	b.WriteString("\treturn value, nil\n}\n")
	return b.String()
}

// wtCompactMarker is a revision-unique phrase: present in every live row of that
// revision, absent once the revision has been rewritten.
func wtCompactMarker(scopeTag string, rev int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s-rev-%d", scopeTag, rev)))
	return "MARK" + hex.EncodeToString(sum[:6])
}

// wtCompactSyncerFor wraps an opened lexical file in a pool-less syncer so
// tests exercise the product applyWtFtsDelta / removeScopeLocked write paths.
func wtCompactSyncerFor(dbPath string, db *sql.DB) *worktreeFTSSyncer {
	s := newWorktreeFTSSyncer("", dbPath)
	s.db = db
	return s
}

// wtCompactApplyRevision rewrites every row of one scope at a new revision.
// Chunk ids are stable across revisions, so the product path taken is
// classifyWtFtsDelta's updates: delete the old rowid, insert a new one.
func wtCompactApplyRevision(t *testing.T, ctx context.Context, s *worktreeFTSSyncer, scope, rows, rev, rowBytes int) {
	t.Helper()
	projectID := fmt.Sprintf("/wt/c%d", scope)
	scopeTag := fmt.Sprintf("c%d", scope)
	marker := wtCompactMarker(scopeTag, rev)
	desired := make(map[string]wtFtsRow, rows)
	for i := 0; i < rows; i++ {
		body := wtCompactContent(scopeTag, i, rev, rowBytes) + "// " + marker + "\n"
		id := fmt.Sprintf("%s/chunk_%d.go_0", projectID, i)
		sum := sha256.Sum256([]byte(body))
		desired[id] = wtFtsRow{
			id:        id,
			filePath:  fmt.Sprintf("%s/src/handler_%d.go", projectID, i),
			startLine: 1, endLine: 20,
			content: body,
			sha:     hex.EncodeToString(sum[:]),
		}
	}
	meta, err := s.readWtFtsMeta(ctx, projectID)
	if err != nil {
		t.Fatalf("read meta for %s: %v", projectID, err)
	}
	inserts, updates, deletes := classifyWtFtsDelta(desired, meta)
	if err := s.applyWtFtsDelta(ctx, projectID, inserts, updates, deletes); err != nil {
		t.Fatalf("applyWtFtsDelta rev %d for %s: %v", rev, projectID, err)
	}
}

func wtCompactCheckpoint(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	if _, err := db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatalf("wal_checkpoint(TRUNCATE): %v", err)
	}
}

func wtCompactIndexBytes(t *testing.T, ctx context.Context, db *sql.DB) int64 {
	t.Helper()
	var n sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(SUM(LENGTH(block)), 0) FROM chunks_fts_data`).Scan(&n); err != nil {
		t.Fatalf("sum chunks_fts_data bytes: %v", err)
	}
	return n.Int64
}

func wtCompactContentRows(t *testing.T, ctx context.Context, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks_fts_content`).Scan(&n); err != nil {
		t.Fatalf("count chunks_fts_content: %v", err)
	}
	return n
}

func wtCompactFileBytes(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Size()
}

func wtCompactMatchCount(t *testing.T, ctx context.Context, db *sql.DB, phrase string) int {
	t.Helper()
	var n int
	err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks_fts WHERE chunks_fts MATCH ?`, `"`+phrase+`"`).Scan(&n)
	if err != nil {
		t.Fatalf("MATCH %q: %v", phrase, err)
	}
	return n
}

func wtCompactAssertLedgerIntegrity(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	var metaRows, ftsRows, joined int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM wt_fts_meta`).Scan(&metaRows); err != nil {
		t.Fatalf("count meta: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks_fts`).Scan(&ftsRows); err != nil {
		t.Fatalf("count fts rows: %v", err)
	}
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM wt_fts_meta m JOIN chunks_fts c ON c.rowid = m.rowid WHERE c.project = m.project_id`).Scan(&joined); err != nil {
		t.Fatalf("join meta and chunks_fts on rowid: %v", err)
	}
	if metaRows != ftsRows || joined != metaRows {
		t.Fatalf("ledger/rowid mismatch: meta=%d fts=%d joined_owner_match=%d", metaRows, ftsRows, joined)
	}
}

func wtCompactAssertIntegrity(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	if _, err := db.ExecContext(ctx, `INSERT INTO chunks_fts(chunks_fts) VALUES('integrity-check')`); err != nil {
		t.Fatalf("fts5 integrity-check: %v", err)
	}
	var res string
	if err := db.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&res); err != nil || res != "ok" {
		t.Fatalf("PRAGMA integrity_check = %q err=%v", res, err)
	}
}

func wtCompactPin(t *testing.T, ctx context.Context, db *sql.DB) *sql.Conn {
	t.Helper()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("pin connection: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// wtCompactRunCycle runs the official incremental-optimize recipe (one negative
// first slice, then positive slices) until FTS5 reports nothing left to merge,
// then proves the next positive slice is a no-op. It returns the slice count.
func wtCompactRunCycle(t *testing.T, ctx context.Context, conn *sql.Conn, pages, maxSlices int) int {
	t.Helper()
	slices := 0
	done := false
	for i := 0; i < maxSlices; i++ {
		var err error
		done, err = wtFTSMergeSlice(ctx, conn, pages, i == 0)
		if err != nil {
			t.Fatalf("merge slice %d: %v", i, err)
		}
		slices++
		if done {
			break
		}
	}
	if !done {
		t.Fatalf("merge cycle did not finish within %d slices", maxSlices)
	}
	extra, err := wtFTSMergeSlice(ctx, conn, pages, false)
	if err != nil {
		t.Fatalf("positive slice after done: %v", err)
	}
	if !extra {
		t.Fatal("positive slice after done reported more merge work")
	}
	return slices
}

// wtCompactFreshMode reads auto_vacuum through a brand-new handle so a pragma
// left on a pooled connection cannot masquerade as the on-disk mode.
func wtCompactFreshMode(t *testing.T, path string) int {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatalf("open fresh handle: %v", err)
	}
	defer db.Close()
	var mode int
	if err := db.QueryRow(`PRAGMA auto_vacuum`).Scan(&mode); err != nil {
		t.Fatalf("read auto_vacuum on fresh handle: %v", err)
	}
	return mode
}

func wtCompactLegacySchema(db *sql.DB) error {
	for _, stmt := range []string{
		`PRAGMA journal_mode=wal`,
		wtChunksFtsDDL,
		`CREATE TABLE IF NOT EXISTS wt_fts_meta (chunk_key TEXT PRIMARY KEY, project_id TEXT NOT NULL, rowid INTEGER NOT NULL, sha TEXT NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS idx_wt_fts_meta_project ON wt_fts_meta(project_id)`,
		`CREATE TABLE IF NOT EXISTS wt_sync_digest (project_id TEXT PRIMARY KEY, chunk_version INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS wt_fts_ledger (id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER NOT NULL)`,
		wtFTSSpaceDDL,
		`INSERT OR IGNORE INTO wt_fts_space (id) VALUES (1)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			return err
		}
	}
	return nil
}

func TestWTFTSMergeSliceConvergesWithoutTouchingRowIDs(t *testing.T) {
	ctx := wtCompactCtx(t, 180*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	db, err := openWorktreeLexicalFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("open lexical file: %v", err)
	}
	defer db.Close()
	s := wtCompactSyncerFor(dbPath, db)

	for scope := 0; scope < 4; scope++ {
		wtCompactApplyRevision(t, ctx, s, scope, 120, 0, 900)
	}
	for rev := 1; rev <= 8; rev++ {
		wtCompactApplyRevision(t, ctx, s, rev%4, 120, rev, 900)
	}
	wtCompactCheckpoint(t, ctx, db)
	before := wtCompactDumpRowIDs(t, ctx, db)
	bloated := wtCompactIndexBytes(t, ctx, db)

	conn := wtCompactPin(t, ctx, db)
	slices := wtCompactRunCycle(t, ctx, conn, 100, 20000)
	after := wtCompactIndexBytes(t, ctx, db)
	t.Logf("cycle: slices=%d index_blobs %.2fMiB -> %.2fMiB", slices, float64(bloated)/1048576, float64(after)/1048576)

	// A fresh negative first slice on an already optimized index: observe and
	// record what FTS5 does, then prove it still converges and keeps data.
	negDone, err := wtFTSMergeSlice(ctx, conn, 100, true)
	if err != nil {
		t.Fatalf("negative slice on optimized index: %v", err)
	}
	t.Logf("negative first slice on optimized index: done=%t", negDone)
	if !negDone {
		wtCompactRunCycle(t, ctx, conn, 100, 20000)
	}

	wtCompactAssertIntegrity(t, ctx, db)
	wtCompactAssertLedgerIntegrity(t, ctx, db)
	afterAll := wtCompactDumpRowIDs(t, ctx, db)
	if len(before) != len(afterAll) {
		t.Fatalf("row count changed: %d -> %d", len(before), len(afterAll))
	}
	for i := range before {
		if before[i] != afterAll[i] {
			t.Fatalf("rowid/chunk_key at %d changed: %s -> %s", i, before[i], afterAll[i])
		}
	}
}

func wtCompactDumpRowIDs(t *testing.T, ctx context.Context, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT rowid, chunk_key FROM chunks_fts ORDER BY rowid`)
	if err != nil {
		t.Fatalf("dump rowids: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id int64
		var k string
		if err := rows.Scan(&id, &k); err != nil {
			t.Fatalf("scan rowid: %v", err)
		}
		out = append(out, fmt.Sprintf("%d:%s", id, k))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("dump rows err: %v", err)
	}
	return out
}

func TestWTFTSMergeSliceRejectsNonPositivePages(t *testing.T) {
	ctx := wtCompactCtx(t, 30*time.Second)
	db, err := openWorktreeLexicalFile(ctx, filepath.Join(t.TempDir(), "worktrees_fts.sqlite"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	conn := wtCompactPin(t, ctx, db)
	if _, err := wtFTSMergeSlice(ctx, conn, 0, false); err == nil {
		t.Fatal("wtFTSMergeSlice(pages=0) must return an error")
	}
	if _, err := wtFTSMergeSlice(ctx, conn, -10, false); err == nil {
		t.Fatal("wtFTSMergeSlice(pages<0) must return an error")
	}
}

func TestWTFTSPageStatsAndVacuumHelpers(t *testing.T) {
	ctx := wtCompactCtx(t, 60*time.Second)

	if got := (wtFTSPageStats{PageSize: 4096, PageCount: 100, FreelistPages: 20}).LiveBytes(); got != 80*4096 {
		t.Fatalf("LiveBytes = %d, want %d", got, 80*4096)
	}
	if got := (wtFTSPageStats{PageSize: 4096, PageCount: 10, FreelistPages: 30}).LiveBytes(); got != 0 {
		t.Fatalf("LiveBytes must clamp at 0, got %d", got)
	}
	if got := wtFTSVacuumFloor(wtFTSPageStats{PageCount: 1000}); got != 1024 {
		t.Fatalf("VacuumFloor small db = %d, want 1024", got)
	}
	if got := wtFTSVacuumFloor(wtFTSPageStats{PageCount: 100000}); got != 1024 {
		t.Fatalf("VacuumFloor db below floor = %d, want 1024", got)
	}
	if got := wtFTSVacuumFloor(wtFTSPageStats{PageCount: 1000000}); got != 5000 {
		t.Fatalf("VacuumFloor large db = %d, want 5000", got)
	}

	path := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	db, err := openWorktreeLexicalFile(ctx, path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	s := wtCompactSyncerFor(path, db)
	for scope := 0; scope < 4; scope++ {
		wtCompactApplyRevision(t, ctx, s, scope, 80, 0, 700)
	}
	wtCompactCheckpoint(t, ctx, db)
	before := wtCompactFileBytes(t, path)
	if err := s.removeScopeLocked(ctx, "/wt/c1"); err != nil {
		t.Fatalf("remove scope: %v", err)
	}
	if err := s.removeScopeLocked(ctx, "/wt/c2"); err != nil {
		t.Fatalf("remove scope: %v", err)
	}
	wtCompactCheckpoint(t, ctx, db)
	st, err := wtFTSReadPageStats(ctx, db)
	if err != nil {
		t.Fatalf("page stats: %v", err)
	}
	// Scope removal left free pages behind. A file this small sits below the
	// vacuum floor, so a caller honoring wtFTSVacuumFloor would leave them for
	// reuse; the primitive itself always returns what it is told to.
	if st.PageSize <= 0 || st.PageCount <= 0 || st.FreelistPages == 0 || st.FreelistPages > st.PageCount {
		t.Fatalf("expected free pages after scope removal, got %+v", st)
	}
	if floor := wtFTSVacuumFloor(st); floor != 1024 || st.FreelistPages > floor {
		t.Fatalf("small file must sit below the 1024-page vacuum floor: %+v floor=%d", st, floor)
	}

	conn := wtCompactPin(t, ctx, db)
	// Non-positive page counts are no-ops: the free pages stay.
	if err := wtFTSIncrementalVacuum(ctx, conn, 0); err != nil {
		t.Fatalf("incremental vacuum(0): %v", err)
	}
	if err := wtFTSIncrementalVacuum(ctx, conn, -5); err != nil {
		t.Fatalf("incremental vacuum(-5): %v", err)
	}
	if again, _ := wtFTSReadPageStats(ctx, db); again.FreelistPages != st.FreelistPages {
		t.Fatalf("no-op vacuum changed freelist: %d -> %d", st.FreelistPages, again.FreelistPages)
	}
	// A real step returns pages to the filesystem.
	if err := wtFTSIncrementalVacuum(ctx, conn, wtFTSVacuumPagesPerStep); err != nil {
		t.Fatalf("incremental vacuum: %v", err)
	}
	wtCompactCheckpoint(t, ctx, db)
	if after := wtCompactFileBytes(t, path); after >= before {
		t.Fatalf("incremental vacuum did not shrink the file: before=%d after=%d", before, after)
	}
}

func TestWTFTSOpenLexicalFileAutoVacuumModes(t *testing.T) {
	ctx := wtCompactCtx(t, 120*time.Second)

	freshPath := filepath.Join(t.TempDir(), "fresh.sqlite")
	fresh, err := openWorktreeLexicalFile(ctx, freshPath)
	if err != nil {
		t.Fatalf("openWorktreeLexicalFile new: %v", err)
	}
	defer fresh.Close()
	if mode, err := wtFTSAutoVacuumMode(ctx, fresh); err != nil || mode != 2 {
		t.Fatalf("new file auto_vacuum = %d (%v), want 2", mode, err)
	}

	// journal_size_limit rides on the DSN, so every pooled connection carries it.
	var conns []*sql.Conn
	for i := 0; i < 4; i++ {
		c, err := fresh.Conn(ctx)
		if err != nil {
			t.Fatalf("pin conn %d: %v", i, err)
		}
		conns = append(conns, c)
	}
	for i, c := range conns {
		var limit int64
		if err := c.QueryRowContext(ctx, `PRAGMA journal_size_limit`).Scan(&limit); err != nil {
			t.Fatalf("read journal_size_limit: %v", err)
		}
		if limit != wtFTSWalSizeLimitBytes {
			t.Fatalf("conn %d journal_size_limit = %d, want %d", i, limit, wtFTSWalSizeLimitBytes)
		}
	}
	for _, c := range conns {
		_ = c.Close()
	}

	// The product write path works on this bootstrap and a reopened file keeps mode 2.
	s := wtCompactSyncerFor(freshPath, fresh)
	wtCompactApplyRevision(t, ctx, s, 0, 20, 0, 600)
	wtCompactAssertLedgerIntegrity(t, ctx, fresh)
	fresh.Close()
	fresh2, err := openWorktreeLexicalFile(ctx, freshPath)
	if err != nil {
		t.Fatalf("openWorktreeLexicalFile reopen: %v", err)
	}
	defer fresh2.Close()
	if mode, err := wtFTSAutoVacuumMode(ctx, fresh2); err != nil || mode != 2 {
		t.Fatalf("reopened file auto_vacuum = %d (%v), want 2", mode, err)
	}
	if n := wtCompactContentRows(t, ctx, fresh2); n != 20 {
		t.Fatalf("rows after reopen = %d, want 20", n)
	}
}

func TestWTFTSOpenLexicalFileKeepsLegacyFileUntouched(t *testing.T) {
	ctx := wtCompactCtx(t, 120*time.Second)
	legacyPath := filepath.Join(t.TempDir(), "legacy.sqlite")
	legacy, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatalf("open legacy: %v", err)
	}
	if err := wtCompactLegacySchema(legacy); err != nil {
		t.Fatalf("build legacy schema: %v", err)
	}
	s := wtCompactSyncerFor(legacyPath, legacy)
	wtCompactApplyRevision(t, ctx, s, 0, 30, 0, 600)
	wtCompactCheckpoint(t, ctx, legacy)
	if mode, err := wtFTSAutoVacuumMode(ctx, legacy); err != nil || mode != 0 {
		t.Fatalf("legacy file built with auto_vacuum = %d (%v), want 0", mode, err)
	}
	legacy.Close()
	before := wtCompactFileBytes(t, legacyPath)

	reopened, err := openWorktreeLexicalFile(ctx, legacyPath)
	if err != nil {
		t.Fatalf("openWorktreeLexicalFile on legacy: %v", err)
	}
	defer reopened.Close()
	if mode := wtCompactFreshMode(t, legacyPath); mode != 0 {
		t.Fatalf("legacy file must keep auto_vacuum=0, got %d", mode)
	}
	if n := wtCompactContentRows(t, ctx, reopened); n != 30 {
		t.Fatalf("legacy rows = %d, want 30", n)
	}
	if after := wtCompactFileBytes(t, legacyPath); after < before {
		t.Fatalf("legacy file was vacuumed behind the caller's back: before=%d after=%d", before, after)
	}
	// Product writes keep working on the legacy file.
	s2 := wtCompactSyncerFor(legacyPath, reopened)
	wtCompactApplyRevision(t, ctx, s2, 0, 30, 1, 600)
	wtCompactAssertLedgerIntegrity(t, ctx, reopened)
}

// wtCompactLegacyWithFreePages builds a file without auto_vacuum, then removes
// three of four scopes so DELETE leaves free pages behind.
func wtCompactLegacyWithFreePages(t *testing.T, ctx context.Context) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "legacy.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open legacy: %v", err)
	}
	defer db.Close()
	if err := wtCompactLegacySchema(db); err != nil {
		t.Fatalf("build legacy schema: %v", err)
	}
	s := wtCompactSyncerFor(path, db)
	for scope := 0; scope < 4; scope++ {
		wtCompactApplyRevision(t, ctx, s, scope, 100, 0, 900)
	}
	wtCompactCheckpoint(t, ctx, db)
	for scope := 1; scope < 4; scope++ {
		if err := s.removeScopeLocked(ctx, fmt.Sprintf("/wt/c%d", scope)); err != nil {
			t.Fatalf("remove scope %d: %v", scope, err)
		}
	}
	wtCompactCheckpoint(t, ctx, db)
	return path
}

func TestWTFTSUpgradeAutoVacuumPaths(t *testing.T) {
	openRW := func(t *testing.T, path string) *sql.DB {
		t.Helper()
		db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(3000)")
		if err != nil {
			t.Fatalf("open %s: %v", path, err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}

	t.Run("insufficient free space skips", func(t *testing.T) {
		ctx := wtCompactCtx(t, 120*time.Second)
		path := wtCompactLegacyWithFreePages(t, ctx)
		db := openRW(t, path)
		conn := wtCompactPin(t, ctx, db)
		st, err := wtFTSReadPageStats(ctx, db)
		if err != nil {
			t.Fatalf("page stats: %v", err)
		}
		before := wtCompactFileBytes(t, path)
		upgraded, reason, err := wtFTSUpgradeAutoVacuum(ctx, conn, path, st, wtFTSMinFreeRatioUpgrade, func(string) (int64, error) { return 10, nil })
		if err != nil || upgraded || reason == "" {
			t.Fatalf("insufficient space: got (%v, %q, %v), want (false, reason, nil)", upgraded, reason, err)
		}
		if after := wtCompactFileBytes(t, path); after != before {
			t.Fatalf("file changed during skipped upgrade: before=%d after=%d", before, after)
		}
		t.Logf("skip reason: %s", reason)
	})

	t.Run("sufficient free space upgrades and shrinks", func(t *testing.T) {
		ctx := wtCompactCtx(t, 180*time.Second)
		path := wtCompactLegacyWithFreePages(t, ctx)
		before := wtCompactFileBytes(t, path)
		db := openRW(t, path)
		conn := wtCompactPin(t, ctx, db)
		st, err := wtFTSReadPageStats(ctx, db)
		if err != nil {
			t.Fatalf("page stats: %v", err)
		}
		upgraded, reason, err := wtFTSUpgradeAutoVacuum(ctx, conn, path, st, wtFTSMinFreeRatioUpgrade, func(string) (int64, error) {
			return st.LiveBytes() * 100, nil
		})
		if err != nil || !upgraded || reason != "" {
			t.Fatalf("upgrade: got (%v, %q, %v), want (true, \"\", nil)", upgraded, reason, err)
		}
		// No extra checkpoint here: the upgrade itself must land the compacted
		// pages in the main file, otherwise a huge WAL would stay on disk.
		if mode := wtCompactFreshMode(t, path); mode != 2 {
			t.Fatalf("auto_vacuum after upgrade = %d, want 2", mode)
		}
		after := wtCompactFileBytes(t, path)
		if after >= before {
			t.Fatalf("expected file to shrink right after upgrade VACUUM: before=%d after=%d", before, after)
		}
		t.Logf("upgrade shrink: before=%d after=%d live=%d", before, after, st.LiveBytes())
		if n := wtCompactContentRows(t, ctx, db); n != 100 {
			t.Fatalf("remaining rows = %d, want 100", n)
		}
		wtCompactAssertIntegrity(t, ctx, db)
	})

	t.Run("already incremental is a no-op", func(t *testing.T) {
		ctx := wtCompactCtx(t, 60*time.Second)
		path := filepath.Join(t.TempDir(), "inc.sqlite")
		db, err := openWorktreeLexicalFile(ctx, path)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer db.Close()
		conn := wtCompactPin(t, ctx, db)
		st, err := wtFTSReadPageStats(ctx, db)
		if err != nil {
			t.Fatalf("page stats: %v", err)
		}
		probed := false
		upgraded, reason, err := wtFTSUpgradeAutoVacuum(ctx, conn, path, st, wtFTSMinFreeRatioUpgrade, func(string) (int64, error) {
			probed = true
			return 0, nil
		})
		if err != nil || upgraded || reason != "" {
			t.Fatalf("already incremental: got (%v, %q, %v)", upgraded, reason, err)
		}
		if probed {
			t.Fatal("free space must not be probed when auto_vacuum is already enabled")
		}
	})

	t.Run("canceled context leaves database intact", func(t *testing.T) {
		path := wtCompactLegacyWithFreePages(t, wtCompactCtx(t, 120*time.Second))
		ctx, cancel := context.WithCancel(context.Background())
		db := openRW(t, path)
		conn, err := db.Conn(context.Background())
		if err != nil {
			t.Fatalf("pin conn: %v", err)
		}
		defer conn.Close()
		cancel()
		st, err := wtFTSReadPageStats(context.Background(), db)
		if err != nil {
			t.Fatalf("page stats: %v", err)
		}
		upgraded, _, err := wtFTSUpgradeAutoVacuum(ctx, conn, path, st, wtFTSMinFreeRatioUpgrade, func(string) (int64, error) { return 1 << 40, nil })
		if err == nil || upgraded {
			t.Fatalf("canceled ctx: expected error and upgraded=false, got (%v, %v)", upgraded, err)
		}
		t.Logf("canceled upgrade error: %v", err)
		live := wtCompactCtx(t, 60*time.Second)
		wtCompactAssertIntegrity(t, live, db)
		if mode := wtCompactFreshMode(t, path); mode != 0 {
			t.Fatalf("auto_vacuum on disk after failed VACUUM = %d, want 0", mode)
		}
		if n := wtCompactContentRows(t, live, db); n != 100 {
			t.Fatalf("rows after canceled upgrade = %d, want 100", n)
		}
		s := wtCompactSyncerFor(path, db)
		wtCompactApplyRevision(t, live, s, 0, 100, 1, 900)
		wtCompactAssertLedgerIntegrity(t, live, db)
	})

	t.Run("free space probe failure is returned", func(t *testing.T) {
		ctx := wtCompactCtx(t, 120*time.Second)
		path := wtCompactLegacyWithFreePages(t, ctx)
		db := openRW(t, path)
		conn := wtCompactPin(t, ctx, db)
		st, err := wtFTSReadPageStats(ctx, db)
		if err != nil {
			t.Fatalf("page stats: %v", err)
		}
		upgraded, _, err := wtFTSUpgradeAutoVacuum(ctx, conn, path, st, wtFTSMinFreeRatioUpgrade, func(string) (int64, error) {
			return 0, os.ErrPermission
		})
		if err == nil || upgraded {
			t.Fatalf("probe failure: expected error and upgraded=false, got (%v, %v)", upgraded, err)
		}
		if mode := wtCompactFreshMode(t, path); mode != 0 {
			t.Fatalf("auto_vacuum must stay 0, got %d", mode)
		}
	})
}

func TestWTFTSFreeDiskBytes(t *testing.T) {
	dir := t.TempDir()
	free, err := wtFTSFreeDiskBytes(dir)
	if err != nil {
		t.Fatalf("wtFTSFreeDiskBytes(%s): %v", dir, err)
	}
	if free <= 0 {
		t.Fatalf("free bytes = %d, want > 0", free)
	}
	if _, err := wtFTSFreeDiskBytes(filepath.Join(dir, "does", "not", "exist")); err == nil {
		t.Fatal("wtFTSFreeDiskBytes on missing directory must fail")
	}
}
