package mcp

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// newSQLiteOnlyWorktreeFTSSyncer builds a syncer backed only by the lexical
// SQLite file — no Postgres pool, never the process-wide singleton. Server-level
// tests that route worktree queries must point srv.wtFtsSyncer at the returned
// syncer (see mcp/see1827_timing_test.go) so the lazy singleton never starts.
func newSQLiteOnlyWorktreeFTSSyncer(t *testing.T, ctx context.Context, dbPath string) *worktreeFTSSyncer {
	t.Helper()
	db, err := openWorktreeLexicalFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("open worktree lexical file: %v", err)
	}
	s := newWorktreeFTSSyncer("", dbPath)
	s.db = db
	if err := s.loadDigestAndLedgerLocked(ctx); err != nil {
		_ = db.Close()
		t.Fatalf("load digest and ledger from %s: %v", dbPath, err)
	}
	if s.pool != nil {
		_ = s.close()
		t.Fatal("sqlite-only syncer must not carry a postgres pool")
	}
	t.Cleanup(func() { _ = s.close() })
	return s
}

func wtLexicalTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestOpenWorktreeLexicalFileBootstrap(t *testing.T) {
	ctx := wtLexicalTestContext(t)
	dbPath := filepath.Join(t.TempDir(), "nested", "cache", "worktrees_fts.sqlite")

	db, err := openWorktreeLexicalFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("openWorktreeLexicalFile in missing directory: %v", err)
	}
	defer db.Close()

	var journalMode string
	if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&journalMode); err != nil {
		t.Fatalf("read journal_mode: %v", err)
	}
	if !strings.EqualFold(journalMode, "wal") {
		t.Fatalf("journal_mode = %q, want wal", journalMode)
	}

	// sqlite_master drops the IF NOT EXISTS clause, so the stored text is the
	// executed statement minus it — still a verbatim pin of the schema.
	wantSQL := map[string]string{
		"chunks_fts":              wtChunksFtsDDL,
		"idx_wt_fts_meta_project": "CREATE INDEX IF NOT EXISTS idx_wt_fts_meta_project ON wt_fts_meta(project_id)",
	}
	for name, want := range wantSQL {
		want = strings.Replace(want, "IF NOT EXISTS ", "", 1)
		var got string
		if err := db.QueryRow(`SELECT sql FROM sqlite_master WHERE name = ?`, name).Scan(&got); err != nil {
			t.Fatalf("schema object %s missing: %v", name, err)
		}
		if got != want {
			t.Fatalf("schema object %s SQL mismatch:\ngot:  %s\nwant: %s", name, got, want)
		}
	}
	for _, stmt := range []string{
		`SELECT project_id, chunk_version FROM wt_sync_digest LIMIT 1`,
		`SELECT chunk_key, project_id, rowid, sha FROM wt_fts_meta LIMIT 1`,
		`SELECT id, generation FROM wt_fts_ledger LIMIT 1`,
	} {
		rows, err := db.QueryContext(ctx, stmt)
		if err != nil {
			t.Fatalf("expected bookkeeping query to succeed (%s): %v", stmt, err)
		}
		rows.Close()
	}

	if _, err := db.Exec(`INSERT INTO wt_sync_digest (project_id, chunk_version) VALUES ('/wt/keep', 7)`); err != nil {
		t.Fatalf("seed digest row: %v", err)
	}
	db.Close()

	reopened, err := openWorktreeLexicalFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("reopen existing lexical file: %v", err)
	}
	defer reopened.Close()
	var version int64
	if err := reopened.QueryRow(`SELECT chunk_version FROM wt_sync_digest WHERE project_id = ?`, "/wt/keep").Scan(&version); err != nil {
		t.Fatalf("reopen must be idempotent and preserve rows: %v", err)
	}
	if version != 7 {
		t.Fatalf("persisted chunk_version = %d, want 7", version)
	}
}

func TestOpenWorktreeLexicalFileRebuildsPreR1Digest(t *testing.T) {
	ctx := wtLexicalTestContext(t)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	old, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open old-shape sqlite: %v", err)
	}
	for _, stmt := range []string{
		wtChunksFtsDDL,
		`CREATE TABLE wt_sync_digest (project_id TEXT PRIMARY KEY, chunk_count INTEGER NOT NULL, max_updated_at TEXT NOT NULL)`,
	} {
		if _, err := old.Exec(stmt); err != nil {
			old.Close()
			t.Fatalf("build pre-R1 file: %v", err)
		}
	}
	old.Close()

	db, err := openWorktreeLexicalFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("openWorktreeLexicalFile on pre-R1 file: %v", err)
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT project_id, chunk_version FROM wt_sync_digest LIMIT 1`)
	if err != nil {
		t.Fatalf("rebuilt wt_sync_digest must expose chunk_version: %v", err)
	}
	rows.Close()
}

func TestSQLiteOnlyWorktreeFTSSyncerAppliesDeltaAndClosesWithoutPool(t *testing.T) {
	ctx := wtLexicalTestContext(t)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")

	seed := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	if _, err := seed.db.Exec(`INSERT INTO wt_fts_ledger (id, generation) VALUES (1, ?)`, wtFtsLedgerGeneration); err != nil {
		t.Fatalf("record ledger generation: %v", err)
	}
	if _, err := seed.db.Exec(`INSERT INTO wt_sync_digest (project_id, chunk_version) VALUES ('/wt/ledger', 4)`); err != nil {
		t.Fatalf("seed digest: %v", err)
	}
	seed.close()

	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, dbPath)
	if s.healPending {
		t.Fatal("healPending must be false for a file already at the current ledger generation")
	}
	if s.digest["/wt/ledger"].version != 4 {
		t.Fatalf("loaded digest = %+v, want /wt/ledger version 4", s.digest)
	}

	const projectID = "/wt/a"
	content := "package main\nfunc handler() string { return \"hello\" }\n"
	sum := sha256.Sum256([]byte(content))
	desired := map[string]wtFtsRow{
		projectID + "/a.go_0": {
			id: projectID + "/a.go_0", filePath: projectID + "/a.go",
			startLine: 1, endLine: 2, content: content, sha: hex.EncodeToString(sum[:]),
		},
	}
	meta, err := s.readWtFtsMeta(ctx, projectID)
	if err != nil {
		t.Fatalf("read wt_fts_meta: %v", err)
	}
	inserts, updates, deletes := classifyWtFtsDelta(desired, meta)
	if err := s.applyWtFtsDelta(ctx, projectID, inserts, updates, deletes); err != nil {
		t.Fatalf("applyWtFtsDelta: %v", err)
	}
	var ftsCount int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM chunks_fts WHERE project = ?`, projectID).Scan(&ftsCount); err != nil {
		t.Fatalf("count chunks_fts: %v", err)
	}
	if ftsCount != 1 || wtFtsMetaCount(t, dbPath, projectID) != 1 {
		t.Fatalf("lexical and ledger row counts = (%d, %d), want (1, 1)", ftsCount, wtFtsMetaCount(t, dbPath, projectID))
	}

	if err := s.close(); err != nil {
		t.Fatalf("close sqlite-only syncer: %v", err)
	}
}
