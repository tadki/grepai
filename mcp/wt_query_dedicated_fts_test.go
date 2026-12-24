package mcp

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/search"
	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite"
)

// wtFtsSyncerFor builds a test-owned syncer instance (never the process
// singleton) and opens it: the SQLite file exists in WAL mode right after.
func wtFtsSyncerFor(t *testing.T, ctx context.Context, dsn, dbPath string) *worktreeFTSSyncer {
	t.Helper()
	s := newWorktreeFTSSyncer(dsn, dbPath)
	if err := s.open(ctx); err != nil {
		t.Fatalf("open worktree fts syncer: %v", err)
	}
	t.Cleanup(func() { _ = s.close() })
	return s
}

func wtFTSRowCount(t *testing.T, dbPath, pathPrefix string) int {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open fts file: %v", err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT file_path FROM chunks_fts`)
	if err != nil {
		t.Fatalf("query fts rows: %v", err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var fp string
		if err := rows.Scan(&fp); err != nil {
			t.Fatalf("scan fts row: %v", err)
		}
		if strings.HasPrefix(fp, pathPrefix) {
			n++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate fts rows: %v", err)
	}
	return n
}

// wtSeedWorktreeScope stores rows for one worktree scope in the dedicated
// tables and returns the chunks it wrote.
func wtSeedWorktreeScope(t *testing.T, ctx context.Context, dsn, root string, files map[string]string) []store.Chunk {
	t.Helper()
	const dims = 3
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, "wt-fts-namespace")
	if err != nil {
		t.Fatalf("worktree store %s: %v", root, err)
	}
	t.Cleanup(func() { _ = st.Close() })
	vec := []float32{1, 0, 0}
	var chunks []store.Chunk
	for rel, content := range files {
		rel = filepath.ToSlash(rel)
		chunks = append(chunks, store.Chunk{
			ID: root + "/" + rel + "_0", FilePath: root + "/" + rel, StartLine: 1, EndLine: 4,
			Content: content, Vector: append([]float32(nil), vec...),
			Hash: rel + "-hash", ContentHash: "hash-" + rel, UpdatedAt: time.Now(),
		})
	}
	if err := st.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("seed worktree chunks: %v", err)
	}
	for _, c := range chunks {
		if err := st.SaveDocument(ctx, store.Document{Path: c.FilePath, Hash: c.Hash, ChunkIDs: []string{c.ID}}); err != nil {
			t.Fatalf("seed worktree doc: %v", err)
		}
	}
	if err := st.SaveDocument(ctx, store.Document{Path: root + "/__wt_ready__", Hash: "ready-hash", ChunkIDs: []string{}}); err != nil {
		t.Fatalf("seed ready marker: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})
	return chunks
}

// TestWTSQueryChunksFtsDDLMatchesVendor covers §SPEC-006's DDL contract: the
// worktree lexical table is created with exactly the vendor hybrid_search
// statement, and the resulting table behaves like it — trigram tokenization
// (CJK substring match), bm25() ranking and UNINDEXED metadata columns.
func TestWTSQueryChunksFtsDDLMatchesVendor(t *testing.T) {
	// The vendor _open_db statement, character for character.
	const vendorDDL = "CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED, end_line UNINDEXED, project UNINDEXED, content, tokenize='trigram')"
	if wtChunksFtsDDL != vendorDDL {
		t.Fatalf("chunks_fts DDL must match the vendor statement verbatim:\ngot:  %s\nwant: %s", wtChunksFtsDDL, vendorDDL)
	}

	// Behavioral equivalence: a table created from the DDL answers the same
	// queries the vendor-built table answers.
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(wtChunksFtsDDL); err != nil {
		t.Fatalf("create chunks_fts from the shared DDL: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content)
		VALUES ('k1', '/wt/src/a.py', 1, 3, '/wt', '宿主等待上限 pinned orchestrator')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var filePath string
	var score float64
	if err := db.QueryRow(`SELECT file_path, bm25(chunks_fts) FROM chunks_fts WHERE chunks_fts MATCH ?`, `"等待上限"`).
		Scan(&filePath, &score); err != nil {
		t.Fatalf("trigram CJK MATCH must work on the vendor-shaped table: %v", err)
	}
	if filePath != "/wt/src/a.py" {
		t.Fatalf("MATCH returned %q", filePath)
	}
}

// TestWTSFTSWALAndSchema covers §SPEC-007's storage face: the shared worktree
// lexical file is created in WAL mode with the vendor-shaped schema, so
// concurrent readers are never blocked by the syncer's writes.
func TestWTSFTSWALAndSchema(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := wtFtsSyncerFor(t, ctx, dsn, dbPath)

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	var mode string
	if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil {
		t.Fatalf("read journal_mode: %v", err)
	}
	if !strings.EqualFold(mode, "wal") {
		t.Fatalf("worktrees_fts.sqlite must be WAL, journal_mode=%q", mode)
	}
	_ = db.Close()

	// LOW-4: a file carrying the pre-R1 wt_sync_digest shape must open
	// cleanly — the syncer rebuilds the bookkeeping table instead of failing
	// forever on the schema mismatch.
	oldShape := filepath.Join(t.TempDir(), "old_digest.sqlite")
	odb, err := sql.Open("sqlite", oldShape)
	if err != nil {
		t.Fatalf("open old-shape sqlite: %v", err)
	}
	for _, stmt := range []string{
		wtChunksFtsDDL,
		`CREATE TABLE wt_sync_digest (project_id TEXT PRIMARY KEY, chunk_count INTEGER NOT NULL, max_updated_at TEXT NOT NULL)`,
	} {
		if _, err := odb.Exec(stmt); err != nil {
			t.Fatalf("build old-shape file: %v", err)
		}
	}
	_ = odb.Close()

	sOld := newWorktreeFTSSyncer(dsn, oldShape)
	if err := sOld.open(ctx); err != nil {
		t.Fatalf("a pre-R1 lexical file must open with a rebuilt digest table: %v", err)
	}
	_ = sOld.close()

	// The syncer's own connection sees the same schema; a row inserted through
	// it is immediately visible through a second connection.
	root := "/tmp/see1808-wal-" + wtRandomMcpSuffix(t)
	wtSeedWorktreeScope(t, ctx, dsn, root, map[string]string{
		"src/a.py": "File: src/a.py\n\nwalSchema probe body",
	})
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}
	if n := wtFTSRowCount(t, dbPath, root+"/"); n != 1 {
		t.Fatalf("synced scope must hold 1 fts row, got %d", n)
	}
}

func wtRandomMcpSuffix(t *testing.T) string {
	t.Helper()
	buf := make([]byte, 4)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("random suffix: %v", err)
	}
	return hex.EncodeToString(buf)
}

// TestWTSFTSSyncDeltaAndRecycle covers §SPEC-007's sync face: new scopes
// appear in the lexical file within one pass, content changes are rewritten
// (delete+insert by rowid), scopes that vanish from Postgres are cleaned up,
// and a restarted syncer with a persisted digest performs zero writes when
// nothing changed.
func TestWTSFTSSyncDeltaAndRecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := wtFtsSyncerFor(t, ctx, dsn, dbPath)

	const dims = 3
	root := "/tmp/see1808-sync-" + wtRandomMcpSuffix(t)
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, "wt-fts-namespace")
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	upd := time.Now()
	mkChunk := func(id, content string, at time.Time) store.Chunk {
		return store.Chunk{
			ID: id, FilePath: id[:strings.LastIndex(id, "_")], StartLine: 1, EndLine: 4,
			Content: content, Vector: []float32{1, 0, 0},
			Hash: id + "-hash", ContentHash: "hash-" + id, UpdatedAt: at,
		}
	}
	chunks := []store.Chunk{
		mkChunk(root+"/src/a.py_0", "syncDelta alpha first body", upd),
		mkChunk(root+"/src/a.py_1", "syncDelta beta second body", upd),
		mkChunk(root+"/docs/b.md_0", "syncDelta gamma doc body", upd),
	}
	if err := st.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("save chunks: %v", err)
	}

	// Pass 1: the new scope is synced.
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("syncOnce 1: %v", err)
	}
	if n := wtFTSRowCount(t, dbPath, root+"/"); n != 3 {
		t.Fatalf("after pass 1 the scope must hold 3 fts rows, got %d", n)
	}

	// Pass 2 with nothing changed: the digest must suppress all writes.
	// Drift probe: delete one synced row behind the syncer's back — a no-op
	// pass must leave it deleted, only a full (wrong) resync would restore it.
	conn, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := conn.Exec(`DELETE FROM chunks_fts WHERE chunk_key = ?`, root+"/src/a.py_0"); err != nil {
		t.Fatalf("drift probe delete: %v", err)
	}
	if _, err := conn.Exec(`DELETE FROM wt_fts_meta WHERE chunk_key = ?`, root+"/src/a.py_0"); err != nil {
		t.Fatalf("drift probe meta delete: %v", err)
	}
	_ = conn.Close()
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("syncOnce 2 (no delta): %v", err)
	}
	if n := wtFTSRowCount(t, dbPath, root+"/"); n != 2 {
		t.Fatalf("a no-delta pass must not rewrite the drifted row (got %d fts rows, want 2)", n)
	}

	// Content change on the same chunk key (count identical, updated_at
	// bumped): the row is rewritten with the new content.
	upd2 := upd.Add(2 * time.Second)
	chunks[1].Content = "syncDelta beta REWRITTEN body"
	chunks[1].UpdatedAt = upd2
	if err := st.SaveChunks(ctx, []store.Chunk{chunks[1]}); err != nil {
		t.Fatalf("update chunk: %v", err)
	}
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("syncOnce 3: %v", err)
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	var content string
	if err := db.QueryRow(`SELECT content FROM chunks_fts WHERE chunks_fts MATCH ?`, `"REWRITTEN"`).Scan(&content); err != nil {
		t.Fatalf("rewritten content must be searchable: %v", err)
	}
	if !strings.Contains(content, "REWRITTEN") {
		t.Fatalf("rewritten row content mismatch: %q", content)
	}
	if n := wtFTSRowCount(t, dbPath, root+"/"); n != 3 {
		t.Fatalf("content rewrite must not change the row count, got %d", n)
	}

	// Restart resilience: a fresh syncer instance loads the persisted digest;
	// a no-delta pass performs zero writes. Same drift probe as above: the
	// deleted row must stay deleted across a restarted syncer's pass.
	s2 := newWorktreeFTSSyncer(dsn, dbPath)
	if err := s2.open(ctx); err != nil {
		t.Fatalf("reopen syncer: %v", err)
	}
	t.Cleanup(func() { _ = s2.close() })
	conn2, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := conn2.Exec(`DELETE FROM chunks_fts WHERE chunk_key = ?`, root+"/docs/b.md_0"); err != nil {
		t.Fatalf("restart drift probe delete: %v", err)
	}
	if _, err := conn2.Exec(`DELETE FROM wt_fts_meta WHERE chunk_key = ?`, root+"/docs/b.md_0"); err != nil {
		t.Fatalf("restart drift probe meta delete: %v", err)
	}
	_ = conn2.Close()
	if err := s2.syncOnce(ctx); err != nil {
		t.Fatalf("restart syncOnce: %v", err)
	}
	if n := wtFTSRowCount(t, dbPath, root+"/"); n != 2 {
		t.Fatalf("a restarted syncer with a persisted digest must not resync (got %d fts rows, want 2)", n)
	}

	// Recycle: rows vanish from Postgres -> the lexical rows are cleaned.
	if err := st.DeleteProjectData(ctx, root); err != nil {
		t.Fatalf("delete project data: %v", err)
	}
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("syncOnce 4: %v", err)
	}
	if n := wtFTSRowCount(t, dbPath, root+"/"); n != 0 {
		t.Fatalf("a scope deleted from Postgres must lose its lexical rows, got %d", n)
	}
}

// TestWTSFTSConcurrentReadDuringWrite covers §SPEC-007's concurrency face:
// while the syncer keeps writing batches into the WAL file, concurrent BM25
// readers never observe SQLITE_BUSY / "database is locked".
func TestWTSFTSConcurrentReadDuringWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := wtFtsSyncerFor(t, ctx, dsn, dbPath)

	const dims = 3
	root := "/tmp/see1808-conc-" + wtRandomMcpSuffix(t)
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, "wt-fts-namespace")
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	stop := make(chan struct{})
	var writerErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 12; i++ {
			chunks := make([]store.Chunk, 0, 40)
			for j := 0; j < 40; j++ {
				chunks = append(chunks, store.Chunk{
					ID:        fmt.Sprintf("%s/src/gen_%d_%d.py_0", root, i, j),
					FilePath:  fmt.Sprintf("%s/src/gen_%d_%d.py", root, i, j),
					StartLine: 1, EndLine: 4,
					Content: fmt.Sprintf("concurrentLock probe %d %d body", i, j),
					Vector:  []float32{1, 0, 0},
					Hash:    fmt.Sprintf("c-%d-%d", i, j), ContentHash: fmt.Sprintf("cc-%d-%d", i, j),
					UpdatedAt: time.Now(),
				})
			}
			if err := st.SaveChunks(ctx, chunks); err != nil {
				writerErr = err
				return
			}
			if err := s.syncOnce(ctx); err != nil {
				writerErr = err
				return
			}
		}
	}()

	lexCfg := config.HybridConfig{
		Enabled:    true,
		Backend:    config.HybridBackendFTS5,
		SqlitePath: dbPath,
	}
	lex, err := search.NewLexicalSearcher(lexCfg, st)
	if err != nil {
		t.Fatalf("lexical searcher: %v", err)
	}
	defer lex.Close()
	busyErrors := 0
	queries := 0
	for i := 0; i < 60; i++ {
		_, err := lex.Search(ctx, "concurrentLock probe", 10, root+"/")
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "locked") || strings.Contains(err.Error(), "SQLITE_BUSY") {
				busyErrors++
			} else {
				t.Fatalf("unexpected lexical query error: %v", err)
			}
		} else {
			queries++
		}
		select {
		case <-stop:
		case <-time.After(2 * time.Millisecond):
		}
	}
	wg.Wait()
	if writerErr != nil {
		t.Fatalf("writer failed: %v", writerErr)
	}
	if busyErrors != 0 {
		t.Fatalf("concurrent reads during writes reported %d lock errors", busyErrors)
	}
	if queries == 0 {
		t.Fatal("the concurrent readers must have succeeded at least once")
	}
}

// TestWTSQueryUsesDedicatedFTSPathOnly covers §SPEC-006's routing face: the
// worktree query reads only the shared worktrees_fts.sqlite next to the
// baseline path — when the baseline file does not exist at all, a worktree
// query still succeeds with BM25 results, proving the baseline path was never
// consulted.
func TestWTSQueryUsesDedicatedFTSPathOnly(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	stub, _ := wtEmbedStub(t)
	// The baseline lexical file deliberately does not exist.
	ws := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, &config.HybridConfig{
		Enabled:    true,
		K:          60,
		Backend:    config.HybridBackendFTS5,
		SqlitePath: filepath.Join(home, "cache", "grepai-hybrid", "seed_fts.sqlite"),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	root := scanRoot + "/see-d/workdir/repo-dedicated"
	wtSeedWorktreeScope(t, ctx, dsn, root, map[string]string{
		"src/a.py": "File: src/a.py\n\ndedicatedFts unique worktree body",
	})

	// The worktree lexical file lives next to the (missing) baseline path.
	wtFtsPath := filepath.Join(filepath.Dir(ws.Search.Hybrid.SqlitePath), "worktrees_fts.sqlite")
	s := wtFtsSyncerFor(t, ctx, dsn, wtFtsPath)
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}
	if _, err := os.Stat(ws.Search.Hybrid.SqlitePath); !os.IsNotExist(err) {
		t.Fatalf("the test premise requires a missing baseline lexical file, stat err=%v", err)
	}

	srv := &Server{workspaceName: "Seed"}
	res, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "dedicatedFts unique", "worktree": root, "limit": 10,
	}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("the worktree query must not depend on the baseline lexical file: %s", resultText(t, res))
	}
	results := wtDecodeSearchResults(t, resultText(t, res))
	if len(results) == 0 {
		t.Fatal("the worktree query must return results from the dedicated lexical file")
	}
	for _, r := range results {
		if !strings.HasPrefix(r.FilePath, root+"/") {
			t.Fatalf("results must stay inside the worktree: %q", r.FilePath)
		}
	}
}

// TestWTSQueryDoesNotTouchBaselineFTS covers §SPEC-011's query face: worktree
// queries and lexical sync passes leave the baseline lexical file byte-ident
// ical and never write baseline rows into Postgres.
func TestWTSQueryDoesNotTouchBaselineFTS(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	stub, _ := wtEmbedStub(t)
	ws := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, &config.HybridConfig{
		Enabled:    true,
		K:          60,
		Backend:    config.HybridBackendFTS5,
		SqlitePath: filepath.Join(home, "cache", "grepai-hybrid", "seed_fts.sqlite"),
	})
	ns := ws.Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// A real baseline lexical file with baseline rows.
	baselinePath := ws.Search.Hybrid.SqlitePath
	if err := os.MkdirAll(filepath.Dir(baselinePath), 0o750); err != nil {
		t.Fatalf("mkdir cache dir: %v", err)
	}
	wtBuildFTSFile(t, baselinePath, []store.Chunk{{
		ID: "Seed/proj/main.go_0", FilePath: "Seed/proj/main.go", StartLine: 1, EndLine: 3,
		Content: "File: Seed/proj/main.go\n\nbaseline untouched body",
	}})
	baselineBytes := wtFileBytes(t, baselinePath)

	// Baseline Postgres rows whose row counts must not move.
	baselineStore, err := store.NewPostgresStore(ctx, dsn, "workspace:Seed", 3, ns)
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	defer baselineStore.Close()
	if err := baselineStore.SaveChunks(ctx, []store.Chunk{{
		ID: "Seed/proj/main.go_0", FilePath: "Seed/proj/main.go", StartLine: 1, EndLine: 3,
		Content: "File: Seed/proj/main.go\n\nbaseline untouched body", Vector: []float32{1, 0, 0},
		Hash: "seed-hash", ContentHash: "seed-chash", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("seed baseline chunks: %v", err)
	}
	if err := baselineStore.SaveDocument(ctx, store.Document{Path: "Seed/proj/main.go", Hash: "seed-hash", ChunkIDs: []string{"Seed/proj/main.go_0"}}); err != nil {
		t.Fatalf("seed baseline doc: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(cctx, dsn)
		if err != nil {
			t.Errorf("cleanup connect: %v", err)
			return
		}
		defer func() { _ = conn.Close(cctx) }()
		if _, err := conn.Exec(cctx, `DELETE FROM chunks WHERE project_id='workspace:Seed' AND hash='seed-hash'`); err != nil {
			t.Errorf("cleanup baseline chunk: %v", err)
		}
		if _, err := conn.Exec(cctx, `DELETE FROM documents WHERE project_id='workspace:Seed' AND hash='seed-hash'`); err != nil {
			t.Errorf("cleanup baseline doc: %v", err)
		}
	})
	baselineChunksBefore, baselineDocsBefore := wtMcpBaselineCounts(t, ctx, dsn)

	root := scanRoot + "/see-n/workdir/repo-nobaseline"
	wtSeedWorktreeScope(t, ctx, dsn, root, map[string]string{
		"src/a.py": "File: src/a.py\n\nnoBaselineTouch worktree body",
	})

	// A test-owned syncer creates the worktree lexical file without ever
	// starting the process singleton.
	syncer := wtFtsSyncerFor(t, ctx, dsn, wtFTSPathFor(baselinePath))
	if err := syncer.syncOnce(ctx); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}
	srv := &Server{workspaceName: "Seed", wtFtsSyncer: syncer}
	for i := 0; i < 3; i++ {
		res, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
			"query": "noBaselineTouch worktree", "worktree": root, "limit": 10,
		}))
		if err != nil {
			t.Fatalf("handleSearch %d: %v", i, err)
		}
		if res == nil || res.IsError {
			t.Fatalf("worktree query %d must succeed: %s", i, resultText(t, res))
		}
	}

	// The baseline lexical file is byte-identical after the queries.
	if got := wtFileBytes(t, baselinePath); string(got) != string(baselineBytes) {
		t.Fatal("worktree queries must not modify the baseline lexical file")
	}
	chunksAfter, docsAfter := wtMcpBaselineCounts(t, ctx, dsn)
	if chunksAfter != baselineChunksBefore || docsAfter != baselineDocsBefore {
		t.Fatalf("baseline Postgres rows must not move: chunks %d->%d docs %d->%d", baselineChunksBefore, chunksAfter, baselineDocsBefore, docsAfter)
	}
}

func wtFileBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}

func wtMcpBaselineCounts(t *testing.T, ctx context.Context, dsn string) (int64, int64) {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("baseline count connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var chunks, docs int64
	if err := conn.QueryRow(ctx, `SELECT (SELECT COUNT(*) FROM chunks), (SELECT COUNT(*) FROM documents)`).Scan(&chunks, &docs); err != nil {
		t.Fatalf("baseline count: %v", err)
	}
	return chunks, docs
}

// wtResetPGStats zeroes the per-table access counters (the isolated test
// superuser) so a heap-scan assertion measures only the window that follows.
func wtResetPGStats(t *testing.T, ctx context.Context, dsn string) error {
	t.Helper()
	conn, err := pgxConnectMcp(ctx, dsn)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	_, err = conn.Exec(ctx, `SELECT pg_stat_reset()`)
	return err
}

// wtSeqScans reads the cumulative sequential-scan counter of one table.
func wtSeqScans(t *testing.T, ctx context.Context, dsn, table string) (int64, error) {
	t.Helper()
	conn, err := pgxConnectMcp(ctx, dsn)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close(ctx) }()
	var seqScan int64
	if err := conn.QueryRow(ctx,
		`SELECT seq_scan FROM pg_stat_user_tables WHERE relname = $1`, table).Scan(&seqScan); err != nil {
		return 0, err
	}
	return seqScan, nil
}

func pgxConnectMcp(ctx context.Context, dsn string) (*pgx.Conn, error) {
	return pgx.Connect(ctx, dsn)
}
