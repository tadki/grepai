package mcp

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite"
)

// wtBuildFTSFile creates the shared SQLite FTS5 index file with the same
// table shape the hybrid_search sync job maintains and fills it with the
// given rows (file_path values are already absolute, exactly as the sync
// would copy them from the chunks table).
func wtBuildFTSFile(t *testing.T, path string, rows []store.Chunk) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(
		chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED, end_line UNINDEXED,
		project UNINDEXED, content, tokenize='trigram')`)
	if err != nil {
		t.Fatalf("create chunks_fts: %v", err)
	}
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS chunk_meta (chunk_key TEXT PRIMARY KEY, sha TEXT NOT NULL)`)
	if err != nil {
		t.Fatalf("create chunk_meta: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	for _, c := range rows {
		if _, err := tx.Exec(`INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content)
			VALUES (?, ?, ?, ?, ?, ?)`, c.ID, c.FilePath, c.StartLine, c.EndLine, "", c.Content); err != nil {
			t.Fatalf("insert fts row %s: %v", c.ID, err)
		}
		if _, err := tx.Exec(`INSERT INTO chunk_meta (chunk_key, sha) VALUES (?, ?)`, c.ID, fmt.Sprintf("%d", len(c.Content))); err != nil {
			t.Fatalf("insert meta row %s: %v", c.ID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// TestWTWorktreeMCPQueryIsolatedPGAndFts covers SEE-1801 §SPEC-011 end to end
// through the real handler chain (handleSearch -> handleWorktreeSearch ->
// NewPostgresStore -> NewSearcher -> EffectiveSearchConfig) against the
// isolated Postgres, a local shared FTS5 SQLite and a local httptest embedder
// stub: worktree A's hybrid recall stays inside A, worktree B stays inside B,
// the baseline stays on Seed/ rows even with worktree rows in the shared
// SQLite, and a recycled worktree is answered by the gate (tool error, no
// searcher run) even though stale BM25 rows still sit in the SQLite file.
func TestWTWorktreeMCPQueryIsolatedPGAndFts(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	stub, embedCalls := wtEmbedStub(t)

	tmp := t.TempDir()
	sqlitePath := filepath.Join(tmp, "seed_fts.sqlite")
	ws := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, &config.HybridConfig{
		Enabled:    true,
		K:          60,
		Backend:    config.HybridBackendFTS5,
		SqlitePath: sqlitePath,
	})
	ns := ws.Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	rootA := scanRoot + "/see-i/workdir/repo-a"
	rootB := scanRoot + "/see-i/workdir/dev-forge-assets"
	rootGone := scanRoot + "/see-i/workdir/repo-recycled"

	vec := []float32{1, 0, 0}
	mkChunk := func(id, path, content string) store.Chunk {
		return store.Chunk{
			ID: id, FilePath: path, StartLine: 1, EndLine: 4,
			Content: content, Vector: append([]float32(nil), vec...),
			Hash: id + "-hash", ContentHash: "hash-" + id, UpdatedAt: time.Now(),
		}
	}

	// Worktree A with a marker and its rows.
	stA := wtPGStore(t, ctx, dsn, rootA, 3, ns)
	chunksA := []store.Chunk{
		mkChunk(rootA+"/src/a.py_0", rootA+"/src/a.py", "File: "+rootA+"/src/a.py\n\ndeltaEcho worktree alpha function"),
		mkChunk(rootA+"/docs/guide.md_0", rootA+"/docs/guide.md", "File: "+rootA+"/docs/guide.md\n\ndeltaEcho worktree alpha docs"),
	}
	if err := stA.SaveChunks(ctx, chunksA); err != nil {
		t.Fatalf("seed A chunks: %v", err)
	}
	for _, c := range chunksA {
		if err := stA.SaveDocument(ctx, store.Document{Path: c.FilePath, Hash: c.Hash, ChunkIDs: []string{c.ID}}); err != nil {
			t.Fatalf("seed A document: %v", err)
		}
	}
	if err := stA.SaveDocument(ctx, store.Document{Path: rootA + "/" + wtReadyMarkerRel, Hash: wtReadyMarkerHash, ModTime: time.Now(), ChunkIDs: []string{}}); err != nil {
		t.Fatalf("seed A marker: %v", err)
	}

	// Worktree B with same-named relative files.
	stB := wtPGStore(t, ctx, dsn, rootB, 3, ns)
	chunksB := []store.Chunk{
		mkChunk(rootB+"/src/a.py_0", rootB+"/src/a.py", "File: "+rootB+"/src/a.py\n\nfoxtrot sibling worktree body"),
	}
	if err := stB.SaveChunks(ctx, chunksB); err != nil {
		t.Fatalf("seed B chunks: %v", err)
	}
	for _, c := range chunksB {
		if err := stB.SaveDocument(ctx, store.Document{Path: c.FilePath, Hash: c.Hash, ChunkIDs: []string{c.ID}}); err != nil {
			t.Fatalf("seed B document: %v", err)
		}
	}
	if err := stB.SaveDocument(ctx, store.Document{Path: rootB + "/" + wtReadyMarkerRel, Hash: wtReadyMarkerHash, ModTime: time.Now(), ChunkIDs: []string{}}); err != nil {
		t.Fatalf("seed B marker: %v", err)
	}

	// Baseline Seed rows.
	stSeed := wtPGStore(t, ctx, dsn, "workspace:Seed", 3, ns)
	chunksSeed := []store.Chunk{
		mkChunk("Seed/proj/main.go_0", "Seed/proj/main.go", "File: Seed/proj/main.go\n\nseed baseline hotel body"),
	}
	if err := stSeed.SaveChunks(ctx, chunksSeed); err != nil {
		t.Fatalf("seed baseline chunks: %v", err)
	}
	for _, c := range chunksSeed {
		if err := stSeed.SaveDocument(ctx, store.Document{Path: c.FilePath, Hash: c.Hash, ChunkIDs: []string{c.ID}}); err != nil {
			t.Fatalf("seed baseline document: %v", err)
		}
	}

	// One shared SQLite holding every row — including rows for a worktree
	// whose Postgres data is already gone (recycled residue).
	wtBuildFTSFile(t, sqlitePath, append(append(append([]store.Chunk{}, chunksA...), chunksB...), chunksSeed...))
	residueA := mkChunk(rootGone+"/src/stale.py_0", rootGone+"/src/stale.py", "File: "+rootGone+"/src/stale.py\n\nstale recycled residue")
	wtBuildFTSFile(t, sqlitePath, []store.Chunk{residueA})

	s := &Server{workspaceName: "Seed"}

	// Worktree A answers with A-only absolute paths.
	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "deltaEcho worktree alpha", "worktree": rootA, "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch A: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("worktree A query must succeed: %s", resultText(t, res))
	}
	resultsA := wtDecodeSearchResults(t, resultText(t, res))
	if len(resultsA) == 0 {
		t.Fatal("worktree A query must return results")
	}
	for _, r := range resultsA {
		if !strings.HasPrefix(r.FilePath, rootA+"/") {
			t.Fatalf("worktree A results must stay inside root A: %q", r.FilePath)
		}
	}

	// path='src/' only surfaces src rows.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "deltaEcho worktree alpha", "worktree": rootA, "path": "src/", "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch A src: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("worktree A src query must succeed: %s", resultText(t, res))
	}
	for _, r := range wtDecodeSearchResults(t, resultText(t, res)) {
		if !strings.HasPrefix(r.FilePath, rootA+"/src/") {
			t.Fatalf("src-scoped results leaked outside src/: %q", r.FilePath)
		}
	}

	// Worktree B stays isolated from A.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "foxtrot sibling", "worktree": rootB, "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch B: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("worktree B query must succeed: %s", resultText(t, res))
	}
	for _, r := range wtDecodeSearchResults(t, resultText(t, res)) {
		if !strings.HasPrefix(r.FilePath, rootB+"/") {
			t.Fatalf("worktree B results must stay inside root B: %q", r.FilePath)
		}
		if strings.Contains(r.Content, "deltaEcho") {
			t.Fatal("worktree B results must not carry worktree A content")
		}
	}

	// Baseline query without worktree stays on Seed/ rows.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "seed baseline hotel", "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch baseline: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("baseline query must succeed: %s", resultText(t, res))
	}
	for _, r := range wtDecodeSearchResults(t, resultText(t, res)) {
		if !strings.HasPrefix(r.FilePath, "Seed/") {
			t.Fatalf("baseline query leaked a non-baseline path: %q", r.FilePath)
		}
	}

	// The recycled worktree is gated even though its BM25 residue remains in
	// the shared SQLite: tool error, no searcher, no stale content.
	callsBefore := embedCalls.Load()
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "stale recycled residue", "worktree": rootGone, "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch recycled: %v", err)
	}
	if res == nil || !res.IsError {
		t.Fatalf("recycled worktree must return a tool error, got: %s", resultText(t, res))
	}
	text := resultText(t, res)
	if !strings.Contains(text, "worktree_not_indexed_or_recycled") {
		t.Fatalf("recycled worktree must report the recycled token: %s", text)
	}
	if strings.Contains(text, "stale.py") {
		t.Fatal("recycled worktree must not leak stale content")
	}
	if embedCalls.Load() != callsBefore {
		t.Fatal("the gate must stop before the embedder for a recycled worktree")
	}
}
