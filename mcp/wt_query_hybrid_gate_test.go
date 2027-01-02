package mcp

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite"
)

// wtInsertPhantomFTSRow writes one lexical row directly into the worktree
// lexical file (no Postgres chunk behind it) through its own connection,
// together with its wt_fts_meta ledger row — the shape every live lexical row
// has, so the scoped search path sees it too.
func wtInsertPhantomFTSRow(t *testing.T, dbPath, projectID, filePath, content string) error {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return err
	}
	defer db.Close()
	res, err := db.Exec(`INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content)
		VALUES (?, ?, 1, 4, ?, ?)`, filePath+"_0", filePath, projectID, content)
	if err != nil {
		return err
	}
	rowid, err := res.LastInsertId()
	if err != nil {
		return err
	}
	_, err = db.Exec(`INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha)
		VALUES (?, ?, ?, '')`, filePath+"_0", projectID, rowid)
	return err
}

// TestWTSQueryNotReadyErrorTokens covers §SPEC-010's token contract: a scope
// with data but no marker reports worktree_indexing; a scope the system has
// never heard of (no registry row, no data) reports
// worktree_not_indexed_or_recycled — and that very query registers it as
// pending, so the next query reports worktree_indexing; a recycled scope is
// flipped back to pending by the query and reports worktree_indexing too.
// None of the gated paths may consult the embedder.
func TestWTSQueryNotReadyErrorTokens(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	stub, embedCalls := wtEmbedStub(t)
	ns := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, nil).Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const dims = 3
	rootIndexing := scanRoot + "/see-t/workdir/repo-indexing"
	rootUnknown := scanRoot + "/see-t/workdir/repo-unknown"
	rootRecycled := scanRoot + "/see-t/workdir/repo-recycled"

	// Case 1: data without a marker.
	stIndexing, err := store.NewWorktreePostgresStore(ctx, dsn, rootIndexing, dims, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer stIndexing.Close()
	if err := stIndexing.SaveDocument(ctx, store.Document{
		Path: rootIndexing + "/src/pending.go", Hash: "pending-hash", ChunkIDs: []string{"c1"},
	}); err != nil {
		t.Fatalf("seed indexing doc: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stIndexing.DeleteProjectData(cctx, rootIndexing)
	})

	// Case 3 pre-seeding: a recycled registry row with no data.
	stRecycled, err := store.NewWorktreePostgresStore(ctx, dsn, rootRecycled, dims, ns)
	if err != nil {
		t.Fatalf("worktree store recycled: %v", err)
	}
	defer stRecycled.Close()
	if err := stRecycled.Registry().EnsureEntry(ctx, rootRecycled, time.Now().Add(-48*time.Hour)); err != nil {
		t.Fatalf("registry entry: %v", err)
	}
	if err := stRecycled.Registry().SetState(ctx, rootRecycled, "recycled", time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatalf("registry recycled: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stRecycled.DeleteProjectData(cctx, rootRecycled)
	})

	s := &Server{workspaceName: "Seed"}

	// Case 1: data, no marker -> indexing.
	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alpha", "worktree": rootIndexing}))
	if err != nil {
		t.Fatalf("handleSearch indexing: %v", err)
	}
	if res == nil || !res.IsError {
		t.Fatal("un-marked worktree must return a tool error")
	}
	if text := resultText(t, res); !strings.Contains(text, "worktree_indexing") {
		t.Fatalf("data-without-marker must report worktree_indexing: %s", text)
	}

	// Case 2: never heard of it -> not_indexed, and the query registers the
	// scope as pending.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alpha", "worktree": rootUnknown}))
	if err != nil {
		t.Fatalf("handleSearch unknown: %v", err)
	}
	if res == nil || !res.IsError {
		t.Fatal("never-indexed worktree must return a tool error")
	}
	if text := resultText(t, res); !strings.Contains(text, "worktree_not_indexed_or_recycled") {
		t.Fatalf("unknown scope must report worktree_not_indexed_or_recycled: %s", text)
	}
	stUnknown, err := store.NewWorktreePostgresStore(ctx, dsn, rootUnknown, dims, ns)
	if err != nil {
		t.Fatalf("open unknown scope store: %v", err)
	}
	defer stUnknown.Close()
	state, err := stUnknown.Registry().State(ctx, rootUnknown)
	if err != nil {
		t.Fatalf("read unknown scope registry: %v", err)
	}
	if state != "pending" {
		t.Fatalf("the query must have registered the unknown scope as pending, state=%q", state)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stUnknown.DeleteProjectData(cctx, rootUnknown)
	})

	// Case 2 follow-up: the same scope now reports indexing.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alpha", "worktree": rootUnknown}))
	if err != nil {
		t.Fatalf("handleSearch unknown second: %v", err)
	}
	if text := resultText(t, res); !strings.Contains(text, "worktree_indexing") {
		t.Fatalf("a registered-but-unbuilt scope must report worktree_indexing: %s", text)
	}

	// Case 3: recycled scope -> query flips it back to pending and reports
	// indexing (the rebuild is coming).
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alpha", "worktree": rootRecycled}))
	if err != nil {
		t.Fatalf("handleSearch recycled: %v", err)
	}
	if text := resultText(t, res); !strings.Contains(text, "worktree_indexing") {
		t.Fatalf("a queried recycled scope must report worktree_indexing: %s", text)
	}
	stateRecycled, err := stRecycled.Registry().State(ctx, rootRecycled)
	if err != nil {
		t.Fatalf("read recycled registry: %v", err)
	}
	if stateRecycled != "pending" {
		t.Fatalf("the query must flip recycled back to pending, state=%q", stateRecycled)
	}

	if embedCalls.Load() != 0 {
		t.Fatalf("the gate must never consult the embedder, embed calls=%d", embedCalls.Load())
	}
}

// TestWTSQueryTouchUpdatesLastUsed covers §SPEC-009(c)'s query face: every
// served worktree query refreshes the scope's registry last_used_at, which is
// what keeps the 24-hour idle sweep from recycling an actively searched
// worktree.
func TestWTSQueryTouchUpdatesLastUsed(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	stub, _ := wtEmbedStub(t)
	ns := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, nil).Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const dims = 3
	root := scanRoot + "/see-u/workdir/repo-touched"
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer st.Close()
	vec := []float32{1, 0, 0}
	if err := st.SaveChunks(ctx, []store.Chunk{{
		ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 3,
		Content: "File: src/a.go\n\ntouchProbe body", Vector: append([]float32(nil), vec...),
		Hash: "touch-hash", ContentHash: "touch-chash", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("seed chunks: %v", err)
	}
	if err := st.SaveDocument(ctx, store.Document{Path: root + "/src/a.go", Hash: "touch-hash", ChunkIDs: []string{root + "/src/a.go_0"}}); err != nil {
		t.Fatalf("seed doc: %v", err)
	}
	if err := st.SaveDocument(ctx, store.Document{Path: root + "/__wt_ready__", Hash: "ready-hash", ChunkIDs: []string{}}); err != nil {
		t.Fatalf("seed marker: %v", err)
	}
	old := time.Now().Add(-3 * time.Hour)
	if err := st.Registry().EnsureEntry(ctx, root, old); err != nil {
		t.Fatalf("registry entry: %v", err)
	}
	if err := st.Registry().SetState(ctx, root, "ready", old); err != nil {
		t.Fatalf("registry ready: %v", err)
	}
	if err := st.Registry().Touch(ctx, root, old); err != nil {
		t.Fatalf("registry backdate: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	entryBefore, err := st.Registry().Get(ctx, root)
	if err != nil || entryBefore == nil {
		t.Fatalf("registry entry before query: entry=%v err=%v", entryBefore, err)
	}

	s := &Server{workspaceName: "Seed"}
	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "touchProbe body", "worktree": root, "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("ready worktree query must succeed: %s", resultText(t, res))
	}

	entryAfter, err := st.Registry().Get(ctx, root)
	if err != nil || entryAfter == nil {
		t.Fatalf("registry entry after query: entry=%v err=%v", entryAfter, err)
	}
	if !entryAfter.LastUsedAt.After(entryBefore.LastUsedAt) {
		t.Fatalf("the query must refresh last_used_at: before=%v after=%v", entryBefore.LastUsedAt, entryAfter.LastUsedAt)
	}
	if entryAfter.State != "ready" {
		t.Fatalf("a served query must not change a ready scope's state, state=%q", entryAfter.State)
	}
	if time.Since(entryAfter.LastUsedAt) > 5*time.Minute {
		t.Fatalf("last_used_at must be refreshed to roughly now, got %v", entryAfter.LastUsedAt)
	}
}

// TestWTSQueryMCPHybridDenseBM25RRF covers §SPEC-006's retrieval face through
// the full handler chain: the worktree query runs the unchanged hybrid stack
// (Qwen3-config dense leg + FTS5 trigram BM25 leg + RRF fusion) against the
// dedicated store and lexical file — a chunk hit by both legs outranks
// single-leg hits (BM25 separates what the equal vectors cannot), seeded
// baseline content is reachable under the worktree prefix, and the 2-char CJK
// fallback still answers from the store's substring channel.
func TestWTSQueryMCPHybridDenseBM25RRF(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	stub, embedCalls := wtEmbedStub(t)
	ws := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, &config.HybridConfig{
		Enabled:    true,
		K:          60,
		Backend:    config.HybridBackendFTS5,
		SqlitePath: filepath.Join(home, "cache", "grepai-hybrid", "seed_fts.sqlite"),
	})
	ns := ws.Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	const dims = 3

	// Baseline rows the worktree seeds from.
	baseline, err := store.NewPostgresStore(ctx, dsn, "workspace:Seed", dims, ns)
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	defer baseline.Close()
	now := time.Now()
	if err := baseline.SaveChunks(ctx, []store.Chunk{{
		ID: "Seed/proj-wtmcp/src/base.go_0", FilePath: "Seed/proj-wtmcp/src/base.go", StartLine: 1, EndLine: 4,
		Content: "File: Seed/proj-wtmcp/src/base.go\n\nfusionProbe seeded baseline content", Vector: []float32{1, 0, 0},
		Hash: "wtmcp-base-hash", ContentHash: "wtmcp-base-chash", UpdatedAt: now,
	}}); err != nil {
		t.Fatalf("seed baseline chunk: %v", err)
	}
	if err := baseline.SaveDocument(ctx, store.Document{
		Path: "Seed/proj-wtmcp/src/base.go", Hash: "wtmcp-base-hash", ModTime: now,
		ChunkIDs: []string{"Seed/proj-wtmcp/src/base.go_0"},
	}); err != nil {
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
		_, _ = conn.Exec(cctx, `DELETE FROM chunks WHERE project_id='workspace:Seed' AND hash='wtmcp-base-hash'`)
		_, _ = conn.Exec(cctx, `DELETE FROM documents WHERE project_id='workspace:Seed' AND hash='wtmcp-base-hash'`)
	})

	root := scanRoot + "/see-h/workdir/repo-hybrid"
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer st.Close()
	if _, _, err := st.SeedFromBaseline(ctx, "workspace:Seed", "Seed/proj-wtmcp/"); err != nil {
		t.Fatalf("seed from baseline: %v", err)
	}
	// Worktree-only rows: fusionProbe twice (BM25-dominant), a unique term,
	// and a 2-char CJK body for the substring fallback.
	vec := []float32{1, 0, 0}
	if err := st.SaveChunks(ctx, []store.Chunk{
		{ID: root + "/src/double.go_0", FilePath: root + "/src/double.go", StartLine: 1, EndLine: 4,
			Content: "File: src/double.go\n\nfusionProbe fusionProbe double term", Vector: append([]float32(nil), vec...),
			Hash: "double-hash", ContentHash: "double-chash", UpdatedAt: now},
		{ID: root + "/src/unique.go_0", FilePath: root + "/src/unique.go", StartLine: 1, EndLine: 4,
			Content: "File: src/unique.go\n\nfusionProbe uniqueOnlyTerm body", Vector: append([]float32(nil), vec...),
			Hash: "unique-hash", ContentHash: "unique-chash", UpdatedAt: now},
		{ID: root + "/src/cjk.go_0", FilePath: root + "/src/cjk.go", StartLine: 1, EndLine: 4,
			Content: "File: src/cjk.go\n\n击杀 short cjk body", Vector: append([]float32(nil), vec...),
			Hash: "cjk-hash", ContentHash: "cjk-chash", UpdatedAt: now},
	}); err != nil {
		t.Fatalf("seed worktree chunks: %v", err)
	}
	if err := st.SaveDocument(ctx, store.Document{Path: root + "/__wt_ready__", Hash: "ready-hash", ChunkIDs: []string{}}); err != nil {
		t.Fatalf("seed marker: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	// Fill the dedicated lexical file through a test-owned syncer.
	wtFtsPath := wtFTSPathFor(ws.Search.Hybrid.SqlitePath)
	syncer := wtFtsSyncerFor(t, ctx, dsn, wtFtsPath)
	if err := syncer.syncOnce(ctx); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}

	// BM25-only probe: a lexical row with no Postgres chunk behind it. The
	// dense leg cannot produce it (there is no vector row), so seeing it in
	// the fused output proves the BM25 leg ran against the dedicated lexical
	// file inside the handler.
	phantomPath := root + "/src/phantom.py"
	if err := wtInsertPhantomFTSRow(t, wtFtsPath, root, phantomPath, "File: src/phantom.py\n\nphantomTerm lexical only body"); err != nil {
		t.Fatalf("insert phantom lexical row: %v", err)
	}

	s := &Server{workspaceName: "Seed", wtFtsSyncer: syncer}
	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "fusionProbe phantomTerm", "worktree": root, "limit": 10,
	}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("hybrid worktree query must succeed: %s", resultText(t, res))
	}
	results := wtDecodeSearchResults(t, resultText(t, res))
	if len(results) < 3 {
		t.Fatalf("hybrid query must fuse dense and BM25 hits, got %+v", results)
	}
	for _, r := range results {
		if !strings.HasPrefix(r.FilePath, root+"/") {
			t.Fatalf("results must stay inside the worktree with absolute paths: %q", r.FilePath)
		}
		// RRF(k=60) over two legs scores every hit between ~1/62 and 2/61;
		// a dense-only pipeline would show cosine-scale (~1.0) scores.
		if r.Score <= 0.010 || r.Score >= 0.040 {
			t.Fatalf("result scores must carry the two-leg RRF signature, got %v for %q", r.Score, r.FilePath)
		}
	}
	foundPhantom := false
	for _, r := range results {
		if r.FilePath == phantomPath {
			foundPhantom = true
		}
	}
	if !foundPhantom {
		t.Fatalf("the BM25-only lexical row must reach the fused results, got %+v", results)
	}

	// The seeded baseline content is reachable under the worktree prefix.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "fusionProbe seeded baseline", "worktree": root, "limit": 10,
	}))
	if err != nil {
		t.Fatalf("handleSearch seeded: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("seeded-content query must succeed: %s", resultText(t, res))
	}
	foundSeeded := false
	for _, r := range wtDecodeSearchResults(t, resultText(t, res)) {
		if strings.HasSuffix(r.FilePath, "/src/base.go") && strings.HasPrefix(r.FilePath, root+"/") {
			foundSeeded = true
		}
	}
	if !foundSeeded {
		t.Fatal("the seeded baseline chunk must be searchable under the worktree prefix")
	}

	// 2-char CJK term: the trigram leg cannot match it; the store substring
	// channel must.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "击杀", "worktree": root, "limit": 10,
	}))
	if err != nil {
		t.Fatalf("handleSearch cjk: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("short-term query must succeed: %s", resultText(t, res))
	}
	foundCjk := false
	for _, r := range wtDecodeSearchResults(t, resultText(t, res)) {
		if strings.HasSuffix(r.FilePath, "/src/cjk.go") {
			foundCjk = true
		}
	}
	if !foundCjk {
		t.Fatal("the 2-char CJK term must be answered by the substring fallback")
	}

	if embedCalls.Load() == 0 {
		t.Fatal("the hybrid query must embed the query vector")
	}
}
