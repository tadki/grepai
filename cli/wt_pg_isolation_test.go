package cli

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
	"github.com/yoanbernabeu/grepai/search"
	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite"
)

// wtDeterministicEmbedder returns a fixed unit vector for every text so
// vector-leg ranking is stable without any network access.
type wtDeterministicEmbedder struct{ dims int }

func (e *wtDeterministicEmbedder) Embed(_ context.Context, _ string) ([]float32, error) {
	vec := make([]float32, e.dims)
	vec[0] = 1
	return vec, nil
}

func (e *wtDeterministicEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i := range texts {
		vec := make([]float32, e.dims)
		vec[0] = 1
		out[i] = vec
	}
	return out, nil
}

func (e *wtDeterministicEmbedder) Dimensions() int { return e.dims }
func (e *wtDeterministicEmbedder) Close() error    { return nil }

func wtTestDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	return dsn
}

func wtTestSearchConfig(sqlitePath string) config.SearchConfig {
	cfg := config.DefaultConfig().Search
	cfg.Hybrid = config.HybridConfig{
		Enabled:    true,
		K:          60,
		Backend:    config.HybridBackendFTS5,
		SqlitePath: sqlitePath,
	}
	return cfg
}

// wtBuildSharedFtsSQLite creates the same table shape the shared worktree
// lexical file uses, then folds the given chunks into it (chunk_key = id,
// file_path values absolute — exactly what the embedded syncer stores).
func wtBuildSharedFtsSQLite(t *testing.T, path string, all []store.Chunk) {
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
	for _, c := range all {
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

func wtCountFtsRowsByPrefix(t *testing.T, path, filePrefix string) int {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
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
		if strings.HasPrefix(fp, filePrefix) {
			n++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate fts rows: %v", err)
	}
	return n
}

// TestWTWorktreePostgresSharedFtsIsolation covers §SEE-1808 §SPEC-011 at the
// store/searcher level: two worktrees with same-named files keep their rows
// in the dedicated tables (per-scope isolation by construction) while the
// workspace baseline stays in the baseline tables, the batch cache spans
// baseline plus own scope without an embedder call, hybrid fts5 recall
// against the shared worktree lexical file stays inside the requested
// worktree root (dense leg, BM25 leg and the short-term substring fallback),
// sibling roots never cross-match, and a store-level recycle zeroes exactly
// its rows — its lexical rows remain until the 210-side syncer's next pass
// cleans them (proven in the mcp package's syncer tests).
func TestWTWorktreePostgresSharedFtsIsolation(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-fts-isolation-namespace"
	embedderStub := &wtDeterministicEmbedder{dims: dims}

	tmp := t.TempDir()
	rootA := filepath.ToSlash(filepath.Join(tmp, "dev-forge"))
	rootB := filepath.ToSlash(filepath.Join(tmp, "dev-forge-assets"))
	sqlitePath := filepath.Join(tmp, "worktrees_fts.sqlite")

	baseline, err := store.NewPostgresStore(ctx, dsn, "workspace:Seed", dims, ns)
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	defer baseline.Close()
	stA, err := store.NewWorktreePostgresStore(ctx, dsn, rootA, dims, ns)
	if err != nil {
		t.Fatalf("worktree A store: %v", err)
	}
	defer stA.Close()
	stB, err := store.NewWorktreePostgresStore(ctx, dsn, rootB, dims, ns)
	if err != nil {
		t.Fatalf("worktree B store: %v", err)
	}
	defer stB.Close()

	wrapperA := newWorktreePrefixStore(stA, rootA, "workspace:Seed")
	wrapperB := newWorktreePrefixStore(stB, rootB, "workspace:Seed")

	vec := make([]float32, dims)
	vec[0] = 1

	seedBaseline := []store.Chunk{{
		ID: "Seed/proj-wtiso/main.go_0", FilePath: "Seed/proj-wtiso/main.go", StartLine: 1, EndLine: 5,
		Content: "File: Seed/proj-wtiso/main.go\n\nbaseline seed helper", Vector: append([]float32(nil), vec...),
		Hash: "seed-hash-0", ContentHash: "hash-shared", UpdatedAt: time.Now(),
	}}
	seedA := []store.Chunk{
		{ID: "src/a.py_0", FilePath: "src/a.py", StartLine: 1, EndLine: 8,
			Content: "File: src/a.py\n\nalphaBravo worktree unique zz", Vector: append([]float32(nil), vec...),
			Hash: "a-hash-0", ContentHash: "hash-shared", UpdatedAt: time.Now()},
		{ID: "src/a.py_1_2", FilePath: "src/a.py", StartLine: 9, EndLine: 16,
			Content: "File: src/a.py\n\nalphaBravo continued in sub block", Vector: append([]float32(nil), vec...),
			Hash: "a-hash-1-2", ContentHash: "hash-a-12", UpdatedAt: time.Now()},
		{ID: "src/a.py_1_3", FilePath: "src/a.py", StartLine: 17, EndLine: 24,
			Content: "File: src/a.py\n\nalphaBravo third slice", Vector: append([]float32(nil), vec...),
			Hash: "a-hash-1-3", ContentHash: "hash-a-13", UpdatedAt: time.Now()},
		{ID: "docs/readme.md_0", FilePath: "docs/readme.md", StartLine: 1, EndLine: 3,
			Content: "File: docs/readme.md\n\nalphaBravo doc note", Vector: append([]float32(nil), vec...),
			Hash: "a-doc-hash", ContentHash: "hash-a-doc", UpdatedAt: time.Now()},
	}
	seedB := []store.Chunk{{
		ID: "src/a.py_0", FilePath: "src/a.py", StartLine: 1, EndLine: 8,
		Content: "File: src/a.py\n\nbravoCharlie sibling only", Vector: append([]float32(nil), vec...),
		Hash: "b-hash-0", ContentHash: "hash-b-0", UpdatedAt: time.Now()},
	}

	if err := baseline.SaveChunks(ctx, seedBaseline); err != nil {
		t.Fatalf("seed baseline chunks: %v", err)
	}
	if err := baseline.SaveDocument(ctx, store.Document{Path: "Seed/proj-wtiso/main.go", Hash: "seed-hash-0", ChunkIDs: []string{"Seed/proj-wtiso/main.go_0"}}); err != nil {
		t.Fatalf("seed baseline doc: %v", err)
	}
	// The wrappers are the production write path: ids and file paths must come
	// out globally unique per worktree root.
	if err := wrapperA.SaveChunks(ctx, seedA); err != nil {
		t.Fatalf("seed worktree A chunks: %v", err)
	}
	if err := wrapperB.SaveChunks(ctx, seedB); err != nil {
		t.Fatalf("seed worktree B chunks: %v", err)
	}
	if err := wrapperA.SaveDocument(ctx, store.Document{Path: wtReadyMarkerRel, Hash: wtReadyMarkerHash, ModTime: time.Now(), ChunkIDs: []string{}}); err != nil {
		t.Fatalf("seed worktree A marker: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stA.DeleteProjectData(cctx, rootA)
		_ = stB.DeleteProjectData(cctx, rootB)
	})

	// Per-scope row shape: each dedicated table holds exactly its own scope's
	// rows with absolute paths; the same relative file name in A and B can
	// never fold because the scopes are separate tables.
	chunksAllA, err := stA.GetAllChunks(ctx)
	if err != nil {
		t.Fatalf("get all chunks A: %v", err)
	}
	if len(chunksAllA) != len(seedA) {
		t.Fatalf("worktree A must hold %d rows, got %d", len(seedA), len(chunksAllA))
	}
	for _, c := range chunksAllA {
		if !strings.HasPrefix(c.FilePath, rootA+"/") {
			t.Fatalf("worktree A chunk file_path must be absolute inside its root: %q", c.FilePath)
		}
	}
	chunksAllB, err := stB.GetAllChunks(ctx)
	if err != nil {
		t.Fatalf("get all chunks B: %v", err)
	}
	if len(chunksAllB) != len(seedB) {
		t.Fatalf("worktree B must hold %d rows, got %d", len(seedB), len(chunksAllB))
	}
	if chunksAllB[0].ID != rootB+"/src/a.py_0" {
		t.Fatalf("worktree B keeps its own id namespace: %q", chunksAllB[0].ID)
	}

	// Shared lexical file: A's, B's and the baseline's rows coexist here
	// exactly as the syncer would store them.
	var all []store.Chunk
	all = append(all, seedBaseline...)
	all = append(all, chunksAllA...)
	all = append(all, chunksAllB...)
	wtBuildSharedFtsSQLite(t, sqlitePath, all)

	// Cache reuse across the workspace scope without any embedder call: the
	// batch lookup spans workspace:Seed (baseline table) plus this worktree's
	// own dedicated scope.
	got, err := wrapperA.LookupByContentHashes(ctx, []string{"hash-shared", "hash-b-0"})
	if err != nil {
		t.Fatalf("LookupByContentHashes: %v", err)
	}
	if v, ok := got["hash-shared"]; !ok || len(v) != dims {
		t.Fatalf("hash shared with workspace:Seed must be reused from cache: %v", got)
	}
	if _, ok := got["hash-b-0"]; ok {
		t.Fatal("a hash that only exists in worktree B must not be returned to worktree A's lookup")
	}

	cfg := wtTestSearchConfig(sqlitePath)
	searcherA := search.NewSearcher(stA, embedderStub, cfg)
	searcherB := search.NewSearcher(stB, embedderStub, cfg)
	searcherSeed := search.NewSearcher(baseline, embedderStub, cfg)

	// Worktree A hybrid recall stays inside root A (vector + BM25 fused).
	resA, err := searcherA.Search(ctx, "alphaBravo", 10, rootA+"/")
	if err != nil {
		t.Fatalf("search worktree A: %v", err)
	}
	if len(resA) == 0 {
		t.Fatal("worktree A query must return results")
	}
	for _, r := range resA {
		if !strings.HasPrefix(r.Chunk.FilePath, rootA+"/") {
			t.Fatalf("worktree A results must stay inside root A: %q", r.Chunk.FilePath)
		}
	}

	// Sibling root B never cross-matches.
	resB, err := searcherB.Search(ctx, "bravoCharlie", 10, rootB+"/")
	if err != nil {
		t.Fatalf("search worktree B: %v", err)
	}
	for _, r := range resB {
		if !strings.HasPrefix(r.Chunk.FilePath, rootB+"/") {
			t.Fatalf("worktree B results must stay inside root B: %q", r.Chunk.FilePath)
		}
	}
	crossed := false
	for _, r := range resB {
		if strings.Contains(r.Chunk.Content, "alphaBravo") {
			crossed = true
		}
	}
	if crossed {
		t.Fatal("worktree B results must not carry worktree A content")
	}

	// Sub-trigram fallback leg stays project-scoped too.
	resShortA, err := searcherA.Search(ctx, "zz", 10, rootA+"/")
	if err != nil {
		t.Fatalf("short-term search A: %v", err)
	}
	if len(resShortA) == 0 {
		t.Fatal("short-term fallback must still find the A-only term")
	}
	for _, r := range resShortA {
		if !strings.HasPrefix(r.Chunk.FilePath, rootA+"/") {
			t.Fatalf("short-term fallback results must stay inside root A: %q", r.Chunk.FilePath)
		}
	}

	// Path pushdown: src/ prefix only returns src/ chunks even though the
	// docs/ chunk matches the same query terms.
	resSrc, err := searcherA.Search(ctx, "alphaBravo", 10, rootA+"/src/")
	if err != nil {
		t.Fatalf("src-scoped search: %v", err)
	}
	if len(resSrc) == 0 {
		t.Fatal("src-scoped query must return the src chunks")
	}
	for _, r := range resSrc {
		if !strings.HasPrefix(r.Chunk.FilePath, rootA+"/src/") {
			t.Fatalf("src-scoped query leaked a non-src path: %q", r.Chunk.FilePath)
		}
	}

	// The workspace baseline ignores worktree rows entirely.
	resSeed, err := searcherSeed.Search(ctx, "alphaBravo", 10, "Seed/")
	if err != nil {
		t.Fatalf("baseline search: %v", err)
	}
	for _, r := range resSeed {
		if !strings.HasPrefix(r.Chunk.FilePath, "Seed/") {
			t.Fatalf("baseline query leaked a worktree row: %q", r.Chunk.FilePath)
		}
	}
	for _, r := range resSeed {
		if strings.Contains(r.Chunk.Content, "alphaBravo") {
			t.Fatal("baseline query must not return worktree content")
		}
	}

	// Recycling worktree A zeroes exactly its rows (marker included); the
	// baseline and worktree B are untouched; the lexical file keeps A's rows
	// until the mcp-serve syncer's next pass removes them (the store layer
	// deliberately never touches the SQLite file).
	baselineBefore, err := baseline.GetStats(ctx)
	if err != nil {
		t.Fatalf("baseline stats before recycle: %v", err)
	}
	bStatsBefore, err := stB.GetStats(ctx)
	if err != nil {
		t.Fatalf("worktree B stats before recycle: %v", err)
	}
	if err := stA.DeleteProjectData(ctx, rootA); err != nil {
		t.Fatalf("recycle worktree A: %v", err)
	}
	statsAAfter, err := stA.GetStats(ctx)
	if err != nil {
		t.Fatalf("worktree A stats after recycle: %v", err)
	}
	if statsAAfter.TotalFiles != 0 || statsAAfter.TotalChunks != 0 {
		t.Fatalf("recycled worktree must have zero rows: %+v", statsAAfter)
	}
	if doc, err := stA.GetDocument(ctx, rootA+"/"+wtReadyMarkerRel); err != nil || doc != nil {
		t.Fatalf("ready marker must be gone after recycle: doc=%v err=%v", doc, err)
	}
	baselineAfter, err := baseline.GetStats(ctx)
	if err != nil {
		t.Fatalf("baseline stats after recycle: %v", err)
	}
	if baselineAfter.TotalFiles != baselineBefore.TotalFiles || baselineAfter.TotalChunks != baselineBefore.TotalChunks {
		t.Fatalf("baseline rows changed during recycle: before=%+v after=%+v", baselineBefore, baselineAfter)
	}
	bStatsAfter, err := stB.GetStats(ctx)
	if err != nil {
		t.Fatalf("worktree B stats after recycle: %v", err)
	}
	if bStatsAfter.TotalFiles != bStatsBefore.TotalFiles || bStatsAfter.TotalChunks != bStatsBefore.TotalChunks {
		t.Fatalf("worktree B rows changed during recycle: before=%+v after=%+v", bStatsBefore, bStatsAfter)
	}
	if residue := wtCountFtsRowsByPrefix(t, sqlitePath, rootA+"/"); residue != len(seedA) {
		t.Fatalf("the lexical file is expected to keep A's rows until the syncer's next pass, got %d", residue)
	}
}
