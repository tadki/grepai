package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestWTSSeedKeepsRelativeChunkIDs covers §SPEC-022(a): seeded documents keep
// their chunk_ids in the same relative "<rel>_<suffix>" form the
// worktreePrefixStore writes (it never rewrites ChunkIDs) — baseline ids that
// carry an absolute path, a baseline-prefixed path, or a plain relative path
// all normalise to that form with the relative path and its suffix intact,
// never blindly sliced by the baseline prefix length.
func TestWTSSeedKeepsRelativeChunkIDs(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-chunkids-seed-namespace"
	const baselineProject = "workspace:Seed"
	const baselinePrefix = "Seed/proj-chunkids/"

	baseline, err := NewPostgresStore(ctx, dsn, baselineProject, dims, ns)
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	defer baseline.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = baseline.pool.Exec(cctx, `DELETE FROM chunks WHERE project_id=$1 AND hash LIKE 'ckid-%'`, baselineProject)
		_, _ = baseline.pool.Exec(cctx, `DELETE FROM documents WHERE project_id=$1 AND hash LIKE 'ckid-%'`, baselineProject)
	})

	now := time.Now().UTC().Truncate(time.Microsecond)
	// Four documents whose chunk_ids cover the shapes the baseline store
	// actually holds: plain relative (the common case, including re-chunk
	// sub-blocks), absolute checkout path, and already-prefixed.
	docs := []struct {
		rel      string
		chunkIDs []string
	}{
		{
			rel:      "src/main.go",
			chunkIDs: []string{"src/main.go_0", "src/main.go_1_2"},
		},
		{
			rel:      "deep/dir/tool/4/diag.md",
			chunkIDs: []string{"/Users/someone/tools/workspace/deep/dir/tool/4/diag.md_0"},
		},
		{
			rel:      "pkg/util.go",
			chunkIDs: []string{"Seed/proj-chunkids/pkg/util.go_0"},
		},
		{
			rel:      "empty.go",
			chunkIDs: []string{},
		},
	}
	for i, d := range docs {
		path := baselinePrefix + d.rel
		// One chunk row per document so the seed's chunks copy is satisfied
		// (ids are the canonical prefixed form the seed's chunks INSERT
		// expects).
		if len(d.chunkIDs) > 0 {
			chunkID := path + "_0"
			if err := baseline.SaveChunks(ctx, []Chunk{{
				ID: chunkID, FilePath: path, StartLine: 1, EndLine: 2,
				Content: "chunk id seed probe " + d.rel, Vector: []float32{1, 0, 0},
				Hash: "ckid-h-" + d.rel, ContentHash: "ckid-c-" + d.rel, UpdatedAt: now,
			}}); err != nil {
				t.Fatalf("seed baseline chunk %d: %v", i, err)
			}
		}
		if err := baseline.SaveDocument(ctx, Document{
			Path: path, Hash: "ckid-h-" + d.rel, ModTime: now, ChunkIDs: d.chunkIDs,
		}); err != nil {
			t.Fatalf("seed baseline doc %d: %v", i, err)
		}
	}

	root := "/tmp/see1808-ckid-" + wtRandomSuffix(t)
	st := wtStoreTestStore(t, ctx, dsn, root, dims, ns)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	if _, _, err := st.SeedFromBaseline(ctx, baselineProject, baselinePrefix); err != nil {
		t.Fatalf("SeedFromBaseline: %v", err)
	}

	want := map[string][]string{
		"src/main.go":             {"src/main.go_0", "src/main.go_1_2"},
		"deep/dir/tool/4/diag.md": {"deep/dir/tool/4/diag.md_0"},
		"pkg/util.go":             {"pkg/util.go_0"},
		"empty.go":                {},
	}
	for rel, wantIDs := range want {
		doc, err := st.GetDocument(ctx, root+"/"+rel)
		if err != nil || doc == nil {
			t.Fatalf("seeded document %s: doc=%v err=%v", rel, doc, err)
		}
		if len(doc.ChunkIDs) != len(wantIDs) {
			t.Fatalf("document %s chunk_ids = %v, want %v", rel, doc.ChunkIDs, wantIDs)
		}
		for i := range wantIDs {
			if doc.ChunkIDs[i] != wantIDs[i] {
				t.Fatalf("document %s chunk_ids = %v, want %v", rel, doc.ChunkIDs, wantIDs)
			}
		}
	}
}

// TestWTSWorktreeChunksHaveContentCacheIndex covers §SPEC-022(b): the
// dedicated chunks table carries a partial (project_id, content_hash,
// embedding_cache_namespace) index shaped like the baseline table's, so
// embedding-cache lookups do not scan a whole scope's heap.
func TestWTSWorktreeChunksHaveContentCacheIndex(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Opening a worktree store ensures the schema.
	_ = wtStoreTestStore(t, ctx, dsn, "/tmp/see1808-idx-probe", 3, "wt-index-namespace")

	// The DDL is CREATE INDEX IF NOT EXISTS: on a database reused across runs
	// the index from an earlier binary would survive and mask what today's DDL
	// actually produces. Drop any content-cache shaped index, then reopen the
	// store so the schema-ensure must recreate it from scratch, and assert on
	// that recreated definition.
	dropConn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	dropRows, err := dropConn.Query(ctx,
		`SELECT indexname, indexdef FROM pg_indexes
		 WHERE schemaname = 'public' AND tablename = 'grepai_worktree_chunks'`)
	if err != nil {
		t.Fatalf("query pg_indexes: %v", err)
	}
	var dropName string
	for dropRows.Next() {
		var name, def string
		if err := dropRows.Scan(&name, &def); err != nil {
			t.Fatalf("scan index row: %v", err)
		}
		lower := strings.ToLower(def)
		if strings.Contains(lower, "content_hash") &&
			strings.Contains(lower, "embedding_cache_namespace") &&
			strings.Contains(lower, "project_id") {
			dropName = name
		}
	}
	if err := dropRows.Err(); err != nil {
		t.Fatalf("iterate indexes: %v", err)
	}
	dropRows.Close()
	if dropName != "" {
		if _, err := dropConn.Exec(ctx,
			fmt.Sprintf("DROP INDEX IF EXISTS public.%s", pgx.Identifier{dropName}.Sanitize())); err != nil {
			t.Fatalf("drop stale content-cache index %s: %v", dropName, err)
		}
	}
	if err := dropConn.Close(ctx); err != nil {
		t.Fatalf("close drop connection: %v", err)
	}

	// Reopen: the schema-ensure recreates the index from the current DDL.
	// The ensure runs once per process per (DSN, dimensions), so this reopen
	// uses a different dimensions key to force it.
	_ = wtStoreTestStore(t, ctx, dsn, "/tmp/see1808-idx-probe-recreated", 5, "wt-index-namespace")

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	rows, err := conn.Query(ctx,
		`SELECT indexname, indexdef FROM pg_indexes
		 WHERE schemaname = 'public' AND tablename = 'grepai_worktree_chunks'`)
	if err != nil {
		t.Fatalf("query pg_indexes: %v", err)
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var name, def string
		if err := rows.Scan(&name, &def); err != nil {
			t.Fatalf("scan index row: %v", err)
		}
		lower := strings.ToLower(def)
		if !strings.Contains(lower, "content_hash") ||
			!strings.Contains(lower, "embedding_cache_namespace") ||
			!strings.Contains(lower, "project_id") {
			continue
		}
		// The content-cache index must carry exactly the column order
		// (project_id, content_hash, embedding_cache_namespace) — the cache
		// lookups filter on all three, in that order — and must be partial
		// on non-empty content_hash, or empty-hash rows (the default) would
		// pollute the lookup path.
		whereAt := strings.Index(lower, ") where")
		openAt := strings.Index(lower, "(")
		if openAt < 0 || whereAt < 0 || whereAt < openAt {
			t.Fatalf("the content-cache index must be a partial index with an explicit column list, got %q", def)
		}
		cols := strings.Split(lower[openAt+1:whereAt], ",")
		for i := range cols {
			cols[i] = strings.TrimSpace(cols[i])
		}
		want := []string{"project_id", "content_hash", "embedding_cache_namespace"}
		if len(cols) != len(want) {
			t.Fatalf("content-cache index columns = %v, want exactly %v (def %q)", cols, want, def)
		}
		for i := range want {
			if cols[i] != want[i] {
				t.Fatalf("content-cache index column %d = %q, want %q — the column order must be (project_id, content_hash, embedding_cache_namespace) (def %q)", i, cols[i], want[i], def)
			}
		}
		pred := lower[whereAt+len(") where"):]
		if !strings.Contains(pred, "content_hash") ||
			!(strings.Contains(pred, "!= ''") || strings.Contains(pred, "<> ''")) {
			t.Fatalf("the content-cache index WHERE predicate must constrain content_hash to non-empty values, got %q", def)
		}
		found = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate indexes: %v", err)
	}
	if !found {
		t.Fatal("grepai_worktree_chunks must carry a partial (project_id, content_hash, embedding_cache_namespace) index")
	}
}
