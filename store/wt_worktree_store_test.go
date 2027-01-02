package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func wtStoreTestDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	isolationGuard(t, dsn)
	return dsn
}

// wtRandomSuffix returns a short random hex string so concurrent test runs
// sharing the isolated database never collide on project ids derived from
// fixed-name temp roots.
func wtRandomSuffix(t *testing.T) string {
	t.Helper()
	buf := make([]byte, 4)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("random suffix: %v", err)
	}
	return hex.EncodeToString(buf)
}

func wtStoreTestStore(t *testing.T, ctx context.Context, dsn, projectID string, dims int, ns string) *WorktreePostgresStore {
	t.Helper()
	st, err := NewWorktreePostgresStore(ctx, dsn, projectID, dims, ns)
	if err != nil {
		time.Sleep(300 * time.Millisecond)
		st, err = NewWorktreePostgresStore(ctx, dsn, projectID, dims, ns)
		if err != nil {
			t.Fatalf("worktree store %s: %v", projectID, err)
		}
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func wtBaselineSchemaSnapshot(t *testing.T, ctx context.Context, dsn string) string {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("schema snapshot connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	rows, err := conn.Query(ctx,
		`SELECT table_name || ':' || column_name || ':' || udt_name || ':' || is_nullable
		 FROM information_schema.columns
		 WHERE table_schema = 'public' AND table_name IN ('chunks', 'documents')
		 ORDER BY table_name, column_name`)
	if err != nil {
		t.Fatalf("schema snapshot query: %v", err)
	}
	defer rows.Close()
	var out string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("schema snapshot scan: %v", err)
		}
		out += line + "\n"
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("schema snapshot iterate: %v", err)
	}
	return out
}

func wtBaselineStatsCounts(t *testing.T, ctx context.Context, dsn string) (int64, int64) {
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

// TestWTSStoreTablesBaselineUntouched covers §SPEC-004's zero-DDL face: opening
// a worktree store auto-creates the three dedicated tables but leaves the
// baseline chunks/documents schema and rows byte-for-byte identical.
func TestWTSStoreTablesBaselineUntouched(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-tables-namespace"

	baseline, err := NewPostgresStore(ctx, dsn, "workspace:Seed", dims, ns)
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	defer baseline.Close()

	schemaBefore := wtBaselineSchemaSnapshot(t, ctx, dsn)
	chunksBefore, docsBefore := wtBaselineStatsCounts(t, ctx, dsn)

	wt := wtStoreTestStore(t, ctx, dsn, "/tmp/see1808-schema-probe", dims, ns)

	schemaAfter := wtBaselineSchemaSnapshot(t, ctx, dsn)
	if schemaAfter != schemaBefore {
		t.Fatalf("baseline schema must be unchanged by worktree store open:\nbefore:\n%s\nafter:\n%s", schemaBefore, schemaAfter)
	}
	chunksAfter, docsAfter := wtBaselineStatsCounts(t, ctx, dsn)
	if chunksAfter != chunksBefore || docsAfter != docsBefore {
		t.Fatalf("baseline rows must be unchanged: chunks %d->%d docs %d->%d", chunksBefore, chunksAfter, docsBefore, docsAfter)
	}

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("table existence connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	for _, table := range []string{"grepai_worktree_chunks", "grepai_worktree_documents", "grepai_worktree_registry"} {
		var exists bool
		if err := conn.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='public' AND table_name=$1)`,
			table).Scan(&exists); err != nil {
			t.Fatalf("table %s existence: %v", table, err)
		}
		if !exists {
			t.Fatalf("worktree table %s must be auto-created", table)
		}
	}
	_ = wt
}

// TestWTSStoreCRUDAndSearch covers §SPEC-004's same-shape contract: every
// read/write/search entry point of PostgresStore behaves identically on the
// dedicated worktree tables, including SubstringSearch, the content-hash
// embedding caches and the stats projections.
func TestWTSStoreCRUDAndSearch(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-crud-namespace"
	root := "/tmp/see1808-crud-" + wtRandomSuffix(t)
	st := wtStoreTestStore(t, ctx, dsn, root, dims, ns)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	vecA := []float32{1, 0, 0}
	vecB := []float32{0, 1, 0}
	chunks := []Chunk{
		{ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 4,
			Content: "alphaCrud body", Vector: append([]float32(nil), vecA...),
			Hash: "a0-hash", ContentHash: "a0-chash", UpdatedAt: time.Now()},
		{ID: root + "/src/a.go_1_2", FilePath: root + "/src/a.go", StartLine: 5, EndLine: 9,
			Content: "alphaCrud sub block", Vector: append([]float32(nil), vecB...),
			Hash: "a12-hash", ContentHash: "a12-chash", UpdatedAt: time.Now()},
		{ID: root + "/docs/b.md_0", FilePath: root + "/docs/b.md", StartLine: 1, EndLine: 2,
			Content: "betaCrud note", Vector: append([]float32(nil), vecB...),
			Hash: "b0-hash", ContentHash: "b0-chash", UpdatedAt: time.Now()},
	}
	if err := st.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("SaveChunks: %v", err)
	}
	for _, doc := range []Document{
		{Path: root + "/src/a.go", Hash: "a0-hash", ModTime: time.Now(), ChunkIDs: []string{root + "/src/a.go_0", root + "/src/a.go_1_2"}},
		{Path: root + "/docs/b.md", Hash: "b0-hash", ModTime: time.Now(), ChunkIDs: []string{root + "/docs/b.md_0"}},
	} {
		if err := st.SaveDocument(ctx, doc); err != nil {
			t.Fatalf("SaveDocument: %v", err)
		}
	}

	doc, err := st.GetDocument(ctx, root+"/src/a.go")
	if err != nil || doc == nil {
		t.Fatalf("GetDocument: doc=%v err=%v", doc, err)
	}
	if len(doc.ChunkIDs) != 2 {
		t.Fatalf("document chunk ids must round-trip: %+v", doc)
	}

	files, err := st.ListDocuments(ctx)
	if err != nil {
		t.Fatalf("ListDocuments: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("ListDocuments = %v, want 2 paths", files)
	}

	byFile, err := st.GetChunksForFile(ctx, root+"/src/a.go")
	if err != nil || len(byFile) != 2 {
		t.Fatalf("GetChunksForFile: n=%d err=%v", len(byFile), err)
	}
	if byFile[0].StartLine != 1 || byFile[1].StartLine != 5 {
		t.Fatalf("GetChunksForFile must order by start_line: %+v", byFile)
	}

	all, err := st.GetAllChunks(ctx)
	if err != nil || len(all) != 3 {
		t.Fatalf("GetAllChunks: n=%d err=%v", len(all), err)
	}

	// Vector search: vecA is nearest to the a.go_0 chunk.
	res, err := st.Search(ctx, vecA, 2, SearchOptions{PathPrefix: root + "/"})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(res) == 0 || res[0].Chunk.ID != root+"/src/a.go_0" {
		t.Fatalf("Search must rank the matching chunk first: %+v", res)
	}

	// SubstringSearch: term hits only the b.md chunk.
	sub, err := st.SubstringSearch(ctx, []string{"betaCrud"}, nil, root+"/", 10)
	if err != nil {
		t.Fatalf("SubstringSearch: %v", err)
	}
	if len(sub) != 1 || sub[0].Chunk.FilePath != root+"/docs/b.md" {
		t.Fatalf("SubstringSearch = %+v, want the b.md chunk", sub)
	}

	stats, err := st.GetStats(ctx)
	if err != nil {
		t.Fatalf("GetStats: %v", err)
	}
	if stats.TotalChunks != 3 || stats.TotalFiles != 2 {
		t.Fatalf("GetStats = %+v, want 3 chunks / 2 files", stats)
	}

	fileStats, err := st.ListFilesWithStats(ctx)
	if err != nil || len(fileStats) != 2 {
		t.Fatalf("ListFilesWithStats: n=%d err=%v", len(fileStats), err)
	}

	got, found, err := st.LookupByContentHash(ctx, "a0-chash")
	if err != nil || !found {
		t.Fatalf("LookupByContentHash: found=%v err=%v", found, err)
	}
	if len(got) != dims {
		t.Fatalf("LookupByContentHash vector dims = %d, want %d", len(got), dims)
	}

	batch, err := st.LookupByContentHashes(ctx, []string{root, "workspace:Other"}, []string{"a12-chash", "b0-chash", "missing"})
	if err != nil {
		t.Fatalf("LookupByContentHashes: %v", err)
	}
	if _, ok := batch["a12-chash"]; !ok {
		t.Fatalf("own-scope hash must resolve: %v", batch)
	}
	if _, ok := batch["missing"]; ok {
		t.Fatalf("missing hash must be absent: %v", batch)
	}

	if err := st.DeleteByFile(ctx, root+"/docs/b.md"); err != nil {
		t.Fatalf("DeleteByFile: %v", err)
	}
	byFile, err = st.GetChunksForFile(ctx, root+"/docs/b.md")
	if err != nil || len(byFile) != 0 {
		t.Fatalf("DeleteByFile must remove the file's chunks: n=%d err=%v", len(byFile), err)
	}

	if err := st.DeleteDocument(ctx, root+"/src/a.go"); err != nil {
		t.Fatalf("DeleteDocument: %v", err)
	}
	files, err = st.ListDocuments(ctx)
	if err != nil || len(files) != 1 || files[0] != root+"/docs/b.md" {
		t.Fatalf("ListDocuments after delete = %v, want only the b.md document (DeleteByFile removes chunks, not documents)", files)
	}

	if err := st.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := st.Persist(ctx); err != nil {
		t.Fatalf("Persist: %v", err)
	}
}

// TestWTSStoreDeleteProjectDataGuards covers §SPEC-004's deletion face:
// DeleteProjectData refuses empty and workspace-scoped ids, removes every
// worktree-table row (ready marker included) plus the registry row inside one
// transaction, leaves sibling worktrees and the baseline untouched, and a
// sabotaged documents delete rolls the chunks delete back.
func TestWTSStoreDeleteProjectDataGuards(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-delete-namespace"

	rootA := "/tmp/see1808-del-a-" + wtRandomSuffix(t)
	rootB := "/tmp/see1808-del-b-" + wtRandomSuffix(t)
	stA := wtStoreTestStore(t, ctx, dsn, rootA, dims, ns)
	stB := wtStoreTestStore(t, ctx, dsn, rootB, dims, ns)
	regA := stA.Registry()

	vec := []float32{1, 0, 0}
	seed := func(st *WorktreePostgresStore, root string) {
		t.Helper()
		if err := st.SaveChunks(ctx, []Chunk{{
			ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 2,
			Content: "delete probe", Vector: append([]float32(nil), vec...),
			Hash: "del-hash", ContentHash: "del-chash", UpdatedAt: time.Now(),
		}}); err != nil {
			t.Fatalf("seed chunks %s: %v", root, err)
		}
		if err := st.SaveDocument(ctx, Document{Path: root + "/src/a.go", Hash: "del-hash", ChunkIDs: []string{root + "/src/a.go_0"}}); err != nil {
			t.Fatalf("seed doc %s: %v", root, err)
		}
		if err := st.SaveDocument(ctx, Document{Path: root + "/__wt_ready__", Hash: "ready-hash", ChunkIDs: []string{}}); err != nil {
			t.Fatalf("seed marker %s: %v", root, err)
		}
		if err := st.Registry().EnsureEntry(ctx, root, time.Now()); err != nil {
			t.Fatalf("seed registry %s: %v", root, err)
		}
	}
	seed(stA, rootA)
	seed(stB, rootB)

	chunksBefore, docsBefore := wtBaselineStatsCounts(t, ctx, dsn)

	if err := stA.DeleteProjectData(ctx, ""); err == nil {
		t.Fatal("empty project id must be refused")
	}
	if err := stA.DeleteProjectData(ctx, "workspace:Seed"); err == nil {
		t.Fatal("workspace-prefixed project id must be refused")
	}
	chunksAfterGuards, docsAfterGuards := wtBaselineStatsCounts(t, ctx, dsn)
	if chunksAfterGuards != chunksBefore || docsAfterGuards != docsBefore {
		t.Fatal("guard refusals must not mutate anything")
	}

	if err := stA.DeleteProjectData(ctx, rootA); err != nil {
		t.Fatalf("DeleteProjectData(%s): %v", rootA, err)
	}
	statsA, err := stA.GetStats(ctx)
	if err != nil {
		t.Fatalf("stats A after delete: %v", err)
	}
	if statsA.TotalChunks != 0 || statsA.TotalFiles != 0 {
		t.Fatalf("worktree A rows must be gone: %+v", statsA)
	}
	if doc, err := stA.GetDocument(ctx, rootA+"/__wt_ready__"); err != nil || doc != nil {
		t.Fatalf("ready marker must be deleted: doc=%v err=%v", doc, err)
	}
	state, err := regA.State(ctx, rootA)
	if err != nil {
		t.Fatalf("registry state A: %v", err)
	}
	if state != "" {
		t.Fatalf("registry row must be deleted with the project data, state=%q", state)
	}

	statsB, err := stB.GetStats(ctx)
	if err != nil {
		t.Fatalf("stats B: %v", err)
	}
	if statsB.TotalChunks != 1 || statsB.TotalFiles != 2 {
		t.Fatalf("worktree B must be untouched: %+v", statsB)
	}
	chunksAfter, docsAfter := wtBaselineStatsCounts(t, ctx, dsn)
	if chunksAfter != chunksBefore || docsAfter != docsBefore {
		t.Fatal("baseline rows must be untouched by worktable deletion")
	}

	// Atomicity: sabotage the documents delete with a scoped trigger and prove
	// the chunks delete rolls back with it.
	rootX := "/tmp/see1808-del-x-" + wtRandomSuffix(t)
	stX := wtStoreTestStore(t, ctx, dsn, rootX, dims, ns)
	if err := stX.SaveChunks(ctx, []Chunk{{
		ID: rootX + "/src/a.go_0", FilePath: rootX + "/src/a.go", StartLine: 1, EndLine: 2,
		Content: "atomicity probe", Vector: append([]float32(nil), vec...),
		Hash: "x-hash", ContentHash: "x-chash", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("seed atomicity chunks: %v", err)
	}
	if err := stX.SaveDocument(ctx, Document{Path: rootX + "/src/a.go", Hash: "x-hash", ChunkIDs: []string{rootX + "/src/a.go_0"}}); err != nil {
		t.Fatalf("seed atomicity doc: %v", err)
	}
	if err := stX.SaveDocument(ctx, Document{Path: rootX + "/__wt_ready__", Hash: "x-ready", ChunkIDs: []string{}}); err != nil {
		t.Fatalf("seed atomicity marker: %v", err)
	}

	suffixBytes := make([]byte, 6)
	if _, err := rand.Read(suffixBytes); err != nil {
		t.Fatalf("random probe suffix: %v", err)
	}
	suffix := hex.EncodeToString(suffixBytes)
	fnName := "wt_fail_docs_delete_" + suffix
	trigName := "wt_fail_docs_delete_trg_" + suffix
	maint, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("maintenance connection: %v", err)
	}
	if _, err := maint.Exec(ctx, fmt.Sprintf(`DROP TRIGGER IF EXISTS %s ON grepai_worktree_documents`, trigName)); err != nil {
		_ = maint.Close(ctx)
		t.Fatalf("drop stale probe trigger: %v", err)
	}
	if _, err := maint.Exec(ctx, fmt.Sprintf(`DROP FUNCTION IF EXISTS %s()`, fnName)); err != nil {
		_ = maint.Close(ctx)
		t.Fatalf("drop stale probe function: %v", err)
	}
	if _, err := maint.Exec(ctx, fmt.Sprintf(
		`CREATE OR REPLACE FUNCTION %s() RETURNS trigger AS $wtprobe$
		BEGIN
			IF OLD.project_id = '%s' THEN
				RAISE EXCEPTION 'wt atomicity probe refuses documents delete';
			END IF;
			RETURN OLD;
		END;
		$wtprobe$ LANGUAGE plpgsql`, fnName, rootX)); err != nil {
		_ = maint.Close(ctx)
		t.Fatalf("create probe function: %v", err)
	}
	if _, err := maint.Exec(ctx, fmt.Sprintf(
		`CREATE TRIGGER %s BEFORE DELETE ON grepai_worktree_documents FOR EACH ROW EXECUTE FUNCTION %s()`, trigName, fnName)); err != nil {
		_ = maint.Close(ctx)
		t.Fatalf("create probe trigger: %v", err)
	}
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		dropConn, err := pgx.Connect(dropCtx, dsn)
		if err != nil {
			t.Errorf("cleanup: failed to connect for trigger drop: %v", err)
			return
		}
		defer func() { _ = dropConn.Close(dropCtx) }()
		if _, err := dropConn.Exec(dropCtx, fmt.Sprintf(`DROP TRIGGER IF EXISTS %s ON grepai_worktree_documents`, trigName)); err != nil {
			t.Errorf("cleanup: drop trigger: %v", err)
		}
		if _, err := dropConn.Exec(dropCtx, fmt.Sprintf(`DROP FUNCTION IF EXISTS %s()`, fnName)); err != nil {
			t.Errorf("cleanup: drop function: %v", err)
		}
	})

	if err := stX.DeleteProjectData(ctx, rootX); err == nil {
		t.Fatal("DeleteProjectData must fail when the documents delete is sabotaged")
	}
	statsX, err := stX.GetStats(ctx)
	if err != nil {
		t.Fatalf("atomicity stats: %v", err)
	}
	if statsX.TotalChunks != 1 {
		t.Fatalf("chunks delete must roll back with the failed documents delete: %+v", statsX)
	}
	if doc, err := stX.GetDocument(ctx, rootX+"/__wt_ready__"); err != nil || doc == nil {
		t.Fatalf("ready marker must survive the rolled-back recycle: doc=%v err=%v", doc, err)
	}
}

// TestWTSSeedFromBaselineCopiesVectorsAndDocs covers §SPEC-005's copy face:
// SeedFromBaseline INSERT..SELECTs the baseline project's chunks (vectors,
// hashes, cache namespaces, line spans) and documents into the worktree tables
// with the path/id prefix swapped to the worktree root, without mutating the
// baseline rows.
func TestWTSSeedFromBaselineCopiesVectorsAndDocs(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-seed-namespace"
	const baselineProject = "workspace:Seed"
	// A unique project segment keeps the prefix match scoped to this test's
	// rows: the shared test database also holds rows from other tests (and
	// previous runs) under the generic Seed/proj/ prefix.
	const baselinePrefix = "Seed/proj-wtseed/"

	baseline, err := NewPostgresStore(ctx, dsn, baselineProject, dims, ns)
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	defer baseline.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = baseline.pool.Exec(cctx, `DELETE FROM chunks WHERE project_id=$1 AND hash LIKE 'seedcopy-%'`, baselineProject)
		_, _ = baseline.pool.Exec(cctx, `DELETE FROM documents WHERE project_id=$1 AND hash LIKE 'seedcopy-%'`, baselineProject)
	})

	vecA := []float32{1, 0, 0}
	vecB := []float32{0, 1, 0}
	now := time.Now().UTC().Truncate(time.Microsecond)
	baselineChunks := []Chunk{
		{ID: "Seed/proj-wtseed/src/main.go_0", FilePath: "Seed/proj-wtseed/src/main.go", StartLine: 1, EndLine: 6,
			Content: "seed main body", Vector: append([]float32(nil), vecA...),
			Hash: "seedcopy-h0", ContentHash: "seedcopy-c0", UpdatedAt: now},
		{ID: "Seed/proj-wtseed/src/main.go_1_2", FilePath: "Seed/proj-wtseed/src/main.go", StartLine: 7, EndLine: 12,
			Content: "seed main sub", Vector: append([]float32(nil), vecB...),
			Hash: "seedcopy-h12", ContentHash: "seedcopy-c12", UpdatedAt: now},
		{ID: "Seed/proj-wtseed/README.md_0", FilePath: "Seed/proj-wtseed/README.md", StartLine: 1, EndLine: 2,
			Content: "seed readme", Vector: append([]float32(nil), vecB...),
			Hash: "seedcopy-hr", ContentHash: "seedcopy-cr", UpdatedAt: now},
		{ID: "Seed/proj-wtskip/skip.go_0", FilePath: "Seed/proj-wtskip/skip.go", StartLine: 1, EndLine: 2,
			Content: "other project must not copy", Vector: append([]float32(nil), vecA...),
			Hash: "seedcopy-hskip", ContentHash: "seedcopy-cskip", UpdatedAt: now},
	}
	if err := baseline.SaveChunks(ctx, baselineChunks); err != nil {
		t.Fatalf("seed baseline chunks: %v", err)
	}
	baselineDocs := []Document{
		{Path: "Seed/proj-wtseed/src/main.go", Hash: "seedcopy-h0", ModTime: now,
			ChunkIDs: []string{"Seed/proj-wtseed/src/main.go_0", "Seed/proj-wtseed/src/main.go_1_2"}},
		{Path: "Seed/proj-wtseed/README.md", Hash: "seedcopy-hr", ModTime: now,
			ChunkIDs: []string{"Seed/proj-wtseed/README.md_0"}},
	}
	for _, doc := range baselineDocs {
		if err := baseline.SaveDocument(ctx, doc); err != nil {
			t.Fatalf("seed baseline doc: %v", err)
		}
	}

	chunksBefore, docsBefore := wtBaselineStatsCounts(t, ctx, dsn)

	root := "/tmp/see1808-seed-" + wtRandomSuffix(t)
	st := wtStoreTestStore(t, ctx, dsn, root, dims, ns)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	seededChunks, seededDocs, err := st.SeedFromBaseline(ctx, baselineProject, baselinePrefix)
	if err != nil {
		t.Fatalf("SeedFromBaseline: %v", err)
	}
	if seededChunks != 3 || seededDocs != 2 {
		t.Fatalf("seed counts = (%d, %d), want (3, 2)", seededChunks, seededDocs)
	}

	chunksAfterSeed, docsAfterSeed := wtBaselineStatsCounts(t, ctx, dsn)
	if chunksAfterSeed != chunksBefore || docsAfterSeed != docsBefore {
		t.Fatalf("baseline rows must be unchanged by seeding: chunks %d->%d docs %d->%d", chunksBefore, chunksAfterSeed, docsBefore, docsAfterSeed)
	}

	all, err := st.GetAllChunks(ctx)
	if err != nil {
		t.Fatalf("GetAllChunks: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("worktree table must hold exactly the seeded chunks, got %d: %+v", len(all), all)
	}
	byID := map[string]Chunk{}
	for _, c := range all {
		byID[c.ID] = c
	}
	orig0 := byID[root+"/src/main.go_0"]
	if orig0.ID == "" {
		t.Fatalf("seeded chunk id must be %q, ids: %v", root+"/src/main.go_0", byID)
	}
	if orig0.FilePath != root+"/src/main.go" {
		t.Fatalf("seeded file_path = %q, want %q", orig0.FilePath, root+"/src/main.go")
	}
	// GetAllChunks does not select content_hash; that field is verified
	// through LookupByContentHashes below.
	if orig0.Hash != "seedcopy-h0" || orig0.Content != "seed main body" {
		t.Fatalf("seeded chunk metadata mismatch: %+v", orig0)
	}
	if !orig0.UpdatedAt.Equal(now) {
		t.Fatalf("seeded updated_at must be preserved: %v want %v", orig0.UpdatedAt, now)
	}
	if _, ok := byID[root+"/README.md_0"]; !ok {
		t.Fatalf("seeded README chunk missing: %v", byID)
	}
	if _, ok := byID[root+"/otherproj/skip.go_0"]; ok {
		t.Fatal("rows outside the baseline prefix must not be copied")
	}

	// GetAllChunks carries no vectors; prove the seeded vector verbatim via
	// the vector-search read path instead.
	searched, err := st.Search(ctx, vecA, 3, SearchOptions{PathPrefix: root + "/"})
	if err != nil {
		t.Fatalf("Search after seed: %v", err)
	}
	var foundVec bool
	for _, r := range searched {
		if r.Chunk.ID != root+"/src/main.go_0" {
			continue
		}
		foundVec = true
		if len(r.Chunk.Vector) != dims {
			t.Fatalf("seeded vector must round-trip through search: %v", r.Chunk.Vector)
		}
		for i := range vecA {
			if r.Chunk.Vector[i] != vecA[i] {
				t.Fatalf("seeded vector must be copied verbatim: %v", r.Chunk.Vector)
			}
		}
	}
	if !foundVec {
		t.Fatalf("seeded chunk must be vector-searchable in the worktree scope: %+v", searched)
	}

	doc, err := st.GetDocument(ctx, root+"/src/main.go")
	if err != nil || doc == nil {
		t.Fatalf("seeded document: doc=%v err=%v", doc, err)
	}
	// §SPEC-022(a) (H2): seeded documents keep chunk_ids in the same
	// relative "<rel>_<suffix>" form worktreePrefixStore-written documents
	// carry (its SaveDocument never rewrites ChunkIDs); the pre-H2
	// prefix-swapped form was a mangling bug when baseline ids were not
	// baseline-prefixed. This supersedes the old §SPEC-005 assertion.
	if len(doc.ChunkIDs) != 2 || doc.ChunkIDs[0] != "src/main.go_0" || doc.ChunkIDs[1] != "src/main.go_1_2" {
		t.Fatalf("seeded chunk_ids must keep the relative form verbatim: %v", doc.ChunkIDs)
	}
	if doc.Hash != "seedcopy-h0" {
		t.Fatalf("seeded document hash mismatch: %+v", doc)
	}

	// Content-hash cache: seeded rows serve batch lookups in the worktree scope.
	batch, err := st.LookupByContentHashes(ctx, []string{root}, []string{"seedcopy-c12"})
	if err != nil {
		t.Fatalf("LookupByContentHashes after seed: %v", err)
	}
	if v, ok := batch["seedcopy-c12"]; !ok || len(v) != dims {
		t.Fatalf("seeded content hash must resolve in the worktree scope: %v", batch)
	}
}

// TestWTSSeedIdempotentAndEmptyBaseline covers §SPEC-005's idempotence and
// empty-baseline faces: seeding twice keeps the row set identical, and a
// baseline prefix with no rows writes nothing without an error.
func TestWTSSeedIdempotentAndEmptyBaseline(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-seed-idem-namespace"
	const baselineProject = "workspace:Seed"

	baseline, err := NewPostgresStore(ctx, dsn, baselineProject, dims, ns)
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	defer baseline.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = baseline.pool.Exec(cctx, `DELETE FROM chunks WHERE project_id=$1 AND hash LIKE 'seedidem-%'`, baselineProject)
		_, _ = baseline.pool.Exec(cctx, `DELETE FROM documents WHERE project_id=$1 AND hash LIKE 'seedidem-%'`, baselineProject)
	})

	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := baseline.SaveChunks(ctx, []Chunk{{
		ID: "Seed/idem/src/x.go_0", FilePath: "Seed/idem/src/x.go", StartLine: 1, EndLine: 3,
		Content: "idempotence probe", Vector: []float32{1, 0, 0},
		Hash: "seedidem-h0", ContentHash: "seedidem-c0", UpdatedAt: now,
	}}); err != nil {
		t.Fatalf("seed idempotence chunk: %v", err)
	}
	if err := baseline.SaveDocument(ctx, Document{Path: "Seed/idem/src/x.go", Hash: "seedidem-h0", ModTime: now, ChunkIDs: []string{"Seed/idem/src/x.go_0"}}); err != nil {
		t.Fatalf("seed idempotence doc: %v", err)
	}

	root := "/tmp/see1808-idem-" + wtRandomSuffix(t)
	st := wtStoreTestStore(t, ctx, dsn, root, dims, ns)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	if _, _, err := st.SeedFromBaseline(ctx, baselineProject, "Seed/idem/"); err != nil {
		t.Fatalf("first seed: %v", err)
	}
	chunksBefore, err := st.GetStats(ctx)
	if err != nil {
		t.Fatalf("stats after first seed: %v", err)
	}
	if chunksBefore.TotalChunks != 1 || chunksBefore.TotalFiles != 1 {
		t.Fatalf("first seed must copy 1/1: %+v", chunksBefore)
	}

	seededChunks, seededDocs, err := st.SeedFromBaseline(ctx, baselineProject, "Seed/idem/")
	if err != nil {
		t.Fatalf("second seed: %v", err)
	}
	if seededChunks != 0 || seededDocs != 0 {
		t.Fatalf("second seed must be a no-op, got (%d, %d)", seededChunks, seededDocs)
	}
	chunksAfter, err := st.GetStats(ctx)
	if err != nil {
		t.Fatalf("stats after second seed: %v", err)
	}
	if chunksAfter.TotalChunks != 1 || chunksAfter.TotalFiles != 1 {
		t.Fatalf("second seed must not duplicate rows: %+v", chunksAfter)
	}

	emptyRoot := "/tmp/see1808-empty-" + wtRandomSuffix(t)
	stEmpty := wtStoreTestStore(t, ctx, dsn, emptyRoot, dims, ns)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stEmpty.DeleteProjectData(cctx, emptyRoot)
	})
	seededChunks, seededDocs, err = stEmpty.SeedFromBaseline(ctx, baselineProject, "Seed/does-not-exist/")
	if err != nil {
		t.Fatalf("empty-baseline seed must not error: %v", err)
	}
	if seededChunks != 0 || seededDocs != 0 {
		t.Fatalf("empty-baseline seed must copy nothing, got (%d, %d)", seededChunks, seededDocs)
	}
	statsEmpty, err := stEmpty.GetStats(ctx)
	if err != nil {
		t.Fatalf("empty stats: %v", err)
	}
	if statsEmpty.TotalChunks != 0 || statsEmpty.TotalFiles != 0 {
		t.Fatalf("empty-baseline seed must write no rows: %+v", statsEmpty)
	}
}

// TestWTSBaselineTablesNeverReceiveWorktreeRows covers §SPEC-011's store face:
// across saves, searches, seeding and recycling, no worktree project row ever
// lands in the baseline chunks/documents tables.
func TestWTSBaselineTablesNeverReceiveWorktreeRows(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-pollution-namespace"

	baseline, err := NewPostgresStore(ctx, dsn, "workspace:Seed", dims, ns)
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	defer baseline.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = baseline.pool.Exec(cctx, `DELETE FROM chunks WHERE project_id=$1 AND hash LIKE 'wtzz-%'`, "workspace:Seed")
		_, _ = baseline.pool.Exec(cctx, `DELETE FROM documents WHERE project_id=$1 AND hash LIKE 'wtzz-%'`, "workspace:Seed")
	})

	vec := []float32{1, 0, 0}
	if err := baseline.SaveChunks(ctx, []Chunk{{
		ID: "Seed/proj/guard.go_0", FilePath: "Seed/proj/guard.go", StartLine: 1, EndLine: 2,
		Content: "wtzz baseline guard row", Vector: append([]float32(nil), vec...),
		Hash: "wtzz-baseline", ContentHash: "wtzz-baseline-c", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("seed baseline guard row: %v", err)
	}
	if err := baseline.SaveDocument(ctx, Document{Path: "Seed/proj/guard.go", Hash: "wtzz-baseline", ChunkIDs: []string{"Seed/proj/guard.go_0"}}); err != nil {
		t.Fatalf("seed baseline guard doc: %v", err)
	}

	countBaselineForeign := func(t *testing.T) (chunks int, docs int) {
		t.Helper()
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("foreign count connect: %v", err)
		}
		defer func() { _ = conn.Close(ctx) }()
		if err := conn.QueryRow(ctx,
			`SELECT (SELECT COUNT(*) FROM chunks WHERE project_id != 'workspace:Seed'),
			        (SELECT COUNT(*) FROM documents WHERE project_id != 'workspace:Seed')`).Scan(&chunks, &docs); err != nil {
			t.Fatalf("foreign count: %v", err)
		}
		return chunks, docs
	}

	foreignBefore, _ := countBaselineForeign(t)

	root := "/tmp/see1808-pollution-" + wtRandomSuffix(t)
	st := wtStoreTestStore(t, ctx, dsn, root, dims, ns)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	if err := st.SaveChunks(ctx, []Chunk{{
		ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 2,
		Content: "wtzz worktree row", Vector: append([]float32(nil), vec...),
		Hash: "wtzz-wt", ContentHash: "wtzz-wt-c", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("worktree save: %v", err)
	}
	if err := st.SaveDocument(ctx, Document{Path: root + "/__wt_ready__", Hash: "ready", ChunkIDs: []string{}}); err != nil {
		t.Fatalf("worktree marker save: %v", err)
	}
	if _, err := st.Search(ctx, vec, 5, SearchOptions{PathPrefix: root + "/"}); err != nil {
		t.Fatalf("worktree search: %v", err)
	}
	if _, _, err := st.SeedFromBaseline(ctx, "workspace:Seed", "Seed/proj/"); err != nil {
		t.Fatalf("worktree seed: %v", err)
	}
	if err := st.DeleteProjectData(ctx, root); err != nil {
		t.Fatalf("worktree recycle: %v", err)
	}

	foreignAfter, _ := countBaselineForeign(t)
	if foreignAfter != foreignBefore {
		t.Fatalf("baseline tables must never receive worktree rows: foreign chunks/docs %d -> %d", foreignBefore, foreignAfter)
	}
}
