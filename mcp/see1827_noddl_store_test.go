package mcp

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/store"
)

func TestSEE1827NoDDLReadStoreConstructors(t *testing.T) {
	baseDSN := see1827RequireLoopbackDSN(t)
	see1827CreateSchema(t, baseDSN, "see1827_ro_ctor")
	schema := "see1827_ro_ctor,public"
	directDSN := see1827WithDSNParams(t, baseDSN, "", schema)

	proxy, proxyAddr := startSQLTapProxy(t, baseDSN)
	proxyDSN := see1827WithDSNParams(t, baseDSN, proxyAddr, schema)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Seed schema + rows through the unchanged write-side constructors first.
	wst, err := store.NewPostgresStore(ctx, directDSN, "workspace:Seed", 3, "ns")
	if err != nil {
		t.Fatalf("seed write store: %v", err)
	}
	defer wst.Close()
	wtSt, err := store.NewWorktreePostgresStore(ctx, directDSN, "/tmp/see1827-ro/wt", 3, "ns")
	if err != nil {
		t.Fatalf("seed write worktree store: %v", err)
	}
	defer wtSt.Close()

	mark, connMark := proxy.mark()
	ro, err := store.NewPostgresReadStore(ctx, proxyDSN, "workspace:Seed", 3, "ns")
	if err != nil {
		t.Fatalf("NewPostgresReadStore: %v", err)
	}
	defer ro.Close()
	roWT, err := store.NewWorktreePostgresReadStore(ctx, proxyDSN, "/tmp/see1827-ro/wt", 3, "ns")
	if err != nil {
		t.Fatalf("NewWorktreePostgresReadStore: %v", err)
	}
	defer roWT.Close()

	see1827ExerciseReadMethods(t, ctx, ro)
	see1827ExerciseReadMethods(t, ctx, roWT)
	if _, err := roWT.Registry().State(ctx, "/tmp/see1827-ro/wt"); err != nil {
		t.Fatalf("Registry().State: %v", err)
	}

	see1827AssertNoDDL(t, proxy, mark, connMark)
	see1827AssertReadStoreRejectsDeadDSN(t)
}

func see1827ExerciseReadMethods(t *testing.T, ctx context.Context, st store.VectorStore) {
	t.Helper()
	vec := []float32{1, 0, 0}
	if _, err := st.Search(ctx, vec, 5, store.SearchOptions{}); err != nil {
		t.Fatalf("Search: %v", err)
	}
	if ss, ok := st.(store.SubstringSearcher); ok {
		if _, err := ss.SubstringSearch(ctx, []string{"ab"}, nil, "", 5); err != nil {
			t.Fatalf("SubstringSearch: %v", err)
		}
	}
	if _, err := st.GetDocument(ctx, "missing.go"); err != nil {
		t.Fatalf("GetDocument: %v", err)
	}
	if _, err := st.ListDocuments(ctx); err != nil {
		t.Fatalf("ListDocuments: %v", err)
	}
	if _, err := st.GetStats(ctx); err != nil {
		t.Fatalf("GetStats: %v", err)
	}
	if _, err := st.ListFilesWithStats(ctx); err != nil {
		t.Fatalf("ListFilesWithStats: %v", err)
	}
	if _, err := st.GetChunksForFile(ctx, "missing.go"); err != nil {
		t.Fatalf("GetChunksForFile: %v", err)
	}
	if _, err := st.GetAllChunks(ctx); err != nil {
		t.Fatalf("GetAllChunks: %v", err)
	}
	if err := st.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
}

func see1827AssertReadStoreRejectsDeadDSN(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dead := "postgres://pgtest@127.0.0.1:1/grepai_test_dead?sslmode=disable&connect_timeout=2"
	if _, err := store.NewPostgresReadStore(ctx, dead, "p", 3); err == nil {
		t.Error("NewPostgresReadStore must fail on unreachable DSN")
	}
	if _, err := store.NewWorktreePostgresReadStore(ctx, dead, "/tmp/dead", 3); err == nil {
		t.Error("NewWorktreePostgresReadStore must fail on unreachable DSN")
	}
}

func TestSEE1827NoDDLWriteSideEnsuresSchema(t *testing.T) {
	baseDSN := see1827RequireLoopbackDSN(t)
	see1827CreateSchema(t, baseDSN, "see1827_wt_write")
	schema := "see1827_wt_write,public"
	proxy, proxyAddr := startSQLTapProxy(t, baseDSN)
	proxyDSN := see1827WithDSNParams(t, baseDSN, proxyAddr, schema)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	mark, _ := proxy.mark()
	base, err := store.NewPostgresStore(ctx, proxyDSN, "write-side-probe", 3, "ns")
	if err != nil {
		t.Fatalf("write-side NewPostgresStore on empty schema failed: %v", err)
	}
	defer base.Close()
	wst, err := store.NewWorktreePostgresStore(ctx, proxyDSN, "/see1827/write-side/wt", 3, "ns")
	if err != nil {
		t.Fatalf("write-side NewWorktreePostgresStore on empty schema failed: %v", err)
	}
	defer wst.Close()
	reg, err := store.NewWorktreeRegistry(ctx, proxyDSN)
	if err != nil {
		t.Fatalf("write-side NewWorktreeRegistry failed: %v", err)
	}
	_ = reg.Close()

	stmts, _ := proxy.since(mark, 0)
	ddlCount := 0
	for _, s := range stmts {
		if see1827HasDDL(s) {
			ddlCount++
		}
	}
	if ddlCount < 3 {
		t.Fatalf("write-side schema ensure must emit DDL on fresh schema; got %d DDL statements", ddlCount)
	}
	admin, err := pgx.Connect(ctx, see1827WithDSNParams(t, baseDSN, "", schema))
	if err != nil {
		t.Fatalf("admin verify connect: %v", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	var count int
	if err := admin.QueryRow(ctx, `SELECT count(*) FROM pg_tables WHERE schemaname = 'see1827_wt_write' AND tablename IN
		('chunks', 'documents', 'grepai_worktree_chunks', 'grepai_worktree_documents', 'grepai_worktree_registry')`).Scan(&count); err != nil {
		t.Fatalf("verify tables created by write side: %v", err)
	}
	if count != 5 {
		t.Fatalf("write side must create all 5 tables on fresh schema, found %d", count)
	}
}
