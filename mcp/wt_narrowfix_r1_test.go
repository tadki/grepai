package mcp

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

// TestWTSQueryDegradesWhenLexicalUnavailable covers the R1 MEDIUM-2 fix: when
// the shared worktree lexical file is missing (syncer unavailable), a ready
// worktree query still succeeds with dense-only results instead of failing
// with "hybrid BM25 index not found" — and the baseline lexical path (also
// absent here) is never consulted.
func TestWTSQueryDegradesWhenLexicalUnavailable(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	stub, embedCalls := wtEmbedStub(t)
	// Neither the baseline lexical file nor the worktree one exists.
	ws := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, &config.HybridConfig{
		Enabled:    true,
		K:          60,
		Backend:    config.HybridBackendFTS5,
		SqlitePath: filepath.Join(home, "cache", "grepai-hybrid", "seed_fts.sqlite"),
	})
	ns := ws.Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const dims = 3
	root := scanRoot + "/see-dg/workdir/repo-degrade"
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer st.Close()
	vec := []float32{1, 0, 0}
	if err := st.SaveChunks(ctx, []store.Chunk{{
		ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 3,
		Content: "File: src/a.go\n\ndenseOnly degrade probe body", Vector: append([]float32(nil), vec...),
		Hash: "dg-hash", ContentHash: "dg-chash", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("seed chunks: %v", err)
	}
	if err := st.SaveDocument(ctx, store.Document{Path: root + "/src/a.go", Hash: "dg-hash", ChunkIDs: []string{root + "/src/a.go_0"}}); err != nil {
		t.Fatalf("seed doc: %v", err)
	}
	if err := st.SaveDocument(ctx, store.Document{Path: root + "/__wt_ready__", Hash: "ready-hash", ChunkIDs: []string{}}); err != nil {
		t.Fatalf("seed marker: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	// An injected but never-opened syncer: the handler skips ensure and finds
	// the lexical file missing — exactly the unavailable-synchronizer shape.
	unopened := newWorktreeFTSSyncer(dsn, filepath.Join(home, "cache", "grepai-hybrid", "worktrees_fts.sqlite"))
	t.Cleanup(func() { _ = unopened.close() })

	if _, statErr := os.Stat(ws.Search.Hybrid.SqlitePath); !os.IsNotExist(statErr) {
		t.Fatalf("the test premise requires a missing baseline lexical file, stat err=%v", statErr)
	}

	s := &Server{workspaceName: "Seed", wtFtsSyncer: unopened}
	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "denseOnly degrade probe", "worktree": root, "limit": 10,
	}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("a missing lexical file must degrade to dense-only, got: %s", resultText(t, res))
	}
	results := wtDecodeSearchResults(t, resultText(t, res))
	if len(results) == 0 {
		t.Fatal("the degraded query must still return the dense results")
	}
	for _, r := range results {
		if !strings.HasPrefix(r.FilePath, root+"/") {
			t.Fatalf("degraded results must stay inside the worktree: %q", r.FilePath)
		}
	}
	if embedCalls.Load() == 0 {
		t.Fatal("the degraded query must still embed the query vector")
	}
}

// TestWTSQueryRearmRefreshesLastUsed covers the R1 MEDIUM-1b query wiring:
// querying a recycled scope flips it back to pending AND refreshes
// last_used_at to now, so the 24-hour sweep (which consults last_used_at)
// cannot re-recycle the scope moments after the query re-armed it.
func TestWTSQueryRearmRefreshesLastUsed(t *testing.T) {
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
	root := scanRoot + "/see-ra/workdir/repo-rearm"
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer st.Close()

	old := time.Now().Add(-25 * time.Hour)
	if err := st.Registry().EnsureEntry(ctx, root, old); err != nil {
		t.Fatalf("EnsureEntry: %v", err)
	}
	if err := st.Registry().SetState(ctx, root, "recycled", old); err != nil {
		t.Fatalf("SetState recycled: %v", err)
	}
	if err := st.Registry().Touch(ctx, root, old); err != nil {
		t.Fatalf("backdate: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	s := &Server{workspaceName: "Seed"}
	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alpha", "worktree": root}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || !res.IsError {
		t.Fatal("a recycled scope without data must answer the indexing tool error")
	}
	if text := resultText(t, res); !strings.Contains(text, "worktree_indexing") {
		t.Fatalf("the queried recycled scope must report worktree_indexing: %s", text)
	}

	entry, err := st.Registry().Get(ctx, root)
	if err != nil || entry == nil {
		t.Fatalf("registry entry after query: entry=%v err=%v", entry, err)
	}
	if entry.State != "pending" {
		t.Fatalf("the query must re-arm the scope to pending, got %q", entry.State)
	}
	if time.Since(entry.LastUsedAt) > 5*time.Minute {
		t.Fatalf("the re-arm must refresh last_used_at to now, got %v", entry.LastUsedAt)
	}

	// The freshly re-armed scope is not idle: the sweep's candidate query
	// must not list it (the sweep itself is exercised in the cli package).
	ids, err := st.Registry().IdleProjects(ctx, 24*time.Hour, time.Now())
	if err != nil {
		t.Fatalf("IdleProjects: %v", err)
	}
	for _, id := range ids {
		if id == root {
			t.Fatal("the freshly re-armed scope must not be an idle-sweep candidate")
		}
	}
}

// TestWTSFTSDigestAvoidsChunkHeapScan covers the R1 MEDIUM-3 fix: the
// per-second change detection reads the small registry table only. Proven
// behaviorally against Postgres counters: across a no-delta sync pass the
// grepai_worktree_chunks table accumulates zero sequential scans (under the
// old COUNT/GROUP BY digest every pass scanned the whole chunk heap), and a
// recycle's version bump still drives the lexical cleanup.
func TestWTSFTSDigestAvoidsChunkHeapScan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	s := wtFtsSyncerFor(t, ctx, dsn, dbPath)

	const dims = 3
	root := "/tmp/see1808-heap-" + wtRandomMcpSuffix(t)
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, "wt-fts-namespace")
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer st.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	vec := []float32{1, 0, 0}
	if err := st.SaveChunks(ctx, []store.Chunk{{
		ID: root + "/src/a.py_0", FilePath: root + "/src/a.py", StartLine: 1, EndLine: 4,
		Content: "heapScan probe body", Vector: append([]float32(nil), vec...),
		Hash: "heap-hash", ContentHash: "heap-chash", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("seed chunks: %v", err)
	}
	// First pass syncs the scope (this one is allowed to read the rows).
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("initial syncOnce: %v", err)
	}
	if n := wtFTSRowCount(t, dbPath, root+"/"); n != 1 {
		t.Fatalf("initial sync must populate the lexical file, got %d rows", n)
	}

	// Zero out the access counters, then run a no-delta pass: the digest must
	// come from the registry alone. Earlier churn-heavy tests in this package
	// (batch writes plus deletes) keep triggering autoanalyze on the shared
	// test database, and autoanalyze performs ordinary sequential scans that
	// pg_stat_user_tables counts as seq_scan — that noise once landed 14
	// phantom scans inside this measurement window (baseline red at dddb54a).
	// Disable autovacuum on the isolated table and let any in-flight analyze
	// drain so the window measures only the product's digest path; the
	// seq_scan == 0 assertion itself stays exactly as strict.
	wtDisableAutovacuum(t, ctx, dsn, "grepai_worktree_chunks")
	wtStabilizeSeqScanCounter(t, ctx, dsn, "grepai_worktree_chunks")
	if err := wtResetPGStats(t, ctx, dsn); err != nil {
		t.Fatalf("reset pg stats: %v", err)
	}
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("no-delta syncOnce: %v", err)
	}
	seqScans, err := wtSeqScans(t, ctx, dsn, "grepai_worktree_chunks")
	if err != nil {
		t.Fatalf("read seq_scan: %v", err)
	}
	if seqScans != 0 {
		t.Fatalf("the per-second digest must not scan the chunk heap, seq_scan=%d", seqScans)
	}

	// The recycle's version bump (inside its transaction) still drives the
	// lexical cleanup on the next pass; the scope must look idle again first.
	if err := st.Registry().Touch(ctx, root, time.Now().Add(-25*time.Hour)); err != nil {
		t.Fatalf("backdate last_used: %v", err)
	}
	if err := st.RecycleIdleProject(ctx, root, time.Now().Add(-24*time.Hour), time.Now()); err != nil {
		t.Fatalf("RecycleIdleProject: %v", err)
	}
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("post-recycle syncOnce: %v", err)
	}
	if n := wtFTSRowCount(t, dbPath, root+"/"); n != 0 {
		t.Fatalf("the recycled scope's lexical rows must be cleaned via the version bump, got %d", n)
	}
}

// wtDisableAutovacuum turns autovacuum off for one table of the isolated test
// database so autoanalyze's sequential scans cannot pollute statement-counter
// assertions.
func wtDisableAutovacuum(t *testing.T, ctx context.Context, dsn, table string) {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect for autovacuum disable: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s SET (autovacuum_enabled = false)`, table)); err != nil {
		t.Fatalf("disable autovacuum on %s: %v", table, err)
	}
}

// wtStabilizeSeqScanCounter waits until a table's seq_scan counter stays flat
// across two consecutive reads 500 ms apart, so an in-flight autoanalyze from
// earlier tests cannot land its scans inside a zeroed measurement window.
func wtStabilizeSeqScanCounter(t *testing.T, ctx context.Context, dsn, table string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	last, err := wtSeqScans(t, ctx, dsn, table)
	if err != nil {
		t.Fatalf("read seq_scan for stabilization: %v", err)
	}
	for time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
		cur, err := wtSeqScans(t, ctx, dsn, table)
		if err != nil {
			t.Fatalf("read seq_scan for stabilization: %v", err)
		}
		if cur == last {
			return
		}
		last = cur
	}
	// Not fatal: proceed with whatever stability was reached — the seq_scan
	// assertion below stays strict either way.
}
