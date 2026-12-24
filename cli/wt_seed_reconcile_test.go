package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

// wtOllamaStub records every embedded text (from request bodies) while
// returning a fixed vector, so tests can prove which file contents reached
// the embedder regardless of batching granularity.
type wtOllamaStub struct {
	*httptest.Server
	mu       sync.Mutex
	embedded []string
}

func newWTOllamaStub(t *testing.T, dims int) *wtOllamaStub {
	t.Helper()
	stub := &wtOllamaStub{}
	vec := make([]string, dims)
	for i := range vec {
		vec[i] = "1"
	}
	payload := `{"embedding":[` + strings.Join(vec, ",") + `]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err == nil {
			// The ollama single-embedding endpoint sends {"prompt": "..."}.
			var req struct {
				Prompt string `json:"prompt"`
				Input  any    `json:"input"`
			}
			if json.Unmarshal(body, &req) == nil {
				stub.mu.Lock()
				if req.Prompt != "" {
					stub.embedded = append(stub.embedded, req.Prompt)
				}
				switch v := req.Input.(type) {
				case string:
					stub.embedded = append(stub.embedded, v)
				case []any:
					for _, item := range v {
						if s, ok := item.(string); ok {
							stub.embedded = append(stub.embedded, s)
						}
					}
				}
				stub.mu.Unlock()
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(payload))
	}))
	stub.Server = srv
	t.Cleanup(srv.Close)
	return stub
}

func (s *wtOllamaStub) texts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.embedded...)
}

func wtSHA256(t *testing.T, data string) string {
	t.Helper()
	sum := sha256.Sum256([]byte(data))
	return hex.EncodeToString(sum[:])
}

func wtWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func wtGitInitWithOrigin(t *testing.T, dir, origin string) {
	t.Helper()
	for _, args := range [][]string{
		{"init"},
		{"config", "user.email", "wt-test@example.invalid"},
		{"config", "user.name", "wt-test"},
		{"remote", "add", "origin", origin},
	} {
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v in %s: %v\n%s", args, dir, err, out)
		}
	}
}

const (
	wtContentA    = "File: a.go\n\npackage main\n\nfunc AlphaAmmo() int { return 1 }\n"
	wtContentBOld = "File: b.go\n\npackage main\n\nfunc BetaBingo() int { return 11 }\n"
	wtContentBNew = "File: b.go\n\npackage main\n\nfunc BetaBingoChanged() int { return 12 }\n"
	wtContentC    = "File: c.go\n\npackage main\n\nfunc CharlieCobalt() int { return 3 }\n"
	wtContentD    = "File: d.go\n\npackage main\n\nfunc DeltaDelta() int { return 4 }\n"
)

// wtSeedReconcileFixture builds a baseline git checkout (registered as
// workspace project "proj") and a worktree git checkout sharing its origin:
// the baseline holds a.go/b.go(old)/c.go rows; the worktree disk holds
// a.go(unchanged)/b.go(changed)/d.go(new) and no c.go.
type wtSeedReconcileFixture struct {
	baselineDir string
	root        string
	rootSlash   string
	ws          *config.Workspace
	stub        *wtOllamaStub
}

func wtNewSeedReconcileFixture(t *testing.T, ctx context.Context, dsn string) *wtSeedReconcileFixture {
	t.Helper()
	dims := 3
	const origin = "https://github.com/tadki/dev-forge.git"

	base := t.TempDir()
	baselineDir := filepath.Join(base, "baseline", "proj")
	root := filepath.Join(base, "worktree", "proj")
	for _, dir := range []string{baselineDir, root} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	wtGitInitWithOrigin(t, baselineDir, origin)
	wtGitInitWithOrigin(t, root, origin)

	wtWriteFile(t, filepath.Join(baselineDir, "a.go"), wtContentA)
	wtWriteFile(t, filepath.Join(baselineDir, "b.go"), wtContentBOld)
	wtWriteFile(t, filepath.Join(baselineDir, "c.go"), wtContentC)

	// The worktree branched: b.go changed, c.go deleted, d.go added.
	wtWriteFile(t, filepath.Join(root, "a.go"), wtContentA)
	wtWriteFile(t, filepath.Join(root, "b.go"), wtContentBNew)
	wtWriteFile(t, filepath.Join(root, "d.go"), wtContentD)

	stub := newWTOllamaStub(t, dims)
	ws := &config.Workspace{
		Name: "Seed",
		Store: config.StoreConfig{
			Backend:  "postgres",
			Postgres: config.PostgresConfig{DSN: dsn},
		},
		Embedder: config.EmbedderConfig{
			Provider:   "ollama",
			Model:      "wt-seed-reconcile-model",
			Endpoint:   stub.URL,
			Dimensions: &dims,
		},
		Projects: []config.ProjectEntry{{Name: "proj-wtseedrec", Path: baselineDir}},
	}

	// Baseline index rows: a.go and b.go(old) and c.go with real content
	// hashes, vectors that differ from the stub's output so a copied vector is
	// distinguishable from a re-embedded one.
	baseline, err := store.NewPostgresStore(ctx, dsn, "workspace:Seed", dims, ws.Embedder.CacheNamespace())
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	t.Cleanup(func() { _ = baseline.Close() })

	vecA := []float32{0.7, 0.2, 0.1}
	vecB := []float32{0.2, 0.7, 0.1}
	vecC := []float32{0.1, 0.2, 0.7}
	hashA := wtSHA256(t, wtContentA)
	hashBOld := wtSHA256(t, wtContentBOld)
	hashC := wtSHA256(t, wtContentC)
	now := time.Now()
	chunks := []store.Chunk{
		{ID: "Seed/proj-wtseedrec/a.go_0", FilePath: "Seed/proj-wtseedrec/a.go", StartLine: 1, EndLine: 5,
			Content: wtContentA, Vector: append([]float32(nil), vecA...),
			Hash: hashA, ContentHash: "seed-a-chash", UpdatedAt: now},
		{ID: "Seed/proj-wtseedrec/b.go_0", FilePath: "Seed/proj-wtseedrec/b.go", StartLine: 1, EndLine: 5,
			Content: wtContentBOld, Vector: append([]float32(nil), vecB...),
			Hash: hashBOld, ContentHash: "seed-b-chash", UpdatedAt: now},
		{ID: "Seed/proj-wtseedrec/c.go_0", FilePath: "Seed/proj-wtseedrec/c.go", StartLine: 1, EndLine: 5,
			Content: wtContentC, Vector: append([]float32(nil), vecC...),
			Hash: hashC, ContentHash: "seed-c-chash", UpdatedAt: now},
	}
	if err := baseline.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("seed baseline chunks: %v", err)
	}
	docs := []store.Document{
		{Path: "Seed/proj-wtseedrec/a.go", Hash: hashA, ModTime: now, ChunkIDs: []string{"Seed/proj-wtseedrec/a.go_0"}},
		{Path: "Seed/proj-wtseedrec/b.go", Hash: hashBOld, ModTime: now, ChunkIDs: []string{"Seed/proj-wtseedrec/b.go_0"}},
		{Path: "Seed/proj-wtseedrec/c.go", Hash: hashC, ModTime: now, ChunkIDs: []string{"Seed/proj-wtseedrec/c.go_0"}},
	}
	for _, doc := range docs {
		if err := baseline.SaveDocument(ctx, doc); err != nil {
			t.Fatalf("seed baseline doc: %v", err)
		}
	}

	return &wtSeedReconcileFixture{
		baselineDir: baselineDir,
		root:        root,
		rootSlash:   filepath.ToSlash(filepath.Clean(root)),
		ws:          ws,
		stub:        stub,
	}
}

// TestWTSSeedReconcileOnlyIndexesDelta covers §SPEC-005's end-to-end face:
// the first reconcile seeds the worktree tables from the baseline inside
// Postgres, then the upstream indexer skips every file whose content hash
// matches the seeded documents — only changed and new files reach the
// embedder, the deleted file's rows are removed by the diff-set, the copied
// vector stays byte-identical to the baseline's, and the ready marker plus
// registry-ready close the build.
func TestWTSSeedReconcileOnlyIndexesDelta(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	fx := wtNewSeedReconcileFixture(t, ctx, dsn)
	const dims = 3
	ns := fx.ws.Embedder.CacheNamespace()

	chunksBefore, docsBefore := wtBaselineTableCounts(t, ctx, dsn)

	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws)}
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}

	// a.go's content never reached the embedder; b.go's new content and
	// d.go's new content did.
	embedded := strings.Join(fx.stub.texts(), "\n---\n")
	if strings.Contains(embedded, "AlphaAmmo") {
		t.Fatal("the unchanged file must not be re-embedded after the seed")
	}
	if !strings.Contains(embedded, "BetaBingoChanged") {
		t.Fatal("the changed file must be re-embedded")
	}
	if !strings.Contains(embedded, "DeltaDelta") {
		t.Fatal("the new file must be embedded")
	}

	wt, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, dims, ns)
	if err != nil {
		t.Fatalf("open worktree store: %v", err)
	}
	defer wt.Close()

	// Row set: a.go copied, b.go re-embedded, d.go new, c.go removed.
	for _, rel := range []string{"a.go", "b.go", "d.go"} {
		if doc, err := wt.GetDocument(ctx, fx.rootSlash+"/"+rel); err != nil || doc == nil {
			t.Fatalf("worktree document %s must exist: doc=%v err=%v", rel, doc, err)
		}
	}
	if doc, err := wt.GetDocument(ctx, fx.rootSlash+"/c.go"); err != nil || doc != nil {
		t.Fatalf("the deleted file's rows must be removed by the diff-set: doc=%v err=%v", doc, err)
	}
	if doc, err := wt.GetDocument(ctx, fx.rootSlash+"/__wt_ready__"); err != nil || doc == nil {
		t.Fatalf("the ready marker must be written after a clean reconcile: doc=%v err=%v", doc, err)
	}

	// The a.go vector is the seeded baseline vector, not the stub's output.
	res, err := wt.Search(ctx, []float32{0.7, 0.2, 0.1}, 5, store.SearchOptions{PathPrefix: fx.rootSlash + "/a.go"})
	if err != nil || len(res) == 0 {
		t.Fatalf("vector search for a.go: n=%d err=%v", len(res), err)
	}
	vec := res[0].Chunk.Vector
	if len(vec) != 3 || vec[0] < 0.69 || vec[0] > 0.71 || vec[1] < 0.19 || vec[1] > 0.21 {
		t.Fatalf("a.go's vector must be copied verbatim from the baseline (0.7/0.2/0.1), got %v", vec)
	}

	state, err := wt.Registry().State(ctx, fx.rootSlash)
	if err != nil {
		t.Fatalf("registry state: %v", err)
	}
	if state != "ready" {
		t.Fatalf("registry state after clean reconcile = %q, want ready", state)
	}

	chunksAfter1, docsAfter1 := wtBaselineTableCounts(t, ctx, dsn)
	if chunksAfter1 != chunksBefore || docsAfter1 != docsBefore {
		t.Fatalf("baseline tables must be untouched by the whole flow: chunks %d->%d docs %d->%d", chunksBefore, chunksAfter1, docsBefore, docsAfter1)
	}

	// Second reconcile with nothing changed: zero embedder traffic.
	callsBefore := len(fx.stub.texts())
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if got := len(fx.stub.texts()); got != callsBefore {
		t.Fatalf("a no-delta reconcile must not embed anything, embedded %d -> %d", callsBefore, got)
	}
	if doc, err := wt.GetDocument(ctx, fx.rootSlash+"/__wt_ready__"); err != nil || doc == nil {
		t.Fatalf("ready marker must survive a steady reconcile: doc=%v err=%v", doc, err)
	}

	chunksAfter2, docsAfter2 := wtBaselineTableCounts(t, ctx, dsn)
	if chunksAfter2 != chunksBefore || docsAfter2 != docsBefore {
		t.Fatalf("baseline tables must stay untouched after the second reconcile")
	}
}

// TestWTSLifecycleReadyMarkerStableAcrossReconcile covers §SPEC-009(e): a
// steady reconcile must not delete the __wt_ready__ marker up front — a
// failed round (every embed failing here) leaves the previous marker in
// place, so the worktree keeps answering from its existing index instead of
// flapping to worktree_indexing.
func TestWTSLifecycleReadyMarkerStableAcrossReconcile(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	rootSlash := filepath.ToSlash(filepath.Clean(root))
	wtWriteWorktreeTree(t, root)

	inner := newWTFakeInnerStore()
	wrapper := newWorktreePrefixStore(inner, rootSlash, "workspace:Seed")
	scanner, chunker := wtTestScannerChunker(t, root)

	healthy := &wtFakeEmbedder{dims: 8}
	if ready, err := reconcileWorktreeIndex(ctx, wrapper, root, healthy, chunker, scanner); err != nil || !ready {
		t.Fatalf("first reconcile: ready=%v err=%v", ready, err)
	}
	if _, ok := inner.docs[rootSlash+"/"+wtReadyMarkerRel]; !ok {
		t.Fatal("first reconcile must write the ready marker")
	}

	// A failed round with real work to do: add a new file so the failing
	// embedder is actually consulted, proving the marker survives a round
	// that cannot complete.
	wtWriteFile(t, filepath.Join(root, "e.go"), "package main\n\nfunc EpsilonEcho() int { return 5 }\n")

	failing := &wtFailingEmbedder{dims: 8}
	ready, err := reconcileWorktreeIndex(ctx, wrapper, root, failing, chunker, scanner)
	if err != nil {
		t.Fatalf("reconcile must not surface per-file embed errors: %v", err)
	}
	if ready {
		t.Fatal("a round with embedding errors must not report ready")
	}
	if _, ok := inner.docs[rootSlash+"/"+wtReadyMarkerRel]; !ok {
		t.Fatal("the ready marker must survive a failed steady reconcile (it is never deleted up front)")
	}
}

// wtBaselineTableCounts counts the baseline chunks/documents tables through a
// dedicated connection so tests never need a store handle with the right
// vector dimension to read global row counts.
func wtBaselineTableCounts(t *testing.T, ctx context.Context, dsn string) (int64, int64) {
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

// TestWTSLifecycleIdleTTLRecyclesRegardlessOfDir covers §SPEC-009(b)'s
// 24-hour fallback: a scope whose last use is older than --idle-ttl has its
// data cleared and its registry row flipped to recycled even though its
// directory still exists (here: no directory exists at all — the sweep never
// consults the filesystem), while a recently used scope is left alone.
func TestWTSLifecycleIdleTTLRecyclesRegardlessOfDir(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-idle-ttl-namespace"

	stale := "/no/such/dir/stale-worktree"
	fresh := "/no/such/dir/fresh-worktree"
	vec := []float32{1, 0, 0}

	seedScope := func(t *testing.T, root string, lastUsed time.Time) {
		t.Helper()
		st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, ns)
		if err != nil {
			t.Fatalf("worktree store %s: %v", root, err)
		}
		defer st.Close()
		if err := st.SaveChunks(ctx, []store.Chunk{{
			ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 2,
			Content: "idle ttl probe", Vector: append([]float32(nil), vec...),
			Hash: "idle-hash", ContentHash: "idle-chash", UpdatedAt: time.Now(),
		}}); err != nil {
			t.Fatalf("seed chunks %s: %v", root, err)
		}
		if err := st.SaveDocument(ctx, store.Document{Path: root + "/src/a.go", Hash: "idle-hash", ChunkIDs: []string{root + "/src/a.go_0"}}); err != nil {
			t.Fatalf("seed doc %s: %v", root, err)
		}
		if err := st.Registry().EnsureEntry(ctx, root, lastUsed); err != nil {
			t.Fatalf("registry entry %s: %v", root, err)
		}
		// EnsureEntry leaves existing rows untouched; force the wanted
		// last_used_at so the stale/fresh boundary is exact.
		if err := st.Registry().Touch(ctx, root, lastUsed); err != nil {
			t.Fatalf("registry touch %s: %v", root, err)
		}
		if err := st.Registry().SetState(ctx, root, "ready", lastUsed); err != nil {
			t.Fatalf("registry state %s: %v", root, err)
		}
	}
	seedScope(t, stale, time.Now().Add(-25*time.Hour))
	seedScope(t, fresh, time.Now())

	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(cctx, dsn)
		if err != nil {
			t.Errorf("cleanup connect: %v", err)
			return
		}
		defer func() { _ = conn.Close(cctx) }()
		for _, root := range []string{stale, fresh} {
			if _, err := conn.Exec(cctx, `DELETE FROM grepai_worktree_registry WHERE project_id = $1`, root); err != nil {
				t.Errorf("cleanup registry row %s: %v", root, err)
			}
		}
	})

	runner := &wtIndexRunner{
		ws: &config.Workspace{
			Name: "Seed",
			Store: config.StoreConfig{
				Backend:  "postgres",
				Postgres: config.PostgresConfig{DSN: dsn},
			},
			Embedder: config.EmbedderConfig{Provider: "ollama", Model: "idle-ttl-model"},
		},
		origins: nil,
		idleTTL: 24 * time.Hour,
	}
	if err := runner.idleSweep(ctx); err != nil {
		t.Fatalf("idleSweep: %v", err)
	}

	stStale, err := store.NewWorktreePostgresStore(ctx, dsn, stale, dims, ns)
	if err != nil {
		t.Fatalf("stale store: %v", err)
	}
	defer stStale.Close()
	statsStale, err := stStale.GetStats(ctx)
	if err != nil {
		t.Fatalf("stale stats: %v", err)
	}
	if statsStale.TotalChunks != 0 || statsStale.TotalFiles != 0 {
		t.Fatalf("the stale scope's data must be recycled regardless of its directory: %+v", statsStale)
	}
	stateStale, err := stStale.Registry().State(ctx, stale)
	if err != nil {
		t.Fatalf("stale registry state: %v", err)
	}
	if stateStale != "recycled" {
		t.Fatalf("the stale scope must be recycled, state=%q", stateStale)
	}

	stFresh, err := store.NewWorktreePostgresStore(ctx, dsn, fresh, dims, ns)
	if err != nil {
		t.Fatalf("fresh store: %v", err)
	}
	defer stFresh.Close()
	statsFresh, err := stFresh.GetStats(ctx)
	if err != nil {
		t.Fatalf("fresh stats: %v", err)
	}
	if statsFresh.TotalChunks != 1 || statsFresh.TotalFiles != 1 {
		t.Fatalf("the recently used scope must be untouched: %+v", statsFresh)
	}
	stateFresh, err := stFresh.Registry().State(ctx, fresh)
	if err != nil {
		t.Fatalf("fresh registry state: %v", err)
	}
	if stateFresh != "ready" {
		t.Fatalf("the recently used scope must stay ready, state=%q", stateFresh)
	}
}

// TestWTSLifecycleRearmRefreshesLastUsed covers the R1 MEDIUM-1b wiring end
// to end: reconciling a recycled scope re-arms it with a fresh last_used_at,
// so after the rebuild the 24-hour sweep keeps it instead of re-recycling it
// within the minute (which is what a re-arm without a last-used refresh
// would do).
func TestWTSLifecycleRearmRefreshesLastUsed(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	fx := wtNewSeedReconcileFixture(t, ctx, dsn)
	ns := fx.ws.Embedder.CacheNamespace()

	// The sweep already recycled this scope long ago.
	st, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	old := time.Now().Add(-25 * time.Hour)
	if err := st.Registry().EnsureEntry(ctx, fx.rootSlash, old); err != nil {
		t.Fatalf("EnsureEntry: %v", err)
	}
	if err := st.Registry().SetState(ctx, fx.rootSlash, "recycled", old); err != nil {
		t.Fatalf("SetState recycled: %v", err)
	}
	if err := st.Registry().Touch(ctx, fx.rootSlash, old); err != nil {
		t.Fatalf("backdate last_used: %v", err)
	}
	_ = st.Close()

	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("reconcile of a recycled scope: %v", err)
	}

	// The rebuild must have completed as ready with a fresh last_used_at.
	st2, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("reopen worktree store: %v", err)
	}
	defer st2.Close()
	entry, err := st2.Registry().Get(ctx, fx.rootSlash)
	if err != nil || entry == nil {
		t.Fatalf("registry entry after rebuild: entry=%v err=%v", entry, err)
	}
	if entry.State != "ready" {
		t.Fatalf("the rebuilt scope must be ready, got %q", entry.State)
	}
	if time.Since(entry.LastUsedAt) > 5*time.Minute {
		t.Fatalf("the re-arm/rebuild must refresh last_used_at to now, got %v", entry.LastUsedAt)
	}

	// The sweep must keep the freshly used scope: state and data survive.
	if err := runner.idleSweep(ctx); err != nil {
		t.Fatalf("idleSweep: %v", err)
	}
	entryAfter, err := st2.Registry().Get(ctx, fx.rootSlash)
	if err != nil || entryAfter == nil {
		t.Fatalf("registry entry after sweep: entry=%v err=%v", entryAfter, err)
	}
	if entryAfter.State != "ready" {
		t.Fatalf("the freshly rebuilt scope must survive the sweep, got %q", entryAfter.State)
	}
	stats, err := st2.GetStats(ctx)
	if err != nil {
		t.Fatalf("stats after sweep: %v", err)
	}
	if stats.TotalChunks == 0 || stats.TotalFiles == 0 {
		t.Fatalf("the freshly rebuilt scope's data must survive the sweep: %+v", stats)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st2.DeleteProjectData(cctx, fx.rootSlash)
	})
}
