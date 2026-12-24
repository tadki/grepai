package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/server"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

// wtSandboxHome isolates HOME/USERPROFILE so config lookups hit a per-test
// sandbox instead of the real ~/.grepai.
func wtSandboxHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	return home
}

// wtEmbedStub is an Ollama-shaped embedder returning a fixed 8-dim vector and
// counting every received request, so tests can prove the embedder was (not)
// consulted.
func wtEmbedStub(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"embedding":[1,0,0]}`))
	}))
	t.Cleanup(stub.Close)
	return stub, &calls
}

// wtSaveSandboxWorkspace persists a workspace config into the sandbox HOME
// and returns it (the embedder cache namespace must come from the same struct
// the server later loads).
func wtSaveSandboxWorkspace(t *testing.T, name, dsn, embedURL string, hybrid *config.HybridConfig) *config.Workspace {
	t.Helper()
	dims := 3
	ws := &config.Workspace{
		Name: name,
		Store: config.StoreConfig{
			Backend:  "postgres",
			Postgres: config.PostgresConfig{DSN: dsn},
		},
		Embedder: config.EmbedderConfig{
			Provider:   "ollama",
			Model:      "wt-test-model",
			Endpoint:   embedURL,
			Dimensions: &dims,
		},
		Projects: []config.ProjectEntry{{Name: "proj", Path: filepath.Join(t.TempDir(), "proj")}},
	}
	if hybrid != nil {
		ws.Search.Hybrid = *hybrid
	}
	cfg := config.DefaultWorkspaceConfig()
	if err := cfg.AddWorkspace(*ws); err != nil {
		t.Fatalf("add workspace: %v", err)
	}
	if err := config.SaveWorkspaceConfig(cfg); err != nil {
		t.Fatalf("save workspace config: %v", err)
	}
	return ws
}

// wtPGStore opens a store with a single retry: parallel test binaries share
// the isolated database and concurrent CREATE ... IF NOT EXISTS DDL can lose
// a one-shot race.
func wtPGStore(t *testing.T, ctx context.Context, dsn, projectID string, dims int, ns string) *store.PostgresStore {
	t.Helper()
	st, err := store.NewPostgresStore(ctx, dsn, projectID, dims, ns)
	if err != nil {
		time.Sleep(300 * time.Millisecond)
		st, err = store.NewPostgresStore(ctx, dsn, projectID, dims, ns)
		if err != nil {
			t.Fatalf("postgres store %s: %v", projectID, err)
		}
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func wtSeedWorktreeRows(t *testing.T, ctx context.Context, st *store.WorktreePostgresStore, rootSlash string, files map[string]string) {
	t.Helper()
	vec := []float32{1, 0, 0}
	chunks := make([]store.Chunk, 0, len(files))
	docs := make([]store.Document, 0, len(files))
	for rel, content := range files {
		rel = filepath.ToSlash(rel)
		id := rootSlash + "/" + rel + "_0"
		chunks = append(chunks, store.Chunk{
			ID: id, FilePath: rootSlash + "/" + rel, StartLine: 1, EndLine: 3,
			Content: content, Vector: append([]float32(nil), vec...),
			Hash: rel + "-hash", ContentHash: "hash-" + rel, UpdatedAt: time.Now(),
		})
		docs = append(docs, store.Document{Path: rootSlash + "/" + rel, Hash: rel + "-hash", ChunkIDs: []string{id}})
	}
	if err := st.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("seed chunks: %v", err)
	}
	for _, doc := range docs {
		if err := st.SaveDocument(ctx, doc); err != nil {
			t.Fatalf("seed document: %v", err)
		}
	}
	if err := st.SaveDocument(ctx, store.Document{Path: rootSlash + "/" + wtReadyMarkerRel, Hash: wtReadyMarkerHash, ModTime: time.Now(), ChunkIDs: []string{}}); err != nil {
		t.Fatalf("seed ready marker: %v", err)
	}
}

func wtDecodeSearchResults(t *testing.T, text string) []SearchResult {
	t.Helper()
	var results []SearchResult
	if err := json.Unmarshal([]byte(text), &results); err != nil {
		t.Fatalf("decode search output: %v\nraw: %s", err, text)
	}
	return results
}

// TestWTWorktreeToolSchemaContract covers SEE-1801 §SPEC-008's schema face:
// grepai_search grows an optional worktree parameter plus the corrected
// workspace prefix wording and a worktree example, the path parameter
// documents its worktree-relative meaning, and no other tool gains the
// parameter while the tool count stays at 14.
func TestWTWorktreeToolSchemaContract(t *testing.T) {
	s := &Server{projectRoot: "/tmp/test-project"}
	s.mcpServer = server.NewMCPServer("grepai-test", "1.0.0")
	s.registerTools()

	tools := s.mcpServer.ListTools()
	if len(tools) != 14 {
		t.Fatalf("tool count = %d, want 14", len(tools))
	}

	searchTool, ok := tools["grepai_search"]
	if !ok {
		t.Fatal("grepai_search must be registered")
	}
	wtDesc := stringParamDescription(searchTool, "worktree")
	if wtDesc == "" {
		t.Fatal("grepai_search must declare a worktree parameter")
	}
	if !strings.Contains(wtDesc, "Do not combine with workspace or projects") {
		t.Fatalf("worktree param description must forbid combining with workspace/projects: %q", wtDesc)
	}
	for _, req := range searchTool.Tool.InputSchema.Required {
		if req == "worktree" {
			t.Fatal("worktree parameter must stay optional")
		}
	}

	pathDesc := stringParamDescription(searchTool, "path")
	if !strings.Contains(pathDesc, "When worktree is set, path is relative to that worktree root.") {
		t.Fatalf("path description must document the worktree-relative meaning: %q", pathDesc)
	}

	desc := searchTool.Tool.Description
	if !strings.Contains(desc, "with projects=<name> results are scoped to those projects. In workspace modes, returned file_path values carry the '<workspace>/<project>/' prefix") {
		t.Fatalf("description must correct the projects path-prefix wording: %q", desc)
	}
	if !strings.Contains(desc, "Worktree search: pass worktree='<absolute path>' to search only that worktree's private index") {
		t.Fatalf("description must document worktree search: %q", desc)
	}
	if !strings.Contains(desc, "worktree='/abs/path/to/worktree', path='src/'") {
		t.Fatalf("description must carry the worktree example: %q", desc)
	}

	for name, tool := range tools {
		if name == "grepai_search" {
			continue
		}
		if _, ok := tool.Tool.InputSchema.Properties["worktree"]; ok {
			t.Fatalf("tool %s must not gain a worktree parameter", name)
		}
	}
}

// TestWTWorktreeSearchPathAndRootValidation covers SEE-1801 §SPEC-008's pure
// lexical guards: absolute-path enforcement, workspace: rejection, scan-root
// containment, /workdir/ normalization corners, and path traversal rejection
// all fail before any store or embedder is touched.
func TestWTWorktreeSearchPathAndRootValidation(t *testing.T) {
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	s := &Server{workspaceName: "Seed"}
	ctx := context.Background()
	outside := filepath.ToSlash(t.TempDir())

	cases := []struct {
		name     string
		args     map[string]any
		contains string
	}{
		{
			name:     "relative worktree path",
			args:     map[string]any{"query": "q", "worktree": "relative/path"},
			contains: "absolute",
		},
		{
			name:     "workspace pseudo path",
			args:     map[string]any{"query": "q", "worktree": "workspace:Seed"},
			contains: "workspace:",
		},
		{
			name:     "outside scan root",
			args:     map[string]any{"query": "q", "worktree": outside + "/workdir/repo"},
			contains: "scan root",
		},
		{
			name:     "scan root itself",
			args:     map[string]any{"query": "q", "worktree": scanRoot},
			contains: "scan root",
		},
		{
			name:     "dot-dot escape via worktree",
			args:     map[string]any{"query": "q", "worktree": scanRoot + "/../escape/workdir/repo"},
			contains: "scan root",
		},
		{
			name:     "workdir with empty segment",
			args:     map[string]any{"query": "q", "worktree": scanRoot + "/see/workdir/"},
			contains: "workdir",
		},
		{
			name:     "workdir followed by slash",
			args:     map[string]any{"query": "q", "worktree": scanRoot + "/see/workdir//repo"},
			contains: "workdir",
		},
		{
			name:     "explicit workspace conflict",
			args:     map[string]any{"query": "q", "worktree": scanRoot + "/see/workdir/repo", "workspace": "Seed"},
			contains: "workspace",
		},
		{
			name:     "explicit projects conflict",
			args:     map[string]any{"query": "q", "worktree": scanRoot + "/see/workdir/repo", "projects": "proj"},
			contains: "projects",
		},
		{
			name:     "bad format",
			args:     map[string]any{"query": "q", "worktree": scanRoot + "/see/workdir/repo", "format": "yaml"},
			contains: "format",
		},
		{
			name:     "path traversal",
			args:     map[string]any{"query": "q", "worktree": scanRoot + "/see/workdir/repo", "path": "../escape"},
			contains: "path",
		},
		{
			name:     "absolute path outside the worktree root",
			args:     map[string]any{"query": "q", "worktree": scanRoot + "/see/workdir/repo", "path": outside + "/elsewhere"},
			contains: "path",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := s.handleSearch(ctx, toolReq("grepai_search", tc.args))
			if err != nil {
				t.Fatalf("handleSearch returned transport error: %v", err)
			}
			if res == nil || !res.IsError {
				t.Fatalf("expected a tool error for %v", tc.args)
			}
			if text := resultText(t, res); !strings.Contains(text, tc.contains) {
				t.Fatalf("error %q must mention %q", text, tc.contains)
			}
		})
	}

	// A valid sub-path normalizes to the worktree root; without a database
	// this fails at the gate, not at validation — proving resolution succeeded.
	validPath := scanRoot + "/see-x/workdir/repo/src"
	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "q", "worktree": validPath}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || !res.IsError {
		t.Fatal("gate failure expected after successful resolution")
	}
	if text := resultText(t, res); strings.Contains(text, "scan root") {
		t.Fatalf("valid sub-path must not fail scan-root validation: %s", text)
	}

	// "." and "./" address the worktree root itself: they must pass
	// normalization and reach the gate, never surface as escape errors.
	for _, dotPath := range []string{".", "./"} {
		res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "q", "worktree": scanRoot + "/see-x/workdir/repo", "path": dotPath}))
		if err != nil {
			t.Fatalf("handleSearch with path=%q: %v", dotPath, err)
		}
		if res == nil || !res.IsError {
			t.Fatalf("gate failure expected after path=%q normalization", dotPath)
		}
		if text := resultText(t, res); strings.Contains(text, "invalid path parameter") || strings.Contains(text, "escapes the worktree root") {
			t.Fatalf("path=%q must not be treated as an escape: %s", dotPath, text)
		}
	}
}

// TestWTWorktreeSearchNotReadyGating covers SEE-1801 §SPEC-008's status gate:
// a worktree with data but no marker reports worktree_indexing, a worktree
// with neither reports worktree_not_indexed_or_recycled, both are tool errors
// and neither consults the embedder or a searcher; the server's default
// workspace name must not be treated as an explicit conflict.
func TestWTWorktreeSearchNotReadyGating(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	stub, embedCalls := wtEmbedStub(t)
	ns := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, nil).Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	rootIndexing := scanRoot + "/see-a/workdir/repo-indexing"
	rootEmpty := scanRoot + "/see-b/workdir/repo-empty"
	stIndexing, err := store.NewWorktreePostgresStore(ctx, dsn, rootIndexing, 3, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer stIndexing.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stIndexing.DeleteProjectData(cctx, rootIndexing)
	})
	if err := stIndexing.SaveDocument(ctx, store.Document{
		Path: rootIndexing + "/src/pending.go", Hash: "pending-hash", ChunkIDs: []string{"c1"},
	}); err != nil {
		t.Fatalf("seed indexing-phase document: %v", err)
	}

	s := &Server{workspaceName: "Seed"}

	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alpha", "worktree": rootIndexing}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || !res.IsError {
		t.Fatal("un-marked worktree must return a tool error")
	}
	if text := resultText(t, res); !strings.Contains(text, "worktree_indexing") {
		t.Fatalf("data-without-marker must report worktree_indexing: %s", text)
	}

	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alpha", "worktree": rootEmpty}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || !res.IsError {
		t.Fatal("never-indexed worktree must return a tool error")
	}
	if text := resultText(t, res); !strings.Contains(text, "worktree_not_indexed_or_recycled") {
		t.Fatalf("data-less worktree must report worktree_not_indexed_or_recycled: %s", text)
	}

	if embedCalls.Load() != 0 {
		t.Fatalf("the gate must never consult the embedder, embed calls=%d", embedCalls.Load())
	}
}

// TestWTWorktreeSearchReadyResultsAndPushdown covers SEE-1801 §SPEC-008's
// ready path: absolute file_path values, the File: header rewritten to the
// absolute path, path-prefix pushdown, compact output, and the lexical
// sub-path normalization — with the worktree directory deliberately absent
// from the local disk to prove the query path never stats the filesystem.
func TestWTWorktreeSearchReadyResultsAndPushdown(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)

	stub, embedCalls := wtEmbedStub(t)
	ws := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, nil)
	ns := ws.Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// The worktree directory does not exist on disk at all.
	rootReady := scanRoot + "/see-r/workdir/repo-ready"
	stReady, err := store.NewWorktreePostgresStore(ctx, dsn, rootReady, 3, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer stReady.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stReady.DeleteProjectData(cctx, rootReady)
	})
	wtSeedWorktreeRows(t, ctx, stReady, rootReady, map[string]string{
		"src/a.go":       "File: src/a.go\n\nalphaBravo ready unique function body",
		"docs/readme.md": "File: docs/readme.md\n\nalphaBravo ready doc note",
	})

	s := &Server{workspaceName: "Seed"}

	// Full query returns absolute paths with rewritten File: headers.
	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alphaBravo ready", "worktree": rootReady, "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("ready worktree must answer successfully: %s", resultText(t, res))
	}
	results := wtDecodeSearchResults(t, resultText(t, res))
	if len(results) == 0 {
		t.Fatal("ready worktree must return results")
	}
	for _, r := range results {
		if !strings.HasPrefix(r.FilePath, rootReady+"/") {
			t.Fatalf("file_path must be an absolute path inside the worktree: %q", r.FilePath)
		}
		if firstLine := strings.SplitN(r.Content, "\n", 2)[0]; firstLine != "File: "+r.FilePath {
			t.Fatalf("content first line must be rewritten to the absolute path: %q", r.Content)
		}
	}

	// path='src/' pushes down: the docs/ chunk matches the terms but must not
	// come back.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alphaBravo ready", "worktree": rootReady, "path": "src/", "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch path pushdown: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("src-scoped query must succeed: %s", resultText(t, res))
	}
	for _, r := range wtDecodeSearchResults(t, resultText(t, res)) {
		if !strings.HasPrefix(r.FilePath, rootReady+"/src/") {
			t.Fatalf("src pushdown leaked a path outside src/: %q", r.FilePath)
		}
	}

	// Compact output keeps absolute paths without content.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alphaBravo ready", "worktree": rootReady, "compact": true, "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch compact: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("compact query must succeed: %s", resultText(t, res))
	}
	var compactResults []SearchResultCompact
	if err := json.Unmarshal([]byte(resultText(t, res)), &compactResults); err != nil {
		t.Fatalf("decode compact output: %v", err)
	}
	for _, r := range compactResults {
		if !strings.HasPrefix(r.FilePath, rootReady+"/") {
			t.Fatalf("compact file_path must be absolute: %q", r.FilePath)
		}
	}

	// A sub-path of the worktree normalizes to the same root.
	res, err = s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "alphaBravo ready", "worktree": rootReady + "/src", "limit": 10}))
	if err != nil {
		t.Fatalf("handleSearch sub-path: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("sub-path worktree must resolve to the root: %s", resultText(t, res))
	}
	if results2 := wtDecodeSearchResults(t, resultText(t, res)); len(results2) == 0 {
		t.Fatal("sub-path worktree query must return the same worktree results")
	}

	if embedCalls.Load() == 0 {
		t.Fatal("the ready path must embed the query (proving the searcher ran)")
	}
}

// TestWTBaselineHandleSearchUnchangedWithoutWorktree covers SEE-1801
// §SPEC-009's behavioral face: without the worktree parameter the request
// still flows through the workspace baseline path and returns Seed/-prefixed
// file_path values with the stored content untouched.
func TestWTBaselineHandleSearchUnchangedWithoutWorktree(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := wtSandboxHome(t)
	if home == "" {
		t.Fatal("sandbox home must resolve")
	}

	stub, _ := wtEmbedStub(t)
	ws := wtSaveSandboxWorkspace(t, "Seed", dsn, stub.URL, nil)
	ns := ws.Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	baseline := wtPGStore(t, ctx, dsn, "workspace:Seed", 3, ns)
	vec := []float32{1, 0, 0}
	content := "File: Seed/proj/main.go\n\nbaseline unchanged body"
	if err := baseline.SaveChunks(ctx, []store.Chunk{{
		ID: "Seed/proj/main.go_0", FilePath: "Seed/proj/main.go", StartLine: 1, EndLine: 3,
		Content: content, Vector: append([]float32(nil), vec...),
		Hash: "baseline-hash", ContentHash: "hash-baseline", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("seed baseline chunks: %v", err)
	}
	if err := baseline.SaveDocument(ctx, store.Document{Path: "Seed/proj/main.go", Hash: "baseline-hash", ChunkIDs: []string{"Seed/proj/main.go_0"}}); err != nil {
		t.Fatalf("seed baseline document: %v", err)
	}

	s := &Server{workspaceName: "Seed"}
	res, err := s.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "baseline unchanged", "limit": 5}))
	if err != nil {
		t.Fatalf("handleSearch: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("baseline search must succeed: %s", resultText(t, res))
	}
	results := wtDecodeSearchResults(t, resultText(t, res))
	if len(results) == 0 {
		t.Fatal("baseline search must return results")
	}
	for _, r := range results {
		if !strings.HasPrefix(r.FilePath, "Seed/") {
			t.Fatalf("baseline results must carry the Seed/ workspace prefix: %q", r.FilePath)
		}
	}
	// Presence, not rank: the isolated database also holds rows from other
	// tests whose vectors tie with this row's, so ordering is not stable.
	found := false
	for _, r := range results {
		if r.FilePath == "Seed/proj/main.go" {
			found = true
			if r.Content != content {
				t.Fatalf("baseline content must not be rewritten: got %q want %q", r.Content, content)
			}
		}
	}
	if !found {
		t.Fatalf("the seeded baseline row must be returned: %+v", results)
	}
}
