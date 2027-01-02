package mcp

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	mcp "github.com/mark3labs/mcp-go/mcp"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/rpg"
	"github.com/yoanbernabeu/grepai/trace"
)

// P2 reproduction tests: trace enrichment must follow the project that owns a
// symbol (including workspace/Postgres mode) and must never write index files.

func p2TraceHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	return home
}

func p2TraceFixtureData() ([]trace.Symbol, []trace.Reference) {
	syms := []trace.Symbol{
		{Name: "AlphaFn", Kind: trace.KindFunction, File: "main.go", Line: 3, Language: "go"},
		{Name: "AlphaCaller", Kind: trace.KindFunction, File: "main.go", Line: 10, Language: "go"},
		{Name: "BetaFn", Kind: trace.KindFunction, File: "main.go", Line: 20, Language: "go"},
	}
	refs := []trace.Reference{
		{SymbolName: "AlphaFn", File: "main.go", Line: 12, Kind: trace.RefKindCall, Context: "AlphaFn()", CallerName: "AlphaCaller", CallerFile: "main.go", CallerLine: 12},
		{SymbolName: "BetaFn", File: "main.go", Line: 5, Kind: trace.RefKindCall, Context: "BetaFn()", CallerName: "AlphaFn", CallerFile: "main.go", CallerLine: 5},
	}
	return syms, refs
}

func p2FillRPGGraph(g *rpg.Graph, category string, syms []trace.Symbol) {
	now := time.Now()
	catID := "p2-cat-" + category
	g.AddNode(&rpg.Node{ID: catID, Kind: rpg.KindCategory, Feature: category, UpdatedAt: now})
	seenFile := map[string]bool{}
	for _, s := range syms {
		if !seenFile[s.File] {
			seenFile[s.File] = true
			fid := rpg.MakeNodeID(rpg.KindFile, s.File)
			g.AddNode(&rpg.Node{ID: fid, Kind: rpg.KindFile, Path: s.File, UpdatedAt: now})
			g.AddEdge(&rpg.Edge{From: catID, To: fid, Type: rpg.EdgeFeatureParent, UpdatedAt: now})
		}
		sid := rpg.MakeNodeID(rpg.KindSymbol, s.File, s.Name)
		g.AddNode(&rpg.Node{ID: sid, Kind: rpg.KindSymbol, SymbolName: s.Name, Path: s.File, Language: s.Language, UpdatedAt: now})
		g.AddEdge(&rpg.Edge{From: rpg.MakeNodeID(rpg.KindFile, s.File), To: sid, Type: rpg.EdgeContains, UpdatedAt: now})
	}
}

func p2SeedLocalTraceProject(t *testing.T, root, category string, syms []trace.Symbol, refs []trace.Reference) {
	t.Helper()
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", root, err)
	}
	cfg := config.DefaultConfig()
	cfg.RPG.Enabled = true
	cfg.Store.Backend = "gob"
	if err := cfg.Save(root); err != nil {
		t.Fatalf("save config: %v", err)
	}
	ctx := context.Background()
	ss := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(root))
	if err := ss.SaveFileWithSignature(ctx, "main.go", "p2-hash", trace.NewRegexExtractor().Version(), syms, refs); err != nil {
		t.Fatalf("save symbols: %v", err)
	}
	if err := ss.Persist(ctx); err != nil {
		t.Fatalf("persist symbols: %v", err)
	}
	rs := rpg.NewGOBRPGStore(config.GetRPGIndexPath(root))
	p2FillRPGGraph(rs.GetGraph(), category, syms)
	if err := rs.Persist(ctx); err != nil {
		t.Fatalf("persist rpg: %v", err)
	}
	_ = rs.Close()
}

func p2SeedPGTraceProject(t *testing.T, dsn, ws, project, category string, syms []trace.Symbol, refs []trace.Reference) {
	t.Helper()
	t.Cleanup(func() { p2DeletePGWorkspaceRows(t, dsn, ws) })
	ctx := context.Background()
	ss, err := trace.NewPostgresSymbolStore(ctx, dsn, ws, project)
	if err != nil {
		t.Fatalf("pg symbol store: %v", err)
	}
	if err := ss.SaveFileWithSignature(ctx, "main.go", "p2-hash", trace.NewRegexExtractor().Version(), syms, refs); err != nil {
		t.Fatalf("save pg symbols: %v", err)
	}
	if err := ss.Persist(ctx); err != nil {
		t.Fatalf("persist pg symbols: %v", err)
	}
	if err := ss.Close(); err != nil {
		t.Fatalf("close pg symbols: %v", err)
	}

	rs, err := rpg.NewPostgresRPGStore(ctx, dsn, ws, project)
	if err != nil {
		t.Fatalf("pg rpg store: %v", err)
	}
	p2FillRPGGraph(rs.GetGraph(), category, syms)
	if err := rs.Persist(ctx); err != nil {
		t.Fatalf("persist pg rpg: %v", err)
	}
	if err := rs.Close(); err != nil {
		t.Fatalf("close pg rpg: %v", err)
	}
}

func p2SaveWorkspace(t *testing.T, name, backend, dsn string, projects []config.ProjectEntry) {
	t.Helper()
	wcfg := &config.WorkspaceConfig{
		Version: 1,
		Workspaces: map[string]config.Workspace{
			name: {
				Name:     name,
				Store:    config.StoreConfig{Backend: backend, Postgres: config.PostgresConfig{DSN: dsn}},
				Projects: projects,
			},
		},
	}
	if err := config.SaveWorkspaceConfig(wcfg); err != nil {
		t.Fatalf("save workspace config: %v", err)
	}
}

func p2RunTrace(t *testing.T, fn func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error), args map[string]any) trace.TraceResult {
	t.Helper()
	res, err := fn(context.Background(), toolReq("trace", args))
	if err != nil {
		t.Fatalf("handler error: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("trace returned tool error: %+v", res)
	}
	if len(res.Content) == 0 {
		t.Fatalf("trace returned no content")
	}
	tc, ok := res.Content[0].(mcp.TextContent)
	if !ok {
		t.Fatalf("unexpected content type %T", res.Content[0])
	}
	var tr trace.TraceResult
	if err := json.Unmarshal([]byte(tc.Text), &tr); err != nil {
		t.Fatalf("decode trace result: %v; text=%s", err, tc.Text)
	}
	return tr
}

func p2MustFeature(t *testing.T, sym *trace.Symbol, want, what string) {
	t.Helper()
	if sym == nil {
		t.Fatalf("%s: symbol is nil, want feature_path %q", what, want)
	}
	if sym.FeaturePath != want {
		t.Fatalf("%s: feature_path = %q, want %q (symbol %s in %s)", what, sym.FeaturePath, want, sym.Name, sym.File)
	}
}

func TestP2WorkspaceTraceFeaturePathUsesSymbolOwningProject(t *testing.T) {
	home := p2TraceHome(t)
	syms, refs := p2TraceFixtureData()
	alphaRoot := filepath.Join(home, "alpha")
	betaRoot := filepath.Join(home, "beta")
	projects := []config.ProjectEntry{{Name: "alpha", Path: alphaRoot}, {Name: "beta", Path: betaRoot}}
	p2SeedLocalTraceProject(t, alphaRoot, "alpha-auth", syms, refs)
	p2SeedLocalTraceProject(t, betaRoot, "beta-auth", syms, refs)

	// Serving host also has its own local project context, with a differently
	// named local RPG graph that happens to contain a same-path/same-name symbol.
	servingRoot := filepath.Join(home, "serving")
	p2SeedLocalTraceProject(t, servingRoot, "wrong-serving", syms, refs)

	p2SaveWorkspace(t, "p2ws", "gob", "", projects)

	for _, mode := range []struct {
		name string
		srv  *Server
	}{{"workspace-only", &Server{workspaceName: "p2ws"}}, {"workspace-with-unrelated-projectRoot", &Server{projectRoot: servingRoot, workspaceName: "p2ws"}}} {
		t.Run(mode.name, func(t *testing.T) {
			s := mode.srv
			tr := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn", "workspace": "p2ws"})
			p2MustFeature(t, tr.Symbol, "alpha-auth", "callers main symbol (first matching project alpha)")

			trB := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn", "workspace": "p2ws", "project": "beta"})
			p2MustFeature(t, trB.Symbol, "beta-auth", "callers main symbol with project=beta")
			if len(trB.Callers) == 0 {
				t.Fatalf("expected callers of AlphaFn in beta, got none")
			}
			p2MustFeature(t, &trB.Callers[0].Symbol, "beta-auth", "caller symbol")

			tcB := p2RunTrace(t, s.handleTraceCallees, map[string]any{"symbol": "AlphaFn", "workspace": "p2ws", "project": "beta"})
			p2MustFeature(t, tcB.Symbol, "beta-auth", "callees main symbol with project=beta")
			if len(tcB.Callees) == 0 {
				t.Fatalf("expected callees of AlphaFn in beta, got none")
			}
			p2MustFeature(t, &tcB.Callees[0].Symbol, "beta-auth", "callee symbol")

			tgB := p2RunTrace(t, s.handleTraceGraph, map[string]any{"symbol": "AlphaFn", "workspace": "p2ws", "project": "beta"})
			if tgB.Graph == nil {
				t.Fatalf("expected graph, got none")
			}
			p2MustFeature(t, symFromMap(tgB.Graph.Nodes, "AlphaFn"), "beta-auth", "graph node AlphaFn")
			p2MustFeature(t, symFromMap(tgB.Graph.Nodes, "BetaFn"), "beta-auth", "graph node BetaFn")

			// compact variant
			tcc := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn", "workspace": "p2ws", "project": "beta", "compact": true})
			p2MustFeature(t, tcc.Symbol, "beta-auth", "compact callers main symbol")
			if len(tcc.Callers) > 0 {
				p2MustFeature(t, &tcc.Callers[0].Symbol, "beta-auth", "compact caller symbol")
			}
		})
	}
}

func symFromMap(m map[string]trace.Symbol, name string) *trace.Symbol {
	v, ok := m[name]
	if !ok {
		return nil
	}
	return &v
}

func TestP2WorkspaceTraceFeaturePathFromPostgresRPG(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	home := p2TraceHome(t)
	syms, refs := p2TraceFixtureData()
	ws := "p2ws_pg_" + string(rune('a'+time.Now().Nanosecond()%26)) + "_" + time.Now().Format("150405")
	p2SeedPGTraceProject(t, dsn, ws, "alpha", "alpha-auth", syms, refs)
	p2SeedPGTraceProject(t, dsn, ws, "beta", "beta-auth", syms, refs)

	projects := []config.ProjectEntry{
		{Name: "alpha", Path: filepath.Join(home, "builder-only-alpha")},
		{Name: "beta", Path: filepath.Join(home, "builder-only-beta")},
	}
	p2SaveWorkspace(t, ws, "postgres", dsn, projects)

	// Serving host's cwd is an unrelated project whose local rpg.gob has its own graph.
	servingRoot := filepath.Join(home, "serving-pg")
	p2SeedLocalTraceProject(t, servingRoot, "wrong-serving", syms, refs)

	for _, tc := range []struct {
		name string
		root string
	}{{"projectRoot-empty", ""}, {"projectRoot-is-unrelated-local-dir", servingRoot}} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Server{projectRoot: tc.root, workspaceName: ws}
			tr := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn", "workspace": ws})
			p2MustFeature(t, tr.Symbol, "alpha-auth", "PG workspace callers main symbol")

			trB := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn", "workspace": ws, "project": "beta"})
			p2MustFeature(t, trB.Symbol, "beta-auth", "PG workspace callers main symbol project=beta")
			if len(trB.Callers) > 0 {
				p2MustFeature(t, &trB.Callers[0].Symbol, "beta-auth", "PG workspace caller symbol")
			}

			tcB := p2RunTrace(t, s.handleTraceCallees, map[string]any{"symbol": "AlphaFn", "workspace": ws, "project": "beta"})
			p2MustFeature(t, tcB.Symbol, "beta-auth", "PG workspace callees main symbol")
			if len(tcB.Callees) > 0 {
				p2MustFeature(t, &tcB.Callees[0].Symbol, "beta-auth", "PG workspace callee symbol")
			}

			tgB := p2RunTrace(t, s.handleTraceGraph, map[string]any{"symbol": "AlphaFn", "workspace": ws, "project": "beta"})
			if tgB.Graph == nil {
				t.Fatalf("expected graph")
			}
			p2MustFeature(t, symFromMap(tgB.Graph.Nodes, "AlphaFn"), "beta-auth", "PG workspace graph node AlphaFn")
			p2MustFeature(t, symFromMap(tgB.Graph.Nodes, "BetaFn"), "beta-auth", "PG workspace graph node BetaFn")

			tcc := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn", "workspace": ws, "project": "beta", "compact": true})
			p2MustFeature(t, tcc.Symbol, "beta-auth", "PG workspace compact callers main symbol")
		})
	}
}

// Protection: symbols without an RPG node must return an empty feature_path without failing.
func TestP2WorkspaceTraceSymbolMissingFromRPGKeepsTraceWorking(t *testing.T) {
	home := p2TraceHome(t)
	syms, refs := p2TraceFixtureData()
	alphaRoot := filepath.Join(home, "alpha")
	betaRoot := filepath.Join(home, "beta")
	p2SeedLocalTraceProject(t, alphaRoot, "alpha-auth", syms, refs)
	// beta: RPG graph only contains AlphaFn/AlphaCaller, but symbol index also has GammaFn.
	p2SeedLocalTraceProject(t, betaRoot, "beta-auth", syms, refs)
	betaOnlySyms := append([]trace.Symbol{}, syms...)
	betaOnlySyms = append(betaOnlySyms, trace.Symbol{Name: "GammaFn", Kind: trace.KindFunction, File: "other.go", Line: 1, Language: "go"})
	betaRefs := []trace.Reference{{SymbolName: "BetaFn", File: "main.go", Line: 5, Kind: trace.RefKindCall, Context: "GammaFn()", CallerName: "GammaFn", CallerFile: "other.go", CallerLine: 2}}
	p2SeedLocalTraceProject(t, betaRoot, "beta-auth", betaOnlySyms, betaRefs)
	// Rewrite beta's RPG graph with only the original syms (GammaFn absent from RPG).
	cfg, err := config.Load(betaRoot)
	if err != nil || !cfg.RPG.Enabled {
		t.Fatalf("beta config RPG not enabled: %v", err)
	}
	rs := rpg.NewGOBRPGStore(config.GetRPGIndexPath(betaRoot))
	p2FillRPGGraph(rs.GetGraph(), "beta-auth", syms)
	if err := rs.Persist(context.Background()); err != nil {
		t.Fatalf("rewrite beta rpg: %v", err)
	}
	_ = rs.Close()

	p2SaveWorkspace(t, "p2ws", "gob", "", []config.ProjectEntry{{Name: "alpha", Path: alphaRoot}, {Name: "beta", Path: betaRoot}})
	s := &Server{workspaceName: "p2ws"}
	res, err := s.handleTraceCallers(context.Background(), toolReq("grepai_trace_callers", map[string]any{"symbol": "GammaFn", "workspace": "p2ws", "project": "beta"}))
	if err != nil || res.IsError {
		t.Fatalf("trace must succeed even when symbol missing from RPG: err=%v res=%+v", err, res)
	}
	tc := res.Content[0].(mcp.TextContent)
	var tr trace.TraceResult
	if err := json.Unmarshal([]byte(tc.Text), &tr); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if tr.Symbol == nil || tr.Symbol.Name != "GammaFn" {
		t.Fatalf("expected GammaFn symbol, got %+v", tr.Symbol)
	}
	if tr.Symbol.FeaturePath != "" {
		t.Fatalf("feature_path must be empty when symbol not in RPG, got %q", tr.Symbol.FeaturePath)
	}
}

// Protection: unreadable/corrupt RPG store must not break trace (best-effort enrichment).
func TestP2WorkspaceTraceSurvivesCorruptRPGStore(t *testing.T) {
	home := p2TraceHome(t)
	syms, refs := p2TraceFixtureData()
	betaRoot := filepath.Join(home, "beta")
	p2SeedLocalTraceProject(t, betaRoot, "beta-auth", syms, refs)
	if err := os.WriteFile(config.GetRPGIndexPath(betaRoot), []byte("not-a-gob-index"), 0o644); err != nil {
		t.Fatalf("corrupt rpg.gob: %v", err)
	}
	p2SaveWorkspace(t, "p2ws", "gob", "", []config.ProjectEntry{{Name: "beta", Path: betaRoot}})
	s := &Server{workspaceName: "p2ws"}
	res, err := s.handleTraceCallers(context.Background(), toolReq("grepai_trace_callers", map[string]any{"symbol": "AlphaFn", "workspace": "p2ws", "project": "beta"}))
	if err != nil || res.IsError {
		t.Fatalf("trace must succeed when RPG store is unreadable: err=%v res=%+v", err, res)
	}
	var tr trace.TraceResult
	tc := res.Content[0].(mcp.TextContent)
	if uErr := json.Unmarshal([]byte(tc.Text), &tr); uErr != nil {
		t.Fatalf("decode: %v", uErr)
	}
	if tr.Symbol == nil || tr.Symbol.Name != "AlphaFn" {
		t.Fatalf("expected AlphaFn symbol, got %+v", tr.Symbol)
	}
	if tr.Symbol.FeaturePath != "" {
		t.Fatalf("feature_path must be empty on corrupt RPG store, got %q", tr.Symbol.FeaturePath)
	}
}

func p2BackdateMTime(t *testing.T, path string) time.Time {
	t.Helper()
	old := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatalf("Chtimes(%s): %v", path, err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	return st.ModTime()
}

func assertFileUnchanged(t *testing.T, path string, wantTime time.Time, before []byte) {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat after trace: %v", err)
	}
	if !st.ModTime().Equal(wantTime) {
		t.Fatalf("read-only trace rewrote %s: mtime changed from %v to %v", path, wantTime, st.ModTime())
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after trace: %v", err)
	}
	if string(before) != string(after) {
		t.Fatalf("read-only trace changed contents of %s", path)
	}
}

func TestP2SingleProjectTraceDoesNotRewriteRPGIndex(t *testing.T) {
	home := p2TraceHome(t)
	root := filepath.Join(home, "single")
	syms, refs := p2TraceFixtureData()
	p2SeedLocalTraceProject(t, root, "alpha-auth", syms, refs)

	rpgPath := config.GetRPGIndexPath(root)
	beforeBytes, err := os.ReadFile(rpgPath)
	if err != nil {
		t.Fatal(err)
	}
	wantTime := p2BackdateMTime(t, rpgPath)

	s := &Server{projectRoot: root}
	tr := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn"})
	p2MustFeature(t, tr.Symbol, "alpha-auth", "precondition: local trace enrichment must actually run")
	assertFileUnchanged(t, rpgPath, wantTime, beforeBytes)
}

func TestP2SingleProjectTraceDoesNotRewriteSymbolIndex(t *testing.T) {
	home := p2TraceHome(t)
	root := filepath.Join(home, "single")
	syms, refs := p2TraceFixtureData()
	p2SeedLocalTraceProject(t, root, "alpha-auth", syms, refs)

	symPath := config.GetSymbolIndexPath(root)
	beforeBytes, err := os.ReadFile(symPath)
	if err != nil {
		t.Fatal(err)
	}
	wantTime := p2BackdateMTime(t, symPath)

	s := &Server{projectRoot: root}
	tr := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn"})
	if tr.Symbol == nil || tr.Symbol.Name != "AlphaFn" {
		t.Fatalf("precondition: trace must find AlphaFn, got %+v", tr.Symbol)
	}
	if len(tr.Callers) == 0 {
		t.Fatalf("precondition: trace must return callers")
	}
	assertFileUnchanged(t, symPath, wantTime, beforeBytes)
}

func TestP2WorkspaceTraceDoesNotRewriteAnyLocalGOBIndex(t *testing.T) {
	home := p2TraceHome(t)
	syms, refs := p2TraceFixtureData()
	alphaRoot := filepath.Join(home, "alpha")
	servingRoot := filepath.Join(home, "serving")
	p2SeedLocalTraceProject(t, alphaRoot, "alpha-auth", syms, refs)
	p2SeedLocalTraceProject(t, servingRoot, "alpha-auth", syms, refs)

	p2SaveWorkspace(t, "p2ws", "gob", "", []config.ProjectEntry{{Name: "alpha", Path: alphaRoot}})

	paths := []string{
		config.GetRPGIndexPath(servingRoot),
		config.GetSymbolIndexPath(servingRoot),
		config.GetRPGIndexPath(alphaRoot),
		config.GetSymbolIndexPath(alphaRoot),
	}
	wantTimes := map[string]time.Time{}
	contents := map[string][]byte{}
	for _, p := range paths {
		wantTimes[p] = p2BackdateMTime(t, p)
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		contents[p] = b
	}

	s := &Server{projectRoot: servingRoot, workspaceName: "p2ws"}
	_ = p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn", "workspace": "p2ws"})
	_ = p2RunTrace(t, s.handleTraceCallees, map[string]any{"symbol": "AlphaFn", "workspace": "p2ws"})
	_ = p2RunTrace(t, s.handleTraceGraph, map[string]any{"symbol": "AlphaFn", "workspace": "p2ws"})

	for _, p := range paths {
		assertFileUnchanged(t, p, wantTimes[p], contents[p])
	}
}

// A read-only trace must not create index files that did not exist before the
// query (the serving host has no local RPG index; the graph lives elsewhere).
func TestP2SingleProjectTraceCreatesNoRPGFilesWhenIndexMissing(t *testing.T) {
	home := p2TraceHome(t)
	root := filepath.Join(home, "no-rpg")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	cfg := config.DefaultConfig()
	cfg.RPG.Enabled = true
	cfg.Store.Backend = "gob"
	if err := cfg.Save(root); err != nil {
		t.Fatalf("save config: %v", err)
	}
	syms, refs := p2TraceFixtureData()
	ss := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(root))
	ctx := context.Background()
	if err := ss.SaveFileWithSignature(ctx, "main.go", "p2-hash", trace.NewRegexExtractor().Version(), syms, refs); err != nil {
		t.Fatalf("save symbols: %v", err)
	}
	if err := ss.Persist(ctx); err != nil {
		t.Fatalf("persist symbols: %v", err)
	}
	_ = ss.Close()

	rpgPath := config.GetRPGIndexPath(root)
	if _, err := os.Stat(rpgPath); !os.IsNotExist(err) {
		t.Fatalf("precondition: %s must not exist before the query", rpgPath)
	}

	s := &Server{projectRoot: root}
	tr := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn"})
	if tr.Symbol == nil || tr.Symbol.Name != "AlphaFn" {
		t.Fatalf("precondition: trace must find AlphaFn, got %+v", tr.Symbol)
	}

	entries, err := os.ReadDir(filepath.Dir(rpgPath))
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	for _, e := range entries {
		if name := e.Name(); name == "rpg.gob" || name == "rpg.gob.lock" || len(name) > 8 && name[:8] == "rpg.gob" {
			info, _ := e.Info()
			t.Fatalf("read-only trace created %s (%d bytes); an unrelated local index file must never appear because of a query", name, info.Size())
		}
	}
}

// p2DeletePGWorkspaceRows removes the scratch workspace rows this test wrote to
// the shared Postgres test database (idempotent; safe to register per project).
func p2DeletePGWorkspaceRows(t *testing.T, dsn, ws string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Logf("cleanup connect: %v", err)
		return
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `DELETE FROM grepai_workspace_indexes WHERE workspace = $1`, ws); err != nil {
		t.Logf("cleanup delete workspace %s: %v", ws, err)
	}
}
