package mcp

import (
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	mcp "github.com/mark3labs/mcp-go/mcp"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/rpg"
	"github.com/yoanbernabeu/grepai/trace"
)

func symByName(infos []trace.CallerInfo, name string) *trace.Symbol {
	for i := range infos {
		if infos[i].Symbol.Name == name {
			return &infos[i].Symbol
		}
	}
	return nil
}

func calleeByName(infos []trace.CalleeInfo, name string) *trace.Symbol {
	for i := range infos {
		if infos[i].Symbol.Name == name {
			return &infos[i].Symbol
		}
	}
	return nil
}

func p2SeedCrossProjectWorkspace(t *testing.T, order []string) string {
	t.Helper()
	home := p2TraceHome(t)
	ctx := context.Background()

	alphaSyms := []trace.Symbol{
		{Name: "AlphaFn", Kind: trace.KindFunction, File: "main.go", Line: 3, Language: "go"},
		{Name: "AlphaOnly", Kind: trace.KindFunction, File: "main.go", Line: 6, Language: "go"},
		{Name: "AlphaOnlyCaller", Kind: trace.KindFunction, File: "main.go", Line: 9, Language: "go"},
	}
	// Beta shares File "main.go" and symbol names AlphaFn / AlphaOnly with alpha.
	betaSyms := []trace.Symbol{
		{Name: "BetaOnly", Kind: trace.KindFunction, File: "main.go", Line: 5, Language: "go"},
		{Name: "AlphaFn", Kind: trace.KindFunction, File: "main.go", Line: 12, Language: "go"},
		{Name: "AlphaOnly", Kind: trace.KindFunction, File: "main.go", Line: 15, Language: "go"},
		{Name: "BetaOnlyCaller", Kind: trace.KindFunction, File: "main.go", Line: 18, Language: "go"},
		{Name: "OnlyInBetaCallee", Kind: trace.KindFunction, File: "main.go", Line: 21, Language: "go"},
	}
	alphaRefs := []trace.Reference{
		{SymbolName: "AlphaFn", File: "main.go", Line: 4, Kind: trace.RefKindCall, CallerName: "AlphaOnlyCaller", CallerFile: "main.go", CallerLine: 10},
		{SymbolName: "AlphaFn", File: "main.go", Line: 5, Kind: trace.RefKindCall, CallerName: "BetaOnlyCaller", CallerFile: "main.go", CallerLine: 19},
		{SymbolName: "AlphaOnly", File: "main.go", Line: 7, Kind: trace.RefKindCall, CallerName: "AlphaFn", CallerFile: "main.go", CallerLine: 4},
		{SymbolName: "OnlyInBetaCallee", File: "main.go", Line: 8, Kind: trace.RefKindCall, CallerName: "AlphaFn", CallerFile: "main.go", CallerLine: 5},
	}
	betaRefs := []trace.Reference{
		{SymbolName: "BetaOnly", File: "main.go", Line: 6, Kind: trace.RefKindCall, CallerName: "BetaOnlyCaller", CallerFile: "main.go", CallerLine: 19},
	}
	alphaRPGSyms := []trace.Symbol{
		{Name: "AlphaFn", File: "main.go"}, {Name: "AlphaOnly", File: "main.go"}, {Name: "AlphaOnlyCaller", File: "main.go"},
	}
	betaRPGSyms := []trace.Symbol{
		{Name: "BetaOnly", File: "main.go"}, {Name: "AlphaFn", File: "main.go"},
		{Name: "AlphaOnly", File: "main.go"}, {Name: "BetaOnlyCaller", File: "main.go"}, {Name: "OnlyInBetaCallee", File: "main.go"},
	}

	projectsByName := map[string]config.ProjectEntry{}
	for _, spec := range []struct {
		name, cat, root string
		syms            []trace.Symbol
		refs            []trace.Reference
		rpgSyms         []trace.Symbol
	}{
		{"alpha", "alpha-cat", filepath.Join(home, "alpha"), alphaSyms, alphaRefs, alphaRPGSyms},
		{"beta", "beta-cat", filepath.Join(home, "beta"), betaSyms, betaRefs, betaRPGSyms},
	} {
		p2SeedLocalTraceProject(t, spec.root, spec.cat, spec.syms, spec.refs)
		// Overwrite the local RPG graph so it contains exactly rpgSyms under spec.cat.
		r := rpg.NewGOBRPGStore(config.GetRPGIndexPath(spec.root))
		p2FillRPGGraph(r.GetGraph(), spec.cat, spec.rpgSyms)
		if err := r.Persist(ctx); err != nil {
			t.Fatal(err)
		}
		_ = r.Close()
		projectsByName[spec.name] = config.ProjectEntry{Name: spec.name, Path: spec.root}
	}

	ordered := make([]config.ProjectEntry, 0, len(order))
	for _, n := range order {
		ordered = append(ordered, projectsByName[n])
	}
	p2SaveWorkspace(t, "p2cross", "gob", "", ordered)
	return "p2cross"
}

func TestP2CrossProjectOwnersExactCallersAndCallees(t *testing.T) {
	for _, order := range [][]string{{"alpha", "beta"}, {"beta", "alpha"}} {
		ws := p2SeedCrossProjectWorkspace(t, order)
		s := &Server{workspaceName: ws}

		// Query AlphaFn exists in both projects: first store wins for firstSymbol,
		// and its caller list must carry each caller's OWN store's feature_path.
		for _, compact := range []bool{false, true} {
			tr := p2RunTrace(t, s.handleTraceCallers, map[string]any{"symbol": "AlphaFn", "workspace": ws, "compact": compact})
			wantMain := "alpha-cat"
			if order[0] == "beta" {
				wantMain = "beta-cat"
			}
			p2MustFeature(t, tr.Symbol, wantMain, "AlphaFn main symbol order="+order[0])

			aCaller := symByName(tr.Callers, "AlphaOnlyCaller")
			p2MustFeature(t, aCaller, "alpha-cat", "AlphaOnlyCaller caller")
			bCaller := symByName(tr.Callers, "BetaOnlyCaller")
			p2MustFeature(t, bCaller, "beta-cat", "BetaOnlyCaller caller (defined only in beta)")
		}

		// Callees of AlphaFn: AlphaOnly is defined in main.go in BOTH projects, so
		// trace's own inner lookup resolves it from the first store that has it;
		// its feature_path must belong to that same store. OnlyInBetaCallee is
		// defined only in beta and must come from beta in both orders.
		for _, compact := range []bool{false, true} {
			tc := p2RunTrace(t, s.handleTraceCallees, map[string]any{"symbol": "AlphaFn", "workspace": ws, "compact": compact})
			wantMain := "alpha-cat"
			if order[0] == "beta" {
				wantMain = "beta-cat"
			}
			p2MustFeature(t, tc.Symbol, wantMain, "AlphaFn callees main symbol")
			p2MustFeature(t, calleeByName(tc.Callees, "AlphaOnly"), wantMain, "AlphaOnly callee resolved by first store owning its definition")
			p2MustFeature(t, calleeByName(tc.Callees, "OnlyInBetaCallee"), "beta-cat", "OnlyInBetaCallee callee resolved in beta")
		}
	}
}

func TestP2CrossProjectOwnersExactTraceGraph(t *testing.T) {
	ws := p2SeedCrossProjectWorkspace(t, []string{"alpha", "beta"})
	s := &Server{workspaceName: ws}

	tg := p2RunTrace(t, s.handleTraceGraph, map[string]any{"symbol": "AlphaFn", "workspace": ws, "depth": 2})
	if tg.Graph == nil || len(tg.Graph.Nodes) < 3 {
		t.Fatalf("expected merged graph with >=3 nodes, got %+v", tg.Graph)
	}
	// Nodes that exist in alpha's graph belong to alpha (they are also in beta's
	// graph under beta-cat, so a wrong owner would surface immediately).
	if _, ok := tg.Graph.Nodes["AlphaFn"]; !ok {
		t.Fatalf("graph must contain AlphaFn")
	}
	for name := range tg.Graph.Nodes {
		node := tg.Graph.Nodes[name]
		switch name {
		case "AlphaFn", "AlphaOnly", "AlphaOnlyCaller":
			p2MustFeature(t, &node, "alpha-cat", "graph node "+name)
		case "BetaOnly", "OnlyInBetaCallee", "BetaOnlyCaller":
			p2MustFeature(t, &node, "beta-cat", "graph node "+name)
		default:
			t.Fatalf("unexpected graph node %q (file %s)", node.Name, node.File)
		}
	}

	// With limit truncation, surviving nodes keep the right feature_path.
	tgLim := p2RunTrace(t, s.handleTraceGraph, map[string]any{"symbol": "AlphaFn", "workspace": ws, "depth": 2, "limit": 2})
	if tgLim.Graph == nil || len(tgLim.Graph.Nodes) == 0 || len(tgLim.Graph.Nodes) > 2 {
		t.Fatalf("limit=2 must keep 1..2 nodes, got %d", len(tgLim.Graph.Nodes))
	}
	for name := range tgLim.Graph.Nodes {
		node := tgLim.Graph.Nodes[name]
		switch name {
		case "AlphaFn", "AlphaOnly", "AlphaOnlyCaller":
			p2MustFeature(t, &node, "alpha-cat", "truncated graph node "+name)
		case "BetaOnly", "OnlyInBetaCallee", "BetaOnlyCaller":
			p2MustFeature(t, &node, "beta-cat", "truncated graph node "+name)
		default:
			t.Fatalf("unexpected truncated graph node %q", name)
		}
	}
}

func TestP2EnrichTraceDegradedAndUnknownOwners(t *testing.T) {
	home := p2TraceHome(t)
	syms, refs := p2TraceFixtureData()

	// (1) projectRoot == "" with plain non-workspace stores: no enrichment, no panic.
	root := filepath.Join(home, "plain")
	p2SeedLocalTraceProject(t, root, "alpha-auth", syms, refs)
	plainStore := trace.NewReadOnlyGOBSymbolStore(config.GetSymbolIndexPath(root))
	if err := plainStore.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	s := &Server{projectRoot: ""}
	sym := trace.Symbol{Name: "AlphaFn", File: "main.go"}
	s.enrichTraceSymbols(context.Background(), []trace.SymbolStore{plainStore}, []int{0}, []*trace.Symbol{&sym})
	if sym.FeaturePath != "" {
		t.Fatalf("empty projectRoot must not enrich from elsewhere, got %q", sym.FeaturePath)
	}

	// (2) mismatched slice lengths, out-of-range and unknown owners: no panic, untouched.
	s.enrichTraceSymbols(context.Background(), []trace.SymbolStore{plainStore}, []int{0}, []*trace.Symbol{&sym, &sym})
	s.enrichTraceSymbols(context.Background(), []trace.SymbolStore{plainStore}, []int{5}, []*trace.Symbol{&sym})
	s.enrichTraceSymbols(context.Background(), []trace.SymbolStore{plainStore}, []int{traceOwnerUnknown}, []*trace.Symbol{&sym})
	s.enrichTraceSymbols(context.Background(), []trace.SymbolStore{plainStore}, []int{0}, []*trace.Symbol{nil})
	s.enrichTraceSymbols(context.Background(), nil, []int{0}, []*trace.Symbol{&sym})
	if s.loadTraceRPG(context.Background(), []trace.SymbolStore{plainStore}, 42) != nil {
		t.Fatalf("out-of-range store index must return nil")
	}
	if sym.FeaturePath != "" {
		t.Fatalf("unknown/invalid owners must not enrich, got %q", sym.FeaturePath)
	}

	// (3) outdated RPG version: best-effort, trace still returns, feature_path empty.
	outRoot := filepath.Join(home, "outdated")
	p2SeedLocalTraceProject(t, outRoot, "alpha-auth", syms, refs)
	type compatRPGData struct {
		Version int
		Nodes   map[string]*rpg.Node
		Edges   []*rpg.Edge
	}
	f, err := os.Create(config.GetRPGIndexPath(outRoot))
	if err != nil {
		t.Fatal(err)
	}
	if err := gob.NewEncoder(f).Encode(compatRPGData{Version: rpg.CurrentRPGIndexVersion - 1, Nodes: map[string]*rpg.Node{}}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	p2SaveWorkspace(t, "p2outdated", "gob", "", []config.ProjectEntry{{Name: "out", Path: outRoot}})
	sOut := &Server{workspaceName: "p2outdated"}
	res, err := sOut.handleTraceCallers(context.Background(), toolReq("grepai_trace_callers", map[string]any{"symbol": "AlphaFn", "workspace": "p2outdated", "project": "out"}))
	if err != nil || res.IsError {
		t.Fatalf("trace must succeed with outdated RPG: err=%v isErr=%v", err, res != nil && res.IsError)
	}
	tc := res.Content[0].(mcp.TextContent)
	var tr trace.TraceResult
	if uErr := json.Unmarshal([]byte(tc.Text), &tr); uErr != nil {
		t.Fatal(uErr)
	}
	p2MustFeature(t, tr.Symbol, "", "outdated RPG keeps feature_path empty")
}

type p2ErrSymbolStore struct {
	trace.SymbolStore
	err error
}

func (s *p2ErrSymbolStore) LookupSymbol(ctx context.Context, name string) ([]trace.Symbol, error) {
	return nil, s.err
}

func TestResolveTraceRefSymbolOwnershipAndFallback(t *testing.T) {
	s0 := trace.NewGOBSymbolStore(filepath.Join(t.TempDir(), "s0.gob"))
	s1 := trace.NewGOBSymbolStore(filepath.Join(t.TempDir(), "s1.gob"))
	ctx := context.Background()
	if err := s0.SaveFile(ctx, "main.go", []trace.Symbol{
		{Name: "Shared", Kind: trace.KindFunction, File: "main.go", Line: 10},
	}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s1.SaveFile(ctx, "main.go", []trace.Symbol{
		{Name: "Shared", Kind: trace.KindFunction, File: "main.go", Line: 20},
		{Name: "OnlyInOne", Kind: trace.KindFunction, File: "main.go", Line: 5},
	}, nil); err != nil {
		t.Fatal(err)
	}

	stores := []trace.SymbolStore{s0, s1}
	sym, owner := resolveTraceRefSymbol(ctx, stores, "Shared", "main.go", "caller", trace.Symbol{Name: "fallback"})
	if owner != 0 || sym.Line != 10 {
		t.Fatalf("Shared must resolve in store 0 (line 10), got owner=%d line=%d", owner, sym.Line)
	}

	sym, owner = resolveTraceRefSymbol(ctx, stores, "OnlyInOne", "main.go", "callee", trace.Symbol{Name: "fallback"})
	if owner != 1 || sym.Name != "OnlyInOne" {
		t.Fatalf("OnlyInOne must resolve in store 1, got owner=%d sym=%+v", owner, sym)
	}

	fallback := trace.Symbol{Name: "Missing", File: "other.go", Line: 99}
	sym, owner = resolveTraceRefSymbol(ctx, stores, "Missing", "main.go", "caller", fallback)
	if owner != traceOwnerUnknown || sym.Name != fallback.Name || sym.File != fallback.File || sym.Line != fallback.Line {
		t.Fatalf("missing symbol must use fallback with owner %d, got owner=%d sym=%+v", traceOwnerUnknown, owner, sym)
	}

	errStores := []trace.SymbolStore{&p2ErrSymbolStore{SymbolStore: s0, err: errors.New("p2 lookup failure")}, s1}
	sym, owner = resolveTraceRefSymbol(ctx, errStores, "OnlyInOne", "main.go", "callee", fallback)
	if owner != 1 || sym.Name != "OnlyInOne" {
		t.Fatalf("store error must not stop lookup in remaining stores: owner=%d sym=%+v", owner, sym)
	}

	sym, owner = resolveTraceRefSymbol(ctx, errStores, "Nope", "main.go", "caller", fallback)
	if owner != traceOwnerUnknown || sym.Name != fallback.Name || sym.Line != fallback.Line {
		t.Fatalf("expected fallback after store error, got owner=%d sym=%+v", owner, sym)
	}
}

func p2WantToolError(t *testing.T, res *mcp.CallToolResult, err error, substr string) {
	t.Helper()
	if err != nil {
		t.Fatalf("handler returned unexpected go error: %v", err)
	}
	if res == nil || !res.IsError || len(res.Content) == 0 {
		t.Fatalf("expected tool error containing %q, got %+v", substr, res)
	}
	tc, ok := res.Content[0].(mcp.TextContent)
	if !ok {
		t.Fatalf("expected TextContent, got %T", res.Content[0])
	}
	if !strings.Contains(tc.Text, substr) {
		t.Fatalf("error text %q does not contain %q", tc.Text, substr)
	}
}

func TestCloseLoadedRPGNonNilClosesStore(t *testing.T) {
	gs := rpg.NewGOBRPGStore(filepath.Join(t.TempDir(), "rpg.gob"))
	closeLoadedRPG(gs)
	closeLoadedRPG(nil)
}

func TestHandleTraceCalleesAndGraphEdgePaths(t *testing.T) {
	ctx := context.Background()
	p2TraceHome(t)

	sPlain := &Server{}
	res, err := sPlain.handleTraceCallees(ctx, toolReq("grepai_trace_callees", map[string]any{}))
	p2WantToolError(t, res, err, "symbol parameter is required")

	res, err = sPlain.handleTraceCallees(ctx, toolReq("grepai_trace_callees", map[string]any{"symbol": "F", "format": "yaml"}))
	p2WantToolError(t, res, err, "format must be 'json' or 'toon'")

	res, err = sPlain.handleTraceCallees(ctx, toolReq("grepai_trace_callees", map[string]any{"symbol": "F", "workspace": "p2_no_such_ws_9f31"}))
	p2WantToolError(t, res, err, "failed to load workspace symbol stores")

	res, err = sPlain.handleTraceCallees(ctx, toolReq("grepai_trace_callees", map[string]any{"symbol": "F"}))
	p2WantToolError(t, res, err, "trace requires a project context")

	sEmptyRoot := &Server{projectRoot: t.TempDir()}
	res, err = sEmptyRoot.handleTraceCallees(ctx, toolReq("grepai_trace_callees", map[string]any{"symbol": "F"}))
	p2WantToolError(t, res, err, "symbol index is empty")

	badRoot := t.TempDir()
	badGOB := config.GetSymbolIndexPath(badRoot)
	if err := os.MkdirAll(filepath.Dir(badGOB), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(badGOB, []byte("corrupt gob payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	sBadRoot := &Server{projectRoot: badRoot}
	res, err = sBadRoot.handleTraceCallees(ctx, toolReq("grepai_trace_callees", map[string]any{"symbol": "F"}))
	p2WantToolError(t, res, err, "failed to load symbol index")

	syms := []trace.Symbol{{Name: "AlphaFn", Kind: trace.KindFunction, File: "main.go", Line: 3, Language: "go"}}
	refs := []trace.Reference{{SymbolName: "BetaFn", CallerName: "AlphaFn", File: "main.go", Line: 4, Kind: trace.RefKindCall}}
	seedRoot := filepath.Join(t.TempDir(), "seed")
	p2SeedLocalTraceProject(t, seedRoot, "alpha-auth", syms, refs)
	sSeeded := &Server{projectRoot: seedRoot}
	res, err = sSeeded.handleTraceCallees(ctx, toolReq("grepai_trace_callees", map[string]any{"symbol": "NoSuchSymbolP2"}))
	if err != nil || res == nil || res.IsError {
		t.Fatalf("miss symbol should return empty result without tool error: err=%v res=%+v", err, res)
	}

	res, err = sPlain.handleTraceGraph(ctx, toolReq("grepai_trace_graph", map[string]any{}))
	p2WantToolError(t, res, err, "symbol parameter is required")

	res, err = sPlain.handleTraceGraph(ctx, toolReq("grepai_trace_graph", map[string]any{"symbol": "F", "format": "xml"}))
	p2WantToolError(t, res, err, "format must be 'json' or 'toon'")

	res, err = sPlain.handleTraceGraph(ctx, toolReq("grepai_trace_graph", map[string]any{"symbol": "F"}))
	p2WantToolError(t, res, err, "trace requires a project context")

	res, err = sEmptyRoot.handleTraceGraph(ctx, toolReq("grepai_trace_graph", map[string]any{"symbol": "F"}))
	p2WantToolError(t, res, err, "symbol index is empty")
}

type p2ScopedEmptyWS struct {
	trace.SymbolStore
}

func (s *p2ScopedEmptyWS) WorkspaceName() string { return "" }
func (s *p2ScopedEmptyWS) ProjectName() string   { return "alpha" }

// A workspace-scoped store must never fall back to the server's projectRoot for
// RPG enrichment, even when its workspace name is unusable; a plain store still
// loads the project graph.
func TestLoadTraceRPGWorkspaceScopeNeverUsesProjectRoot(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	root := filepath.Join(t.TempDir(), "srv")
	syms := []trace.Symbol{{Name: "SrvFn", Kind: trace.KindFunction, File: "main.go", Line: 1, Language: "go"}}
	p2SeedLocalTraceProject(t, root, "srv-cat", syms, nil)
	s := &Server{projectRoot: root}
	ctx := context.Background()

	scoped := &p2ScopedEmptyWS{SymbolStore: trace.NewGOBSymbolStore(filepath.Join(t.TempDir(), "scoped.gob"))}
	if got := s.loadTraceRPG(ctx, []trace.SymbolStore{scoped}, 0); got != nil {
		_ = got.store.Close()
		t.Fatalf("workspace-scoped store must not enrich from projectRoot")
	}

	plain := trace.NewReadOnlyGOBSymbolStore(config.GetSymbolIndexPath(root))
	got := s.loadTraceRPG(ctx, []trace.SymbolStore{plain}, 0)
	if got == nil {
		t.Fatalf("plain store must load the projectRoot RPG graph")
	}
	_ = got.store.Close()
}
