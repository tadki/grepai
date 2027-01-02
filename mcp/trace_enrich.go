package mcp

import (
	"context"
	"log"
	"sort"

	"github.com/yoanbernabeu/grepai/rpg"
	"github.com/yoanbernabeu/grepai/trace"
)

// traceOwnerUnknown marks a symbol whose originating store is unknown; it is
// left untouched instead of being enriched from a guessed project.
const traceOwnerUnknown = -1

// traceRPG is one loaded RPG graph together with the store that owns it.
type traceRPG struct {
	store rpg.RPGStore
	graph *rpg.Graph
	qe    *rpg.QueryEngine
}

// enrichTraceSymbols fills sym.FeaturePath from the RPG graph of the project
// that owns the symbol. owners[i] is the index in stores that resolved
// syms[i], or traceOwnerUnknown. owners and syms must be parallel slices of
// the same length. One graph is loaded per owning store per call — never per
// symbol — and every loaded store is closed when the call returns.
//
// Enrichment is best-effort: a project without a loadable RPG graph is
// skipped with one warning line and the symbols keep their empty feature path.
func (s *Server) enrichTraceSymbols(ctx context.Context, stores []trace.SymbolStore, owners []int, syms []*trace.Symbol) {
	if len(owners) != len(syms) {
		return
	}
	loaded := make(map[int]*traceRPG)
	defer func() {
		for _, r := range loaded {
			if r != nil {
				_ = r.store.Close()
			}
		}
	}()
	for i, sym := range syms {
		if sym == nil || sym.File == "" || owners[i] == traceOwnerUnknown {
			continue
		}
		owner := owners[i]
		graph, alreadyTried := loaded[owner]
		if !alreadyTried {
			graph = s.loadTraceRPG(ctx, stores, owner)
			loaded[owner] = graph
		}
		if graph != nil {
			setTraceFeaturePath(ctx, graph, sym)
		}
	}
}

// loadTraceRPG loads the RPG graph for the project behind stores[idx], or
// returns nil when none can be served. A workspace-scoped store goes through
// the shared workspace loader; a plain store belongs to the server's single
// project root and needs one.
func (s *Server) loadTraceRPG(ctx context.Context, stores []trace.SymbolStore, idx int) *traceRPG {
	if idx < 0 || idx >= len(stores) {
		return nil
	}
	if scope, ok := stores[idx].(trace.WorkspaceScope); ok {
		return loadWorkspaceTraceRPG(ctx, scope)
	}
	if s.projectRoot == "" {
		return nil
	}
	store, qe, err := rpg.LoadLocalRPGForRoot(ctx, s.projectRoot)
	if err != nil {
		closeLoadedRPG(store)
		log.Printf("Warning: RPG enrichment unavailable for trace (project %q): %v", s.projectRoot, err)
		return nil
	}
	return &traceRPG{store: store, graph: store.GetGraph(), qe: qe}
}

func loadWorkspaceTraceRPG(ctx context.Context, scope trace.WorkspaceScope) *traceRPG {
	store, qe, _, err := rpg.LoadWorkspaceRPG(ctx, scope.WorkspaceName(), scope.ProjectName())
	if err != nil {
		closeLoadedRPG(store)
		log.Printf("Warning: RPG enrichment unavailable for trace (workspace %q project %q): %v",
			scope.WorkspaceName(), scope.ProjectName(), err)
		return nil
	}
	return &traceRPG{store: store, graph: store.GetGraph(), qe: qe}
}

func closeLoadedRPG(store rpg.RPGStore) {
	if store != nil {
		_ = store.Close()
	}
}

// setTraceFeaturePath copies the feature path of the symbol's own node into
// sym; a symbol the graph does not know is left untouched.
func setTraceFeaturePath(ctx context.Context, r *traceRPG, sym *trace.Symbol) {
	for _, n := range r.graph.GetNodesByFile(sym.File) {
		if n.Kind != rpg.KindSymbol || n.SymbolName != sym.Name {
			continue
		}
		if res, err := r.qe.FetchNode(ctx, rpg.FetchNodeRequest{NodeID: n.ID}); err == nil && res != nil {
			sym.FeaturePath = res.FeaturePath
		}
		return
	}
}

// enrichTraceGraphNodes fills FeaturePath for the call graph nodes that
// survived capCallGraph, keeping each node's name bound to its own project.
// ownersByName maps a node name to the index in stores that contributed it.
func (s *Server) enrichTraceGraphNodes(ctx context.Context, stores []trace.SymbolStore, ownersByName map[string]int, cg *trace.CallGraph) {
	if cg == nil || len(cg.Nodes) == 0 {
		return
	}
	names := make([]string, 0, len(cg.Nodes))
	for name := range cg.Nodes {
		names = append(names, name)
	}
	sort.Strings(names)
	syms := make([]trace.Symbol, len(names))
	ptrs := make([]*trace.Symbol, len(names))
	owners := make([]int, len(names))
	for i, name := range names {
		syms[i] = cg.Nodes[name]
		ptrs[i] = &syms[i]
		if owner, ok := ownersByName[name]; ok {
			owners[i] = owner
		} else {
			owners[i] = traceOwnerUnknown
		}
	}
	s.enrichTraceSymbols(ctx, stores, owners, ptrs)
	for i, name := range names {
		cg.Nodes[name] = syms[i]
	}
}

// resolveTraceRefSymbol finds the definition of a caller/callee reference in the
// first store that knows it and returns that store's index alongside the symbol
// (traceOwnerUnknown when no store knows it), so feature_path is loaded from the
// project that owns the definition. Unresolved references use fallback.
func resolveTraceRefSymbol(ctx context.Context, stores []trace.SymbolStore, name, file, kind string, fallback trace.Symbol) (trace.Symbol, int) {
	var sym trace.Symbol
	owner := traceOwnerUnknown
	for si, ss := range stores {
		found, err := ss.LookupSymbol(ctx, name)
		if err != nil {
			log.Printf("Warning: failed to lookup %s symbol %q: %v", kind, name, err)
		}
		if len(found) > 0 {
			// Prefer the definition in the referencing file — same-name symbols
			// in other files (or languages) must not stand in for it.
			if picked := trace.PickSymbolForFile(found, file); picked != nil {
				sym = *picked
			} else {
				sym = found[0]
			}
			owner = si
			break
		}
	}
	if sym.Name == "" {
		sym = fallback
	}
	return sym, owner
}
