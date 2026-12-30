// Package mcp provides an MCP (Model Context Protocol) server for grepai.
// This allows AI agents to use grepai as a native tool.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"time"

	"github.com/alpkeskin/gotoon"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/rpg"
	"github.com/yoanbernabeu/grepai/search"
	"github.com/yoanbernabeu/grepai/stats"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/trace"
)

// Server wraps the MCP server with grepai functionality.
type Server struct {
	mcpServer     *server.MCPServer
	projectRoot   string
	workspaceName string // non-empty when started via --workspace or auto-detect
	recorder      *stats.Recorder
	// wtFtsSyncer overrides the process-wide worktree lexical syncer
	// singleton (test injection; production leaves it nil).
	wtFtsSyncer *worktreeFTSSyncer
}

// SearchResult is a lightweight struct for MCP output.
type SearchResult struct {
	FilePath    string  `json:"file_path"`
	StartLine   int     `json:"start_line"`
	EndLine     int     `json:"end_line"`
	Score       float32 `json:"score"`
	Content     string  `json:"content"`
	FeaturePath string  `json:"feature_path,omitempty"`
	SymbolName  string  `json:"symbol_name,omitempty"`
}

// SearchResultCompact is a minimal struct for compact output (no content field).
type SearchResultCompact struct {
	FilePath    string  `json:"file_path"`
	StartLine   int     `json:"start_line"`
	EndLine     int     `json:"end_line"`
	Score       float32 `json:"score"`
	FeaturePath string  `json:"feature_path,omitempty"`
	SymbolName  string  `json:"symbol_name,omitempty"`
}

// CallSiteCompact is a minimal struct for compact output (no context field).
type CallSiteCompact struct {
	File string `json:"file"`
	Line int    `json:"line"`
}

// CallerInfoCompact is a compact version of trace.CallerInfo for compact output.
type CallerInfoCompact struct {
	Symbol   trace.Symbol    `json:"symbol"`
	CallSite CallSiteCompact `json:"call_site"`
}

// CalleeInfoCompact is a compact version of trace.CalleeInfo for compact output.
type CalleeInfoCompact struct {
	Symbol   trace.Symbol    `json:"symbol"`
	CallSite CallSiteCompact `json:"call_site"`
}

type RefUsageCompact struct {
	Symbol   trace.Symbol    `json:"symbol"`
	Access   string          `json:"access"`
	AccessAt CallSiteCompact `json:"access_at"`
}

type RefUsage struct {
	Symbol   trace.Symbol   `json:"symbol"`
	Access   string         `json:"access"`
	AccessAt trace.CallSite `json:"access_at"`
}

// CallEdgeCompact is a compact version of trace.CallEdge for compact output.
type CallEdgeCompact struct {
	CallerName string `json:"caller_name"`
	CalleeName string `json:"callee_name"`
	File       string `json:"file"`
	Line       int    `json:"line"`
}

// IndexStatus represents the current state of the index.
type IndexStatus struct {
	TotalFiles   int    `json:"total_files"`
	TotalChunks  int    `json:"total_chunks"`
	IndexSize    string `json:"index_size"`
	LastUpdated  string `json:"last_updated"`
	Provider     string `json:"provider"`
	Model        string `json:"model"`
	SymbolsReady bool   `json:"symbols_ready"`
	RPGEnabled   bool   `json:"rpg_enabled"`
	RPGNodes     int    `json:"rpg_nodes,omitempty"`
	RPGEdges     int    `json:"rpg_edges,omitempty"`
}

// encodeOutput encodes data in the specified format (json or toon).
func encodeOutput(data any, format string) (string, error) {
	switch format {
	case "toon":
		return gotoon.Encode(data)
	default: // "json"
		jsonBytes, err := json.MarshalIndent(data, "", "  ")
		if err != nil {
			return "", err
		}
		return string(jsonBytes), nil
	}
}

// NewServer creates a new MCP server for grepai.
func NewServer(projectRoot string) (*Server, error) {
	s := &Server{
		projectRoot: projectRoot,
		recorder:    stats.NewRecorder(projectRoot),
	}

	// Create MCP server
	s.mcpServer = server.NewMCPServer(
		"grepai",
		"1.0.0",
		server.WithToolCapabilities(false),
	)

	// Register tools
	s.registerTools()

	return s, nil
}

// NewServerWithWorkspace creates a new MCP server with workspace context.
// projectRoot may be empty when in workspace-only mode (no local .grepai/).
func NewServerWithWorkspace(projectRoot, workspaceName string) (*Server, error) {
	s := &Server{
		projectRoot:   projectRoot,
		workspaceName: workspaceName,
		recorder:      stats.NewRecorder(projectRoot),
	}

	s.mcpServer = server.NewMCPServer(
		"grepai",
		"1.0.0",
		server.WithToolCapabilities(false),
	)

	s.registerTools()

	return s, nil
}

// readOnlyHint marks a tool as a read-only query: it never mutates user state.
// mcp-go defaults every tool to the pessimistic hints (readOnly=false,
// destructive=true), which mislabels these query tools as destructive in MCP
// clients even though they only read the index.
func readOnlyHint() mcp.ToolOption {
	return mcp.WithToolAnnotation(mcp.ToolAnnotation{
		ReadOnlyHint:    mcp.ToBoolPtr(true),
		DestructiveHint: mcp.ToBoolPtr(false),
		IdempotentHint:  mcp.ToBoolPtr(true),
		OpenWorldHint:   mcp.ToBoolPtr(true),
	})
}

// registerTools registers all grepai tools with the MCP server.
func (s *Server) registerTools() {
	// grepai_search tool
	searchTool := mcp.NewTool("grepai_search",
		readOnlyHint(),
		mcp.WithDescription("Semantic code search. Search your codebase using natural language queries. Returns the most relevant code chunks with file paths, line numbers, and similarity scores.\n\nWorkspace search is cross-project: without projects it spans every project of the workspace and result paths carry a <workspace>/<project>/ prefix; with projects=<name> results are scoped to those projects. In workspace modes, returned file_path values carry the '<workspace>/<project>/' prefix (while path filters remain relative to each project root). Omitted workspace resolves to the server default workspace (from mcp-serve --workspace).\n\nWorktree search: pass worktree='<absolute path>' to search only that worktree's private index (including indexed worktree changes); returned file_path values are absolute paths inside that worktree. Omitting worktree searches the workspace baseline.\n\nExamples:\n- workspace-only mode: workspace='acme', path='src/'\n- workspace + projects mode: workspace='acme', projects='backend,shared', path='api/'\n- worktree mode: worktree='/abs/path/to/worktree', path='src/'"),
		mcp.WithString("query",
			mcp.Required(),
			mcp.Description("Natural language search query (e.g., 'user authentication flow', 'error handling middleware')"),
		),
		mcp.WithNumber("limit",
			mcp.Description("Maximum number of results to return (default: 10)"),
		),
		mcp.WithBoolean("compact",
			mcp.Description("Return minimal output without content (default: false)"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("path",
			mcp.Description("Path prefix to filter results, always relative to a project root — never a project name prefix (use 'src/', not 'myproject/src'). When projects is set, path is relative to each selected project root (not workspace root). When worktree is set, path is relative to that worktree root."),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project search. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("projects",
			mcp.Description("Comma-separated list of project names to search within workspace (requires workspace)"),
		),
		mcp.WithString("worktree",
			mcp.Description("Optional absolute path to a worktree directory (the worktree root or any path inside it). When set, searches only that worktree's private index and returns absolute file_path values; path is relative to the worktree root. Do not combine with workspace or projects. When omitted, behaves as a normal workspace search."),
		),
	)
	s.mcpServer.AddTool(searchTool, s.handleSearch)

	// grepai_trace_callers tool
	traceCallersTool := mcp.NewTool("grepai_trace_callers",
		readOnlyHint(),
		mcp.WithDescription("Find all functions that call the specified symbol. Useful for understanding code dependencies before modifying a function."),
		mcp.WithString("symbol",
			mcp.Required(),
			mcp.Description("Name of the function/method to find callers for"),
		),
		mcp.WithBoolean("compact",
			mcp.Description("Return minimal output without context (default: false)"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project trace. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("project",
			mcp.Description("Project name within workspace (requires workspace). Pass it explicitly: trace/refs without project cover every project in the workspace, and RPG without project picks one implicitly and discloses the choice in the response scope field"),
		),
	)
	s.mcpServer.AddTool(traceCallersTool, s.handleTraceCallers)

	// grepai_trace_callees tool
	traceCalleesTool := mcp.NewTool("grepai_trace_callees",
		readOnlyHint(),
		mcp.WithDescription("Find all functions called by the specified symbol. Useful for understanding what a function depends on."),
		mcp.WithString("symbol",
			mcp.Required(),
			mcp.Description("Name of the function/method to find callees for"),
		),
		mcp.WithBoolean("compact",
			mcp.Description("Return minimal output without context (default: false)"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project trace. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("project",
			mcp.Description("Project name within workspace (requires workspace). Pass it explicitly: trace/refs without project cover every project in the workspace, and RPG without project picks one implicitly and discloses the choice in the response scope field"),
		),
	)
	s.mcpServer.AddTool(traceCalleesTool, s.handleTraceCallees)

	// grepai_trace_graph tool
	traceGraphTool := mcp.NewTool("grepai_trace_graph",
		readOnlyHint(),
		mcp.WithDescription("Build a complete call graph around a symbol showing both callers and callees up to a specified depth."),
		mcp.WithString("symbol",
			mcp.Required(),
			mcp.Description("Name of the function/method to build graph for"),
		),
		mcp.WithNumber("depth",
			mcp.Description("Maximum depth for graph traversal (default: 2)"),
		),
		mcp.WithNumber("limit",
			mcp.Description("Maximum nodes returned (default: 50, hard cap 300; edges are capped at twice the node limit). Hub symbols at depth >= 2 otherwise produce graphs far past tool token limits; a truncated result carries truncated=true."),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project trace. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("project",
			mcp.Description("Project name within workspace (requires workspace). Pass it explicitly: trace/refs without project cover every project in the workspace, and RPG without project picks one implicitly and discloses the choice in the response scope field"),
		),
	)
	s.mcpServer.AddTool(traceGraphTool, s.handleTraceGraph)

	refsReadersTool := mcp.NewTool("grepai_refs_readers",
		readOnlyHint(),
		mcp.WithDescription("Find readers of a property/state symbol (non-call data usage such as store.uid reads)."),
		mcp.WithString("symbol",
			mcp.Required(),
			mcp.Description("Property/state symbol name to find readers for"),
		),
		mcp.WithBoolean("compact",
			mcp.Description("Return minimal output without context (default: false)"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project refs. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("project",
			mcp.Description("Project name within workspace (requires workspace). Pass it explicitly: trace/refs without project cover every project in the workspace, and RPG without project picks one implicitly and discloses the choice in the response scope field"),
		),
	)
	s.mcpServer.AddTool(refsReadersTool, s.handleRefsReaders)

	refsWritersTool := mcp.NewTool("grepai_refs_writers",
		readOnlyHint(),
		mcp.WithDescription("Find writers of a property/state symbol (non-call data usage such as this.uid = ...)."),
		mcp.WithString("symbol",
			mcp.Required(),
			mcp.Description("Property/state symbol name to find writers for"),
		),
		mcp.WithBoolean("compact",
			mcp.Description("Return minimal output without context (default: false)"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project refs. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("project",
			mcp.Description("Project name within workspace (requires workspace). Pass it explicitly: trace/refs without project cover every project in the workspace, and RPG without project picks one implicitly and discloses the choice in the response scope field"),
		),
	)
	s.mcpServer.AddTool(refsWritersTool, s.handleRefsWriters)

	refsGraphTool := mcp.NewTool("grepai_refs_graph",
		readOnlyHint(),
		mcp.WithDescription("Build a property/state usage graph for a symbol by combining readers and writers."),
		mcp.WithString("symbol",
			mcp.Required(),
			mcp.Description("Property/state symbol name to build graph for"),
		),
		mcp.WithBoolean("compact",
			mcp.Description("Return minimal output without context (default: false)"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project refs. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("project",
			mcp.Description("Project name within workspace (requires workspace). Pass it explicitly: trace/refs without project cover every project in the workspace, and RPG without project picks one implicitly and discloses the choice in the response scope field"),
		),
	)
	s.mcpServer.AddTool(refsGraphTool, s.handleRefsGraph)

	// grepai_index_status tool
	indexStatusTool := mcp.NewTool("grepai_index_status",
		readOnlyHint(),
		mcp.WithDescription("Check the health and status of the grepai index. Returns statistics about indexed files, chunks, and configuration."),
		mcp.WithBoolean("verbose", mcp.Description("Include additional debug details when available (optional).")),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name to check status for. When omitted, the server default workspace applies (from mcp-serve --workspace); call grepai_list_workspaces first to discover valid names"),
		),
	)
	s.mcpServer.AddTool(indexStatusTool, s.handleIndexStatus)

	// grepai_list_workspaces tool
	listWorkspacesTool := mcp.NewTool("grepai_list_workspaces",
		readOnlyHint(),
		mcp.WithDescription("List all available workspace names. Use this to discover valid values for tools that accept the workspace parameter."),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
	)
	s.mcpServer.AddTool(listWorkspacesTool, s.handleListWorkspaces)

	// grepai_list_projects tool
	listProjectsTool := mcp.NewTool("grepai_list_projects",
		readOnlyHint(),
		mcp.WithDescription("List all projects within a workspace. Use this to discover project names and file paths relative to their project roots, which informs how to use the --path parameter in grepai_search."),
		mcp.WithString("workspace",
			mcp.Description("Name of the workspace to list projects for. When omitted, the server default workspace applies (from mcp-serve --workspace); call grepai_list_workspaces first to discover valid names"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
	)
	s.mcpServer.AddTool(listProjectsTool, s.handleListProjects)

	// grepai_rpg_search tool
	rpgSearchTool := mcp.NewTool("grepai_rpg_search",
		readOnlyHint(),
		mcp.WithDescription("Search RPG nodes using Jaccard-based semantic matching with scope and kind filtering."),
		mcp.WithString("query",
			mcp.Required(),
			mcp.Description("Natural language or feature query to search for"),
		),
		mcp.WithString("scope",
			mcp.Description("Area/category path to narrow search (e.g., 'cli', 'rpg/query')"),
		),
		mcp.WithString("kinds",
			mcp.Description("Comma-separated node kinds to filter: area, category, subcategory, file, symbol, chunk (default: symbol)"),
		),
		mcp.WithNumber("limit",
			mcp.Description("Maximum number of results to return (default: 10)"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project RPG query. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("project",
			mcp.Description("Project name within workspace (requires workspace). Pass it explicitly: trace/refs without project cover every project in the workspace, and RPG without project picks one implicitly and discloses the choice in the response scope field"),
		),
	)
	s.mcpServer.AddTool(rpgSearchTool, s.handleRPGSearch)

	// grepai_rpg_fetch tool
	rpgFetchTool := mcp.NewTool("grepai_rpg_fetch",
		readOnlyHint(),
		mcp.WithDescription("Fetch detailed information about a specific RPG node including hierarchy, edges, and context."),
		mcp.WithString("node_id",
			mcp.Required(),
			mcp.Description("Node ID to fetch (e.g., 'sym:main.go:HandleRequest')"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project RPG query. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("project",
			mcp.Description("Project name within workspace (requires workspace). Pass it explicitly: trace/refs without project cover every project in the workspace, and RPG without project picks one implicitly and discloses the choice in the response scope field"),
		),
	)
	s.mcpServer.AddTool(rpgFetchTool, s.handleRPGFetch)

	// grepai_rpg_explore tool
	rpgExploreTool := mcp.NewTool("grepai_rpg_explore",
		readOnlyHint(),
		mcp.WithDescription("Explore the RPG graph using BFS traversal from a starting node with configurable depth and edge type filtering."),
		mcp.WithString("start_node_id",
			mcp.Required(),
			mcp.Description("Starting node ID for graph traversal"),
		),
		mcp.WithString("direction",
			mcp.Description("Traversal direction: 'forward', 'reverse', or 'both' (default: 'both')"),
		),
		mcp.WithNumber("depth",
			mcp.Description("Maximum BFS depth (default: 2)"),
		),
		mcp.WithString("edge_types",
			mcp.Description("Comma-separated edge types to follow: feature_parent, contains, invokes, imports, maps_to_chunk, semantic_sim"),
		),
		mcp.WithNumber("limit",
			mcp.Description("Maximum nodes to return (default: 100)"),
		),
		mcp.WithString("format",
			mcp.Description("Output format: 'json' (default) or 'toon' (token-efficient)"),
		),
		mcp.WithString("workspace",
			mcp.Description("Workspace name for cross-project RPG query. When omitted, the server default workspace applies (from mcp-serve --workspace); if none is set, the workspace parameter must be provided (call grepai_list_workspaces first to discover valid names)"),
		),
		mcp.WithString("project",
			mcp.Description("Project name within workspace (requires workspace). Pass it explicitly: trace/refs without project cover every project in the workspace, and RPG without project picks one implicitly and discloses the choice in the response scope field"),
		),
	)
	s.mcpServer.AddTool(rpgExploreTool, s.handleRPGExplore)

	// grepai_stats tool
	statsTool := mcp.NewTool("grepai_stats",
		readOnlyHint(),
		mcp.WithDescription("Show token savings summary achieved by using grepai instead of grep-based workflows. Returns aggregated metrics from local stats."),
		mcp.WithBoolean("history",
			mcp.Description("Include per-day history breakdown (default: false)"),
		),
		mcp.WithNumber("limit",
			mcp.Description("Max days in history (default: 30, only used when history=true)"),
		),
	)
	s.mcpServer.AddTool(statsTool, s.handleStats)
}

// handleSearch handles the grepai_search tool call.
func (s *Server) handleSearch(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	query, err := request.RequireString("query")
	if err != nil {
		return mcp.NewToolResultError("query parameter is required"), nil
	}

	limit := request.GetInt("limit", 10)
	if limit <= 0 {
		limit = 10
	}

	compact := request.GetBool("compact", false)
	format := request.GetString("format", "json")
	path := request.GetString("path", "")
	workspace := request.GetString("workspace", "")
	projects := request.GetString("projects", "")

	// Auto-inject workspace when server is in workspace mode
	if workspace == "" && s.workspaceName != "" {
		workspace = s.workspaceName
	}

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Worktree mode: a non-empty worktree parameter routes the whole request
	// to the worktree handler before any workspace default applies.
	if request.GetString("worktree", "") != "" {
		return s.handleWorktreeSearch(ctx, request)
	}

	// Workspace mode
	if workspace != "" {
		return s.handleWorkspaceSearch(ctx, query, limit, compact, format, path, workspace, projects)
	}

	// Load configuration
	cfg, err := config.Load(s.projectRoot)
	if err != nil {
		if s.projectRoot == "" {
			wsCfg, wsErr := config.LoadWorkspaceConfig()
			if wsErr == nil && wsCfg != nil && len(wsCfg.Workspaces) > 0 {
				return mcp.NewToolResultError(
					fmt.Sprintf("failed to load configuration: no workspace was provided so grepai_search fell back to local project config; provide the workspace parameter (or start mcp-serve with --workspace). Details: %v", err),
				), nil
			}
		}
		return mcp.NewToolResultError(fmt.Sprintf("failed to load configuration: %v", err)), nil
	}

	// Initialize embedder
	emb, err := s.createEmbedder(cfg)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to initialize embedder: %v", err)), nil
	}
	defer emb.Close()

	// Initialize store
	st, err := s.createStore(ctx, cfg)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to initialize store: %v", err)), nil
	}
	defer st.Close()

	// Create searcher and search
	searcher := search.NewSearcher(st, emb, cfg.Search)
	normalizedPath, err := search.NormalizeProjectPathPrefix(path, s.projectRoot)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("invalid path parameter: %v", err)), nil
	}
	results, err := searcher.Search(ctx, query, limit, normalizedPath)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("search failed: %v", err)), nil
	}

	// RPG enrichment
	type rpgInfo struct {
		featurePath string
		symbolName  string
	}
	rpgData := make(map[int]rpgInfo)
	rpgSt, qe, _, rpgErr := s.tryLoadRPG(ctx)
	if rpgErr != nil {
		log.Printf("Warning: RPG enrichment unavailable: %v", rpgErr)
	}
	if rpgSt != nil && qe != nil {
		defer rpgSt.Close()
		graph := rpgSt.GetGraph()
		for i, r := range results {
			nodes := graph.GetNodesByFile(r.Chunk.FilePath)
			for _, n := range nodes {
				if n.Kind == rpg.KindSymbol && n.StartLine <= r.Chunk.EndLine && r.Chunk.StartLine <= n.EndLine {
					fetchRes, err := qe.FetchNode(ctx, rpg.FetchNodeRequest{NodeID: n.ID})
					if err == nil && fetchRes != nil {
						rpgData[i] = rpgInfo{featurePath: fetchRes.FeaturePath, symbolName: n.SymbolName}
					}
					break
				}
			}
		}
	}

	var data any
	if compact {
		searchResultsCompact := make([]SearchResultCompact, len(results))
		for i, r := range results {
			searchResultsCompact[i] = SearchResultCompact{
				FilePath:  r.Chunk.FilePath,
				StartLine: r.Chunk.StartLine,
				EndLine:   r.Chunk.EndLine,
				Score:     r.Score,
			}
			if info, ok := rpgData[i]; ok {
				searchResultsCompact[i].FeaturePath = info.featurePath
				searchResultsCompact[i].SymbolName = info.symbolName
			}
		}
		data = searchResultsCompact
	} else {
		searchResults := make([]SearchResult, len(results))
		for i, r := range results {
			searchResults[i] = SearchResult{
				FilePath:  r.Chunk.FilePath,
				StartLine: r.Chunk.StartLine,
				EndLine:   r.Chunk.EndLine,
				Score:     r.Score,
				Content:   r.Chunk.Content,
			}
			if info, ok := rpgData[i]; ok {
				searchResults[i].FeaturePath = info.featurePath
				searchResults[i].SymbolName = info.symbolName
			}
		}
		data = searchResults
	}

	output, err := encodeOutput(data, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", err)), nil
	}

	s.recordMCPStats(stats.Search, mcpOutputMode(compact, format), len(results), output)
	return mcp.NewToolResultText(output), nil
}

// workspaceDiscoveryHint renders the valid-workspaces clause of
// "workspace not found" errors so callers can self-correct without an extra
// tool call round-trip. Names are sorted for deterministic output.
func workspaceDiscoveryHint(names []string) string {
	sorted := append([]string(nil), names...)
	sort.Strings(sorted)
	return fmt.Sprintf("Valid workspaces: %s — call grepai_list_workspaces first to discover them", strings.Join(sorted, ", "))
}

// handleWorkspaceSearch handles workspace-level search via MCP.
func (s *Server) handleWorkspaceSearch(ctx context.Context, query string, limit int, compact bool, format, pathPrefix, workspaceName, projectsStr string) (*mcp.CallToolResult, error) {
	timingStart := time.Now()
	var legTimings search.Timings
	defer func() { logSearchTiming("workspace", timingStart, legTimings) }()

	// Load workspace config
	wsCfg, err := config.LoadWorkspaceConfig()
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace config: %v", err)), nil
	}
	if wsCfg == nil {
		return mcp.NewToolResultError("no workspaces configured"), nil
	}

	ws, err := wsCfg.GetWorkspace(workspaceName)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("workspace not found: %v. %s", err, workspaceDiscoveryHint(wsCfg.ListWorkspaces()))), nil
	}

	projectNames := parseProjectNames(projectsStr)
	normalizedPath, resolvedProjects, err := search.NormalizeWorkspacePathPrefix(pathPrefix, ws, projectNames)
	// A workspace with a single project can always scope the search to it.
	// This lets the path filter push down into the database query instead of
	// running as a post-filter after the limit has already truncated results
	// from the other (nonexistent) projects.
	if err == nil && len(resolvedProjects) == 0 && len(ws.Projects) == 1 {
		resolvedProjects = []string{ws.Projects[0].Name}
	}
	if err != nil {
		selected := projectNames
		if len(selected) == 0 {
			selected = listWorkspaceProjectNames(ws.Projects)
		}
		return mcp.NewToolResultError(buildWorkspacePathValidationError(pathPrefix, selected, workspaceProjectRoots(selectWorkspaceProjects(ws, selected)), workspacePathExamples(selectWorkspaceProjects(ws, selected)), err.Error())), nil
	}
	if validationErr := validateWorkspacePathForProjects(normalizedPath, ws, resolvedProjects); validationErr != "" {
		return mcp.NewToolResultError(validationErr), nil
	}

	// Validate backend
	if err := config.ValidateWorkspaceBackend(ws); err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}

	// Initialize embedder
	emb, err := s.createWorkspaceEmbedder(ws)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to initialize embedder: %v", err)), nil
	}
	defer emb.Close()

	// Initialize store
	st, err := s.createWorkspaceStore(ctx, ws)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to initialize store: %v", err)), nil
	}
	defer st.Close()

	// Create searcher with the workspace's search config — hybrid is
	// config-driven (workspace.yaml search.hybrid), never hardcoded here.
	searchCfg := ws.EffectiveSearchConfig()
	searcher := search.NewSearcher(st, emb, searchCfg)

	// Construct full path prefix for database query. Database stores paths as:
	// workspaceName/projectName/relativePath, so the prefix can include the
	// project (and user path) only when a single project was resolved.
	fullPathPrefix := ws.Name + "/"
	singleProject := ""
	if len(resolvedProjects) == 1 {
		singleProject = resolvedProjects[0]
		fullPathPrefix += singleProject + "/"
	}

	// Add path prefix if provided. Only push the user path down into the
	// database prefix when a single project was resolved — otherwise the
	// project-name segment sits between the workspace and the user path
	// (stored paths look like workspace/project/relative), so the pushdown
	// prefix would match nothing. In that case search with the workspace
	// prefix only and let the post-filter below match the relative path.
	if normalizedPath != "" && singleProject != "" {
		fullPathPrefix += normalizedPath
	}

	// Search. When the path filter can't be pushed down (no single project
	// resolved), over-fetch before post-filtering so hits from other projects
	// don't starve out valid matches under the requested path.
	fetchLimit := limit
	if singleProject == "" && normalizedPath != "" {
		fetchLimit = limit * 4
	}
	var results []store.SearchResult
	results, legTimings, err = searcher.SearchWithTimings(ctx, query, fetchLimit, fullPathPrefix)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("search failed: %v", err)), nil
	}

	// If no single project was specified but a user path was provided, we
	// post-filter results to match the relative path inside each project.
	if singleProject == "" && normalizedPath != "" {
		filtered := make([]store.SearchResult, 0)
		for _, r := range results {
			parts := strings.SplitN(r.Chunk.FilePath, "/", 3)
			if len(parts) < 3 {
				continue
			}
			relative := parts[2]
			if strings.HasPrefix(relative, normalizedPath) {
				filtered = append(filtered, r)
			}
		}
		results = filtered
		if len(results) > limit {
			results = results[:limit]
		}
	}

	// Filter by projects if specified
	// File paths are stored as: workspaceName/projectName/relativePath
	if len(resolvedProjects) > 0 {
		filteredResults := make([]store.SearchResult, 0)
		for _, r := range results {
			for _, projectName := range resolvedProjects {
				// Match workspace/project/ prefix
				expectedPrefix := ws.Name + "/" + projectName + "/"
				if strings.HasPrefix(r.Chunk.FilePath, expectedPrefix) {
					filteredResults = append(filteredResults, r)
					break
				}
			}
		}
		results = filteredResults
	}

	if normalizedPath != "" && len(results) == 0 {
		selected := resolvedProjects
		if len(selected) == 0 {
			selected = listWorkspaceProjectNames(ws.Projects)
		}
		projects := selectWorkspaceProjects(ws, selected)

		hasIndexedMatch, matchErr := workspacePathHasIndexedFiles(ctx, st, ws.Name, selected, normalizedPath)
		if matchErr != nil {
			log.Printf("Warning: failed to inspect indexed workspace paths for validation: %v", matchErr)
		} else if !hasIndexedMatch {
			return mcp.NewToolResultError(
				buildWorkspacePathValidationError(
					pathPrefix,
					selected,
					workspaceProjectRoots(projects),
					workspacePathExamples(projects),
					"no indexed files matched this path prefix in selected projects",
				),
			), nil
		}
	}

	var data any
	if compact {
		searchResultsCompact := make([]SearchResultCompact, len(results))
		for i, r := range results {
			searchResultsCompact[i] = SearchResultCompact{
				FilePath:  r.Chunk.FilePath,
				StartLine: r.Chunk.StartLine,
				EndLine:   r.Chunk.EndLine,
				Score:     r.Score,
			}
		}
		data = searchResultsCompact
	} else {
		searchResults := make([]SearchResult, len(results))
		for i, r := range results {
			searchResults[i] = SearchResult{
				FilePath:  r.Chunk.FilePath,
				StartLine: r.Chunk.StartLine,
				EndLine:   r.Chunk.EndLine,
				Score:     r.Score,
				Content:   r.Chunk.Content,
			}
		}
		data = searchResults
	}

	output, err := encodeOutput(data, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", err)), nil
	}

	return mcp.NewToolResultText(output), nil
}

func parseProjectNames(projectsStr string) []string {
	if projectsStr == "" {
		return nil
	}
	raw := strings.Split(projectsStr, ",")
	projects := make([]string, 0, len(raw))
	for _, p := range raw {
		p = strings.TrimSpace(p)
		if p != "" {
			projects = append(projects, p)
		}
	}
	return projects
}

func validateWorkspacePathForProjects(normalizedPath string, ws *config.Workspace, selectedProjects []string) string {
	if normalizedPath == "" || ws == nil {
		return ""
	}

	selected := selectedProjects
	if len(selected) == 0 {
		selected = listWorkspaceProjectNames(ws.Projects)
	}
	projects := selectWorkspaceProjects(ws, selected)
	roots := workspaceProjectRoots(projects)
	if len(roots) == 0 {
		return buildWorkspacePathValidationError(
			normalizedPath,
			selected,
			nil,
			workspacePathExamples(ws.Projects),
			"no project roots available for selected projects",
		)
	}
	if pathPrefixAllowedByProjectRoots(normalizedPath, roots) {
		return ""
	}

	return buildWorkspacePathValidationError(
		normalizedPath,
		selected,
		roots,
		workspacePathExamples(projects),
		"path must be relative to a selected project root (not the workspace root)",
	)
}

// pathPrefixAllowedByProjectRoots reports whether a path prefix may be used.
// A prefix is allowed when it plausibly matches a project root's contents; a
// root that cannot be read (project files not on this host — e.g. a server
// querying a shared remote index) can neither confirm nor refute the prefix,
// so it must not cause a rejection. The store-side path filter decides
// actual relevance.
func pathPrefixAllowedByProjectRoots(pathPrefix string, projectRoots []string) bool {
	trimmed := strings.Trim(strings.TrimSpace(pathPrefix), "/")
	if trimmed == "" || trimmed == "." {
		return true
	}

	firstSegment := trimmed
	if idx := strings.Index(trimmed, "/"); idx >= 0 {
		firstSegment = trimmed[:idx]
	}
	firstSegment = filepath.FromSlash(firstSegment)
	if firstSegment == "." || firstSegment == "" {
		return true
	}

	// A host that only queries a shared remote index may not have the project
	// files on its local filesystem. Unreadable roots cannot verify (or
	// disprove) the prefix, so they must not cause a rejection — the
	// store-side path filter decides relevance. Reject only when every root
	// was locally checked and none matched.
	unverifiable := false
	for _, root := range projectRoots {
		if root == "" {
			continue
		}
		candidate := filepath.Join(root, firstSegment)
		if _, err := os.Stat(candidate); err == nil {
			return true
		}
		entries, err := os.ReadDir(root)
		if err != nil {
			unverifiable = true
			continue
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), firstSegment) {
				return true
			}
		}
	}
	return unverifiable
}

func selectWorkspaceProjects(ws *config.Workspace, selectedProjects []string) []config.ProjectEntry {
	if ws == nil {
		return nil
	}
	if len(selectedProjects) == 0 {
		return ws.Projects
	}

	selectedSet := make(map[string]struct{}, len(selectedProjects))
	for _, p := range selectedProjects {
		p = strings.TrimSpace(p)
		if p != "" {
			selectedSet[p] = struct{}{}
		}
	}

	selectedEntries := make([]config.ProjectEntry, 0, len(selectedSet))
	for _, p := range ws.Projects {
		if _, ok := selectedSet[p.Name]; ok {
			selectedEntries = append(selectedEntries, p)
		}
	}
	return selectedEntries
}

func workspaceProjectRoots(projects []config.ProjectEntry) []string {
	roots := make([]string, 0, len(projects))
	for _, p := range projects {
		if p.Path != "" {
			roots = append(roots, p.Path)
		}
	}
	sort.Strings(roots)
	return roots
}

func listWorkspaceProjectNames(projects []config.ProjectEntry) []string {
	names := make([]string, 0, len(projects))
	for _, p := range projects {
		if p.Name != "" {
			names = append(names, p.Name)
		}
	}
	sort.Strings(names)
	return names
}

func workspacePathExamples(projects []config.ProjectEntry) []string {
	examples := make([]string, 0, 6)
	seen := make(map[string]struct{})

	add := func(example string) {
		example = strings.Trim(strings.TrimSpace(filepath.ToSlash(example)), "/")
		if example == "" {
			return
		}
		if _, ok := seen[example]; ok {
			return
		}
		seen[example] = struct{}{}
		examples = append(examples, example)
	}

	for _, p := range projects {
		if len(examples) >= 6 || p.Path == "" {
			break
		}

		srcCandidate := filepath.Join(p.Path, "src")
		if st, err := os.Stat(srcCandidate); err == nil && st.IsDir() {
			add("src")
		}

		entries, err := os.ReadDir(p.Path)
		if err != nil {
			continue
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, e := range entries {
			name := e.Name()
			if strings.HasPrefix(name, ".") {
				continue
			}
			add(name)
			if e.IsDir() {
				nestedSrc := filepath.Join(p.Path, name, "src")
				if st, err := os.Stat(nestedSrc); err == nil && st.IsDir() {
					add(filepath.Join(name, "src"))
				}
			}
			if len(examples) >= 6 {
				break
			}
		}
	}

	if len(examples) == 0 {
		examples = append(examples, "src")
	}
	return examples
}

// capCallGraph trims a call graph to at most maxNodes, keeping the root and
// breadth-first-collected nodes stable by name order, and drops edges that
// reference removed nodes. Marks the graph truncated when anything was cut.
func capCallGraph(g *trace.CallGraph, maxNodes int) {
	if g == nil {
		return
	}
	maxEdges := maxNodes * 2

	// Edge-only overflow still counts as truncation.
	if len(g.Nodes) > maxNodes || len(g.Edges) > maxEdges {
		g.Truncated = true
	}

	if len(g.Nodes) > maxNodes {
		kept := make(map[string]bool, maxNodes)
		kept[g.Root] = true
		for name := range g.Nodes {
			if len(kept) >= maxNodes {
				break
			}
			kept[name] = true
		}
		nodes := make(map[string]trace.Symbol, len(kept))
		for name, sym := range g.Nodes {
			if kept[name] {
				nodes[name] = sym
			}
		}
		g.Nodes = nodes
	}

	edges := make([]trace.CallEdge, 0, len(g.Edges))
	for _, e := range g.Edges {
		if len(edges) >= maxEdges {
			break
		}
		if _, ok := g.Nodes[e.Caller]; ok {
			if _, ok := g.Nodes[e.Callee]; ok {
				edges = append(edges, e)
			}
		}
	}
	g.Edges = edges
}

func buildWorkspacePathValidationError(path string, selectedProjects, selectedProjectRoots, exampleValidPaths []string, details string) string {
	sort.Strings(selectedProjects)
	sort.Strings(selectedProjectRoots)
	sort.Strings(exampleValidPaths)

	hint := map[string]any{
		"reason":                 "path_not_within_selected_project",
		"path":                   path,
		"selected_projects":      selectedProjects,
		"selected_project_roots": selectedProjectRoots,
		"example_valid_paths":    exampleValidPaths,
	}
	if details != "" {
		hint["details"] = details
	}

	encoded, err := json.Marshal(hint)
	if err != nil {
		return fmt.Sprintf("invalid path parameter: %s", details)
	}
	return string(encoded)
}

func workspacePathHasIndexedFiles(ctx context.Context, st store.VectorStore, workspaceName string, selectedProjects []string, normalizedPath string) (bool, error) {
	if st == nil {
		return false, fmt.Errorf("vector store is nil")
	}

	docPaths, err := st.ListDocuments(ctx)
	if err != nil {
		return false, err
	}

	selectedSet := make(map[string]struct{}, len(selectedProjects))
	for _, p := range selectedProjects {
		p = strings.TrimSpace(p)
		if p != "" {
			selectedSet[p] = struct{}{}
		}
	}

	normalizedPath = strings.Trim(strings.TrimSpace(filepath.ToSlash(normalizedPath)), "/")
	for _, docPath := range docPaths {
		parts := strings.SplitN(filepath.ToSlash(docPath), "/", 3)
		if len(parts) < 3 {
			continue
		}
		if parts[0] != workspaceName {
			continue
		}
		if len(selectedSet) > 0 {
			if _, ok := selectedSet[parts[1]]; !ok {
				continue
			}
		}

		rel := strings.Trim(parts[2], "/")
		if normalizedPath == "" || strings.HasPrefix(rel, normalizedPath) {
			return true, nil
		}
	}

	return false, nil
}

// createWorkspaceEmbedder creates an embedder based on workspace configuration.
func (s *Server) createWorkspaceEmbedder(ws *config.Workspace) (embedder.Embedder, error) {
	return embedder.NewFromWorkspaceConfig(ws)
}

// createWorkspaceStore creates a vector store based on workspace configuration.
func (s *Server) createWorkspaceStore(ctx context.Context, ws *config.Workspace) (store.VectorStore, error) {
	projectID := "workspace:" + ws.Name

	switch ws.Store.Backend {
	case "postgres":
		return store.NewPostgresReadStore(ctx, ws.Store.Postgres.DSN, projectID, ws.Embedder.GetDimensions(), ws.Embedder.CacheNamespace())
	case "qdrant":
		collectionName := ws.Store.Qdrant.Collection
		if collectionName == "" {
			collectionName = "workspace_" + ws.Name
		}
		return store.NewQdrantStore(ctx, ws.Store.Qdrant.Endpoint, ws.Store.Qdrant.Port, ws.Store.Qdrant.UseTLS, collectionName, ws.Store.Qdrant.APIKey, ws.Embedder.GetDimensions())
	default:
		return nil, fmt.Errorf("unsupported backend for workspace: %s", ws.Store.Backend)
	}
}

// resolveWorkspace returns the effective workspace name, auto-injecting from server config.
func (s *Server) resolveWorkspace(workspace string) string {
	if workspace == "" && s.workspaceName != "" {
		return s.workspaceName
	}
	return workspace
}

// enrichTraceSymbols enriches trace symbols with RPG feature paths.
// It loads the RPG store once and enriches all provided symbols in one pass.
func (s *Server) enrichTraceSymbols(ctx context.Context, symbols ...*trace.Symbol) {
	if s.projectRoot == "" {
		return
	}
	cfg, err := config.Load(s.projectRoot)
	if err != nil || !cfg.RPG.Enabled {
		return
	}
	rpgStore := rpg.NewGOBRPGStore(config.GetRPGIndexPath(s.projectRoot))
	if err := rpgStore.Load(ctx); err != nil {
		log.Printf("Warning: RPG enrichment unavailable for trace: %v", err)
		return
	}
	defer rpgStore.Close()

	graph := rpgStore.GetGraph()
	qe := rpg.NewQueryEngine(graph)

	for _, sym := range symbols {
		if sym == nil || sym.File == "" {
			continue
		}
		nodes := graph.GetNodesByFile(sym.File)
		for _, n := range nodes {
			if n.Kind == rpg.KindSymbol && n.SymbolName == sym.Name {
				fetchResult, fetchErr := qe.FetchNode(ctx, rpg.FetchNodeRequest{NodeID: n.ID})
				if fetchErr == nil && fetchResult != nil {
					sym.FeaturePath = fetchResult.FeaturePath
				}
				break
			}
		}
	}
}

// handleTraceCallers handles the grepai_trace_callers tool call.
func (s *Server) handleTraceCallers(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	symbolName, err := request.RequireString("symbol")
	if err != nil {
		return mcp.NewToolResultError("symbol parameter is required"), nil
	}

	compact := request.GetBool("compact", false)
	format := request.GetString("format", "json")
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))
	project := request.GetString("project", "")

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Workspace mode
	if workspace != "" {
		stores, loadErr := trace.LoadWorkspaceSymbolStores(ctx, workspace, project)
		if loadErr != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace symbol stores: %v", loadErr)), nil
		}
		defer trace.CloseSymbolStores(stores)

		return s.handleTraceCallersFromStores(ctx, symbolName, compact, format, stores)
	}

	// Single-project mode
	if s.projectRoot == "" {
		return mcp.NewToolResultError("trace requires a project context; use --workspace parameter or start mcp-serve from a project directory"), nil
	}

	symbolStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(s.projectRoot))
	if err := symbolStore.Load(ctx); err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load symbol index: %v. Run 'grepai watch' first", err)), nil
	}
	defer symbolStore.Close()

	stats, err := symbolStore.GetStats(ctx)
	if err != nil || stats.TotalSymbols == 0 {
		return mcp.NewToolResultError("symbol index is empty. Run 'grepai watch' first to build the index"), nil
	}

	return s.handleTraceCallersFromStores(ctx, symbolName, compact, format, []trace.SymbolStore{symbolStore})
}

// handleTraceCallersFromStores handles callers lookup across one or more symbol stores.
func (s *Server) handleTraceCallersFromStores(ctx context.Context, symbolName string, compact bool, format string, stores []trace.SymbolStore) (*mcp.CallToolResult, error) {
	// Aggregate results across stores
	var firstSymbol *trace.Symbol
	var allRefs []trace.Reference

	for _, ss := range stores {
		symbols, err := ss.LookupSymbol(ctx, symbolName)
		if err != nil {
			log.Printf("Warning: failed to lookup symbol %q: %v", symbolName, err)
		}
		if len(symbols) > 0 && firstSymbol == nil {
			sym := symbols[0]
			firstSymbol = &sym
		}
		refs, err := ss.LookupCallers(ctx, symbolName)
		if err != nil {
			log.Printf("Warning: failed to lookup callers of %q: %v", symbolName, err)
		}
		allRefs = append(allRefs, refs...)
	}

	if firstSymbol == nil {
		result := trace.TraceResult{Query: symbolName, Mode: "fast"}
		output, err := encodeOutput(result, format)
		if err != nil {
			log.Printf("Warning: failed to encode empty trace result: %v", err)
		}
		return mcp.NewToolResultText(output), nil
	}

	var data any
	if compact {
		resultCompact := struct {
			Query   string              `json:"query"`
			Mode    string              `json:"mode"`
			Symbol  *trace.Symbol       `json:"symbol,omitempty"`
			Callers []CallerInfoCompact `json:"callers,omitempty"`
		}{
			Query:   symbolName,
			Mode:    "fast",
			Symbol:  firstSymbol,
			Callers: make([]CallerInfoCompact, 0, len(allRefs)),
		}

		for _, ref := range allRefs {
			var callerSym trace.Symbol
			for _, ss := range stores {
				callerSyms, err := ss.LookupSymbol(ctx, ref.CallerName)
				if err != nil {
					log.Printf("Warning: failed to lookup caller symbol %q: %v", ref.CallerName, err)
				}
				if len(callerSyms) > 0 {
					// Prefer the definition in the caller's own file —
					// same-name symbols in other files (or languages) must
					// not be shown as this caller's definition.
					if picked := trace.PickSymbolForFile(callerSyms, ref.CallerFile); picked != nil {
						callerSym = *picked
					} else {
						callerSym = callerSyms[0]
					}
					break
				}
			}
			if callerSym.Name == "" {
				callerSym = trace.Symbol{Name: ref.CallerName, File: ref.CallerFile, Line: ref.CallerLine}
			}
			resultCompact.Callers = append(resultCompact.Callers, CallerInfoCompact{
				Symbol: callerSym,
				CallSite: CallSiteCompact{
					File: ref.File,
					Line: ref.Line,
				},
			})
		}

		// Enrich with RPG
		symPtrs := []*trace.Symbol{resultCompact.Symbol}
		for i := range resultCompact.Callers {
			symPtrs = append(symPtrs, &resultCompact.Callers[i].Symbol)
		}
		s.enrichTraceSymbols(ctx, symPtrs...)

		data = resultCompact
	} else {
		result := trace.TraceResult{
			Query:  symbolName,
			Mode:   "fast",
			Symbol: firstSymbol,
		}
		for _, ref := range allRefs {
			var callerSym trace.Symbol
			for _, ss := range stores {
				callerSyms, err := ss.LookupSymbol(ctx, ref.CallerName)
				if err != nil {
					log.Printf("Warning: failed to lookup caller symbol %q: %v", ref.CallerName, err)
				}
				if len(callerSyms) > 0 {
					// Prefer the definition in the caller's own file —
					// same-name symbols in other files (or languages) must
					// not be shown as this caller's definition.
					if picked := trace.PickSymbolForFile(callerSyms, ref.CallerFile); picked != nil {
						callerSym = *picked
					} else {
						callerSym = callerSyms[0]
					}
					break
				}
			}
			if callerSym.Name == "" {
				callerSym = trace.Symbol{Name: ref.CallerName, File: ref.CallerFile, Line: ref.CallerLine}
			}
			result.Callers = append(result.Callers, trace.CallerInfo{
				Symbol: callerSym,
				CallSite: trace.CallSite{
					File:    ref.File,
					Line:    ref.Line,
					Context: ref.Context,
				},
			})
		}

		// Enrich with RPG
		symPtrs := []*trace.Symbol{result.Symbol}
		for i := range result.Callers {
			symPtrs = append(symPtrs, &result.Callers[i].Symbol)
		}
		s.enrichTraceSymbols(ctx, symPtrs...)

		data = result
	}

	output, err := encodeOutput(data, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", err)), nil
	}

	resultCount := 0
	if tr, ok := data.(trace.TraceResult); ok {
		resultCount = len(tr.Callers)
	}
	s.recordMCPStats(stats.TraceCallers, mcpOutputMode(compact, format), resultCount, output)
	return mcp.NewToolResultText(output), nil
}

// handleTraceCallees handles the grepai_trace_callees tool call.
func (s *Server) handleTraceCallees(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	symbolName, err := request.RequireString("symbol")
	if err != nil {
		return mcp.NewToolResultError("symbol parameter is required"), nil
	}

	compact := request.GetBool("compact", false)
	format := request.GetString("format", "json")
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))
	project := request.GetString("project", "")

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Workspace mode
	if workspace != "" {
		stores, loadErr := trace.LoadWorkspaceSymbolStores(ctx, workspace, project)
		if loadErr != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace symbol stores: %v", loadErr)), nil
		}
		defer trace.CloseSymbolStores(stores)

		return s.handleTraceCalleesFromStores(ctx, symbolName, compact, format, stores)
	}

	// Single-project mode
	if s.projectRoot == "" {
		return mcp.NewToolResultError("trace requires a project context; use --workspace parameter or start mcp-serve from a project directory"), nil
	}

	symbolStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(s.projectRoot))
	if err := symbolStore.Load(ctx); err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load symbol index: %v. Run 'grepai watch' first", err)), nil
	}
	defer symbolStore.Close()

	stats, err := symbolStore.GetStats(ctx)
	if err != nil || stats.TotalSymbols == 0 {
		return mcp.NewToolResultError("symbol index is empty. Run 'grepai watch' first to build the index"), nil
	}

	return s.handleTraceCalleesFromStores(ctx, symbolName, compact, format, []trace.SymbolStore{symbolStore})
}

// handleTraceCalleesFromStores handles callees lookup across one or more symbol stores.
func (s *Server) handleTraceCalleesFromStores(ctx context.Context, symbolName string, compact bool, format string, stores []trace.SymbolStore) (*mcp.CallToolResult, error) {
	var firstSymbol *trace.Symbol
	var allRefs []trace.Reference

	for _, ss := range stores {
		symbols, err := ss.LookupSymbol(ctx, symbolName)
		if err != nil {
			log.Printf("Warning: failed to lookup symbol %q: %v", symbolName, err)
		}
		if len(symbols) > 0 {
			if firstSymbol == nil {
				sym := symbols[0]
				firstSymbol = &sym
			}
			refs, err := ss.LookupCallees(ctx, symbolName, symbols[0].File)
			if err != nil {
				log.Printf("Warning: failed to lookup callees of %q: %v", symbolName, err)
			}
			allRefs = append(allRefs, refs...)
		}
	}

	if firstSymbol == nil {
		result := trace.TraceResult{Query: symbolName, Mode: "fast"}
		output, err := encodeOutput(result, format)
		if err != nil {
			log.Printf("Warning: failed to encode empty trace result: %v", err)
		}
		return mcp.NewToolResultText(output), nil
	}

	var data any
	if compact {
		resultCompact := struct {
			Query   string              `json:"query"`
			Mode    string              `json:"mode"`
			Symbol  *trace.Symbol       `json:"symbol,omitempty"`
			Callees []CalleeInfoCompact `json:"callees,omitempty"`
		}{
			Query:   symbolName,
			Mode:    "fast",
			Symbol:  firstSymbol,
			Callees: make([]CalleeInfoCompact, 0, len(allRefs)),
		}

		for _, ref := range allRefs {
			var calleeSym trace.Symbol
			for _, ss := range stores {
				calleeSyms, err := ss.LookupSymbol(ctx, ref.SymbolName)
				if err != nil {
					log.Printf("Warning: failed to lookup callee symbol %q: %v", ref.SymbolName, err)
				}
				if len(calleeSyms) > 0 {
					// Prefer the definition in the call site's own file; a
					// same-name function elsewhere (mocks, other languages)
					// must not be shown as this callee's definition.
					if picked := trace.PickSymbolForFile(calleeSyms, ref.File); picked != nil {
						calleeSym = *picked
					} else {
						calleeSym = calleeSyms[0]
					}
					break
				}
			}
			if calleeSym.Name == "" {
				calleeSym = trace.Symbol{Name: ref.SymbolName}
			}
			resultCompact.Callees = append(resultCompact.Callees, CalleeInfoCompact{
				Symbol: calleeSym,
				CallSite: CallSiteCompact{
					File: ref.File,
					Line: ref.Line,
				},
			})
		}

		// Enrich with RPG
		symPtrs := []*trace.Symbol{resultCompact.Symbol}
		for i := range resultCompact.Callees {
			symPtrs = append(symPtrs, &resultCompact.Callees[i].Symbol)
		}
		s.enrichTraceSymbols(ctx, symPtrs...)

		data = resultCompact
	} else {
		result := trace.TraceResult{
			Query:  symbolName,
			Mode:   "fast",
			Symbol: firstSymbol,
		}
		for _, ref := range allRefs {
			var calleeSym trace.Symbol
			for _, ss := range stores {
				calleeSyms, err := ss.LookupSymbol(ctx, ref.SymbolName)
				if err != nil {
					log.Printf("Warning: failed to lookup callee symbol %q: %v", ref.SymbolName, err)
				}
				if len(calleeSyms) > 0 {
					// Prefer the definition in the call site's own file; a
					// same-name function elsewhere (mocks, other languages)
					// must not be shown as this callee's definition.
					if picked := trace.PickSymbolForFile(calleeSyms, ref.File); picked != nil {
						calleeSym = *picked
					} else {
						calleeSym = calleeSyms[0]
					}
					break
				}
			}
			if calleeSym.Name == "" {
				calleeSym = trace.Symbol{Name: ref.SymbolName}
			}
			result.Callees = append(result.Callees, trace.CalleeInfo{
				Symbol: calleeSym,
				CallSite: trace.CallSite{
					File:    ref.File,
					Line:    ref.Line,
					Context: ref.Context,
				},
			})
		}

		// Enrich with RPG
		symPtrs := []*trace.Symbol{result.Symbol}
		for i := range result.Callees {
			symPtrs = append(symPtrs, &result.Callees[i].Symbol)
		}
		s.enrichTraceSymbols(ctx, symPtrs...)

		data = result
	}

	output, err := encodeOutput(data, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", err)), nil
	}

	resultCount := 0
	if tr, ok := data.(trace.TraceResult); ok {
		resultCount = len(tr.Callees)
	}
	s.recordMCPStats(stats.TraceCallees, mcpOutputMode(compact, format), resultCount, output)
	return mcp.NewToolResultText(output), nil
}

// handleTraceGraph handles the grepai_trace_graph tool call.
func (s *Server) handleTraceGraph(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	symbolName, err := request.RequireString("symbol")
	if err != nil {
		return mcp.NewToolResultError("symbol parameter is required"), nil
	}

	depth := request.GetInt("depth", 2)
	if depth <= 0 {
		depth = 2
	}

	// Bound the graph size — hub symbols (_process, _ready) at depth >= 2
	// otherwise produce graphs far past tool token limits.
	limit := request.GetInt("limit", 50)
	if limit <= 0 {
		limit = 50
	}
	if limit > 300 {
		limit = 300
	}

	format := request.GetString("format", "json")
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))
	project := request.GetString("project", "")

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Workspace mode: merge call graphs across projects
	if workspace != "" {
		stores, loadErr := trace.LoadWorkspaceSymbolStores(ctx, workspace, project)
		if loadErr != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace symbol stores: %v", loadErr)), nil
		}
		defer trace.CloseSymbolStores(stores)

		merged := &trace.CallGraph{
			Root:  symbolName,
			Nodes: make(map[string]trace.Symbol),
			Edges: []trace.CallEdge{},
			Depth: depth,
		}
		edgeSeen := make(map[string]bool)

		for _, ss := range stores {
			graph, graphErr := ss.GetCallGraph(ctx, symbolName, depth)
			if graphErr != nil {
				continue
			}
			if graph.Truncated {
				merged.Truncated = true
			}
			for name, sym := range graph.Nodes {
				if _, exists := merged.Nodes[name]; !exists {
					merged.Nodes[name] = sym
				}
			}
			for _, edge := range graph.Edges {
				key := edge.Caller + "->" + edge.Callee
				if !edgeSeen[key] {
					merged.Edges = append(merged.Edges, edge)
					edgeSeen[key] = true
				}
			}
		}

		capCallGraph(merged, limit)

		result := trace.TraceResult{
			Query: symbolName,
			Mode:  "fast",
			Graph: merged,
		}

		output, encErr := encodeOutput(result, format)
		if encErr != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", encErr)), nil
		}
		return mcp.NewToolResultText(output), nil
	}

	// Single-project mode
	if s.projectRoot == "" {
		return mcp.NewToolResultError("trace requires a project context; use --workspace parameter or start mcp-serve from a project directory"), nil
	}

	symbolStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(s.projectRoot))
	if err := symbolStore.Load(ctx); err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load symbol index: %v. Run 'grepai watch' first", err)), nil
	}
	defer symbolStore.Close()

	symStats, err := symbolStore.GetStats(ctx)
	if err != nil || symStats.TotalSymbols == 0 {
		return mcp.NewToolResultError("symbol index is empty. Run 'grepai watch' first to build the index"), nil
	}

	graph, err := symbolStore.GetCallGraph(ctx, symbolName, depth)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to build call graph: %v", err)), nil
	}
	capCallGraph(graph, limit)

	result := trace.TraceResult{
		Query: symbolName,
		Mode:  "fast",
		Graph: graph,
	}

	// Enrich graph nodes with RPG
	if result.Graph != nil {
		// Collect symbols as pointers for enrichment, paired with their map keys
		type symEntry struct {
			name string
			sym  trace.Symbol
		}
		entries := make([]symEntry, 0, len(result.Graph.Nodes))
		symPtrs := make([]*trace.Symbol, 0, len(result.Graph.Nodes))
		for name, sym := range result.Graph.Nodes {
			entries = append(entries, symEntry{name: name, sym: sym})
			symPtrs = append(symPtrs, &entries[len(entries)-1].sym)
		}
		s.enrichTraceSymbols(ctx, symPtrs...)
		for _, e := range entries {
			result.Graph.Nodes[e.name] = e.sym
		}
	}

	output, err := encodeOutput(result, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", err)), nil
	}

	nodeCount := 0
	if result.Graph != nil {
		nodeCount = len(result.Graph.Nodes)
	}
	s.recordMCPStats(stats.TraceGraph, mcpOutputMode(false, format), nodeCount, output)
	return mcp.NewToolResultText(output), nil
}

func (s *Server) handleRefsReaders(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return s.handleRefsByKind(ctx, request, trace.RefKindRead)
}

func (s *Server) handleRefsWriters(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return s.handleRefsByKind(ctx, request, trace.RefKindWrite)
}

func (s *Server) handleRefsGraph(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	symbolName, err := request.RequireString("symbol")
	if err != nil {
		return mcp.NewToolResultError("symbol parameter is required"), nil
	}

	compact := request.GetBool("compact", false)
	format := request.GetString("format", "json")
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))
	project := request.GetString("project", "")

	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	var stores []trace.SymbolStore
	if workspace != "" {
		stores, err = trace.LoadWorkspaceSymbolStores(ctx, workspace, project)
		if err != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace symbol stores: %v", err)), nil
		}
		defer trace.CloseSymbolStores(stores)
	} else {
		if s.projectRoot == "" {
			return mcp.NewToolResultError("refs requires a project context; use --workspace parameter or start mcp-serve from a project directory"), nil
		}
		symbolStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(s.projectRoot))
		if err := symbolStore.Load(ctx); err != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to load symbol index: %v. Run 'grepai watch' first", err)), nil
		}
		defer symbolStore.Close()
		stats, err := symbolStore.GetStats(ctx)
		if err != nil || stats.TotalSymbols == 0 {
			return mcp.NewToolResultError("symbol index is empty. Run 'grepai watch' first to build the index"), nil
		}
		stores = []trace.SymbolStore{symbolStore}
	}

	readers := make([]RefUsage, 0)
	writers := make([]RefUsage, 0)
	for _, ss := range stores {
		r, err := ss.LookupReaders(ctx, symbolName)
		if err == nil {
			for _, ref := range r {
				readers = append(readers, RefUsage{
					Symbol: resolveRefCallerSymbol(ss, ctx, ref),
					Access: ref.Kind,
					AccessAt: trace.CallSite{
						File:    ref.File,
						Line:    ref.Line,
						Context: ref.Context,
					},
				})
			}
		}
		w, err := ss.LookupWriters(ctx, symbolName)
		if err == nil {
			for _, ref := range w {
				writers = append(writers, RefUsage{
					Symbol: resolveRefCallerSymbol(ss, ctx, ref),
					Access: ref.Kind,
					AccessAt: trace.CallSite{
						File:    ref.File,
						Line:    ref.Line,
						Context: ref.Context,
					},
				})
			}
		}
	}

	var data any
	if compact {
		rc := make([]RefUsageCompact, 0, len(readers))
		for _, usage := range readers {
			rc = append(rc, RefUsageCompact{
				Symbol: usage.Symbol,
				Access: usage.Access,
				AccessAt: CallSiteCompact{
					File: usage.AccessAt.File,
					Line: usage.AccessAt.Line,
				},
			})
		}
		wc := make([]RefUsageCompact, 0, len(writers))
		for _, usage := range writers {
			wc = append(wc, RefUsageCompact{
				Symbol: usage.Symbol,
				Access: usage.Access,
				AccessAt: CallSiteCompact{
					File: usage.AccessAt.File,
					Line: usage.AccessAt.Line,
				},
			})
		}
		data = map[string]any{
			"query":   symbolName,
			"kind":    "property",
			"mode":    "fast",
			"readers": rc,
			"writers": wc,
		}
	} else {
		data = map[string]any{
			"query":   symbolName,
			"kind":    "property",
			"mode":    "fast",
			"readers": readers,
			"writers": writers,
		}
	}

	output, err := encodeOutput(data, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", err)), nil
	}

	return mcp.NewToolResultText(output), nil
}

func (s *Server) handleRefsByKind(ctx context.Context, request mcp.CallToolRequest, kind string) (*mcp.CallToolResult, error) {
	symbolName, err := request.RequireString("symbol")
	if err != nil {
		return mcp.NewToolResultError("symbol parameter is required"), nil
	}

	compact := request.GetBool("compact", false)
	format := request.GetString("format", "json")
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))
	project := request.GetString("project", "")

	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Workspace mode
	if workspace != "" {
		stores, loadErr := trace.LoadWorkspaceSymbolStores(ctx, workspace, project)
		if loadErr != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace symbol stores: %v", loadErr)), nil
		}
		defer trace.CloseSymbolStores(stores)
		return s.handleRefsFromStores(ctx, symbolName, kind, compact, format, stores)
	}

	// Single-project mode
	if s.projectRoot == "" {
		return mcp.NewToolResultError("refs requires a project context; use --workspace parameter or start mcp-serve from a project directory"), nil
	}

	symbolStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(s.projectRoot))
	if err := symbolStore.Load(ctx); err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load symbol index: %v. Run 'grepai watch' first", err)), nil
	}
	defer symbolStore.Close()

	stats, err := symbolStore.GetStats(ctx)
	if err != nil || stats.TotalSymbols == 0 {
		return mcp.NewToolResultError("symbol index is empty. Run 'grepai watch' first to build the index"), nil
	}

	return s.handleRefsFromStores(ctx, symbolName, kind, compact, format, []trace.SymbolStore{symbolStore})
}

func (s *Server) handleRefsFromStores(ctx context.Context, symbolName string, kind string, compact bool, format string, stores []trace.SymbolStore) (*mcp.CallToolResult, error) {
	usages := make([]RefUsage, 0)

	for _, ss := range stores {
		var refs []trace.Reference
		var err error
		if kind == trace.RefKindWrite {
			refs, err = ss.LookupWriters(ctx, symbolName)
		} else {
			refs, err = ss.LookupReaders(ctx, symbolName)
		}
		if err != nil {
			log.Printf("Warning: failed to lookup refs of %q: %v", symbolName, err)
			continue
		}

		for _, ref := range refs {
			usages = append(usages, RefUsage{
				Symbol: resolveRefCallerSymbol(ss, ctx, ref),
				Access: ref.Kind,
				AccessAt: trace.CallSite{
					File:    ref.File,
					Line:    ref.Line,
					Context: ref.Context,
				},
			})
		}
	}

	label := "readers"
	if kind == trace.RefKindWrite {
		label = "writers"
	}

	var data any
	if compact {
		result := map[string]any{
			"query": symbolName,
			"kind":  "property",
			"mode":  "fast",
		}
		comp := make([]RefUsageCompact, 0, len(usages))
		for _, usage := range usages {
			comp = append(comp, RefUsageCompact{
				Symbol: usage.Symbol,
				Access: usage.Access,
				AccessAt: CallSiteCompact{
					File: usage.AccessAt.File,
					Line: usage.AccessAt.Line,
				},
			})
		}
		result[label] = comp
		data = result
	} else {
		result := map[string]any{
			"query": symbolName,
			"kind":  "property",
			"mode":  "fast",
		}
		result[label] = usages
		data = result
	}

	output, err := encodeOutput(data, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", err)), nil
	}

	return mcp.NewToolResultText(output), nil
}

func resolveRefCallerSymbol(ss trace.SymbolStore, ctx context.Context, ref trace.Reference) trace.Symbol {
	if ref.CallerName == "" || ref.CallerName == "<top-level>" {
		return trace.Symbol{Name: ref.CallerName, File: ref.CallerFile, Line: ref.CallerLine}
	}

	candidates, err := ss.LookupSymbol(ctx, ref.CallerName)
	if err != nil || len(candidates) == 0 {
		return trace.Symbol{Name: ref.CallerName, File: ref.CallerFile, Line: ref.CallerLine}
	}
	for _, sym := range candidates {
		if sym.File == ref.CallerFile {
			return sym
		}
	}

	return candidates[0]
}

// WorkspaceIndexStatus represents the status of a workspace index.
type WorkspaceIndexStatus struct {
	Workspace string                   `json:"workspace"`
	Projects  []WorkspaceProjectStatus `json:"projects"`
	Provider  string                   `json:"provider"`
	Model     string                   `json:"model"`
}

// WorkspaceProjectStatus represents the status of a single project in a workspace.
type WorkspaceProjectStatus struct {
	Name         string `json:"name"`
	Path         string `json:"path"`
	SymbolsReady bool   `json:"symbols_ready"`
	TotalSymbols int    `json:"total_symbols"`
}

// handleIndexStatus handles the grepai_index_status tool call.
func (s *Server) handleIndexStatus(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	format := request.GetString("format", "json")
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Workspace mode
	if workspace != "" {
		wsCfg, err := config.LoadWorkspaceConfig()
		if err != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace config: %v", err)), nil
		}
		if wsCfg == nil {
			return mcp.NewToolResultError("no workspaces configured"), nil
		}
		ws, err := wsCfg.GetWorkspace(workspace)
		if err != nil {
			return mcp.NewToolResultError(fmt.Sprintf("workspace not found: %v. %s", err, workspaceDiscoveryHint(wsCfg.ListWorkspaces()))), nil
		}

		wsStatus := WorkspaceIndexStatus{
			Workspace: ws.Name,
			Projects:  make([]WorkspaceProjectStatus, 0, len(ws.Projects)),
			Provider:  ws.Embedder.Provider,
			Model:     ws.Embedder.Model,
		}

		usePostgres := ws.Store.Backend == "postgres" && ws.Store.Postgres.DSN != ""
		for _, p := range ws.Projects {
			ps := WorkspaceProjectStatus{
				Name: p.Name,
				Path: p.Path,
			}
			var ss trace.SymbolStore
			if usePostgres {
				if pgStore, pgErr := trace.NewPostgresSymbolStore(ctx, ws.Store.Postgres.DSN, ws.Name, p.Name); pgErr == nil {
					ss = pgStore
				}
			}
			if ss == nil {
				ss = trace.NewGOBSymbolStore(config.GetSymbolIndexPath(p.Path))
			}
			if loadErr := ss.Load(ctx); loadErr == nil {
				if symbolStats, statsErr := ss.GetStats(ctx); statsErr == nil && symbolStats.TotalSymbols > 0 {
					ps.SymbolsReady = true
					ps.TotalSymbols = symbolStats.TotalSymbols
				}
				ss.Close()
			}
			wsStatus.Projects = append(wsStatus.Projects, ps)
		}

		output, err := encodeOutput(wsStatus, format)
		if err != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to encode status: %v", err)), nil
		}
		return mcp.NewToolResultText(output), nil
	}

	// Single-project mode
	if s.projectRoot == "" {
		return mcp.NewToolResultError("index status requires a project context; start mcp-serve from a project directory"), nil
	}

	// Load configuration
	cfg, err := config.Load(s.projectRoot)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load configuration: %v", err)), nil
	}

	// Initialize store
	st, err := s.createStore(ctx, cfg)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to initialize store: %v", err)), nil
	}
	defer st.Close()

	// Get stats
	stats, err := st.GetStats(ctx)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to get stats: %v", err)), nil
	}

	// Check symbol index
	symbolStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(s.projectRoot))
	symbolsReady := false
	if err := symbolStore.Load(ctx); err == nil {
		if symbolStats, err := symbolStore.GetStats(ctx); err == nil && symbolStats.TotalSymbols > 0 {
			symbolsReady = true
		}
		symbolStore.Close()
	}

	status := IndexStatus{
		TotalFiles:   stats.TotalFiles,
		TotalChunks:  stats.TotalChunks,
		IndexSize:    formatBytes(stats.IndexSize),
		LastUpdated:  stats.LastUpdated.Format("2006-01-02 15:04:05"),
		Provider:     cfg.Embedder.Provider,
		Model:        cfg.Embedder.Model,
		SymbolsReady: symbolsReady,
	}

	// Check RPG status
	rpgSt, _, _, rpgErr := s.tryLoadRPG(ctx)
	if rpgErr != nil && !errors.Is(rpgErr, rpg.ErrRPGIndexOutdated) {
		log.Printf("Warning: failed to load RPG status: %v", rpgErr)
	}
	if rpgSt != nil {
		status.RPGEnabled = true
		rpgStats := rpgSt.GetGraph().Stats()
		status.RPGNodes = rpgStats.TotalNodes
		status.RPGEdges = rpgStats.TotalEdges
		rpgSt.Close()
	}

	output, err := encodeOutput(status, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode status: %v", err)), nil
	}

	return mcp.NewToolResultText(output), nil
}

// handleListWorkspaces handles the grepai_list_workspaces tool call.
func (s *Server) handleListWorkspaces(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	format := request.GetString("format", "json")

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Load workspace configuration
	wsConfig, err := config.LoadWorkspaceConfig()
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace configuration: %v", err)), nil
	}
	if wsConfig == nil {
		return mcp.NewToolResultText("[]"), nil
	}

	// Build workspace list (workspace-level information only).
	type WorkspaceInfo struct {
		Name string `json:"name"`
	}

	names := wsConfig.ListWorkspaces()
	sort.Strings(names)

	workspaces := make([]WorkspaceInfo, 0, len(names))
	for _, name := range names {
		workspaces = append(workspaces, WorkspaceInfo{Name: name})
	}

	output, err := encodeOutput(workspaces, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode workspaces: %v", err)), nil
	}

	return mcp.NewToolResultText(output), nil
}

// handleListProjects handles the grepai_list_projects tool call.
func (s *Server) handleListProjects(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))
	if workspace == "" {
		return mcp.NewToolResultError("workspace parameter is required unless mcp-serve was started with --workspace"), nil
	}

	format := request.GetString("format", "json")

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Load workspace configuration
	wsConfig, err := config.LoadWorkspaceConfig()
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace configuration: %v", err)), nil
	}

	// Get specific workspace through GetWorkspace like the other paths so the
	// not-found message shares their shape (and a missing config file fails
	// as not-found instead of panicking on the nil map).
	wsEntry, wsErr := wsConfig.GetWorkspace(workspace)
	if wsErr != nil {
		return mcp.NewToolResultError(fmt.Sprintf("workspace not found: %v. %s", wsErr, workspaceDiscoveryHint(wsConfig.ListWorkspaces()))), nil
	}

	// Build projects list from wsEntry.Projects (slice of ProjectEntry)
	type ProjectInfo struct {
		Name string `json:"name"`
		Path string `json:"path"`
	}

	projects := make([]ProjectInfo, 0, len(wsEntry.Projects))
	for _, proj := range wsEntry.Projects {
		projects = append(projects, ProjectInfo{
			Name: proj.Name,
			Path: proj.Path,
		})
	}

	output, err := encodeOutput(projects, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode projects: %v", err)), nil
	}

	return mcp.NewToolResultText(output), nil
}

// createEmbedder creates an embedder based on configuration.
func (s *Server) createEmbedder(cfg *config.Config) (embedder.Embedder, error) {
	return embedder.NewFromConfig(cfg)
}

// createStore creates a vector store based on configuration.
func (s *Server) createStore(ctx context.Context, cfg *config.Config) (store.VectorStore, error) {
	switch cfg.Store.Backend {
	case "gob":
		indexPath := config.GetIndexPath(s.projectRoot)
		gobStore := store.NewGOBStore(indexPath)
		if err := gobStore.Load(ctx); err != nil {
			return nil, fmt.Errorf("failed to load index: %w", err)
		}
		return gobStore, nil
	case "postgres":
		return store.NewPostgresStore(ctx, cfg.Store.Postgres.DSN, s.projectRoot, cfg.Embedder.GetDimensions(), cfg.Embedder.CacheNamespace())
	case "qdrant":
		collectionName := cfg.Store.Qdrant.Collection
		if collectionName == "" {
			collectionName = store.SanitizeCollectionName(s.projectRoot)
		}
		return store.NewQdrantStore(ctx, cfg.Store.Qdrant.Endpoint, cfg.Store.Qdrant.Port, cfg.Store.Qdrant.UseTLS, collectionName, cfg.Store.Qdrant.APIKey, cfg.Embedder.GetDimensions())
	default:
		return nil, fmt.Errorf("unknown storage backend: %s", cfg.Store.Backend)
	}
}

// Serve starts the MCP server using stdio transport.
func (s *Server) Serve() error {
	// Create stdio server with title fix wrapper
	stdioServer := server.NewStdioServer(s.mcpServer)

	// Wrap stdout to intercept and fix responses
	fixedStdout := &titleFixWriter{Writer: os.Stdout}

	// Start listening with fixed stdout
	ctx := context.Background()
	return stdioServer.Listen(ctx, os.Stdin, fixedStdout)
}

// titleFixWriter wraps io.Writer to fix tool titles in responses
type titleFixWriter struct {
	Writer io.Writer
}

func (w *titleFixWriter) Write(p []byte) (n int, err error) {
	// Try to parse as JSON
	var data map[string]interface{}
	if err2 := json.Unmarshal(p, &data); err2 != nil {
		// Not valid JSON, write as-is
		return w.Writer.Write(p)
	}

	// Check if this is a tools/list response
	if result, ok := data["result"].(map[string]interface{}); ok {
		if tools, ok := result["tools"].([]interface{}); ok {
			// Fix each tool
			for _, toolIf := range tools {
				tool, ok := toolIf.(map[string]interface{})
				if !ok {
					continue
				}

				// 1. Move title from annotations to root
				if annotations, ok := tool["annotations"].(map[string]interface{}); ok {
					if title, ok := annotations["title"].(string); ok {
						tool["title"] = title
						delete(annotations, "title")
					}
				}

				// 2. Add $schema to inputSchema (required by Windsurf)
				if inputSchema, ok := tool["inputSchema"].(map[string]interface{}); ok {
					if _, hasSchema := inputSchema["$schema"]; !hasSchema {
						inputSchema["$schema"] = "http://json-schema.org/draft-07/schema#"
					}
				}
			}

			// Marshal back and write with newline
			fixed, _ := json.Marshal(data)
			fixed = append(fixed, '\n')
			return w.Writer.Write(fixed)
		}
	}

	// Write original data
	return w.Writer.Write(p)
}

// formatBytes formats bytes to human readable string.
func formatBytes(b int64) string {
	if b == 0 {
		return "N/A"
	}
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}

// tryLoadRPG attempts to load the RPG store. Returns nil values if RPG is disabled or unavailable.
func (s *Server) tryLoadRPG(ctx context.Context) (rpg.RPGStore, *rpg.QueryEngine, *rpg.ScopeSelection, error) {
	return s.tryLoadRPGForScope(ctx, "", "")
}

// tryLoadRPGForScope attempts to load the RPG store for a query scope. With a
// workspace, the shared rpg.LoadWorkspaceRPG loader resolves the project
// entries from the workspace config — RPG is configured per project — and the
// first project with RPG enabled and a non-empty index wins. Without a
// workspace, the server's own project root is used (single-project mode).
// Both paths go through the shared loaders in rpg/scope.go so the CLI and the
// MCP server read through one code path.
func (s *Server) tryLoadRPGForScope(ctx context.Context, workspaceName, projectName string) (rpg.RPGStore, *rpg.QueryEngine, *rpg.ScopeSelection, error) {
	if workspaceName != "" {
		return s.tryLoadWorkspaceRPG(ctx, workspaceName, projectName)
	}
	if s.projectRoot == "" {
		return nil, nil, nil, nil
	}
	store, qe, err := rpg.LoadLocalRPGForRoot(ctx, s.projectRoot)
	if errors.Is(err, rpg.ErrRPGIndexEmpty) {
		return nil, nil, nil, nil
	}
	return store, qe, nil, err
}

// tryLoadWorkspaceRPG maps the shared loader's sentinels to the MCP-facing
// contract: a disabled/empty workspace yields no enrichment (nil), not an
// error.
func (s *Server) tryLoadWorkspaceRPG(ctx context.Context, workspaceName, projectName string) (rpg.RPGStore, *rpg.QueryEngine, *rpg.ScopeSelection, error) {
	// Pre-resolve the workspace so an unknown name fails with the
	// self-correcting discovery hint, matching the other workspace MCP
	// paths; without a config (or on read errors) fall through and let the
	// shared loader produce its own diagnostics.
	wsCfg, cfgErr := config.LoadWorkspaceConfig()
	if cfgErr == nil && wsCfg != nil {
		if _, wsErr := wsCfg.GetWorkspace(workspaceName); wsErr != nil {
			return nil, nil, nil, fmt.Errorf("workspace not found: %v. %s", wsErr, workspaceDiscoveryHint(wsCfg.ListWorkspaces()))
		}
	}
	store, qe, sel, err := rpg.LoadWorkspaceRPG(ctx, workspaceName, projectName)
	if err != nil && errors.Is(err, rpg.ErrRPGIndexEmpty) {
		return nil, nil, nil, nil
	}
	return store, qe, sel, err
}

// rpgImplicitDisclosure wraps an RPG payload with the implicit-scope
// disclosure when the loader picked a project the caller did not name. The
// wrapper is additive: an explicit project call keeps the historical payload
// shape.
func rpgImplicitDisclosure(sel *rpg.ScopeSelection, key string, payload any) (any, bool) {
	if sel == nil || !sel.Implicit {
		return nil, false
	}
	return map[string]any{
		"scope": map[string]any{
			"workspace":  sel.Workspace,
			"project":    sel.Project,
			"implicit":   true,
			"disclosure": "no project parameter was given; the server picked this project implicitly (first non-empty RPG index). Pass project explicitly to target a specific project.",
		},
		key: payload,
	}, true
}

// handleRPGSearch handles the grepai_rpg_search tool call.
func (s *Server) handleRPGSearch(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	query, err := request.RequireString("query")
	if err != nil {
		return mcp.NewToolResultError("query parameter is required"), nil
	}

	scope := request.GetString("scope", "")
	kindsStr := request.GetString("kinds", "")
	limit := request.GetInt("limit", 10)
	format := request.GetString("format", "json")
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))
	project := request.GetString("project", "")

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Load RPG
	rpgSt, qe, sel, loadErr := s.tryLoadRPGForScope(ctx, workspace, project)
	if errors.Is(loadErr, rpg.ErrRPGIndexOutdated) {
		return mcp.NewToolResultError("RPG index is outdated; run 'grepai watch' to rebuild"), nil
	}
	if loadErr != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load RPG: %v", loadErr)), nil
	}
	if rpgSt == nil {
		return mcp.NewToolResultError("RPG is not enabled or index is empty"), nil
	}
	defer rpgSt.Close()

	// Parse kinds
	var kinds []rpg.NodeKind
	if kindsStr != "" {
		kindParts := strings.Split(kindsStr, ",")
		for _, k := range kindParts {
			k = strings.TrimSpace(k)
			switch k {
			case "area":
				kinds = append(kinds, rpg.KindArea)
			case "category":
				kinds = append(kinds, rpg.KindCategory)
			case "subcategory":
				kinds = append(kinds, rpg.KindSubcategory)
			case "file":
				kinds = append(kinds, rpg.KindFile)
			case "symbol":
				kinds = append(kinds, rpg.KindSymbol)
			case "chunk":
				kinds = append(kinds, rpg.KindChunk)
			default:
				return mcp.NewToolResultError(fmt.Sprintf("invalid kind: %s", k)), nil
			}
		}
	}

	// Build request
	req := rpg.SearchNodeRequest{
		Query: query,
		Scope: scope,
		Kinds: kinds,
		Limit: limit,
	}

	// Execute search
	results, err := qe.SearchNode(ctx, req)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("search failed: %v", err)), nil
	}

	// Encode output; an implicit project pick must be disclosed in-band so
	// the client can tell which project's graph answered.
	payload := any(results)
	if wrapped, disclosed := rpgImplicitDisclosure(sel, "results", results); disclosed {
		payload = wrapped
	}
	output, err := encodeOutput(payload, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", err)), nil
	}

	return mcp.NewToolResultText(output), nil
}

// handleRPGFetch handles the grepai_rpg_fetch tool call.
func (s *Server) handleRPGFetch(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	nodeID, err := request.RequireString("node_id")
	if err != nil {
		return mcp.NewToolResultError("node_id parameter is required"), nil
	}

	format := request.GetString("format", "json")
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))
	project := request.GetString("project", "")

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Load RPG
	rpgSt, qe, sel, loadErr := s.tryLoadRPGForScope(ctx, workspace, project)
	if errors.Is(loadErr, rpg.ErrRPGIndexOutdated) {
		return mcp.NewToolResultError("RPG index is outdated; run 'grepai watch' to rebuild"), nil
	}
	if loadErr != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load RPG: %v", loadErr)), nil
	}
	if rpgSt == nil {
		return mcp.NewToolResultError("RPG is not enabled or index is empty"), nil
	}
	defer rpgSt.Close()

	// Fetch node
	result, err := qe.FetchNode(ctx, rpg.FetchNodeRequest{NodeID: nodeID})
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("fetch failed: %v", err)), nil
	}

	if result == nil {
		return mcp.NewToolResultError(fmt.Sprintf("node not found: %s", nodeID)), nil
	}

	// Encode output; implicit project pick disclosed in-band.
	payload := any(result)
	if wrapped, disclosed := rpgImplicitDisclosure(sel, "result", result); disclosed {
		payload = wrapped
	}
	output, err := encodeOutput(payload, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode result: %v", err)), nil
	}

	return mcp.NewToolResultText(output), nil
}

// handleRPGExplore handles the grepai_rpg_explore tool call.
func (s *Server) handleRPGExplore(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	startNodeID, err := request.RequireString("start_node_id")
	if err != nil {
		return mcp.NewToolResultError("start_node_id parameter is required"), nil
	}

	direction := request.GetString("direction", "both")
	depth := request.GetInt("depth", 2)
	edgeTypesStr := request.GetString("edge_types", "")
	limit := request.GetInt("limit", 100)
	format := request.GetString("format", "json")
	workspace := s.resolveWorkspace(request.GetString("workspace", ""))
	project := request.GetString("project", "")

	// Validate format
	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}

	// Validate direction
	if direction != "forward" && direction != "reverse" && direction != "both" {
		return mcp.NewToolResultError("direction must be 'forward', 'reverse', or 'both'"), nil
	}

	// Load RPG
	rpgSt, qe, sel, loadErr := s.tryLoadRPGForScope(ctx, workspace, project)
	if errors.Is(loadErr, rpg.ErrRPGIndexOutdated) {
		return mcp.NewToolResultError("RPG index is outdated; run 'grepai watch' to rebuild"), nil
	}
	if loadErr != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load RPG: %v", loadErr)), nil
	}
	if rpgSt == nil {
		return mcp.NewToolResultError("RPG is not enabled or index is empty"), nil
	}
	defer rpgSt.Close()

	// Parse edge types
	var edgeTypes []rpg.EdgeType
	if edgeTypesStr != "" {
		edgeParts := strings.Split(edgeTypesStr, ",")
		for _, et := range edgeParts {
			et = strings.TrimSpace(et)
			switch et {
			case "feature_parent":
				edgeTypes = append(edgeTypes, rpg.EdgeFeatureParent)
			case "contains":
				edgeTypes = append(edgeTypes, rpg.EdgeContains)
			case "invokes":
				edgeTypes = append(edgeTypes, rpg.EdgeInvokes)
			case "imports":
				edgeTypes = append(edgeTypes, rpg.EdgeImports)
			case "maps_to_chunk":
				edgeTypes = append(edgeTypes, rpg.EdgeMapsToChunk)
			case "semantic_sim":
				edgeTypes = append(edgeTypes, rpg.EdgeSemanticSim)
			default:
				return mcp.NewToolResultError(fmt.Sprintf("invalid edge type: %s", et)), nil
			}
		}
	}

	// Build request
	req := rpg.ExploreRequest{
		StartNodeID: startNodeID,
		Direction:   direction,
		Depth:       depth,
		EdgeTypes:   edgeTypes,
		Limit:       limit,
	}

	// Execute exploration
	result, err := qe.Explore(ctx, req)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("explore failed: %v", err)), nil
	}

	if result == nil {
		return mcp.NewToolResultError(fmt.Sprintf("start node not found: %s", startNodeID)), nil
	}

	// Encode output; implicit project pick disclosed in-band.
	payload := any(result)
	if wrapped, disclosed := rpgImplicitDisclosure(sel, "result", result); disclosed {
		payload = wrapped
	}
	output, err := encodeOutput(payload, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode result: %v", err)), nil
	}

	return mcp.NewToolResultText(output), nil
}

// mcpOutputMode maps MCP compact/format params to a stats.OutputMode string.
func mcpOutputMode(compact bool, format string) stats.OutputMode {
	if compact {
		return stats.Compact
	}
	if format == "toon" {
		return stats.Toon
	}
	return stats.Full
}

// recordMCPStats fires a goroutine to record a stats entry without blocking.
func (s *Server) recordMCPStats(commandType, outputMode string, resultCount int, outputStr string) {
	if s.recorder == nil {
		return
	}
	entry := stats.Entry{
		Timestamp:    time.Now().UTC().Format(time.RFC3339),
		CommandType:  commandType,
		OutputMode:   outputMode,
		ResultCount:  resultCount,
		OutputTokens: embedder.EstimateTokens(outputStr),
		GrepTokens:   stats.GrepEquivalentTokens(resultCount),
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = s.recorder.Record(ctx, entry)
	}()
}

// handleStats handles the grepai_stats MCP tool call.
func (s *Server) handleStats(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	includeHistory := request.GetBool("history", false)
	limit := request.GetInt("limit", 30)

	statsFilePath := stats.StatsPath(s.projectRoot)
	entries, readErr := stats.ReadAll(statsFilePath)
	if readErr != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to read stats: %v", readErr)), nil
	}

	provider := ""
	if cfg, cfgErr := config.Load(s.projectRoot); cfgErr == nil {
		provider = cfg.Embedder.Provider
	}

	summary := stats.Summarize(entries, provider)

	if !includeHistory {
		output, encErr := encodeOutput(summary, "json")
		if encErr != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to encode stats: %v", encErr)), nil
		}
		return mcp.NewToolResultText(output), nil
	}

	days := stats.HistoryByDay(entries)
	if limit > 0 && len(days) > limit {
		days = days[:limit]
	}

	histResult := struct {
		Summary stats.Summary      `json:"summary"`
		History []stats.DaySummary `json:"history"`
	}{
		Summary: summary,
		History: days,
	}

	output, encErr := encodeOutput(histResult, "json")
	if encErr != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode stats: %v", encErr)), nil
	}
	return mcp.NewToolResultText(output), nil
}
