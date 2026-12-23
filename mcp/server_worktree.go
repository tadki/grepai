package mcp

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/search"
	"github.com/yoanbernabeu/grepai/store"
)

const (
	// wtReadyMarkerRel is the documents-only path of the first-scan-ready
	// marker (same literal the watch-worktrees writer uses); it must never
	// appear in chunks.
	wtReadyMarkerRel  = "__wt_ready__"
	wtReadyMarkerHash = "worktree-ready"

	wtDefaultScanRoot      = "/home/jerry/multica_workspaces"
	wtDefaultWorkspaceName = "Seed"

	// Stable error tokens an agent can match on.
	wtErrIndexing   = "worktree_indexing"
	wtErrNotIndexed = "worktree_not_indexed_or_recycled"
)

// worktreeScanRoots returns the directories a worktree parameter may resolve
// into; GREPAI_WORKTREE_SCAN_ROOT (comma-separated) overrides the default.
func worktreeScanRoots() []string {
	if raw := strings.TrimSpace(os.Getenv("GREPAI_WORKTREE_SCAN_ROOT")); raw != "" {
		var roots []string
		for _, part := range strings.Split(raw, ",") {
			if part = strings.TrimSpace(part); part != "" {
				roots = append(roots, part)
			}
		}
		if len(roots) > 0 {
			return roots
		}
	}
	return []string{wtDefaultScanRoot}
}

// resolveWorktreeRootPath normalizes a worktree parameter (the root itself or
// any path inside it) to the worktree root and enforces the scan-root
// allow-list purely lexically — no os.Stat — so a query still works when the
// directory exists only on the host that runs the indexer.
func resolveWorktreeRootPath(worktree string, scanRoots []string) (string, error) {
	trimmed := strings.TrimSpace(worktree)
	if trimmed == "" {
		return "", fmt.Errorf("worktree parameter is empty")
	}
	if strings.HasPrefix(trimmed, "workspace:") {
		return "", fmt.Errorf("worktree path must not carry the workspace: prefix: %q", trimmed)
	}
	// Checked on the raw input: filepath.Clean would silently repair the
	// exact shapes this guard exists to reject.
	if strings.HasSuffix(trimmed, "/workdir/") || strings.Contains(trimmed, "/workdir//") {
		return "", fmt.Errorf("cannot resolve the worktree root: empty path segment after /workdir/ in %q", trimmed)
	}

	cleaned := filepath.Clean(trimmed)
	if !filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("worktree path must be an absolute path: %q", trimmed)
	}
	slash := filepath.ToSlash(cleaned)

	// A path inside the worktree is normalized back to the worktree root:
	// <...>/workdir/<repo>/<anything> resolves to <...>/workdir/<repo>.
	if idx := strings.Index(slash, "/workdir/"); idx >= 0 {
		rest := slash[idx+len("/workdir/"):]
		segment := rest
		if end := strings.Index(rest, "/"); end >= 0 {
			segment = rest[:end]
		}
		slash = slash[:idx] + "/workdir/" + segment
	}

	for _, raw := range scanRoots {
		root := filepath.ToSlash(filepath.Clean(strings.TrimSpace(raw)))
		if root != "" && strings.HasPrefix(slash, root+"/") {
			return slash, nil
		}
	}
	return "", fmt.Errorf("worktree %q is not under any allowed scan root; allowed scan roots: %s", trimmed, strings.Join(scanRoots, ", "))
}

// normalizeWorktreeRelPath turns the path parameter into a relative slash
// path plus the prefix pushed down into the store: pathPrefix is always
// rootSlash + "/" (+ relSlash), so the root boundary never matches sibling
// directories. The value keeps the caller's trailing slash (src/ stays a
// prefix ending at the directory boundary); path.Clean is only used for the
// traversal check, not to rewrite the caller's value.
func normalizeWorktreeRelPath(pathParam, rootSlash string) (string, string, error) {
	rel, err := search.NormalizeProjectPathPrefix(pathParam, filepath.FromSlash(rootSlash))
	if err != nil {
		return "", "", fmt.Errorf("invalid path parameter: %w", err)
	}
	relSlash := filepath.ToSlash(rel)
	if relSlash != "" {
		cleaned := path.Clean(relSlash)
		if cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
			return "", "", fmt.Errorf("invalid path parameter: %q escapes the worktree root", pathParam)
		}
		if cleaned == "." {
			// "." and "./" address the worktree root itself: empty prefix.
			relSlash = ""
		} else {
			relSlash = strings.TrimPrefix(relSlash, "./")
			relSlash = strings.TrimPrefix(relSlash, "/")
		}
	}
	if relSlash == "" {
		return "", rootSlash + "/", nil
	}
	return relSlash, rootSlash + "/" + relSlash, nil
}

// wtRewriteFileHeader replaces the chunk content's leading "File: " line with
// the absolute worktree path so the returned content is directly openable.
func wtRewriteFileHeader(content, filePath string) string {
	if !strings.HasPrefix(content, "File: ") {
		return content
	}
	if idx := strings.Index(content, "\n"); idx >= 0 {
		return "File: " + filePath + content[idx:]
	}
	return "File: " + filePath
}

// handleWorktreeSearch serves grepai_search requests that carry a non-empty
// worktree parameter. It is fully separate from handleWorkspaceSearch and
// never mutates it: resolution is lexical, the __wt_ready__ marker gates the
// search, and recall runs on the worktree's own project id with the existing
// workspace hybrid config.
func (s *Server) handleWorktreeSearch(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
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
	pathParam := request.GetString("path", "")
	explicitWorkspace := strings.TrimSpace(request.GetString("workspace", ""))
	projectsStr := strings.TrimSpace(request.GetString("projects", ""))
	worktree := request.GetString("worktree", "")

	if format != "json" && format != "toon" {
		return mcp.NewToolResultError("format must be 'json' or 'toon'"), nil
	}
	if explicitWorkspace != "" {
		return mcp.NewToolResultError("worktree search cannot be combined with an explicit workspace parameter; omit workspace to search a worktree"), nil
	}
	if projectsStr != "" {
		return mcp.NewToolResultError("worktree search cannot be combined with the projects parameter; a worktree is always searched alone"), nil
	}

	rootSlash, err := resolveWorktreeRootPath(worktree, worktreeScanRoots())
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	if _, _, err := normalizeWorktreeRelPath(pathParam, rootSlash); err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}

	// The server-side default workspace (s.workspaceName) applies here; only
	// an explicitly passed workspace parameter is a conflict.
	wsName := s.workspaceName
	if wsName == "" {
		wsName = wtDefaultWorkspaceName
	}
	wsCfg, err := config.LoadWorkspaceConfig()
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to load workspace config: %v", err)), nil
	}
	if wsCfg == nil {
		return mcp.NewToolResultError("no workspaces configured"), nil
	}
	ws, err := wsCfg.GetWorkspace(wsName)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("workspace not found: %v. %s", err, workspaceDiscoveryHint(wsCfg.ListWorkspaces()))), nil
	}
	if err := config.ValidateWorkspaceBackend(ws); err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	if ws.Store.Backend != "postgres" {
		return mcp.NewToolResultError(fmt.Sprintf("worktree search requires the postgres backend; workspace %q uses %q", ws.Name, ws.Store.Backend)), nil
	}

	st, err := store.NewPostgresStore(ctx, ws.Store.Postgres.DSN, rootSlash, ws.Embedder.GetDimensions(), ws.Embedder.CacheNamespace())
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to open worktree store: %v", err)), nil
	}
	defer st.Close()

	// Status gate: without the ready marker nothing is searched, so stale
	// BM25 rows in the shared SQLite can never leak out of a worktree that is
	// mid-rebuild or already recycled.
	marker, err := st.GetDocument(ctx, rootSlash+"/"+wtReadyMarkerRel)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to check worktree index state: %v", err)), nil
	}
	if marker == nil {
		stats, statErr := st.GetStats(ctx)
		if statErr != nil {
			return mcp.NewToolResultError(fmt.Sprintf("failed to check worktree index state: %v", statErr)), nil
		}
		if stats.TotalFiles > 0 || stats.TotalChunks > 0 {
			return mcp.NewToolResultError(fmt.Sprintf("worktree %s is still being indexed (%s); retry shortly", rootSlash, wtErrIndexing)), nil
		}
		return mcp.NewToolResultError(fmt.Sprintf("worktree %s has no index (%s); it was never built or its directory was removed", rootSlash, wtErrNotIndexed)), nil
	}

	emb, err := s.createWorkspaceEmbedder(ws)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to initialize embedder: %v", err)), nil
	}
	defer emb.Close()

	_, pathPrefix, err := normalizeWorktreeRelPath(pathParam, rootSlash)
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	searcher := search.NewSearcher(st, emb, ws.EffectiveSearchConfig())
	results, err := searcher.Search(ctx, query, limit, pathPrefix)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("search failed: %v", err)), nil
	}

	var data any
	if compact {
		out := make([]SearchResultCompact, len(results))
		for i, r := range results {
			out[i] = SearchResultCompact{
				FilePath:  r.Chunk.FilePath,
				StartLine: r.Chunk.StartLine,
				EndLine:   r.Chunk.EndLine,
				Score:     r.Score,
			}
		}
		data = out
	} else {
		out := make([]SearchResult, len(results))
		for i, r := range results {
			out[i] = SearchResult{
				FilePath:  r.Chunk.FilePath,
				StartLine: r.Chunk.StartLine,
				EndLine:   r.Chunk.EndLine,
				Score:     r.Score,
				Content:   wtRewriteFileHeader(r.Chunk.Content, r.Chunk.FilePath),
			}
		}
		data = out
	}

	output, err := encodeOutput(data, format)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("failed to encode results: %v", err)), nil
	}
	return mcp.NewToolResultText(output), nil
}
