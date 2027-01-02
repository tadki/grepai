package trace

import (
	"context"
	"fmt"

	"github.com/yoanbernabeu/grepai/config"
)

// WorkspaceScope identifies the workspace and project a workspace symbol store
// serves, letting callers resolve per-project resources such as the RPG graph.
type WorkspaceScope interface {
	WorkspaceName() string
	ProjectName() string
}

// scopedSymbolStore adds the workspace/project identity to a project GOB store
// without changing the SymbolStore behavior of the inner store.
type scopedSymbolStore struct {
	SymbolStore
	workspace string
	project   string
}

func (s *scopedSymbolStore) WorkspaceName() string { return s.workspace }
func (s *scopedSymbolStore) ProjectName() string   { return s.project }

var (
	_ SymbolStore    = (*scopedSymbolStore)(nil)
	_ WorkspaceScope = (*scopedSymbolStore)(nil)
	_ WorkspaceScope = (*PostgresSymbolStore)(nil)
)

// LoadWorkspaceSymbolStores loads symbol stores for workspace projects (local GOB
// stores are opened read-only). If projectName is non-empty, only that project's
// store is loaded.
func LoadWorkspaceSymbolStores(ctx context.Context, workspaceName, projectName string) ([]SymbolStore, error) {
	wsCfg, err := config.LoadWorkspaceConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to load workspace config: %w", err)
	}
	if wsCfg == nil {
		return nil, fmt.Errorf("no workspaces configured; create one with: grepai workspace create <name>")
	}

	ws, err := wsCfg.GetWorkspace(workspaceName)
	if err != nil {
		return nil, err
	}
	projects, err := selectWorkspaceProjects(ws, workspaceName, projectName)
	if err != nil {
		return nil, err
	}

	wsName := ws.Name
	if wsName == "" {
		wsName = workspaceName
	}

	stores := make([]SymbolStore, 0, len(projects))
	for _, p := range projects {
		var ss SymbolStore
		if ws.Store.Backend == "postgres" && ws.Store.Postgres.DSN != "" {
			// Postgres-backed workspaces keep the symbol index in the shared
			// store too, so serving hosts don't need the project files
			// locally (workspace mode with a remote builder).
			pgStore, err := NewPostgresSymbolStore(ctx, ws.Store.Postgres.DSN, ws.Name, p.Name)
			if err != nil {
				CloseSymbolStores(stores)
				return nil, fmt.Errorf("failed to create postgres symbol store for project %s: %w", p.Name, err)
			}
			ss = pgStore
		} else {
			ss = &scopedSymbolStore{
				SymbolStore: NewReadOnlyGOBSymbolStore(config.GetSymbolIndexPath(p.Path)),
				workspace:   wsName,
				project:     p.Name,
			}
		}
		if err := ss.Load(ctx); err != nil {
			ss.Close()
			CloseSymbolStores(stores)
			return nil, fmt.Errorf("failed to load symbol index for project %s: %w", p.Name, err)
		}
		stores = append(stores, ss)
	}
	return stores, nil
}

func selectWorkspaceProjects(ws *config.Workspace, workspaceName, projectName string) ([]config.ProjectEntry, error) {
	if projectName == "" {
		return ws.Projects, nil
	}
	for _, p := range ws.Projects {
		if p.Name == projectName {
			return []config.ProjectEntry{p}, nil
		}
	}
	return nil, fmt.Errorf("project %q not found in workspace %q", projectName, workspaceName)
}

// CloseSymbolStores closes all symbol stores in the slice.
func CloseSymbolStores(stores []SymbolStore) {
	for _, s := range stores {
		s.Close()
	}
}
