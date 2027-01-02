package trace

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/yoanbernabeu/grepai/config"
)

func TestLoadWorkspaceSymbolStoresGOBScopeAndReadOnly(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("HOME", tmp)
	t.Setenv("USERPROFILE", tmp)

	projA := filepath.Join(tmp, "proj-a")
	if err := os.MkdirAll(filepath.Join(projA, ".grepai"), 0o755); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	ss := NewGOBSymbolStore(config.GetSymbolIndexPath(projA))
	if err := ss.SaveFile(ctx, "a.go", []Symbol{{Name: "ScopedSym", File: "a.go", Line: 1, Kind: KindFunction, Language: "go"}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := ss.Persist(ctx); err != nil {
		t.Fatal(err)
	}
	_ = ss.Close()

	wcfg := &config.WorkspaceConfig{
		Version: 1,
		Workspaces: map[string]config.Workspace{
			"scope-ws": {Name: "scope-ws", Projects: []config.ProjectEntry{{Name: "proj-a", Path: projA}}},
		},
	}
	if err := config.SaveWorkspaceConfig(wcfg); err != nil {
		t.Fatal(err)
	}

	stores, err := LoadWorkspaceSymbolStores(ctx, "scope-ws", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(stores) != 1 {
		t.Fatalf("expected 1 store, got %d", len(stores))
	}
	scope, ok := stores[0].(WorkspaceScope)
	if !ok {
		t.Fatalf("store does not implement WorkspaceScope: %T", stores[0])
	}
	if scope.WorkspaceName() != "scope-ws" || scope.ProjectName() != "proj-a" {
		t.Fatalf("unexpected scope: ws=%q proj=%q", scope.WorkspaceName(), scope.ProjectName())
	}
	// Interface methods still delegate to the underlying store.
	if st, err := stores[0].GetStats(ctx); err != nil || st.TotalSymbols != 1 {
		t.Fatalf("delegated GetStats failed: %+v err=%v", st, err)
	}
	found, err := stores[0].LookupSymbol(ctx, "ScopedSym")
	if err != nil || len(found) != 1 {
		t.Fatalf("delegated LookupSymbol failed: %+v err=%v", found, err)
	}
	CloseSymbolStores(stores)

	// Missing index in a second project must not create files on load.
	projB := filepath.Join(tmp, "proj-b")
	wcfg.Workspaces["scope-ws"] = config.Workspace{
		Name:     "scope-ws",
		Projects: []config.ProjectEntry{{Name: "proj-b", Path: projB}},
	}
	if err := config.SaveWorkspaceConfig(wcfg); err != nil {
		t.Fatal(err)
	}
	storesB, err := LoadWorkspaceSymbolStores(ctx, "scope-ws", "proj-b")
	if err != nil {
		t.Fatal(err)
	}
	CloseSymbolStores(storesB)
	if _, err := os.Stat(filepath.Join(projB, ".grepai", "symbols.gob")); !os.IsNotExist(err) {
		t.Fatalf("GOB workspace read created symbols.gob where none existed: %v", err)
	}
}

// A workspace yaml entry without a name: field must still label its GOB stores
// with the map key (workspace name), so trace enrichment resolves the right scope.
func TestLoadWorkspaceSymbolStoresGOBScopeFallsBackToMapKey(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	projDir := t.TempDir()
	ws := "p2nameless"
	raw := "version: 1\nworkspaces:\n  " + ws + ":\n    store:\n      backend: gob\n    projects:\n      - name: alpha\n        path: " + projDir + "\n"
	cfgPath, err := config.GetWorkspaceConfigPath()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(cfgPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	stores, err := LoadWorkspaceSymbolStores(context.Background(), ws, "")
	if err != nil {
		t.Fatalf("LoadWorkspaceSymbolStores: %v", err)
	}
	t.Cleanup(func() { CloseSymbolStores(stores) })
	if len(stores) != 1 {
		t.Fatalf("got %d stores, want 1", len(stores))
	}
	scope, ok := stores[0].(WorkspaceScope)
	if !ok {
		t.Fatalf("store (%T) must implement WorkspaceScope", stores[0])
	}
	if scope.WorkspaceName() != ws || scope.ProjectName() != "alpha" {
		t.Fatalf("scope = %q/%q, want %q/alpha", scope.WorkspaceName(), scope.ProjectName(), ws)
	}
}
