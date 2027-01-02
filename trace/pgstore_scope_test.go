package trace

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/yoanbernabeu/grepai/config"
)

// p2PGScopeDSN returns the loopback-only test DSN or stops the test.
func p2PGScopeDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatalf("GREPAI_POSTGRES_TEST_DSN must be a postgres URL")
	}
	if host := u.Hostname(); host != "127.0.0.1" && host != "::1" {
		t.Fatalf("refusing to run against non-loopback Postgres host %q", host)
	}
	if name := strings.TrimPrefix(u.Path, "/"); !strings.HasPrefix(name, "grepai_test_") {
		t.Fatalf("refusing to run against database %q (must start with grepai_test_)", name)
	}
	return dsn
}

func p2ScopeSuffix(t *testing.T) string {
	t.Helper()
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("random suffix: %v", err)
	}
	return hex.EncodeToString(b)
}

func p2DeletePGScopeRows(t *testing.T, ws string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, os.Getenv("GREPAI_POSTGRES_TEST_DSN"))
	if err != nil {
		t.Logf("cleanup: connect: %v", err)
		return
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `DELETE FROM grepai_workspace_indexes WHERE workspace = $1`, ws); err != nil {
		t.Logf("cleanup: delete rows for workspace %q: %v", ws, err)
	}
}

// p2SeedPGScopeProject persists one named symbol for a project so a store's
// contents identify the project it serves.
func p2SeedPGScopeProject(t *testing.T, ctx context.Context, dsn, ws, project string) {
	t.Helper()
	ss, err := NewPostgresSymbolStore(ctx, dsn, ws, project)
	if err != nil {
		t.Fatalf("NewPostgresSymbolStore(%s): %v", project, err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	syms := []Symbol{{Name: "Sym" + project, Kind: KindFunction, File: "main.go", Line: 10, Language: "go"}}
	if err := ss.SaveFileWithSignature(ctx, "main.go", "p2-scope-hash", NewRegexExtractor().Version(), syms, nil); err != nil {
		t.Fatalf("SaveFileWithSignature(%s): %v", project, err)
	}
	if err := ss.Persist(ctx); err != nil {
		t.Fatalf("Persist(%s): %v", project, err)
	}
}

func TestPostgresSymbolStoreExposesWorkspaceScope(t *testing.T) {
	dsn := p2PGScopeDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ws := "p2scope_" + p2ScopeSuffix(t)
	t.Cleanup(func() { p2DeletePGScopeRows(t, ws) })

	ss, err := NewPostgresSymbolStore(ctx, dsn, ws, "alpha")
	if err != nil {
		t.Fatalf("NewPostgresSymbolStore: %v", err)
	}
	t.Cleanup(func() { _ = ss.Close() })

	scope, ok := any(ss).(WorkspaceScope)
	if !ok {
		t.Fatalf("*PostgresSymbolStore must implement WorkspaceScope")
	}
	if got := scope.WorkspaceName(); got != ws {
		t.Fatalf("WorkspaceName() = %q, want %q", got, ws)
	}
	if got := scope.ProjectName(); got != "alpha" {
		t.Fatalf("ProjectName() = %q, want %q", got, "alpha")
	}
	if ss.readOnly {
		t.Fatalf("postgres symbol store must stay writable")
	}
	if err := ss.Load(ctx); err != nil {
		t.Fatalf("Load without a stored row: %v", err)
	}
}

func TestLoadWorkspaceSymbolStoresPostgresScope(t *testing.T) {
	dsn := p2PGScopeDSN(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	ws := "p2ws_" + p2ScopeSuffix(t)
	t.Cleanup(func() { p2DeletePGScopeRows(t, ws) })

	projects := []config.ProjectEntry{
		{Name: "alpha", Path: "/nonexistent/p2-scope/alpha"},
		{Name: "beta", Path: "/nonexistent/p2-scope/beta"},
	}
	for _, p := range projects {
		p2SeedPGScopeProject(t, ctx, dsn, ws, p.Name)
	}
	p2SaveScopeWorkspace(t, ws, "postgres", dsn, projects)

	t.Run("all projects are scoped to their own symbols", func(t *testing.T) {
		stores, err := LoadWorkspaceSymbolStores(ctx, ws, "")
		if err != nil {
			t.Fatalf("LoadWorkspaceSymbolStores: %v", err)
		}
		t.Cleanup(func() { CloseSymbolStores(stores) })
		if len(stores) != len(projects) {
			t.Fatalf("got %d stores, want %d", len(stores), len(projects))
		}
		for i, ss := range stores {
			scope, ok := ss.(WorkspaceScope)
			if !ok {
				t.Fatalf("store %d (%T) does not implement WorkspaceScope", i, ss)
			}
			want := projects[i].Name
			if scope.WorkspaceName() != ws || scope.ProjectName() != want {
				t.Fatalf("store %d scope = %q/%q, want %q/%q", i, scope.WorkspaceName(), scope.ProjectName(), ws, want)
			}
			syms, err := ss.LookupSymbol(ctx, "Sym"+want)
			if err != nil || len(syms) != 1 {
				t.Fatalf("store %d LookupSymbol(%q) = %d symbols, err %v", i, "Sym"+want, len(syms), err)
			}
		}
	})

	t.Run("project filter returns only that project", func(t *testing.T) {
		stores, err := LoadWorkspaceSymbolStores(ctx, ws, "beta")
		if err != nil {
			t.Fatalf("LoadWorkspaceSymbolStores(beta): %v", err)
		}
		t.Cleanup(func() { CloseSymbolStores(stores) })
		if len(stores) != 1 {
			t.Fatalf("got %d stores for project filter, want 1", len(stores))
		}
		scope, ok := stores[0].(WorkspaceScope)
		if !ok {
			t.Fatalf("filtered store (%T) does not implement WorkspaceScope", stores[0])
		}
		if scope.WorkspaceName() != ws || scope.ProjectName() != "beta" {
			t.Fatalf("filtered scope = %q/%q, want %q/beta", scope.WorkspaceName(), scope.ProjectName(), ws)
		}
	})
}

func p2SaveScopeWorkspace(t *testing.T, name, backend, dsn string, projects []config.ProjectEntry) {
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

func TestLoadWorkspaceSymbolStoresErrorPaths(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("postgres store creation failure is reported", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		ws := "p2wsfail_" + p2ScopeSuffix(t)
		p2SaveScopeWorkspace(t, ws, "postgres", "postgres://postgres@127.0.0.1:1/grepai_test_unused?sslmode=disable&connect_timeout=3",
			[]config.ProjectEntry{{Name: "alpha", Path: t.TempDir()}})
		stores, err := LoadWorkspaceSymbolStores(ctx, ws, "")
		if err == nil || !strings.Contains(err.Error(), "failed to create postgres symbol store") {
			t.Fatalf("expected postgres store creation error, got stores=%v err=%v", stores, err)
		}
	})

	t.Run("corrupt GOB index fails to load", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		projDir := t.TempDir()
		gobPath := config.GetSymbolIndexPath(projDir)
		if err := os.MkdirAll(filepath.Dir(gobPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(gobPath, []byte("not a gob stream"), 0o644); err != nil {
			t.Fatal(err)
		}
		ws := "p2wsgobfail_" + p2ScopeSuffix(t)
		p2SaveScopeWorkspace(t, ws, "gob", "", []config.ProjectEntry{{Name: "alpha", Path: projDir}})

		stores, err := LoadWorkspaceSymbolStores(ctx, ws, "")
		if err == nil || !strings.Contains(err.Error(), "failed to load symbol index for project alpha") {
			t.Fatalf("expected corrupt GOB load error, got stores=%v err=%v", stores, err)
		}
	})
}
