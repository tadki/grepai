package config

import (
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestWorkspaceSearchConfig_YAML(t *testing.T) {
	raw := `
version: 1
workspaces:
  Seed:
    name: Seed
    store:
      backend: postgres
      postgres:
        dsn: postgres://x@localhost:5435/grepai
    embedder:
      provider: ollama
      model: qwen3-embedding:0.6b
      dimensions: 1024
    search:
      hybrid:
        enabled: true
        k: 60
        backend: fts5
        sqlite_path: /tmp/seed_fts.sqlite
    projects:
      - name: proj
        path: /tmp/proj
`
	var cfg WorkspaceConfig
	if err := yaml.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	ws := cfg.Workspaces["Seed"]
	if !ws.Search.Hybrid.Enabled {
		t.Fatal("search.hybrid.enabled not parsed")
	}
	if ws.Search.Hybrid.Backend != HybridBackendFTS5 {
		t.Errorf("backend = %q", ws.Search.Hybrid.Backend)
	}
	if ws.Search.Hybrid.SqlitePath != "/tmp/seed_fts.sqlite" {
		t.Errorf("sqlite_path = %q", ws.Search.Hybrid.SqlitePath)
	}
}

func TestEffectiveSearchConfig_Defaults(t *testing.T) {
	ws := Workspace{Name: "Seed"}
	ws.Search.Hybrid = HybridConfig{Enabled: true}
	sc := ws.EffectiveSearchConfig()

	if sc.Hybrid.Backend != HybridBackendNative {
		t.Errorf("unset backend must default to native, got %q", sc.Hybrid.Backend)
	}
	if sc.Hybrid.K != 60 {
		t.Errorf("unset k must default to 60, got %f", sc.Hybrid.K)
	}
	if !sc.Boost.Enabled {
		t.Error("boost defaults must be applied")
	}
}

func TestEffectiveSearchConfig_FTS5DefaultPath(t *testing.T) {
	home := t.TempDir()
	cleanup := setTestHomeDir(t, home)
	defer cleanup()

	ws := Workspace{Name: "Seed"}
	ws.Search.Hybrid = HybridConfig{Enabled: true, Backend: HybridBackendFTS5}
	sc := ws.EffectiveSearchConfig()

	want := filepath.Join(home, ".cache", "grepai-hybrid", "seed_fts.sqlite")
	if sc.Hybrid.SqlitePath != want {
		t.Errorf("default sqlite path = %q, want %q", sc.Hybrid.SqlitePath, want)
	}
}

func TestEffectiveSearchConfig_DisabledLeavesHybridZero(t *testing.T) {
	ws := Workspace{Name: "Seed"}
	sc := ws.EffectiveSearchConfig()
	if sc.Hybrid.Enabled {
		t.Error("hybrid must stay disabled without config")
	}
}

func TestDefaultHybridSqlitePath_EmptyWorkspace(t *testing.T) {
	home := t.TempDir()
	cleanup := setTestHomeDir(t, home)
	defer cleanup()

	if got, want := DefaultHybridSqlitePath(""), filepath.Join(home, ".cache", "grepai-hybrid", "project_fts.sqlite"); got != want {
		t.Errorf("empty workspace path = %q, want %q", got, want)
	}
}

func TestWorkspaceRoundTrip_PreservesSearch(t *testing.T) {
	home := t.TempDir()
	cleanup := setTestHomeDir(t, home)
	defer cleanup()

	cfg := &WorkspaceConfig{
		Version: 1,
		Workspaces: map[string]Workspace{
			"Seed": {
				Name: "Seed",
				Search: SearchConfig{Hybrid: HybridConfig{
					Enabled: true, K: 60, Backend: HybridBackendFTS5, SqlitePath: "/x/fts.sqlite",
				}},
			},
		},
	}
	if err := SaveWorkspaceConfig(cfg); err != nil {
		t.Fatalf("save: %v", err)
	}
	loaded, err := LoadWorkspaceConfig()
	if err != nil || loaded == nil {
		t.Fatalf("load: %v", err)
	}
	got := loaded.Workspaces["Seed"].Search.Hybrid
	if !got.Enabled || got.Backend != HybridBackendFTS5 || got.SqlitePath != "/x/fts.sqlite" {
		t.Errorf("search round-trip lost fields: %+v", got)
	}
	// File exists where expected
	if _, err := os.Stat(filepath.Join(home, ".grepai", "workspace.yaml")); err != nil {
		t.Errorf("workspace file missing: %v", err)
	}
}
