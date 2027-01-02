package config

import (
	"testing"

	"gopkg.in/yaml.v3"
)

// Companion finding to P1: search-boost.md documents that `search.boost` can
// be customized or disabled, but EffectiveSearchConfig overwrites the
// workspace's own boost block with the defaults, so workspace and worktree
// searches cannot honor it.

func p1EffectiveSearchFromYAML(t *testing.T, searchBlock string) SearchConfig {
	t.Helper()
	raw := `
version: 1
workspaces:
  Seed:
    name: Seed
    search:
` + searchBlock + `    projects:
      - name: proj
        path: /tmp/proj
`
	var cfg WorkspaceConfig
	if err := yaml.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	ws := cfg.Workspaces["Seed"]
	return ws.EffectiveSearchConfig()
}

func TestP1_EffectiveSearchConfig_HonorsBoostDisabled(t *testing.T) {
	sc := p1EffectiveSearchFromYAML(t, "      boost:\n        enabled: false\n")
	if sc.Boost.Enabled {
		t.Fatalf("workspace search.boost.enabled=false is ignored: effective boost is enabled with %d penalties and %d bonuses",
			len(sc.Boost.Penalties), len(sc.Boost.Bonuses))
	}
}

func TestP1_EffectiveSearchConfig_HonorsCustomBoostRules(t *testing.T) {
	sc := p1EffectiveSearchFromYAML(t, `      boost:
        enabled: true
        penalties:
          - pattern: "/vendor/"
            factor: 0.3
`)
	if len(sc.Boost.Penalties) != 1 || sc.Boost.Penalties[0].Pattern != "/vendor/" || sc.Boost.Penalties[0].Factor != 0.3 {
		t.Fatalf("workspace custom search.boost penalties are ignored: effective penalties = %+v", sc.Boost.Penalties)
	}
}

func TestP1_EffectiveSearchConfig_BoostInputMatrix(t *testing.T) {
	def := DefaultConfig().Search.Boost
	cases := []struct {
		name        string
		searchBlock string
		wantEnabled bool
		wantPen     int
		wantBon     int
		wantPattern string
	}{
		{
			name:        "no boost key: defaults apply",
			searchBlock: "      hybrid:\n        enabled: false\n",
			wantEnabled: true, wantPen: len(def.Penalties), wantBon: len(def.Bonuses), wantPattern: "/tests/",
		},
		{
			name:        "boost enabled false: boost off",
			searchBlock: "      boost:\n        enabled: false\n",
			wantEnabled: false, wantPen: 0, wantBon: 0,
		},
		{
			name:        "custom rules: honored verbatim",
			searchBlock: "      boost:\n        enabled: true\n        penalties:\n          - pattern: \"/vendor/\"\n            factor: 0.3\n        bonuses:\n          - pattern: \"/core/\"\n            factor: 1.2\n",
			wantEnabled: true, wantPen: 1, wantBon: 1, wantPattern: "/vendor/",
		},
		{
			name:        "boost enabled true without rules: enabled with empty rule set",
			searchBlock: "      boost:\n        enabled: true\n",
			wantEnabled: true, wantPen: 0, wantBon: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sc := p1EffectiveSearchFromYAML(t, tc.searchBlock)
			if sc.Boost.Enabled != tc.wantEnabled {
				t.Errorf("Boost.Enabled = %v, want %v", sc.Boost.Enabled, tc.wantEnabled)
			}
			if len(sc.Boost.Penalties) != tc.wantPen || len(sc.Boost.Bonuses) != tc.wantBon {
				t.Fatalf("rules = %d penalties / %d bonuses, want %d / %d", len(sc.Boost.Penalties), len(sc.Boost.Bonuses), tc.wantPen, tc.wantBon)
			}
			if tc.wantPattern != "" && sc.Boost.Penalties[0].Pattern != tc.wantPattern {
				t.Errorf("first penalty pattern = %q, want %q", sc.Boost.Penalties[0].Pattern, tc.wantPattern)
			}
		})
	}
}

// Go literals that build a Workspace without YAML must keep a non-zero Boost.
func TestP1_EffectiveSearchConfig_KeepsGoLiteralBoost(t *testing.T) {
	ws := Workspace{Name: "Seed", Search: SearchConfig{Boost: BoostConfig{
		Enabled:   true,
		Penalties: []BoostRule{{Pattern: "/vendor/", Factor: 0.3}},
	}}}
	sc := ws.EffectiveSearchConfig()
	if !sc.Boost.Enabled || len(sc.Boost.Penalties) != 1 || sc.Boost.Penalties[0].Pattern != "/vendor/" || sc.Boost.Penalties[0].Factor != 0.3 {
		t.Fatalf("Go-literal boost was overwritten: %+v", sc.Boost)
	}
}

// Save/load round-trips must never turn default boost off for a workspace
// whose config merely gained a search.hybrid block from SaveWorkspaceConfig.
func TestP1_EffectiveSearchConfig_SaveLoadRoundTripKeepsDefaults(t *testing.T) {
	cases := []struct {
		name string
		ws   Workspace
	}{
		{"no search section at all", Workspace{Name: "Seed"}},
		{"hybrid configured but boost never configured", Workspace{Name: "Seed", Search: SearchConfig{Hybrid: HybridConfig{
			Enabled: true, K: 60, Backend: HybridBackendFTS5, SqlitePath: "/x/seed_fts.sqlite",
		}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			cleanup := setTestHomeDir(t, home)
			defer cleanup()

			for hop := 1; hop <= 2; hop++ {
				cfg := &WorkspaceConfig{Version: 1, Workspaces: map[string]Workspace{"Seed": tc.ws}}
				if err := SaveWorkspaceConfig(cfg); err != nil {
					t.Fatalf("hop %d save: %v", hop, err)
				}
				loaded, err := LoadWorkspaceConfig()
				if err != nil || loaded == nil {
					t.Fatalf("hop %d load: %v", hop, err)
				}
				ws := loaded.Workspaces["Seed"]
				tc.ws = ws // next hop re-saves what was loaded
				sc := ws.EffectiveSearchConfig()
				def := DefaultConfig().Search.Boost
				if !sc.Boost.Enabled || len(sc.Boost.Penalties) != len(def.Penalties) || len(sc.Boost.Bonuses) != len(def.Bonuses) {
					t.Fatalf("hop %d: default boost lost after round-trip: enabled=%v penalties=%d bonuses=%d",
						hop, sc.Boost.Enabled, len(sc.Boost.Penalties), len(sc.Boost.Bonuses))
				}
			}
		})
	}
}

func TestP1_EffectiveSearchConfig_RoundTripKeepsCustomBoost(t *testing.T) {
	home := t.TempDir()
	cleanup := setTestHomeDir(t, home)
	defer cleanup()

	cfg := &WorkspaceConfig{Version: 1, Workspaces: map[string]Workspace{
		"Seed": {Name: "Seed", Search: SearchConfig{Boost: BoostConfig{
			Enabled:   true,
			Penalties: []BoostRule{{Pattern: "/vendor/", Factor: 0.3}},
		}, Hybrid: HybridConfig{Enabled: true, K: 60}}},
	}}
	if err := SaveWorkspaceConfig(cfg); err != nil {
		t.Fatalf("save: %v", err)
	}
	loaded, err := LoadWorkspaceConfig()
	if err != nil || loaded == nil {
		t.Fatalf("load: %v", err)
	}
	ws := loaded.Workspaces["Seed"]
	sc := ws.EffectiveSearchConfig()
	if !sc.Boost.Enabled || len(sc.Boost.Penalties) != 1 || sc.Boost.Penalties[0].Pattern != "/vendor/" || sc.Boost.Penalties[0].Factor != 0.3 {
		t.Fatalf("custom boost lost after round-trip: %+v", sc.Boost)
	}
}
