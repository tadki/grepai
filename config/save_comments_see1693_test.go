package config

import (
	"bytes"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// see1693KOLConfigYAML mirrors KingOfLikes' committed .grepai/config.yaml:
// a legacy watch.last_index_time, two comment lines at the end of the ignore
// list, and no security section.
const see1693KOLConfigYAML = `version: 1
embedder:
    provider: ollama
    model: nomic-embed-text
    endpoint: http://localhost:11434
    dimensions: 768
    parallelism: 4
store:
    backend: gob
chunking:
    size: 512
    overlap: 50
    custom_extensions:
        - .gd
framework_processing:
    enabled: true
    mode: auto
    node_path: node
    frameworks:
        vue:
            enabled: true
        svelte:
            enabled: false
        astro:
            enabled: false
        solid:
            enabled: false
watch:
    debounce_ms: 500
    last_index_time: 2026-10-14T20:39:30.546832824+08:00
    rpg_persist_interval_ms: 1000
    rpg_derived_debounce_ms: 300
    rpg_full_reconcile_interval_sec: 300
    rpg_max_dirty_files_per_batch: 128
search:
    boost:
        enabled: true
        penalties:
            - pattern: /tests/
              factor: 0.5
            - pattern: /test/
              factor: 0.5
            - pattern: __tests__
              factor: 0.5
            - pattern: _test.
              factor: 0.5
            - pattern: .test.
              factor: 0.5
            - pattern: .spec.
              factor: 0.5
            - pattern: test_
              factor: 0.5
            - pattern: /mocks/
              factor: 0.4
            - pattern: /mock/
              factor: 0.4
            - pattern: .mock.
              factor: 0.4
            - pattern: /fixtures/
              factor: 0.4
            - pattern: /testdata/
              factor: 0.4
            - pattern: /generated/
              factor: 0.4
            - pattern: .generated.
              factor: 0.4
            - pattern: .gen.
              factor: 0.4
            - pattern: .md
              factor: 0.6
            - pattern: /docs/
              factor: 0.6
        bonuses:
            - pattern: /src/
              factor: 1.1
            - pattern: /lib/
              factor: 1.1
            - pattern: /app/
              factor: 1.1
    hybrid:
        enabled: false
        k: 60
    dedup:
        enabled: true
trace:
    mode: fast
    enabled_languages:
        - .go
        - .js
        - .ts
        - .jsx
        - .tsx
        - .vue
        - .py
        - .php
        - .lua
        - .gd
        - .c
        - .h
        - .cpp
        - .hpp
        - .cc
        - .cxx
        - .hxx
        - .rs
        - .zig
        - .cs
        - .java
        - .fs
        - .fsx
        - .fsi
        - .pas
        - .dpr
    exclude_patterns:
        - '*_test.go'
        - '*.spec.ts'
        - '*.spec.js'
        - '*.test.ts'
        - '*.test.js'
        - __tests__/*
rpg:
    enabled: true
    feature_mode: local
    drift_threshold: 0.35
    max_traversal_depth: 3
    llm_provider: ollama
    llm_endpoint: http://192.168.1.210:11434/v1
    llm_timeout_ms: 8000
    feature_group_strategy: sample
update:
    check_on_startup: false
ignore:
    - .git
    - .grepai
    - node_modules
    - vendor
    - bin
    - dist
    - __pycache__
    - .venv
    - venv
    - .idea
    - .vscode
    - target
    - .zig-cache
    - zig-out
    - qdrant_storage
    - .dev
    # SEE-1686 S8：addons/godot_mcp 已拆库为独立规范检出（grepai 独立项目
    # godot-mcp），子模块挂载副本不再进 KOL 项目的语义索引。
    - addons/godot_mcp
`

// see1693GodotMCPConfigYAML mirrors godot-mcp's committed .grepai/config.yaml:
// six comment lines (nested key comments and list-item comments) and no
// watch.last_index_time.
const see1693GodotMCPConfigYAML = `version: 1
embedder:
    provider: ollama
    model: nomic-embed-text
    endpoint: http://localhost:11434
    dimensions: 768
    parallelism: 4
store:
    backend: gob
chunking:
    size: 512
    overlap: 50
    # 差异 1（对照 gqt 模板）：登记 .gd 扩展名（口径参照 KOL 的
    # .grepai/config.yaml）——本仓的 addon 侧生产源码（command_router.gd 等）
    # 是 .gd 文件，需进入切分与索引。
    custom_extensions:
        - .gd
framework_processing:
    enabled: true
    mode: auto
    node_path: node
    frameworks:
        # 差异 2：本仓没有 Vue 前端（gqt 有），显式关闭避免无意义的框架扫描。
        vue:
            enabled: false
        svelte:
            enabled: false
        astro:
            enabled: false
        solid:
            enabled: false
watch:
    debounce_ms: 500
    rpg_persist_interval_ms: 1000
    rpg_derived_debounce_ms: 300
    rpg_full_reconcile_interval_sec: 300
    rpg_max_dirty_files_per_batch: 128
search:
    boost:
        enabled: true
        penalties:
            - pattern: /tests/
              factor: 0.5
            - pattern: /test/
              factor: 0.5
            - pattern: __tests__
              factor: 0.5
            - pattern: _test.
              factor: 0.5
            - pattern: .test.
              factor: 0.5
            - pattern: .spec.
              factor: 0.5
            - pattern: test_
              factor: 0.5
            - pattern: /mocks/
              factor: 0.4
            - pattern: /mock/
              factor: 0.4
            - pattern: .mock.
              factor: 0.4
            - pattern: /fixtures/
              factor: 0.4
            - pattern: /testdata/
              factor: 0.4
            - pattern: /generated/
              factor: 0.4
            - pattern: .generated.
              factor: 0.4
            - pattern: .gen.
              factor: 0.4
            - pattern: .md
              factor: 0.6
            - pattern: /docs/
              factor: 0.6
        bonuses:
            - pattern: /src/
              factor: 1.1
            - pattern: /lib/
              factor: 1.1
            - pattern: /app/
              factor: 1.1
    hybrid:
        enabled: false
        k: 60
    dedup:
        enabled: true
trace:
    mode: fast
    enabled_languages:
        - .go
        - .js
        - .ts
        - .jsx
        - .tsx
        - .vue
        - .py
        - .php
        - .lua
        - .gd
        - .c
        - .h
        - .cpp
        - .hpp
        - .cc
        - .cxx
        - .hxx
        - .rs
        - .zig
        - .cs
        - .java
        - .fs
        - .fsx
        - .fsi
        - .pas
        - .dpr
    exclude_patterns:
        - '*_test.go'
        - '*.spec.ts'
        - '*.spec.js'
        - '*.test.ts'
        - '*.test.js'
        - __tests__/*
rpg:
    enabled: true
    feature_mode: local
    drift_threshold: 0.35
    max_traversal_depth: 3
    llm_provider: ollama
    llm_endpoint: http://192.168.1.210:11434/v1
    llm_timeout_ms: 8000
    feature_group_strategy: sample
update:
    check_on_startup: false
ignore:
    - .git
    - .grepai
    - node_modules
    - vendor
    - bin
    - dist
    # 差异 3：本仓特有目录——vitest 生成的 wrapper 与 stryker 临时目录都是
    # gitignored 派生物，不进索引。
    - launch/tests/.vitest-gen
    - .stryker-tmp
    - __pycache__
    - .venv
    - venv
    - .idea
    - .vscode
    - target
    - .zig-cache
    - zig-out
    - qdrant_storage
`

// see1693AllCommentKindsYAML carries one fixture per comment placement the
// Save contract must preserve: file head, above a nested key, line-end, and
// before a list item.
const see1693AllCommentKindsYAML = `# 文件头注释：第一行
# 文件头注释：第二行
version: 1
embedder:
    provider: ollama  # 行尾注释：provider
    model: nomic-embed-text
    # 嵌套键上方注释
    endpoint: http://127.0.0.1:11434
watch:
    debounce_ms: 500
ignore:
    # 列表项前注释
    - .git
    - node_modules
`

func see1693WriteFixture(t *testing.T, root, content string) {
	t.Helper()
	if err := os.MkdirAll(GetConfigDir(root), 0o755); err != nil {
		t.Fatalf("mkdir .grepai: %v", err)
	}
	if err := os.WriteFile(GetConfigPath(root), []byte(content), 0o644); err != nil {
		t.Fatalf("write fixture config: %v", err)
	}
}

func see1693CommentLines(data []byte) []string {
	var out []string
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") {
			out = append(out, trimmed)
		}
	}
	return out
}

func assertSee1693CommentsPreserved(t *testing.T, before, after []byte) {
	t.Helper()
	want := see1693CommentLines(before)
	got := see1693CommentLines(after)
	if len(want) == 0 {
		t.Fatalf("fixture must carry comment lines, got none")
	}
	if len(got) != len(want) {
		t.Fatalf("comment count changed: before=%d after=%d\nbefore=%v\nafter=%v", len(want), len(got), want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("comment line %d changed:\nbefore: %q\nafter:  %q", i, want[i], got[i])
		}
	}
}

// see1693ConfigBytes renders a config the way Load would canonicalize it, so
// round-trip equality ignores nil-vs-empty slice differences.
func see1693ConfigBytes(t *testing.T, cfg *Config) []byte {
	t.Helper()
	data, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal config for comparison: %v", err)
	}
	return data
}

// TestSee1693ConfigSavePreservesCommentsKOLFixture pins §SPEC-004 on the KOL
// fixture: every comment survives Save, the legacy last_index_time stays in
// the file, security.allow round-trips, and Load(Save(c)) equals c.
func TestSee1693ConfigSavePreservesCommentsKOLFixture(t *testing.T) {
	root := t.TempDir()
	see1693WriteFixture(t, root, see1693KOLConfigYAML)
	before, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	cfg, err := Load(root)
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	cfg.Security.Allow = []string{"docs/internal.md"}

	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	after, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("re-read config: %v", err)
	}

	assertSee1693CommentsPreserved(t, before, after)

	if !strings.Contains(string(after), "2026-10-14T20:39:30") {
		t.Fatalf("legacy watch.last_index_time must stay in the file, got:\n%s", string(after))
	}
	if !strings.Contains(string(after), "docs/internal.md") {
		t.Fatalf("security.allow entry missing from saved file, got:\n%s", string(after))
	}

	reloaded, err := Load(root)
	if err != nil {
		t.Fatalf("reload saved config: %v", err)
	}
	if !reflect.DeepEqual(reloaded.Security.Allow, []string{"docs/internal.md"}) {
		t.Fatalf("security.allow must round-trip, got %v", reloaded.Security.Allow)
	}
	if !bytes.Equal(see1693ConfigBytes(t, reloaded), see1693ConfigBytes(t, cfg)) {
		t.Fatalf("Load(Save(c)) must equal c")
	}
}

// TestSee1693ConfigSavePreservesCommentsGodotMCPFixture pins §SPEC-004 on the
// godot-mcp fixture: a pure Load→Save round trip keeps all six comment lines
// and yields an equal config.
func TestSee1693ConfigSavePreservesCommentsGodotMCPFixture(t *testing.T) {
	root := t.TempDir()
	see1693WriteFixture(t, root, see1693GodotMCPConfigYAML)
	before, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	if got := len(see1693CommentLines(before)); got != 6 {
		t.Fatalf("fixture must carry the 6 committed comment lines, got %d", got)
	}

	cfg, err := Load(root)
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	after, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("re-read config: %v", err)
	}

	assertSee1693CommentsPreserved(t, before, after)

	reloaded, err := Load(root)
	if err != nil {
		t.Fatalf("reload saved config: %v", err)
	}
	if !bytes.Equal(see1693ConfigBytes(t, reloaded), see1693ConfigBytes(t, cfg)) {
		t.Fatalf("Load(Save(c)) must equal c")
	}
}

// TestSee1693ConfigSavePreservesAllCommentKinds pins §SPEC-004's comment
// placements: file head, above a nested key, line-end, and before a list
// item. A changed scalar value must update in place while its line-end
// comment survives.
func TestSee1693ConfigSavePreservesAllCommentKinds(t *testing.T) {
	root := t.TempDir()
	see1693WriteFixture(t, root, see1693AllCommentKindsYAML)
	before, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	cfg, err := Load(root)
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	cfg.Embedder.Model = "changed-model"

	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	after, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("re-read config: %v", err)
	}

	assertSee1693CommentsPreserved(t, before, after)
	if !strings.Contains(string(after), "changed-model") {
		t.Fatalf("changed embedder.model must be written, got:\n%s", string(after))
	}
	if !strings.Contains(string(after), "行尾注释：provider") {
		t.Fatalf("line-end comment must survive a save, got:\n%s", string(after))
	}
}

// TestSee1693ConfigSaveListMutationKeepsElementComments pins §SPEC-004's
// list branch: adding and removing elements of the ignore list must keep the
// comments of surviving elements (the two SEE-1686 lines sit above one
// element), admit the added element, and drop the removed element together
// with its own comment.
func TestSee1693ConfigSaveListMutationKeepsElementComments(t *testing.T) {
	root := t.TempDir()
	see1693WriteFixture(t, root, see1693KOLConfigYAML)
	before, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	cfg, err := Load(root)
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	updated := make([]string, 0, len(cfg.Ignore)+1)
	for _, entry := range cfg.Ignore {
		if entry == "vendor" {
			continue
		}
		updated = append(updated, entry)
	}
	updated = append(updated, ".cache")
	cfg.Ignore = updated

	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	after, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("re-read config: %v", err)
	}

	assertSee1693CommentsPreserved(t, before, after)

	if !strings.Contains(string(after), "- .cache") {
		t.Fatalf("added ignore entry missing from saved file, got:\n%s", string(after))
	}
	if strings.Contains(string(after), "- vendor") {
		t.Fatalf("removed ignore entry must be gone, got:\n%s", string(after))
	}
	if !strings.Contains(string(after), "- addons/godot_mcp") {
		t.Fatalf("surviving ignore entry missing from saved file, got:\n%s", string(after))
	}

	reloaded, err := Load(root)
	if err != nil {
		t.Fatalf("reload saved config: %v", err)
	}
	if !reflect.DeepEqual(reloaded.Ignore, updated) {
		t.Fatalf("ignore list must round-trip, want %v got %v", updated, reloaded.Ignore)
	}
}

// TestSee1693ConfigSaveCorruptExistingFailsLoud pins the corrupt-file guard:
// saving onto an existing config that does not parse must fail instead of
// silently clobbering the file with fresh defaults.
func TestSee1693ConfigSaveCorruptExistingFailsLoud(t *testing.T) {
	root := t.TempDir()
	see1693WriteFixture(t, root, "embedder: [broken")
	cfg := DefaultConfig()
	if err := cfg.Save(root); err == nil {
		t.Fatalf("save onto a corrupt config must fail")
	} else if !strings.Contains(err.Error(), "failed to merge into existing config") {
		t.Fatalf("error must name the merge failure, got %v", err)
	}
}

// TestSee1693ConfigSaveUnreadableExistingFailsLoud pins the read guard: an
// existing config that cannot be read must abort the save.
func TestSee1693ConfigSaveUnreadableExistingFailsLoud(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("chmod-based unreadable-file simulation is POSIX-only; windows fails at the write-open stage instead")
	}
	if os.Getuid() == 0 {
		t.Skip("permission-based counterexample is ineffective for root")
	}
	root := t.TempDir()
	see1693WriteFixture(t, root, "version: 1\n")
	if err := os.Chmod(GetConfigPath(root), 0o000); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(GetConfigPath(root), 0o644) })

	cfg := DefaultConfig()
	if err := cfg.Save(root); err == nil {
		t.Fatalf("save onto an unreadable config must fail")
	} else if !strings.Contains(err.Error(), "failed to read existing config file") {
		t.Fatalf("error must name the read failure, got %v", err)
	}
}

// TestSee1693ConfigSaveNonMappingExistingFallsBack pins the fallback: an
// existing file whose root is not a mapping cannot carry comments, so the
// save writes the plain fresh bytes.
func TestSee1693ConfigSaveNonMappingExistingFallsBack(t *testing.T) {
	root := t.TempDir()
	see1693WriteFixture(t, root, "just a scalar string")
	cfg := DefaultConfig()
	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("read saved config: %v", err)
	}
	want, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal reference: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("non-mapping existing file must fall back to a plain marshal")
	}
}

// TestSee1693ConfigSaveNewFileBehaviorUnchanged pins §SPEC-004's
// file-absent branch: saving into a directory with no config.yaml must
// produce exactly the same bytes as before (a plain marshal), and the result
// must load back into the saved config.
func TestSee1693ConfigSaveNewFileBehaviorUnchanged(t *testing.T) {
	root := t.TempDir()
	cfg := DefaultConfig()
	if Exists(root) {
		t.Fatalf("fixture dir must start without a config")
	}

	want, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal reference: %v", err)
	}
	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("read saved config: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("fresh-file save must stay a plain marshal")
	}

	reloaded, err := Load(root)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	// Defaults are filled by Load (a marshaled zero means "use the default"),
	// so equality is asserted on identity fields rather than strict struct
	// equality here; the strict Load(Save(c)) == c pin lives in the fixture
	// tests whose values are already production-shaped.
	if reloaded.Version != cfg.Version ||
		reloaded.Embedder.Provider != cfg.Embedder.Provider ||
		reloaded.Embedder.Model != cfg.Embedder.Model ||
		reloaded.Store.Backend != cfg.Store.Backend ||
		reloaded.Chunking.Size != cfg.Chunking.Size ||
		reloaded.Watch.DebounceMs != cfg.Watch.DebounceMs ||
		!reflect.DeepEqual(reloaded.Ignore, cfg.Ignore) {
		t.Fatalf("fresh-file save must round-trip identity fields")
	}
}
