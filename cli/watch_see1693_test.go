package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/rpg"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/trace"
	"github.com/yoanbernabeu/grepai/watcher"
)

// see1693StateFileRel is the runtime state file location under the project
// root, kept as a literal so the test compiles against the baseline too.
const see1693StateFileRel = ".grepai/watch_state.yaml"

// see1693CommentedConfigYAML is a tracked-style config with a comment, the
// shape watch used to destroy on every index run.
const see1693CommentedConfigYAML = `# watch must never rewrite this file (SEE-1693 fixture)
version: 1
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
trace:
    enabled_languages:
        - .go
ignore:
    - .grepai
    - node_modules
`

func see1693OverwriteConfig(t *testing.T, root, content string) {
	t.Helper()
	if err := os.MkdirAll(config.GetConfigDir(root), 0o755); err != nil {
		t.Fatalf("mkdir .grepai: %v", err)
	}
	if err := os.WriteFile(config.GetConfigPath(root), []byte(content), 0o644); err != nil {
		t.Fatalf("overwrite config.yaml: %v", err)
	}
}

func see1693ReadConfigBytes(t *testing.T, root string) []byte {
	t.Helper()
	data, err := os.ReadFile(config.GetConfigPath(root))
	if err != nil {
		t.Fatalf("read config.yaml: %v", err)
	}
	return data
}

func see1693AssertConfigUntouched(t *testing.T, root string, before []byte) {
	t.Helper()
	after := see1693ReadConfigBytes(t, root)
	if !bytes.Equal(before, after) {
		t.Fatalf("config.yaml must stay byte-identical across watch activity")
	}
}

func see1693ReadStateLastIndexTime(t *testing.T, root string) time.Time {
	t.Helper()
	lastIndexTime, err := config.LoadWatchState(root)
	if err != nil {
		t.Fatalf("load watch state file: %v", err)
	}
	return lastIndexTime
}

// see1693RunWatchUntilReady runs the single-project watch and stops it right
// after the initial scan completed (onReady cancels the context), so no
// wall-clock sleeps are involved.
func see1693RunWatchUntilReady(t *testing.T, root string, emb embedder.Embedder, bgChild bool, onStats watchStatsObserver) {
	t.Helper()
	ready := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- watchProjectWithEventObserver(ctx, root, emb, bgChild,
			func() {
				cancel()
				close(ready)
			},
			nil, nil, nil, nil, nil, onStats)
	}()
	select {
	case werr := <-errCh:
		if werr != nil && !errors.Is(werr, context.Canceled) && !strings.Contains(werr.Error(), "context") {
			t.Fatalf("watch exited with unexpected error: %v", werr)
		}
		// The watch returned on its own, so onReady never runs: waiting on
		// ready would block forever. Return here and let the caller's
		// assertions decide whether that early exit is acceptable.
		return
	case <-time.After(30 * time.Second):
		t.Fatalf("watch did not stop within 30s")
	}
	<-ready
}

func see1693LastSkippedCount(logText string) (int, bool) {
	re := regexp.MustCompile(`Initial scan complete: .* (\d+) skipped`)
	matches := re.FindAllStringSubmatch(logText, -1)
	if len(matches) == 0 {
		return 0, false
	}
	last := matches[len(matches)-1]
	var n int
	for _, c := range last[1] {
		n = n*10 + int(c-'0')
	}
	return n, true
}

// TestSee1693HandleFileEvent_IndexesChangedFileAndAdvancesState is the
// SEE-1693 rewrite of the former
// TestHandleFileEvent_IndexesChangedFileAndUpdatesSymbols: a changed file
// must still trigger embedding and symbol extraction, the bookkeeping write
// must advance, and the timestamp now lands in watch_state.yaml.
func TestSee1693HandleFileEvent_IndexesChangedFileAndAdvancesState(t *testing.T) {
	ctx := context.Background()
	projectRoot := t.TempDir()

	srcPath := filepath.Join(projectRoot, "main.go")
	if err := os.WriteFile(srcPath, []byte("package main\n\nfunc real() {}\n"), 0o644); err != nil {
		t.Fatalf("failed to create source file: %v", err)
	}

	ignoreMatcher, err := indexer.NewIgnoreMatcher(projectRoot, []string{}, "", nil)
	if err != nil {
		t.Fatalf("failed to create ignore matcher: %v", err)
	}

	emb := &countingEmbedder{}
	scanner := indexer.NewScanner(projectRoot, ignoreMatcher)
	chunker := indexer.NewChunker(512, 50)
	vecStore := store.NewGOBStore(filepath.Join(projectRoot, "index.gob"))
	idx := indexer.NewIndexer(projectRoot, vecStore, emb, chunker, scanner, time.Time{})

	// Seed old hash to force NeedsReindex == true.
	fileInfo, err := scanner.ScanFile("main.go")
	if err != nil || fileInfo == nil {
		t.Fatalf("failed to scan source file: %v", err)
	}
	if err := vecStore.SaveDocument(ctx, store.Document{
		Path:    "main.go",
		Hash:    "old-hash",
		ModTime: time.Unix(fileInfo.ModTime, 0),
	}); err != nil {
		t.Fatalf("failed to seed old document: %v", err)
	}

	symbolStore := trace.NewGOBSymbolStore(filepath.Join(projectRoot, "symbols.gob"))
	defer symbolStore.Close()

	lastWrite := time.Time{}
	handleFileEvent(
		ctx,
		idx,
		scanner,
		trace.NewRegexExtractor(),
		symbolStore,
		nil,
		nil,
		[]string{".go"},
		projectRoot,
		&lastWrite,
		nil,
		watcher.FileEvent{Type: watcher.EventModify, Path: "main.go"},
		nil,
		nil,
	)

	if emb.embedCalls == 0 && emb.embedBatchCalls == 0 {
		t.Fatal("expected changed file to trigger embedding")
	}
	if lastWrite.IsZero() {
		t.Fatal("expected bookkeeping write timestamp to be updated")
	}
	got := see1693ReadStateLastIndexTime(t, projectRoot)
	if got.IsZero() {
		t.Fatal("expected changed file to advance watch_state.yaml last_index_time")
	}

	realSymbols, err := symbolStore.LookupSymbol(ctx, "real")
	if err != nil {
		t.Fatalf("failed to lookup real symbol: %v", err)
	}
	if len(realSymbols) == 0 {
		t.Fatal("expected symbols to be extracted and saved for changed file")
	}
}

// TestSee1693HandleFileEventWritesStateFileNotConfig pins the event-path
// bookkeeping: indexing an event must advance .grepai/watch_state.yaml and
// leave .grepai/config.yaml byte-identical.
func TestSee1693HandleFileEventWritesStateFileNotConfig(t *testing.T) {
	root := t.TempDir()
	ctx, idx, scanner, extractor, symStore, encoder, vecStore, _ := buildEventRuntime(t, root)
	see1693OverwriteConfig(t, root, see1693CommentedConfigYAML)
	before := see1693ReadConfigBytes(t, root)

	cfg, err := config.Load(root)
	if err != nil {
		t.Fatalf("load fixture config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "a.go"), []byte("package main\n\nfunc aa2() {}\n"), 0o644); err != nil {
		t.Fatalf("modify a.go: %v", err)
	}

	lastWrite := time.Time{}
	handleFileEvent(ctx, idx, scanner, extractor, symStore, encoder, vecStore,
		cfg.Trace.EnabledLanguages, root, &lastWrite, newRPGRealtimeManager(16),
		watcher.FileEvent{Type: watcher.EventModify, Path: "a.go"}, nil, nil)

	see1693AssertConfigUntouched(t, root, before)

	got := see1693ReadStateLastIndexTime(t, root)
	if got.IsZero() {
		t.Fatalf("watch_state.yaml must carry a non-zero last_index_time after indexing")
	}
}

// TestSee1693HandleFileEventStateWriteThrottled pins the 30-second throttle:
// a second event inside the window must not rewrite the state file.
func TestSee1693HandleFileEventStateWriteThrottled(t *testing.T) {
	root := t.TempDir()
	ctx, idx, scanner, extractor, symStore, encoder, vecStore, _ := buildEventRuntime(t, root)
	see1693OverwriteConfig(t, root, see1693CommentedConfigYAML)
	before := see1693ReadConfigBytes(t, root)

	cfg, err := config.Load(root)
	if err != nil {
		t.Fatalf("load fixture config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "b.go"), []byte("package main\n\nfunc bb() {}\n"), 0o644); err != nil {
		t.Fatalf("write b.go: %v", err)
	}

	lastWrite := time.Time{}
	handleFileEvent(ctx, idx, scanner, extractor, symStore, encoder, vecStore,
		cfg.Trace.EnabledLanguages, root, &lastWrite, newRPGRealtimeManager(16),
		watcher.FileEvent{Type: watcher.EventModify, Path: "a.go"}, nil, nil)

	statePath := filepath.Join(root, filepath.FromSlash(see1693StateFileRel))
	first, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read state file after first event: %v", err)
	}

	lastWrite = time.Now()
	if err := os.WriteFile(filepath.Join(root, "b.go"), []byte("package main\n\nfunc bb2() {}\n"), 0o644); err != nil {
		t.Fatalf("modify b.go: %v", err)
	}
	handleFileEvent(ctx, idx, scanner, extractor, symStore, encoder, vecStore,
		cfg.Trace.EnabledLanguages, root, &lastWrite, newRPGRealtimeManager(16),
		watcher.FileEvent{Type: watcher.EventModify, Path: "b.go"}, nil, nil)

	second, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read state file after throttled event: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("throttled event must not rewrite watch_state.yaml")
	}
	see1693AssertConfigUntouched(t, root, before)
}

// TestSee1693HandleFileEventNoConfigProjectGetsNoConfigFile pins §SPEC-005:
// a project without .grepai/config.yaml must gain only the state file, never
// a generated config.
func TestSee1693HandleFileEventNoConfigProjectGetsNoConfigFile(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	if err := os.WriteFile(filepath.Join(root, "a.go"), []byte("package main\n\nfunc aa() {}\n"), 0o644); err != nil {
		t.Fatalf("write a.go: %v", err)
	}

	ignore, err := indexer.NewIgnoreMatcher(root, []string{}, "", nil)
	if err != nil {
		t.Fatalf("ignore: %v", err)
	}
	scanner := indexer.NewScanner(root, ignore)
	chunker := indexer.NewChunker(512, 50)
	vecStore := store.NewGOBStore(config.GetIndexPath(root))
	idx := indexer.NewIndexer(root, vecStore, &noOpEmbedder{}, chunker, scanner, time.Time{})
	extractor := trace.NewRegexExtractor()
	symStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(root))
	rpgStore := rpg.NewGOBRPGStore(config.GetRPGIndexPath(root))
	encoder := rpg.NewRPGEncoder(rpgStore, rpg.NewLocalExtractor(), root, rpg.RPGEncoderConfig{})

	cfg := config.DefaultConfig()
	cfg.Trace.EnabledLanguages = []string{".go"}

	if err := os.WriteFile(filepath.Join(root, "a.go"), []byte("package main\n\nfunc aa2() {}\n"), 0o644); err != nil {
		t.Fatalf("modify a.go: %v", err)
	}

	lastWrite := time.Time{}
	handleFileEvent(ctx, idx, scanner, extractor, symStore, encoder, vecStore,
		cfg.Trace.EnabledLanguages, root, &lastWrite, newRPGRealtimeManager(16),
		watcher.FileEvent{Type: watcher.EventModify, Path: "a.go"}, nil, nil)

	if config.Exists(root) {
		t.Fatalf("watch must not generate .grepai/config.yaml for a configless project")
	}
	got := see1693ReadStateLastIndexTime(t, root)
	if got.IsZero() {
		t.Fatalf("watch_state.yaml must still be written for a configless project")
	}
}

// TestSee1693RuntimeInitWatchStateSaveFail pins the workspace fail-loud
// bookkeeping branch (§SPEC-002): when the state file cannot be written, the
// project initialization must abort with an error naming the stage.
func TestSee1693RuntimeInitWatchStateSaveFail(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("permission-based counterexample is ineffective for root")
	}
	base := t.TempDir()
	proj := filepath.Join(base, "proj")
	if err := os.MkdirAll(filepath.Join(proj, ".grepai"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(proj, "main.go"), []byte("package main\n\nfunc savedFail() {}\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	cfg := config.DefaultConfig()
	if err := cfg.Save(proj); err != nil {
		t.Fatalf("save: %v", err)
	}
	// An existing read-only watch_state.yaml blocks exactly the state write:
	// everything before it (config load, scan, symbol persist) still works.
	statePath := filepath.Join(proj, ".grepai", "watch_state.yaml")
	if err := os.WriteFile(statePath, []byte("last_index_time: 2026-01-01T00:00:00Z\n"), 0o644); err != nil {
		t.Fatalf("seed state file: %v", err)
	}
	if err := os.Chmod(statePath, 0o400); err != nil {
		t.Fatalf("chmod state file: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(statePath, 0o644) })

	ws := runtimeTestWorkspace(base, []config.ProjectEntry{{Name: "ro", Path: proj}})
	shared := store.NewGOBStore(filepath.Join(base, "shared.gob"))
	if _, _, err := initializeWorkspaceRuntimes(context.Background(), ws, &noOpEmbedder{}, shared, true); err == nil ||
		!strings.Contains(err.Error(), "failed to save watch state") {
		t.Fatalf("watch state save failure must abort loudly, err=%v", err)
	}
}

// TestSee1693WorkspaceConfiglessProjectNoConfigGenerated pins §SPEC-005 on
// the workspace initial-scan path: a project without a config must end up
// with only the state file.
func TestSee1693WorkspaceConfiglessProjectNoConfigGenerated(t *testing.T) {
	base := t.TempDir()
	proj := filepath.Join(base, "proj")
	if err := os.MkdirAll(proj, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(proj, "main.go"), []byte("package main\n\nfunc cfgless() {}\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	ws := runtimeTestWorkspace(base, []config.ProjectEntry{{Name: "cfgless", Path: proj}})
	shared := store.NewGOBStore(filepath.Join(base, "shared.gob"))
	restoreLog := captureCliLog(t)
	if _, _, err := initializeWorkspaceRuntimes(context.Background(), ws, &noOpEmbedder{}, shared, true); err != nil {
		t.Fatalf("initializeWorkspaceRuntimes: %v", err)
	}
	_ = restoreLog

	if config.Exists(proj) {
		t.Fatalf("workspace init must not generate .grepai/config.yaml for a configless project")
	}
	got := see1693ReadStateLastIndexTime(t, proj)
	if got.IsZero() {
		t.Fatalf("workspace init must write watch_state.yaml, got zero time")
	}
}

// TestSee1693WatchProjectCorruptStateFailsLoad pins the single-project
// fail-loud read: a present-but-corrupt state file must abort the watch
// startup instead of silently resetting the bookkeeping.
func TestSee1693WatchProjectCorruptStateFailsLoad(t *testing.T) {
	root := t.TempDir()
	see1693OverwriteConfig(t, root, see1693CommentedConfigYAML)
	if err := os.MkdirAll(config.GetConfigDir(root), 0o755); err != nil {
		t.Fatalf("mkdir .grepai: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(see1693StateFileRel)), []byte("last_index_time: [not-a-timestamp"), 0o644); err != nil {
		t.Fatalf("write corrupt state: %v", err)
	}

	// Bound the call: a watcher that starts instead of failing fast would
	// otherwise run forever and wedge the whole test binary.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- watchProjectWithEventObserver(ctx, root, &noOpEmbedder{}, true, nil, nil, nil, nil, nil, nil, nil)
	}()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatalf("corrupt watch state must abort watch startup")
		}
		if !strings.Contains(err.Error(), "failed to load watch state") {
			t.Fatalf("error must name the state load failure, got %v", err)
		}
	case <-time.After(15 * time.Second):
		cancel()
		t.Fatalf("corrupt watch state must fail fast instead of starting the watcher")
	}
}

// TestSee1693WatchProjectStateWriteFailureWarns pins the single-project
// write semantics: a failing state write is logged and the watcher keeps
// running (matching the previous config-save warning behavior).
func TestSee1693WatchProjectStateWriteFailureWarns(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("permission-based counterexample is ineffective for root")
	}
	root := t.TempDir()
	see1693OverwriteConfig(t, root, see1693CommentedConfigYAML)
	statePath := filepath.Join(root, filepath.FromSlash(see1693StateFileRel))
	if err := os.WriteFile(statePath, []byte("last_index_time: 2026-01-01T00:00:00Z\n"), 0o644); err != nil {
		t.Fatalf("seed state file: %v", err)
	}
	if err := os.Chmod(statePath, 0o400); err != nil {
		t.Fatalf("chmod state file: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(statePath, 0o644) })
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\n\nfunc real() {}\n"), 0o644); err != nil {
		t.Fatalf("write main.go: %v", err)
	}

	restoreLog := captureCliLog(t)
	see1693RunWatchUntilReady(t, root, &noOpEmbedder{}, true, nil)
	if !strings.Contains(restoreLog(), "Warning: failed to save watch state") {
		t.Fatalf("failing state write during initial scan must be logged as a warning")
	}
}

// TestSee1693HandleFileEventStateWriteFailureWarns pins the event-path
// write semantics: a failing state write is logged and event handling
// completes without aborting the watcher.
func TestSee1693HandleFileEventStateWriteFailureWarns(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("permission-based counterexample is ineffective for root")
	}
	root := t.TempDir()
	ctx, idx, scanner, extractor, symStore, encoder, vecStore, _ := buildEventRuntime(t, root)
	statePath := filepath.Join(root, filepath.FromSlash(see1693StateFileRel))
	if err := os.WriteFile(statePath, []byte("last_index_time: 2026-01-01T00:00:00Z\n"), 0o644); err != nil {
		t.Fatalf("seed state file: %v", err)
	}
	if err := os.Chmod(statePath, 0o400); err != nil {
		t.Fatalf("chmod state file: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(statePath, 0o644) })

	cfg, err := config.Load(root)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "a.go"), []byte("package main\n\nfunc aa2() {}\n"), 0o644); err != nil {
		t.Fatalf("modify a.go: %v", err)
	}

	restoreLog := captureCliLog(t)
	lastWrite := time.Time{}
	handleFileEvent(ctx, idx, scanner, extractor, symStore, encoder, vecStore,
		cfg.Trace.EnabledLanguages, root, &lastWrite, newRPGRealtimeManager(16),
		watcher.FileEvent{Type: watcher.EventModify, Path: "a.go"}, nil, nil)

	if lastWrite.IsZero() {
		t.Fatalf("bookkeeping throttle timestamp must advance even when the write fails")
	}
	if !strings.Contains(restoreLog(), "Warning: failed to save watch state") {
		t.Fatalf("a failing state write on the event path must be logged as a warning")
	}
}

// TestSee1693WorkspaceCorruptStateFailsLoad pins the workspace fail-loud
// read: a corrupt state file must abort the project initialization with the
// stage named.
func TestSee1693WorkspaceCorruptStateFailsLoad(t *testing.T) {
	base := t.TempDir()
	proj := filepath.Join(base, "proj")
	if err := os.MkdirAll(filepath.Join(proj, ".grepai"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(proj, "main.go"), []byte("package main\n\nfunc corrupt() {}\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	cfg := config.DefaultConfig()
	if err := cfg.Save(proj); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := os.WriteFile(filepath.Join(proj, ".grepai", "watch_state.yaml"), []byte("last_index_time: [not-a-timestamp"), 0o644); err != nil {
		t.Fatalf("write corrupt state: %v", err)
	}

	ws := runtimeTestWorkspace(base, []config.ProjectEntry{{Name: "corrupt", Path: proj}})
	shared := store.NewGOBStore(filepath.Join(base, "shared.gob"))
	if _, _, err := initializeWorkspaceRuntimes(context.Background(), ws, &noOpEmbedder{}, shared, true); err == nil {
		t.Fatalf("corrupt watch state must abort workspace init")
	} else if !strings.Contains(err.Error(), "config stage: failed to load watch state") {
		t.Fatalf("error must name the stage and state load failure, got %v", err)
	}
}

// TestSee1693WatchProjectConfigYamlUntouched pins §SPEC-001/§SPEC-003 on the
// single-project chain: a full watch run over a KOL-shaped config (comments,
// legacy last_index_time) must leave the file byte-identical while the
// runtime timestamp lands in watch_state.yaml.
func TestSee1693WatchProjectConfigYamlUntouched(t *testing.T) {
	root := t.TempDir()
	see1693OverwriteConfig(t, root, see1693CommentedConfigYAML)
	before := see1693ReadConfigBytes(t, root)
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\n\nfunc real() {}\n"), 0o644); err != nil {
		t.Fatalf("write main.go: %v", err)
	}

	see1693RunWatchUntilReady(t, root, &noOpEmbedder{}, true, nil)

	see1693AssertConfigUntouched(t, root, before)

	got := see1693ReadStateLastIndexTime(t, root)
	if got.IsZero() {
		t.Fatalf("watch_state.yaml must carry a non-zero last_index_time after the initial scan")
	}
}

// TestSee1693WatchProjectSecondRunSkipsViaStateFile pins §SPEC-002: the
// second run skips unchanged files through the persisted timestamp; once the
// state file is removed, the skip disappears (proving the state file, not
// the config, carries the bookkeeping).
func TestSee1693WatchProjectSecondRunSkipsViaStateFile(t *testing.T) {
	root := t.TempDir()
	see1693OverwriteConfig(t, root, see1693CommentedConfigYAML)
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\n\nfunc real() {}\n"), 0o644); err != nil {
		t.Fatalf("write main.go: %v", err)
	}

	see1693RunWatchUntilReady(t, root, &noOpEmbedder{}, true, nil)
	if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(see1693StateFileRel))); err != nil {
		t.Fatalf("state file missing after first run: %v", err)
	}

	restoreLog := captureCliLog(t)
	see1693RunWatchUntilReady(t, root, &countingEmbedder{}, true, nil)
	skipped, ok := see1693LastSkippedCount(restoreLog())
	if !ok {
		t.Fatalf("no 'Initial scan complete' line captured on second run")
	}
	if skipped <= 0 {
		t.Fatalf("second run must skip via watch_state.yaml, skipped=%d", skipped)
	}

	if err := os.Remove(filepath.Join(root, filepath.FromSlash(see1693StateFileRel))); err != nil {
		t.Fatalf("remove state file: %v", err)
	}
	restoreLog2 := captureCliLog(t)
	see1693RunWatchUntilReady(t, root, &countingEmbedder{}, true, nil)
	skippedNoState, ok := see1693LastSkippedCount(restoreLog2())
	if !ok {
		t.Fatalf("no 'Initial scan complete' line captured on third run")
	}
	if skippedNoState != 0 {
		t.Fatalf("without the state file the mtime skip must be off, skipped=%d", skippedNoState)
	}
}
