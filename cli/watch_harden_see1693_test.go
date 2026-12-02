package cli

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/trace"
)

// TestSee1693WorkspaceSecondRunSkipsViaStateFile pins the workspace mode's
// mtime fast path (§SPEC-002): the indexer built by initializeWorkspaceRuntime
// must receive the timestamp read back from .grepai/watch_state.yaml, so a
// second run over an unchanged project reports skipped files instead of
// re-hashing everything.
func TestSee1693WorkspaceSecondRunSkipsViaStateFile(t *testing.T) {
	base := t.TempDir()
	proj := filepath.Join(base, "proj")
	if err := os.MkdirAll(proj, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(proj, "main.go"), []byte("package main\n\nfunc wsSkip() {}\n"), 0o644); err != nil {
		t.Fatalf("write main.go: %v", err)
	}

	ws := runtimeTestWorkspace(base, []config.ProjectEntry{{Name: "skip", Path: proj}})
	shared := store.NewGOBStore(filepath.Join(base, "shared.gob"))
	ctx := context.Background()

	if _, _, err := initializeWorkspaceRuntimes(ctx, ws, &noOpEmbedder{}, shared, true); err != nil {
		t.Fatalf("first workspace init: %v", err)
	}
	if _, err := os.Stat(config.GetWatchStatePath(proj)); err != nil {
		t.Fatalf("workspace init must write watch_state.yaml: %v", err)
	}

	restoreLog := captureCliLog(t)
	if _, _, err := initializeWorkspaceRuntimes(ctx, ws, &countingEmbedder{}, shared, true); err != nil {
		t.Fatalf("second workspace init: %v", err)
	}
	skipped, ok := see1693LastSkippedCount(restoreLog())
	if !ok {
		t.Fatalf("no 'Initial scan complete' line captured on the second workspace run")
	}
	if skipped <= 0 {
		t.Fatalf("second workspace run must skip via watch_state.yaml, skipped=%d", skipped)
	}
}

// TestSee1693WatchProjectMtimeFastPathSkipsStaleMtimeFile pins the single
// project mtime fast path (§SPEC-002): runInitialScan must receive the
// persisted timestamp, so a file whose content changed but whose mtime did
// not advance is skipped and the symbol index keeps the first run's symbols.
func TestSee1693WatchProjectMtimeFastPathSkipsStaleMtimeFile(t *testing.T) {
	root := t.TempDir()
	see1693OverwriteConfig(t, root, see1693CommentedConfigYAML)
	srcPath := filepath.Join(root, "main.go")
	if err := os.WriteFile(srcPath, []byte("package main\n\nfunc original() {}\n"), 0o644); err != nil {
		t.Fatalf("write main.go: %v", err)
	}
	firstInfo, err := os.Stat(srcPath)
	if err != nil {
		t.Fatalf("stat main.go: %v", err)
	}

	see1693RunWatchUntilReady(t, root, &noOpEmbedder{}, true, nil)

	if err := os.WriteFile(srcPath, []byte("package main\n\nfunc changed() {}\n"), 0o644); err != nil {
		t.Fatalf("rewrite main.go: %v", err)
	}
	if err := os.Chtimes(srcPath, firstInfo.ModTime(), firstInfo.ModTime()); err != nil {
		t.Fatalf("restore main.go mtime: %v", err)
	}

	see1693RunWatchUntilReady(t, root, &noOpEmbedder{}, true, nil)

	symStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(root))
	defer symStore.Close()
	ctx := context.Background()
	if err := symStore.Load(ctx); err != nil {
		t.Fatalf("load symbol index: %v", err)
	}
	changed, err := symStore.LookupSymbol(ctx, "changed")
	if err != nil {
		t.Fatalf("lookup changed symbol: %v", err)
	}
	if len(changed) > 0 {
		t.Fatalf("a file whose mtime did not advance must be skipped by the mtime fast path")
	}
	original, err := symStore.LookupSymbol(ctx, "original")
	if err != nil {
		t.Fatalf("lookup original symbol: %v", err)
	}
	if len(original) == 0 {
		t.Fatalf("the symbol index must keep the symbols extracted on the first run")
	}
}

// TestSee1693WorkspaceMtimeFastPathSkipsStaleMtimeFile is the workspace-mode
// counterpart: initializeWorkspaceRuntime must hand the persisted timestamp to
// runInitialScan so unchanged-mtime files keep their first-run symbols.
func TestSee1693WorkspaceMtimeFastPathSkipsStaleMtimeFile(t *testing.T) {
	base := t.TempDir()
	proj := filepath.Join(base, "proj")
	if err := os.MkdirAll(proj, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	srcPath := filepath.Join(proj, "main.go")
	if err := os.WriteFile(srcPath, []byte("package main\n\nfunc wsOriginal() {}\n"), 0o644); err != nil {
		t.Fatalf("write main.go: %v", err)
	}
	firstInfo, err := os.Stat(srcPath)
	if err != nil {
		t.Fatalf("stat main.go: %v", err)
	}

	ws := runtimeTestWorkspace(base, []config.ProjectEntry{{Name: "fast", Path: proj}})
	shared := store.NewGOBStore(filepath.Join(base, "shared.gob"))
	ctx := context.Background()

	if _, _, err := initializeWorkspaceRuntimes(ctx, ws, &noOpEmbedder{}, shared, true); err != nil {
		t.Fatalf("first workspace init: %v", err)
	}

	if err := os.WriteFile(srcPath, []byte("package main\n\nfunc wsChanged() {}\n"), 0o644); err != nil {
		t.Fatalf("rewrite main.go: %v", err)
	}
	if err := os.Chtimes(srcPath, firstInfo.ModTime(), firstInfo.ModTime()); err != nil {
		t.Fatalf("restore main.go mtime: %v", err)
	}

	if _, _, err := initializeWorkspaceRuntimes(ctx, ws, &noOpEmbedder{}, shared, true); err != nil {
		t.Fatalf("second workspace init: %v", err)
	}

	symStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(proj))
	defer symStore.Close()
	if err := symStore.Load(ctx); err != nil {
		t.Fatalf("load symbol index: %v", err)
	}
	changed, err := symStore.LookupSymbol(ctx, "wsChanged")
	if err != nil {
		t.Fatalf("lookup wsChanged symbol: %v", err)
	}
	if len(changed) > 0 {
		t.Fatalf("workspace: a file whose mtime did not advance must be skipped by the mtime fast path")
	}
	original, err := symStore.LookupSymbol(ctx, "wsOriginal")
	if err != nil {
		t.Fatalf("lookup wsOriginal symbol: %v", err)
	}
	if len(original) == 0 {
		t.Fatalf("workspace symbol index must keep the symbols extracted on the first run")
	}
}
