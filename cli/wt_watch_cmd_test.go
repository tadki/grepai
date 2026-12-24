package cli

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/daemon"
	"github.com/yoanbernabeu/grepai/store"
)

// TestWatchWorktreesPIDLockHelperProcess is a re-exec helper used by
// TestWTWatchWorktreesPIDLockAndRegistration to hold the PID lock in a child
// process; it is a no-op outside that mode.
func TestWatchWorktreesPIDLockHelperProcess(t *testing.T) {
	if os.Getenv("WT_PID_LOCK_HELPER") != "1" {
		return
	}
	logDir := os.Getenv("WT_PID_LOCK_DIR")
	if err := daemon.WritePIDFile(logDir); err != nil {
		fmt.Fprintf(os.Stderr, "helper: WritePIDFile: %v\n", err)
		os.Exit(3)
	}
	if err := os.WriteFile(os.Getenv("WT_PID_LOCK_READY"), []byte("ok"), 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "helper: ready file: %v\n", err)
		os.Exit(3)
	}
	time.Sleep(30 * time.Second)
}

// TestWTWatchWorktreesPIDLockAndRegistration covers SEE-1801 §SPEC-012's CLI
// surface: the watch-worktrees subcommand self-registers with the required
// flags and its --help exits cleanly; the dedicated log-dir PID lock blocks a
// second acquirer immediately, releases on process exit, and never collides
// with an unrelated (baseline) log dir.
func TestWTWatchWorktreesPIDLockAndRegistration(t *testing.T) {
	cmd, _, err := rootCmd.Find([]string{"watch-worktrees"})
	if err != nil || cmd.Name() != "watch-worktrees" {
		t.Fatalf("watch-worktrees subcommand must be registered: cmd=%v err=%v", cmd, err)
	}
	for _, flag := range []string{"scan-root", "prune-all", "workspace", "scan-interval", "log-dir"} {
		if cmd.Flags().Lookup(flag) == nil {
			t.Fatalf("--%s flag missing on watch-worktrees", flag)
		}
	}

	var out bytes.Buffer
	t.Cleanup(func() {
		rootCmd.SetArgs(nil)
		rootCmd.SetOut(nil)
		rootCmd.SetErr(nil)
	})
	rootCmd.SetOut(&out)
	rootCmd.SetErr(&out)
	rootCmd.SetArgs([]string{"watch-worktrees", "--help"})
	if err := rootCmd.Execute(); err != nil {
		t.Fatalf("--help must exit cleanly: %v", err)
	}
	helpText := out.String()
	if !strings.Contains(helpText, "--scan-root") || !strings.Contains(helpText, "--prune-all") {
		t.Fatalf("--help output must document --scan-root and --prune-all: %s", helpText)
	}

	if os.Getenv("WT_SKIP_SUBPROCESS_LOCK") == "1" {
		t.Skip("subprocess PID-lock check disabled by WT_SKIP_SUBPROCESS_LOCK")
	}

	// The final in-test WritePIDFile keeps its lock handle open until the
	// process exits; windows cannot unlink such files during t.TempDir
	// teardown, so these dirs use best-effort removal instead.
	tmpBase, err := os.MkdirTemp("", "grepai-wt-pidlock")
	if err != nil {
		t.Fatalf("mkdir lock base: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpBase) })
	lockDir := filepath.Join(tmpBase, "watch-worktrees")
	otherDir := filepath.Join(tmpBase, "baseline-logs")
	readyPath := filepath.Join(tmpBase, "helper-ready")

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("test executable: %v", err)
	}
	helper := exec.Command(exe, "-test.run", "TestWatchWorktreesPIDLockHelperProcess", "-test.v")
	helper.Env = append(os.Environ(),
		"WT_PID_LOCK_HELPER=1",
		"WT_PID_LOCK_DIR="+lockDir,
		"WT_PID_LOCK_READY="+readyPath,
	)
	if err := helper.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	defer func() {
		if helper.Process != nil {
			_ = helper.Process.Kill()
			_, _ = helper.Process.Wait()
		}
	}()

	deadline := time.Now().Add(15 * time.Second)
	for {
		if _, err := os.Stat(readyPath); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("helper never signaled readiness")
		}
		time.Sleep(50 * time.Millisecond)
	}

	// While the helper holds the lock a second acquirer fails immediately.
	if err := daemon.WritePIDFile(lockDir); err == nil {
		t.Fatal("second acquirer must fail while the PID lock is held")
	}
	// An unrelated (baseline-style) log dir is not affected by the held lock.
	if err := daemon.WritePIDFile(otherDir); err != nil {
		t.Fatalf("an unrelated log dir must stay lockable: %v", err)
	}

	// Process exit releases the OS lock; a fresh acquirer then succeeds.
	if err := helper.Process.Kill(); err != nil {
		t.Fatalf("kill helper: %v", err)
	}
	_, _ = helper.Process.Wait()
	helper.Process = nil

	releaseDeadline := time.Now().Add(10 * time.Second)
	for {
		if err := daemon.WritePIDFile(lockDir); err == nil {
			break
		}
		if time.Now().After(releaseDeadline) {
			t.Fatal("PID lock must be acquirable after the holder exits")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestWTWatchWorktreesPruneAllScoped covers SEE-1801 §SPEC-012's --prune-all:
// root validation rejects oversized roots, pruning removes every non-workspace
// project_id inside the scan root from chunks and documents, and rows outside
// the scan root or under a workspace: prefix are untouched.
func TestWTWatchWorktreesPruneAllScoped(t *testing.T) {
	if _, err := validatePruneScanRoot(""); err == nil {
		t.Fatal("empty --scan-root must be rejected")
	}
	if _, err := validatePruneScanRoot("/"); err == nil {
		t.Fatal("--scan-root / must be rejected")
	}
	if _, err := validatePruneScanRoot("relative/path"); err == nil {
		t.Fatal("a relative --scan-root must be rejected")
	}

	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-prune-namespace"

	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	outsideRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	vec := make([]float32, dims)
	vec[0] = 1

	seed := func(projectID, rel string) {
		t.Helper()
		st, err := store.NewPostgresStore(ctx, dsn, projectID, dims, ns)
		if err != nil {
			t.Fatalf("store %s: %v", projectID, err)
		}
		defer st.Close()
		if err := st.SaveChunks(ctx, []store.Chunk{{
			ID: projectID + "/" + rel + "_0", FilePath: projectID + "/" + rel, StartLine: 1, EndLine: 2,
			Content: "prune seed", Vector: append([]float32(nil), vec...),
			Hash: rel + "-hash", ContentHash: "hash-" + rel, UpdatedAt: time.Now(),
		}}); err != nil {
			t.Fatalf("seed chunks %s: %v", projectID, err)
		}
		if err := st.SaveDocument(ctx, store.Document{Path: projectID + "/" + rel, Hash: rel + "-hash", ChunkIDs: []string{"c1"}}); err != nil {
			t.Fatalf("seed doc %s: %v", projectID, err)
		}
	}
	wtInside := scanRoot + "/task-x/workdir/repo-x"
	wtOutside := outsideRoot + "/task-y/workdir/repo-y"
	seed(wtInside, "a.go")
	seed(wtOutside, "a.go")
	seed("workspace:Seed", "proj/main.go")

	counts := func(projectID string) (*store.IndexStats, error) {
		st, err := store.NewPostgresStore(ctx, dsn, projectID, dims, ns)
		if err != nil {
			return nil, err
		}
		defer st.Close()
		return st.GetStats(ctx)
	}
	// Baseline rows are shared with other tests in this database, so survival
	// is asserted as a zero delta around the prune, never as absolute counts.
	seedBefore, err := counts("workspace:Seed")
	if err != nil {
		t.Fatalf("workspace stats before prune: %v", err)
	}

	removed, err := pruneAllWorktreeData(ctx, dsn, scanRoot)
	if err != nil {
		t.Fatalf("pruneAllWorktreeData: %v", err)
	}
	if removed != 1 {
		t.Fatalf("prune must remove exactly the in-root worktree project, removed=%d", removed)
	}

	insideStats, err := counts(wtInside)
	if err != nil {
		t.Fatalf("inside stats: %v", err)
	}
	if insideStats.TotalFiles != 0 || insideStats.TotalChunks != 0 {
		t.Fatalf("pruned project must have zero rows: %+v", insideStats)
	}
	outsideStats, err := counts(wtOutside)
	if err != nil {
		t.Fatalf("outside stats: %v", err)
	}
	if outsideStats.TotalFiles != 1 || outsideStats.TotalChunks != 1 {
		t.Fatalf("out-of-root project must be untouched: %+v", outsideStats)
	}
	seedAfter, err := counts("workspace:Seed")
	if err != nil {
		t.Fatalf("workspace stats after prune: %v", err)
	}
	if seedAfter.TotalFiles != seedBefore.TotalFiles || seedAfter.TotalChunks != seedBefore.TotalChunks {
		t.Fatalf("workspace:Seed rows must survive pruning: before=%+v after=%+v", seedBefore, seedAfter)
	}

	// A second prune finds nothing left to do.
	removedAgain, err := pruneAllWorktreeData(ctx, dsn, scanRoot)
	if err != nil {
		t.Fatalf("second prune: %v", err)
	}
	if removedAgain != 0 {
		t.Fatalf("second prune must be a no-op, removed=%d", removedAgain)
	}
}
