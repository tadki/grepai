package cli

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/daemon"
)

const (
	// wtReadyMarkerRel is the relative documents path of the first-scan-ready
	// gate marker. It only ever exists in documents (never chunks) so it can
	// never surface in vector or BM25 results.
	wtReadyMarkerRel  = "__wt_ready__"
	wtReadyMarkerHash = "worktree-ready"

	wtDefaultWorkspaceName = "Seed"
	wtDefaultScanRoot      = "/home/jerry/multica_workspaces"

	wtScanInterval    = 30 * time.Second
	wtIdleInterval    = 5 * time.Minute
	wtConfirmInterval = 5 * time.Second
	wtDiscoveryRounds = 2
	wtMaxConcurrent   = 2
)

var watchWorktreesCmd = &cobra.Command{
	Use:   "watch-worktrees",
	Short: "Keep per-worktree private indexes in sync for Multica worktree directories",
	Long: `Scan the Multica workspaces root for worktree directories and keep a private
semantic index for each of them (project id = the worktree root path).

Every scan-interval each tracked worktree runs a zero-watermark hash
reconciliation; worktrees whose task ended drop to the idle cadence; a
worktree directory that is confirmed gone twice is recycled from the shared
store. The first completed scan of a worktree writes the __wt_ready__ marker
that grepai_search's worktree mode requires before answering.

Single-instance by construction: the PID lock file lives in the dedicated log
directory, separate from the baseline 'grepai watch' lock.`,
	RunE: runWatchWorktrees,
}

func init() {
	watchWorktreesCmd.Flags().String("workspace", wtDefaultWorkspaceName, "Workspace whose registered projects define the origin allow-list")
	watchWorktreesCmd.Flags().String("scan-root", wtDefaultScanRoot, "Root directory scanned for Multica worktree workdirs")
	watchWorktreesCmd.Flags().Duration("scan-interval", wtScanInterval, "Reconciliation cadence for active worktrees")
	watchWorktreesCmd.Flags().Duration("idle-interval", wtIdleInterval, "Reconciliation cadence for worktrees whose task has ended")
	watchWorktreesCmd.Flags().Duration("confirm-interval", wtConfirmInterval, "Wait before re-checking a vanished worktree directory")
	watchWorktreesCmd.Flags().Int("discovery-rounds", wtDiscoveryRounds, "Consecutive sightings required before adopting a new active worktree")
	watchWorktreesCmd.Flags().String("log-dir", "", "Dedicated log directory for the single-instance PID lock (default: <os log dir>/watch-worktrees)")
	watchWorktreesCmd.Flags().Bool("prune-all", false, "Delete every non-workspace index under --scan-root once, then exit")
	rootCmd.AddCommand(watchWorktreesCmd)
}

func runWatchWorktrees(cmd *cobra.Command, _ []string) error {
	workspaceName, _ := cmd.Flags().GetString("workspace")
	scanRootFlag, _ := cmd.Flags().GetString("scan-root")
	scanInterval, _ := cmd.Flags().GetDuration("scan-interval")
	idleInterval, _ := cmd.Flags().GetDuration("idle-interval")
	confirmInterval, _ := cmd.Flags().GetDuration("confirm-interval")
	discoveryRounds, _ := cmd.Flags().GetInt("discovery-rounds")
	logDirFlag, _ := cmd.Flags().GetString("log-dir")
	pruneAll, _ := cmd.Flags().GetBool("prune-all")

	// Non-positive durations would panic time.NewTicker in the watch loop;
	// reject them before any database connection or PID lock is taken.
	for _, guard := range []struct {
		flag  string
		value time.Duration
	}{
		{"scan-interval", scanInterval},
		{"idle-interval", idleInterval},
		{"confirm-interval", confirmInterval},
	} {
		if guard.value <= 0 {
			return fmt.Errorf("--%s must be a positive duration, got %s", guard.flag, guard.value)
		}
	}

	wsCfg, err := config.LoadWorkspaceConfig()
	if err != nil {
		return fmt.Errorf("failed to load workspace config: %w", err)
	}
	if wsCfg == nil {
		return fmt.Errorf("no workspace config found at ~/.grepai/workspace.yaml")
	}
	ws, err := wsCfg.GetWorkspace(workspaceName)
	if err != nil {
		return fmt.Errorf("workspace %q not found: %w", workspaceName, err)
	}
	if err := config.ValidateWorkspaceBackend(ws); err != nil {
		return err
	}

	if pruneAll {
		removed, err := pruneAllWorktreeData(context.Background(), ws.Store.Postgres.DSN, scanRootFlag)
		if err != nil {
			return fmt.Errorf("prune failed: %w", err)
		}
		log.Printf("watch-worktrees: pruned %d project(s) under %s", removed, filepath.ToSlash(filepath.Clean(strings.TrimSpace(scanRootFlag))))
		return nil
	}

	if ws.Store.Backend != "postgres" {
		return fmt.Errorf("watch-worktrees requires the postgres backend; workspace %q uses %q", ws.Name, ws.Store.Backend)
	}

	logDir := logDirFlag
	if logDir == "" {
		base, err := daemon.GetDefaultLogDir()
		if err != nil {
			return fmt.Errorf("failed to resolve default log dir: %w", err)
		}
		logDir = filepath.Join(base, "watch-worktrees")
	}
	// The PID lock file lives inside this dedicated directory, so the
	// baseline `grepai watch` lock (a different directory) can never collide.
	if err := daemon.WritePIDFile(logDir); err != nil {
		return fmt.Errorf("failed to acquire watch-worktrees PID lock in %s: %w", logDir, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	runner := &wtIndexRunner{ws: ws, origins: newWTOriginResolver(ws)}
	daemonChecker := &wtDaemonChecker{}
	w := &wtWatcher{
		scanRoot:        scanRootFlag,
		scanInterval:    scanInterval,
		idleInterval:    idleInterval,
		confirmInterval: confirmInterval,
		discoveryRounds: discoveryRounds,
		env: wtEnv{
			statFunc:         func(p string) (os.FileInfo, error) { return os.Stat(p) },
			lockHeldFunc:     worktreeTaskLockHeld,
			daemonActiveFunc: daemonChecker.isActive,
			originOfFunc:     runner.origins.originOf,
			allowedOrigins:   runner.origins.allowedOrigins,
			hasProjectData: func(rootSlash string) (bool, error) {
				inner, err := runner.openWorktreeStore(ctx, rootSlash)
				if err != nil {
					return false, err
				}
				defer func() { _ = inner.Close() }()
				stats, err := inner.GetStats(ctx)
				if err != nil {
					return false, err
				}
				return stats.TotalFiles > 0 || stats.TotalChunks > 0, nil
			},
			sleepFunc: func(ctx context.Context, d time.Duration) error {
				timer := time.NewTimer(d)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-timer.C:
					return nil
				}
			},
			nowFunc:       time.Now,
			reconcileFunc: runner.reconcile,
			recycleFunc:   runner.recycle,
			candidatesFunc: func() []string {
				return discoverWorktreeRoots(scanRootFlag)
			},
		},
		tracked:   map[string]*wtTrackState{},
		seenCount: map[string]int{},
	}

	w.rebuildTracked(ctx)
	log.Printf("watch-worktrees: tracking %d worktree(s) under %s", len(w.trackedRoots()), scanRootFlag)

	ticker := time.NewTicker(scanInterval)
	defer ticker.Stop()
	w.round(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-daemon.StopChannel():
			return nil
		case <-ticker.C:
			w.round(ctx)
		}
	}
}
