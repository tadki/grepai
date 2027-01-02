package mcp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"
)

const (
	// wtFTSMaintMergeSlicesPerStep bounds the merge work one maintenance step
	// does between two sync passes.
	wtFTSMaintMergeSlicesPerStep = 4
	// wtFTSMaintMaxCycleSlices is the fuse that closes a cycle FTS5 never
	// reports as finished.
	wtFTSMaintMaxCycleSlices = 200000
	// wtFTSMaintUpgradeRetryInterval is how often a legacy upgrade deferred
	// for lack of disk space looks again.
	wtFTSMaintUpgradeRetryInterval = 5 * time.Minute
	// wtFTSMaintErrorRetryInterval is how long maintenance pauses after a step
	// fails (not by context cancellation), so a failing merge is not retried
	// on every pass while each rollback still costs disk space.
	wtFTSMaintErrorRetryInterval = 5 * time.Minute
	// wtFTSMaintMinFreeRatioCompact is how many times the file's live bytes
	// must be free on disk before a compaction cycle starts. A full cycle
	// measured only 0.06x of live bytes of peak extra disk use (input segments
	// are freed as each slice commits), so 0.25x is already four times that.
	wtFTSMaintMinFreeRatioCompact = 0.25
	// wtFTSMaintMinFreeBytesCompact floors the compaction guard so small files
	// still require a meaningful amount of free disk.
	wtFTSMaintMinFreeBytesCompact = 256 << 20
	wtFTSMaintErrLogInterval      = time.Minute
	wtFTSMaintSkipLogInterval     = 10 * time.Minute
	// wtFTSMaintStepBudget is the default soft time budget for starting merge
	// slices in one maintenance step. It bounds when new slices start; a slice
	// already running is never cut off by it.
	wtFTSMaintStepBudget = 5 * time.Second
	// wtFTSMaintMergeSliceHardTimeout bounds a single merge slice against a
	// stuck SQLite statement. Slices are atomic, so cutting one off rolls it
	// back whole and costs disk work without progress: keep this generous.
	wtFTSMaintMergeSliceHardTimeout = 60 * time.Second
	// wtFTSMaintStepLogInterval bounds how often maintenance logs step lines.
	wtFTSMaintStepLogInterval = 10 * time.Second
)

// wtFTSStepStats describes what one maintenance step attempted, for logging.
type wtFTSStepStats struct {
	kind           string // stage that worked or yielded: merge, vacuum or upgrade
	mergeSlices    int
	vacuumPages    int64 // pages this step asked incremental_vacuum to return
	upgradedLegacy bool
	yielded        bool // step stopped early because its soft budget ran out
}

// wtFTSMaintState is the in-memory half of space maintenance; everything that
// must survive a restart lives in the wt_fts_space ledger. Only the goroutine
// running maintainOnce touches it.
type wtFTSMaintState struct {
	freeDiskBytes             func(string) (int64, error)
	mergeSlice                func(ctx context.Context, conn *sql.Conn, pages int, first bool) (bool, error)
	now                       func() time.Time
	mergeSlicesPerStep        int
	mergePages                int
	vacuumPages               int
	vacuumFloorPages          int           // 0 falls back to wtFTSVacuumFloor
	stepBudget                time.Duration // 0 falls back to wtFTSMaintStepBudget
	sliceHardTimeout          time.Duration // 0 falls back to wtFTSMaintMergeSliceHardTimeout
	incrementalVacuum         func(ctx context.Context, conn *sql.Conn, pages int64) error
	lastStepLogAt             time.Time
	lastStep                  wtFTSStepStats
	autoVacuumUpgradeFailed   bool
	autoVacuumUpgradeDeferred bool
	upgradeRetryAt            time.Time
	maintRetryAt              time.Time
	upgradeSkipLogged         bool
	lastSkipLogAt             time.Time
	lastErrByKey              map[string]time.Time
	cycleStartedAt            time.Time
}

func (m *wtFTSMaintState) nowTime() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}

func (m *wtFTSMaintState) mergeSliceFn() func(context.Context, *sql.Conn, int, bool) (bool, error) {
	if m.mergeSlice != nil {
		return m.mergeSlice
	}
	return wtFTSMergeSlice
}

func (m *wtFTSMaintState) freeDiskFn() func(string) (int64, error) {
	if m.freeDiskBytes != nil {
		return m.freeDiskBytes
	}
	return wtFTSFreeDiskBytes
}

func (m *wtFTSMaintState) mergeSliceCount() int {
	if m.mergeSlicesPerStep > 0 {
		return m.mergeSlicesPerStep
	}
	return wtFTSMaintMergeSlicesPerStep
}

func (m *wtFTSMaintState) mergePageCount() int {
	if m.mergePages > 0 {
		return m.mergePages
	}
	return wtFTSMergePagesPerSlice
}

func (m *wtFTSMaintState) vacuumPageCount() int {
	if m.vacuumPages > 0 {
		return m.vacuumPages
	}
	return wtFTSVacuumPagesPerStep
}

// vacuumFloorFor is how many free pages a maintenance step that is not
// finishing a compaction cycle keeps in the file for reuse.
func (m *wtFTSMaintState) vacuumFloorFor(st wtFTSPageStats) int64 {
	if m.vacuumFloorPages > 0 {
		return int64(m.vacuumFloorPages)
	}
	return wtFTSVacuumFloor(st)
}

func (m *wtFTSMaintState) stepBudgetFn() time.Duration {
	if m.stepBudget > 0 {
		return m.stepBudget
	}
	return wtFTSMaintStepBudget
}

func (m *wtFTSMaintState) sliceHardTimeoutFn() time.Duration {
	if m.sliceHardTimeout > 0 {
		return m.sliceHardTimeout
	}
	return wtFTSMaintMergeSliceHardTimeout
}

func (m *wtFTSMaintState) incrementalVacuumFn() func(context.Context, *sql.Conn, int64) error {
	if m.incrementalVacuum != nil {
		return m.incrementalVacuum
	}
	return wtFTSIncrementalVacuum
}

// yield marks the step as stopped early by its soft budget in the given stage.
func (m *wtFTSMaintState) yield(stage string) {
	if m.lastStep.kind == "" {
		m.lastStep.kind = stage
	}
	m.lastStep.yielded = true
}

// wtFTSCompactionMinFreeBytes is max(wtFTSMaintMinFreeBytesCompact,
// wtFTSMaintMinFreeRatioCompact x liveBytes): how much free disk a compaction
// cycle asks for before it starts.
func wtFTSCompactionMinFreeBytes(liveBytes int64) int64 {
	need := int64(wtFTSMaintMinFreeRatioCompact * float64(liveBytes))
	if need < wtFTSMaintMinFreeBytesCompact {
		return wtFTSMaintMinFreeBytesCompact
	}
	return need
}

// wtFTSMaintErrorKey groups a failure by the operation that reported it, so a
// repeated failure logs once per interval while a different one still surfaces.
func wtFTSMaintErrorKey(err error) string {
	key := err.Error()
	for _, sep := range []byte{':', '('} {
		if i := strings.IndexByte(key, sep); i > 0 {
			key = key[:i]
		}
	}
	return strings.TrimSpace(key)
}

func (m *wtFTSMaintState) logError(err error, now time.Time) {
	key := wtFTSMaintErrorKey(err)
	if last, seen := m.lastErrByKey[key]; seen && now.Sub(last) < wtFTSMaintErrLogInterval {
		return
	}
	if m.lastErrByKey == nil {
		m.lastErrByKey = map[string]time.Time{}
	}
	m.lastErrByKey[key] = now
	log.Printf("worktree lexical maintenance failed (logged once per %s): %v", wtFTSMaintErrLogInterval, err)
}

func (m *wtFTSMaintState) logSkipped(msg string, now time.Time) {
	if !m.lastSkipLogAt.IsZero() && now.Sub(m.lastSkipLogAt) < wtFTSMaintSkipLogInterval {
		return
	}
	m.lastSkipLogAt = now
	log.Printf("worktree lexical maintenance: %s (logged once per %s)", msg, wtFTSMaintSkipLogInterval)
}

// wtFTSFileSize is the on-disk size of the lexical file, 0 when it cannot be
// read (it only feeds log lines).
func wtFTSFileSize(path string) int64 {
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.Size()
}

// newMaintenanceContext returns the context shared by every maintenance step
// of one poll loop. stop() closes stopChan before it waits for s.mu, so this
// context is canceled even while maintenance holds the mutex and a long
// VACUUM is interrupted instead of delaying shutdown.
func (s *worktreeFTSSyncer) newMaintenanceContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-s.stopChan:
		case <-s.done:
		}
		cancel()
	}()
	return ctx, cancel
}

// maintainStep runs one bounded maintenance step after a sync pass. Failures
// are logged at most once a minute per kind and never stop the loop. A step
// that yields because its time budget ran out is a normal outcome, logged at
// most once per wtFTSMaintStepLogInterval.
func (s *worktreeFTSSyncer) maintainStep(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	start := time.Now()
	err := s.maintainOnce(ctx)
	if err != nil || ctx.Err() != nil {
		if err != nil && ctx.Err() == nil {
			s.maint.logError(err, s.maint.nowTime())
		}
		return
	}
	s.maint.logStep(time.Since(start), s.maint.nowTime())
}

// logStep records a step that did work or yielded for its budget, throttled to
// once per wtFTSMaintStepLogInterval. Fields are enums, integers and booleans
// only: no paths, DSNs or secrets. kind names the stage (upgrade takes
// precedence, else the stage that yielded or first did work). vacuum_pages is
// the number of pages the step asked incremental_vacuum to return, not a count
// of pages actually returned.
func (m *wtFTSMaintState) logStep(elapsed time.Duration, now time.Time) {
	st := m.lastStep
	if st.kind == "" || (st.mergeSlices == 0 && st.vacuumPages == 0 && !st.upgradedLegacy && !st.yielded) {
		return
	}
	if !m.lastStepLogAt.IsZero() && now.Sub(m.lastStepLogAt) < wtFTSMaintStepLogInterval {
		return
	}
	m.lastStepLogAt = now
	kind := st.kind
	if st.upgradedLegacy {
		kind = "upgrade"
	}
	log.Printf("worktree lexical maintenance: step kind=%s slices=%d vacuum_pages=%d budget_ms=%d elapsed_ms=%d yielded=%t",
		kind, st.mergeSlices, st.vacuumPages, m.stepBudgetFn().Milliseconds(), elapsed.Milliseconds(), st.yielded)
}

// maintainOnce runs one bounded space-maintenance step: the legacy
// auto_vacuum upgrade, at most mergeSlicesPerStep merge slices of a running
// compaction cycle, and an incremental vacuum step for freed pages. Progress
// lives in the wt_fts_space ledger, so an interrupted step resumes.
//
// After a step fails with anything other than context cancellation it returns
// nil without doing work until wtFTSMaintErrorRetryInterval has passed; the
// persisted cycle state is untouched. Space-deferred work (not enough disk)
// is a separate policy and never triggers this backoff.
func (s *worktreeFTSSyncer) maintainOnce(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maint.lastStep = wtFTSStepStats{} // reset even on early returns so logStep never reports an earlier step
	if s.db == nil || s.stopped {
		return nil
	}
	if now := s.maint.nowTime(); !s.maint.maintRetryAt.IsZero() && now.Before(s.maint.maintRetryAt) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.maintainLocked(ctx)
	if err != nil && ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		s.maint.maintRetryAt = s.maint.nowTime().Add(wtFTSMaintErrorRetryInterval)
	}
	return err
}

// maintainLocked runs the legacy upgrade first on the parent context: a
// legacy VACUUM cannot be resumed, so cutting it off at a soft budget would
// restart gigabytes of work on every tick. Only the resumable work after it
// (merge slices and incremental vacuum) runs inside the soft budget window.
func (s *worktreeFTSSyncer) maintainLocked(ctx context.Context) error {
	st, err := wtFTSReadPageStats(ctx, s.db)
	if err != nil {
		return err
	}
	beforeMode, err := wtFTSAutoVacuumMode(ctx, s.db)
	if err != nil {
		return err
	}
	mode, err := s.upgradeLegacyFileLocked(ctx, st, beforeMode)
	if err != nil {
		return err
	}
	s.maint.lastStep.upgradedLegacy = beforeMode == 0 && mode == 2

	stepCtx, cancel := context.WithTimeout(ctx, s.maint.stepBudgetFn())
	defer cancel()
	sp, err := s.readSpaceLocked(ctx)
	if err != nil {
		return err
	}
	finished, err := s.maintainCycleLocked(ctx, stepCtx, st, sp)
	if err != nil {
		return err
	}
	return s.returnFreePagesLocked(ctx, stepCtx, mode, finished)
}

func (s *worktreeFTSSyncer) maintainCycleLocked(ctx, stepCtx context.Context, st wtFTSPageStats, sp wtFTSSpace) (bool, error) {
	if !sp.Compacting && s.compactionDue(sp, st.LiveBytes()) && stepCtx.Err() == nil {
		started, err := s.startCompactionLocked(ctx, sp, st)
		if err != nil {
			return false, err
		}
		if started {
			sp.Compacting = true
			sp.CycleDeletedMark = sp.DeletedBytes
			sp.CycleSlices = 0
		}
	}
	if sp.Compacting {
		return s.advanceCompactionLocked(stepCtx, ctx, sp)
	}
	if stepCtx.Err() != nil {
		s.maint.yield("merge")
	}
	return false, nil
}

// upgradeLegacyFileLocked converts a file written without auto_vacuum to
// INCREMENTAL, the only way freed pages can ever leave the file. It is
// skipped (and retried later) when disk space cannot hold the VACUUM output or
// when the free-space probe itself failed. A failed VACUUM (and a failure to
// even pin a connection) is not retried in this process, so a disk that keeps
// rejecting it is not hammered; a canceled context is retried on the next
// step. The returned mode is what the file is in now.
func (s *worktreeFTSSyncer) upgradeLegacyFileLocked(ctx context.Context, st wtFTSPageStats, mode int) (int, error) {
	if mode != 0 || s.maint.autoVacuumUpgradeFailed {
		return mode, nil
	}
	now := s.maint.nowTime()
	if s.maint.autoVacuumUpgradeDeferred && now.Before(s.maint.upgradeRetryAt) {
		return mode, nil
	}
	before := wtFTSFileSize(s.dbPath)
	conn, err := s.db.Conn(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return mode, ctx.Err()
		}
		return mode, fmt.Errorf("worktree lexical maintenance: pin upgrade connection: %w", err)
	}
	upgraded, reason, err := wtFTSUpgradeAutoVacuum(ctx, conn, s.dbPath, st, wtFTSMinFreeRatioUpgrade, s.maint.freeDiskFn())
	_ = conn.Close()
	switch {
	case err != nil:
		if ctx.Err() != nil {
			return mode, ctx.Err()
		}
		if errors.Is(err, errWtFTSFreeSpaceProbe) {
			s.maint.autoVacuumUpgradeDeferred = true
			s.maint.upgradeRetryAt = now.Add(wtFTSMaintUpgradeRetryInterval)
			s.maint.logSkipped(fmt.Sprintf("legacy auto_vacuum upgrade deferred, free space unknown: %v", err), now)
			return mode, nil
		}
		s.maint.autoVacuumUpgradeFailed = true
		log.Printf("worktree lexical maintenance: legacy auto_vacuum upgrade failed, not retried in this process: %v", err)
		return mode, err
	case upgraded:
		s.maint.autoVacuumUpgradeDeferred = false
		log.Printf("worktree lexical maintenance: legacy file upgraded to incremental auto_vacuum (%d -> %d bytes)", before, wtFTSFileSize(s.dbPath))
		return 2, nil
	case reason != "":
		if !s.maint.upgradeSkipLogged {
			log.Printf("worktree lexical maintenance: legacy auto_vacuum upgrade deferred: %s (retried every %s)", reason, wtFTSMaintUpgradeRetryInterval)
			s.maint.upgradeSkipLogged = true
		}
		s.maint.autoVacuumUpgradeDeferred = true
		s.maint.upgradeRetryAt = now.Add(wtFTSMaintUpgradeRetryInterval)
	}
	return mode, nil
}

// startCompactionLocked opens a compaction cycle when the retired postings
// outweigh the rewrite and enough free disk exists for its transient growth.
func (s *worktreeFTSSyncer) startCompactionLocked(ctx context.Context, sp wtFTSSpace, st wtFTSPageStats) (bool, error) {
	free, err := s.maint.freeDiskFn()(s.dbPath)
	if err != nil {
		s.maint.logSkipped(fmt.Sprintf("compaction not started, cannot read free disk space: %v", err), s.maint.nowTime())
		return false, nil
	}
	if need := wtFTSCompactionMinFreeBytes(st.LiveBytes()); free < need {
		s.maint.logSkipped(fmt.Sprintf("compaction not started: %d bytes free on disk, need %d (max of %d MiB and %.2fx live bytes %d)", free, need, wtFTSMaintMinFreeBytesCompact>>20, wtFTSMaintMinFreeRatioCompact, st.LiveBytes()), s.maint.nowTime())
		return false, nil
	}
	if err := s.markCompactionStartedLocked(ctx); err != nil {
		return false, err
	}
	s.maint.cycleStartedAt = s.maint.nowTime()
	retired := sp.pendingDeletedBytes()
	log.Printf("worktree lexical maintenance: compaction cycle started (%d content bytes retired since the last one, about %d stale index bytes; live file %d bytes, %d bytes free on disk)",
		retired, wtFTSEstimatedStaleBytes(retired), st.LiveBytes(), free)
	return true, nil
}

// advanceCompactionLocked runs merge slices of the running cycle on one
// pinned connection, starting new slices only while the soft budget stepCtx
// has time left. An in-flight slice is never cut off by the soft budget: merge
// slices are atomic, so interrupting one rolls back all its work. It uses the
// separate hard cap (sliceHardTimeoutFn) instead; its ledger bookkeeping uses
// progressCtx (the parent maintenance context).
func (s *worktreeFTSSyncer) advanceCompactionLocked(stepCtx, progressCtx context.Context, sp wtFTSSpace) (bool, error) {
	if sp.CycleSlices > wtFTSMaintMaxCycleSlices {
		if err := s.markCompactionDoneLocked(progressCtx); err != nil {
			return false, err
		}
		log.Printf("worktree lexical maintenance: compaction cycle exceeded %d slices, closing it (the index stays queryable)", wtFTSMaintMaxCycleSlices)
		return true, nil
	}
	conn, err := s.db.Conn(progressCtx)
	if err != nil {
		return false, fmt.Errorf("worktree lexical maintenance: pin merge connection: %w", err)
	}
	defer func() { _ = conn.Close() }()

	finished := false
	for ran := 0; ran < s.maint.mergeSliceCount() && !finished; ran++ {
		if stepCtx.Err() != nil {
			break
		}
		done, err := s.mergeOneSliceLocked(conn, progressCtx, s.maint.mergePageCount(), sp.CycleSlices == 0)
		if err != nil {
			return false, err
		}
		sp.CycleSlices++
		finished = done
	}
	if !finished {
		if stepCtx.Err() != nil {
			s.maint.yield("merge")
		}
		return false, nil
	}
	if err := s.markCompactionDoneLocked(progressCtx); err != nil {
		return false, err
	}
	log.Printf("worktree lexical maintenance: compaction cycle finished in %d slices%s", sp.CycleSlices, wtFTSFormatElapsed(s.maint.cycleStartedAt, s.maint.nowTime()))
	return true, nil
}

// mergeOneSliceLocked runs one merge slice with the hard cap as its only
// budget. On hard timeout the slice is canceled: an in-flight slice rolls back
// whole (the driver can still report ctx.Err() after a slice that had already
// committed, in which case the uncounted slice is simply redone). The error is
// returned WITHOUT wrapping context.DeadlineExceeded so maintainOnce arms the
// error backoff (no 1s retry loop re-running a slice that cannot fit its cap).
// Parent cancellation is returned as context.Canceled and never backs off.
func (s *worktreeFTSSyncer) mergeOneSliceLocked(conn *sql.Conn, progressCtx context.Context, pages int, first bool) (bool, error) {
	hardCap := s.maint.sliceHardTimeoutFn()
	hardCtx, cancel := context.WithTimeout(progressCtx, hardCap)
	defer cancel()

	done, err := s.maint.mergeSliceFn()(hardCtx, conn, pages, first)
	if err != nil {
		if progressCtx.Err() != nil {
			return false, progressCtx.Err()
		}
		if hardCtx.Err() == context.DeadlineExceeded {
			return false, fmt.Errorf("worktree lexical maintenance: merge slice hard timeout after %s", hardCap)
		}
		return false, err
	}
	if err := s.markCompactionProgressLocked(progressCtx, 1); err != nil {
		return false, err
	}
	if s.maint.lastStep.kind == "" {
		s.maint.lastStep.kind = "merge"
	}
	s.maint.lastStep.mergeSlices++
	return done, nil
}

func wtFTSFormatElapsed(start, now time.Time) string {
	if start.IsZero() {
		return " (resumed after restart)"
	}
	return fmt.Sprintf(" over %s", now.Sub(start).Round(time.Second))
}

// returnFreePagesLocked hands free pages back to the filesystem once a
// compaction cycle just finished, or up to what exceeds the vacuum floor
// (the floor keeps a pool of pages for later inserts; without the cycle
// clause a file smaller than the floor would never return the pages a cycle
// freed). A passive checkpoint then lands any truncation in the main file.
func (s *worktreeFTSSyncer) returnFreePagesLocked(ctx, stepCtx context.Context, mode int, cycleJustFinished bool) error {
	if mode != 2 {
		return nil
	}
	st, err := wtFTSReadPageStats(ctx, s.db)
	if err != nil {
		return err
	}
	pages := st.FreelistPages
	if !cycleJustFinished {
		if floor := s.maint.vacuumFloorFor(st); pages > floor {
			pages -= floor
		} else {
			pages = 0
		}
	}
	if limit := int64(s.maint.vacuumPageCount()); pages > limit {
		pages = limit
	}
	if pages > 0 {
		if err := s.vacuumStepLocked(ctx, stepCtx, pages); err != nil {
			return err
		}
	}
	return s.landTruncationLocked(ctx)
}

// vacuumStepLocked runs incremental_vacuum under the soft budget window.
// Unlike merge slices, incremental_vacuum commits page by page, so a step
// budget timeout keeps the pages already returned: it is a yield, not a failure.
func (s *worktreeFTSSyncer) vacuumStepLocked(ctx, stepCtx context.Context, pages int64) error {
	if stepCtx.Err() != nil {
		s.maint.yield("vacuum")
		return nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("worktree lexical maintenance: pin vacuum connection: %w", err)
	}
	if s.maint.lastStep.kind == "" {
		s.maint.lastStep.kind = "vacuum"
	}
	s.maint.lastStep.vacuumPages = pages
	vacuumErr := s.maint.incrementalVacuumFn()(stepCtx, conn, pages)
	_ = conn.Close()
	if vacuumErr == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if stepCtx.Err() != nil {
		s.maint.yield("vacuum")
		return nil
	}
	return vacuumErr
}

// landTruncationLocked runs a passive checkpoint whenever the main file on
// disk is larger than the logical database. incremental_vacuum (and a legacy
// VACUUM) truncates through the WAL, and the main file only shrinks when a
// checkpoint runs — which a reader holding a WAL snapshot keeps from
// completing. Without retrying here, a file with an empty freelist would never
// attempt it again and keep its old size on disk forever. PASSIVE never blocks
// readers; an error only means the checkpoint is delayed, so it is ignored.
func (s *worktreeFTSSyncer) landTruncationLocked(ctx context.Context) error {
	st, err := wtFTSReadPageStats(ctx, s.db)
	if err != nil {
		return err
	}
	if wtFTSFileSize(s.dbPath) <= st.PageCount*st.PageSize {
		return nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("worktree lexical maintenance: pin checkpoint connection: %w", err)
	}
	defer func() { _ = conn.Close() }()
	_, _ = conn.ExecContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`)
	return nil
}
