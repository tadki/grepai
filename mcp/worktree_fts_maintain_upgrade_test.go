package mcp

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// wtMaintLegacyWithFreePages builds a small file without auto_vacuum and
// removes one of its two scopes, so DELETE left free pages a VACUUM reclaims.
func wtMaintLegacyWithFreePages(t *testing.T, ctx context.Context) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "legacy.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open legacy: %v", err)
	}
	defer db.Close()
	if err := wtCompactLegacySchema(db); err != nil {
		t.Fatalf("build legacy schema: %v", err)
	}
	s := wtCompactSyncerFor(path, db)
	for scope := 0; scope < 2; scope++ {
		wtCompactApplyRevision(t, ctx, s, scope, 50, 0, 900)
	}
	wtCompactCheckpoint(t, ctx, db)
	if err := s.removeScopeLocked(ctx, "/wt/c1"); err != nil {
		t.Fatalf("remove scope: %v", err)
	}
	wtCompactCheckpoint(t, ctx, db)
	return path
}

func TestWTFTSMaintainLegacyAutoVacuumUpgradePaths(t *testing.T) {
	t.Run("insufficient space defers without reprobing then upgrades later", func(t *testing.T) {
		ctx := wtCompactCtx(t, 180*time.Second)
		path := wtMaintLegacyWithFreePages(t, ctx)
		s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, path)
		wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)

		clock := time.Now()
		s.maint.now = func() time.Time { return clock }
		free := int64(10)
		probes := 0
		s.maint.freeDiskBytes = func(string) (int64, error) { probes++; return free, nil }
		beforeLedger := wtMaintReadSpace(t, ctx, s)
		beforeBytes := wtCompactFileBytes(t, path)

		wtMaintMaintain(t, ctx, s)
		if wtCompactFreshMode(t, path) != 0 {
			t.Fatal("auto_vacuum changed without enough free space")
		}
		if !s.maint.autoVacuumUpgradeDeferred {
			t.Fatal("expected autoVacuumUpgradeDeferred to be set")
		}
		if probes != 1 {
			t.Fatalf("free space probes = %d, want 1", probes)
		}
		for i := 0; i < 3; i++ {
			wtMaintMaintain(t, ctx, s)
		}
		if probes != 1 {
			t.Fatalf("free space re-probed within the retry interval: probes=%d, want still 1", probes)
		}
		if afterLedger := wtMaintReadSpace(t, ctx, s); afterLedger != beforeLedger {
			t.Fatalf("ledger changed during deferred upgrade: %+v -> %+v", beforeLedger, afterLedger)
		}
		if wtCompactFileBytes(t, path) != beforeBytes {
			t.Fatal("file size changed while upgrade deferred")
		}

		// Once the retry window elapses and space is available it upgrades.
		free = 1 << 40
		clock = clock.Add(wtFTSMaintUpgradeRetryInterval + time.Second)
		wtMaintMaintain(t, ctx, s)
		if probes != 2 {
			t.Fatalf("free space probes after retry window = %d, want 2", probes)
		}
		if mode := wtCompactFreshMode(t, path); mode != 2 {
			t.Fatalf("auto_vacuum after retry upgrade = %d, want 2", mode)
		}
	})

	t.Run("sufficient space upgrades and shrinks file without touching ledger", func(t *testing.T) {
		ctx := wtCompactCtx(t, 180*time.Second)
		path := wtMaintLegacyWithFreePages(t, ctx)
		s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, path)
		wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
		s.maint.freeDiskBytes = func(string) (int64, error) { return 1 << 40, nil }
		beforeLedger := wtMaintReadSpace(t, ctx, s)
		before := wtCompactFileBytes(t, path)

		wtMaintMaintain(t, ctx, s)

		// Fresh read-only handle; the test adds no checkpoint of its own.
		if mode := wtCompactFreshMode(t, path); mode != 2 {
			t.Fatalf("auto_vacuum = %d, want 2", mode)
		}
		after := wtCompactFileBytes(t, path)
		if after >= before {
			t.Fatalf("main file did not shrink on disk after upgrade: before=%d after=%d", before, after)
		}
		t.Logf("legacy upgrade shrank main file: %d -> %d", before, after)
		if n := wtCompactContentRows(t, ctx, s.db); n != 50 {
			t.Fatalf("remaining rows = %d, want 50", n)
		}
		if afterLedger := wtMaintReadSpace(t, ctx, s); afterLedger != beforeLedger {
			t.Fatalf("space ledger changed by upgrade VACUUM: %+v -> %+v", beforeLedger, afterLedger)
		}
		wtCompactAssertIntegrity(t, ctx, s.db)
		wtCompactAssertLedgerIntegrity(t, ctx, s.db)
	})
}

// TestWTFTSUpgradeGuardExceedsMeasuredVacuumPeak pins the legacy upgrade's
// free-space guard above the disk usage VACUUM really needs. Measured on a
// WAL file: a hidden temporary database copy (about 1x the live bytes,
// unlinked, so invisible to a directory scan) and the WAL (about 1x the live
// bytes) exist at the same time. Exactly the measured need (2x live bytes)
// must therefore be refused, and only a clear margin above it lets VACUUM run.
func TestWTFTSUpgradeGuardExceedsMeasuredVacuumPeak(t *testing.T) {
	ctx := wtCompactCtx(t, 120*time.Second)
	path := wtMaintLegacyWithFreePages(t, ctx)
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(3000)")
	if err != nil {
		t.Fatalf("open legacy file: %v", err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("pin connection: %v", err)
	}
	defer conn.Close()
	st, err := wtFTSReadPageStats(ctx, db)
	if err != nil {
		t.Fatalf("page stats: %v", err)
	}
	before := wtCompactFileBytes(t, path)

	// The measured real need: WAL + hidden temporary copy = 2x live bytes.
	free := st.LiveBytes() * 2
	upgraded, reason, err := wtFTSUpgradeAutoVacuum(ctx, conn, path, st, wtFTSMinFreeRatioUpgrade, func(string) (int64, error) {
		return free, nil
	})
	if err != nil || upgraded || reason == "" {
		t.Fatalf("guard must refuse the measured VACUUM need (%d bytes = 2x live): upgraded=%v reason=%q err=%v", free, upgraded, reason, err)
	}
	if wtCompactFileBytes(t, path) != before {
		t.Fatal("refused upgrade changed the file")
	}
	if mode := wtCompactFreshMode(t, path); mode != 0 {
		t.Fatalf("auto_vacuum = %d after refused upgrade, want 0", mode)
	}
	// Operators need both numbers to decide: what is free and what is needed.
	need := int64(wtFTSMinFreeRatioUpgrade * float64(st.LiveBytes()))
	for _, want := range []string{strconv.FormatInt(free, 10), strconv.FormatInt(need, 10)} {
		if !strings.Contains(reason, want) {
			t.Fatalf("skip reason %q must state the free and the needed bytes (%d, %d)", reason, free, need)
		}
	}

	upgraded, reason, err = wtFTSUpgradeAutoVacuum(ctx, conn, path, st, wtFTSMinFreeRatioUpgrade, func(string) (int64, error) {
		return st.LiveBytes() * 3, nil
	})
	if err != nil || !upgraded || reason != "" {
		t.Fatalf("3x live bytes must be enough to upgrade: upgraded=%v reason=%q err=%v", upgraded, reason, err)
	}
	if mode := wtCompactFreshMode(t, path); mode != 2 {
		t.Fatalf("auto_vacuum after upgrade = %d, want 2", mode)
	}
}

func TestWTFTSMaintainUpgradeCancellationAndFailure(t *testing.T) {
	t.Run("ctx canceled mid upgrade returns error and does not disable retries", func(t *testing.T) {
		ctx := wtCompactCtx(t, 120*time.Second)
		path := wtMaintLegacyWithFreePages(t, ctx)
		s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, path)

		mctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		probes := 0
		s.maint.freeDiskBytes = func(string) (int64, error) {
			probes++
			cancel() // cancel before VACUUM executes
			return 1 << 40, nil
		}
		err := s.maintainOnce(mctx)
		if err == nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("maintainOnce on cancel during upgrade err = %v, want context.Canceled", err)
		}
		if s.maint.autoVacuumUpgradeFailed {
			t.Fatal("cancellation must not set autoVacuumUpgradeFailed")
		}
		if mode := wtCompactFreshMode(t, path); mode != 0 {
			t.Fatalf("auto_vacuum on disk after interrupted VACUUM = %d, want 0", mode)
		}

		alreadyCanceled, cancel2 := context.WithCancel(context.Background())
		cancel2()
		err = s.maintainOnce(alreadyCanceled)
		if err == nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("maintainOnce with pre-canceled ctx err = %v, want context.Canceled", err)
		}
		if s.maint.autoVacuumUpgradeFailed {
			t.Fatal("pre-canceled context must not set autoVacuumUpgradeFailed")
		}
		if probes != 1 {
			t.Fatalf("free space probes = %d, want 1 (pre-canceled ctx must not probe)", probes)
		}
		wtCompactAssertIntegrity(t, ctx, s.db)
		if n := wtCompactContentRows(t, ctx, s.db); n != 50 {
			t.Fatalf("rows after canceled upgrade = %d, want 50", n)
		}
	})

	t.Run("free space probe failure defers and retries later", func(t *testing.T) {
		ctx := wtCompactCtx(t, 120*time.Second)
		path := wtMaintLegacyWithFreePages(t, ctx)
		s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, path)
		wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
		clock := time.Now()
		s.maint.now = func() time.Time { return clock }

		probes := 0
		failProbe := true
		s.maint.freeDiskBytes = func(string) (int64, error) {
			probes++
			if failProbe {
				return 0, os.ErrPermission
			}
			return 1 << 40, nil
		}
		// A failed lookup says nothing about the file: deferral, not failure.
		if err := s.maintainOnce(ctx); err != nil {
			t.Fatalf("probe failure must be a deferral (nil), got %v", err)
		}
		if s.maint.autoVacuumUpgradeFailed || !s.maint.autoVacuumUpgradeDeferred {
			t.Fatalf("state after probe failure: failed=%v deferred=%v, want (false, true)",
				s.maint.autoVacuumUpgradeFailed, s.maint.autoVacuumUpgradeDeferred)
		}
		for i := 0; i < 3; i++ {
			if err := s.maintainOnce(ctx); err != nil {
				t.Fatalf("maintainOnce during retry interval: %v", err)
			}
		}
		if probes != 1 {
			t.Fatalf("free space probed %d times within the retry interval, want 1", probes)
		}
		if mode := wtCompactFreshMode(t, path); mode != 0 {
			t.Fatalf("auto_vacuum after deferred probe = %d, want 0", mode)
		}

		// Once the interval passes and the probe works, the upgrade happens.
		failProbe = false
		clock = clock.Add(wtFTSMaintUpgradeRetryInterval + time.Second)
		wtMaintMaintain(t, ctx, s)
		if probes != 2 {
			t.Fatalf("free space probes after interval = %d, want 2", probes)
		}
		if mode := wtCompactFreshMode(t, path); mode != 2 {
			t.Fatalf("auto_vacuum after successful retry = %d, want 2", mode)
		}
	})

	t.Run("vacuum failure disables upgrade attempts in this process", func(t *testing.T) {
		ctx := wtCompactCtx(t, 120*time.Second)
		path := wtMaintLegacyWithFreePages(t, ctx)
		// Short busy timeout so a contended VACUUM fails quickly.
		db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(150)")
		if err != nil {
			t.Fatalf("open syncer db: %v", err)
		}
		defer db.Close()
		s := wtCompactSyncerFor(path, db)
		wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
		clock := time.Now()
		s.maint.now = func() time.Time { return clock }

		// Another connection holds the write lock, so VACUUM itself cannot run.
		lockDB, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(150)")
		if err != nil {
			t.Fatalf("open lock handle: %v", err)
		}
		defer lockDB.Close()
		lockConn, err := lockDB.Conn(ctx)
		if err != nil {
			t.Fatalf("pin lock conn: %v", err)
		}
		defer lockConn.Close()
		if _, err := lockConn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
			t.Fatalf("begin immediate on lock conn: %v", err)
		}

		probes := 0
		s.maint.freeDiskBytes = func(string) (int64, error) { probes++; return 1 << 40, nil }
		err = s.maintainOnce(ctx)
		if err == nil {
			t.Fatal("expected the contended VACUUM to fail and be reported")
		}
		if !s.maint.autoVacuumUpgradeFailed {
			t.Fatal("a real VACUUM failure must disable further upgrade attempts in this process")
		}
		if _, uerr := lockConn.ExecContext(ctx, `COMMIT`); uerr != nil {
			t.Fatalf("commit/release lock: %v", uerr)
		}

		clock = clock.Add(wtFTSMaintErrorRetryInterval + time.Second)
		if err := s.maintainOnce(ctx); err != nil {
			t.Fatalf("maintainOnce after backoff with failed upgrade flag: %v", err)
		}
		if probes != 1 {
			t.Fatalf("upgrade re-probed free space after permanent failure: probes=%d, want 1", probes)
		}
		if mode := wtCompactFreshMode(t, path); mode != 0 {
			t.Fatalf("auto_vacuum must still be 0, got %d", mode)
		}
		if n := wtCompactContentRows(t, ctx, s.db); n != 50 {
			t.Fatalf("rows = %d, want 50", n)
		}
		wtCompactAssertIntegrity(t, ctx, s.db)
	})
}

// TestWTFTSMaintainUpgradeWithOpenReaderSnapshot runs the legacy upgrade while
// another connection keeps a read snapshot open (production readers use
// mode=ro WAL handles). The upgrade must still complete and land on disk, the
// old snapshot must keep reading consistent data, and later steps must finish
// landing the truncated size once the reader lets go.
func TestWTFTSMaintainUpgradeWithOpenReaderSnapshot(t *testing.T) {
	ctx := wtCompactCtx(t, 180*time.Second)
	path := wtMaintLegacyWithFreePages(t, ctx)
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, path)
	wtMaintSetThresholds(s, wtMaintNeverDueFloor, wtMaintNeverDueRatio)
	s.maint.freeDiskBytes = func(string) (int64, error) { return 1 << 40, nil }

	beforeFile := wtCompactFileBytes(t, path)
	roDB, err := sql.Open("sqlite", "file:"+path+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer roDB.Close()
	tx, err := roDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin reader tx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	var oldRows int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks_fts`).Scan(&oldRows); err != nil {
		t.Fatalf("read on open snapshot before upgrade: %v", err)
	}
	if oldRows != 50 {
		t.Fatalf("premise: snapshot sees %d rows, want 50 live", oldRows)
	}

	if err := s.maintainOnce(ctx); err != nil {
		t.Fatalf("maintainOnce with open reader snapshot: %v", err)
	}
	if mode := wtCompactFreshMode(t, path); mode != 2 {
		t.Fatalf("auto_vacuum after upgrade with an open reader = %d, want 2", mode)
	}
	var stillRows int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks_fts`).Scan(&stillRows); err != nil {
		t.Fatalf("open snapshot must stay readable across the upgrade: %v", err)
	}
	if stillRows != oldRows {
		t.Fatalf("open snapshot now sees %d rows, want unchanged %d", stillRows, oldRows)
	}

	// Once the reader leaves, the main file on disk must reach the logical size.
	if err := tx.Rollback(); err != nil {
		t.Fatalf("close reader tx: %v", err)
	}
	for i := 0; i < 5; i++ {
		wtMaintMaintain(t, ctx, s)
	}
	st := wtMaintStats(t, ctx, s)
	if onDisk := wtCompactFileBytes(t, path); onDisk != wtMaintLogicalBytes(t, ctx, st) {
		t.Fatalf("main file = %d, want logical size %d after reader left", onDisk, wtMaintLogicalBytes(t, ctx, st))
	}
	if after := wtCompactFileBytes(t, path); after >= beforeFile {
		t.Fatalf("upgraded file did not shrink: before=%d after=%d", beforeFile, after)
	}
	if n := wtCompactContentRows(t, ctx, s.db); n != 50 {
		t.Fatalf("rows after upgrade = %d, want 50", n)
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
	wtCompactAssertLedgerIntegrity(t, ctx, s.db)
}

func TestWTFTSStopInterruptsLegacyUpgradeFromLoop(t *testing.T) {
	path := wtMaintLegacyWithFreePages(t, wtCompactCtx(t, 120*time.Second))
	ctx := wtLexicalTestContext(t)
	s := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, path)
	s.pollInterval = 5 * time.Millisecond

	entered := make(chan struct{})
	release := make(chan struct{})
	probed := false // touched only from the loop goroutine (inside maintainOnce)
	s.maint.freeDiskBytes = func(string) (int64, error) {
		if !probed {
			probed = true
			entered <- struct{}{}
			<-release
		}
		return 1 << 40, nil
	}
	s.start()

	select {
	case <-entered:
	case <-time.After(30 * time.Second):
		t.Fatal("loop maintenance never reached the free-space probe")
	}

	stopDone := make(chan struct{})
	go func() {
		s.stop()
		close(stopDone)
	}()
	// stop must close stopChan without waiting for s.mu (held by maintainOnce).
	select {
	case <-s.stopChan:
	case <-time.After(10 * time.Second):
		t.Fatal("stop() did not close stopChan while maintenance held the lock")
	}
	close(release)

	select {
	case <-stopDone:
	case <-time.After(30 * time.Second):
		t.Fatal("stop() did not return after the maintenance context was canceled")
	}

	// Reopen through the product bootstrap: the VACUUM must have rolled back.
	s2 := newSQLiteOnlyWorktreeFTSSyncer(t, ctx, path)
	if mode := wtCompactFreshMode(t, path); mode != 0 {
		t.Fatalf("auto_vacuum after interrupted upgrade = %d, want 0", mode)
	}
	if mode, err := wtFTSAutoVacuumMode(ctx, s2.db); err != nil || mode != 0 {
		t.Fatalf("reopened auto_vacuum mode = %d (%v), want 0", mode, err)
	}
	if n := wtCompactContentRows(t, ctx, s2.db); n != 50 {
		t.Fatalf("rows after interrupted upgrade = %d, want 50", n)
	}
	wtCompactAssertIntegrity(t, ctx, s2.db)
	s2.stop()
	s2.stop() // idempotent
}
