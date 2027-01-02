package mcp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
)

const (
	// wtFTSMergePagesPerSlice caps the merged data written per merge command, in
	// FTS5 pgsz pages (default 4050 bytes → ≈8 MB per slice).
	wtFTSMergePagesPerSlice = 2000
	// wtFTSVacuumPagesPerStep caps how many pages one incremental vacuum moves.
	wtFTSVacuumPagesPerStep = 20000
	// wtFTSVacuumFreeFraction leaves free pages alone while they are below
	// PageCount/wtFTSVacuumFreeFraction so later inserts can reuse them.
	wtFTSVacuumFreeFraction = 200
	// wtFTSMinFreeRatioUpgrade is how many times the file's live bytes must be
	// available on disk before a legacy VACUUM is attempted: during that VACUUM
	// a hidden temporary copy of the database (≈1x live bytes, unlinked, so a
	// directory scan cannot see it) and the WAL (≈1x live bytes) exist at the
	// same time — 2.13x live bytes measured — and 2.5 keeps ≈18% above it.
	wtFTSMinFreeRatioUpgrade = 2.5
	// wtFTSWalSizeLimitBytes bounds on-disk WAL reuse after large merges/VACUUM.
	wtFTSWalSizeLimitBytes = 64 << 20
)

// wtFTSMergeSlice runs one bounded slice of FTS5 index maintenance. first uses a
// negative argument to gather every b-tree into one merge (the official
// incremental-optimize recipe); later slices use a positive argument so the
// started merge runs to completion without pulling in new writes.
func wtFTSMergeSlice(ctx context.Context, conn *sql.Conn, pages int, first bool) (done bool, err error) {
	if pages <= 0 {
		return false, fmt.Errorf("worktree lexical merge slice: pages must be positive, got %d", pages)
	}
	before, err := wtFTSTotalChanges(ctx, conn)
	if err != nil {
		return false, err
	}
	arg := pages
	if first {
		arg = -pages
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO chunks_fts(chunks_fts, rank) VALUES('merge', ?)`, arg); err != nil {
		return false, fmt.Errorf("worktree lexical merge slice (%d pages, first=%t): %w", pages, first, err)
	}
	after, err := wtFTSTotalChanges(ctx, conn)
	if err != nil {
		return false, err
	}
	// SQLite documents Δtotal_changes < 2 as a no-op merge.
	return after-before < 2, nil
}

func wtFTSTotalChanges(ctx context.Context, conn *sql.Conn) (int64, error) {
	var n int64
	if err := conn.QueryRowContext(ctx, `SELECT total_changes()`).Scan(&n); err != nil {
		return 0, fmt.Errorf("worktree lexical merge slice: read total_changes: %w", err)
	}
	return n, nil
}

type wtFTSPageStats struct {
	PageSize      int64
	PageCount     int64
	FreelistPages int64
}

func (p wtFTSPageStats) LiveBytes() int64 {
	used := p.PageCount - p.FreelistPages
	if used < 0 {
		used = 0
	}
	return used * p.PageSize
}

func wtFTSReadPageStats(ctx context.Context, db *sql.DB) (wtFTSPageStats, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return wtFTSPageStats{}, fmt.Errorf("worktree lexical page stats: pin connection: %w", err)
	}
	defer func() { _ = conn.Close() }()
	var st wtFTSPageStats
	for _, q := range []struct {
		pragma string
		dest   *int64
	}{
		{`PRAGMA page_size`, &st.PageSize},
		{`PRAGMA page_count`, &st.PageCount},
		{`PRAGMA freelist_count`, &st.FreelistPages},
	} {
		if err := conn.QueryRowContext(ctx, q.pragma).Scan(q.dest); err != nil {
			return wtFTSPageStats{}, fmt.Errorf("worktree lexical page stats (%s): %w", q.pragma, err)
		}
	}
	return st, nil
}

func wtFTSAutoVacuumMode(ctx context.Context, db *sql.DB) (int, error) {
	var mode int
	if err := db.QueryRowContext(ctx, `PRAGMA auto_vacuum`).Scan(&mode); err != nil {
		return 0, fmt.Errorf("worktree lexical auto_vacuum: read mode: %w", err)
	}
	return mode, nil
}

func wtFTSIncrementalVacuum(ctx context.Context, conn *sql.Conn, pages int64) error {
	if pages <= 0 {
		return nil
	}
	// PRAGMA cannot bind parameters; pages is an integer formatted by strconv.
	if _, err := conn.ExecContext(ctx, "PRAGMA incremental_vacuum("+strconv.FormatInt(pages, 10)+")"); err != nil {
		return fmt.Errorf("worktree lexical incremental vacuum: %w", err)
	}
	return nil
}

// errWtFTSFreeSpaceProbe marks a failed free-space lookup during the legacy
// upgrade: the file itself was never touched and the upgrade is worth another
// attempt later, unlike a VACUUM that failed.
var errWtFTSFreeSpaceProbe = errors.New("worktree lexical free space lookup failed")

func wtFTSVacuumFloor(st wtFTSPageStats) int64 {
	floor := st.PageCount / wtFTSVacuumFreeFraction
	if floor < 1024 {
		return 1024
	}
	return floor
}

// wtFTSFileIsNewOrEmpty reports whether the lexical file does not exist yet or
// has never been written to: the only moment auto_vacuum can be switched on
// without rewriting the file.
func wtFTSFileIsNewOrEmpty(path string) (bool, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to stat worktree lexical file %s: %w", path, err)
	}
	return info.Size() == 0, nil
}

// wtFTSUpgradeAutoVacuum converts a file written without auto_vacuum to
// INCREMENTAL with a single VACUUM on the pinned connection. It skips (without
// error) when free disk space cannot hold the compacted output.
func wtFTSUpgradeAutoVacuum(ctx context.Context, conn *sql.Conn, path string, pageStats wtFTSPageStats, minFreeRatio float64, freeBytes func(string) (int64, error)) (upgraded bool, reason string, err error) {
	var mode int
	if err := conn.QueryRowContext(ctx, `PRAGMA auto_vacuum`).Scan(&mode); err != nil {
		return false, "", fmt.Errorf("worktree lexical auto_vacuum upgrade: read mode: %w", err)
	}
	if mode != 0 {
		return false, "", nil
	}
	free, err := freeBytes(path)
	if err != nil {
		return false, "", fmt.Errorf("%w for %s: %w", errWtFTSFreeSpaceProbe, path, err)
	}
	if minFreeRatio < 0 {
		minFreeRatio = 0
	}
	needed := int64(minFreeRatio * float64(pageStats.LiveBytes()))
	if free < needed {
		return false, fmt.Sprintf("only %d bytes free, need %d (%.1fx live %d bytes) for legacy vacuum", free, needed, minFreeRatio, pageStats.LiveBytes()), nil
	}
	if _, err := conn.ExecContext(ctx, `PRAGMA auto_vacuum=INCREMENTAL`); err != nil {
		return false, "", fmt.Errorf("worktree lexical auto_vacuum upgrade: set pragma: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `VACUUM`); err != nil {
		return false, "", fmt.Errorf("worktree lexical auto_vacuum upgrade: vacuum: %w", err)
	}
	// Best effort: move the compacted pages out of the WAL into the main file now
	// (VACUUM writes through the WAL, so without this the disk footprint is not
	// reduced yet). A busy reader only delays the checkpoint, never the upgrade.
	_, _ = conn.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)
	return true, "", nil
}
