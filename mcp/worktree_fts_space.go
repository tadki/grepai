package mcp

import (
	"context"
	"database/sql"
	"fmt"
)

// wtFTSSpaceDDL is the byte ledger behind compaction. FTS5 never removes a
// deleted row's postings on DELETE: it writes delete-keys and leaves the old
// index entries in their b-tree until a merge rewrites it. How much content
// was deleted since the last compaction cycle is therefore the only cheap
// measure of how much of chunks_fts_data is retired postings.
const wtFTSSpaceDDL = `CREATE TABLE IF NOT EXISTS wt_fts_space (id INTEGER PRIMARY KEY CHECK (id = 1), deleted_bytes INTEGER NOT NULL DEFAULT 0, compacted_deleted_bytes INTEGER NOT NULL DEFAULT 0, compacting INTEGER NOT NULL DEFAULT 0, cycle_deleted_mark INTEGER NOT NULL DEFAULT 0, cycle_slices INTEGER NOT NULL DEFAULT 0)`

const (
	// wtFTSCompactFloorStaleBytes keeps small files from compacting at all.
	wtFTSCompactFloorStaleBytes = 128 << 20
	// wtFTSCompactRatioPermille is the share of the live file bytes the
	// estimated stale postings must reach once they are above the floor.
	wtFTSCompactRatioPermille = 100
	// The trigram index is about 3.2x the text it indexes (3.19 measured on
	// the production file), which turns deleted content bytes into an
	// estimate of the postings they left behind.
	wtFTSIndexOverContentNum = 16
	wtFTSIndexOverContentDen = 5
)

// wtFTSSpace is the single wt_fts_space row. CycleDeletedMark is the
// deleted_bytes value a running compaction cycle will have covered when it
// finishes; CycleSlices counts the merge slices it has run, so a restart
// resumes it instead of starting the merge over.
type wtFTSSpace struct {
	DeletedBytes          int64
	CompactedDeletedBytes int64
	Compacting            bool
	CycleDeletedMark      int64
	CycleSlices           int64
}

// pendingDeletedBytes is the content deleted since the last finished cycle.
func (sp wtFTSSpace) pendingDeletedBytes() int64 {
	pending := sp.DeletedBytes - sp.CompactedDeletedBytes
	if pending < 0 {
		return 0
	}
	return pending
}

// wtFTSEstimatedStaleBytes converts deleted content bytes into the index
// postings they left behind.
func wtFTSEstimatedStaleBytes(deletedContentBytes int64) int64 {
	return deletedContentBytes * wtFTSIndexOverContentNum / wtFTSIndexOverContentDen
}

// wtFTSCompactionDue reports whether the retired postings outweigh rewriting
// the index for them. Nothing is due while a cycle is in progress or while no
// content has been retired since the last one.
func wtFTSCompactionDue(sp wtFTSSpace, liveFileBytes, floorStaleBytes, ratioPermille int64) bool {
	if sp.Compacting || sp.pendingDeletedBytes() == 0 {
		return false
	}
	threshold := floorStaleBytes
	if byRatio := liveFileBytes * ratioPermille / 1000; byRatio > threshold {
		threshold = byRatio
	}
	return wtFTSEstimatedStaleBytes(sp.pendingDeletedBytes()) >= threshold
}

// readSpaceLocked loads the persisted byte ledger.
func (s *worktreeFTSSyncer) readSpaceLocked(ctx context.Context) (wtFTSSpace, error) {
	var sp wtFTSSpace
	var compacting int
	err := s.db.QueryRowContext(ctx,
		`SELECT deleted_bytes, compacted_deleted_bytes, compacting, cycle_deleted_mark, cycle_slices
		 FROM wt_fts_space WHERE id = 1`,
	).Scan(&sp.DeletedBytes, &sp.CompactedDeletedBytes, &compacting, &sp.CycleDeletedMark, &sp.CycleSlices)
	if err != nil {
		return wtFTSSpace{}, fmt.Errorf("failed to read lexical space ledger: %w", err)
	}
	sp.Compacting = compacting != 0
	return sp, nil
}

// compactionDue applies the syncer's thresholds, falling back to the package
// defaults for a zero-valued one.
func (s *worktreeFTSSyncer) compactionDue(sp wtFTSSpace, liveFileBytes int64) bool {
	floor, ratio := s.compactFloorStaleBytes, s.compactRatioPermille
	if floor == 0 {
		floor = wtFTSCompactFloorStaleBytes
	}
	if ratio == 0 {
		ratio = wtFTSCompactRatioPermille
	}
	return wtFTSCompactionDue(sp, liveFileBytes, floor, ratio)
}

// markCompactionStartedLocked opens a cycle over the bytes retired so far.
func (s *worktreeFTSSyncer) markCompactionStartedLocked(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx,
		`UPDATE wt_fts_space SET compacting = 1, cycle_deleted_mark = deleted_bytes, cycle_slices = 0 WHERE id = 1`); err != nil {
		return fmt.Errorf("failed to mark lexical compaction started: %w", err)
	}
	return nil
}

// markCompactionProgressLocked records merge slices the running cycle completed.
func (s *worktreeFTSSyncer) markCompactionProgressLocked(ctx context.Context, slices int) error {
	if _, err := s.db.ExecContext(ctx,
		`UPDATE wt_fts_space SET cycle_slices = cycle_slices + ? WHERE id = 1`, slices); err != nil {
		return fmt.Errorf("failed to record lexical compaction progress: %w", err)
	}
	return nil
}

// markCompactionDoneLocked closes the cycle: the bytes retired when it
// started are covered, whatever was deleted while it ran belongs to the next.
func (s *worktreeFTSSyncer) markCompactionDoneLocked(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx,
		`UPDATE wt_fts_space SET compacting = 0, compacted_deleted_bytes = cycle_deleted_mark, cycle_slices = 0 WHERE id = 1`); err != nil {
		return fmt.Errorf("failed to mark lexical compaction done: %w", err)
	}
	return nil
}

// wtFTSAccountDeletedTx adds one batch's deleted content bytes inside the
// batch's own transaction, so a rolled-back batch leaves no ledger trace.
func wtFTSAccountDeletedTx(ctx context.Context, tx *sql.Tx, deletedBytes int64) error {
	if deletedBytes == 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE wt_fts_space SET deleted_bytes = deleted_bytes + ? WHERE id = 1`, deletedBytes); err != nil {
		return fmt.Errorf("failed to account %d deleted lexical bytes: %w", deletedBytes, err)
	}
	return nil
}
