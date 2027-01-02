package mcp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

func wtMaintRandSuffix(t *testing.T) string {
	t.Helper()
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("read random suffix: %v", err)
	}
	return hex.EncodeToString(b[:])
}

// wtMaintDrainAll runs maintenance cycles (and returns-space steps) until both
// no cycle is in flight and the ledger is below the compaction threshold.
func wtMaintDrainAll(t *testing.T, ctx context.Context, s *worktreeFTSSyncer, maxSteps int) int {
	t.Helper()
	for i := 1; i <= maxSteps; i++ {
		if err := s.maintainOnce(ctx); err != nil {
			t.Fatalf("maintainOnce: %v", err)
		}
		sp := wtMaintReadSpace(t, ctx, s)
		st := wtMaintStats(t, ctx, s)
		if !sp.Compacting && !s.compactionDue(sp, st.LiveBytes()) {
			// A couple more steps to drain freelists above the vacuum floor.
			for j := 0; j < 2; j++ {
				wtMaintMaintain(t, ctx, s)
			}
			return i
		}
	}
	t.Fatalf("maintenance did not settle within %d steps", maxSteps)
	return maxSteps
}

func TestWTFTSMaintainPGChurnKeepsIndexBounded(t *testing.T) {
	baseDSN := see1827RequireLoopbackDSN(t)
	schema := "wtmaint_pg_" + wtMaintRandSuffix(t)
	see1827CreateSchema(t, baseDSN, schema)
	dsn := see1827WithDSNParams(t, baseDSN, "", schema+",public")

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()

	const (
		scopes    = 4
		rowsEach  = 100
		rowBytes  = 500
		rounds    = 8
		vectorDim = 3
		rewrite   = 30 // rows rewritten per scope per round (30%)
	)
	roots := make([]string, scopes)
	tags := make([]string, scopes)
	stores := make([]*store.WorktreePostgresStore, scopes)
	for k := 0; k < scopes; k++ {
		roots[k] = fmt.Sprintf("/wt/maint-%s/s%d", schema, k)
		tags[k] = fmt.Sprintf("pgm%d", k)
		st, err := store.NewWorktreePostgresStore(ctx, dsn, roots[k], vectorDim, "wtmaint-pg-test")
		if err != nil {
			t.Fatalf("create worktree store for %s: %v", roots[k], err)
		}
		stores[k] = st
		t.Cleanup(func() { _ = st.Close() })
	}

	makeChunk := func(k, idx, rev int) (store.Chunk, string) {
		marker := wtCompactMarker(tags[k], rev)
		body := wtCompactContent(tags[k], idx, rev, rowBytes) + "// " + marker + "\n"
		c := store.Chunk{
			ID:          fmt.Sprintf("%s/src/file_%d.go_0", roots[k], idx),
			FilePath:    fmt.Sprintf("%s/src/file_%d.go", roots[k], idx),
			StartLine:   1,
			EndLine:     20,
			Content:     body,
			Vector:      []float32{1, 0, 0},
			Hash:        fmt.Sprintf("h-%d-%d-%d", k, idx, rev),
			ContentHash: fmt.Sprintf("ch-%d-%d-%d", k, idx, rev),
			UpdatedAt:   time.Now(),
		}
		return c, marker
	}

	// expectedMarker maps chunk id -> the marker currently stored in PG for it.
	expectedMarker := map[string]string{}
	allMarkers := map[string]bool{}
	forgetScope := func(k int) {
		prefix := roots[k] + "/"
		for id := range expectedMarker {
			if len(id) >= len(prefix) && id[:len(prefix)] == prefix {
				delete(expectedMarker, id)
			}
		}
	}
	writeScopeRows := func(k, rev int, indices []int) {
		chunks := make([]store.Chunk, 0, len(indices))
		for _, idx := range indices {
			c, m := makeChunk(k, idx, rev)
			chunks = append(chunks, c)
			expectedMarker[c.ID] = m
			allMarkers[m] = true
		}
		if err := stores[k].SaveChunks(ctx, chunks); err != nil {
			t.Fatalf("SaveChunks scope %d rev %d: %v", k, rev, err)
		}
	}
	allIdx := make([]int, rowsEach)
	for i := range allIdx {
		allIdx[i] = i
	}
	for k := 0; k < scopes; k++ {
		writeScopeRows(k, 0, allIdx)
	}

	dir := t.TempDir()
	mainPath := filepath.Join(dir, "maintained.sqlite")
	ctrlPath := filepath.Join(dir, "control.sqlite")
	s := wtFtsSyncerFor(t, ctx, dsn, mainPath)
	ctrl := wtFtsSyncerFor(t, ctx, dsn, ctrlPath)
	wtMaintSetThresholds(s, 32<<10, 20) // floor 32 KiB, 2% of live bytes

	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("initial syncOnce: %v", err)
	}
	if err := ctrl.syncOnce(ctx); err != nil {
		t.Fatalf("initial control syncOnce: %v", err)
	}
	wtMaintDrainAll(t, ctx, s, 1000)
	wtCompactCheckpoint(t, ctx, s.db)
	wtCompactCheckpoint(t, ctx, ctrl.db)
	cleanFile := wtCompactFileBytes(t, mainPath)
	cleanIndex := wtCompactIndexBytes(t, ctx, s.db)
	cleanRows := wtCompactContentRows(t, ctx, s.db)
	if cleanRows != scopes*rowsEach {
		t.Fatalf("initial live lexical rows = %d, want %d", cleanRows, scopes*rowsEach)
	}
	t.Logf("clean baseline: file=%.2fMiB index_blobs=%.2fMiB rows=%d",
		float64(cleanFile)/1048576, float64(cleanIndex)/1048576, cleanRows)

	pgRowCount := func() int {
		var n int
		if err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM grepai_worktree_chunks`).Scan(&n); err != nil {
			t.Fatalf("count PG worktree chunks: %v", err)
		}
		return n
	}

	assertMarkers := func(round int) {
		t.Helper()
		counts := map[string]int{}
		for _, m := range expectedMarker {
			counts[m]++
		}
		for m := range allMarkers {
			got := wtCompactMatchCount(t, ctx, s.db, m)
			if got != counts[m] {
				t.Fatalf("round %d: marker %s MATCH count = %d, want %d", round, m, got, counts[m])
			}
		}
	}

	type roundSnap struct {
		round     int
		fileB     int64
		indexB    int64
		ctrlB     int64
		ctrlIdx   int64
		freelist  int64
		liveRows  int
		cyclesRun int
	}
	snaps := []roundSnap{{0, cleanFile, cleanIndex, cleanFile, cleanIndex, 0, cleanRows, 0}}

	present := make([]bool, scopes)
	for k := range present {
		present[k] = true
	}
	for r := 1; r <= rounds; r++ {
		victim := r % scopes
		// Bring back scopes cleared in earlier rounds, and rewrite 30% of the
		// rows of every scope that is not this round's victim (content churn).
		for k := 0; k < scopes; k++ {
			if k == victim {
				continue
			}
			if !present[k] {
				writeScopeRows(k, 300+r, allIdx)
				// A rebuilt scope is live again: without this a scope recycled
				// in an earlier round could never be recycled a second time
				// (RecycleIdleProject only fires on pending/ready scopes).
				if err := stores[k].Registry().SetState(ctx, roots[k], store.WorktreeStateReady, time.Now()); err != nil {
					t.Fatalf("round %d SetState ready for %s: %v", r, roots[k], err)
				}
				present[k] = true
			}
			idxs := make([]int, 0, rewrite)
			for j := 0; j < rewrite; j++ {
				idxs = append(idxs, (r*rewrite+j*3)%rowsEach)
			}
			writeScopeRows(k, r, idxs)
		}
		// Victim: odd rounds exercise idle-TTL recycle (registry row survives
		// with 0 chunks -> syncScopeLocked clears lexical rows); even rounds
		// exercise DeleteProjectData (registry row gone -> removeScopeLocked).
		if r%2 == 1 {
			now := time.Now()
			if err := stores[victim].RecycleIdleProject(ctx, roots[victim], now.Add(time.Minute), now.Add(time.Hour)); err != nil {
				t.Fatalf("round %d RecycleIdleProject: %v", r, err)
			}
		} else {
			if err := stores[victim].DeleteProjectData(ctx, roots[victim]); err != nil {
				t.Fatalf("round %d DeleteProjectData: %v", r, err)
			}
		}
		forgetScope(victim)
		present[victim] = false
		var victimRows int
		if err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM grepai_worktree_chunks WHERE project_id = $1`, roots[victim]).Scan(&victimRows); err != nil {
			t.Fatalf("round %d count victim rows: %v", r, err)
		}
		if victimRows != 0 {
			t.Fatalf("round %d: victim %s still has %d rows in Postgres", r, roots[victim], victimRows)
		}

		// Control: sync only, no maintenance.
		if err := ctrl.syncOnce(ctx); err != nil {
			t.Fatalf("round %d control syncOnce: %v", r, err)
		}

		// Maintained syncer: product syncOnce + bounded maintenance.
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("round %d syncOnce: %v", r, err)
		}
		steps := wtMaintDrainAll(t, ctx, s, 5000)

		// Check both main files as they sit on disk (only PASSIVE checkpoints from code).
		fileB := wtCompactFileBytes(t, mainPath)
		indexB := wtCompactIndexBytes(t, ctx, s.db)
		st := wtMaintStats(t, ctx, s)
		live := wtCompactContentRows(t, ctx, s.db)
		pgLive := pgRowCount()
		if live != pgLive || live != len(expectedMarker) {
			t.Fatalf("round %d: live rows fts=%d meta=%d PG=%d (want %d)", r, live, wtSpaceRowCount(t, mainPath, `SELECT COUNT(*) FROM wt_fts_meta`), pgLive, len(expectedMarker))
		}
		ctrlLive := wtCompactContentRows(t, ctx, ctrl.db)
		if ctrlLive != pgLive {
			t.Fatalf("round %d: control live rows = %d, want %d", r, ctrlLive, pgLive)
		}
		wtCompactAssertLedgerIntegrity(t, ctx, s.db)
		assertMarkers(r)
		if indexB > cleanIndex*13/10 {
			t.Fatalf("round %d: maintained index %d exceeds 1.3x clean %d", r, indexB, cleanIndex)
		}
		if fileB > cleanFile*15/10 {
			t.Fatalf("round %d: maintained file %d exceeds 1.5x clean %d", r, fileB, cleanFile)
		}
		snaps = append(snaps, roundSnap{r, fileB, indexB, wtCompactFileBytes(t, ctrlPath), wtCompactIndexBytes(t, ctx, ctrl.db), st.FreelistPages, live, steps})
	}

	t.Logf("round | maintained file | maintained index | freelist | rows | ctrl file | ctrl index | steps")
	maxCtrlIdx, maxCtrlFile := int64(0), int64(0)
	for _, sn := range snaps {
		t.Logf("%5d | %8.2f MiB | %8.2f MiB | %8d | %6d | %8.2f MiB | %8.2f MiB | %d",
			sn.round, float64(sn.fileB)/1048576, float64(sn.indexB)/1048576, sn.freelist, sn.liveRows,
			float64(sn.ctrlB)/1048576, float64(sn.ctrlIdx)/1048576, sn.cyclesRun)
		if sn.ctrlIdx > maxCtrlIdx {
			maxCtrlIdx = sn.ctrlIdx
		}
		if sn.ctrlB > maxCtrlFile {
			maxCtrlFile = sn.ctrlB
		}
	}
	last := snaps[len(snaps)-1]
	// Non-vacuous guard over the peak (FTS5 natural merges pull the control
	// back down on a sawtooth, so any single sample could catch a trough).
	if maxCtrlIdx <= cleanIndex*2 {
		t.Fatalf("non-vacuous check failed: un-maintained control index peaked at %d (clean %d), never reached 2x", maxCtrlIdx, cleanIndex)
	}
	if last.indexB > cleanIndex*13/10 {
		t.Fatalf("maintained index bloat: %d vs clean %d (want <= 1.3x)", last.indexB, cleanIndex)
	}
	if last.fileB > cleanFile*15/10 {
		t.Fatalf("maintained file bloat: %d vs clean %d (want <= 1.5x)", last.fileB, cleanFile)
	}
	// The index is where the bloat lives: maintained stays below half of the
	// unmaintained peak. The file also holds content pages, which no
	// compaction can halve, so for the file the claims are that maintenance
	// keeps it within 10% of the clean file and below what the unmaintained
	// file ever reached — which itself must have grown well past clean, or
	// this scenario produced no file bloat to guard against.
	if last.indexB*2 > maxCtrlIdx {
		t.Fatalf("maintained index %d is not below half of the un-maintained peak %d", last.indexB, maxCtrlIdx)
	}
	if maxCtrlFile < cleanFile*13/10 {
		t.Fatalf("non-vacuous check failed: un-maintained file peaked at %d (clean %d), never reached 1.3x", maxCtrlFile, cleanFile)
	}
	if last.fileB > cleanFile*11/10 || last.fileB >= maxCtrlFile {
		t.Fatalf("maintained file %d exceeds 1.1x clean %d or is not below the un-maintained peak %d", last.fileB, cleanFile, maxCtrlFile)
	}
	if mode := wtCompactFreshMode(t, mainPath); mode != 2 {
		t.Fatalf("fresh file auto_vacuum mode = %d, want 2", mode)
	}
	wtCompactAssertIntegrity(t, ctx, s.db)
	wtCompactAssertIntegrity(t, ctx, ctrl.db)
	spFinal := wtMaintReadSpace(t, ctx, s)
	if spFinal.DeletedBytes == 0 {
		t.Fatal("expected deleted bytes to have been accounted during PG churn")
	}
	t.Logf("ledger after churn: deleted_bytes=%d compacted_deleted_bytes=%d (control peak index %.2fx clean, final index %.2fx clean)",
		spFinal.DeletedBytes, spFinal.CompactedDeletedBytes,
		float64(maxCtrlIdx)/float64(cleanIndex), float64(last.ctrlIdx)/float64(cleanIndex))
}
