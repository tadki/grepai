package mcp

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// wtCompactChurnConfig sizes one churn scenario: `scopes` scopes of
// `rowsPerScope` rows are built once, then `scopesPerRound` whole scopes are
// rewritten per round with the live row count held constant.
type wtCompactChurnConfig struct {
	scopes, rowsPerScope, rowBytes int
	rounds, scopesPerRound         int
	mergePages                     int
}

// wtCompactChurnScenario is the regression guard for the disk bloat: rewriting
// live rows leaves stale FTS5 postings behind, VACUUM alone cannot remove them,
// one merge cycle does, and incremental vacuum then returns the pages without
// moving a single rowid.
func wtCompactChurnScenario(t *testing.T, cfg wtCompactChurnConfig) {
	scopes, rowsPerScope, rowBytes, rounds, scopesPerRound := cfg.scopes, cfg.rowsPerScope, cfg.rowBytes, cfg.rounds, cfg.scopesPerRound
	ctx := wtCompactCtx(t, 900*time.Second)
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	db, err := openWorktreeLexicalFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("open lexical file: %v", err)
	}
	defer db.Close()
	s := wtCompactSyncerFor(dbPath, db)

	revision := make([]int, scopes)
	for scope := 0; scope < scopes; scope++ {
		wtCompactApplyRevision(t, ctx, s, scope, rowsPerScope, 0, rowBytes)
	}
	wtCompactCheckpoint(t, ctx, db)
	cleanFile := wtCompactFileBytes(t, dbPath)
	cleanIndex := wtCompactIndexBytes(t, ctx, db)
	liveRows := wtCompactContentRows(t, ctx, db)
	if liveRows != scopes*rowsPerScope {
		t.Fatalf("initial content rows = %d, want %d", liveRows, scopes*rowsPerScope)
	}
	corpusBytes := int64(scopes * rowsPerScope * rowBytes)

	type snap struct {
		round    int
		fileB    int64
		indexB   int64
		freelist int64
		rows     int
	}
	hist := []snap{{0, cleanFile, cleanIndex, 0, liveRows}}
	goneMarkers := make([]string, 0, rounds*scopesPerRound)
	for r := 1; r <= rounds; r++ {
		for k := 0; k < scopesPerRound; k++ {
			scope := (r*scopesPerRound + k) % scopes
			goneMarkers = append(goneMarkers, wtCompactMarker(fmt.Sprintf("c%d", scope), revision[scope]))
			revision[scope] = r
			wtCompactApplyRevision(t, ctx, s, scope, rowsPerScope, r, rowBytes)
		}
		wtCompactCheckpoint(t, ctx, db)
		st, err := wtFTSReadPageStats(ctx, db)
		if err != nil {
			t.Fatalf("page stats: %v", err)
		}
		hist = append(hist, snap{r, wtCompactFileBytes(t, dbPath), wtCompactIndexBytes(t, ctx, db), st.FreelistPages, wtCompactContentRows(t, ctx, db)})
	}
	rewrittenBytes := int64(rounds * scopesPerRound * rowsPerScope * rowBytes)
	for _, h := range hist {
		t.Logf("churn r=%2d file=%7.2fMiB index_blobs=%7.2fMiB freelist=%6d rows=%d", h.round,
			float64(h.fileB)/1048576, float64(h.indexB)/1048576, h.freelist, h.rows)
	}
	churned := hist[len(hist)-1]
	t.Logf("clean: file=%.2fMiB index=%.2fMiB | churned: file=%.2fMiB index=%.2fMiB | rewritten/corpus=%.1fx",
		float64(cleanFile)/1048576, float64(cleanIndex)/1048576, float64(churned.fileB)/1048576, float64(churned.indexB)/1048576,
		float64(rewrittenBytes)/float64(corpusBytes))
	if rewrittenBytes < 3*corpusBytes {
		t.Fatalf("churn volume %.1fx must reach 3x the corpus", float64(rewrittenBytes)/float64(corpusBytes))
	}
	if churned.rows != liveRows {
		t.Fatalf("live rows changed during churn: %d -> %d", liveRows, churned.rows)
	}
	// Non-vacuous guard: this workload must bloat the unreclaimed index.
	if churned.indexB <= cleanIndex*12/10 {
		t.Fatalf("workload does not reproduce the bloat: churned index %d <= 1.2x clean %d", churned.indexB, cleanIndex)
	}
	for _, m := range goneMarkers {
		if n := wtCompactMatchCount(t, ctx, db, m); n != 0 {
			t.Fatalf("rewritten-away marker %s still matches %d rows", m, n)
		}
	}
	liveMarker := wtCompactMarker("c0", revision[0])
	if n := wtCompactMatchCount(t, ctx, db, liveMarker); n != rowsPerScope {
		t.Fatalf("live marker %s matches %d rows, want %d", liveMarker, n, rowsPerScope)
	}
	idsBefore := wtCompactDumpRowIDs(t, ctx, db)

	// Control: VACUUM alone cannot drop stale postings — they are live rows of
	// chunks_fts_data until FTS5 merges the b-trees holding them.
	vacPath := filepath.Join(t.TempDir(), "vacuum_only.sqlite")
	data, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read churned file: %v", err)
	}
	if err := os.WriteFile(vacPath, data, 0o600); err != nil {
		t.Fatalf("write control copy: %v", err)
	}
	vacDB, err := sql.Open("sqlite", vacPath)
	if err != nil {
		t.Fatalf("open control copy: %v", err)
	}
	if _, err := vacDB.ExecContext(ctx, `VACUUM`); err != nil {
		t.Fatalf("control VACUUM: %v", err)
	}
	wtCompactCheckpoint(t, ctx, vacDB)
	vacIndex := wtCompactIndexBytes(t, ctx, vacDB)
	vacFile := wtCompactFileBytes(t, vacPath)
	vacDB.Close()
	t.Logf("VACUUM alone: file=%.2fMiB index=%.2fMiB (%.2fx clean index)", float64(vacFile)/1048576, float64(vacIndex)/1048576, float64(vacIndex)/float64(cleanIndex))
	if vacIndex <= cleanIndex*12/10 {
		t.Fatalf("VACUUM alone removed stale postings (index %d vs clean %d): the root-cause model is refuted", vacIndex, cleanIndex)
	}

	// The fix: one incremental-optimize cycle, then incremental vacuum.
	conn := wtCompactPin(t, ctx, db)
	slices := 0
	done := false
	start := time.Now()
	for i := 0; i < 200000; i++ {
		done, err = wtFTSMergeSlice(ctx, conn, cfg.mergePages, i == 0)
		if err != nil {
			t.Fatalf("merge slice %d: %v", i, err)
		}
		slices++
		if done {
			break
		}
	}
	if !done {
		t.Fatalf("compaction cycle did not finish within %d slices", slices)
	}
	mergeElapsed := time.Since(start)
	wtCompactCheckpoint(t, ctx, db)
	mergedIndex := wtCompactIndexBytes(t, ctx, db)
	mergedFile := wtCompactFileBytes(t, dbPath)
	st, err := wtFTSReadPageStats(ctx, db)
	if err != nil {
		t.Fatalf("page stats after merge: %v", err)
	}
	t.Logf("after merge: slices=%d time=%.2fs file=%.2fMiB index=%.2fMiB freelist=%d",
		slices, mergeElapsed.Seconds(), float64(mergedFile)/1048576, float64(mergedIndex)/1048576, st.FreelistPages)

	// Return the freed pages until the freelist stops shrinking. The product
	// floor (wtFTSVacuumFloor) is a policy for the syncer's loop, not a property
	// of the primitive, so the scenario drains the freelist completely.
	vacSteps := 0
	prevFree := int64(-1)
	for i := 0; i < 2000; i++ {
		st, err = wtFTSReadPageStats(ctx, db)
		if err != nil {
			t.Fatalf("page stats during vacuum: %v", err)
		}
		if st.FreelistPages == 0 || (prevFree >= 0 && st.FreelistPages >= prevFree) {
			break
		}
		prevFree = st.FreelistPages
		if err := wtFTSIncrementalVacuum(ctx, conn, wtFTSVacuumPagesPerStep); err != nil {
			t.Fatalf("incremental vacuum step %d: %v", i, err)
		}
		vacSteps++
	}
	wtCompactCheckpoint(t, ctx, db)
	finalFile := wtCompactFileBytes(t, dbPath)
	finalIndex := wtCompactIndexBytes(t, ctx, db)
	t.Logf("after vacuum: steps=%d file=%.2fMiB index=%.2fMiB (%.2fx / %.2fx clean)", vacSteps,
		float64(finalFile)/1048576, float64(finalIndex)/1048576,
		float64(finalFile)/float64(cleanFile), float64(finalIndex)/float64(cleanIndex))

	if finalIndex > cleanIndex*115/100 {
		t.Fatalf("merge cycle did not reclaim the index: %d vs clean %d", finalIndex, cleanIndex)
	}
	if finalFile > cleanFile*125/100 {
		t.Fatalf("compaction did not reclaim the file: %d vs clean %d", finalFile, cleanFile)
	}

	idsAfter := wtCompactDumpRowIDs(t, ctx, db)
	if len(idsBefore) != len(idsAfter) {
		t.Fatalf("row count changed across compaction: %d -> %d", len(idsBefore), len(idsAfter))
	}
	for i := range idsBefore {
		if idsBefore[i] != idsAfter[i] {
			t.Fatalf("rowid at %d changed: %s -> %s", i, idsBefore[i], idsAfter[i])
		}
	}
	if n := wtCompactMatchCount(t, ctx, db, liveMarker); n != rowsPerScope {
		t.Fatalf("live marker %s matches %d rows after compaction, want %d", liveMarker, n, rowsPerScope)
	}
	for _, m := range goneMarkers {
		if n := wtCompactMatchCount(t, ctx, db, m); n != 0 {
			t.Fatalf("rewritten-away marker %s matches %d rows after compaction", m, n)
		}
	}
	wtCompactAssertIntegrity(t, ctx, db)
	wtCompactAssertLedgerIntegrity(t, ctx, db)
}

func TestWTFTSCompactionReclaimsChurnBloat(t *testing.T) {
	wtCompactChurnScenario(t, wtCompactChurnConfig{
		scopes: 5, rowsPerScope: 60, rowBytes: 650,
		rounds: 18, scopesPerRound: 1, mergePages: 64,
	})
}

// TestWTFTSCompactionReclaimsChurnBloatLarge runs the same guard on a larger
// corpus where the LSM has several levels. It is opt-in because the race-enabled
// default build needs minutes to write this volume; set
// GREPAI_WTFTS_COMPACTION_REPRO=1 to run it.
func TestWTFTSCompactionReclaimsChurnBloatLarge(t *testing.T) {
	if os.Getenv("GREPAI_WTFTS_COMPACTION_REPRO") != "1" {
		t.Skip("GREPAI_WTFTS_COMPACTION_REPRO is not 1; skipping opt-in large churn reproduction")
	}
	wtCompactChurnScenario(t, wtCompactChurnConfig{
		scopes: 8, rowsPerScope: 400, rowBytes: 1200,
		rounds: 12, scopesPerRound: 2, mergePages: wtFTSMergePagesPerSlice,
	})
}
