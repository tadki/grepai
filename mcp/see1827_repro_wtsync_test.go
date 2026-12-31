package mcp

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/store"
)

type wtScopeFixture struct {
	name     string
	schema   string
	root     string
	dsn      string
	sqlite   string
	store    *store.WorktreePostgresStore
	syncer   *worktreeFTSSyncer
	chunks   []store.Chunk
	rows     int
	avgRowB  float64
	pageSize int64
	preload  map[string]any
}

func setupWTScope(t *testing.T, ctx context.Context, st *reproState, name, schema, root string, rows int, sqliteName string) *wtScopeFixture {
	t.Helper()
	see1827CreateSchema(t, st.cluster.baseDSN, schema)
	dsn := see1827WithDSNParams(t, st.cluster.baseDSN, "", schema+",public")
	stW, err := store.NewWorktreePostgresStore(ctx, dsn, root, 1024, "wt-sync-ns")
	if err != nil {
		t.Fatalf("worktree store %s: %v", schema, err)
	}
	t.Cleanup(func() { _ = stW.Close() })

	chunks := make([]store.Chunk, rows)
	for i := 0; i < rows; i++ {
		rel := fmt.Sprintf("src/pkg_%d/file_%d.go", i/25, i)
		content := st.sample.CorpusTexts[i%len(st.sample.CorpusTexts)] + fmt.Sprintf("\n// wt-%s-%d\n", name, i)
		chunks[i] = store.Chunk{
			ID: root + "/" + rel + "_0", FilePath: root + "/" + rel,
			StartLine: 1, EndLine: 40, Content: content,
			Vector: expandRowVector(st.sample.CorpusVecs[i%len(st.sample.CorpusVecs)], 0, deterministicRNG(i+1)),
			Hash:   fmt.Sprintf("h-%d", i), ContentHash: fmt.Sprintf("ch-%d", i),
			UpdatedAt: time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC),
		}
	}
	for i := 0; i < len(chunks); i += 500 {
		end := i + 500
		if end > len(chunks) {
			end = len(chunks)
		}
		if err := stW.SaveChunks(ctx, chunks[i:end]); err != nil {
			t.Fatalf("seed worktree chunks %s batch %d: %v", schema, i, err)
		}
	}
	if err := stW.SaveDocument(ctx, store.Document{Path: root + "/" + wtReadyMarkerRel, Hash: wtReadyMarkerHash, ModTime: time.Now(), ChunkIDs: []string{}}); err != nil {
		t.Fatalf("save wt ready marker: %v", err)
	}

	sqlitePath := filepath.Join(st.report.dir, sqliteName)
	preloadInfo := preloadWorktreeFTS(ctx, t, dsn, root, chunks, sqlitePath)

	s := wtFtsSyncerFor(t, ctx, dsn, sqlitePath)
	f := &wtScopeFixture{
		name: name, schema: schema, root: root, dsn: dsn, sqlite: sqlitePath,
		store: stW, syncer: s, chunks: chunks, rows: rows, preload: preloadInfo,
	}
	var avgB float64
	if err := s.pool.QueryRow(ctx, `SELECT COALESCE(AVG(octet_length(id)+octet_length(file_path)+octet_length(content)+8),0) FROM grepai_worktree_chunks WHERE project_id=$1`, root).Scan(&avgB); err != nil {
		t.Fatalf("avg row bytes: %v", err)
	}
	f.avgRowB = avgB
	_ = s.db.QueryRow(`PRAGMA page_size`).Scan(&f.pageSize)
	return f
}

// preloadWorktreeFTS builds initial worktrees_fts.sqlite via C SQLite using the
// exact product schema (same columns, sha = hex(sha256(content)), rowid ledger,
// generation=2 marker, and current registry chunk_version digest).
func preloadWorktreeFTS(ctx context.Context, t *testing.T, dsn, root string, chunks []store.Chunk, sqlitePath string) map[string]any {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("preload admin connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var cv int64
	if err := conn.QueryRow(ctx, `SELECT chunk_version FROM grepai_worktree_registry WHERE project_id=$1`, root).Scan(&cv); err != nil {
		t.Fatalf("read registry chunk_version for preload: %v", err)
	}

	plainPath := filepath.Join(t.TempDir(), "wt_plain.sqlite")
	db, err := sql.Open("sqlite", plainPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE raw_wt (chunk_key TEXT, file_path TEXT, start_line INT, end_line INT, content TEXT, sha TEXT, project_id TEXT)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE wt_digest (project_id TEXT PRIMARY KEY, chunk_version INTEGER NOT NULL)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`INSERT INTO raw_wt (chunk_key, file_path, start_line, end_line, content, sha, project_id) VALUES (?,?,?,?,?,?,?)`)
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	for _, c := range chunks {
		h := sha256.Sum256([]byte(c.Content))
		if _, err := stmt.Exec(c.ID, c.FilePath, c.StartLine, c.EndLine, c.Content, hex.EncodeToString(h[:]), root); err != nil {
			t.Fatalf("insert raw_wt: %v", err)
		}
	}
	_ = stmt.Close()
	if _, err := tx.Exec(`INSERT INTO wt_digest (project_id, chunk_version) VALUES (?,?)`, root, cv); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		db.Close()
		t.Fatal(err)
	}
	_ = db.Close()

	return runPythonFTSBuilder(ctx, t, "worktree", plainPath, sqlitePath)
}

func (f *wtScopeFixture) checkpointTruncate() {
	_, _ = f.syncer.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
}

func (f *wtScopeFixture) fileSizes() (int64, int64) {
	var dbB, walB int64
	if st, err := os.Stat(f.sqlite); err == nil {
		dbB = st.Size()
	}
	if st, err := os.Stat(f.sqlite + "-wal"); err == nil {
		walB = st.Size()
	}
	return dbB, walB
}

func (f *wtScopeFixture) pageCounts() (int64, int64) {
	var pc, fl int64
	_ = f.syncer.db.QueryRow(`PRAGMA page_count`).Scan(&pc)
	_ = f.syncer.db.QueryRow(`PRAGMA freelist_count`).Scan(&fl)
	return pc, fl
}

func (f *wtScopeFixture) maxRowID() int64 {
	var m int64
	_ = f.syncer.db.QueryRow(`SELECT COALESCE(MAX(rowid),0) FROM wt_fts_meta`).Scan(&m)
	return m
}

func (f *wtScopeFixture) metaCount() int64 {
	var n int64
	_ = f.syncer.db.QueryRow(`SELECT count(*) FROM wt_fts_meta WHERE project_id=?`, f.root).Scan(&n)
	return n
}

func (f *wtScopeFixture) scopeCountAndBytes(ctx context.Context) (int64, int64) {
	var n, b int64
	_ = f.syncer.pool.QueryRow(ctx,
		`SELECT count(*), COALESCE(sum(octet_length(id)+octet_length(file_path)+octet_length(content)+8),0) FROM grepai_worktree_chunks WHERE project_id=$1`, f.root).
		Scan(&n, &b)
	return n, b
}

func (f *wtScopeFixture) modifyIndices(ctx context.Context, t *testing.T, indices []int, tag string) float64 {
	t.Helper()
	ms, err := f.modifyIndicesSafe(ctx, indices, tag)
	if err != nil {
		t.Fatalf("modify %d rows: %v", len(indices), err)
	}
	return ms
}

func runReproWorktreeSync(t *testing.T, st *reproState) {
	ctx := st.ctx
	out := map[string]any{
		"product_code_paths": "worktreeFTSSyncer.open/syncOnce/readWorktreeChunkRows/classifyWtFtsDelta/applyWtFtsDelta and WorktreePostgresStore SaveChunks; query path uses product WorktreePostgresReadStore + search.Searcher.SearchWithTimings (FTS5 scoped BM25 + SubstringSearch fallback)",
	}

	// Product Go modernc full-build reference on 150 rows (measures Go-side FTS5 write rate).
	out["product_go_full_build_reference_150rows"] = measureProductFullBuildReference(ctx, t, st, 150)

	small := setupWTScope(t, ctx, st, "small", "see1827_wtsmall",
		"/tmp/see1827-wt-small/workdir/repo-a", 2000, "wt_small_worktrees_fts.sqlite")
	large := setupWTScope(t, ctx, st, "large", "see1827_wtlarge",
		"/tmp/see1827-wt-large/workdir/repo-b", 12000, "wt_large_worktrees_fts.sqlite")

	smallBase := measureScopeSyncBaseline(ctx, t, st, small, 4)
	largeBase := measureScopeSyncBaseline(ctx, t, st, large, 4)
	out["scope_small_2000"] = smallBase
	out["scope_large_12000"] = largeBase

	smallKeys := smallBase["pass_summary"].(map[string]map[string]float64)
	largeKeys := largeBase["pass_summary"].(map[string]map[string]float64)
	smallRows := smallKeys["pg_rows_read_per_pass"]["median_ms"]
	largeRows := largeKeys["pg_rows_read_per_pass"]["median_ms"]
	if smallRows != 2000 || largeRows != 12000 {
		t.Fatalf("expected whole-scope PG read of 2000 / 12000 rows per pass, got %v / %v", smallRows, largeRows)
	}
	out["scaling_summary"] = map[string]any{
		"small_scope_rows": smallRows, "large_scope_rows": largeRows,
		"scope_row_growth_factor":     round3(largeRows / smallRows),
		"small_pg_rows_read_per_pass": smallRows, "large_pg_rows_read_per_pass": largeRows,
		"pg_rows_read_growth_factor": largeRows / smallRows,
		"small_pg_bytes_read_median": smallKeys["pg_bytes_read_per_pass"]["median_ms"],
		"large_pg_bytes_read_median": largeKeys["pg_bytes_read_per_pass"]["median_ms"],
		"small_sync_ms_median":       smallKeys["sync_ms"]["median_ms"],
		"large_sync_ms_median":       largeKeys["sync_ms"]["median_ms"],
		"explanation":                "W0 change signal is scope-level registry chunk_version; any 10-row change triggers SELECT of ALL scope rows (id, file_path, start_line, end_line, content) from grepai_worktree_chunks and sha256 per row in Go, then classifies delta and writes only changed rows to FTS5. PG rows/bytes read per pass scale linearly O(scope rows) with the scope size, not the delta size.",
	}
	st.report.sections["worktree_sync_baseline"] = out
	st.report.save(t)

	st.report.sections["worktree_sqlite_growth"] = measureSQLiteRewriteGrowth(ctx, t, small, 3, 120)
	st.report.save(t)

	st.report.sections["worktree_sync_query_impact_and_w1_w2"] = measureSyncQueryImpact(ctx, t, st, large, largeBase)
	st.report.save(t)
}

func measureProductFullBuildReference(ctx context.Context, t *testing.T, st *reproState, refRows int) map[string]any {
	t.Helper()
	// Empty SQLite file via product syncer.open so schema/DDL is 100% product-owned.
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "full_ref.sqlite")
	see1827CreateSchema(t, st.cluster.baseDSN, "see1827_wtfullref")
	dsn := see1827WithDSNParams(t, st.cluster.baseDSN, "", "see1827_wtfullref,public")
	root := "/tmp/see1827-wt-fullref/workdir/repo-ref"
	stW, err := store.NewWorktreePostgresStore(ctx, dsn, root, 1024, "wt-sync-ns")
	if err != nil {
		t.Fatalf("fullref store: %v", err)
	}
	defer stW.Close()

	chunks := make([]store.Chunk, refRows)
	for i := range chunks {
		rel := fmt.Sprintf("src/r_%d.go", i)
		chunks[i] = store.Chunk{
			ID: root + "/" + rel + "_0", FilePath: root + "/" + rel, StartLine: 1, EndLine: 40,
			Content: st.sample.CorpusTexts[i%len(st.sample.CorpusTexts)],
			Vector:  expandRowVector(st.sample.CorpusVecs[i%len(st.sample.CorpusVecs)], 0, deterministicRNG(i+1)),
			Hash:    fmt.Sprintf("h-%d", i), ContentHash: fmt.Sprintf("ch-%d", i), UpdatedAt: time.Now(),
		}
	}
	if err := stW.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("save fullref chunks: %v", err)
	}

	s := wtFtsSyncerFor(t, ctx, dsn, dbPath)
	t0 := time.Now()
	if err := s.syncOnce(ctx); err != nil {
		t.Fatalf("product full syncOnce %d rows: %v", refRows, err)
	}
	dur := msSince(t0)
	_, _ = s.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
	var dbB int64
	if st1, err := os.Stat(dbPath); err == nil {
		dbB = st1.Size()
	}
	return map[string]any{
		"rows": refRows, "sync_once_full_build_ms": round3(dur), "ms_per_row": round3(dur / float64(refRows)),
		"db_bytes_after_ref_rows": dbB,
		"note":                    "product newWorktreeFTSSyncer.open on empty file + product syncOnce building refRows (~1.8KB code) of FTS5 trigram via Go modernc under -race; initial 2k/12k lexical files preloaded via Python C SQLite to keep runtime bounded",
	}
}

func measureScopeSyncBaseline(ctx context.Context, t *testing.T, st *reproState, f *wtScopeFixture, passes int) map[string]any {
	f.checkpointTruncate()
	// No-change syncOnce pass (digest already matches registry after preload).
	nc0 := time.Now()
	if err := f.syncer.syncOnce(ctx); err != nil {
		t.Fatalf("no-change syncOnce: %v", err)
	}
	noChangeMs := msSince(nc0)
	f.checkpointTruncate()
	initDBB, _ := f.fileSizes()
	nScope, bytesScope := f.scopeCountAndBytes(ctx)
	if nScope != int64(f.rows) {
		t.Fatalf("scope row count mismatch %d != %d", nScope, f.rows)
	}

	var passRows []map[string]float64
	for p := 0; p < passes; p++ {
		f.checkpointTruncate()
		pc0, fl0 := f.pageCounts()
		dbB0, _ := f.fileSizes()

		var idxs []int
		for j := 0; j < 10; j++ {
			idxs = append(idxs, (p*37+j*13)%f.rows)
		}
		writeMs := f.modifyIndices(ctx, t, idxs, fmt.Sprintf("base-p%d", p))

		b0, err := st.monitor.snap(ctx)
		if err != nil {
			t.Fatalf("monitor snap before syncOnce: %v", err)
		}
		s0 := time.Now()
		if err := f.syncer.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce pass %d: %v", p, err)
		}
		syncMs := msSince(s0)
		d, _ := st.monitor.delta(ctx, b0)

		pc1, fl1 := f.pageCounts()
		dbB1, walB1 := f.fileSizes()
		var frames float64
		if walB1 >= 32 && f.pageSize > 0 {
			frames = float64(walB1-32) / float64(f.pageSize+32)
		}
		passRows = append(passRows, map[string]float64{
			"pg_rows_read_per_pass":      float64(nScope),
			"pg_bytes_read_per_pass":     float64(bytesScope),
			"pg_blks_hit_delta":          float64(d.BlksHit),
			"pg_blks_read_delta":         float64(d.BlksRead),
			"sync_ms":                    syncMs,
			"pg_write_10rows_ms":         writeMs,
			"sqlite_db_pages_before":     float64(pc0),
			"sqlite_db_pages_after":      float64(pc1),
			"sqlite_pages_added":         float64(pc1 - pc0),
			"sqlite_freelist_delta":      float64(fl1 - fl0),
			"sqlite_file_bytes_delta":    float64(dbB1 - dbB0),
			"sqlite_wal_bytes_written":   float64(walB1),
			"sqlite_wal_page_frames_est": frames,
		})
	}

	keys := []string{
		"pg_rows_read_per_pass", "pg_bytes_read_per_pass", "pg_blks_hit_delta", "pg_blks_read_delta",
		"sync_ms", "pg_write_10rows_ms", "sqlite_pages_added", "sqlite_freelist_delta",
		"sqlite_file_bytes_delta", "sqlite_wal_bytes_written", "sqlite_wal_page_frames_est",
	}
	return map[string]any{
		"scope_rows": f.rows, "changed_rows_per_pass": 10,
		"preload_c_sqlite_info": f.preload, "initial_db_file_bytes": initDBB,
		"no_change_sync_once_ms":    round3(noChangeMs),
		"initial_live_lexical_rows": f.metaCount(), "initial_max_rowid": f.maxRowID(),
		"avg_row_bytes_selected_cols": round3(f.avgRowB), "sqlite_page_size": f.pageSize,
		"raw_passes": passRows, "pass_summary": summarizeKeys(passRows, keys),
		"measurement_notes": map[string]string{
			"preload_note":           "initial 2k/12k lexical files preloaded via Python C SQLite with exact product schema and live sha/rowid/digest so baseline measures steady-state syncOnce on tiny deltas; product Go full-build throughput is measured separately in product_go_full_build_reference_150rows",
			"pg_rows_and_bytes_read": "readWorktreeChunkRows SQL is SELECT id, file_path, start_line, end_line, content FROM grepai_worktree_chunks WHERE project_id=$1 (all scope rows); byte sum = sum(octet_length of those 3 text cols + 8B for two int cols), cross-checked against scope row count",
			"pg_blks_deltas":         "pg_stat_database blks_hit/blks_read delta on the loopback test database across syncOnce only (SaveChunks write finished and snap taken afterwards)",
			"wal_bytes":              "PRAGMA wal_checkpoint(TRUNCATE) before pass; .sqlite-wal file size read right after syncOnce returns, before next checkpoint; wal_page_frames_est = (wal_bytes-32)/(page_size+32)",
		},
	}
}

func summarizeKeys(rows []map[string]float64, keys []string) map[string]map[string]float64 {
	out := map[string]map[string]float64{}
	for _, k := range keys {
		vals := make([]float64, 0, len(rows))
		for _, r := range rows {
			vals = append(vals, r[k])
		}
		out[k] = statsSummary(vals)
	}
	return out
}

func leastSquaresSlope(xs, ys []float64) float64 {
	if len(xs) != len(ys) || len(xs) < 2 {
		return 0
	}
	var mx, my float64
	for i := range xs {
		mx += xs[i]
		my += ys[i]
	}
	mx /= float64(len(xs))
	my /= float64(len(ys))
	var num, den float64
	for i := range xs {
		dx := xs[i] - mx
		num += dx * (ys[i] - my)
		den += dx * dx
	}
	if den == 0 {
		return 0
	}
	return num / den
}

func measureSQLiteRewriteGrowth(ctx context.Context, t *testing.T, f *wtScopeFixture, rounds, rowsPerRound int) map[string]any {
	f.checkpointTruncate()
	db0, _ := f.fileSizes()
	maxID0 := f.maxRowID()

	var hist []map[string]any
	var xs, ys []float64
	for r := 0; r < rounds; r++ {
		idxs := make([]int, rowsPerRound)
		for j := range idxs {
			idxs[j] = j // hot rows rewritten every round
		}
		f.modifyIndices(ctx, t, idxs, fmt.Sprintf("grow-r%d", r))
		s0 := time.Now()
		if err := f.syncer.syncOnce(ctx); err != nil {
			t.Fatalf("growth syncOnce round %d: %v", r, err)
		}
		syncMs := msSince(s0)
		dbBeforeCkpt, walB := f.fileSizes()
		f.checkpointTruncate()
		dbAfterCkpt, _ := f.fileSizes()
		pc, fl := f.pageCounts()
		maxID := f.maxRowID()
		if live := f.metaCount(); live != int64(f.rows) {
			t.Fatalf("growth round %d changed live lexical rows to %d (expected %d unchanged during pure rewrites)", r+1, live, f.rows)
		}
		cumRewrites := float64((r + 1) * rowsPerRound)
		xs = append(xs, cumRewrites)
		ys = append(ys, float64(dbAfterCkpt))
		hist = append(hist, map[string]any{
			"round": r + 1, "cumulative_rewrites": int(cumRewrites), "sync_ms": round3(syncMs),
			"db_bytes_before_ckpt": dbBeforeCkpt, "wal_bytes_before_ckpt": walB, "db_bytes_after_ckpt": dbAfterCkpt,
			"page_count": pc, "freelist_pages": fl, "max_rowid": maxID, "live_meta_rows": f.metaCount(),
		})
	}

	peakDB, _ := f.fileSizes()
	tOpt := time.Now()
	_, optErr := f.syncer.db.Exec(`PRAGMA optimize`)
	optMs := msSince(tOpt)
	f.checkpointTruncate()
	dbAfterOpt, _ := f.fileSizes()
	pcOpt, flOpt := f.pageCounts()

	tVac := time.Now()
	_, vacErr := f.syncer.db.Exec(`VACUUM`)
	vacMs := msSince(tVac)
	dbAfterVac, _ := f.fileSizes()
	pcVac, _ := f.pageCounts()
	maxIDAfterVac := f.maxRowID()

	const prodDB = 14211530752
	const prodMaxRowID = 3217038
	const prodLiveWTChunks = 287787

	return map[string]any{
		"protocol": fmt.Sprintf("%d rounds rewriting the same %d hot rows (%d row rewrites total) on the 2,000-row small scope; db_bytes_after_ckpt measured after wal_checkpoint(TRUNCATE) each round", rounds, rowsPerRound, rounds*rowsPerRound),
		"rounds":   rounds, "rows_per_round": rowsPerRound, "total_rewrites": rounds * rowsPerRound,
		"start_db_bytes": db0, "start_max_rowid": maxID0, "start_live_meta_rows": f.rows,
		"peak_db_bytes_after_rounds": peakDB, "max_rowid_after_vacuum": maxIDAfterVac,
		"max_rowid_growth_over_rounds":     hist[len(hist)-1]["max_rowid"].(int64) - maxID0,
		"slope_db_bytes_per_rewritten_row": round3(leastSquaresSlope(xs, ys)),
		"slope_note":                       "linear regression slope of db_bytes_after_ckpt (post-checkpoint) vs cumulative rewrites across rounds; includes segment merge / freelist effects",
		"bytes_per_rewrite_after_round1":   round3(float64(peakDB-hist[0]["db_bytes_after_ckpt"].(int64)) / float64((rounds-1)*rowsPerRound)),
		"history":                          hist,
		"optimize": map[string]any{
			"error": errString(optErr), "duration_ms": round3(optMs), "db_bytes_after_ckpt": dbAfterOpt,
			"page_count_after": pcOpt, "freelist_pages_after": flOpt,
		},
		"vacuum": map[string]any{
			"error": errString(vacErr), "duration_ms": round3(vacMs), "db_bytes_after": dbAfterVac,
			"page_count_after": pcVac, "reclaimed_bytes_vs_peak": peakDB - dbAfterVac, "max_rowid_after_vacuum": maxIDAfterVac,
		},
		"production_ratio_reference": map[string]any{
			"prod_worktrees_fts_bytes": prodDB, "prod_max_rowid": prodMaxRowID,
			"prod_live_worktree_chunks": prodLiveWTChunks, "prod_scopes": 464,
			"prod_bytes_per_max_rowid":                   round3(float64(prodDB) / float64(prodMaxRowID)),
			"prod_bytes_per_live_wt_chunk":               round3(float64(prodDB) / float64(prodLiveWTChunks)),
			"local_bytes_per_live_wt_chunk_after_growth": round3(float64(dbAfterOpt) / float64(f.rows)),
		},
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
