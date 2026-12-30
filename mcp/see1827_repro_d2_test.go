package mcp

import (
	"context"
	"fmt"
	"math/rand"
	"regexp"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/store"
)

var gucNameRe = regexp.MustCompile(`^[a-z][a-z0-9_.]*$`)

func verifySessionGUC(ctx context.Context, dsn, name string) (string, error) {
	if !gucNameRe.MatchString(name) {
		return "", fmt.Errorf("invalid GUC name %q", name)
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return "", err
	}
	defer func() { _ = conn.Close(ctx) }()
	var val string
	err = conn.QueryRow(ctx, "SHOW "+name).Scan(&val)
	return val, err
}

func measureStoreSearchBatch(ctx context.Context, st *store.PostgresStore, mon *pgStatMonitor, qs []reproQuery, limit int, pathPrefix string, passes int) map[string]any {
	for _, q := range qs {
		_, _ = st.Search(ctx, q.Vec, limit, store.SearchOptions{PathPrefix: pathPrefix})
	}
	var walls []float64
	perQ := map[string][]float64{}
	hitSum, readSum, passCnt := 0.0, 0.0, 0
	var statErrs []string
	for p := 0; p < passes; p++ {
		var b0 pgStatSnap
		if mon != nil {
			b0, _ = mon.snap(ctx)
		}
		for _, q := range qs {
			start := time.Now()
			_, err := st.Search(ctx, q.Vec, limit, store.SearchOptions{PathPrefix: pathPrefix})
			w := msSince(start)
			if err != nil {
				return map[string]any{"error": err.Error()}
			}
			walls = append(walls, w)
			perQ[q.ID] = append(perQ[q.ID], w)
		}
		if mon != nil && len(qs) > 0 {
			d, err := mon.delta(ctx, b0)
			if err != nil {
				statErrs = append(statErrs, err.Error())
			} else {
				hitSum += float64(d.BlksHit) / float64(len(qs))
				readSum += float64(d.BlksRead) / float64(len(qs))
				passCnt++
			}
		}
	}
	pqMed := map[string]float64{}
	for id, arr := range perQ {
		pqMed[id] = statsSummary(arr)["median_ms"]
	}
	out := map[string]any{"wall_ms": statsSummary(walls), "per_query_median_ms": pqMed, "calls": len(walls)}
	if len(statErrs) > 0 {
		out["pg_stat_errors"] = statErrs
	}
	if passCnt > 0 {
		out["blks_hit_per_call_avg"] = round3(hitSum / float64(passCnt))
		out["blks_read_per_call_avg"] = round3(readSum / float64(passCnt))
	}
	return out
}

func recallFromIDs(resIDs, exactIDs []string, k int) (recall float64, returned int) {
	returned = len(resIDs)
	if returned > k {
		returned = k
	}
	nExact := len(exactIDs)
	if nExact > k {
		nExact = k
	}
	exactSet := make(map[string]bool, nExact)
	for i := 0; i < nExact; i++ {
		exactSet[exactIDs[i]] = true
	}
	hits := 0
	for i := 0; i < returned; i++ {
		if exactSet[resIDs[i]] {
			hits++
		}
	}
	return float64(hits) / float64(k), returned
}

func countBelow(arr []float64, bound float64) int {
	n := 0
	for _, v := range arr {
		if v < bound {
			n++
		}
	}
	return n
}

func round4(v float64) float64 {
	return float64(int64(v*10000+0.5)) / 10000
}

func measureANNSubConfig(ctx context.Context, t *testing.T, st *reproState, env *denseEnv, name string, gucs map[string]string, timingQs []reproQuery) map[string]any {
	out := map[string]any{"name": name, "gucs": gucs}

	ro, dsn := env.openReadStore(ctx, gucs)
	defer ro.Close()

	verified := map[string]string{}
	for k, want := range gucs {
		got, err := verifySessionGUC(ctx, dsn, k)
		if err != nil {
			t.Fatalf("SHOW %s failed: %v", k, err)
		}
		verified[k] = got
		if got != want {
			t.Fatalf("GUC %s = %q, want %q (DSN param not applied!)", k, got, want)
		}
	}
	out["verified_gucs"] = verified

	// Recall at the exact production dense fetch limits: k=40 (limit=10 x4) and
	// k=60 (limit=15 x4), each queried at its own LIMIT=k.
	ks := []int{40, 60}
	recalls := map[int][]float64{40: {}, 60: {}}
	retCounts := map[int][]float64{40: {}, 60: {}}
	recallQs := reproRecallQueries(st.sample)
	for _, q := range recallQs {
		exactIDs := st.exactTop60[q.ID]
		for _, k := range ks {
			res, err := ro.Search(ctx, q.Vec, k, store.SearchOptions{PathPrefix: "Seed/"})
			if err != nil {
				t.Fatalf("ANN search recall k=%d: %v", k, err)
			}
			resIDs := make([]string, len(res))
			for i, r := range res {
				resIDs[i] = r.Chunk.ID
			}
			r, returned := recallFromIDs(resIDs, exactIDs, k)
			recalls[k] = append(recalls[k], r)
			retCounts[k] = append(retCounts[k], float64(returned))
		}
	}
	recallOut := map[string]any{}
	for _, k := range ks {
		s := statsSummary(recalls[k])
		rs := statsSummary(retCounts[k])
		recallOut[fmt.Sprintf("k=%d", k)] = map[string]any{
			"recall_mean": round4(s["mean_ms"]), "recall_min": round4(s["min_ms"]), "recall_p50": round4(s["median_ms"]), "recall_max": round4(s["max_ms"]),
			"avg_returned_rows": round3(rs["mean_ms"]), "min_returned_rows": rs["min_ms"], "queries_with_short_result": countBelow(retCounts[k], float64(k)),
		}
	}
	out["recall_at_k"] = recallOut
	out["recall_query_count"] = len(recallQs)
	out["recall_query_ids"] = queryIDs(recallQs)
	out["recall_note"] = "product PostgresStore.Search with PathPrefix='Seed/' called at LIMIT=k for k in {40,60} (prod dense fetchLimit for limit=10 and limit=15 with Dedup x4); recall@k = |ANN top-k ∩ exact top-k| / k over 32 stratified fixed sample queries"

	out["warm_store_search_limit40"] = measureStoreSearchBatch(ctx, ro, st.monitor, timingQs[:4], 40, "Seed/", 3)
	out["warm_store_search_limit60"] = measureStoreSearchBatch(ctx, ro, st.monitor, timingQs[:4], 60, "Seed/", 2)
	out["warm_explain_dense"] = explainWithGUCs(ctx, t, env, gucs, timingQs[:2])
	st.report.appendPlans(t, "WARM ANN "+name, out["warm_explain_dense"].([]densePlanInfo))

	// Cold: one fresh cluster restart + FADV_DONTNEED per sub-config, run 6 distinct queries.
	if err := st.cluster.restartWithBuffers(ctx, "128MB", true); err != nil {
		t.Fatalf("ANN cold restart: %v", err)
	}
	roCold, _ := env.openReadStore(ctx, gucs)
	coldSeq := map[string]float64{}
	b0, _ := st.monitor.snap(ctx)
	var coldWalls []float64
	for _, q := range timingQs[:4] {
		start := time.Now()
		_, err := roCold.Search(ctx, q.Vec, 40, store.SearchOptions{PathPrefix: "Seed/"})
		if err != nil {
			t.Fatalf("cold ANN search: %v", err)
		}
		w := round3(msSince(start))
		coldSeq[q.ID] = w
		coldWalls = append(coldWalls, w)
	}
	coldDelta, _ := st.monitor.delta(ctx, b0)
	roCold.Close()
	out["cold_sequence_6_queries_ms"] = coldSeq
	out["cold_sequence_wall_ms_summary"] = statsSummary(coldWalls)
	out["cold_first_query_ms_strict_cold"] = coldSeq[timingQs[0].ID]
	out["cold_sequence_pg_pages"] = map[string]int64{"blks_hit": coldDelta.BlksHit, "blks_read": coldDelta.BlksRead}
	out["cold_note"] = "shared_buffers=128MB; 1 independent cold cycle (stop + POSIX_FADV_DONTNEED on PG files while stopped + start + fresh store pool); first query runs with coldest index pages"

	return out
}

func buildIndexTimed(ctx context.Context, t *testing.T, env *denseEnv, ddl, idxName string) (float64, int64) {
	t.Helper()
	admin := env.adminConn(ctx)
	defer func() { _ = admin.Close(ctx) }()
	start := time.Now()
	if _, err := admin.Exec(ctx, ddl); err != nil {
		t.Fatalf("create vector index %s: %v", idxName, err)
	}
	buildMs := round3(msSince(start))
	var sz int64
	if err := admin.QueryRow(ctx, `SELECT pg_relation_size($1::regclass)`, idxName).Scan(&sz); err != nil {
		t.Fatalf("index size %s: %v", idxName, err)
	}
	if _, err := admin.Exec(ctx, `ANALYZE chunks`); err != nil {
		t.Fatalf("analyze after index build: %v", err)
	}
	return buildMs, sz
}

func dropIndexAndVacuum(ctx context.Context, t *testing.T, env *denseEnv, idxName string) {
	t.Helper()
	admin := env.adminConn(ctx)
	defer func() { _ = admin.Close(ctx) }()
	if _, err := admin.Exec(ctx, `DROP INDEX IF EXISTS `+idxName); err != nil {
		t.Fatalf("drop index %s: %v", idxName, err)
	}
	if _, err := admin.Exec(ctx, `ANALYZE chunks`); err != nil {
		t.Fatalf("analyze after drop: %v", err)
	}
}

func runReproDenseD2(t *testing.T, st *reproState) {
	ctx := st.ctx
	env := st.dense
	timingQs := pickQueries(st.sample.Queries, "q16", "q17", "q00", "q03", "q32", "q34")

	if err := st.cluster.restartWithBuffers(ctx, "128MB", false); err != nil {
		t.Fatalf("restart 128MB for D2: %v", err)
	}
	exactRef := measureStoreSearchBatchOnFreshStore(ctx, t, env, st.monitor, timingQs[:6], 40, 3)
	st.report.sections["dense_d2_exact_reference_at_128MB"] = map[string]any{
		"store_search_limit40_warm": exactRef,
		"explain":                   explainWithGUCs(ctx, t, env, nil, timingQs[:2]),
		"sizes":                     env.physicalSizes(ctx, "before_d2_clean"),
	}
	st.report.save(t)

	out := map[string]any{"exact_reference_store_search_limit40": exactRef, "shared_buffers": "128MB (prod default)"}

	// ---- HNSW ----
	hnswBuildMs, hnswSize := buildIndexTimed(ctx, t, env,
		`CREATE INDEX idx_see1827_hnsw ON chunks USING hnsw (vector vector_cosine_ops) WITH (m=16, ef_construction=64)`, "idx_see1827_hnsw")
	hnswRes := map[string]any{"build_time_ms": hnswBuildMs, "index_bytes": hnswSize, "index_mib": round3(float64(hnswSize) / (1024 * 1024)), "ddl": "m=16, ef_construction=64, vector_cosine_ops"}
	configsH := []struct {
		name string
		gucs map[string]string
	}{
		{"ef40_default_iter_off", map[string]string{"hnsw.ef_search": "40"}},
		{"ef100_iter_off", map[string]string{"hnsw.ef_search": "100"}},
		{"ef100_iter_strict_order", map[string]string{"hnsw.ef_search": "100", "hnsw.iterative_scan": "strict_order"}},
	}
	for _, c := range configsH {
		hnswRes[c.name] = measureANNSubConfig(ctx, t, st, env, "HNSW_"+c.name, c.gucs, timingQs)
	}
	out["hnsw"] = hnswRes
	dropIndexAndVacuum(ctx, t, env, "idx_see1827_hnsw")
	st.report.sections["dense_d2_candidates"] = map[string]any{"partial_hnsw": hnswRes}
	st.report.save(t)

	// ---- IVFFlat ----
	ivfBuildMs, ivfSize := buildIndexTimed(ctx, t, env,
		`CREATE INDEX idx_see1827_ivfflat ON chunks USING ivfflat (vector vector_cosine_ops) WITH (lists = 100)`, "idx_see1827_ivfflat")
	ivfRes := map[string]any{"build_time_ms": ivfBuildMs, "index_bytes": ivfSize, "index_mib": round3(float64(ivfSize) / (1024 * 1024)), "ddl": "lists=100, vector_cosine_ops"}
	configsI := []struct {
		name string
		gucs map[string]string
	}{
		{"probes1_default", map[string]string{"ivfflat.probes": "1"}},
		{"probes10", map[string]string{"ivfflat.probes": "10"}},
	}
	for _, c := range configsI {
		ivfRes[c.name] = measureANNSubConfig(ctx, t, st, env, "IVFFlat_"+c.name, c.gucs, timingQs)
	}
	out["ivfflat"] = ivfRes
	dropIndexAndVacuum(ctx, t, env, "idx_see1827_ivfflat")
	st.report.save(t)

	// Watcher write cost comparison on dedicated 8k-row table reset identically per mode.
	wtestDSN, wtestSeed := setupWTestTable(ctx, t, st)
	wtestWrites := map[string]any{
		"none":    measureWatcherWriteMode(ctx, t, wtestDSN, wtestSeed, st.sample, "none"),
		"hnsw":    measureWatcherWriteMode(ctx, t, wtestDSN, wtestSeed, st.sample, "hnsw"),
		"ivfflat": measureWatcherWriteMode(ctx, t, wtestDSN, wtestSeed, st.sample, "ivfflat"),
	}
	out["watcher_write_cost_comparison"] = wtestWrites
	st.report.sections["dense_d2_candidates"] = out
}

func measureStoreSearchBatchOnFreshStore(ctx context.Context, t *testing.T, env *denseEnv, mon *pgStatMonitor, qs []reproQuery, limit, passes int) map[string]any {
	t.Helper()
	ro, _ := env.openReadStore(ctx, nil)
	defer ro.Close()
	return measureStoreSearchBatch(ctx, ro, mon, qs, limit, "Seed/", passes)
}

func explainWithGUCs(ctx context.Context, t *testing.T, env *denseEnv, gucs map[string]string, qs []reproQuery) []densePlanInfo {
	t.Helper()
	pool := newExplainPool(ctx, t, env.storeDSN(gucs))
	defer pool.Close()
	out := make([]densePlanInfo, 0, len(qs))
	for _, q := range qs {
		pinfo, err := runExplainDense(ctx, pool, q.Vec, 40, "Seed/")
		if err != nil {
			t.Fatalf("EXPLAIN ANN: %v", err)
		}
		out = append(out, pinfo)
	}
	return out
}

func setupWTestTable(ctx context.Context, t *testing.T, st *reproState) (string, []store.Chunk) {
	t.Helper()
	schema := "see1827_wtest"
	see1827CreateSchema(t, st.cluster.baseDSN, schema)
	dsn := see1827WithDSNParams(t, st.cluster.baseDSN, "", schema+",public")
	stW, err := store.NewPostgresStore(ctx, dsn, "wtest-scope", 1024, "wtest-ns")
	if err != nil {
		t.Fatalf("wtest init store: %v", err)
	}
	_ = stW.Close()
	seed := make([]store.Chunk, 6000)
	for i := range seed {
		seed[i] = buildSingleChunk(st.sample, i, i)
	}
	return dsn, seed
}

func deterministicRNG(seed int) *rand.Rand {
	return rand.New(rand.NewSource(int64(seed)))
}

func buildSingleChunk(s *reproSample, i, seedSalt int) store.Chunk {
	v := expandRowVector(s.CorpusVecs[i%len(s.CorpusVecs)], (i/len(s.CorpusVecs))+seedSalt, deterministicRNG(seedSalt+i*31))
	rel := fmt.Sprintf("wtest/src/f_%d.ext", i)
	return store.Chunk{
		ID: rel + fmt.Sprintf("_c%d", i), FilePath: rel, StartLine: 1, EndLine: 30,
		Content:     fmt.Sprintf("File: %s\n\n%s\n// row %d", rel, s.CorpusTexts[i%len(s.CorpusTexts)], i),
		Vector:      v,
		Hash:        fmt.Sprintf("h-%d-%d", i, seedSalt),
		ContentHash: fmt.Sprintf("ch-%d-%d", i, seedSalt),
		UpdatedAt:   time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC),
	}
}

func measureWatcherWriteMode(ctx context.Context, t *testing.T, wtestDSN string, seed []store.Chunk, sample *reproSample, mode string) map[string]any {
	wst, err := store.NewPostgresStore(ctx, wtestDSN, "wtest-scope", 1024, "wtest-ns")
	if err != nil {
		t.Fatalf("wtest store: %v", err)
	}
	defer wst.Close()

	admin, err := pgx.Connect(ctx, wtestDSN)
	if err != nil {
		t.Fatalf("wtest admin connect: %v", err)
	}
	defer func() { _ = admin.Close(ctx) }()

	for _, stmt := range []string{`TRUNCATE chunks`, `DROP INDEX IF EXISTS idx_wtest_hnsw`, `DROP INDEX IF EXISTS idx_wtest_ivfflat`} {
		if _, err := admin.Exec(ctx, stmt); err != nil {
			t.Fatalf("wtest reset (%s): %v", stmt, err)
		}
	}
	seedDur := saveChunksBatches(ctx, t, wst, seed, 500)
	var idxDDL, idxName string
	switch mode {
	case "hnsw":
		idxName = "idx_wtest_hnsw"
		idxDDL = `CREATE INDEX ` + idxName + ` ON chunks USING hnsw (vector vector_cosine_ops) WITH (m=16, ef_construction=64)`
	case "ivfflat":
		idxName = "idx_wtest_ivfflat"
		idxDDL = `CREATE INDEX ` + idxName + ` ON chunks USING ivfflat (vector vector_cosine_ops) WITH (lists = 100)`
	}
	idxBuildMs := 0.0
	if idxDDL != "" {
		start := time.Now()
		if _, err := admin.Exec(ctx, idxDDL); err != nil {
			t.Fatalf("create %s: %v", idxName, err)
		}
		idxBuildMs = round3(msSince(start))
	}
	if _, err := admin.Exec(ctx, `ANALYZE chunks`); err != nil {
		t.Fatalf("wtest analyze before writes: %v", err)
	}
	var indexBytesBefore int64
	_ = admin.QueryRow(ctx, `SELECT COALESCE(pg_indexes_size('chunks'),0)`).Scan(&indexBytesBefore)

	const nWrite = 400
	updates := make([]store.Chunk, nWrite)
	for i := 0; i < nWrite; i++ {
		u := seed[i]
		u.Content = u.Content + "\n// modified for write benchmark"
		u.Vector = expandRowVector(sample.CorpusVecs[(i*13)%len(sample.CorpusVecs)], 3, deterministicRNG(i+9001))
		updates[i] = u
	}
	updDur, updBatchStats := timedSaveBatches(ctx, t, wst, updates, 100)

	inserts := make([]store.Chunk, nWrite)
	for i := 0; i < nWrite; i++ {
		inserts[i] = buildSingleChunk(sample, 50000+i, 777)
		inserts[i].ID = fmt.Sprintf("brand_new_%d", i)
	}
	insDur, insBatchStats := timedSaveBatches(ctx, t, wst, inserts, 100)

	var indexBytesAfter int64
	var liveRows int64
	_ = admin.QueryRow(ctx, `SELECT pg_indexes_size('chunks'), (SELECT count(*) FROM chunks)`).Scan(&indexBytesAfter, &liveRows)

	return map[string]any{
		"mode": mode, "starting_rows": len(seed), "seed_replay_ms": round3(durMS(seedDur)),
		"vector_index_build_on_8k_ms": idxBuildMs,
		"update_400_upserts_ms":       round3(durMS(updDur)), "update_batch_100_ms": updBatchStats,
		"insert_400_new_ms": round3(durMS(insDur)), "insert_batch_100_ms": insBatchStats,
		"index_bytes_before_writes": indexBytesBefore, "index_bytes_after_writes": indexBytesAfter,
		"index_bytes_growth": indexBytesAfter - indexBytesBefore, "final_rows": liveRows,
		"protocol": "each mode resets table via TRUNCATE + re-seed 8,000 rows + ANALYZE and starts with ONLY its own vector index; product PostgresStore.SaveChunks in batches of 100; 800 update-upserts (existing IDs, changed vectors) + 800 brand-new inserts",
	}
}

func timedSaveBatches(ctx context.Context, t *testing.T, st *store.PostgresStore, chunks []store.Chunk, batchSize int) (time.Duration, map[string]float64) {
	t.Helper()
	start := time.Now()
	var batchMs []float64
	for i := 0; i < len(chunks); i += batchSize {
		end := i + batchSize
		if end > len(chunks) {
			end = len(chunks)
		}
		b0 := time.Now()
		if err := st.SaveChunks(ctx, chunks[i:end]); err != nil {
			t.Fatalf("SaveChunks write load: %v", err)
		}
		batchMs = append(batchMs, msSince(b0))
	}
	return time.Since(start), statsSummary(batchMs)
}
