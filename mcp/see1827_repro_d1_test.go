package mcp

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite"
)

func sqlOpenSQLiteRO(path string) (*sql.DB, error) {
	return sql.Open("sqlite", "file:"+path+"?mode=ro&_pragma=busy_timeout(5000)")
}

func reproTimingQueries(s *reproSample) []reproQuery {
	return pickQueries(s.Queries, "q00", "q01", "q40")
}

func reproRecallQueries(s *reproSample) []reproQuery {
	return pickQueries(s.Queries,
		"q00", "q01", "q02", "q03", "q04", "q05", "q06", "q07", "q08", "q09", "q10", "q11",
		"q16", "q17", "q18", "q19", "q20", "q21", "q22", "q23",
		"q32", "q33", "q34", "q35", "q36", "q37",
		"q40", "q41", "q42", "q43", "q44", "q45")
}

func newExplainPool(ctx context.Context, t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool for EXPLAIN: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func measureColdSearcher(ctx context.Context, t *testing.T, cluster *reproCluster, mon *pgStatMonitor, env *denseEnv, sb string, qs []reproQuery, repsByQ map[string]int, sc config.SearchConfig) map[string]any {
	t.Helper()
	perQ := map[string]any{}
	for _, q := range qs {
		var walls, dms, lms, fms, hits, reads []float64
		var samples []map[string]float64
		for r := 0; r < repsByQ[q.ID]; r++ {
			if err := cluster.restartWithBuffers(ctx, sb, true); err != nil {
				t.Fatalf("cold restart (sb=%s): %v", sb, err)
			}
			ro, _ := env.openReadStore(ctx, nil)
			b0, _ := mon.snap(ctx)
			start := time.Now()
			res, tm, err := searchViaSearcher(ctx, ro, q, 10, "Seed/", sc)
			w := msSince(start)
			ro.Close()
			if err != nil {
				t.Fatalf("cold Searcher failed: %v", err)
			}
			d, _ := mon.delta(ctx, b0)
			sample := map[string]float64{
				"wall_ms": w, "dense_ms": durMS(tm.Dense), "lexical_ms": durMS(tm.Lexical),
				"fallback_ms": durMS(tm.Fallback), "pg_blks_hit": float64(d.BlksHit), "pg_blks_read": float64(d.BlksRead),
				"results_n": float64(len(res)),
			}
			samples = append(samples, sample)
			walls = append(walls, w)
			dms = append(dms, sample["dense_ms"])
			lms = append(lms, sample["lexical_ms"])
			fms = append(fms, sample["fallback_ms"])
			hits = append(hits, sample["pg_blks_hit"])
			reads = append(reads, sample["pg_blks_read"])
		}
		perQ[q.ID] = map[string]any{
			"raw_samples": samples, "wall_ms": statsSummary(walls), "dense_ms": statsSummary(dms),
			"lexical_ms": statsSummary(lms), "fallback_ms": statsSummary(fms),
			"pg_blks_hit": statsSummary(hits), "pg_blks_read": statsSummary(reads),
		}
	}
	return map[string]any{
		"per_query": perQ,
		"note":      "each sample = fresh cluster stop + POSIX_FADV_DONTNEED on PG files while stopped + start with target shared_buffers + brand-new store pool; runs product Searcher.SearchWithTimings (hybrid FTS5 + short-term SubstringSearch + RRF); pg_stat_database blks cover PG pages only (dense + PG substring fallback), FTS5 BM25 uses local SQLite pages",
	}
}

func measureColdExplain(ctx context.Context, t *testing.T, cluster *reproCluster, env *denseEnv, sb string, qs []reproQuery, denseLimit int) map[string]any {
	t.Helper()
	perQ := map[string]any{}
	for _, q := range qs {
		if err := cluster.restartWithBuffers(ctx, sb, true); err != nil {
			t.Fatalf("cold restart for EXPLAIN: %v", err)
		}
		pool := newExplainPool(ctx, t, env.directDSN)
		pinfo, err := runExplainDense(ctx, pool, q.Vec, denseLimit, "Seed/")
		pool.Close()
		if err != nil {
			t.Fatalf("cold EXPLAIN: %v", err)
		}
		perQ[q.ID] = pinfo
	}
	return perQ
}

func explainWarmSet(ctx context.Context, t *testing.T, env *denseEnv, qs []reproQuery, denseLimit int, extra map[string]string) map[string]any {
	t.Helper()
	pool, err := pgxpool.New(ctx, env.storeDSN(extra))
	if err != nil {
		t.Fatalf("warm EXPLAIN pool: %v", err)
	}
	defer pool.Close()
	out := map[string]any{}
	for _, q := range qs {
		pinfo, err := runExplainDense(ctx, pool, q.Vec, denseLimit, "Seed/")
		if err != nil {
			t.Fatalf("warm EXPLAIN: %v", err)
		}
		out[q.ID] = pinfo
	}
	return out
}

func runReproDenseBaseline(t *testing.T, st *reproState) {
	ctx := st.ctx
	env := setupDenseEnv(t, ctx, st, "see1827_dense")
	st.dense = env

	timingQs := reproTimingQueries(st.sample)
	coldQs := pickQueries(st.sample.Queries, "q00")
	hybridSC := denseHybridConfig(env.ftsPath) // Dedup=true -> dense fetchLimit = limit*4

	sizes := env.physicalSizes(ctx, "seeded_clean_before_d1")
	t.Logf("physical sizes: %v", sizes)

	// Exact top-60 ground truth computed once for 32 stratified sample queries (reused by D2 recall).
	ro, _ := env.openReadStore(ctx, nil)
	for _, q := range reproRecallQueries(st.sample) {
		res, err := ro.Search(ctx, q.Vec, 60, store.SearchOptions{PathPrefix: "Seed/"})
		if err != nil {
			t.Fatalf("baseline exact search: %v", err)
		}
		ids := make([]string, len(res))
		for i, r := range res {
			ids[i] = r.Chunk.ID
		}
		st.exactTop60[q.ID] = ids
	}
	ro.Close()

	perSB := map[string]any{}
	for _, sb := range []string{"128MB", "1024MB"} {
		perSB[sb] = measureBaselineAtSB(ctx, t, st, env, sb, timingQs, coldQs, hybridSC)
		st.report.sections["dense_baseline"] = map[string]any{"by_shared_buffers_partial": perSB}
		st.report.save(t)
	}

	// Broad-OR BM25 selectivity outlier measured once warm (7 common terms OR-ed).
	broadQ := pickQueries(st.sample.Queries, "q16")
	roB, _ := env.openReadStore(ctx, nil)
	broadOutlier := measureSearcherBatch(ctx, roB, st.monitor, broadQ, 10, "Seed/", hybridSC, 2)
	roB.Close()

	mcpRuns := measureMCPBaselineRuns(t, st, env)
	st.report.sections["dense_baseline"] = map[string]any{
		"physical_sizes":                       sizes,
		"seed_row_count":                       len(env.corpus.SeedChunks),
		"other_row_count":                      len(env.corpus.OtherChunks),
		"fts_row_count":                        len(env.corpus.SeedChunks),
		"fts_build_via_python_c_sqlite":        env.ftsInfo,
		"dense_fetch_limit":                    "limit*4 (Dedup.Enabled=true, matching prod EXPLAIN Limit actual rows=60 for limit=15)",
		"timing_queries":                       queryIDs(timingQs),
		"by_shared_buffers":                    perSB,
		"broad_bm25_or_query_warm_outlier_q16": broadOutlier,
		"mcp_handler_runs":                     mcpRuns,
		"alignment": map[string]any{
			"aligned": []string{
				"chunks total live rows = 41,685 (fact 2)",
				"workspace:Seed rows = 25,320 (fact 1/3); query path is handleWorkspaceSearch shape (project_id='workspace:Seed' + file_path LIKE 'Seed/%')",
				"vector(1024), Qwen3 qwen3-embedding:0.6b real vectors from sample; cosine <=>",
				"no vector index on chunks; btree indexes chunks_pkey, idx_chunks_project, idx_chunks_file, idx_chunks_project_content_cache (fact 1)",
				"shared_buffers = 128MB prod default plus 1024MB contrast (fact 2)",
				"FTS5 trigram bm25() on seed_fts.sqlite with 25,320 rows and journal_mode=delete (C SQLite builder as prod hybrid_search.py); RRF k=60; Dedup on (dense k=40 at limit=10, k=60 at limit=15)",
				"short-term CJK fallback via product SubstringSearch position(lower()) on chunks",
			},
			"not_aligned": []string{
				"PostgreSQL 18.1 locally vs 16 on prod 210 (pg0 installation on 105)",
				"pgvector 0.8.1 locally vs 0.8.6 on prod",
				"host hardware: 105 sandbox (CPU in meta, 25 GiB RAM) vs 210 Mac; cold latency includes 105 storage device behavior",
				"heap/TOAST absolute bytes differ from prod 521MB/2092MB (local sizes in physical_sizes; Heap Blocks in plans compared); content derived from 1024 real code chunks",
				"row vectors expanded from 1024 real Qwen3 prototypes to 41,685 rows with 1.5% relative-RMS Gaussian jitter (first replica bit-exact) to eliminate KNN ties; 48 query vectors are exact real Qwen3 embeddings",
			},
		},
	}
}

func queryIDs(qs []reproQuery) []string {
	out := make([]string, len(qs))
	for i, q := range qs {
		out[i] = q.ID
	}
	return out
}

func measureBaselineAtSB(ctx context.Context, t *testing.T, st *reproState, env *denseEnv, sb string, timingQs, coldQs []reproQuery, hybridSC config.SearchConfig) map[string]any {
	out := map[string]any{"shared_buffers": sb}
	if err := st.cluster.restartWithBuffers(ctx, sb, false); err != nil {
		t.Fatalf("restart sb=%s: %v", sb, err)
	}

	aaQs := pickQueries(st.sample.Queries, "q00", "q01")
	warmStore, _ := env.openReadStore(ctx, nil)
	warmupSearcher(ctx, warmStore, timingQs, 10, "Seed/", hybridSC)
	warmStore.Close()
	aaTrials := []map[string]float64{}
	for a := 0; a < 3; a++ {
		ro, _ := env.openReadStore(ctx, nil)
		b := measureSearcherBatch(ctx, ro, st.monitor, aaQs, 10, "Seed/", hybridSC, 2)
		ro.Close()
		aaTrials = append(aaTrials, map[string]float64{
			"wall_median_ms": round3(b.WallMs["median_ms"]), "dense_median_ms": round3(b.DenseMs["median_ms"]),
			"lexical_median_ms": round3(b.LexicalMs["median_ms"]), "fallback_median_ms": round3(b.FallbackMs["median_ms"]),
		})
	}
	out["aa_trials_warm"] = aaTrials
	meds := []float64{aaTrials[0]["wall_median_ms"], aaTrials[1]["wall_median_ms"], aaTrials[2]["wall_median_ms"]}
	minM, maxM := meds[0], meds[0]
	for _, m := range meds {
		if m < minM {
			minM = m
		}
		if m > maxM {
			maxM = m
		}
	}
	out["aa_wall_median_spread_pct"] = round3((maxM - minM) / maxM * 100)

	ro, _ := env.openReadStore(ctx, nil)
	batch := measureSearcherBatch(ctx, ro, st.monitor, timingQs, 10, "Seed/", hybridSC, 2)
	ro.Close()
	out["warm_hybrid_batch"] = batch
	warmExpl := explainWarmSet(ctx, t, env, coldQs, 40, nil)
	out["warm_explain_dense_sql"] = warmExpl
	st.report.appendPlans(t, "WARM dense SQL shared_buffers="+sb, planListFromMap(warmExpl))

	out["cold_searcher_hybrid"] = measureColdSearcher(ctx, t, st.cluster, st.monitor, env, sb, coldQs,
		map[string]int{"q00": 2}, hybridSC)
	coldExpl := measureColdExplain(ctx, t, st.cluster, env, sb, coldQs, 40)
	out["cold_explain_dense_sql"] = coldExpl
	st.report.appendPlans(t, "COLD dense SQL shared_buffers="+sb, planListFromMap(coldExpl))
	out["bm25_match_counts"] = countBM25MatchesForQueries(t, ctx, env.ftsPath, st.sample.Queries)
	return out
}

func countBM25MatchesForQueries(t *testing.T, ctx context.Context, ftsPath string, qs []reproQuery) map[string]int {
	t.Helper()
	db, err := sqlOpenSQLiteRO(ftsPath)
	if err != nil {
		t.Fatalf("open fts ro for match counts: %v", err)
	}
	defer db.Close()
	out := make(map[string]int, len(qs))
	for _, q := range qs {
		terms := strings.Fields(q.Query)
		var phrases []string
		for _, term := range terms {
			if len([]rune(term)) >= 3 {
				phrases = append(phrases, `"`+strings.ReplaceAll(term, `"`, `""`)+`"`)
			}
		}
		if len(phrases) == 0 {
			out[q.ID] = 0
			continue
		}
		match := strings.Join(phrases, " OR ")
		var n int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM chunks_fts WHERE chunks_fts MATCH ?`, match).Scan(&n); err != nil {
			t.Fatalf("count BM25 matches for %s: %v", q.ID, err)
		}
		out[q.ID] = n
	}
	return out
}

func planListFromMap(m map[string]any) []densePlanInfo {
	out := []densePlanInfo{}
	for _, v := range m {
		if p, ok := v.(densePlanInfo); ok {
			out = append(out, p)
		}
	}
	return out
}

func measureMCPBaselineRuns(t *testing.T, st *reproState, env *denseEnv) map[string]any {
	ctx := st.ctx
	home := wtSandboxHome(t)
	qs := pickQueries(st.sample.Queries, "q01", "q40", "q00")
	qv := map[string][]float32{}
	for _, q := range qs {
		qv[q.Query] = q.Vec
	}
	stub := mapEmbedStub(t, qv)

	dims := 1024
	ws := &config.Workspace{
		Name:  "Seed",
		Store: config.StoreConfig{Backend: "postgres", Postgres: config.PostgresConfig{DSN: env.directDSN}},
		Embedder: config.EmbedderConfig{
			Provider: "ollama", Model: "qwen3-embedding:0.6b", Endpoint: stub.URL, Dimensions: &dims,
		},
		Projects: []config.ProjectEntry{
			{Name: "king-of-likes", Path: home}, {Name: "godot-qa-toolkit", Path: home},
			{Name: "dev-forge", Path: home}, {Name: "godot-mcp", Path: home},
			{Name: "dev-forge-assets", Path: home}, {Name: "grepai", Path: home},
		},
	}
	ws.Search.Dedup = config.DedupConfig{Enabled: true}
	ws.Search.Hybrid = config.HybridConfig{Enabled: true, K: 60, Backend: config.HybridBackendFTS5, SqlitePath: env.ftsPath}
	cfg := config.DefaultWorkspaceConfig()
	if err := cfg.AddWorkspace(*ws); err != nil {
		t.Fatal(err)
	}
	if err := config.SaveWorkspaceConfig(cfg); err != nil {
		t.Fatal(err)
	}

	srv := &Server{workspaceName: "Seed"}
	lb := captureSee1827Log(t)
	res := map[string]any{}
	for _, mode := range []string{"non_compact", "compact"} {
		compact := mode == "compact"
		var walls, outBytes []float64
		for pass := 0; pass < 2; pass++ { // 2 passes x 3 queries x 2 modes = 12 MCP calls
			for _, q := range qs {
				start := time.Now()
				r, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
					"query": q.Query, "workspace": "Seed", "limit": 10, "compact": compact,
				}))
				w := msSince(start)
				if err != nil || r.IsError {
					t.Fatalf("MCP baseline run error: %v %s", err, resultText(t, r))
				}
				walls = append(walls, w)
				txt := resultText(t, r)
				outBytes = append(outBytes, float64(len(txt)))
				if pass == 0 && !compact {
					got := wtDecodeSearchResults(t, txt)
					if len(got) == 0 {
						t.Fatalf("MCP baseline search returned zero hits for q=%s", q.ID)
					}
				}
			}
		}
		res[mode] = map[string]any{"wall_ms": statsSummary(walls), "output_chars": statsSummaryPlain(outBytes), "samples": len(walls)}
	}
	lines := see1827TimingLines(lb.String())
	res["timing_line_count_for_calls"] = len(lines)
	nShow := len(lines)
	if nShow > 6 {
		nShow = 6
	}
	res["sample_grepai_search_timing_lines"] = lines[:nShow]
	res["note"] = "full handleSearch -> handleWorkspaceSearch per-request fresh store pool against isolated PG + loopback HTTP Ollama stub (embed_ms here ~1-2ms vs prod Ollama ~42ms on 210; total server-side time dominated by dense/lexical/fallback legs); embedding HTTP is local loopback so 210 is never contacted"
	return res
}

// runReproDenseD1 measures recall-preserving candidates: cache/planner GUCs and
// bloat cleanup (VACUUM vs VACUUM FULL vs REINDEX), proving row-by-row identity.
func runReproDenseD1(t *testing.T, st *reproState) {
	ctx := st.ctx
	env := st.dense
	timingQs := reproTimingQueries(st.sample)

	if err := st.cluster.restartWithBuffers(ctx, "128MB", false); err != nil {
		t.Fatalf("restart 128MB for D1: %v", err)
	}
	cleanStore, _ := env.openReadStore(ctx, nil)
	cleanDenseWarm := measureStoreSearchBatch(ctx, cleanStore, st.monitor, timingQs, 40, "Seed/", 5)
	cleanStore.Close()
	cleanFingers := fingerprintsForQueries(ctx, t, env, nil, timingQs, 40)

	gucsOut := map[string]any{}
	for _, spec := range []struct {
		name string
		gucs map[string]string
	}{
		{"work_mem_64MB", map[string]string{"work_mem": "64MB"}},
		{"enable_bitmapscan_off", map[string]string{"enable_bitmapscan": "off"}},
	} {
		gucsOut[spec.name] = measureGUCVariant(ctx, t, st, env, spec.gucs, timingQs, cleanFingers)
	}

	d1 := map[string]any{
		"baseline_pure_dense_store_search_limit40_128MB": cleanDenseWarm,
		"baseline_physical_sizes":                        env.physicalSizes(ctx, "d1_clean_start"),
		"guc_candidates_shared_buffers_128MB":            gucsOut,
		"shared_buffers_1024MB_reference":                "see sections.dense_baseline.by_shared_buffers['1024MB'] vs ['128MB'] (warm A/A + warm batch + cold runs at both settings)",
		"bloat_vacuum":                                   measureBloatAndVacuum(ctx, t, st, env, timingQs, cleanFingers),
	}
	st.report.sections["dense_d1_candidates"] = d1
}

func measureGUCVariant(ctx context.Context, t *testing.T, st *reproState, env *denseEnv, gucs map[string]string, qs []reproQuery, cleanFingers map[string][]string) map[string]any {
	ro, _ := env.openReadStore(ctx, gucs)
	b := measureStoreSearchBatch(ctx, ro, st.monitor, qs, 40, "Seed/", 5)
	ro.Close()
	gotFingers := fingerprintsForQueries(ctx, t, env, gucs, qs, 40)
	explain := explainWarmSet(ctx, t, env, pickQueries(st.sample.Queries, "q16"), 40, gucs)
	return map[string]any{
		"gucs": gucs, "shared_buffers": "128MB (prod default)", "measurement": "pure dense leg via product PostgresStore.Search at limit=40",
		"warm_store_search_limit40":                b,
		"results_identical_to_baseline_row_by_row": reflect.DeepEqual(gotFingers, cleanFingers),
		"warm_explain_q16":                         explain,
	}
}

func fingerprintsForQueries(ctx context.Context, t *testing.T, env *denseEnv, extra map[string]string, qs []reproQuery, limit int) map[string][]string {
	t.Helper()
	ro, _ := env.openReadStore(ctx, extra)
	defer ro.Close()
	out := make(map[string][]string, len(qs))
	for _, q := range qs {
		res, err := ro.Search(ctx, q.Vec, limit, store.SearchOptions{PathPrefix: "Seed/"})
		if err != nil {
			t.Fatalf("fingerprint search: %v", err)
		}
		out[q.ID] = resultFingerprints(res)
	}
	return out
}

func (e *denseEnv) execFreshAdmin(ctx context.Context, sqlText string) error {
	conn, err := pgx.Connect(ctx, e.directDSN)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	_, err = conn.Exec(ctx, sqlText)
	return err
}

func measureBloatAndVacuum(ctx context.Context, t *testing.T, st *reproState, env *denseEnv, qs []reproQuery, cleanFingers map[string][]string) map[string]any {
	out := map[string]any{}
	collectState := func(stage string, withCold bool) map[string]any {
		m := map[string]any{"stage": stage, "physical_sizes": env.physicalSizes(ctx, stage)}
		fresh := env.adminConn(ctx)
		var live, dead int64
		if err := fresh.QueryRow(ctx, `SELECT n_live_tup, n_dead_tup FROM pg_stat_user_tables WHERE schemaname=$1 AND relname='chunks'`, env.schema).Scan(&live, &dead); err == nil {
			m["n_live_tup_est"] = live
			m["n_dead_tup_est"] = dead
		}
		fresh.Close(ctx) // close before any possible restart inside cold measurements
		ro, _ := env.openReadStore(ctx, nil)
		m["warm_store_search_limit40"] = measureStoreSearchBatch(ctx, ro, st.monitor, qs, 40, "Seed/", 4)
		ro.Close()
		m["warm_explain_q16"] = explainWarmSet(ctx, t, env, pickQueries(st.sample.Queries, "q16"), 40, nil)
		m["results_identical_to_clean"] = reflect.DeepEqual(fingerprintsForQueries(ctx, t, env, nil, qs, 40), cleanFingers)
		if withCold {
			m["cold_explain_q16"] = measureColdExplain(ctx, t, st.cluster, env, "128MB", pickQueries(st.sample.Queries, "q16"), 40)
		}
		return m
	}

	if err := env.execFreshAdmin(ctx, `ALTER TABLE chunks SET (autovacuum_enabled = false)`); err != nil {
		t.Fatalf("disable autovacuum: %v", err)
	}
	if err := env.execFreshAdmin(ctx, `UPDATE chunks SET updated_at = updated_at + interval '1 second' WHERE project_id = 'workspace:Seed'`); err != nil {
		t.Fatalf("bloat update: %v", err)
	}
	if err := env.execFreshAdmin(ctx, `ANALYZE chunks`); err != nil {
		t.Fatalf("analyze after bloat: %v", err)
	}
	out["protocol"] = "1 full UPDATE of 25,320 workspace:Seed rows with autovacuum disabled (~25k dead tuples) creates heap bloat; then plain VACUUM (ANALYZE) vs VACUUM (FULL, ANALYZE) vs REINDEX TABLE measured sequentially; all states compared to pre-bloat clean fingerprints"
	out["bloated_before_vacuum"] = collectState("bloated", true)

	t0 := time.Now()
	if err := env.execFreshAdmin(ctx, `VACUUM (ANALYZE) chunks`); err != nil {
		t.Fatalf("plain VACUUM failed: %v", err)
	}
	out["plain_vacuum_duration_ms"] = round3(msSince(t0))
	out["after_plain_vacuum"] = collectState("after_plain_vacuum", false)

	t1 := time.Now()
	if err := env.execFreshAdmin(ctx, `VACUUM (FULL, ANALYZE) chunks`); err != nil {
		t.Fatalf("VACUUM FULL failed: %v", err)
	}
	_ = env.execFreshAdmin(ctx, `ALTER TABLE chunks SET (autovacuum_enabled = true)`)
	out["vacuum_full_duration_ms"] = round3(msSince(t1))
	out["after_vacuum_full"] = collectState("after_vacuum_full", true)

	t2 := time.Now()
	if err := env.execFreshAdmin(ctx, `REINDEX TABLE chunks`); err != nil {
		t.Fatalf("reindex after vacuum full: %v", err)
	}
	out["reindex_duration_ms"] = round3(msSince(t2))
	out["after_reindex_sizes"] = env.physicalSizes(ctx, "after_reindex")
	out["after_reindex_results_identical"] = reflect.DeepEqual(fingerprintsForQueries(ctx, t, env, nil, qs, 40), cleanFingers)

	if err := st.cluster.restartWithBuffers(ctx, "128MB", false); err != nil {
		t.Fatalf("restart clean state for D2: %v", err)
	}
	return out
}
