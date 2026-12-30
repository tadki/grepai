package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgvector/pgvector-go"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/search"
	"github.com/yoanbernabeu/grepai/store"
)

type reproState struct {
	ctx         context.Context
	cluster     *reproCluster
	monitor     *pgStatMonitor
	report      *reproReport
	sample      *reproSample
	dense       *denseEnv
	exactFinger map[string][]string
	exactTop60  map[string][]string
}

func see1827ReproBudgetSeconds(t *testing.T) (int, string) {
	t.Helper()
	if v := strings.TrimSpace(os.Getenv("GREPAI_SEE1827_REPRO_BUDGET_SECONDS")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 60 {
			t.Fatalf("invalid GREPAI_SEE1827_REPRO_BUDGET_SECONDS %q (parse error %v): must be an integer >= 60", v, err)
		}
		return n, "env GREPAI_SEE1827_REPRO_BUDGET_SECONDS override"
	}
	return 1200, "default (GREPAI_SEE1827_REPRO_BUDGET_SECONDS unset)"
}

func TestSEE1827Repro(t *testing.T) {
	baseDSN := see1827ReproBaseDSN(t)
	budgetSec, budgetSource := see1827ReproBudgetSeconds(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(budgetSec)*time.Second)
	defer cancel()

	cluster := newReproCluster(t, baseDSN)
	report := newReproReport(t)
	sample := loadReproSample(t)
	monitor, err := newPGStatMonitor(ctx, cluster)
	if err != nil {
		t.Fatalf("pg_stat monitor: %v", err)
	}
	defer monitor.close()

	report.meta = buildReproMeta(t, ctx, cluster, sample)
	// Section budgets recorded (and enforced) individually so reruns show real
	// margin per section instead of one shared deadline with no headroom.
	// worktree_sync is 900 (enlarged from 600 only): one saturated-host QA run
	// exhausted the 600s cap, so the cap must leave headroom on shared machines.
	sectionBudgets := map[string]int{
		"dense_baseline": 300, "dense_d1_candidates": 120, "dense_d2_candidates": 240, "worktree_sync": 900,
	}
	report.meta["budget_seconds_total"] = budgetSec
	report.meta["budget_source"] = budgetSource
	report.meta["budget_seconds_by_section"] = sectionBudgets
	report.save(t)

	st := &reproState{
		ctx: ctx, cluster: cluster, monitor: monitor, report: report, sample: sample,
		exactFinger: map[string][]string{}, exactTop60: map[string][]string{},
	}
	timings := map[string]float64{}
	budgetRemaining := map[string]float64{}
	section := func(name string, fn func(*testing.T, *reproState)) {
		sectionBudget, ok := sectionBudgets[name]
		if !ok {
			t.Fatalf("unknown repro section %q: no budget configured", name)
		}
		s0 := time.Now()
		sctx, scancel := context.WithTimeout(ctx, time.Duration(sectionBudget)*time.Second)
		prevCtx := st.ctx
		st.ctx = sctx
		defer scancel()
		defer func() { st.ctx = prevCtx }()
		fn(t, st)
		wallSec := round3(msSince(s0) / 1000)
		timings[name] = wallSec
		report.meta["section_wall_seconds"] = timings
		rem := float64(sectionBudget) - wallSec
		if rem < 0 {
			rem = 0
		}
		budgetRemaining[name] = round3(rem)
		report.meta["section_budget_remaining_seconds"] = budgetRemaining
		report.save(t)
	}
	section("dense_baseline", runReproDenseBaseline)
	section("dense_d1_candidates", runReproDenseD1)
	section("dense_d2_candidates", runReproDenseD2)
	section("worktree_sync", runReproWorktreeSync)
}

func buildReproMeta(t *testing.T, ctx context.Context, c *reproCluster, s *reproSample) map[string]any {
	t.Helper()
	// pgvector lives in the test database's public schema, but on a brand-new
	// test database no section has run see1827CreateSchema yet when meta is
	// built. Create it here (idempotent — the same statement the schema helper
	// and product ensureSchema use) so a fresh-DB official command survives
	// startup, and surface real query failures instead of recording an empty
	// version.
	u, err := url.Parse(c.baseDSN)
	if err != nil {
		t.Fatalf("parse test DSN for repro meta: %v", err)
	}
	testDB := strings.TrimPrefix(u.Path, "/")
	conn, err := c.connectAdmin(ctx, testDB)
	if err != nil {
		t.Fatalf("meta test-db connect (%s): %v", testDB, err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS vector SCHEMA public`); err != nil {
		t.Fatalf("ensure vector extension in test database %q: %v", testDB, err)
	}
	var pgVersion string
	if err := conn.QueryRow(ctx, `SELECT version()`).Scan(&pgVersion); err != nil {
		t.Fatalf("read pg version: %v", err)
	}
	var vecVersion string
	if err := conn.QueryRow(ctx, `SELECT extversion FROM pg_extension WHERE extname='vector'`).Scan(&vecVersion); err != nil {
		t.Fatalf("read pgvector extension version from test database %q: %v", testDB, err)
	}

	cpuModel := ""
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "model name") {
				if parts := strings.SplitN(line, ":", 2); len(parts) == 2 {
					cpuModel = strings.TrimSpace(parts[1])
				}
				break
			}
		}
	}
	return map[string]any{
		"pg_version":             pgVersion,
		"pgvector_version_local": vecVersion,
		"pgvector_version_prod":  "0.8.6 (Atlas SEE-1826 evidence §5.1; local pg0 ships 0.8.1)",
		"cpu_model_105":          cpuModel,
		"race_detector":          true,
		"vector_sample_sha256":   s.SHA256,
		"vector_sample_manifest": s.Manifest,
		"dimensions":             s.Dims,
	}
}

type denseEnv struct {
	t         *testing.T
	schema    string
	directDSN string
	ftsPath   string
	ftsInfo   map[string]any
	corpus    *denseCorpusPlan
}

func setupDenseEnv(t *testing.T, ctx context.Context, st *reproState, schema string) *denseEnv {
	t.Helper()
	see1827CreateSchema(t, st.cluster.baseDSN, schema)
	directDSN := see1827WithDSNParams(t, st.cluster.baseDSN, "", schema+",public")

	seedSt, err := store.NewPostgresStore(ctx, directDSN, "workspace:Seed", 1024, "see1827-repro")
	if err != nil {
		t.Fatalf("seed store: %v", err)
	}
	otherSt, err := store.NewPostgresStore(ctx, directDSN, "workspace:Other", 1024, "see1827-repro")
	if err != nil {
		seedSt.Close()
		t.Fatalf("other store: %v", err)
	}

	corpus := buildDenseCorpus(st.sample, 25320, 41685-25320)
	t0 := time.Now()
	saveChunksBatches(ctx, t, seedSt, corpus.SeedChunks, 500)
	saveChunksBatches(ctx, t, otherSt, corpus.OtherChunks, 500)
	_ = seedSt.Close()
	_ = otherSt.Close()
	t.Logf("seeded %d chunks via SaveChunks in %v", corpus.TotalRows, time.Since(t0))

	ftsPath := filepath.Join(st.report.dir, "seed_fts.sqlite")
	_ = os.Remove(ftsPath)
	_ = os.Remove(ftsPath + "-journal")
	ftsDur, ftsBytes, ftsInfo := buildBaselineSeedFTS(ctx, t, ftsPath, corpus.SeedChunks)
	t.Logf("built baseline FTS5 via C sqlite (%d rows) in %v, size=%d bytes", len(corpus.SeedChunks), ftsDur, ftsBytes)
	env := &denseEnv{t: t, schema: schema, directDSN: directDSN, ftsPath: ftsPath, corpus: corpus, ftsInfo: ftsInfo}
	st.cluster.extraCacheDirs = append(st.cluster.extraCacheDirs, filepath.Dir(ftsPath))
	env.analyze(ctx)
	return env
}

func (e *denseEnv) adminConn(ctx context.Context) *pgx.Conn {
	conn, err := pgx.Connect(ctx, e.directDSN)
	if err != nil {
		e.t.Fatalf("dense admin connect: %v", err)
	}
	return conn
}

func (e *denseEnv) analyze(ctx context.Context) {
	conn := e.adminConn(ctx)
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `ANALYZE chunks`); err != nil {
		e.t.Fatalf("analyze chunks: %v", err)
	}
}

func (e *denseEnv) physicalSizes(ctx context.Context, label string) map[string]any {
	conn := e.adminConn(ctx)
	defer func() { _ = conn.Close(ctx) }()
	var heap, idx, toast, total, live int64
	if err := conn.QueryRow(ctx, `SELECT pg_relation_size('chunks'), pg_indexes_size('chunks'),
		COALESCE(pg_total_relation_size((SELECT reltoastrelid FROM pg_class WHERE oid='chunks'::regclass)), 0),
		pg_total_relation_size('chunks'), (SELECT count(*) FROM chunks)`).Scan(&heap, &idx, &toast, &total, &live); err != nil {
		e.t.Fatalf("physical sizes: %v", err)
	}
	return map[string]any{
		"label": label, "heap_bytes": heap, "index_bytes": idx, "toast_bytes": toast, "total_bytes": total,
		"live_rows": live, "heap_mib": round3(float64(heap) / (1024 * 1024)), "toast_mib": round3(float64(toast) / (1024 * 1024)),
	}
}

func round3(v float64) float64 {
	return float64(int64(v*1000+0.5)) / 1000
}

func (e *denseEnv) storeDSN(extra map[string]string) string {
	u, err := url.Parse(e.directDSN)
	if err != nil {
		e.t.Fatalf("parse DSN: %v", err)
	}
	q := u.Query()
	for k, v := range extra {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func (e *denseEnv) openReadStore(ctx context.Context, extra map[string]string) (*store.PostgresStore, string) {
	dsn := e.storeDSN(extra)
	st, err := store.NewPostgresReadStore(ctx, dsn, "workspace:Seed", 1024, "see1827-repro")
	if err != nil {
		e.t.Fatalf("open read store (%v): %v", extra, err)
	}
	return st, dsn
}

func runExplainDense(ctx context.Context, pool *pgxpool.Pool, vec []float32, limit int, pathPrefix string) (densePlanInfo, error) {
	sqlText := `SELECT id, file_path, start_line, end_line, content, vector, hash, updated_at,
		1 - (vector <=> $1) as score
		FROM chunks WHERE project_id = $2`
	args := []any{pgvector.NewVector(vec), "workspace:Seed"}
	next := 3
	if pathPrefix != "" {
		sqlText += ` AND file_path LIKE $` + strconv.Itoa(next)
		args = append(args, pathPrefix+"%")
		next++
	}
	sqlText += ` ORDER BY vector <=> $1 LIMIT $` + strconv.Itoa(next)
	args = append(args, limit)
	return runExplainBuffers(ctx, pool, sqlText, args...)
}

func resultFingerprints(res []store.SearchResult) []string {
	out := make([]string, len(res))
	for i, r := range res {
		h := sha256.Sum256([]byte(r.Chunk.Content))
		out[i] = fmt.Sprintf("%s|%s|%d|%d|%s|%s", r.Chunk.ID, r.Chunk.FilePath, r.Chunk.StartLine, r.Chunk.EndLine,
			strconv.FormatFloat(float64(r.Score), 'g', -1, 32), hex.EncodeToString(h[:8]))
	}
	return out
}

type batchSummary struct {
	Calls            int                 `json:"calls"`
	Errors           []string            `json:"errors,omitempty"`
	WallMs           map[string]float64  `json:"wall_ms"`
	DenseMs          map[string]float64  `json:"dense_ms"`
	LexicalMs        map[string]float64  `json:"lexical_ms"`
	FallbackMs       map[string]float64  `json:"fallback_ms"`
	PerQueryWallMed  map[string]float64  `json:"per_query_wall_median_ms"`
	BlksHitPerCall   float64             `json:"blks_hit_per_call_avg"`
	BlksReadPerCall  float64             `json:"blks_read_per_call_avg"`
	ResultsByQueryID map[string][]string `json:"-"`
}

func warmupSearcher(ctx context.Context, st store.VectorStore, qs []reproQuery, limit int, pathPrefix string, sc config.SearchConfig) {
	for _, q := range qs {
		_, _, _ = searchViaSearcher(ctx, st, q, limit, pathPrefix, sc)
	}
}

func measureSearcherBatch(ctx context.Context, st store.VectorStore, mon *pgStatMonitor, qs []reproQuery, limit int, pathPrefix string, sc config.SearchConfig, passes int) batchSummary {
	out := batchSummary{
		PerQueryWallMed: map[string]float64{}, ResultsByQueryID: map[string][]string{},
	}
	var walls, dens, lexs, fbs []float64
	perQ := map[string][]float64{}
	hitAvgSum, readAvgSum, passCnt := 0.0, 0.0, 0
	for p := 0; p < passes; p++ {
		var b0 pgStatSnap
		if mon != nil {
			b0, _ = mon.snap(ctx)
		}
		for _, q := range qs {
			start := time.Now()
			res, tm, err := searchViaSearcher(ctx, st, q, limit, pathPrefix, sc)
			w := msSince(start)
			if err != nil {
				out.Errors = append(out.Errors, q.ID+": "+err.Error())
				continue
			}
			if p == 0 {
				out.ResultsByQueryID[q.ID] = resultFingerprints(res)
			}
			walls = append(walls, w)
			dens = append(dens, durMS(tm.Dense))
			lexs = append(lexs, durMS(tm.Lexical))
			fbs = append(fbs, durMS(tm.Fallback))
			perQ[q.ID] = append(perQ[q.ID], w)
		}
		if mon != nil && len(qs) > 0 {
			d, err := mon.delta(ctx, b0)
			if err != nil {
				out.Errors = append(out.Errors, "pg_stat delta: "+err.Error())
			} else {
				hitAvgSum += float64(d.BlksHit) / float64(len(qs))
				readAvgSum += float64(d.BlksRead) / float64(len(qs))
				passCnt++
			}
		}
	}
	out.Calls = len(walls)
	out.WallMs = statsSummary(walls)
	out.DenseMs = statsSummary(dens)
	out.LexicalMs = statsSummary(lexs)
	out.FallbackMs = statsSummary(fbs)
	for id, arr := range perQ {
		out.PerQueryWallMed[id] = statsSummary(arr)["median_ms"]
	}
	if passCnt > 0 {
		out.BlksHitPerCall = hitAvgSum / float64(passCnt)
		out.BlksReadPerCall = readAvgSum / float64(passCnt)
	}
	return out
}

func searchViaSearcher(ctx context.Context, st store.VectorStore, q reproQuery, limit int, pathPrefix string, sc config.SearchConfig) ([]store.SearchResult, search.Timings, error) {
	s := search.NewSearcher(st, staticQueryEmbedder{vec: q.Vec}, sc)
	return s.SearchWithTimings(ctx, q.Query, limit, pathPrefix)
}

func pickQueries(all []reproQuery, ids ...string) []reproQuery {
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	var out []reproQuery
	for _, q := range all {
		if want[q.ID] {
			out = append(out, q)
		}
	}
	return out
}

func mapEmbedStub(t *testing.T, qv map[string][]float32) *httptest.Server {
	t.Helper()
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Prompt string `json:"prompt"`
		}
		_ = json.Unmarshal(body, &req)
		vec, ok := qv[req.Prompt]
		if !ok {
			for _, v := range qv {
				vec = v
				break
			}
		}
		resp, _ := json.Marshal(map[string]any{"embedding": vec})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(resp)
	}))
	t.Cleanup(stub.Close)
	return stub
}
