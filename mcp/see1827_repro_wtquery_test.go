package mcp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/search"
	"github.com/yoanbernabeu/grepai/store"
)

// TestSEE1827W2SyncHelperProcess is the W2 separate-process sync worker entry
// (spawned with -test.run from the repro harness). It is a no-op unless
// SEE1827_SYNC_HELPER=1 and never calls t.Fatalf for stop-file shutdown.
func TestSEE1827W2SyncHelperProcess(t *testing.T) {
	if os.Getenv("SEE1827_SYNC_HELPER") != "1" {
		return
	}
	dsn := os.Getenv("SEE1827_W2_DSN")
	dbPath := os.Getenv("SEE1827_W2_DB")
	statsPath := os.Getenv("SEE1827_W2_STATS")
	readyPath := os.Getenv("SEE1827_W2_READY")
	stopPath := os.Getenv("SEE1827_W2_STOP")

	ctx := context.Background()
	s := newWorktreeFTSSyncer(dsn, dbPath)
	if err := s.open(ctx); err != nil {
		t.Fatalf("helper open syncer: %v", err)
	}
	defer s.close()

	var scopeRows int64
	var avgRowB float64
	if err := s.pool.QueryRow(ctx, `SELECT count(*), COALESCE(AVG(octet_length(id)+octet_length(file_path)+octet_length(content)+8),0) FROM grepai_worktree_chunks`).Scan(&scopeRows, &avgRowB); err != nil {
		t.Fatalf("helper scope stats: %v", err)
	}

	if err := os.WriteFile(readyPath, []byte("1"), 0o644); err != nil {
		t.Fatalf("write ready file: %v", err)
	}

	var passMs []float64
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	lastPass := time.Now()
	for range ticker.C {
		if _, err := os.Stat(stopPath); err == nil {
			break
		}
		if time.Since(lastPass) < time.Second {
			continue
		}
		t0 := time.Now()
		if err := s.syncOnce(ctx); err != nil {
			t.Logf("helper syncOnce error: %v", err)
		}
		passMs = append(passMs, msSince(t0))
		lastPass = time.Now()
	}

	out := map[string]any{
		"scope_rows":         scopeRows,
		"pass_count":         len(passMs),
		"pass_ms":            statsSummary(passMs),
		"pass_samples_ms":    passMs,
		"sync_busy_ms_total": sumFloats(passMs),
		"pg_rows_read_total": float64(len(passMs)) * float64(scopeRows), "pg_bytes_read_total": float64(len(passMs)) * float64(scopeRows) * avgRowB,
	}
	writeJSONFile(t, statsPath, out)
}

func writeJSONFile(t *testing.T, path string, v any) {
	t.Helper()
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatalf("marshal helper stats: %v", err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatalf("write helper stats: %v", err)
	}
}

func sumFloats(a []float64) float64 {
	s := 0.0
	for _, v := range a {
		s += v
	}
	return s
}

// modifyIndicesSafe never calls t.Fatal so it is safe inside worker goroutines.
func (f *wtScopeFixture) modifyIndicesSafe(ctx context.Context, indices []int, tag string) (float64, error) {
	out := make([]store.Chunk, 0, len(indices))
	now := time.Now()
	for i, idx := range indices {
		c := f.chunks[idx]
		base := strings.Split(c.Content, "\n// edit:")[0]
		c.Content = fmt.Sprintf("%s\n// edit: %s-%d\n", base, tag, i)
		c.Hash = fmt.Sprintf("h-%s-%d", tag, idx)
		c.ContentHash = c.Hash
		c.UpdatedAt = now
		out = append(out, c)
	}
	t0 := time.Now()
	err := f.store.SaveChunks(ctx, out)
	return msSince(t0), err
}

type dirtyTracker struct {
	mu  sync.Mutex
	set map[string]bool
}

func (d *dirtyTracker) add(ids []string) {
	d.mu.Lock()
	for _, id := range ids {
		d.set[id] = true
	}
	d.mu.Unlock()
}

// snapshot returns the currently dirty IDs without removing them; IDs are only
// removed on a successful pass so a failed pass retries them on the next tick.
func (d *dirtyTracker) snapshot() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	ids := make([]string, 0, len(d.set))
	for id := range d.set {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (d *dirtyTracker) remove(ids []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, id := range ids {
		delete(d.set, id)
	}
}

// w1SlimDeltaPass implements the row-level change-mark delta read prototype for
// candidate W1 while reusing product classifyWtFtsDelta and applyWtFtsDelta.
func w1SlimDeltaPass(ctx context.Context, s *worktreeFTSSyncer, projectID string, rawIDs []string) (int, int, error) {
	if len(rawIDs) == 0 {
		return 0, 0, nil
	}
	seen := map[string]bool{}
	keys := make([]string, 0, len(rawIDs))
	for _, id := range rawIDs {
		if !seen[id] {
			seen[id] = true
			keys = append(keys, id)
		}
	}
	sort.Strings(keys)

	rows, err := s.pool.Query(ctx,
		`SELECT id, file_path, start_line, end_line, content FROM grepai_worktree_chunks WHERE project_id = $1 AND id = ANY($2)`,
		projectID, keys)
	if err != nil {
		return 0, 0, fmt.Errorf("w1 delta query: %w", err)
	}
	desired := map[string]wtFtsRow{}
	rowsRead, bytesRead := 0, 0
	for rows.Next() {
		var r wtFtsRow
		if err := rows.Scan(&r.id, &r.filePath, &r.startLine, &r.endLine, &r.content); err != nil {
			rows.Close()
			return rowsRead, bytesRead, fmt.Errorf("w1 scan delta row: %w", err)
		}
		sum := sha256.Sum256([]byte(r.content))
		r.sha = hex.EncodeToString(sum[:])
		desired[r.id] = r
		rowsRead++
		bytesRead += len(r.id) + len(r.filePath) + len(r.content) + 8
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return rowsRead, bytesRead, err
	}

	placeholders := make([]string, len(keys))
	qargs := make([]any, 0, len(keys)+1)
	qargs = append(qargs, projectID)
	for i, k := range keys {
		placeholders[i] = fmt.Sprintf("?%d", i+2)
		qargs = append(qargs, k)
	}
	metaQ := fmt.Sprintf(`SELECT chunk_key, rowid, sha FROM wt_fts_meta WHERE project_id = ?1 AND chunk_key IN (%s)`, strings.Join(placeholders, ","))
	mrows, err := s.db.QueryContext(ctx, metaQ, qargs...)
	if err != nil {
		return rowsRead, bytesRead, fmt.Errorf("w1 meta query: %w", err)
	}
	meta := map[string]wtFtsMetaRow{}
	for mrows.Next() {
		var k string
		var m wtFtsMetaRow
		if err := mrows.Scan(&k, &m.rowid, &m.sha); err != nil {
			mrows.Close()
			return rowsRead, bytesRead, err
		}
		meta[k] = m
	}
	mrows.Close()

	inserts, updates, deletes := classifyWtFtsDelta(desired, meta)
	if err := s.applyWtFtsDelta(ctx, projectID, inserts, updates, deletes); err != nil {
		return rowsRead, bytesRead, fmt.Errorf("w1 apply delta: %w", err)
	}
	return rowsRead, bytesRead, nil
}

type condRoundRaw struct {
	cond           string
	round          int
	wall, dense    []float64
	lex, fb        []float64
	passMs         []float64
	rowsReadTotal  float64
	bytesReadTotal float64
	freshnessMs    float64
	freshnessMode  string
	writeCount     int64
	extraPasses    int
	extraBusyMs    float64
	syncErrors     []string
	helperStats    map[string]any

	// Non-fatal diagnostics recorded into results JSON rather than failing the test:
	// only an exhausted round budget fails a round (item 5d).
	freshnessStatus  string
	freshnessQCount  int
	freshnessQErrs   int
	freshnessLastErr string
	catchupErr       string
	passErrMu        sync.Mutex
	passErrors       []string
	w1FailedPasses   int
	stepTimingsMs    map[string]float64
	roundRemMs       float64
}

// addPassError records a non-fatal pass diagnostic; safe for concurrent use by
// the main goroutine (sentinel, writer, teardown) and the sync goroutines.
func (rr *condRoundRaw) addPassError(msg string) {
	rr.passErrMu.Lock()
	defer rr.passErrMu.Unlock()
	rr.passErrors = append(rr.passErrors, msg)
}

func measureSyncQueryImpact(ctx context.Context, t *testing.T, st *reproState, f *wtScopeFixture, baseline map[string]any) map[string]any {
	conds := []string{"idle_sync_off", "W0_inprocess_syncOnce", "W1_slim_delta_debounce", "W2_subprocess_syncOnce"}
	rawByCond := map[string][]*condRoundRaw{}

	orders := [][]string{
		{"idle_sync_off", "W0_inprocess_syncOnce", "W1_slim_delta_debounce", "W2_subprocess_syncOnce"},
		{"W1_slim_delta_debounce", "W2_subprocess_syncOnce", "idle_sync_off", "W0_inprocess_syncOnce"},
	}
	for r, order := range orders {
		for _, cond := range order {
			t.Logf("sync query impact: round %d condition %s start", r+1, cond)
			rr := runOneSyncConditionRound(ctx, t, st, f, cond, r)
			rawByCond[cond] = append(rawByCond[cond], rr)
			t.Logf("sync query impact: %s round %d done (lex median %.2fms, fresh %.1fms status=%s, passes %d, round remaining budget %.0fms)",
				cond, r+1, statsSummary(rr.lex)["median_ms"], rr.freshnessMs, rr.freshnessStatus, len(rr.passMs), rr.roundRemMs)
		}
	}

	summaries := map[string]any{}
	var idleLexP95, idleLexMed, idleDenseP95 float64
	for _, cond := range conds {
		s := summarizeCondRounds(cond, rawByCond[cond])
		summaries[cond] = s
		if cond == "idle_sync_off" {
			idleLexP95 = s["lexical_ms"].(map[string]float64)["p95_ms"]
			idleLexMed = s["lexical_ms"].(map[string]float64)["median_ms"]
			idleDenseP95 = s["dense_ms"].(map[string]float64)["p95_ms"]
		}
	}
	for _, cond := range conds {
		s := summaries[cond].(map[string]any)
		lexP95 := s["lexical_ms"].(map[string]float64)["p95_ms"]
		lexMed := s["lexical_ms"].(map[string]float64)["median_ms"]
		denseP95 := s["dense_ms"].(map[string]float64)["p95_ms"]
		s["lexical_p95_delta_vs_idle_pct"] = round3(pctDelta(lexP95, idleLexP95))
		s["lexical_median_delta_vs_idle_pct"] = round3(pctDelta(lexMed, idleLexMed))
		s["dense_p95_delta_vs_idle_pct"] = round3(pctDelta(denseP95, idleDenseP95))
	}

	return map[string]any{
		"scope": "large 12,000-row worktree scope, ready marker present, shared worktrees_fts.sqlite synced via product syncer; Searcher runs product hybrid pipeline (FTS5 trigram BM25 scoped via wt_fts_meta + SubstringSearch short-term fallback + dense KNN)",
		"protocol": map[string]any{
			"steady_window_ms_per_round": 3000, "rounds_per_condition": 2, "query_interval_ms": 60,
			"interleaved_orders": orders,
			"writer_load":        "background writer goroutine updates 20 rotating rows via WorktreePostgresStore.SaveChunks every 1s (20 rows/s) in ALL conditions (active worktree write load held constant)",
			"W0_inprocess":       "harness ticker at product pollInterval (1s) calling product worktreeFTSSyncer.syncOnce in mcp process",
			"W1_slim":            "in-process loop, dirty-ID delta read (id = ANY) of coalesced written rows only + min interval between passes 1200ms; reuses product classifyWtFtsDelta + applyWtFtsDelta. Dirty IDs are removed only after a successful pass so failed passes retry them on a later tick. Note: does not compact SQLite continuously; real W1 also needs delete tombstones for hard DELETEs",
			"W2_subprocess":      "separate OS process running product worktreeFTSSyncer.syncOnce on 1s cadence against same PG scope and same worktrees_fts.sqlite file (stop-file clean exit, no kill); mcp process itself issues no sync PG queries and holds no sync write pool",
			"freshness":          "sentinel chunk written via SaveChunks; freshness_lag_ms measured from SaveChunks commit completion to sentinel token appearing in read-only SQLite chunks_fts MATCH poll (15ms ticker, 240s freshness cap); query errors during polling are counted and recorded (not treated as silent misses); reaching the 240s freshness cap records a censored value with freshness_status=cap_reached_censored and does NOT fail the round; a round fails only when its round budget (rctx 300s) is exhausted",
			"caveat":             "all runs in same test binary host (go test -race for main; helper subprocess is the same -race test binary); relative comparisons within host are what matter, absolute IO latency reflects 105 sandbox disk",
		},
		"baseline_reference_12k_scope": baseline["pass_summary"],
		"by_condition":                 summaries,
	}
}

func pctDelta(v, base float64) float64 {
	if base == 0 {
		return 0
	}
	return (v - base) / base * 100
}

func summarizeCondRounds(cond string, rrs []*condRoundRaw) map[string]any {
	var wall, dense, lex, fb, passMs []float64
	var rowsTotal, bytesTotal, extraPasses, extraBusyMs float64
	var fresh []float64
	modes := []string{}
	var over5 []float64
	var passErrs, qErrs []string
	var freshStatuses []string
	var roundSteps []map[string]any
	for _, r := range rrs {
		wall = append(wall, r.wall...)
		dense = append(dense, r.dense...)
		lex = append(lex, r.lex...)
		fb = append(fb, r.fb...)
		passMs = append(passMs, r.passMs...)
		extraPasses += float64(r.extraPasses)
		extraBusyMs += r.extraBusyMs
		rowsTotal += r.rowsReadTotal
		bytesTotal += r.bytesReadTotal
		fresh = append(fresh, r.freshnessMs)
		modes = append(modes, r.freshnessMode)
		for _, p := range r.passMs {
			if p > 5000.0 {
				over5 = append(over5, round3(p))
			}
		}
		passErrs = append(passErrs, r.passErrors...)
		qErrs = append(qErrs, r.syncErrors...)
		st := r.freshnessStatus
		if st == "" {
			st = "found"
		}
		freshStatuses = append(freshStatuses, st)
		roundSteps = append(roundSteps, map[string]any{
			"round": r.round + 1, "cond": r.cond, "steps_ms": r.stepTimingsMs,
			"round_budget_remaining_ms": round3(r.roundRemMs),
			"freshness_status":          st,
			"freshness_query_errors":    r.freshnessQErrs,
			"freshness_last_error":      r.freshnessLastErr,
			"catchup_error":             r.catchupErr,
		})
	}
	censoredCount := 0
	for _, s := range freshStatuses {
		if s == "cap_reached_censored" {
			censoredCount++
		}
	}
	busyMs := extraBusyMs + sumFloats(passMs)
	out := map[string]any{
		"condition": cond, "query_samples": len(wall),
		"wall_ms": statsSummary(wall), "dense_ms": statsSummary(dense),
		"lexical_ms": statsSummary(lex), "fallback_ms": statsSummary(fb),
		"sync_pass_count_pooled": float64(len(passMs)) + extraPasses, "sync_pass_ms": statsSummary(passMs),
		"sync_busy_ms_total_pooled": round3(busyMs),
		"sync_pg_rows_read_pooled":  rowsTotal, "sync_pg_bytes_read_pooled": round3(bytesTotal),
		"freshness_lag_ms_per_round": fresh, "freshness_lag_ms_summary": statsSummary(fresh),
		"freshness_modes":            modes,
		"freshness_status_per_round": freshStatuses,
		"freshness_censored_count":   censoredCount,
		"pass_over_5s_count":         len(over5),
		"pass_durations_over_5s_ms":  over5,
		"pass_errors_nonfatal":       passErrs,
		"pass_error_count_nonfatal":  len(passErrs),
		"query_errors_nonfatal":      qErrs,
		"round_steps_and_budget":     roundSteps,
		"w1_failed_passes_nonfatal":  sumW1Failed(rrs),
	}
	perRoundMedLex := []float64{}
	for _, r := range rrs {
		perRoundMedLex = append(perRoundMedLex, round3(statsSummary(r.lex)["median_ms"]))
	}
	out["per_round_lexical_median_ms"] = perRoundMedLex
	return out
}

func sumW1Failed(rrs []*condRoundRaw) int {
	n := 0
	for _, r := range rrs {
		n += r.w1FailedPasses
	}
	return n
}

func runOneSyncConditionRound(ctx context.Context, t *testing.T, st *reproState, f *wtScopeFixture, cond string, roundIdx int) *condRoundRaw {
	rr := &condRoundRaw{cond: cond, round: roundIdx, stepTimingsMs: map[string]float64{}}
	roundT0 := time.Now()
	rctx, cancel := context.WithTimeout(ctx, roundBudgetSeconds*time.Second)
	defer cancel()
	logStep := func(step string, durMs float64) {
		rem := 0.0
		if dl, ok := rctx.Deadline(); ok {
			rem = time.Until(dl).Seconds() * 1000
		}
		t.Logf("sync impact step cond=%s round=%d step=%s dur_ms=%.1f round_budget_remaining_ms=%.1f", cond, roundIdx+1, step, durMs, rem)
	}

	// Pre-window catch-up so every condition starts from a freshly synced lexical file.
	p0 := time.Now()
	err := f.syncer.syncOnce(rctx)
	rr.stepTimingsMs["precondition_sync_ms"] = round3(msSince(p0))
	logStep("precondition_syncOnce", msSince(p0))
	if err != nil {
		if rctx.Err() != nil || ctx.Err() != nil {
			t.Fatalf("round budget exhausted during precondition syncOnce cond=%s round=%d: %v", cond, roundIdx+1, err)
		}
		rr.addPassError("precondition_syncOnce(non-budget): " + err.Error())
	}

	roWT, err := store.NewWorktreePostgresReadStore(rctx, f.dsn, f.root, 1024, "wt-sync-ns")
	if err != nil {
		t.Fatalf("worktree read store: %v", err)
	}
	defer roWT.Close()

	sc := config.SearchConfig{
		Dedup:  config.DedupConfig{Enabled: true},
		Hybrid: config.HybridConfig{Enabled: true, Backend: config.HybridBackendFTS5, SqlitePath: f.sqlite, K: 60},
	}
	qq := pickQueries(st.sample.Queries, "q16", "q00", "q40")
	queries := []reproQuery{qq[0], qq[1], qq[2]} // long ascii, mixed with 路由, short CJK only

	dirty := &dirtyTracker{set: map[string]bool{}}
	stopWrite := make(chan struct{})
	var wwg sync.WaitGroup
	var writeCnt atomic.Int64
	var writeErrMu sync.Mutex
	var writeErr error

	wwg.Add(1)
	go func() {
		defer wwg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		tick := 0
		for {
			select {
			case <-stopWrite:
				return
			case <-rctx.Done():
				return
			case <-ticker.C:
				base := (tick * 23) % (f.rows - 25)
				idxs := make([]int, 20)
				ids := make([]string, 20)
				for j := 0; j < 20; j++ {
					idxs[j] = base + j
					ids[j] = f.chunks[idxs[j]].ID
				}
				if _, err := f.modifyIndicesSafe(rctx, idxs, fmt.Sprintf("w%d-t%d", roundIdx, tick)); err != nil {
					writeErrMu.Lock()
					if writeErr == nil {
						writeErr = err
					}
					writeErrMu.Unlock()
					return
				}
				dirty.add(ids)
				writeCnt.Add(20)
				tick++
			}
		}
	}()

	localPassMs := &rrPassAccumulator{}
	stopSync := make(chan struct{})
	var swg sync.WaitGroup

	helper := startConditionSync(rctx, t, rr, f, cond, dirty, localPassMs, &stopSync, &swg)
	if cond == "W2_subprocess_syncOnce" {
		if err := waitForFile(ctx, helper.readyPath, 20*time.Second); err != nil {
			if rctx.Err() != nil || ctx.Err() != nil {
				t.Fatalf("round budget exhausted waiting for W2 helper ready: %v", err)
			}
			t.Fatalf("waiting for W2 helper ready: %v", err)
		}
	}

	timer := time.NewTimer(3 * time.Second)
	qTicker := time.NewTicker(60 * time.Millisecond)
	qi := 0
	s0 := time.Now()
loop:
	for {
		select {
		case <-timer.C:
			break loop
		case <-rctx.Done():
			break loop
		case <-qTicker.C:
			q := queries[qi%len(queries)]
			qi++
			s := search.NewSearcher(roWT, staticQueryEmbedder{vec: q.Vec}, sc)
			start := time.Now()
			_, tm, err := s.SearchWithTimings(rctx, q.Query, 10, f.root+"/")
			w := msSince(start)
			if err != nil {
				rr.syncErrors = append(rr.syncErrors, fmt.Sprintf("query(q=%s): %v", q.ID, err))
				continue
			}
			rr.wall = append(rr.wall, w)
			rr.dense = append(rr.dense, durMS(tm.Dense))
			rr.lex = append(rr.lex, durMS(tm.Lexical))
			rr.fb = append(rr.fb, durMS(tm.Fallback))
		}
	}
	timer.Stop()
	qTicker.Stop()
	rr.stepTimingsMs["steady_window_actual_ms"] = round3(msSince(s0))
	logStep("steady_window", msSince(s0))
	rr.writeCount = writeCnt.Load()

	// Freshness probe (sentinel commit -> searchable in FTS5).
	token := fmt.Sprintf("FreshToken%sr%d", condShort(cond), roundIdx)
	sentinel := store.Chunk{
		ID: f.root + "/src/sentinel_" + token + ".go_0", FilePath: f.root + "/src/sentinel_" + token + ".go",
		StartLine: 1, EndLine: 3, Content: "File: sentinel\n\n" + token + " freshness probe body",
		Vector: append([]float32(nil), f.chunks[0].Vector...), Hash: token, ContentHash: token, UpdatedAt: time.Now(),
	}
	w0 := time.Now()
	sentErr := f.store.SaveChunks(rctx, []store.Chunk{sentinel})
	rr.stepTimingsMs["sentinel_save_ms"] = round3(msSince(w0))
	logStep("sentinel_save", msSince(w0))
	if sentErr != nil {
		// A sentinel write that failed while a budget was still running makes the
		// freshness number meaningless: fail the round. A budget-caused failure
		// is only recorded; the budget-exhaustion checks below decide the round.
		if rctx.Err() != nil || ctx.Err() != nil {
			rr.addPassError("sentinel_save(budget): " + sentErr.Error())
		} else {
			t.Fatalf("sentinel save failed cond=%s round=%d (round budget not exhausted): %v", cond, roundIdx+1, sentErr)
		}
	}
	dirty.add([]string{sentinel.ID})
	tWrite := time.Now()

	switch cond {
	case "idle_sync_off":
		rr.freshnessMode = "catchup_syncOnce_after_sentinel_commit"
		t0 := time.Now()
		cctx, ccancel := context.WithTimeout(rctx, idleCatchupBudgetSeconds*time.Second)
		cerr := f.syncer.syncOnce(cctx)
		ccancel()
		rr.stepTimingsMs["idle_catchup_sync_ms"] = round3(msSince(t0))
		logStep("idle_catchup_syncOnce", msSince(t0))
		if cerr != nil {
			rr.catchupErr = cerr.Error()
			t.Logf("sync impact nonfatal catchup error cond=%s round=%d: %v", cond, roundIdx+1, cerr)
		}
		rr.extraBusyMs += msSince(t0)
		rr.extraPasses++
	default:
		rr.freshnessMode = "sync_running_steady"
	}

	pStart := time.Now()
	po := pollSentinelInSQLite(rctx, t, f.sqlite, token, tWrite, freshnessCapSeconds*time.Second)
	rr.freshnessMs = po.ms
	rr.freshnessStatus = po.status
	rr.freshnessQCount = po.queries
	rr.freshnessQErrs = po.qErrors
	rr.freshnessLastErr = po.lastErr
	rr.stepTimingsMs["freshness_poll_ms"] = round3(msSince(pStart))
	logStep("freshness_poll", msSince(pStart))
	// Measurement phase is complete once freshness returns (found or capped).
	// Anything the round rctx does after this is teardown time: errors caused by
	// rctx ending during teardown are recorded only, never fatal (item 5e).
	measurementBudgetExhausted := (po.status == "round_budget_exhausted") || (rctx.Err() != nil)

	tStop0 := time.Now()
	close(stopWrite)
	wwg.Wait()
	writeErrMu.Lock()
	failedWriteErr := writeErr
	writeErrMu.Unlock()
	if failedWriteErr != nil {
		// A writer that died mid-round (not because a budget ran out) means the
		// constant 20 rows/s write load broke down: the round no longer measures
		// the protocol, so fail it. Budget-caused deaths are recorded only.
		if rctx.Err() != nil || ctx.Err() != nil {
			rr.addPassError("writer(budget): " + failedWriteErr.Error())
		} else {
			t.Fatalf("writer thread failed mid-round cond=%s round=%d (round budget not exhausted): %v", cond, roundIdx+1, failedWriteErr)
		}
	}

	if stopSync != nil {
		close(stopSync)
		swg.Wait()
	}
	if helper.stopFn != nil {
		helper.stopFn()
	}
	rr.stepTimingsMs["teardown_ms"] = round3(msSince(tStop0))
	logStep("teardown", msSince(tStop0))

	localPassMs.mu.Lock()
	rr.passMs = append([]float64(nil), localPassMs.vals...)
	rr.rowsReadTotal = localPassMs.rowsRead
	rr.bytesReadTotal = localPassMs.bytesRead
	localPassMs.mu.Unlock()
	rr.helperStats = helper.stats
	if len(rr.helperStats) > 0 {
		rr.passMs = floatsFromAnySlice(rr.helperStats["pass_samples_ms"])
		rr.extraBusyMs = 0 // helper lifetime busy is represented by sum(rr.passMs)
		rr.rowsReadTotal = numFromAny(rr.helperStats["pg_rows_read_total"])
		rr.bytesReadTotal = numFromAny(rr.helperStats["pg_bytes_read_total"])
		rr.freshnessMode += "; pass timings measured over helper lifetime (steady+freshness)"
	}
	rr.stepTimingsMs["round_total_ms"] = round3(msSince(roundT0))
	rr.roundRemMs = 0
	if dl, ok := rctx.Deadline(); ok {
		rr.roundRemMs = time.Until(dl).Seconds() * 1000
		if rr.roundRemMs < 0 {
			rr.roundRemMs = 0
		}
	}
	t.Logf("sync impact round summary cond=%s round=%d steps_ms=%v total_ms=%.1f round_budget_remaining_ms=%.1f fresh=%.1f status=%s passes=%d pass_errors=%d",
		cond, roundIdx+1, rr.stepTimingsMs, msSince(roundT0), rr.roundRemMs, rr.freshnessMs, rr.freshnessStatus, len(rr.passMs), len(rr.passErrors))

	// Item 5(d)/(e): fail only when the round budget ran out during the measurement
	// phase (or the parent section budget ran out). Round budget ending during
	// teardown is recorded only.
	if rctx.Err() != nil {
		if measurementBudgetExhausted {
			t.Fatalf("round budget exhausted during measurement phase cond=%s round=%d rctx_err=%v (step timings %v)", cond, roundIdx+1, rctx.Err(), rr.stepTimingsMs)
		}
		rr.addPassError("teardown_round_budget_end(nonfatal): " + rctx.Err().Error())
		rr.stepTimingsMs["teardown_hit_round_budget_end"] = 1
	}
	if ctx.Err() != nil {
		t.Fatalf("section/total budget exhausted during cond=%s round=%d ctx_err=%v (step timings %v)", cond, roundIdx+1, ctx.Err(), rr.stepTimingsMs)
	}
	return rr
}

const (
	roundBudgetSeconds       = 300
	idleCatchupBudgetSeconds = 150
	freshnessCapSeconds      = 240
)

type rrPassAccumulator struct {
	mu        sync.Mutex
	vals      []float64
	rowsRead  float64
	bytesRead float64
}

type condHelper struct {
	readyPath string
	stats     map[string]any
	stopFn    func()
}

func condShort(cond string) string {
	s := strings.NewReplacer("_", "", "syncOnce", "").Replace(cond)
	if len(s) > 12 {
		s = s[:12]
	}
	return s
}

func startConditionSync(ctx context.Context, t *testing.T, rr *condRoundRaw, f *wtScopeFixture, cond string, dirty *dirtyTracker, acc *rrPassAccumulator, stopCh *chan struct{}, wg *sync.WaitGroup) condHelper {
	// rr.passErrors appends must go through addPassError (mutex): the main
	// goroutine also records sentinel and writer failures while the sync
	// goroutines started here are still running.
	switch cond {
	case "idle_sync_off":
		return condHelper{}
	case "W0_inprocess_syncOnce":
		sc := *stopCh
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-sc:
					return
				case <-ctx.Done():
					return
				case <-ticker.C:
					t0 := time.Now()
					err := f.syncer.syncOnce(ctx)
					el := msSince(t0)
					acc.mu.Lock()
					acc.vals = append(acc.vals, el)
					acc.rowsRead += float64(f.rows)
					acc.bytesRead += float64(f.rows) * f.avgRowB
					acc.mu.Unlock()
					if err != nil {
						rr.addPassError("W0_syncOnce: " + err.Error())
					}
				}
			}
		}()
		return condHelper{}
	case "W1_slim_delta_debounce":
		sc := *stopCh
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(150 * time.Millisecond)
			defer ticker.Stop()
			lastPass := time.Now().Add(-2 * time.Second)
			for {
				select {
				case <-sc:
					return
				case <-ctx.Done():
					return
				case <-ticker.C:
					if time.Since(lastPass) < 1200*time.Millisecond {
						continue
					}
					ids := dirty.snapshot()
					if len(ids) == 0 {
						continue
					}
					lastPass = time.Now()
					t0 := time.Now()
					r, b, err := w1SlimDeltaPass(ctx, f.syncer, f.root, ids)
					el := msSince(t0)
					acc.mu.Lock()
					acc.vals = append(acc.vals, el)
					acc.rowsRead += float64(r)
					acc.bytesRead += float64(b)
					acc.mu.Unlock()
					if err != nil {
						// Keep IDs in dirty so the next tick retries them; record error without failing.
						rr.w1FailedPasses++
						rr.addPassError(fmt.Sprintf("W1 delta pass (IDs retained for retry): %v", err))
					} else {
						dirty.remove(ids)
					}
				}
			}
		}()
		return condHelper{}
	case "W2_subprocess_syncOnce":
		dir := t.TempDir()
		readyPath := filepath.Join(dir, "ready")
		stopPath := filepath.Join(dir, "stop")
		statsPath := filepath.Join(dir, "stats.json")
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSEE1827W2SyncHelperProcess$", "-test.v")
		var outBuf, errBuf bytes.Buffer
		cmd.Stdout, cmd.Stderr = &outBuf, &errBuf
		cmd.Env = append(os.Environ(),
			"SEE1827_SYNC_HELPER=1",
			"SEE1827_W2_DSN="+f.dsn,
			"SEE1827_W2_DB="+f.sqlite,
			"SEE1827_W2_STATS="+statsPath,
			"SEE1827_W2_READY="+readyPath,
			"SEE1827_W2_STOP="+stopPath,
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start W2 helper process: %v", err)
		}
		h := condHelper{readyPath: readyPath, stats: map[string]any{}}
		h.stopFn = func() {
			_ = os.WriteFile(stopPath, []byte("1"), 0o644)
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case err := <-done:
				// A round/section budget end during teardown kills the helper via
				// exec.CommandContext; that shutdown is expected and must not fail
				// the test (item 5e), so record it as a non-fatal diagnostic.
				if err != nil {
					if ctx.Err() != nil {
						rr.addPassError("W2 helper killed by budget end: " + err.Error())
					} else {
						t.Errorf("W2 helper exited with error: %v\nstdout=%s\nstderr=%s", err, outBuf.String(), errBuf.String())
					}
				}
			case <-time.After(20 * time.Second):
				if ctx.Err() != nil {
					rr.addPassError("W2 helper did not exit within 20s after stop file (budget ended)")
				} else {
					t.Errorf("W2 helper did not exit within 20s after stop file\nstderr=%s", errBuf.String())
				}
			}
			if b, err := os.ReadFile(statsPath); err == nil {
				_ = json.Unmarshal(b, &h.stats)
			}
		}
		return h
	}
	return condHelper{}
}

func waitForFile(ctx context.Context, path string, timeout time.Duration) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			return fmt.Errorf("timed out waiting for file %s", path)
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if _, err := os.Stat(path); err == nil {
				return nil
			}
		}
	}
}

type freshnessOutcome struct {
	ms      float64
	status  string
	queries int
	qErrors int
	lastErr string
}

func pollSentinelInSQLite(ctx context.Context, t *testing.T, sqlitePath, token string, tWrite time.Time, capDur time.Duration) freshnessOutcome {
	out := freshnessOutcome{status: "found"}
	db, err := sql.Open("sqlite", "file:"+sqlitePath+"?mode=ro&_pragma=busy_timeout(2000)")
	if err != nil {
		out.status = "cap_reached_censored"
		out.ms = round3(msSince(tWrite))
		out.lastErr = "open ro sqlite: " + err.Error()
		out.qErrors++
		return out
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(capDur)
	defer timer.Stop()
	match := `"` + token + `"`
	for {
		select {
		case <-timer.C:
			out.status = "cap_reached_censored"
			out.ms = round3(msSince(tWrite))
			t.Logf("freshness probe reached cap (censored, not failure): token=%s elapsed_ms=%.1f query_errors=%d last_err=%s", token, out.ms, out.qErrors, out.lastErr)
			return out
		case <-ctx.Done():
			out.status = "round_budget_exhausted"
			out.ms = round3(msSince(tWrite))
			t.Logf("freshness probe stopped on context done: token=%s elapsed_ms=%.1f ctx_err=%v query_errors=%d", token, out.ms, ctx.Err(), out.qErrors)
			return out
		case <-ticker.C:
			var n int
			qErr := db.QueryRowContext(ctx, `SELECT count(*) FROM chunks_fts WHERE chunks_fts MATCH ?`, match).Scan(&n)
			out.queries++
			if qErr != nil {
				out.qErrors++
				out.lastErr = qErr.Error()
				if out.qErrors == 1 || out.qErrors%200 == 0 {
					t.Logf("freshness probe query error (recorded, continuing): token=%s qErrors=%d err=%v", token, out.qErrors, qErr)
				}
				continue
			}
			if n > 0 {
				out.status = "found"
				out.ms = round3(msSince(tWrite))
				return out
			}
		}
	}
}

func floatsFromAnySlice(v any) []float64 {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]float64, 0, len(arr))
	for _, x := range arr {
		if f, ok := x.(float64); ok {
			out = append(out, f)
		}
	}
	return out
}

func numFromAny(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case int64:
		return float64(x)
	case int:
		return float64(x)
	default:
		return 0
	}
}
