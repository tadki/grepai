package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// statsSummary computes descriptive statistics (nearest-rank percentiles) in
// the given unit (samples must already be converted to ms).
func statsSummary(samples []float64) map[string]float64 {
	out := map[string]float64{}
	if len(samples) == 0 {
		return out
	}
	s := append([]float64(nil), samples...)
	sort.Float64s(s)
	sum := 0.0
	for _, v := range s {
		sum += v
	}
	n := len(s)
	pick := func(p float64) float64 {
		idx := int(math.Ceil(p/100*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		return s[idx]
	}
	out["n"] = float64(n)
	out["min_ms"] = s[0]
	out["median_ms"] = s[n/2]
	if n%2 == 0 {
		out["median_ms"] = (s[n/2-1] + s[n/2]) / 2
	}
	out["p90_ms"] = pick(90)
	out["p95_ms"] = pick(95)
	out["max_ms"] = s[n-1]
	out["mean_ms"] = sum / float64(n)
	return out
}

// statsSummaryPlain returns unitless descriptive stats (same nearest-rank method).
func statsSummaryPlain(samples []float64) map[string]float64 {
	s := statsSummary(samples)
	if len(s) == 0 {
		return map[string]float64{}
	}
	return map[string]float64{
		"n": s["n"], "min": s["min_ms"], "median": s["median_ms"],
		"p90": s["p90_ms"], "p95": s["p95_ms"], "max": s["max_ms"], "mean": s["mean_ms"],
	}
}

func msSince(start time.Time) float64 {
	return float64(time.Since(start).Nanoseconds()) / 1e6
}

func durMS(d time.Duration) float64 {
	return float64(d.Nanoseconds()) / 1e6
}

// pgStatSnap holds cumulative cluster database counters for one database.
type pgStatSnap struct {
	BlksRead    int64 `json:"blks_read"`
	BlksHit     int64 `json:"blks_hit"`
	TupReturned int64 `json:"tup_returned"`
	XactCommit  int64 `json:"xact_commit"`
}

type pgStatMonitor struct {
	cluster *reproCluster
	db      string
}

func newPGStatMonitor(ctx context.Context, c *reproCluster) (*pgStatMonitor, error) {
	u, err := url.Parse(c.baseDSN)
	if err != nil {
		return nil, err
	}
	db := strings.TrimPrefix(u.Path, "/")
	// Verify monitor connectivity now; each snap opens its own short-lived conn
	// on DB postgres so cluster restarts never leave a dead monitor connection.
	probe, err := c.connectAdmin(ctx, "postgres")
	if err != nil {
		return nil, err
	}
	_ = probe.Close(ctx)
	return &pgStatMonitor{cluster: c, db: db}, nil
}

func (m *pgStatMonitor) close() {}

func (m *pgStatMonitor) snap(ctx context.Context) (pgStatSnap, error) {
	conn, err := m.cluster.connectAdmin(ctx, "postgres") // lives in postgres DB so monitor SQL is excluded from db stats
	if err != nil {
		return pgStatSnap{}, err
	}
	defer func() { _ = conn.Close(ctx) }()
	var s pgStatSnap
	err = conn.QueryRow(ctx,
		`SELECT blks_read, blks_hit, tup_returned, xact_commit FROM pg_stat_database WHERE datname = $1`, m.db).
		Scan(&s.BlksRead, &s.BlksHit, &s.TupReturned, &s.XactCommit)
	return s, err
}

func (m *pgStatMonitor) delta(ctx context.Context, before pgStatSnap) (pgStatSnap, error) {
	after, err := m.snap(ctx)
	if err != nil {
		return pgStatSnap{}, err
	}
	return pgStatSnap{
		BlksRead:    after.BlksRead - before.BlksRead,
		BlksHit:     after.BlksHit - before.BlksHit,
		TupReturned: after.TupReturned - before.TupReturned,
		XactCommit:  after.XactCommit - before.XactCommit,
	}, nil
}

// densePlanInfo summarizes EXPLAIN (ANALYZE, BUFFERS) text output for a query.
type densePlanInfo struct {
	PlanText        string   `json:"plan_text"`
	PlanningMs      float64  `json:"planning_ms"`
	ExecutionMs     float64  `json:"execution_ms"`
	SharedHit       int64    `json:"shared_hit_pages"`
	SharedRead      int64    `json:"shared_read_pages"`
	TotalPages      int64    `json:"total_pages"`
	TotalGiB        float64  `json:"total_gib"`
	HeapExactBlocks int64    `json:"heap_exact_blocks"`
	HeapLossyBlocks int64    `json:"heap_lossy_blocks"`
	Nodes           []string `json:"node_types"`
	UsesVectorIdx   bool     `json:"uses_vector_index"`
}

var (
	reExecTime  = regexp.MustCompile(`Execution Time: ([0-9.]+) ms`)
	rePlanTime  = regexp.MustCompile(`Planning Time: ([0-9.]+) ms`)
	reBuffers   = regexp.MustCompile(`Buffers: shared hit=(\d+)(?: read=(\d+))?`)
	reHeapBlock = regexp.MustCompile(`Heap Blocks:(?: exact=(\d+))?(?: lossy=(\d+))?`)
	reNodeLine  = regexp.MustCompile(`^\s*(?:->\s+)?([A-Za-z][A-Za-z ]+?)(?:\s+on\s+|\s*\(|\s+using\s+)`)
)

func runExplainBuffers(ctx context.Context, pool *pgxpool.Pool, sqlText string, args ...any) (densePlanInfo, error) {
	rows, err := pool.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+sqlText, args...)
	if err != nil {
		return densePlanInfo{}, err
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return densePlanInfo{}, err
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		return densePlanInfo{}, err
	}
	return parseExplainText(strings.Join(lines, "\n")), nil
}

var reVectorLiteral = regexp.MustCompile(`'\[[0-9eE+.,\-\s]{200,}\]'`)

func parseExplainText(text string) densePlanInfo {
	text = reVectorLiteral.ReplaceAllString(text, `'<vector literal>'`)
	info := densePlanInfo{PlanText: text}
	for _, line := range strings.Split(text, "\n") {
		if m := reExecTime.FindStringSubmatch(line); m != nil {
			info.ExecutionMs, _ = strconv.ParseFloat(m[1], 64)
		}
		if m := rePlanTime.FindStringSubmatch(line); m != nil {
			info.PlanningMs, _ = strconv.ParseFloat(m[1], 64)
		}
		if info.TotalPages == 0 {
			if m := reBuffers.FindStringSubmatch(line); m != nil {
				info.SharedHit, _ = strconv.ParseInt(m[1], 10, 64)
				info.SharedRead = 0
				if m[2] != "" {
					info.SharedRead, _ = strconv.ParseInt(m[2], 10, 64)
				}
				info.TotalPages = info.SharedHit + info.SharedRead
			}
		}
		if m := reHeapBlock.FindStringSubmatch(line); m != nil {
			info.HeapExactBlocks, _ = strconv.ParseInt(m[1], 10, 64)
			if m[2] != "" {
				info.HeapLossyBlocks, _ = strconv.ParseInt(m[2], 10, 64)
			}
		}
		low := strings.ToLower(line)
		if strings.Contains(low, "index scan using idx_see1827_hnsw") || strings.Contains(low, "index scan using idx_see1827_ivfflat") {
			info.UsesVectorIdx = true
		}
		if m := reNodeLine.FindStringSubmatch(line); m != nil {
			info.Nodes = append(info.Nodes, strings.TrimSpace(m[1]))
		}
	}
	info.TotalGiB = float64(info.TotalPages*8192) / (1024 * 1024 * 1024)
	return info
}

// TestSEE1827ParseExplainBuffers is a pure EXPLAIN-text parse check with no PG
// dependency and no GREPAI_SEE1827_REPRO gate, so it stays outside the gated
// TestSEE1827Repro* name class and always runs.
func TestSEE1827ParseExplainBuffers(t *testing.T) {
	cases := []struct {
		name                       string
		plan                       string
		wantHit, wantRead, wantSum int64
	}{
		{"hit_only_pg_omits_read_zero", "Limit  (actual time=10.0..10.1 rows=40 loops=1)\n  Buffers: shared hit=176100\nExecution Time: 10.2 ms", 176100, 0, 176100},
		{"hit_and_read", "Limit (actual time=1..2 rows=1)\n  Buffers: shared hit=155962 read=20138\nExecution Time: 2.0 ms", 155962, 20138, 176100},
		{"both_zero", "Limit (actual time=1..2 rows=1)\n  Buffers: shared hit=0 read=0\nExecution Time: 2.0 ms", 0, 0, 0},
	}
	for _, tc := range cases {
		got := parseExplainText(tc.plan)
		if got.SharedHit != tc.wantHit || got.SharedRead != tc.wantRead || got.TotalPages != tc.wantSum {
			t.Fatalf("%s: got hit=%d read=%d total=%d, want %d/%d/%d", tc.name, got.SharedHit, got.SharedRead, got.TotalPages, tc.wantHit, tc.wantRead, tc.wantSum)
		}
	}
}

// reproReport accumulates measured sections into an atomically-rewritten JSON
// file plus a human-readable plan log so partial results survive long runs.
type reproReport struct {
	dir      string
	meta     map[string]any
	sections map[string]any
}

func newReproReport(t *testing.T) *reproReport {
	t.Helper()
	dir := os.Getenv("GREPAI_SEE1827_OUT_DIR")
	if dir == "" {
		dir = filepath.Join("..", "see1827-results")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create repro results dir %s: %v", dir, err)
	}
	abs, _ := filepath.Abs(dir)
	return &reproReport{
		dir:      abs,
		meta:     map[string]any{},
		sections: map[string]any{},
	}
}

func (r *reproReport) save(t *testing.T) string {
	t.Helper()
	payload := map[string]any{
		"issue":              "SEE-1827",
		"generated_at":       time.Now().UTC().Format(time.RFC3339),
		"meta":               r.meta,
		"sections":           r.sections,
		"percentile_method":  "nearest-rank on sorted samples; medians reported per method",
		"production_context": "root cause of 124.7s is model gateway count_tokens fallback (~120s), NOT grepai; grepai server-side search is ~0.9-2.6s (Atlas SEE-1826 evidence); this repro quantifies baseline exact-KNN and sync costs, not 124s",
	}
	b, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		t.Fatalf("marshal repro results: %v", err)
	}
	out := filepath.Join(r.dir, "see1827-results.json")
	tmp := out + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		t.Fatalf("write results tmp: %v", err)
	}
	if err := os.Rename(tmp, out); err != nil {
		t.Fatalf("rename results: %v", err)
	}
	t.Logf("SEE1827_RESULTS_FILE=%s", out)
	return out
}

func (r *reproReport) appendPlans(t *testing.T, header string, entries []densePlanInfo) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(r.dir, "see1827-dense-plans.txt"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Errorf("open plans log: %v", err)
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "\n================ %s ================\n", header)
	for i, e := range entries {
		fmt.Fprintf(f, "--- query #%d (exec=%.3f ms, hit=%d, read=%d, exact=%d, lossy=%d) ---\n%s\n",
			i, e.ExecutionMs, e.SharedHit, e.SharedRead, e.HeapExactBlocks, e.HeapLossyBlocks, e.PlanText)
	}
}
