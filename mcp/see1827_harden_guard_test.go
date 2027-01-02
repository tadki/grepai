package mcp

import (
	"strings"
	"testing"
)

// TestSEE1827HardenDSNGuardEdges locks edge behavior of the two SEE-1827 DSN
// guards that the existing guard tests do not pin: the exact grepai_test_
// prefix (a name like grepai_test without the trailing underscore must be
// refused) and acceptance of both postgres scheme spellings.
func TestSEE1827HardenDSNGuardEdges(t *testing.T) {
	if err := see1827ReproDSNGuard("postgres://u@127.0.0.1:5432/grepai_test", ""); err == nil {
		t.Error("repro guard must refuse database grepai_test: it does not start with grepai_test_")
	}
	if err := see1827ReproDSNGuard("postgresql://u@127.0.0.1:5432/grepai_test_harden", ""); err != nil {
		t.Errorf("repro guard must accept the postgresql scheme: %v", err)
	}
	if err := see1827ValidateIsolatedDSN("postgres://u@127.0.0.1:5432/grepai_test"); err == nil {
		t.Error("isolated-DSN guard must refuse database grepai_test: it does not start with grepai_test_")
	}
	if err := see1827ValidateIsolatedDSN("postgres://u@127.0.0.1:5432/grepai_test_harden"); err != nil {
		t.Errorf("isolated-DSN guard must accept a loopback grepai_test_ DSN: %v", err)
	}
}

// TestSEE1827HardenParseExplainHeapBlocks pins the parseExplainText branches
// TestSEE1827ParseExplainBuffers leaves unpinned, in the format PostgreSQL
// actually emits: Heap Blocks segments are space-separated and PG omits the
// lossy segment (or the exact segment) when that page count is zero. Also
// pins planning/execution time extraction and the vector-index flag.
func TestSEE1827HardenParseExplainHeapBlocks(t *testing.T) {
	head := "Bitmap Heap Scan on chunks (actual time=1.0..2.0 rows=40 loops=1)\n"
	tail := "  Buffers: shared hit=155962 read=20138\n" +
		"Planning Time: 0.500 ms\n" +
		"Execution Time: 2.000 ms"
	cases := []struct {
		name      string
		heapLine  string
		wantExact int64
		wantLossy int64
	}{
		{"exact and lossy", "  Heap Blocks: exact=100 lossy=60\n", 100, 60},
		{"exact only, lossy omitted", "  Heap Blocks: exact=100\n", 100, 0},
		{"lossy only, exact omitted", "  Heap Blocks: lossy=40\n", 0, 40},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseExplainText(head + tc.heapLine + tail)
			if got.HeapExactBlocks != tc.wantExact || got.HeapLossyBlocks != tc.wantLossy {
				t.Fatalf("heap blocks parse: exact=%d lossy=%d, want %d/%d", got.HeapExactBlocks, got.HeapLossyBlocks, tc.wantExact, tc.wantLossy)
			}
			if got.SharedHit != 155962 || got.SharedRead != 20138 || got.TotalPages != 176100 {
				t.Fatalf("buffers parse: hit=%d read=%d total=%d, want 155962/20138/176100", got.SharedHit, got.SharedRead, got.TotalPages)
			}
			if got.PlanningMs != 0.5 || got.ExecutionMs != 2.0 {
				t.Fatalf("time parse: planning=%v execution=%v, want 0.5/2.0", got.PlanningMs, got.ExecutionMs)
			}
		})
	}
	idxPlan := "Index Scan using idx_see1827_hnsw on chunks (actual time=0.1..0.2 rows=1 loops=1)\nExecution Time: 0.3 ms"
	if h := parseExplainText(idxPlan); !h.UsesVectorIdx {
		t.Fatal("index scan using idx_see1827_* must set uses_vector_index")
	}
}

// TestSEE1827HardenParseExplainRedaction keeps oversized vector literals out
// of the recorded plan text.
func TestSEE1827HardenParseExplainRedaction(t *testing.T) {
	longVec := "'[" + strings.Repeat("0.123456,", 60) + "0.1]'"
	plan := "Seq Scan on chunks\n  Filter: (vector <=> " + longVec + ")\nExecution Time: 1.0 ms"
	got := parseExplainText(plan)
	if !strings.Contains(got.PlanText, "'<vector literal>'") {
		t.Fatalf("vector literal not redacted in plan text: %s", got.PlanText)
	}
	if strings.Contains(got.PlanText, "0.123456") {
		t.Fatalf("redaction leaked literal digits: %s", got.PlanText)
	}
}
