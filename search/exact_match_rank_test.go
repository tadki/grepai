package search

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite"
)

// Reproduction for P1: an identifier search must put the chunk that contains
// the exact identifier above chunks that never contain it — even when the
// exact chunk lives under tests/ and upstream structural boost penalties apply.

type p1Doc struct {
	path        string
	start, end  int
	content     string
	denseScore  float64
	inDenseList bool
}

const p1Token = "test_sentinel_covers_both_channels_both_arms"

// p1HugeNonMatchingContent mimics a generated evidence JSON: thousands of
// ::test_<hex> entries with plenty of "test" and "arms" substrings, none of
// which contain the distinguishing identifier.
func p1HugeNonMatchingContent() string {
	var b strings.Builder
	for i := 0; i < 3000; i++ {
		fmt.Fprintf(&b, "  \"res://generated/test_%d_20_0a_arms_%d_%02x\", ", i, i%17, i%256)
	}
	s := b.String()
	for _, word := range []string{"sentinel", "covers", "channels"} {
		if strings.Contains(s, word) {
			panic("p1HugeNonMatchingContent accidentally contains " + word)
		}
	}
	return s
}

func p1Docs(scopeRoot string) []p1Doc {
	return []p1Doc{
		{
			path:        scopeRoot + "/tests/unit/test_see1836_s3_sentinel_real.py",
			start:       105,
			end:         154,
			content:     "def _make_sentinel(tmp_path):\n    pass\n\ndef " + p1Token + "(tmp_path, monkeypatch):\n    return _make_sentinel(tmp_path)\n",
			denseScore:  0.91,
			inDenseList: true,
		},
		{
			path:        scopeRoot + "/tests/unit/test_see1717_risk_union.py",
			start:       221,
			end:         269,
			content:     "def test_risk_union_arm():\n    assert sentinel_report\n",
			denseScore:  0.88,
			inDenseList: true,
		},
		{
			path:        scopeRoot + "/tests/unit/test_see1717_risk_union.py",
			start:       53,
			end:         96,
			content:     "def test_risk_union():\n    assert risk_union\n",
			denseScore:  0.87,
			inDenseList: true,
		},
		{
			path:        scopeRoot + "/tests/unit/test_see1619_gherkin_perf.py",
			start:       167,
			end:         210,
			content:     "def test_gherkin_perf():\n    pass\n",
			denseScore:  0.86,
			inDenseList: true,
		},
		{
			path:        scopeRoot + "/evidence/see1594-s82/causal-utils.json",
			start:       1855,
			end:         1872,
			content:     p1HugeNonMatchingContent(),
			denseScore:  0.85,
			inDenseList: true,
		},
	}
}

// p1BuildScopedFTS builds a worktree-layout lexical index (chunks_fts plus the
// wt_fts_meta scope map) like the shared worktrees_fts.sqlite.
func p1BuildScopedFTS(t *testing.T, scope string, docs []p1Doc) string {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "worktrees_fts.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	stmts := []string{
		`CREATE VIRTUAL TABLE chunks_fts USING fts5(chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED, end_line UNINDEXED, project UNINDEXED, content, tokenize='trigram')`,
		`CREATE TABLE wt_fts_meta (chunk_key TEXT PRIMARY KEY, project_id TEXT NOT NULL, rowid INTEGER NOT NULL, sha TEXT NOT NULL)`,
		`CREATE INDEX idx_wt_fts_meta_project ON wt_fts_meta(project_id)`,
	}
	for _, st := range stmts {
		if _, err := db.Exec(st); err != nil {
			t.Fatalf("ddl: %v", err)
		}
	}
	for i, d := range docs {
		key := fmt.Sprintf("%s#%d", d.path, i)
		res, err := db.Exec(`INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content) VALUES (?,?,?,?,?,?)`,
			key, d.path, d.start, d.end, scope, d.content)
		if err != nil {
			t.Fatalf("insert fts: %v", err)
		}
		rowid, _ := res.LastInsertId()
		if _, err := db.Exec(`INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES (?,?,?,?)`, key, scope, rowid, "sha"); err != nil {
			t.Fatalf("insert meta: %v", err)
		}
	}
	return dbPath
}

// p1BuildWorkspaceFTS builds a baseline workspace lexical index (no scope map).
func p1BuildWorkspaceFTS(t *testing.T, docs []p1Doc) string {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "seed_fts.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE VIRTUAL TABLE chunks_fts USING fts5(chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED, end_line UNINDEXED, project UNINDEXED, content, tokenize='trigram')`); err != nil {
		t.Fatalf("create fts: %v", err)
	}
	for i, d := range docs {
		if _, err := db.Exec(`INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content) VALUES (?,?,?,?,?,?)`,
			fmt.Sprint(i), d.path, d.start, d.end, "proj", d.content); err != nil {
			t.Fatalf("insert fts: %v", err)
		}
	}
	return dbPath
}

func p1DenseStore(docs []p1Doc) *hybridFakeStore {
	var dense []store.SearchResult
	for _, d := range docs {
		if !d.inDenseList {
			continue
		}
		dense = append(dense, store.SearchResult{
			Chunk: store.Chunk{FilePath: d.path, StartLine: d.start, EndLine: d.end, Content: d.content},
			Score: float32(d.denseScore),
		})
	}
	return &hybridFakeStore{dense: dense}
}

func p1Searcher(t *testing.T, dbPath string, docs []p1Doc, boost config.BoostConfig) *Searcher {
	return NewSearcher(p1DenseStore(docs), hybridFakeEmbedder{}, config.SearchConfig{
		Hybrid: config.HybridConfig{
			Enabled:    true,
			Backend:    config.HybridBackendFTS5,
			SqlitePath: dbPath,
			K:          60,
		},
		Boost: boost,
	})
}

func p1FormatResults(results []store.SearchResult) string {
	var b strings.Builder
	for i, r := range results {
		fmt.Fprintf(&b, "\n  %d. %s:%d-%d score=%.9f", i+1, r.Chunk.FilePath, r.Chunk.StartLine, r.Chunk.EndLine, r.Score)
	}
	return b.String()
}

// Worktree mode: docs live under an absolute scope root (test files contain
// both /tests/ and test_, so upstream defaults give factor 0.25).
func TestP1_ExactIdentifierOutranksNonMatchingLongDoc_Worktree(t *testing.T) {
	scope := "/wt/see-1838/workdir/proj"
	docs := p1Docs(scope)
	exactPath := docs[0].path
	noisePath := docs[4].path
	dbPath := p1BuildScopedFTS(t, scope, docs)
	prefix := scope + "/"

	t.Run("control: boost disabled already ranks exact first", func(t *testing.T) {
		s := p1Searcher(t, dbPath, docs, config.BoostConfig{Enabled: false})
		results, err := s.Search(context.Background(), p1Token, 5, prefix)
		if err != nil {
			t.Fatalf("search: %v", err)
		}
		if len(results) == 0 || results[0].Chunk.FilePath != exactPath {
			t.Fatalf("control expected exact file first, got%s", p1FormatResults(results))
		}
	})

	t.Run("RED: default path boost must not demote exact below non-matching", func(t *testing.T) {
		s := p1Searcher(t, dbPath, docs, config.DefaultConfig().Search.Boost)
		results, err := s.Search(context.Background(), p1Token, 5, prefix)
		if err != nil {
			t.Fatalf("search: %v", err)
		}
		if len(results) < 2 {
			t.Fatalf("expected fused results, got%s", p1FormatResults(results))
		}
		if results[0].Chunk.FilePath == noisePath {
			t.Fatalf("non-matching evidence JSON outranks the only chunk containing %q (noise boost factor 1.0, exact factor 0.25):%s", p1Token, p1FormatResults(results))
		}
		if results[0].Chunk.FilePath != exactPath {
			t.Fatalf("expected exact file first, got%s", p1FormatResults(results))
		}
	})
}

// Workspace (baseline) mode: paths are Seed/proj/... (contain "/tests/" and "test_").
func TestP1_ExactIdentifierOutranksNonMatchingLongDoc_Workspace(t *testing.T) {
	docs := p1Docs("Seed/proj")
	exactPath := docs[0].path
	dbPath := p1BuildWorkspaceFTS(t, docs)

	s := p1Searcher(t, dbPath, docs, config.DefaultConfig().Search.Boost)
	results, err := s.Search(context.Background(), p1Token, 5, "Seed/proj/")
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(results) == 0 || results[0].Chunk.FilePath != exactPath {
		t.Fatalf("expected exact file %s first in workspace mode, got%s", exactPath, p1FormatResults(results))
	}
}

// Regression guards for behavior that must not change after the fix.
func TestP1_Guards_StructuralBoostStillOrdersWithinTier(t *testing.T) {
	scope := "/wt/proj"
	// Query is natural-language words, not a verbatim phrase present in any chunk.
	query := "validate tool input schema"
	docs := []p1Doc{
		{path: scope + "/src/validator.py", start: 1, end: 10, content: "def validate(value):\n    # check tool arguments against the input schema\n", denseScore: 0.9, inDenseList: true},
		{path: scope + "/tests/unit/test_validator.py", start: 1, end: 10, content: "def test_check():\n    # validate tool arguments and input data schema\n", denseScore: 0.88, inDenseList: true},
	}
	// Ensure neither content contains the whole query verbatim (test assumption).
	for _, d := range docs {
		if strings.Contains(strings.ToLower(d.content), strings.ToLower(query)) {
			t.Fatalf("test fixture unexpectedly contains full query verbatim")
		}
	}
	dbPath := p1BuildScopedFTS(t, scope, docs)
	s := p1Searcher(t, dbPath, docs, config.DefaultConfig().Search.Boost)
	results, err := s.Search(context.Background(), query, 5, scope+"/")
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(results) < 2 || results[0].Chunk.FilePath != docs[0].path {
		t.Fatalf("source must still rank above tests when query is not an exact match, got%s", p1FormatResults(results))
	}
}

func TestP1_Guards_ExactMatchesKeepPathBoostOrderAmongThemselves(t *testing.T) {
	scope := "/wt/proj"
	docs := []p1Doc{
		{path: scope + "/tests/unit/a_test.py", start: 1, end: 5, content: "assert " + p1Token, denseScore: 0.95, inDenseList: true},
		{path: scope + "/src/handler.py", start: 1, end: 5, content: "func h() { /* " + p1Token + " */ }", denseScore: 0.85, inDenseList: true},
	}
	dbPath := p1BuildScopedFTS(t, scope, docs)
	s := p1Searcher(t, dbPath, docs, config.DefaultConfig().Search.Boost)
	results, err := s.Search(context.Background(), p1Token, 5, scope+"/")
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(results) < 2 || results[0].Chunk.FilePath != docs[1].path {
		t.Fatalf("among exact matches, non-penalized src should rank above penalized tests, got%s", p1FormatResults(results))
	}
}

// Additional guards for the exact-match-first boundary.

// Exact hit found only by the lexical leg (not in the dense candidate list),
// inside a penalized path, must still beat non-exact dense hits.
func TestP1_ExactHitLexicalOnlyUnderPenalizedPathRanksFirst(t *testing.T) {
	scope := "/wt/proj"
	docs := p1Docs(scope)
	// Keep doc[0] in the FTS index, drop it from the dense list so only lexical finds it.
	docs[0].inDenseList = false
	exactPath := docs[0].path
	dbPath := p1BuildScopedFTS(t, scope, docs)

	s := p1Searcher(t, dbPath, docs, config.DefaultConfig().Search.Boost)
	results, err := s.Search(context.Background(), p1Token, 5, scope+"/")
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(results) < 2 || results[0].Chunk.FilePath != exactPath {
		t.Fatalf("lexical-only exact hit in a penalized test path must rank first, got%s", p1FormatResults(results))
	}
}

// When boost is disabled, exact-first grouping must NOT run: pre-change order is kept.
func TestP1_BoostDisabled_NoExactFirstGrouping(t *testing.T) {
	scope := "/wt/proj"
	exact := p1Doc{path: scope + "/tests/unit/test_a.py", start: 1, end: 4, content: "def " + p1Token + "(): pass", inDenseList: false}
	denseFirst := p1Doc{path: scope + "/evidence/e.json", start: 1, end: 4, content: `{"other": 1}`, denseScore: 0.9, inDenseList: true}
	docs := []p1Doc{exact, denseFirst}
	dbPath := p1BuildScopedFTS(t, scope, docs)

	s := p1Searcher(t, dbPath, docs, config.BoostConfig{Enabled: false})
	results, err := s.Search(context.Background(), p1Token, 5, scope+"/")
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	// Both are single-leg rank 1 (1/61). Without grouping, FusionByKey keeps dense-first tie order.
	if len(results) != 2 || results[0].Chunk.FilePath != denseFirst.path || results[1].Chunk.FilePath != exact.path {
		t.Fatalf("with boost disabled order must be untouched, got%s", p1FormatResults(results))
	}
}

// No-exact-match query (typical NL query): output is byte-identical to pre-change pipeline.
func TestP1_NoExactMatches_OutputIdenticalToPreChangePipeline(t *testing.T) {
	scope := "/wt/proj"
	query := "retry backoff schedule"
	docs := []p1Doc{
		{path: scope + "/tests/unit/test_retry.py", start: 1, end: 5, content: "def test_backoff_schedule():\n    pass\n", denseScore: 0.9, inDenseList: true},
		{path: scope + "/src/retry.go", start: 3, end: 9, content: "func RetryBackoff(n int) time.Duration {\n    return backoff\n}\n", denseScore: 0.8, inDenseList: true},
		{path: scope + "/src/schedule.go", start: 1, end: 4, content: "func Schedule() {}\n", denseScore: 0.7, inDenseList: true},
	}
	dbPath := p1BuildScopedFTS(t, scope, docs)
	boost := config.DefaultConfig().Search.Boost

	s := p1Searcher(t, dbPath, docs, boost)
	got, err := s.Search(context.Background(), query, 5, scope+"/")
	if err != nil {
		t.Fatalf("search: %v", err)
	}

	// Pre-change pipeline: FusionByKey(dense, lexical) -> ApplyBoost -> truncate, no grouping.
	lex, err := newFTS5Lexical(config.HybridConfig{Backend: config.HybridBackendFTS5, SqlitePath: dbPath}, nil)
	if err != nil {
		t.Fatalf("lexical: %v", err)
	}
	lexRes, err := lex.Search(context.Background(), query, 10, scope+"/")
	if err != nil {
		t.Fatalf("lex search: %v", err)
	}
	dense := p1DenseStore(docs).dense
	want := ApplyBoost(FusionByKey(60, 10, dense, lexRes), boost)
	if len(want) > 5 {
		want = want[:5]
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("non-exact query output changed:\n got =%s\n want=%s", p1FormatResults(got), p1FormatResults(want))
	}
}

// Identifier casing distinguishes different identifiers: case-sensitive exact matching.
func TestP1_ExactMatchIsCaseSensitive(t *testing.T) {
	scope := "/wt/proj"
	docs := []p1Doc{
		{path: scope + "/tests/unit/test_alpha.py", start: 1, end: 3, content: "assert Alpha_Beta == 1\n", denseScore: 0.9, inDenseList: true},
		{path: scope + "/src/other.py", start: 1, end: 3, content: "ALPHA_BETA_OTHER = 2\n", denseScore: 0.8, inDenseList: true},
	}
	dbPath := p1BuildScopedFTS(t, scope, docs)
	s := p1Searcher(t, dbPath, docs, config.DefaultConfig().Search.Boost)
	results, err := s.Search(context.Background(), "Alpha_Beta", 5, scope+"/")
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	// src/other.py does not contain exact-case Alpha_Beta -> not in exact tier; test path hit wins.
	if len(results) < 2 || results[0].Chunk.FilePath != docs[0].path {
		t.Fatalf("case-exact identifier match must lead, got%s", p1FormatResults(results))
	}
}

// Whitespace-only queries and single-result inputs return unchanged.
func TestP1_ExactFirst_EmptyQueryAndSingleResultUnchanged(t *testing.T) {
	scope := "/wt/proj"
	docs := []p1Doc{{path: scope + "/tests/unit/test_a.py", start: 1, end: 3, content: p1Token, denseScore: 0.9, inDenseList: true}}
	dbPath := p1BuildScopedFTS(t, scope, docs)
	s := p1Searcher(t, dbPath, docs, config.DefaultConfig().Search.Boost)

	r, err := s.Search(context.Background(), "   ", 5, scope+"/")
	if err != nil {
		t.Fatalf("blank query search: %v", err)
	}
	if len(r) != 1 {
		t.Fatalf("blank query expected 1 result, got %d", len(r))
	}
	r1, err := s.Search(context.Background(), p1Token, 5, scope+"/")
	if err != nil {
		t.Fatalf("single result search: %v", err)
	}
	if len(r1) != 1 || r1[0].Chunk.FilePath != docs[0].path {
		t.Fatalf("single exact result must be preserved: %+v", r1)
	}
}
