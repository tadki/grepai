package search

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sort"
	"strings"
	"unicode/utf8"

	_ "modernc.org/sqlite" // pure-Go sqlite driver (FTS5 enabled)

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

// fts5Lexical queries a local SQLite FTS5 (trigram) BM25 index built by the
// hybrid_search maintenance CLI from the same chunks corpus the store serves,
// so the lexical index never drifts from the dense index beyond the sync
// interval. Trigram tokenization gives CJK substring matching without a word
// segmenter. Terms shorter than a trigram (e.g. 2-char CJK like 击杀) cannot
// match in FTS5 and are answered by the store's SubstringSearch channel when
// the store provides one (postgres does).
type fts5Lexical struct {
	dbPath string
	st     store.VectorStore
}

func newFTS5Lexical(cfg config.HybridConfig, st store.VectorStore) (*fts5Lexical, error) {
	if cfg.SqlitePath == "" {
		return nil, fmt.Errorf("hybrid fts5 backend requires search.hybrid.sqlite_path in config")
	}
	if _, err := os.Stat(cfg.SqlitePath); os.IsNotExist(err) {
		return nil, fmt.Errorf("hybrid BM25 index not found at %s; build it with the hybrid_search maintenance CLI (index subcommand)", cfg.SqlitePath)
	}
	return &fts5Lexical{dbPath: cfg.SqlitePath, st: st}, nil
}

// lexicalTerm is a whitespace-split query term with its rune length, mirroring
// the maintenance CLI's term split (rune-aware so 2-char CJK terms stay short).
type lexicalTerm struct {
	text  string
	runes int
}

func splitLexicalTerms(query string) []lexicalTerm {
	fields := strings.Fields(query)
	terms := make([]lexicalTerm, 0, len(fields))
	for _, f := range fields {
		terms = append(terms, lexicalTerm{text: f, runes: utf8.RuneCountInString(f)})
	}
	return terms
}

// fts5Match builds the FTS5 MATCH expression: each long-enough term as a
// quoted phrase (trigram ⇒ CJK substring), OR-joined for recall while bm25
// ranks the pool. Phrase-quoting neutralizes FTS5 operators. Returns "" when
// no term is indexable.
func fts5Match(terms []lexicalTerm) string {
	var phrases []string
	for _, t := range terms {
		if t.runes >= 3 {
			phrases = append(phrases, `"`+strings.ReplaceAll(t.text, `"`, `""`)+`"`)
		}
	}
	return strings.Join(phrases, " OR ")
}

// shortTerms returns the sub-trigram terms that need the fallback channel.
func shortTerms(terms []lexicalTerm) []string {
	var short []string
	for _, t := range terms {
		if t.runes < 3 {
			short = append(short, t.text)
		}
	}
	return short
}

func (f *fts5Lexical) Search(ctx context.Context, query string, limit int, pathPrefix string) ([]store.SearchResult, error) {
	if limit <= 0 {
		limit = 10
	}
	terms := splitLexicalTerms(query)
	if len(terms) == 0 {
		return nil, nil
	}

	var results []store.SearchResult
	if match := fts5Match(terms); match != "" {
		rows, err := f.queryFTS(ctx, match, pathPrefix, limit)
		if err != nil {
			return nil, err
		}
		results = rows
	}
	if short := shortTerms(terms); len(short) > 0 {
		fallback, err := f.queryFallback(ctx, short, pathPrefix, limit)
		if err != nil {
			return nil, err
		}
		results = dedupeLexical(append(results, fallback...))
	}
	if len(results) > limit {
		results = results[:limit]
	}
	return results, nil
}

func (f *fts5Lexical) queryFTS(ctx context.Context, match, pathPrefix string, limit int) ([]store.SearchResult, error) {
	db, err := sql.Open("sqlite", "file:"+f.dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, fmt.Errorf("failed to open hybrid BM25 index: %w", err)
	}
	defer db.Close()

	// The shared worktree lexical file carries the wt_fts_meta scope map:
	// rank only the scope the prefix belongs to instead of every scope's
	// matches in the whole library (§SEE-1812 H3 §SPEC-029). The baseline
	// lexical file has no wt_fts_meta and keeps the global rank. A prefix no
	// registered scope contains cannot have lexical rows under it — an empty
	// scoped answer, not a library walk.
	if scope, ok, err := fts5ScopeForPrefix(ctx, db, pathPrefix); err != nil {
		return nil, err
	} else if ok {
		if scope == "" {
			return nil, nil
		}
		return f.queryFTSScoped(ctx, db, match, pathPrefix, scope, limit)
	}

	// FTS5's bm25() ranks smaller-is-better; ASC puts the best first. Project
	// and path filters run in Go: FTS5 virtual columns don't take LIKE/IN
	// pushdown, and the columns are UNINDEXED by design.
	sqlQuery := `SELECT file_path, start_line, end_line, project, content,
		bm25(chunks_fts) AS s
		FROM chunks_fts WHERE chunks_fts MATCH ? ORDER BY s ASC`
	ftsRows, err := db.QueryContext(ctx, sqlQuery, match)
	if err != nil {
		return nil, fmt.Errorf("hybrid BM25 query failed: %w", err)
	}
	defer ftsRows.Close()

	var results []store.SearchResult
	for ftsRows.Next() {
		var filePath, project, content string
		var startLine, endLine int
		var bm25 float64
		if err := ftsRows.Scan(&filePath, &startLine, &endLine, &project, &content, &bm25); err != nil {
			return nil, fmt.Errorf("failed to scan hybrid BM25 row: %w", err)
		}
		if pathPrefix != "" && !strings.HasPrefix(filePath, pathPrefix) {
			continue
		}
		results = append(results, store.SearchResult{
			Chunk: store.Chunk{
				FilePath:  filePath,
				StartLine: startLine,
				EndLine:   endLine,
				Content:   content,
			},
			Score: float32(-bm25), // larger-is-better normalization for the leg score
		})
		// bm25-ordered scan: once the prefix-scoped limit is full, later rows can only rank worse — stop here.
		if len(results) >= limit {
			break
		}
	}
	return results, ftsRows.Err()
}

// fts5ScopeForPrefix resolves the worktree scope a search prefix belongs to.
// Every lexical row of a scope lives under its project id (file paths are
// <project_id>/…), so the scope is the nearest ancestor directory of the
// prefix that is a registered scope; each candidate is answered by an indexed
// point lookup, never a scan of the scope map. ok is false for the baseline
// layout (no wt_fts_meta table) or an empty prefix — both keep the global
// rank.
func fts5ScopeForPrefix(ctx context.Context, db *sql.DB, pathPrefix string) (string, bool, error) {
	if pathPrefix == "" {
		return "", false, nil
	}
	var hasScopeMap bool
	err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'wt_fts_meta')`).Scan(&hasScopeMap)
	if err != nil || !hasScopeMap {
		// Baseline lexical file: no scope map, keep the global rank. An
		// unreadable header surfaces through the global path instead.
		return "", false, nil
	}
	candidate := strings.TrimSuffix(pathPrefix, "/")
	for candidate != "" && candidate != "/" {
		var exists bool
		if err := db.QueryRowContext(ctx,
			`SELECT EXISTS (SELECT 1 FROM wt_fts_meta WHERE project_id = ?)`, candidate).Scan(&exists); err != nil {
			return "", false, fmt.Errorf("failed to look up lexical scope %q: %w", candidate, err)
		}
		if exists {
			return candidate, true, nil
		}
		idx := strings.LastIndexByte(candidate, '/')
		if idx <= 0 {
			break
		}
		candidate = candidate[:idx]
	}
	// No registered scope contains the prefix, so no lexical row can live
	// under it: answer an empty scoped result instead of walking the library.
	return "", true, nil
}

// queryFTSScoped ranks one scope's matching rows in bm25 order and
// point-fetches only the rows the prefix-filtered limit keeps. The scope's
// lexical rowids come from wt_fts_meta (project-indexed) and coalesce into
// contiguous ranges: FTS5 doclists are rowid-ordered, so a rowid-BETWEEN
// constraint seeks straight into each range and scores only the rows inside
// it, instead of walking and scoring every match in the whole shared library
// (a rowid-IN/MATCH constraint shape makes the engine re-walk per row and is
// pathological). bm25 values are row-local scores of the same table —
// identical across range queries and to the global rank restricted to this
// scope, whose rows are exactly the rows under the scope's prefix.
func (f *fts5Lexical) queryFTSScoped(ctx context.Context, db *sql.DB, match, pathPrefix, scope string, limit int) ([]store.SearchResult, error) {
	idRows, err := db.QueryContext(ctx, `SELECT rowid FROM wt_fts_meta WHERE project_id = ?`, scope)
	if err != nil {
		return nil, fmt.Errorf("failed to list lexical rowids for %q: %w", scope, err)
	}
	var ids []int64
	for idRows.Next() {
		var id int64
		if err := idRows.Scan(&id); err != nil {
			idRows.Close()
			return nil, fmt.Errorf("failed to scan lexical rowid for %q: %w", scope, err)
		}
		ids = append(ids, id)
	}
	if err := idRows.Err(); err != nil {
		idRows.Close()
		return nil, fmt.Errorf("failed to iterate lexical rowids for %q: %w", scope, err)
	}
	idRows.Close()
	if len(ids) == 0 {
		return nil, nil
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	type ranked struct {
		rowid int64
		score float64
	}
	scored := make([]ranked, 0, len(ids))
	for _, r := range coalesceFtsRowids(ids) {
		rangeRows, err := db.QueryContext(ctx,
			`SELECT chunks_fts.rowid, bm25(chunks_fts) FROM chunks_fts
			 WHERE chunks_fts MATCH ? AND rowid BETWEEN ? AND ?`, match, r[0], r[1])
		if err != nil {
			return nil, fmt.Errorf("hybrid BM25 query failed: %w", err)
		}
		for rangeRows.Next() {
			var rowid int64
			var bm25 float64
			if err := rangeRows.Scan(&rowid, &bm25); err != nil {
				rangeRows.Close()
				return nil, fmt.Errorf("failed to scan hybrid BM25 rank row: %w", err)
			}
			scored = append(scored, ranked{rowid: rowid, score: bm25})
		}
		if err := rangeRows.Err(); err != nil {
			rangeRows.Close()
			return nil, fmt.Errorf("failed to iterate hybrid BM25 rank rows: %w", err)
		}
		rangeRows.Close()
	}
	// A range query may answer rows beyond its bounds if the engine drops the
	// rowid constraint from its plan; de-duplicate so multi-range scopes stay
	// exact.
	seen := make(map[int64]bool, len(scored))
	unique := scored[:0]
	for _, cand := range scored {
		if seen[cand.rowid] {
			continue
		}
		seen[cand.rowid] = true
		unique = append(unique, cand)
	}
	scored = unique
	sort.SliceStable(scored, func(i, j int) bool { return scored[i].score < scored[j].score })

	var results []store.SearchResult
	for _, cand := range scored {
		var filePath, project, content string
		var startLine, endLine int
		if err := db.QueryRowContext(ctx,
			`SELECT file_path, start_line, end_line, project, content FROM chunks_fts WHERE rowid = ?`, cand.rowid,
		).Scan(&filePath, &startLine, &endLine, &project, &content); err != nil {
			return nil, fmt.Errorf("failed to fetch hybrid BM25 row (rowid %d): %w", cand.rowid, err)
		}
		if pathPrefix != "" && !strings.HasPrefix(filePath, pathPrefix) {
			continue
		}
		results = append(results, store.SearchResult{
			Chunk: store.Chunk{
				FilePath:  filePath,
				StartLine: startLine,
				EndLine:   endLine,
				Content:   content,
			},
			Score: float32(-cand.score), // larger-is-better normalization for the leg score
		})
		// bm25-ordered scan: once the prefix-scoped limit is full, later rows can only rank worse — stop here.
		if len(results) >= limit {
			break
		}
	}
	return results, nil
}

// coalesceFtsRowids folds a sorted rowid list into contiguous [lo, hi]
// ranges, so the scoped search issues one seeked range query per run instead
// of one statement per rowid.
func coalesceFtsRowids(ids []int64) [][2]int64 {
	ranges := make([][2]int64, 0, 8)
	for _, id := range ids {
		if n := len(ranges); n > 0 && id == ranges[n-1][1]+1 {
			ranges[n-1][1] = id
			continue
		}
		ranges = append(ranges, [2]int64{id, id})
	}
	return ranges
}

func (f *fts5Lexical) queryFallback(ctx context.Context, terms []string, pathPrefix string, limit int) ([]store.SearchResult, error) {
	ss, ok := f.st.(store.SubstringSearcher)
	if !ok {
		return nil, nil // store has no fallback channel; short terms simply don't match
	}
	return ss.SubstringSearch(ctx, terms, nil, pathPrefix, limit)
}

// dedupeLexical keeps the first occurrence per (file_path, start_line,
// end_line) — the FTS leg's ordering wins over the fallback channel's.
func dedupeLexical(results []store.SearchResult) []store.SearchResult {
	seen := make(map[chunkKey]bool, len(results))
	out := results[:0]
	for _, r := range results {
		key := chunkKey{r.Chunk.FilePath, r.Chunk.StartLine, r.Chunk.EndLine}
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, r)
	}
	return out
}

func (f *fts5Lexical) Close() error { return nil }
