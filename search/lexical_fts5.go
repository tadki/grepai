package search

import (
	"context"
	"database/sql"
	"fmt"
	"os"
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
