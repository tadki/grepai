package search

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite"
)

// wtBuildManyRowFTS builds a trigram chunks_fts table with count rows whose
// contents all match the query term. Half the rows live under wantPrefix and
// half under otherPrefix, with bm25 scores deliberately interleaved so an
// early stop must reproduce the full scan's prefix-filtered prefix exactly.
func wtBuildManyRowFTS(t *testing.T, path, wantPrefix, otherPrefix string, perPrefix int) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(
		chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED, end_line UNINDEXED,
		project UNINDEXED, content, tokenize='trigram')`)
	if err != nil {
		t.Fatalf("create chunks_fts: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	for i := 0; i < perPrefix; i++ {
		// Interleave the two prefixes by rank: rows alternate so the bm25
		// ordering mixes in-prefix and out-of-prefix hits throughout.
		prefix := otherPrefix
		if i%2 == 0 {
			prefix = wantPrefix
		}
		_, err := tx.Exec(`INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content)
			VALUES (?, ?, ?, ?, ?, ?)`,
			fmt.Sprintf("%srow%d", prefix, i), fmt.Sprintf("%sfile%d.py", prefix, i), i*10, i*10+5, "", "resilience needle body")
		if err != nil {
			t.Fatalf("insert fts row %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// TestWTSFTS5EarlyBreakEquivalence covers §SPEC-008's early-stop face: stopping
// the BM25 scan once `limit` prefix-matching rows are collected returns exactly
// the rows (order, content, score) a full scan followed by prefix filtering
// and truncation to `limit` would return.
func TestWTSFTS5EarlyBreakEquivalence(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "worktrees_fts.sqlite")
	const perPrefix = 25
	wantPrefix := "/root/worktree-a/"
	otherPrefix := "/root/worktree-b/"
	wtBuildManyRowFTS(t, dbPath, wantPrefix, otherPrefix, perPrefix)

	f := &fts5Lexical{dbPath: dbPath, st: &hybridFakeStore{}}
	const limit = 10

	got, err := f.queryFTS(context.Background(), `"resilience needle"`, wantPrefix, limit)
	if err != nil {
		t.Fatalf("queryFTS: %v", err)
	}

	// Reference: the full scan (same SQL, no early stop) filtered in Go and
	// truncated to limit.
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open reference sqlite: %v", err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT file_path, start_line, end_line, content,
		bm25(chunks_fts) AS s
		FROM chunks_fts WHERE chunks_fts MATCH ? ORDER BY s ASC`, `"resilience needle"`)
	if err != nil {
		t.Fatalf("reference query: %v", err)
	}
	defer rows.Close()
	var want []store.SearchResult
	for rows.Next() {
		var filePath, content string
		var startLine, endLine int
		var bm25 float64
		if err := rows.Scan(&filePath, &startLine, &endLine, &content, &bm25); err != nil {
			t.Fatalf("scan reference row: %v", err)
		}
		if !strings.HasPrefix(filePath, wantPrefix) {
			continue
		}
		want = append(want, store.SearchResult{
			Chunk: store.Chunk{FilePath: filePath, StartLine: startLine, EndLine: endLine, Content: content},
			Score: float32(-bm25),
		})
		if len(want) >= limit {
			break
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate reference rows: %v", err)
	}

	if len(got) != len(want) {
		t.Fatalf("early-break scan returned %d rows, full scan wants %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Chunk.FilePath != want[i].Chunk.FilePath ||
			got[i].Chunk.StartLine != want[i].Chunk.StartLine ||
			got[i].Chunk.EndLine != want[i].Chunk.EndLine ||
			got[i].Chunk.Content != want[i].Chunk.Content ||
			got[i].Score != want[i].Score {
			t.Fatalf("row %d differs:\ngot  %+v\nwant %+v", i, got[i], want[i])
		}
		if !strings.HasPrefix(got[i].Chunk.FilePath, wantPrefix) {
			t.Fatalf("row %d leaked outside the prefix: %q", i, got[i].Chunk.FilePath)
		}
	}
}

// TestWTSHybridDegradesToDenseOnLexicalError covers §SPEC-008's degrade face:
// when the lexical leg fails at search time (here: the FTS path is a
// directory, which passes the existence check but fails on query), the hybrid
// search returns the dense leg's results instead of failing, and the fused
// pipeline (boost/dedup/truncate) still applies.
func TestWTSHybridDegradesToDenseOnLexicalError(t *testing.T) {
	st := &hybridFakeStore{
		dense: []store.SearchResult{
			{Chunk: store.Chunk{ID: "d1", FilePath: "/root/wt/src/a.py", StartLine: 1, EndLine: 2, Content: "dense only hit"}, Score: 0.9},
			{Chunk: store.Chunk{ID: "d2", FilePath: "/root/wt/src/b.py", StartLine: 3, EndLine: 4, Content: "dense second"}, Score: 0.5},
		},
	}
	// The lexical backend requires the path to exist, so a directory satisfies
	// the init check while every actual query against it fails.
	s := NewSearcher(st, hybridFakeEmbedder{}, config.SearchConfig{
		Hybrid: config.HybridConfig{
			Enabled:    true,
			Backend:    config.HybridBackendFTS5,
			SqlitePath: t.TempDir(), // a directory, not a database file
			K:          60,
		},
	})

	results, err := s.Search(context.Background(), "anything", 10, "/root/wt/")
	if err != nil {
		t.Fatalf("lexical leg failure must degrade to dense results, got error: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("degraded search must return the dense results, got %+v", results)
	}
	if results[0].Chunk.ID != "d1" || results[1].Chunk.ID != "d2" {
		t.Fatalf("degraded search must preserve the dense ranking: %+v", results)
	}
}
