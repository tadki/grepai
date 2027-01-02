package search

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite"
)

// wtBuildScopedPrefixFTS builds a production-shaped shared worktree lexical
// library: chunks_fts with the vendor DDL plus the wt_fts_meta scope map (FTS
// rowid → project) and its project index — 60 scopes, ≥250k rows overall.
// The query term matches rows in every scope, so a global bm25 rank walks and
// scores the whole library while the target scope's prefix covers only its
// own slice. The target scope's 50 rich rows carry strictly increasing
// mutation term frequencies, so their bm25 scores are pairwise distinct and
// far apart — the ranked order is unambiguous for the item-by-item
// comparison, and the top-5 can only be the rich rows.
func wtBuildScopedPrefixFTS(t *testing.T, path, targetPrefix string, scopes, targetRows, otherRows int) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`PRAGMA journal_mode=wal`); err != nil {
		t.Fatalf("enable wal: %v", err)
	}
	if _, err := db.Exec(`CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(
		chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED, end_line UNINDEXED,
		project UNINDEXED, content, tokenize='trigram')`); err != nil {
		t.Fatalf("create chunks_fts: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS wt_fts_meta (chunk_key TEXT PRIMARY KEY, project_id TEXT NOT NULL, rowid INTEGER NOT NULL, sha TEXT NOT NULL)`); err != nil {
		t.Fatalf("create wt_fts_meta: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_wt_fts_meta_project ON wt_fts_meta(project_id)`); err != nil {
		t.Fatalf("create wt_fts_meta project index: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	insertChunk, err := tx.Prepare(`INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content)
		VALUES (?, ?, ?, ?, ?, ?)`)
	if err != nil {
		t.Fatalf("prepare chunk insert: %v", err)
	}
	defer insertChunk.Close()
	insertMeta, err := tx.Prepare(`INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES (?, ?, ?, ?)`)
	if err != nil {
		t.Fatalf("prepare meta insert: %v", err)
	}
	defer insertMeta.Close()

	g := 0
	for s := 0; s < scopes; s++ {
		scopeRoot := fmt.Sprintf("/wt/scope-%02d", s)
		prefix := scopeRoot + "/"
		target := prefix == targetPrefix
		rowsInScope := otherRows
		if target {
			rowsInScope = targetRows
		}
		for i := 0; i < rowsInScope; i++ {
			var content string
			switch {
			case target && i < 50:
				content = strings.Repeat("mutation ", i+1) + "runner report tail" + fmt.Sprintf("%03d", i)
			case target:
				content = "mutation runner report noise " + fmt.Sprintf("%06d", g)
			default:
				if i%32 == 0 {
					content = "mutation runner report noise " + fmt.Sprintf("%06d", g)
				} else {
					content = "runner report noise " + fmt.Sprintf("%06d", g)
				}
			}
			key := fmt.Sprintf("%sk%06d", scopeRoot, g)
			res, err := insertChunk.Exec(key, prefix+fmt.Sprintf("file%05d.py", i), i*10, i*10+5, scopeRoot, content)
			if err != nil {
				t.Fatalf("insert fts row %d: %v", g, err)
			}
			rowid, err := res.LastInsertId()
			if err != nil {
				t.Fatalf("read fts rowid %d: %v", g, err)
			}
			if _, err := insertMeta.Exec(key, scopeRoot, rowid, fmt.Sprintf("sha-%06d", g)); err != nil {
				t.Fatalf("insert meta row %d: %v", g, err)
			}
			g++
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// TestWTSFTS5ScopedPrefixPerfAndEquivalence covers §SPEC-029: on a large
// shared worktree lexical library (≥200k rows, ≥50 scopes, the query matches
// rows in every scope while the target scope's prefix matches only its own
// slice), the lexical leg searches only inside the prefix's scope and its
// results equal, item by item (file path, lines, content, score, order), the
// reference semantics — rank every match by bm25 globally, filter by prefix,
// take the first `limit` — and a representative query finishes within one
// second.
func TestWTSFTS5ScopedPrefixPerfAndEquivalence(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "worktrees_fts.sqlite")
	const (
		scopes     = 60
		targetRows = 120 // 50 rich + 72 plain; bm25-scoped survivors
		otherRows  = 4271
	)
	totalRows := targetRows + (scopes-1)*otherRows // 252,189 ≥ 200k
	wantPrefix := "/wt/scope-00/"
	wtBuildScopedPrefixFTS(t, dbPath, wantPrefix, scopes, targetRows, otherRows)

	f := &fts5Lexical{dbPath: dbPath, st: &hybridFakeStore{}}
	const limit = 5
	const match = `"mutation"`

	start := time.Now()
	got, err := f.queryFTS(context.Background(), match, wantPrefix, limit)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("queryFTS: %v", err)
	}

	// Reference: the full global bm25 rank (same engine, no early stop)
	// filtered in Go and truncated to limit — the §SPEC-029 semantics the
	// scoped search must reproduce item by item.
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open reference sqlite: %v", err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT file_path, start_line, end_line, content,
		bm25(chunks_fts) AS s
		FROM chunks_fts WHERE chunks_fts MATCH ? ORDER BY s ASC`, match)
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
		t.Fatalf("scoped search returned %d rows, the global rank wants %d", len(got), len(want))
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
			t.Fatalf("row %d leaked outside the scope prefix: %q", i, got[i].Chunk.FilePath)
		}
	}

	if elapsed > time.Second {
		t.Fatalf("the scoped lexical search must finish within one second on a %d-row library, took %s", totalRows, elapsed)
	}
}
