package search

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

func TestSplitLexicalTerms(t *testing.T) {
	terms := splitLexicalTerms("击杀 超时 timeout_pinned")
	if len(terms) != 3 {
		t.Fatalf("expected 3 terms, got %d", len(terms))
	}
	// Rune-aware length: 2-char CJK terms must stay "short" (below trigram).
	if terms[0].runes != 2 {
		t.Errorf("击杀 should be 2 runes, got %d", terms[0].runes)
	}
	if terms[2].runes != 14 {
		t.Errorf("timeout_pinned should be 14 runes, got %d", terms[2].runes)
	}
	if len(splitLexicalTerms("   ")) != 0 {
		t.Error("whitespace-only query should yield no terms")
	}
}

func TestFTS5Match(t *testing.T) {
	// Only >=3-rune terms become quoted phrases, OR-joined in input order.
	got := fts5Match(splitLexicalTerms(`击杀 "quoted" timeout`))
	want := `"""quoted""" OR "timeout"`
	if got != want {
		t.Errorf("fts5Match = %q, want %q", got, want)
	}
	// Empty when every term is below the trigram minimum.
	if m := fts5Match(splitLexicalTerms("击杀 超时")); m != "" {
		t.Errorf("short-only terms should yield empty match, got %q", m)
	}
}

func TestShortTerms(t *testing.T) {
	short := shortTerms(splitLexicalTerms(`击杀 超时 timeout`))
	if len(short) != 2 || short[0] != "击杀" || short[1] != "超时" {
		t.Errorf("shortTerms = %v, want [击杀 超时]", short)
	}
}

// buildTestFTSIndex creates a temp SQLite FTS5 index with the same schema the
// hybrid_search maintenance CLI writes.
func buildTestFTSIndex(t *testing.T, rows [][3]string) string {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test_fts.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE VIRTUAL TABLE chunks_fts USING fts5(
		chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED,
		end_line UNINDEXED, project UNINDEXED, content, tokenize='trigram')`); err != nil {
		t.Fatalf("create fts5: %v", err)
	}
	for i, r := range rows {
		if _, err := db.Exec(
			`INSERT INTO chunks_fts(chunk_key,file_path,start_line,end_line,project,content) VALUES (?,?,?,?,?,?)`,
			i, r[0], 10+i, 20+i, r[1], r[2]); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	return dbPath
}

func TestFTS5Lexical_Search(t *testing.T) {
	dbPath := buildTestFTSIndex(t, [][3]string{
		{"Seed/proj/src/orchestrator.py", "proj", "the orchestrator handles timeout pinned requests"},
		{"Seed/proj/src/timing.py", "proj", "宿主等待上限 timeout configuration for the host wait"},
		{"Seed/other/src/unrelated.py", "other", "completely different content here"},
	})
	f, err := newFTS5Lexical(config.HybridConfig{Backend: config.HybridBackendFTS5, SqlitePath: dbPath}, nil)
	if err != nil {
		t.Fatalf("newFTS5Lexical: %v", err)
	}
	ctx := context.Background()

	t.Run("trigram CJK substring match carries content", func(t *testing.T) {
		results, err := f.Search(ctx, "宿主等待", 10, "")
		if err != nil {
			t.Fatalf("search: %v", err)
		}
		if len(results) != 1 || results[0].Chunk.FilePath != "Seed/proj/src/timing.py" {
			t.Fatalf("expected timing.py hit, got %+v", results)
		}
		if results[0].Chunk.Content == "" {
			t.Error("fts5 rows must carry content (native output contract)")
		}
	})

	t.Run("path prefix filters", func(t *testing.T) {
		results, err := f.Search(ctx, "timeout", 10, "Seed/proj/")
		if err != nil {
			t.Fatalf("search: %v", err)
		}
		for _, r := range results {
			if !startsWith(r.Chunk.FilePath, "Seed/proj/") {
				t.Errorf("path filter leaked: %s", r.Chunk.FilePath)
			}
		}
		if len(results) != 2 {
			t.Errorf("expected 2 scoped hits, got %d", len(results))
		}
	})

	t.Run("short CJK terms fall back to store substring channel", func(t *testing.T) {
		fb := &fallbackStubStore{hits: []store.SearchResult{
			{Chunk: store.Chunk{FilePath: "Seed/proj/src/runner.py", StartLine: 1, EndLine: 2, Content: "击杀 logic"}},
		}}
		f2, err := newFTS5Lexical(config.HybridConfig{Backend: config.HybridBackendFTS5, SqlitePath: dbPath}, fb)
		if err != nil {
			t.Fatalf("newFTS5Lexical: %v", err)
		}
		results, err := f2.Search(ctx, "击杀", 10, "")
		if err != nil {
			t.Fatalf("search: %v", err)
		}
		if len(results) != 1 || results[0].Chunk.FilePath != "Seed/proj/src/runner.py" {
			t.Fatalf("expected fallback hit, got %+v", results)
		}
		if fb.calledWith[0] != "击杀" {
			t.Errorf("fallback terms = %v", fb.calledWith)
		}
	})

	t.Run("missing index fails loud", func(t *testing.T) {
		_, err := newFTS5Lexical(config.HybridConfig{Backend: config.HybridBackendFTS5, SqlitePath: "/nonexistent/fts.sqlite"}, nil)
		if err == nil {
			t.Fatal("expected error for missing index")
		}
	})
}

func startsWith(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// fallbackStubStore implements VectorStore + SubstringSearcher minimally.
type fallbackStubStore struct {
	hits       []store.SearchResult
	calledWith []string
}

func (f *fallbackStubStore) SubstringSearch(ctx context.Context, terms []string, projects []string, pathPrefix string, limit int) ([]store.SearchResult, error) {
	f.calledWith = append(f.calledWith, terms...)
	return f.hits, nil
}

func (f *fallbackStubStore) SaveChunks(context.Context, []store.Chunk) error { return nil }
func (f *fallbackStubStore) DeleteByFile(context.Context, string) error      { return nil }
func (f *fallbackStubStore) Search(context.Context, []float32, int, store.SearchOptions) ([]store.SearchResult, error) {
	return nil, nil
}
func (f *fallbackStubStore) GetDocument(context.Context, string) (*store.Document, error) {
	return nil, nil
}
func (f *fallbackStubStore) SaveDocument(context.Context, store.Document) error { return nil }
func (f *fallbackStubStore) DeleteDocument(context.Context, string) error       { return nil }
func (f *fallbackStubStore) ListDocuments(context.Context) ([]string, error)    { return nil, nil }
func (f *fallbackStubStore) Load(context.Context) error                         { return nil }
func (f *fallbackStubStore) Persist(context.Context) error                      { return nil }
func (f *fallbackStubStore) Close() error                                       { return nil }
func (f *fallbackStubStore) GetStats(context.Context) (*store.IndexStats, error) {
	return nil, nil
}
func (f *fallbackStubStore) ListFilesWithStats(context.Context) ([]store.FileStats, error) {
	return nil, nil
}
func (f *fallbackStubStore) GetChunksForFile(context.Context, string) ([]store.Chunk, error) {
	return nil, nil
}
func (f *fallbackStubStore) GetAllChunks(context.Context) ([]store.Chunk, error) {
	return nil, nil
}

func TestNewLexicalSearcher_Factory(t *testing.T) {
	st := &fallbackStubStore{}

	// Empty backend defaults to native (upstream behavior preserved).
	lex, err := NewLexicalSearcher(config.HybridConfig{}, st)
	if err != nil {
		t.Fatalf("native default: %v", err)
	}
	if _, ok := lex.(*nativeLexical); !ok {
		t.Errorf("expected nativeLexical for empty backend, got %T", lex)
	}

	// Unknown backend fails loud.
	if _, err := NewLexicalSearcher(config.HybridConfig{Backend: "bm25-in-pg"}, st); err == nil {
		t.Error("unknown backend must error")
	}

	// fts5 without a configured path fails loud.
	if _, err := NewLexicalSearcher(config.HybridConfig{Backend: config.HybridBackendFTS5}, st); err == nil {
		t.Error("fts5 without sqlite_path must error")
	}
}

func TestNativeLexical_UsesGetAllChunks(t *testing.T) {
	st := &nativeStubStore{chunks: []store.Chunk{
		{ID: "1", FilePath: "a.py", Content: "handle timeout pinned flow"},
	}}
	lex, err := NewLexicalSearcher(config.HybridConfig{}, st)
	if err != nil {
		t.Fatalf("factory: %v", err)
	}
	results, err := lex.Search(context.Background(), "timeout", 10, "")
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(results) != 1 || results[0].Chunk.ID != "1" {
		t.Errorf("expected native hit, got %+v", results)
	}
}

type nativeStubStore struct {
	chunks []store.Chunk
}

func (n *nativeStubStore) GetAllChunks(context.Context) ([]store.Chunk, error) {
	return n.chunks, nil
}
func (n *nativeStubStore) SaveChunks(context.Context, []store.Chunk) error { return nil }
func (n *nativeStubStore) DeleteByFile(context.Context, string) error      { return nil }
func (n *nativeStubStore) Search(context.Context, []float32, int, store.SearchOptions) ([]store.SearchResult, error) {
	return nil, nil
}
func (n *nativeStubStore) GetDocument(context.Context, string) (*store.Document, error) {
	return nil, nil
}
func (n *nativeStubStore) SaveDocument(context.Context, store.Document) error { return nil }
func (n *nativeStubStore) DeleteDocument(context.Context, string) error       { return nil }
func (n *nativeStubStore) ListDocuments(context.Context) ([]string, error)    { return nil, nil }
func (n *nativeStubStore) Load(context.Context) error                         { return nil }
func (n *nativeStubStore) Persist(context.Context) error                      { return nil }
func (n *nativeStubStore) Close() error                                       { return nil }
func (n *nativeStubStore) GetStats(context.Context) (*store.IndexStats, error) {
	return nil, nil
}
func (n *nativeStubStore) ListFilesWithStats(context.Context) ([]store.FileStats, error) {
	return nil, nil
}
func (n *nativeStubStore) GetChunksForFile(context.Context, string) ([]store.Chunk, error) {
	return nil, nil
}
