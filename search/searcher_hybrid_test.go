package search

import (
	"context"
	"errors"
	"testing"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

// hybridFakeEmbedder returns a fixed vector for every query.
type hybridFakeEmbedder struct{}

func (hybridFakeEmbedder) Embed(context.Context, string) ([]float32, error) {
	return []float32{1, 0, 0}, nil
}
func (hybridFakeEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i := range texts {
		out[i] = []float32{1, 0, 0}
	}
	return out, nil
}
func (hybridFakeEmbedder) Dimensions() int { return 3 }
func (hybridFakeEmbedder) Close() error    { return nil }

// hybridFakeStore returns fixed dense hits and implements SubstringSearcher.
type hybridFakeStore struct {
	dense      []store.SearchResult
	fallback   []store.SearchResult
	substrings [][]string
}

func (h *hybridFakeStore) Search(_ context.Context, _ []float32, limit int, _ store.SearchOptions) ([]store.SearchResult, error) {
	if len(h.dense) > limit {
		return h.dense[:limit], nil
	}
	return h.dense, nil
}

func (h *hybridFakeStore) SubstringSearch(_ context.Context, terms []string, _ []string, _ string, _ int) ([]store.SearchResult, error) {
	h.substrings = append(h.substrings, terms)
	return h.fallback, nil
}

func (h *hybridFakeStore) SaveChunks(context.Context, []store.Chunk) error { return nil }
func (h *hybridFakeStore) DeleteByFile(context.Context, string) error      { return nil }
func (h *hybridFakeStore) GetDocument(context.Context, string) (*store.Document, error) {
	return nil, nil
}
func (h *hybridFakeStore) SaveDocument(context.Context, store.Document) error { return nil }
func (h *hybridFakeStore) DeleteDocument(context.Context, string) error       { return nil }
func (h *hybridFakeStore) ListDocuments(context.Context) ([]string, error)    { return nil, nil }
func (h *hybridFakeStore) Load(context.Context) error                         { return nil }
func (h *hybridFakeStore) Persist(context.Context) error                      { return nil }
func (h *hybridFakeStore) Close() error                                       { return nil }
func (h *hybridFakeStore) GetStats(context.Context) (*store.IndexStats, error) {
	return nil, nil
}
func (h *hybridFakeStore) ListFilesWithStats(context.Context) ([]store.FileStats, error) {
	return nil, nil
}
func (h *hybridFakeStore) GetChunksForFile(context.Context, string) ([]store.Chunk, error) {
	return nil, nil
}
func (h *hybridFakeStore) GetAllChunks(context.Context) ([]store.Chunk, error) {
	return nil, nil
}

func TestSearcher_HybridFTS5_FusesDenseAndBM25(t *testing.T) {
	dbPath := buildTestFTSIndex(t, [][3]string{
		{"Seed/proj/src/a.py", "proj", "timeout pinned orchestrator 宿主等待上限"},
	})

	st := &hybridFakeStore{
		dense: []store.SearchResult{
			{Chunk: store.Chunk{ID: "d1", FilePath: "Seed/proj/src/a.py", StartLine: 10, EndLine: 11, Content: "dense content"}, Score: 0.9},
			{Chunk: store.Chunk{ID: "d2", FilePath: "Seed/proj/src/b.py", StartLine: 20, EndLine: 21, Content: "dense b"}, Score: 0.7},
		},
		fallback: []store.SearchResult{
			{Chunk: store.Chunk{ID: "f1", FilePath: "Seed/proj/src/c.py", StartLine: 30, EndLine: 31, Content: "击杀 fallback"}, Score: 1},
		},
	}

	s := NewSearcher(st, hybridFakeEmbedder{}, config.SearchConfig{
		Hybrid: config.HybridConfig{
			Enabled:    true,
			Backend:    config.HybridBackendFTS5,
			SqlitePath: dbPath,
			K:          60,
		},
	})

	// A 2-char CJK term exercises the fallback channel alongside the FTS leg.
	results, err := s.Search(context.Background(), "击杀 timeout", 10, "Seed/proj/")
	if err != nil {
		t.Fatalf("search: %v", err)
	}

	if len(results) < 3 {
		t.Fatalf("expected fused results from all legs, got %d: %+v", len(results), results)
	}
	// a.py hit by dense AND bm25 → top score, dense payload preserved.
	if results[0].Chunk.FilePath != "Seed/proj/src/a.py" || results[0].Chunk.ID != "d1" {
		t.Errorf("expected fused a.py with dense payload, got %+v", results[0].Chunk)
	}
	// c.py only reachable through the substring fallback.
	found := false
	for _, r := range results {
		if r.Chunk.FilePath == "Seed/proj/src/c.py" {
			found = true
		}
	}
	if !found {
		t.Errorf("fallback hit missing from fused results: %+v", results)
	}
	if len(st.substrings) == 0 || st.substrings[0][0] != "击杀" {
		t.Errorf("short term must route to SubstringSearch, got %v", st.substrings)
	}
}

func TestSearcher_HybridDisabled_KeepsPlainVectorSearch(t *testing.T) {
	st := &hybridFakeStore{
		dense: []store.SearchResult{
			{Chunk: store.Chunk{ID: "d1", FilePath: "a.py", StartLine: 1, EndLine: 2}, Score: 0.9},
		},
	}
	s := NewSearcher(st, hybridFakeEmbedder{}, config.SearchConfig{})
	results, err := s.Search(context.Background(), "anything", 10, "")
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(results) != 1 || results[0].Chunk.ID != "d1" {
		t.Errorf("plain vector search changed: %+v", results)
	}
	if len(st.substrings) != 0 {
		t.Error("fallback must not run when hybrid is disabled")
	}
}

func TestSearcher_HybridFTS5_MissingIndexFailsLoud(t *testing.T) {
	s := NewSearcher(&hybridFakeStore{}, hybridFakeEmbedder{}, config.SearchConfig{
		Hybrid: config.HybridConfig{
			Enabled:    true,
			Backend:    config.HybridBackendFTS5,
			SqlitePath: "/nonexistent/fts.sqlite",
		},
	})
	_, err := s.Search(context.Background(), "query", 10, "")
	if err == nil || !errors.Is(err, err) {
		t.Fatalf("missing index must fail loud, got %v", err)
	}
	if got := err.Error(); got == "" {
		t.Fatal("error must carry a message")
	}
}
