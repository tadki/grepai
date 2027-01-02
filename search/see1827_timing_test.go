package search

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

type timingTestEmbedder struct {
	delay time.Duration
	err   error
}

func (e timingTestEmbedder) Embed(context.Context, string) ([]float32, error) {
	if e.delay > 0 {
		time.Sleep(e.delay)
	}
	if e.err != nil {
		return nil, e.err
	}
	return []float32{1, 0, 0}, nil
}
func (e timingTestEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i := range out {
		out[i] = []float32{1, 0, 0}
	}
	return out, nil
}
func (e timingTestEmbedder) Dimensions() int { return 3 }
func (e timingTestEmbedder) Close() error    { return nil }

type timingTestStore struct {
	*hybridFakeStore
	denseDelay time.Duration
	subDelay   time.Duration
	allDelay   time.Duration
	denseErr   error
}

func (s *timingTestStore) Search(_ context.Context, _ []float32, limit int, _ store.SearchOptions) ([]store.SearchResult, error) {
	if s.denseDelay > 0 {
		time.Sleep(s.denseDelay)
	}
	if s.denseErr != nil {
		return nil, s.denseErr
	}
	d := s.dense
	if len(d) > limit {
		d = d[:limit]
	}
	return d, nil
}

func (s *timingTestStore) SubstringSearch(_ context.Context, terms []string, _ []string, _ string, _ int) ([]store.SearchResult, error) {
	if s.subDelay > 0 {
		time.Sleep(s.subDelay)
	}
	return s.fallback, nil
}

func (s *timingTestStore) GetAllChunks(context.Context) ([]store.Chunk, error) {
	if s.allDelay > 0 {
		time.Sleep(s.allDelay)
	}
	var chunks []store.Chunk
	for _, r := range s.dense {
		chunks = append(chunks, r.Chunk)
	}
	return chunks, nil
}

func timingTestChunks() ([]store.SearchResult, []store.SearchResult) {
	dense := []store.SearchResult{
		{Chunk: store.Chunk{ID: "d1", FilePath: "Seed/proj/a.py", StartLine: 1, EndLine: 3, Content: "needle timeout body"}, Score: 0.9},
		{Chunk: store.Chunk{ID: "d2", FilePath: "Seed/proj/b.py", StartLine: 1, EndLine: 3, Content: "other body"}, Score: 0.5},
	}
	fallback := []store.SearchResult{
		{Chunk: store.Chunk{ID: "f1", FilePath: "Seed/proj/c.py", StartLine: 1, EndLine: 3, Content: "路由 击杀"}, Score: 1},
	}
	return dense, fallback
}

func timingFTSConfig(dbPath string) config.SearchConfig {
	return config.SearchConfig{Hybrid: config.HybridConfig{
		Enabled: true, Backend: config.HybridBackendFTS5, SqlitePath: dbPath, K: 60,
	}}
}

func TestSEE1827TimingLogStagesSeparate(t *testing.T) {
	dense, fallback := timingTestChunks()
	dbPath := buildTestFTSIndex(t, [][3]string{
		{"Seed/proj/a.py", "proj", "needle timeout body"},
	})

	cases := []struct {
		name          string
		query         string
		hybridEnabled bool
		wantLexZero   bool
		wantFbZero    bool
	}{
		{"mixed long and short", "needle 路由", true, false, false},
		{"long only", "needle", true, false, true},
		{"short only", "路由", true, true, false},
		{"hybrid disabled", "needle 路由", false, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := timingFTSConfig(dbPath)
			cfg.Hybrid.Enabled = tc.hybridEnabled
			st := &timingTestStore{hybridFakeStore: &hybridFakeStore{dense: dense, fallback: fallback},
				denseDelay: 25 * time.Millisecond, subDelay: 35 * time.Millisecond}
			emb := timingTestEmbedder{delay: 20 * time.Millisecond}
			s := NewSearcher(st, emb, cfg)

			ctx := context.Background()
			want, err := s.Search(ctx, tc.query, 10, "Seed/")
			if err != nil {
				t.Fatalf("Search: %v", err)
			}
			got, tm, err := s.SearchWithTimings(ctx, tc.query, 10, "Seed/")
			if err != nil {
				t.Fatalf("SearchWithTimings: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("SearchWithTimings changed results: got %+v want %+v", got, want)
			}
			if tm.Embed < 15*time.Millisecond {
				t.Errorf("embed duration not measured: %v", tm.Embed)
			}
			if tm.Dense < 20*time.Millisecond {
				t.Errorf("dense duration not measured: %v", tm.Dense)
			}
			if (tm.Lexical == 0) != tc.wantLexZero {
				t.Errorf("lexical duration=%v, wantLexZero=%v", tm.Lexical, tc.wantLexZero)
			}
			if (tm.Fallback == 0) != tc.wantFbZero {
				t.Errorf("fallback duration=%v, wantFbZero=%v", tm.Fallback, tc.wantFbZero)
			}
			if !tc.wantFbZero && tm.Fallback < 30*time.Millisecond {
				t.Errorf("fallback channel duration too small: %v", tm.Fallback)
			}
		})
	}
}

func TestSEE1827TimingLogNativeBackendFallbackZero(t *testing.T) {
	dense, _ := timingTestChunks()
	st := &timingTestStore{hybridFakeStore: &hybridFakeStore{dense: dense}, allDelay: 20 * time.Millisecond}
	s := NewSearcher(st, timingTestEmbedder{}, config.SearchConfig{Hybrid: config.HybridConfig{Enabled: true, Backend: config.HybridBackendNative}})
	_, tm, err := s.SearchWithTimings(context.Background(), "needle 路由", 5, "")
	if err != nil {
		t.Fatalf("SearchWithTimings native: %v", err)
	}
	if tm.Lexical < 15*time.Millisecond || tm.Fallback != 0 {
		t.Fatalf("native backend expected lexical>0 and fallback=0, got %+v", tm)
	}
}

func TestSEE1827TimingLogErrorStages(t *testing.T) {
	dense, _ := timingTestChunks()
	ctx := context.Background()

	t.Run("embed failure stops before dense", func(t *testing.T) {
		s := NewSearcher(&timingTestStore{hybridFakeStore: &hybridFakeStore{dense: dense}},
			timingTestEmbedder{delay: 5 * time.Millisecond, err: errors.New("embed down")}, timingFTSConfig("unused"))
		res, tm, err := s.SearchWithTimings(ctx, "needle", 5, "")
		if err == nil || res != nil {
			t.Fatalf("expected embed error, got res=%v err=%v", res, err)
		}
		if tm.Embed < 4*time.Millisecond || tm.Dense != 0 || tm.Lexical != 0 || tm.Fallback != 0 {
			t.Fatalf("unexpected timings on embed error: %+v", tm)
		}
	})

	t.Run("dense failure stops before lexical", func(t *testing.T) {
		s := NewSearcher(&timingTestStore{hybridFakeStore: &hybridFakeStore{dense: dense}, denseErr: errors.New("pg down")},
			timingTestEmbedder{}, timingFTSConfig("unused"))
		_, tm, err := s.SearchWithTimings(ctx, "needle", 5, "")
		if err == nil {
			t.Fatal("expected dense error")
		}
		if tm.Lexical != 0 || tm.Fallback != 0 {
			t.Fatalf("lexical/fallback must be zero on dense failure: %+v", tm)
		}
	})

	t.Run("runtime lexical failure keeps dense-only results", func(t *testing.T) {
		dbPath := buildTestFTSIndex(t, [][3]string{{"Seed/proj/a.py", "proj", "needle timeout"}})
		s := NewSearcher(&timingTestStore{hybridFakeStore: &hybridFakeStore{dense: dense}, denseDelay: 5 * time.Millisecond},
			timingTestEmbedder{}, timingFTSConfig(dbPath))
		if _, err := s.Search(ctx, "needle", 5, ""); err != nil {
			t.Fatalf("warmup search: %v", err)
		}
		if err := os.Remove(dbPath); err != nil {
			t.Fatalf("remove sqlite: %v", err)
		}
		got, tm, err := s.SearchWithTimings(ctx, "needle", 5, "")
		if err != nil {
			t.Fatalf("runtime lexical failure must degrade to dense-only, got %v", err)
		}
		if len(got) == 0 || got[0].Chunk.ID != dense[0].Chunk.ID {
			t.Fatalf("expected dense results on lexical failure, got %+v", got)
		}
		if tm.Dense < 4*time.Millisecond || tm.Fallback != 0 {
			t.Fatalf("unexpected timings on lexical failure: %+v", tm)
		}
	})
}
