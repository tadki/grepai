package search

import (
	"testing"

	"github.com/yoanbernabeu/grepai/store"
)

func TestFusionByKey(t *testing.T) {
	dense := []store.SearchResult{
		{Chunk: store.Chunk{ID: "d1", FilePath: "a.py", StartLine: 1, EndLine: 10, Content: "dense a"}, Score: 0.9},
		{Chunk: store.Chunk{ID: "d2", FilePath: "b.py", StartLine: 5, EndLine: 15, Content: "dense b"}, Score: 0.8},
	}
	lexical := []store.SearchResult{
		// Same location as d1 — must fuse, not duplicate.
		{Chunk: store.Chunk{FilePath: "a.py", StartLine: 1, EndLine: 10, Content: "lexical a"}, Score: 12.0},
		// Lexical-only hit.
		{Chunk: store.Chunk{FilePath: "c.py", StartLine: 2, EndLine: 8, Content: "lexical c"}, Score: 10.0},
	}

	got := FusionByKey(60, 10, dense, lexical)

	if len(got) != 3 {
		t.Fatalf("expected 3 fused results, got %d: %+v", len(got), got)
	}
	// a.py appears in both legs: 1/61 + 1/61 ≈ 0.0328 — rank 1.
	if got[0].Chunk.FilePath != "a.py" {
		t.Errorf("expected a.py first, got %s", got[0].Chunk.FilePath)
	}
	if got[0].Score <= got[1].Score {
		t.Errorf("dual-leg hit must outrank single-leg: %f vs %f", got[0].Score, got[1].Score)
	}
	// The dense payload (with ID) wins for a dual-leg hit.
	if got[0].Chunk.ID != "d1" || got[0].Chunk.Content != "dense a" {
		t.Errorf("dense chunk payload must win, got %+v", got[0].Chunk)
	}
	// Lexical-only hit keeps its content.
	if got[2].Chunk.FilePath != "c.py" || got[2].Chunk.Content != "lexical c" {
		t.Errorf("lexical-only payload wrong: %+v", got[2].Chunk)
	}

	// Exact RRF math: dual-leg score = 2/(60+1), single = 1/(60+1).
	if want := float32(2.0) / 61.0; got[0].Score != want {
		t.Errorf("rrf score = %f, want %f", got[0].Score, want)
	}
}

func TestFusionByKey_LimitAndDefaultK(t *testing.T) {
	dense := []store.SearchResult{
		{Chunk: store.Chunk{FilePath: "a.py", StartLine: 1, EndLine: 2}},
		{Chunk: store.Chunk{FilePath: "b.py", StartLine: 1, EndLine: 2}},
		{Chunk: store.Chunk{FilePath: "c.py", StartLine: 1, EndLine: 2}},
	}
	got := FusionByKey(0, 2, dense) // k<=0 → default 60
	if len(got) != 2 {
		t.Fatalf("limit must truncate, got %d", len(got))
	}
	if got[0].Score != 1.0/61.0 {
		t.Errorf("default k=60 math wrong: %f", got[0].Score)
	}
}

func TestFusionByKey_TiesKeepDenseFirst(t *testing.T) {
	// Two chunks each hit by exactly one leg — same rank → same score.
	dense := []store.SearchResult{
		{Chunk: store.Chunk{FilePath: "dense-only.py", StartLine: 1, EndLine: 2}},
	}
	lexical := []store.SearchResult{
		{Chunk: store.Chunk{FilePath: "lex-only.py", StartLine: 1, EndLine: 2}},
	}
	got := FusionByKey(60, 10, dense, lexical)
	if got[0].Chunk.FilePath != "dense-only.py" {
		t.Errorf("tie should keep dense (insertion) order first, got %s", got[0].Chunk.FilePath)
	}
}
