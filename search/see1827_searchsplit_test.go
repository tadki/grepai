package search

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

// searchSplitStubStore overlays error injection and a fixed delay on the
// shared fake so searchSplit's fallback-error branch is reachable without a
// real FTS file. The delay follows the cc6e234 precedent: an undelayed
// in-memory stub measures as exactly 0 on coarse-clock platforms (Windows
// CI), so the duration assertions below would fail deterministically.
type searchSplitStubStore struct {
	hybridFakeStore
	subErr   error
	subDelay time.Duration
}

func (s *searchSplitStubStore) SubstringSearch(ctx context.Context, terms []string, extra []string, prefix string, limit int) ([]store.SearchResult, error) {
	if s.subDelay > 0 {
		time.Sleep(s.subDelay)
	}
	if s.subErr != nil {
		return nil, s.subErr
	}
	return s.hybridFakeStore.SubstringSearch(ctx, terms, extra, prefix, limit)
}

// TestSEE1827HardenSearchSplitBranches closes the four statement-coverage gaps
// of fts5Lexical.searchSplit left by tidy (§SPEC-007, CRAP 8.296 -> 8.0): the
// limit<=0 default, the empty-term early return, the fallback-channel error
// propagation, and the truncation of combined results to the requested limit.
//
// The fallback-duration assertions use a strict 15ms lower bound under a 20ms
// stub delay (cc6e234 pattern): 20ms exceeds any platform clock tick, so the
// measured duration is never quantized to 0, and dropping the fbDur
// measurement in searchSplit deterministically fails both assertions.
func TestSEE1827HardenSearchSplitBranches(t *testing.T) {
	ctx := context.Background()

	t.Run("limit below one uses the default", func(t *testing.T) {
		f := &fts5Lexical{dbPath: t.TempDir() + "/absent.sqlite",
			st: &searchSplitStubStore{subDelay: 20 * time.Millisecond}}
		res, _, fb, err := f.searchSplit(ctx, "ab cd", 0, "")
		if err != nil {
			t.Fatalf("searchSplit with limit=0: %v", err)
		}
		if len(res) != 0 {
			t.Fatalf("expected no results from short-term-only query, got %+v", res)
		}
		if fb < 15*time.Millisecond {
			t.Fatalf("fallback channel duration must be measured (>=15ms under 20ms stub delay), got %v", fb)
		}
	})

	t.Run("whitespace only query returns nothing", func(t *testing.T) {
		f := &fts5Lexical{dbPath: t.TempDir() + "/absent.sqlite", st: &searchSplitStubStore{}}
		res, lexDur, fbDur, err := f.searchSplit(ctx, "   \t  ", 5, "")
		if err != nil {
			t.Fatalf("searchSplit on empty terms: %v", err)
		}
		if res != nil {
			t.Fatalf("expected nil results for whitespace-only query, got %+v", res)
		}
		if lexDur != 0 || fbDur != 0 {
			t.Fatalf("no channel may run for a whitespace-only query, got lex=%v fb=%v", lexDur, fbDur)
		}
	})

	t.Run("fallback channel error propagates", func(t *testing.T) {
		wantErr := errors.New("substring channel down")
		f := &fts5Lexical{dbPath: t.TempDir() + "/absent.sqlite",
			st: &searchSplitStubStore{subErr: wantErr, subDelay: 20 * time.Millisecond}}
		res, _, fbDur, err := f.searchSplit(ctx, "ab", 3, "")
		if !errors.Is(err, wantErr) {
			t.Fatalf("expected fallback error to propagate, got %v", err)
		}
		if res != nil {
			t.Fatalf("expected no results on fallback error, got %+v", res)
		}
		if fbDur < 15*time.Millisecond {
			t.Fatalf("fallback duration must be recorded even on error (>=15ms under 20ms stub delay), got %v", fbDur)
		}
	})

	t.Run("combined results are truncated to limit", func(t *testing.T) {
		fb := []store.SearchResult{
			{Chunk: store.Chunk{ID: "f1", FilePath: "Seed/a.py", StartLine: 1, EndLine: 2}, Score: 3},
			{Chunk: store.Chunk{ID: "f2", FilePath: "Seed/b.py", StartLine: 1, EndLine: 2}, Score: 2},
			{Chunk: store.Chunk{ID: "f3", FilePath: "Seed/c.py", StartLine: 1, EndLine: 2}, Score: 1},
		}
		f := &fts5Lexical{dbPath: t.TempDir() + "/absent.sqlite",
			st: &searchSplitStubStore{hybridFakeStore: hybridFakeStore{fallback: fb}}}
		res, _, _, err := f.searchSplit(ctx, "ab", 2, "")
		if err != nil {
			t.Fatalf("searchSplit truncation: %v", err)
		}
		if len(res) != 2 {
			t.Fatalf("expected truncation to limit 2, got %d results", len(res))
		}
		if res[0].Chunk.ID != "f1" || res[1].Chunk.ID != "f2" {
			t.Fatalf("truncation must keep fallback order, got %+v", res)
		}
	})
}
