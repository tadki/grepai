package search

import (
	"strings"

	"github.com/yoanbernabeu/grepai/store"
)

// rankExactQueryMatchesFirst moves the results whose chunk content holds the
// whole query verbatim ahead of the rest, keeping the order inside both groups.
//
// Path boost is a static prior over file locations. After RRF fusion the top
// candidates' scores differ by barely more than 2x, so a cumulative penalty
// (0.5 x 0.5 for tests/unit/test_*.py) outranks relevance outright: the only
// chunk holding an identifier loses to unrelated chunks that merely sit in an
// unpenalized directory. A verbatim hit is the strongest relevance signal at
// hand, so it leads; inside both groups the boosted order (source above tests
// above docs) is untouched.
//
// Matching is case-sensitive because identifiers are: Alpha_Beta and
// alpha_beta are different symbols. The input is never mutated; when nothing
// has to move the input slice is returned as is.
func rankExactQueryMatchesFirst(results []store.SearchResult, query string) []store.SearchResult {
	q := strings.TrimSpace(query)
	if q == "" || len(results) < 2 {
		return results
	}
	firstRest, lastExact := -1, -1
	for i := range results {
		if strings.Contains(results[i].Chunk.Content, q) {
			lastExact = i
		} else if firstRest < 0 {
			firstRest = i
		}
	}
	if lastExact < 0 || firstRest < 0 || lastExact < firstRest {
		return results
	}
	out := make([]store.SearchResult, 0, len(results))
	for i := range results {
		if strings.Contains(results[i].Chunk.Content, q) {
			out = append(out, results[i])
		}
	}
	for i := range results {
		if !strings.Contains(results[i].Chunk.Content, q) {
			out = append(out, results[i])
		}
	}
	return out
}
