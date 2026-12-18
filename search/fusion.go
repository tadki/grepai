package search

import (
	"sort"

	"github.com/yoanbernabeu/grepai/store"
)

// chunkKey identifies a chunk by location — the identity lexical legs can
// guarantee (FTS5/fallback rows have no chunk ID, only coordinates).
type chunkKey struct {
	filePath  string
	startLine int
	endLine   int
}

// FusionByKey merges ranked result lists with Reciprocal Rank Fusion keyed by
// chunk location (file_path, start_line, end_line) rather than Chunk.ID, so
// lexical hits — which carry coordinates but no ID — fuse with their dense
// counterparts instead of duplicating them. k is the RRF constant (typically
// 60); rank is 1-based, matching the ReciprocalRankFusion scoring. The first
// occurrence of a key wins the Chunk payload (dense results carry the vector;
// lexical results carry content). Ties keep list order (dense first).
func FusionByKey(k float32, limit int, lists ...[]store.SearchResult) []store.SearchResult {
	if k <= 0 {
		k = 60
	}

	scores := make(map[chunkKey]float32)
	chunks := make(map[chunkKey]store.SearchResult)
	var order []chunkKey

	for _, list := range lists {
		for rank, result := range list {
			key := chunkKey{result.Chunk.FilePath, result.Chunk.StartLine, result.Chunk.EndLine}
			if _, exists := chunks[key]; !exists {
				chunks[key] = result
				order = append(order, key)
			}
			scores[key] += 1.0 / (k + float32(rank) + 1)
		}
	}

	results := make([]store.SearchResult, 0, len(order))
	for _, key := range order {
		results = append(results, store.SearchResult{
			Chunk: chunks[key].Chunk,
			Score: scores[key],
		})
	}

	// Stable sort: equal RRF scores keep insertion order (dense-leg hits first).
	sort.SliceStable(results, func(i, j int) bool {
		return results[i].Score > results[j].Score
	})

	if limit > 0 && len(results) > limit {
		results = results[:limit]
	}
	return results
}
