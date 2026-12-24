package search

import (
	"context"
	"log"
	"sync"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/store"
)

type Searcher struct {
	store     store.VectorStore
	embedder  embedder.Embedder
	boostCfg  config.BoostConfig
	hybridCfg config.HybridConfig
	dedupCfg  config.DedupConfig

	// lexical is built lazily on the first hybrid search so factory errors
	// (e.g. a missing FTS5 index) surface at search time, with the failure
	// remembered — construction is never retried within this Searcher.
	lexicalOnce    sync.Once
	lexical        LexicalSearcher
	lexicalInitErr error
}

func NewSearcher(st store.VectorStore, emb embedder.Embedder, searchCfg config.SearchConfig) *Searcher {
	return &Searcher{
		store:     st,
		embedder:  emb,
		boostCfg:  searchCfg.Boost,
		hybridCfg: searchCfg.Hybrid,
		dedupCfg:  searchCfg.Dedup,
	}
}

// lexicalSearcher builds (once) the lexical leg selected by the hybrid config.
func (s *Searcher) lexicalSearcher() (LexicalSearcher, error) {
	s.lexicalOnce.Do(func() {
		s.lexical, s.lexicalInitErr = NewLexicalSearcher(s.hybridCfg, s.store)
	})
	return s.lexical, s.lexicalInitErr
}

func (s *Searcher) Search(ctx context.Context, query string, limit int, pathPrefix string) ([]store.SearchResult, error) {
	queryVector, err := s.embedder.Embed(ctx, query)
	if err != nil {
		return nil, err
	}

	fetchMultiplier := 2
	if s.dedupCfg.Enabled {
		fetchMultiplier = 4
	}
	fetchLimit := limit * fetchMultiplier

	var results []store.SearchResult

	if s.hybridCfg.Enabled {
		results, err = s.hybridSearch(ctx, query, queryVector, fetchLimit, pathPrefix)
	} else {
		results, err = s.store.Search(ctx, queryVector, fetchLimit, store.SearchOptions{PathPrefix: pathPrefix})
	}

	if err != nil {
		return nil, err
	}

	results = ApplyBoost(results, s.boostCfg)

	if s.dedupCfg.Enabled {
		results = DeduplicateByFile(results)
	}

	if len(results) > limit {
		results = results[:limit]
	}

	return results, nil
}

// hybridSearch combines the dense (vector) leg with the configured lexical
// leg using RRF. The lexical leg is pluggable via LexicalSearcher (see
// NewLexicalSearcher): "native" preserves the upstream GetAllChunks +
// substring-scorer behavior; "fts5" adds a BM25/CJK-viable backend.
func (s *Searcher) hybridSearch(ctx context.Context, query string, queryVector []float32, limit int, pathPrefix string) ([]store.SearchResult, error) {
	vectorResults, err := s.store.Search(ctx, queryVector, limit, store.SearchOptions{PathPrefix: pathPrefix})
	if err != nil {
		return nil, err
	}

	lexical, err := s.lexicalSearcher()
	if err != nil {
		return nil, err
	}
	textResults, err := lexical.Search(ctx, query, limit, pathPrefix)
	if err != nil {
		// A runtime lexical failure (e.g. SQLITE_BUSY or a lost index file)
		// must never fail the whole search: the dense leg already has results,
		// so return them and let the normal boost/dedup/truncate pipeline run.
		// Init errors above stay loud — a missing/misconfigured index is a
		// deployment bug, not a transient condition.
		log.Printf("hybrid search: lexical leg failed, returning dense-only results: %v", err)
		return vectorResults, nil
	}

	return FusionByKey(s.hybridCfg.EffectiveK(), limit, vectorResults, textResults), nil
}
