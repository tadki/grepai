package search

import (
	"context"
	"fmt"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

// LexicalSearcher is the pluggable lexical (text) leg of hybrid search — the
// same interface-plus-factory pattern the store and embedder layers use, so a
// backend swap is a config change, not a Searcher rewrite. Implementations
// return lexical matches ranked best-first; the Searcher fuses their output
// with the dense (vector) leg via RRF.
type LexicalSearcher interface {
	// Search analyzes query verbatim and returns up to limit matches scoped
	// to file paths starting with pathPrefix (empty = unscoped).
	Search(ctx context.Context, query string, limit int, pathPrefix string) ([]store.SearchResult, error)
	// Close releases backend resources.
	Close() error
}

// NewLexicalSearcher builds the lexical leg selected by cfg.Backend.
// "native" (default) keeps the upstream behavior — GetAllChunks plus the
// in-process substring scorer; "fts5" queries a local SQLite FTS5 BM25 index
// built by the hybrid_search maintenance CLI, falling back to a store-side
// substring scan for terms shorter than the trigram minimum. The store backs
// implementations that need corpus access; stores without a capability simply
// degrade (e.g. no fallback channel on GOB/Qdrant).
func NewLexicalSearcher(cfg config.HybridConfig, st store.VectorStore) (LexicalSearcher, error) {
	backend := cfg.Backend
	if backend == "" {
		backend = config.HybridBackendNative
	}
	switch backend {
	case config.HybridBackendNative:
		return &nativeLexical{st: st}, nil
	case config.HybridBackendFTS5:
		return newFTS5Lexical(cfg, st)
	default:
		return nil, fmt.Errorf("unknown hybrid backend %q (want %q or %q)",
			backend, config.HybridBackendNative, config.HybridBackendFTS5)
	}
}

// nativeLexical is the upstream text leg: full-corpus fetch plus the in-process
// substring scorer (TextSearch). Unchanged behavior for backends that already
// used hybrid with the native leg.
type nativeLexical struct {
	st store.VectorStore
}

func (n *nativeLexical) Search(ctx context.Context, query string, limit int, pathPrefix string) ([]store.SearchResult, error) {
	allChunks, err := n.st.GetAllChunks(ctx)
	if err != nil {
		return nil, err
	}
	return TextSearch(ctx, allChunks, query, limit, pathPrefix), nil
}

func (n *nativeLexical) Close() error { return nil }
