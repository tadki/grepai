package cli

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
)

// worktreePrefixStore wraps the per-worktree PostgresStore so the indexer can
// keep using project-relative paths while the database stores absolute ones.
// Chunk ids are rebuilt as prefixedPath + TrimPrefix(origID, origPath): the
// full re-chunk suffix (_1_2) survives, where a LastIndex-based suffix would
// collapse sibling sub-blocks onto one id.
type worktreePrefixStore struct {
	inner             store.VectorStore
	rootSlash         string
	baselineProjectID string
}

func newWorktreePrefixStore(inner store.VectorStore, rootSlash, baselineProjectID string) *worktreePrefixStore {
	return &worktreePrefixStore{inner: inner, rootSlash: rootSlash, baselineProjectID: baselineProjectID}
}

func (w *worktreePrefixStore) prefixedRelPath(path string) string {
	rel := filepath.ToSlash(filepath.Clean(path))
	if rel == "." {
		return w.rootSlash
	}
	return w.rootSlash + "/" + rel
}

func (w *worktreePrefixStore) SaveChunks(ctx context.Context, chunks []store.Chunk) error {
	if len(chunks) == 0 {
		return nil
	}
	prefixed := make([]store.Chunk, len(chunks))
	for i, c := range chunks {
		prefixedPath := w.prefixedRelPath(c.FilePath)
		prefixed[i] = c
		prefixed[i].FilePath = prefixedPath
		prefixed[i].ID = prefixedPath + strings.TrimPrefix(c.ID, c.FilePath)
	}
	return w.inner.SaveChunks(ctx, prefixed)
}

func (w *worktreePrefixStore) DeleteByFile(ctx context.Context, filePath string) error {
	return w.inner.DeleteByFile(ctx, w.prefixedRelPath(filePath))
}

func (w *worktreePrefixStore) Search(ctx context.Context, queryVector []float32, limit int, opts store.SearchOptions) ([]store.SearchResult, error) {
	return w.inner.Search(ctx, queryVector, limit, opts)
}

func (w *worktreePrefixStore) GetDocument(ctx context.Context, filePath string) (*store.Document, error) {
	return w.inner.GetDocument(ctx, w.prefixedRelPath(filePath))
}

func (w *worktreePrefixStore) SaveDocument(ctx context.Context, doc store.Document) error {
	doc.Path = w.prefixedRelPath(doc.Path)
	return w.inner.SaveDocument(ctx, doc)
}

func (w *worktreePrefixStore) DeleteDocument(ctx context.Context, filePath string) error {
	return w.inner.DeleteDocument(ctx, w.prefixedRelPath(filePath))
}

// ListDocuments returns only this worktree's rows, prefix-stripped and in
// native separators so they match what the Scanner enumerates. The ready and
// seeded markers are filtered out: otherwise the indexer's end-of-run
// diff-set would treat them as deleted files and remove them.
func (w *worktreePrefixStore) ListDocuments(ctx context.Context) ([]string, error) {
	all, err := w.inner.ListDocuments(ctx)
	if err != nil {
		return nil, err
	}
	prefix := w.rootSlash + "/"
	out := make([]string, 0, len(all))
	for _, path := range all {
		if !strings.HasPrefix(path, prefix) {
			continue
		}
		rel := strings.TrimPrefix(path, prefix)
		if rel == wtReadyMarkerRel || rel == wtSeededMarkerRel {
			continue
		}
		out = append(out, filepath.FromSlash(rel))
	}
	return out, nil
}

func (w *worktreePrefixStore) Load(ctx context.Context) error { return w.inner.Load(ctx) }

func (w *worktreePrefixStore) Persist(ctx context.Context) error { return w.inner.Persist(ctx) }

func (w *worktreePrefixStore) Close() error { return w.inner.Close() }

func (w *worktreePrefixStore) GetStats(ctx context.Context) (*store.IndexStats, error) {
	return w.inner.GetStats(ctx)
}

func (w *worktreePrefixStore) ListFilesWithStats(ctx context.Context) ([]store.FileStats, error) {
	return w.inner.ListFilesWithStats(ctx)
}

func (w *worktreePrefixStore) GetChunksForFile(ctx context.Context, filePath string) ([]store.Chunk, error) {
	return w.inner.GetChunksForFile(ctx, w.prefixedRelPath(filePath))
}

func (w *worktreePrefixStore) GetAllChunks(ctx context.Context) ([]store.Chunk, error) {
	return w.inner.GetAllChunks(ctx)
}

// LookupByContentHashes implements store.BatchEmbeddingCache. The lookup
// spans the workspace baseline plus this worktree's own scope so unchanged
// blocks are reused from the shared index instead of re-embed through Ollama.
func (w *worktreePrefixStore) LookupByContentHashes(ctx context.Context, hashes []string) (map[string][]float32, error) {
	pg, ok := w.inner.(interface {
		LookupByContentHashes(ctx context.Context, projectIDs []string, hashes []string) (map[string][]float32, error)
	})
	if !ok {
		return map[string][]float32{}, nil
	}
	return pg.LookupByContentHashes(ctx, []string{w.baselineProjectID, w.rootSlash}, hashes)
}

// embedErrorCounter counts every embedding failure of one reconcile round.
// IndexAll only logs per-file embed errors, so without this counter a failed
// first scan would still be marked ready.
type embedErrorCounter struct {
	embedder.Embedder
	errCount atomic.Int64
}

func (c *embedErrorCounter) Embed(ctx context.Context, text string) ([]float32, error) {
	vec, err := c.Embedder.Embed(ctx, text)
	if err != nil {
		c.errCount.Add(1)
	}
	return vec, err
}

func (c *embedErrorCounter) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	vecs, err := c.Embedder.EmbedBatch(ctx, texts)
	if err != nil {
		c.errCount.Add(1)
	}
	return vecs, err
}

func (c *embedErrorCounter) errorCount() int { return int(c.errCount.Load()) }

// embedBatchErrorCounter additionally preserves the BatchEmbedder interface
// for embedders that support cross-file batching.
type embedBatchErrorCounter struct {
	embedErrorCounter
	batch embedder.BatchEmbedder
}

func (c *embedBatchErrorCounter) EmbedBatches(ctx context.Context, batches []embedder.Batch, progress embedder.BatchProgress) ([]embedder.BatchResult, error) {
	results, err := c.batch.EmbedBatches(ctx, batches, progress)
	if err != nil {
		c.errCount.Add(1)
	}
	return results, err
}

// wtErrorCountingEmbedder is what reconcileWorktreeIndex consumes: an
// embedder that also reports how many of its calls failed this round.
type wtErrorCountingEmbedder interface {
	embedder.Embedder
	errorCount() int
}

func newEmbedErrorCounter(emb embedder.Embedder) wtErrorCountingEmbedder {
	if batch, ok := emb.(embedder.BatchEmbedder); ok {
		return &embedBatchErrorCounter{batch: batch, embedErrorCounter: embedErrorCounter{Embedder: emb}}
	}
	return &embedErrorCounter{Embedder: emb}
}

// reconcileWorktreeIndex runs one zero-watermark indexing round for a single
// worktree: IndexAll reconciles added/changed/deleted files, and the ready
// marker is (re)written only when the round completed without any embedding
// error. The marker is deliberately NOT deleted up front — a steady
// reconcile keeps it in place so queries keep answering from the existing
// index while the round runs, and a failed round never downgrades an
// already-ready worktree to "indexing". It reports whether the marker was
// (re)written, i.e. whether the worktree is newly (or still) ready.
func reconcileWorktreeIndex(ctx context.Context, wtStore store.VectorStore, rootPath string, emb embedder.Embedder, chunker *indexer.Chunker, scanner *indexer.Scanner) (bool, error) {
	counting := newEmbedErrorCounter(emb)
	idx := indexer.NewIndexer(rootPath, wtStore, counting, chunker, scanner, time.Time{})
	if _, err := idx.IndexAllWithBatchProgress(ctx, nil, nil); err != nil {
		return false, fmt.Errorf("failed to index worktree: %w", err)
	}

	if counting.errorCount() > 0 {
		log.Printf("watch-worktrees: %d embedding error(s) for %s, ready marker withheld", counting.errorCount(), rootPath)
		return false, nil
	}

	doc := store.Document{
		Path:     wtReadyMarkerRel,
		Hash:     wtReadyMarkerHash,
		ModTime:  time.Now(),
		ChunkIDs: []string{},
	}
	if err := wtStore.SaveDocument(ctx, doc); err != nil {
		return false, fmt.Errorf("failed to write worktree ready marker: %w", err)
	}
	return true, nil
}
