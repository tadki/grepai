package cli

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"sort"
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

// LookupByContentHash implements store.EmbeddingCache so the per-file
// IndexFile driver reuses cached embeddings (baseline scope plus this
// worktree's own scope) exactly like the batch IndexAll path does.
func (w *worktreePrefixStore) LookupByContentHash(ctx context.Context, contentHash string) ([]float32, bool, error) {
	if contentHash == "" {
		return nil, false, nil
	}
	batch, err := w.LookupByContentHashes(ctx, []string{contentHash})
	if err != nil {
		return nil, false, err
	}
	if vec, ok := batch[contentHash]; ok {
		return vec, true, nil
	}
	return nil, false, nil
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

// wtPassOptions bounds and shapes one reconciliation pass (§SEE-1808 H2
// §SPEC-018/§SPEC-019). Zero values mean unbounded.
type wtPassOptions struct {
	// maxFiles caps the number of files indexed (IndexFile calls).
	maxFiles int
	// maxDuration caps the wall time spent starting new files.
	maxDuration time.Duration
	// rescan re-scans the tree between files and always works the
	// newest-mtime candidate next, so a fresh edit during a long backlog
	// convergence is indexed before the remaining backlog.
	rescan bool
	// guard, when set, is consulted before every write and before the ready
	// marker; returning false aborts the pass without any further writes
	// (§SPEC-020: a vanished/recycled scope is never resurrected).
	guard func() bool
}

// wtPassResult reports one pass (§SPEC-023 observability + hand-off).
type wtPassResult struct {
	scanned   int
	indexed   int
	deleted   int
	skipped   int
	remaining int
	aborted   bool
	ready     bool // converged cleanly and (re)wrote the ready marker
}

// wtPassCandidate is one file queued for per-file indexing.
type wtPassCandidate struct {
	file  indexer.FileInfo
	mtime int64
}

// wtScanWork diffs the tree against the stored documents the same way the
// upstream decideFileScan does with a zero watermark: a file is skipped only
// when its hash matches the stored document AND that document has chunks
// (empty-chunk documents are re-indexed, matching upstream); files present on
// disk but not stored are added; stored documents whose files vanished are
// deletion candidates.
func wtScanWork(ctx context.Context, wtStore store.VectorStore, scanner *indexer.Scanner) (candidates []wtPassCandidate, deletions []string, scanned, skipped int, err error) {
	metas, _, err := scanner.ScanMetadata()
	if err != nil {
		return nil, nil, 0, 0, fmt.Errorf("failed to scan worktree: %w", err)
	}
	scanned = len(metas)
	existing, err := wtStore.ListDocuments(ctx)
	if err != nil {
		return nil, nil, 0, 0, fmt.Errorf("failed to list documents: %w", err)
	}
	present := make(map[string]bool, len(metas))
	for _, meta := range metas {
		present[meta.Path] = true
	}
	for _, path := range existing {
		if !present[path] {
			deletions = append(deletions, path)
		}
	}
	sort.Strings(deletions)

	for _, meta := range metas {
		doc, err := wtStore.GetDocument(ctx, meta.Path)
		if err != nil {
			return nil, nil, 0, 0, fmt.Errorf("failed to get document %s: %w", meta.Path, err)
		}
		file, err := scanner.ScanFile(meta.Path)
		if err != nil {
			log.Printf("Failed to scan %s: %v", meta.Path, err)
			skipped++
			continue
		}
		if file == nil {
			skipped++
			continue
		}
		if doc != nil && doc.Hash == file.Hash && len(doc.ChunkIDs) > 0 {
			skipped++
			continue
		}
		candidates = append(candidates, wtPassCandidate{file: *file, mtime: file.ModTime})
	}
	// Newest edit first; path breaks ties deterministically.
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].mtime != candidates[j].mtime {
			return candidates[i].mtime > candidates[j].mtime
		}
		return candidates[i].file.Path < candidates[j].file.Path
	})
	return candidates, deletions, scanned, skipped, nil
}

// runWorktreePass is the per-file reconciliation engine (§SEE-1808 H2 D10):
// it drives the upstream public per-file entry points (Scanner.ScanFile /
// Indexer.IndexFile / Indexer.RemoveFile) instead of one whole-tree
// IndexAllWithBatchProgress, so the pass can bound its work, order by
// freshness, re-scan between files, and abort when the scope disappears.
// Its final documents/chunks match a direct upstream IndexAll run item by
// item (§SPEC-019): the skip rule, the empty-chunk re-index, the deletion
// sweep and the per-file save shape all mirror upstream.
func runWorktreePass(ctx context.Context, wtStore store.VectorStore, rootPath string, emb embedder.Embedder, chunker *indexer.Chunker, scanner *indexer.Scanner, opts wtPassOptions) (wtPassResult, error) {
	start := time.Now()
	var res wtPassResult
	rescanFailed := map[string]bool{}
	counting := newEmbedErrorCounter(emb)
	idx := indexer.NewIndexer(rootPath, wtStore, counting, chunker, scanner, time.Time{})
	allowed := func() bool { return opts.guard == nil || opts.guard() }
	overBudget := func() bool {
		if opts.maxFiles > 0 && res.indexed >= opts.maxFiles {
			return true
		}
		if opts.maxDuration > 0 && time.Since(start) >= opts.maxDuration {
			return true
		}
		return false
	}

	for {
		if !allowed() {
			res.aborted = true
			break
		}
		candidates, deletions, scanned, skipped, err := wtScanWork(ctx, wtStore, scanner)
		if err != nil {
			return res, err
		}
		res.scanned = scanned
		res.skipped = skipped

		// Deletions are cheap and need no embedder: always drain them.
		for i, path := range deletions {
			if !allowed() {
				res.aborted = true
				res.remaining = len(deletions) - i
				break
			}
			if err := idx.RemoveFile(ctx, path); err != nil {
				log.Printf("Failed to remove %s: %v", path, err)
				continue
			}
			res.deleted++
		}
		if res.aborted {
			break
		}

		if len(candidates) == 0 {
			break // converged
		}

		if opts.rescan {
			// One file per scan: the next scan re-orders by mtime, so a file
			// created or modified during the pass jumps ahead of the rest of
			// the backlog (§SPEC-018). A file that fails once is set aside
			// for the rest of this pass so it cannot spin the loop (the next
			// pass retries it).
			target := -1
			for i, c := range candidates {
				if !rescanFailed[c.file.Path] {
					target = i
					break
				}
			}
			if target < 0 {
				res.remaining = len(candidates)
				break
			}
			if !allowed() {
				res.aborted = true
				res.remaining = len(candidates)
				break
			}
			if _, err := idx.IndexFile(ctx, candidates[target].file); err != nil {
				log.Printf("Failed to index %s: %v", candidates[target].file.Path, err)
				rescanFailed[candidates[target].file.Path] = true
				continue
			}
			res.indexed++
			continue
		}

		// Bounded regular pass: one scan, newest first, stop at the budget
		// and hand the remainder to the catch-up executor.
		for i, c := range candidates {
			if !allowed() {
				res.aborted = true
				res.remaining = len(candidates) - i
				break
			}
			if overBudget() {
				res.remaining = len(candidates) - i
				break
			}
			if _, err := idx.IndexFile(ctx, c.file); err != nil {
				log.Printf("Failed to index %s: %v", c.file.Path, err)
				continue
			}
			res.indexed++
		}
		break
	}

	if !res.aborted && res.remaining == 0 {
		if counting.errorCount() > 0 {
			log.Printf("watch-worktrees: %d embedding error(s) for %s, ready marker withheld", counting.errorCount(), rootPath)
		} else if allowed() {
			doc := store.Document{
				Path:     wtReadyMarkerRel,
				Hash:     wtReadyMarkerHash,
				ModTime:  time.Now(),
				ChunkIDs: []string{},
			}
			if err := wtStore.SaveDocument(ctx, doc); err != nil {
				return res, fmt.Errorf("failed to write worktree ready marker: %w", err)
			}
			res.ready = true
		} else {
			res.aborted = true
		}
	}

	log.Printf("watch-worktrees: reconcile pass %s scanned=%d indexed=%d deleted=%d skipped=%d remaining=%d aborted=%v elapsed=%s",
		filepath.ToSlash(rootPath), res.scanned, res.indexed, res.deleted, res.skipped, res.remaining, res.aborted, time.Since(start).Round(time.Millisecond))
	return res, nil
}

// reconcileWorktreeIndex runs one unbounded zero-watermark indexing pass for
// a single worktree (the legacy whole-pass entry point used by existing
// flows): the ready marker is (re)written only when the pass converged
// without any embedding error. The marker is deliberately NOT deleted up
// front — a steady reconcile keeps it in place so queries keep answering
// from the existing index while the round runs, and a failed round never
// downgrades an already-ready worktree to "indexing". It reports whether
// the marker was (re)written.
func reconcileWorktreeIndex(ctx context.Context, wtStore store.VectorStore, rootPath string, emb embedder.Embedder, chunker *indexer.Chunker, scanner *indexer.Scanner) (bool, error) {
	res, err := runWorktreePass(ctx, wtStore, rootPath, emb, chunker, scanner, wtPassOptions{})
	if err != nil {
		return false, err
	}
	if res.remaining > 0 || res.aborted {
		return false, nil
	}
	return res.ready, nil
}
