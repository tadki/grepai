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

// ListDocumentSummaries implements the reconcile engine's batch-summary
// capability: the inner store answers in one query, and the wrapper strips
// this worktree's prefix (and the bookkeeping markers) so the pass sees the
// same relative paths the scanner enumerates.
func (w *worktreePrefixStore) ListDocumentSummaries(ctx context.Context) (map[string]store.DocumentSummary, error) {
	if lister, ok := w.inner.(worktreeDocSummaries); ok {
		all, err := lister.ListDocumentSummaries(ctx)
		if err != nil {
			return nil, err
		}
		prefix := w.rootSlash + "/"
		out := make(map[string]store.DocumentSummary, len(all))
		for path, summary := range all {
			if !strings.HasPrefix(path, prefix) {
				continue
			}
			rel := strings.TrimPrefix(path, prefix)
			if rel == wtReadyMarkerRel || rel == wtSeededMarkerRel {
				continue
			}
			out[filepath.FromSlash(rel)] = summary
		}
		return out, nil
	}
	// Fallback for inner stores without the batch capability (test fakes):
	// this wrapper's ListDocuments already yields the relative, marker-free
	// file set.
	paths, err := w.ListDocuments(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]store.DocumentSummary, len(paths))
	for _, rel := range paths {
		doc, err := w.GetDocument(ctx, rel)
		if err != nil {
			return nil, err
		}
		if doc != nil {
			out[rel] = store.DocumentSummary{Hash: doc.Hash, ChunkCount: len(doc.ChunkIDs)}
		}
	}
	return out, nil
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

// wtErrorCountingEmbedder is what runWorktreePass consumes: an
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
// §SPEC-018/§SPEC-019/§SPEC-026). Zero values mean unbounded.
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
	// inlineTimeout caps a single inline embed in a bounded pass
	// (§SPEC-028); zero means no per-file cap (rescan/catch-up mode).
	inlineTimeout time.Duration
	// freshSince, when non-zero, makes a bounded (non-rescan) pass inline
	// only candidates at or after this wall-clock watermark — older ones are
	// backlog and are left to the catch-up executor (§SPEC-026). Rescan mode
	// ignores it.
	freshSince time.Time
	// zeroChunk remembers files that IndexFile answered with zero chunks,
	// keyed by path to content hash, and survives across passes when shared
	// by the caller (nil limits it to this pass, keeping §SPEC-024).
	zeroChunk map[string]string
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

// worktreeDocSummaries is the optional capability a store provides to hand
// the whole scope's document summaries over in one query (the Postgres
// worktree store implements it; test fakes fall back to per-document reads).
type worktreeDocSummaries interface {
	ListDocumentSummaries(ctx context.Context) (map[string]store.DocumentSummary, error)
}

// wtLoadDocumentSummaries loads every document's hash + chunk count once per
// pass (§SEE-1808 H2-R1 §SPEC-025): on a converged scope the pass then costs
// no per-file point queries at all.
func wtLoadDocumentSummaries(ctx context.Context, wtStore store.VectorStore) (map[string]store.DocumentSummary, error) {
	if lister, ok := wtStore.(worktreeDocSummaries); ok {
		summaries, err := lister.ListDocumentSummaries(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to load document summaries: %w", err)
		}
		return summaries, nil
	}
	// Fallback for stores without the batch capability (test fakes).
	paths, err := wtStore.ListDocuments(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list documents: %w", err)
	}
	out := make(map[string]store.DocumentSummary, len(paths))
	for _, path := range paths {
		doc, err := wtStore.GetDocument(ctx, path)
		if err != nil {
			return nil, fmt.Errorf("failed to get document %s: %w", path, err)
		}
		if doc != nil {
			out[path] = store.DocumentSummary{Hash: doc.Hash, ChunkCount: len(doc.ChunkIDs)}
		}
	}
	return out, nil
}

// wtScanEntry caches one file's scan decision so a rescan between files costs
// only a stat for files that did not change since they were last looked at
// (§SPEC-025). needs=false entries (unchanged files and files already
// processed this pass) are never re-read unless the size/mtime changes, which
// is also what terminates the loop on zero-chunk files (§SPEC-024): such a
// file is decided once and cached as done for the rest of the pass.
type wtScanEntry struct {
	size  int64
	mtime int64
	needs bool
	file  indexer.FileInfo // valid only when needs
}

// wtScanTree diffs the tree against the cached summaries/deletions. It is the
// pass's only scan primitive: metadata walk + (for new/changed files only)
// ScanFile hashing, decisions made in memory from the summaries. zeroChunk
// (path -> hash of content that yielded no chunks) is consulted for the
// needs decision and pruned of paths that are no longer on disk.
func wtScanTree(scanner *indexer.Scanner, summaries map[string]store.DocumentSummary, cache map[string]wtScanEntry, zeroChunk map[string]string) (candidates []wtPassCandidate, deletions []string, scanned, skipped int, err error) {
	metas, _, err := scanner.ScanMetadata()
	if err != nil {
		return nil, nil, 0, 0, fmt.Errorf("failed to scan worktree: %w", err)
	}
	scanned = len(metas)
	present := make(map[string]bool, len(metas))
	for _, meta := range metas {
		present[meta.Path] = true
	}
	// Zero-chunk files have no document row, so they never appear in
	// summaries/deletions; drop remembered hashes for paths no longer on disk.
	for path := range zeroChunk {
		if !present[path] {
			delete(zeroChunk, path)
		}
	}
	for path := range summaries {
		if !present[path] {
			deletions = append(deletions, path)
		}
	}
	sort.Strings(deletions)

	for _, meta := range metas {
		if entry, ok := cache[meta.Path]; ok && entry.size == meta.Size && entry.mtime == meta.ModTime {
			// Unchanged since it was decided (or processed) in this pass.
			if entry.needs {
				candidates = append(candidates, wtPassCandidate{file: entry.file, mtime: entry.mtime})
			} else {
				skipped++
			}
			continue
		}
		file, scanErr := scanner.ScanFile(meta.Path)
		if scanErr != nil {
			log.Printf("Failed to scan %s: %v", meta.Path, scanErr)
			cache[meta.Path] = wtScanEntry{size: meta.Size, mtime: meta.ModTime}
			skipped++
			continue
		}
		if file == nil {
			cache[meta.Path] = wtScanEntry{size: meta.Size, mtime: meta.ModTime}
			skipped++
			continue
		}
		summary, hasDoc := summaries[meta.Path]
		needs := !(hasDoc && summary.Hash == file.Hash && summary.ChunkCount > 0)
		if needs && zeroChunk[file.Path] == file.Hash {
			// IndexFile already answered zero chunks for this exact content;
			// it writes no document, so the summaries test alone would queue
			// the file on every pass. ScanFile returns file.Path verbatim from
			// the meta.Path passed in, so both keys are the same relative path.
			needs = false
		}
		entry := wtScanEntry{size: meta.Size, mtime: meta.ModTime, needs: needs}
		if needs {
			entry.file = *file
		}
		cache[meta.Path] = entry
		if !needs {
			skipped++
			continue
		}
		candidates = append(candidates, wtPassCandidate{file: entry.file, mtime: entry.mtime})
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
// item (§SPEC-019).
func runWorktreePass(ctx context.Context, wtStore store.VectorStore, rootPath string, emb embedder.Embedder, chunker *indexer.Chunker, scanner *indexer.Scanner, opts wtPassOptions) (wtPassResult, error) {
	start := time.Now()
	var res wtPassResult
	summaries, err := wtLoadDocumentSummaries(ctx, wtStore)
	if err != nil {
		return res, err
	}
	cache := make(map[string]wtScanEntry)
	zeroChunk := opts.zeroChunk
	if zeroChunk == nil {
		zeroChunk = make(map[string]string)
	}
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
	// finishIndexFile applies one IndexFile outcome to the pass state: the
	// file is marked processed for this pass regardless of the outcome (so
	// zero-chunk files cannot loop, §SPEC-024), a successful embed updates
	// the summary, and a failed one is only logged and left to the next pass
	// (and never recorded in zeroChunk). A zero-chunk outcome writes a memory
	// entry and drops any stale document row from earlier non-empty content.
	finishIndexFile := func(file indexer.FileInfo, n int, indexErr error) error {
		entry := cache[file.Path]
		entry.needs = false
		cache[file.Path] = entry
		if indexErr != nil {
			log.Printf("Failed to index %s: %v", file.Path, indexErr)
			return nil
		}
		if n > 0 {
			summaries[file.Path] = store.DocumentSummary{Hash: file.Hash, ChunkCount: n}
			delete(zeroChunk, file.Path)
			res.indexed++
			return nil
		}
		if _, stale := summaries[file.Path]; stale {
			if err := wtStore.DeleteDocument(ctx, file.Path); err != nil {
				return fmt.Errorf("failed to drop stale document for zero-chunk file %s: %w", file.Path, err)
			}
			delete(summaries, file.Path)
			log.Printf("watch-worktrees: dropped stale document for zero-chunk file %s", filepath.ToSlash(filepath.Join(rootPath, file.Path)))
		}
		zeroChunk[file.Path] = file.Hash
		res.indexed++
		return nil
	}

	for {
		if !allowed() {
			res.aborted = true
			break
		}
		candidates, deletions, scanned, skipped, scanErr := wtScanTree(scanner, summaries, cache, zeroChunk)
		if scanErr != nil {
			return res, scanErr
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
			delete(summaries, path)
			delete(cache, path)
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
			// the backlog (§SPEC-018). The cache marks a processed file done
			// for this pass, so zero-chunk files (which IndexFile answers with
			// 0 chunks and no document) cannot loop forever (§SPEC-024).
			if !allowed() {
				res.aborted = true
				res.remaining = len(candidates)
				break
			}
			target := candidates[0]
			n, indexErr := idx.IndexFile(ctx, target.file)
			if err := finishIndexFile(target.file, n, indexErr); err != nil {
				return res, err
			}
			continue
		}

		// Bounded regular pass: one scan, newest first, fresh edits only.
		// Candidates older than the freshness watermark are backlog and stay
		// handed off — a regular slot must not spend its budget re-indexing
		// old drift (§SPEC-026).
		for _, c := range candidates {
			if !allowed() {
				res.aborted = true
				break
			}
			if !opts.freshSince.IsZero() && c.mtime < opts.freshSince.Unix() {
				continue // backlog: the catch-up owns it
			}
			if overBudget() {
				break
			}
			// Hard per-embed timeout (§SPEC-028): a hung embed must not hold
			// the regular slot until the Ollama client's 60s timeout. A timed
			// out file stays a hash mismatch (old document row, chunks
			// deleted but new ones unsaved), so the catch-up pass is
			// guaranteed to re-index it.
			indexCtx, cancelIndex := context.WithCancel(ctx)
			if opts.inlineTimeout > 0 {
				indexCtx, cancelIndex = context.WithTimeout(ctx, opts.inlineTimeout)
			}
			n, indexErr := idx.IndexFile(indexCtx, c.file)
			cancelIndex()
			if err := finishIndexFile(c.file, n, indexErr); err != nil {
				return res, err
			}
		}
		res.remaining = len(candidates) - res.indexed
		if res.remaining < 0 {
			res.remaining = 0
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
