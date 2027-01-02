package cli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
)

// wtFakeEmbedder is a non-batch embedder whose EmbedBatch can be forced to
// fail, mirroring the Ollama failure mode the ready gate must survive.
type wtFakeEmbedder struct {
	dims       int
	batchErr   error
	embedCalls int
}

func (e *wtFakeEmbedder) Embed(_ context.Context, _ string) ([]float32, error) {
	e.embedCalls++
	vec := make([]float32, e.dims)
	vec[0] = 1
	return vec, nil
}

func (e *wtFakeEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if e.batchErr != nil {
		return nil, e.batchErr
	}
	out := make([][]float32, len(texts))
	for i := range texts {
		vec := make([]float32, e.dims)
		vec[0] = 1
		out[i] = vec
	}
	e.embedCalls += len(texts)
	return out, nil
}

func (e *wtFakeEmbedder) Dimensions() int { return e.dims }

func (e *wtFakeEmbedder) Close() error { return nil }

func wtWriteWorktreeTree(t *testing.T, root string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(root, "sub"), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "a.go"), []byte("package main\n\nfunc AlphaWorktree() int { return 1 }\n"), 0o600); err != nil {
		t.Fatalf("write a.go: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "sub", "b.go"), []byte("package main\n\nfunc BetaWorktree() int { return 2 }\n"), 0o600); err != nil {
		t.Fatalf("write b.go: %v", err)
	}
}

func wtTestScannerChunker(t *testing.T, root string) (*indexer.Scanner, *indexer.Chunker) {
	t.Helper()
	ignore, err := indexer.NewIgnoreMatcher(root, nil, "", nil)
	if err != nil {
		t.Fatalf("ignore matcher: %v", err)
	}
	return indexer.NewScanner(root, ignore), indexer.NewChunker(200, 20)
}

// TestWTWorktreeIndexAllPreservesReadyMarker covers SEE-1801 §SPEC-006: the
// reconcile flow deletes the stale marker first, the wrapper's ListDocuments
// keeps the marker out of the indexer's diff-set (so a marker written before
// a run survives while genuinely deleted files are removed), and the marker
// itself only ever lands in documents, never chunks.
func TestWTWorktreeIndexAllPreservesReadyMarker(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	rootSlash := filepath.ToSlash(filepath.Clean(root))
	wtWriteWorktreeTree(t, root)

	inner := newWTFakeInnerStore()
	wrapper := newWorktreePrefixStore(inner, rootSlash, "workspace:Seed")
	scanner, chunker := wtTestScannerChunker(t, root)
	emb := &wtFakeEmbedder{dims: 8}

	// A marker from a previous successful run already exists.
	err := wrapper.SaveDocument(ctx, store.Document{
		Path: wtReadyMarkerRel, Hash: wtReadyMarkerHash, ModTime: time.Now(), ChunkIDs: []string{},
	})
	if err != nil {
		t.Fatalf("seed ready marker: %v", err)
	}
	if _, ok := inner.docs[rootSlash+"/"+wtReadyMarkerRel]; !ok {
		t.Fatalf("marker must be stored under the prefixed key, docs: %v", inner.docs)
	}

	if _, err := reconcileWorktreeIndex(ctx, wrapper, root, emb, chunker, scanner); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if _, ok := inner.docs[rootSlash+"/"+wtReadyMarkerRel]; !ok {
		t.Fatal("ready marker must survive the reconcile (diff-set must not treat it as a deleted file)")
	}
	if doc, ok := inner.docs[rootSlash+"/a.go"]; !ok || doc.Hash == "" {
		t.Fatalf("a.go must be indexed under its prefixed path, docs: %v", inner.docs)
	}
	if _, ok := inner.docs[rootSlash+"/sub/b.go"]; !ok {
		t.Fatalf("sub/b.go must be indexed under its prefixed path, docs: %v", inner.docs)
	}
	for id, c := range inner.chunks {
		if !filepath.IsAbs(id) && !hasSlashRootPrefix(id, rootSlash) {
			t.Fatalf("chunk ids must carry the absolute root prefix: %q", id)
		}
		if c.Content != "" && hasSlashRootPrefix(id, rootSlash) && !hasSlashRootPrefix(c.FilePath, rootSlash) {
			t.Fatalf("chunk file_path must be absolute: id=%q path=%q", id, c.FilePath)
		}
	}
	for chunkID := range inner.chunks {
		if hasSlashRootPrefix(chunkID, rootSlash) && filepath.Base(chunkID) == wtReadyMarkerRel+"_0" {
			t.Fatal("the ready marker must never produce chunk rows")
		}
	}

	// Delete a real file: the diff-set must remove it while the marker stays.
	if err := os.Remove(filepath.Join(root, "a.go")); err != nil {
		t.Fatalf("remove a.go: %v", err)
	}
	if _, err := reconcileWorktreeIndex(ctx, wrapper, root, emb, chunker, scanner); err != nil {
		t.Fatalf("reconcile after delete: %v", err)
	}
	if _, ok := inner.docs[rootSlash+"/a.go"]; ok {
		t.Fatal("deleted file's document must be removed by the diff-set")
	}
	if _, ok := inner.docs[rootSlash+"/"+wtReadyMarkerRel]; !ok {
		t.Fatal("ready marker must still survive after a diff-set deletion round")
	}
}

// TestWTWorktreeReadyGateEmbedErrorAndSuccess covers SEE-1801 §SPEC-006: when
// any embedding call fails during a reconcile round (IndexAll only logs the
// per-file error), the error-counting decorator must suppress the ready
// marker; a clean round writes it.
func TestWTWorktreeReadyGateEmbedErrorAndSuccess(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	rootSlash := filepath.ToSlash(filepath.Clean(root))
	wtWriteWorktreeTree(t, root)

	inner := newWTFakeInnerStore()
	wrapper := newWorktreePrefixStore(inner, rootSlash, "workspace:Seed")
	scanner, chunker := wtTestScannerChunker(t, root)

	failing := &wtFakeEmbedder{dims: 8, batchErr: errors.New("ollama unavailable")}
	if _, err := reconcileWorktreeIndex(ctx, wrapper, root, failing, chunker, scanner); err != nil {
		t.Fatalf("reconcile must not surface per-file embed errors: %v", err)
	}
	if _, ok := inner.docs[rootSlash+"/"+wtReadyMarkerRel]; ok {
		t.Fatal("a round with embedding errors must not write the ready marker")
	}
	if len(inner.chunks) != 0 {
		t.Fatalf("failed round must not persist chunks, stored: %v", inner.chunks)
	}

	healthy := &wtFakeEmbedder{dims: 8}
	if ready, err := reconcileWorktreeIndex(ctx, wrapper, root, healthy, chunker, scanner); err != nil || !ready {
		t.Fatalf("reconcile with healthy embedder: ready=%v err=%v", ready, err)
	}
	marker, ok := inner.docs[rootSlash+"/"+wtReadyMarkerRel]
	if !ok {
		t.Fatal("a clean round must write the ready marker")
	}
	if len(marker.ChunkIDs) != 0 {
		t.Fatalf("ready marker carries no chunks, ChunkIDs=%v", marker.ChunkIDs)
	}
	if marker.Hash == "" {
		t.Fatal("ready marker must carry a non-empty hash to satisfy the NOT NULL constraint")
	}
	if len(inner.chunks) == 0 {
		t.Fatal("clean round must persist chunks")
	}
}

func hasSlashRootPrefix(path, rootSlash string) bool {
	return len(path) >= len(rootSlash) && path[:len(rootSlash)] == rootSlash
}

// wtFailingEmbedder fails every Embed and EmbedBatch call so the decorator's
// per-call counting contract is observable directly.
type wtFailingEmbedder struct{ dims int }

func (e *wtFailingEmbedder) Embed(_ context.Context, _ string) ([]float32, error) {
	return nil, errors.New("single embed failed")
}

func (e *wtFailingEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	return nil, errors.New("batch embed failed")
}

func (e *wtFailingEmbedder) Dimensions() int { return e.dims }

func (e *wtFailingEmbedder) Close() error { return nil }

// TestWTEmbedErrorCounterCountsEmbedAndBatch pins the embed-error decorator's
// counting contract: both the single-text and the batch entry points must
// count their failures, or the ready marker would be written over a broken
// first scan.
func TestWTEmbedErrorCounterCountsEmbedAndBatch(t *testing.T) {
	counter := newEmbedErrorCounter(&wtFailingEmbedder{dims: 3})
	if _, err := counter.Embed(context.Background(), "text"); err == nil {
		t.Fatal("Embed must surface its error")
	}
	if counter.errorCount() != 1 {
		t.Fatalf("a failed Embed must be counted exactly once, count=%d", counter.errorCount())
	}
	if _, err := counter.EmbedBatch(context.Background(), []string{"a"}); err == nil {
		t.Fatal("EmbedBatch must surface its error")
	}
	if counter.errorCount() != 2 {
		t.Fatalf("a failed EmbedBatch must be counted too, count=%d", counter.errorCount())
	}
}
