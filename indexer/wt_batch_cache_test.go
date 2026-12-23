package indexer

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

// wtCacheTrackingStore wraps a real GOB store with both cache interfaces and
// call counters so tests can observe which lookup path lookupCachedEmbeddings
// takes.
type wtCacheTrackingStore struct {
	*store.GOBStore
	batchCalls     int
	batchHashLists [][]string
	singleCalls    []string
	vectors        map[string][]float32
}

func (c *wtCacheTrackingStore) LookupByContentHash(_ context.Context, contentHash string) ([]float32, bool, error) {
	c.singleCalls = append(c.singleCalls, contentHash)
	if v, ok := c.vectors[contentHash]; ok {
		return v, true, nil
	}
	return nil, false, nil
}

func (c *wtCacheTrackingStore) LookupByContentHashes(_ context.Context, hashes []string) (map[string][]float32, error) {
	c.batchCalls++
	c.batchHashLists = append(c.batchHashLists, append([]string(nil), hashes...))
	out := make(map[string][]float32, len(hashes))
	for _, h := range hashes {
		if v, ok := c.vectors[h]; ok {
			out[h] = v
		}
	}
	return out, nil
}

// wtSingleCacheStore implements only the per-chunk EmbeddingCache interface.
type wtSingleCacheStore struct {
	*store.GOBStore
	singleCalls []string
	vectors     map[string][]float32
}

func (c *wtSingleCacheStore) LookupByContentHash(_ context.Context, contentHash string) ([]float32, bool, error) {
	c.singleCalls = append(c.singleCalls, contentHash)
	if v, ok := c.vectors[contentHash]; ok {
		return v, true, nil
	}
	return nil, false, nil
}

func wtTestIndexer(t *testing.T, st store.VectorStore) *Indexer {
	t.Helper()
	root := t.TempDir()
	ignore, err := NewIgnoreMatcher(root, nil, "", nil)
	if err != nil {
		t.Fatalf("ignore matcher: %v", err)
	}
	return NewIndexer(root, st, nil, NewChunker(200, 20), NewScanner(root, ignore), time.Time{})
}

func wtTestChunkInfos() []ChunkInfo {
	return []ChunkInfo{
		{ID: "a.go_0", FilePath: "a.go", ContentHash: "hash-one"},
		{ID: "a.go_1", FilePath: "a.go", ContentHash: "hash-one"},
		{ID: "b.go_0", FilePath: "b.go", ContentHash: "hash-two"},
		{ID: "c.go_0", FilePath: "c.go", ContentHash: ""},
	}
}

// TestWTLookupCachedEmbeddingsBatchPreferred covers SEE-1801 §SPEC-007: when
// the store implements BatchEmbeddingCache the batch path is preferred (one
// batch call per lookup round, identical hashes deduped, results mapped back
// to every chunk index sharing the hash, empty hashes never query); a store
// implementing only EmbeddingCache still walks the original per-chunk path.
func TestWTLookupCachedEmbeddingsBatchPreferred(t *testing.T) {
	ctx := context.Background()
	vecOne := []float32{1, 0, 0}
	vecTwo := []float32{0, 1, 0}

	t.Run("batch preferred over per-chunk", func(t *testing.T) {
		gob := store.NewGOBStore(filepath.Join(t.TempDir(), "idx.gob"))
		tracking := &wtCacheTrackingStore{
			GOBStore: gob,
			vectors:  map[string][]float32{"hash-one": vecOne, "hash-two": vecTwo},
		}
		idx := wtTestIndexer(t, tracking)

		chunks := wtTestChunkInfos()
		cached, hits := idx.lookupCachedEmbeddings(ctx, chunks)

		if tracking.batchCalls != 1 {
			t.Fatalf("batch lookup must be called exactly once, got %d", tracking.batchCalls)
		}
		if len(tracking.batchHashLists) != 1 || !reflect.DeepEqual(tracking.batchHashLists[0], []string{"hash-one", "hash-two"}) {
			t.Fatalf("the batch query must carry the deduplicated hash list in encounter order, got %v", tracking.batchHashLists)
		}
		if len(tracking.singleCalls) != 0 {
			t.Fatalf("per-chunk lookup must not be called when batch is available, got %v", tracking.singleCalls)
		}
		if hits != 3 {
			t.Fatalf("hits = %d, want 3 (both hash-one chunks plus hash-two)", hits)
		}
		v0, ok0 := cached[0]
		v1, ok1 := cached[1]
		v2, ok2 := cached[2]
		if !ok0 || !ok1 || !ok2 {
			t.Fatalf("all hashed chunks must map back to their indices: %+v", cached)
		}
		if v0[0] != 1 || v1[0] != 1 {
			t.Fatalf("hash-one chunks must receive vecOne: v0=%v v1=%v", v0, v1)
		}
		if v2[1] != 1 {
			t.Fatalf("hash-two chunk must receive vecTwo: v2=%v", v2)
		}
		if _, ok := cached[3]; ok {
			t.Fatal("chunk without a content hash must not be cached")
		}
	})

	t.Run("empty hashes skip the batch query", func(t *testing.T) {
		gob := store.NewGOBStore(filepath.Join(t.TempDir(), "idx.gob"))
		tracking := &wtCacheTrackingStore{GOBStore: gob, vectors: map[string][]float32{}}
		idx := wtTestIndexer(t, tracking)

		chunks := []ChunkInfo{{ID: "a.go_0", FilePath: "a.go", ContentHash: ""}}
		cached, hits := idx.lookupCachedEmbeddings(ctx, chunks)
		if tracking.batchCalls != 0 {
			t.Fatalf("empty hash list must not issue a batch query, batchCalls=%d", tracking.batchCalls)
		}
		if hits != 0 || len(cached) != 0 {
			t.Fatalf("no chunk can be cached without hashes: hits=%d cached=%v", hits, cached)
		}
	})

	t.Run("single cache fallback unchanged", func(t *testing.T) {
		gob := store.NewGOBStore(filepath.Join(t.TempDir(), "idx.gob"))
		single := &wtSingleCacheStore{
			GOBStore: gob,
			vectors:  map[string][]float32{"hash-one": vecOne, "hash-two": vecTwo},
		}
		idx := wtTestIndexer(t, single)

		chunks := wtTestChunkInfos()
		cached, hits := idx.lookupCachedEmbeddings(ctx, chunks)

		if len(single.singleCalls) != 3 {
			t.Fatalf("per-chunk path must consult each non-empty hash, calls=%v", single.singleCalls)
		}
		if hits != 3 || len(cached) != 3 {
			t.Fatalf("per-chunk path must still hit every hashed chunk: hits=%d cached=%v", hits, cached)
		}
	})
}
