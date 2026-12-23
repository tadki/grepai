package cli

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yoanbernabeu/grepai/store"
)

// wtFakeInnerStore is an in-memory VectorStore capturing every prefixed call
// the worktree wrapper makes, so the mapping contract is assertable without a
// database.
type wtFakeInnerStore struct {
	chunks       map[string]store.Chunk
	docs         map[string]store.Document
	listDocs     []string
	batchScopes  [][]string
	batchHashes  [][]string
	batchVectors map[string][]float32
}

func newWTFakeInnerStore() *wtFakeInnerStore {
	return &wtFakeInnerStore{
		chunks:       map[string]store.Chunk{},
		docs:         map[string]store.Document{},
		batchVectors: map[string][]float32{},
	}
}

func (f *wtFakeInnerStore) SaveChunks(_ context.Context, chunks []store.Chunk) error {
	for _, c := range chunks {
		f.chunks[c.ID] = c
	}
	return nil
}

func (f *wtFakeInnerStore) DeleteByFile(_ context.Context, filePath string) error {
	for id, c := range f.chunks {
		if c.FilePath == filePath {
			delete(f.chunks, id)
		}
	}
	return nil
}

func (f *wtFakeInnerStore) Search(_ context.Context, _ []float32, _ int, _ store.SearchOptions) ([]store.SearchResult, error) {
	return nil, nil
}

func (f *wtFakeInnerStore) GetDocument(_ context.Context, filePath string) (*store.Document, error) {
	if doc, ok := f.docs[filePath]; ok {
		return &doc, nil
	}
	return nil, nil
}

func (f *wtFakeInnerStore) SaveDocument(_ context.Context, doc store.Document) error {
	f.docs[doc.Path] = doc
	return nil
}

func (f *wtFakeInnerStore) DeleteDocument(_ context.Context, filePath string) error {
	delete(f.docs, filePath)
	return nil
}

func (f *wtFakeInnerStore) ListDocuments(_ context.Context) ([]string, error) {
	out := make([]string, 0, len(f.docs)+len(f.listDocs))
	for path := range f.docs {
		out = append(out, path)
	}
	out = append(out, f.listDocs...)
	return out, nil
}

func (f *wtFakeInnerStore) Load(_ context.Context) error { return nil }

func (f *wtFakeInnerStore) Persist(_ context.Context) error { return nil }

func (f *wtFakeInnerStore) Close() error { return nil }

func (f *wtFakeInnerStore) GetStats(_ context.Context) (*store.IndexStats, error) {
	return &store.IndexStats{TotalFiles: len(f.docs), TotalChunks: len(f.chunks)}, nil
}

func (f *wtFakeInnerStore) ListFilesWithStats(_ context.Context) ([]store.FileStats, error) {
	return nil, nil
}

func (f *wtFakeInnerStore) GetChunksForFile(_ context.Context, _ string) ([]store.Chunk, error) {
	return nil, nil
}

func (f *wtFakeInnerStore) GetAllChunks(_ context.Context) ([]store.Chunk, error) {
	return nil, nil
}

func (f *wtFakeInnerStore) LookupByContentHashes(_ context.Context, projectIDs, hashes []string) (map[string][]float32, error) {
	f.batchScopes = append(f.batchScopes, append([]string(nil), projectIDs...))
	f.batchHashes = append(f.batchHashes, append([]string(nil), hashes...))
	out := map[string][]float32{}
	for _, h := range hashes {
		if v, ok := f.batchVectors[h]; ok {
			out[h] = v
		}
	}
	return out, nil
}

// TestWTWorktreeStoreChunkIDAndPaths covers SEE-1801 §SPEC-005: the thin
// worktree store wrapper stores file_path values as <rootSlash>/<rel> and
// rebuilds chunk ids as prefixedPath + strings.TrimPrefix(origID, origPath) so
// re-chunked sub-block suffixes (_1_2, _1_3) stay distinct; every entry-point
// method maps the caller's relative path through the same prefix.
func TestWTWorktreeStoreChunkIDAndPaths(t *testing.T) {
	ctx := context.Background()
	root := filepath.ToSlash(filepath.Clean(t.TempDir()))
	inner := newWTFakeInnerStore()
	wrapper := newWorktreePrefixStore(inner, root, "workspace:Seed")

	err := wrapper.SaveChunks(ctx, []store.Chunk{
		{ID: "x.go_0", FilePath: "x.go", Content: "plain chunk"},
		{ID: "x.go_1_2", FilePath: "x.go", Content: "sub chunk two"},
		{ID: "x.go_1_3", FilePath: "x.go", Content: "sub chunk three"},
		{ID: filepath.Join("sub", "dir", "z.py") + "_0", FilePath: filepath.Join("sub", "dir", "z.py"), Content: "nested"},
	})
	if err != nil {
		t.Fatalf("SaveChunks: %v", err)
	}

	idPlain, ok := inner.chunks[root+"/x.go_0"]
	if !ok {
		t.Fatalf("plain chunk id must be %q, stored ids: %v", root+"/x.go_0", inner.chunks)
	}
	if idPlain.FilePath != root+"/x.go" {
		t.Fatalf("stored file_path = %q, want %q", idPlain.FilePath, root+"/x.go")
	}

	sub2, ok := inner.chunks[root+"/x.go_1_2"]
	if !ok {
		t.Fatalf("re-chunk sub-block _1_2 id missing, stored ids: %v", inner.chunks)
	}
	sub3, ok := inner.chunks[root+"/x.go_1_3"]
	if !ok {
		t.Fatalf("re-chunk sub-block _1_3 id missing (LastIndex would collapse it), stored ids: %v", inner.chunks)
	}
	if sub2.ID == sub3.ID {
		t.Fatalf("sub-block ids must differ after prefixing: %q vs %q", sub2.ID, sub3.ID)
	}
	if !strings.HasSuffix(sub2.ID, "_1_2") || !strings.HasSuffix(sub3.ID, "_1_3") {
		t.Fatalf("full sub-block suffixes must be preserved: %q / %q", sub2.ID, sub3.ID)
	}

	nested, ok := inner.chunks[root+"/sub/dir/z.py_0"]
	if !ok {
		t.Fatalf("nested chunk id missing, stored ids: %v", inner.chunks)
	}
	if nested.FilePath != root+"/sub/dir/z.py" {
		t.Fatalf("nested stored file_path = %q", nested.FilePath)
	}

	// Document path mapping.
	err = wrapper.SaveDocument(ctx, store.Document{Path: "x.go", Hash: "h1", ChunkIDs: []string{"c1"}})
	if err != nil {
		t.Fatalf("SaveDocument: %v", err)
	}
	if _, ok := inner.docs[root+"/x.go"]; !ok {
		t.Fatalf("document must be stored under prefixed path, stored docs: %v", inner.docs)
	}
	doc, err := wrapper.GetDocument(ctx, "x.go")
	if err != nil || doc == nil {
		t.Fatalf("GetDocument(relative) must map to the prefixed row: doc=%v err=%v", doc, err)
	}
	if err := wrapper.DeleteDocument(ctx, "x.go"); err != nil {
		t.Fatalf("DeleteDocument: %v", err)
	}
	if _, ok := inner.docs[root+"/x.go"]; ok {
		t.Fatal("DeleteDocument must remove the prefixed row")
	}
	if err := wrapper.DeleteByFile(ctx, "sub/dir/z.py"); err != nil {
		t.Fatalf("DeleteByFile: %v", err)
	}
	if _, still := inner.chunks[root+"/sub/dir/z.py_0"]; still {
		t.Fatal("DeleteByFile must remove chunks stored under the prefixed path")
	}

	// Batch cache scope: baseline workspace project id plus this worktree's
	// own scope, exactly once per call.
	inner.batchVectors["hash-x"] = []float32{1, 0}
	got, err := wrapper.LookupByContentHashes(ctx, []string{"hash-x", "hash-missing"})
	if err != nil {
		t.Fatalf("LookupByContentHashes: %v", err)
	}
	if len(inner.batchScopes) != 1 {
		t.Fatalf("batch lookup must be delegated once, scopes=%v", inner.batchScopes)
	}
	scope := inner.batchScopes[0]
	if len(scope) != 2 || scope[0] != "workspace:Seed" || scope[1] != root {
		t.Fatalf("batch scope must be [workspace, worktree root], got %v", scope)
	}
	if v, ok := got["hash-x"]; !ok || v[0] != 1 {
		t.Fatalf("cached hash must be returned: %v", got)
	}
	if _, ok := got["hash-missing"]; ok {
		t.Fatal("missing hash must not be returned")
	}
}

// TestWTWorktreeStoreListDocumentsFiltersReady covers SEE-1801 §SPEC-005/006:
// ListDocuments exposes only this worktree's rows relative to the root, with
// the __wt_ready__ gate marker stripped so the indexer's diff-set can never
// treat the marker as a deleted file.
func TestWTWorktreeStoreListDocumentsFiltersReady(t *testing.T) {
	root := filepath.ToSlash(filepath.Clean(t.TempDir()))
	inner := newWTFakeInnerStore()
	inner.listDocs = []string{
		root + "/a.go",
		root + "/__wt_ready__",
		root + "/sub/b.go",
		"Seed/other/c.go",
		root + "-sibling/d.go",
	}
	wrapper := newWorktreePrefixStore(inner, root, "workspace:Seed")

	docs, err := wrapper.ListDocuments(context.Background())
	if err != nil {
		t.Fatalf("ListDocuments: %v", err)
	}

	want := []string{filepath.FromSlash("a.go"), filepath.FromSlash("sub/b.go")}
	if len(docs) != len(want) {
		t.Fatalf("ListDocuments = %v, want %v", docs, want)
	}
	for _, w := range want {
		found := false
		for _, d := range docs {
			if d == w {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected %q in %v", w, docs)
		}
	}
	for _, d := range docs {
		if strings.Contains(filepath.ToSlash(d), wtReadyMarkerRel) {
			t.Fatalf("ready marker must never be exposed to the indexer: %v", docs)
		}
	}
}
