package cli

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
)

// Cross-pass convergence regression tests (§SPEC-024 only guaranteed termination
// inside a single pass). These reproduce the production loop observed on
// watch-worktrees: a regular reconcile hands N zero-chunk files to catch-up,
// catch-up reports indexed=N and converged, and the next reconcile finds the
// very same N files again.

type wtCrossPassFixture struct {
	inner     *store.WorktreePostgresStore
	prefix    *worktreePrefixStore
	counting  *wtCountingStore
	root      string
	rootSlash string
	scanner   *indexer.Scanner
	chunker   *indexer.Chunker
	emb       *wtDeterministicEmbedder
	// zeroChunk stands in for the runner's per-scope memory: every pass of
	// the fixture shares it, exactly as reconcile and catch-up do in
	// production (wtIndexRunner.zeroChunkFor).
	zeroChunk map[string]string
}

func newWTCrossPassFixture(t *testing.T, ns string) *wtCrossPassFixture {
	t.Helper()
	dsn := wtTestDSN(t)
	ctx := context.Background()
	const dims = 3
	root := filepath.Join(t.TempDir(), "wt")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatalf("mkdir root: %v", err)
	}
	rootSlash := filepath.ToSlash(filepath.Clean(root))
	inner, err := store.NewWorktreePostgresStore(ctx, dsn, rootSlash, dims, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = inner.DeleteProjectData(cctx, rootSlash)
		_ = inner.Close()
	})
	prefix := newWorktreePrefixStore(inner, rootSlash, "workspace:Seed")
	scanner, chunker := wtTestScannerChunker(t, root)
	return &wtCrossPassFixture{
		inner:     inner,
		prefix:    prefix,
		counting:  newWTCountingStore(prefix, 0),
		root:      root,
		rootSlash: rootSlash,
		scanner:   scanner,
		chunker:   chunker,
		emb:       &wtDeterministicEmbedder{dims: dims},
		zeroChunk: map[string]string{},
	}
}

func (fx *wtCrossPassFixture) writeAt(t *testing.T, rel, content string, mtime time.Time) {
	t.Helper()
	p := filepath.Join(fx.root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
		t.Fatalf("mkdir %s: %v", rel, err)
	}
	wtWriteFile(t, p, content)
	if !mtime.IsZero() {
		wtSetMtime(t, p, mtime)
	}
}

func (fx *wtCrossPassFixture) pass(t *testing.T, opts wtPassOptions) wtPassResult {
	t.Helper()
	if opts.zeroChunk == nil {
		opts.zeroChunk = fx.zeroChunk
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := runWorktreePass(ctx, fx.counting, fx.root, fx.emb, fx.chunker, fx.scanner, opts)
	if err != nil {
		t.Fatalf("runWorktreePass: %v", err)
	}
	return res
}

func (fx *wtCrossPassFixture) deleteCalls() int {
	_, m := fx.counting.counts()
	total := 0
	for _, v := range m {
		total += v
	}
	return total
}

func (fx *wtCrossPassFixture) chunkVersion(t *testing.T) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entry, err := fx.inner.Registry().Get(ctx, fx.rootSlash)
	if err != nil {
		t.Fatalf("registry Get: %v", err)
	}
	if entry == nil {
		return 0
	}
	return entry.ChunkVersion
}

func (fx *wtCrossPassFixture) doc(t *testing.T, rel string) *store.Document {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	doc, err := fx.prefix.GetDocument(ctx, rel)
	if err != nil {
		t.Fatalf("GetDocument %s: %v", rel, err)
	}
	return doc
}

func (fx *wtCrossPassFixture) chunkCount(t *testing.T, rel string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	chunks, err := fx.prefix.GetChunksForFile(ctx, rel)
	if err != nil {
		t.Fatalf("GetChunksForFile %s: %v", rel, err)
	}
	return len(chunks)
}

func TestWTZeroChunkFilesConvergeAcrossPasses(t *testing.T) {
	fx := newWTCrossPassFixture(t, "wt-p3-crosspass-ns")
	old := time.Now().Add(-time.Hour).Truncate(time.Second)

	fx.writeAt(t, "pkg/__init__.py", "", old)
	fx.writeAt(t, "tests/__init__.py", "", old)
	fx.writeAt(t, "tests/unit/__init__.py", "", old)
	fx.writeAt(t, "src/keep.py", "def keep_me():\n    return 'p3-keep-token'\n", old)

	freshSince := time.Now()
	first := fx.pass(t, wtPassOptions{freshSince: freshSince})
	if first.remaining == 0 {
		t.Fatalf("precondition: backlog files should be left to catch-up on the first pass, got remaining=0")
	}
	catchup1 := fx.pass(t, wtPassOptions{rescan: true})
	if !catchup1.ready {
		t.Fatalf("precondition: catch-up should converge and write ready, got %+v", catchup1)
	}
	verAfterCatchup := fx.chunkVersion(t)
	delsAfterCatchup := fx.deleteCalls()

	second := fx.pass(t, wtPassOptions{freshSince: freshSince})
	if second.remaining != 0 || second.indexed != 0 {
		t.Errorf("second regular reconcile still schedules the same files (infinite hand-off loop): remaining=%d indexed=%d, want 0/0", second.remaining, second.indexed)
	}

	catchup2 := fx.pass(t, wtPassOptions{rescan: true})
	if catchup2.indexed != 0 {
		t.Errorf("next catch-up re-indexes zero-chunk files that never landed: indexed=%d, want 0", catchup2.indexed)
	}
	if got := fx.chunkVersion(t); got != verAfterCatchup {
		t.Errorf("chunk_version advanced with zero-chunk churn: before=%d after=%d (each churn bumps the lexical sync digest)", verAfterCatchup, got)
	}
	if got := fx.deleteCalls(); got != delsAfterCatchup {
		t.Errorf("DeleteByFile calls kept growing across passes: before=%d after=%d", delsAfterCatchup, got)
	}
}

func TestWTFileTruncatedToEmptyIsPurgedAndStaysConverged(t *testing.T) {
	fx := newWTCrossPassFixture(t, "wt-p3-truncate-ns")
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	rel := "pkg/gone_empty.py"

	fx.writeAt(t, rel, "def filled_before_empty():\n    return 'non-empty body'\n", base)
	fx.pass(t, wtPassOptions{})
	if fx.doc(t, rel) == nil || fx.chunkCount(t, rel) == 0 {
		t.Fatalf("precondition: file must be indexed before truncation")
	}

	emptyHash := wtSHA256(t, "")
	fx.writeAt(t, rel, "", base.Add(time.Minute))
	fx.pass(t, wtPassOptions{rescan: true})
	if got := fx.chunkCount(t, rel); got != 0 {
		t.Errorf("empty file must not leave chunks behind, got %d chunks", got)
	}
	if docAfterEmpty := fx.doc(t, rel); docAfterEmpty != nil && (docAfterEmpty.Hash != emptyHash || len(docAfterEmpty.ChunkIDs) != 0) {
		t.Errorf("document state for an empty file must be absent or an empty-hash zero-chunk record, never a stale non-empty row: doc=%+v", docAfterEmpty)
	}

	ver := fx.chunkVersion(t)
	dels := fx.deleteCalls()
	freshSince := time.Now()
	again := fx.pass(t, wtPassOptions{freshSince: freshSince})
	if again.remaining != 0 || again.indexed != 0 {
		t.Errorf("emptied file keeps being handed to catch-up: remaining=%d indexed=%d", again.remaining, again.indexed)
	}
	if got := fx.chunkVersion(t); got != ver {
		t.Errorf("chunk_version changed after convergence: before=%d after=%d", ver, got)
	}
	if got := fx.deleteCalls(); got != dels {
		t.Errorf("DeleteByFile kept being called for the empty file: before=%d after=%d", dels, got)
	}

	// (i) A 0-byte file that later gains content must be indexed normally.
	content := "def filled_again():\n    return 'filled-again-marker'\n"
	fx.writeAt(t, rel, content, time.Now().Add(time.Minute))
	fx.pass(t, wtPassOptions{freshSince: time.Now()})
	doc := fx.doc(t, rel)
	if doc == nil || doc.Hash != wtSHA256(t, content) || fx.chunkCount(t, rel) == 0 {
		t.Fatalf("a formerly empty file that now has content must be indexed: doc=%v chunks=%d", doc, fx.chunkCount(t, rel))
	}
}

func TestWTNonEmptyZeroChunkCandidateDoesNotLoopForever(t *testing.T) {
	// A non-empty file whose content the chunker turns into 0 chunks (whitespace
	// only) exercises the same path as production's zero-chunk files.
	fx := newWTCrossPassFixture(t, "wt-p3-whitespace-ns")
	old := time.Now().Add(-time.Hour).Truncate(time.Second)
	rel := "pkg/spaces.py"
	fx.writeAt(t, rel, "   \n\n\t   \n", old)

	fx.pass(t, wtPassOptions{rescan: true})
	ver := fx.chunkVersion(t)
	fx.pass(t, wtPassOptions{freshSince: time.Now()})
	next := fx.pass(t, wtPassOptions{rescan: true})
	if next.indexed != 0 {
		t.Errorf("whitespace-only file is reprocessed on every pass: indexed=%d", next.indexed)
	}
	if got := fx.chunkVersion(t); got != ver {
		t.Errorf("chunk_version moved for unchanged whitespace-only file: before=%d after=%d", ver, got)
	}

	// Once real content is added it must be indexed.
	content := "def real_symbol_now():\n    return 42\n"
	fx.writeAt(t, rel, content, time.Now().Add(time.Minute))
	fx.pass(t, wtPassOptions{freshSince: time.Now()})
	if fx.doc(t, rel) == nil || fx.chunkCount(t, rel) == 0 {
		t.Errorf("whitespace file with real content must be indexed")
	}
}

func TestWTOversizeShrinkDeleteAndModifyGuards(t *testing.T) {
	fx := newWTCrossPassFixture(t, "wt-p3-guards-ns")
	old := time.Now().Add(-time.Hour).Truncate(time.Second)
	bigRel := "data/big.json"
	fx.writeAt(t, bigRel, `{"k":"`+strings.Repeat("x", 1100*1024)+`"}`, old)
	fx.writeAt(t, "src/normal.py", "def normal_one():\n    return 1\n", old)

	fx.pass(t, wtPassOptions{})
	if fx.doc(t, bigRel) != nil {
		t.Fatalf("oversize file (>1MB) must be excluded by the scanner")
	}
	ver := fx.chunkVersion(t)
	for i := 0; i < 2; i++ {
		r := fx.pass(t, wtPassOptions{freshSince: time.Now()})
		if r.remaining != 0 {
			t.Fatalf("oversize file must not be a candidate: remaining=%d", r.remaining)
		}
	}
	if got := fx.chunkVersion(t); got != ver {
		t.Errorf("chunk_version moved for untouched tree: before=%d after=%d", ver, got)
	}

	// (ii) Oversize file shrinking below the limit must be indexed.
	shrunk := `{"k":"now-small-and-indexable"}`
	fx.writeAt(t, bigRel, shrunk, time.Now().Add(time.Minute))
	fx.pass(t, wtPassOptions{freshSince: time.Now()})
	if doc := fx.doc(t, bigRel); doc == nil || doc.Hash != wtSHA256(t, shrunk) || fx.chunkCount(t, bigRel) == 0 {
		t.Errorf("file shrunk below maxFileSize must be indexed: doc=%v", doc)
	}

	// (iv) Modifying a normal file updates its index entry.
	mod := "def normal_one():\n    return 999\n"
	fx.writeAt(t, "src/normal.py", mod, time.Now().Add(2*time.Minute))
	fx.pass(t, wtPassOptions{freshSince: time.Now()})
	if doc := fx.doc(t, "src/normal.py"); doc == nil || doc.Hash != wtSHA256(t, mod) {
		t.Errorf("modified file must be reindexed with its new hash: doc=%v", doc)
	}

	// (iii) Deleting a file removes its chunks and document and does not loop.
	if err := os.Remove(filepath.Join(fx.root, "src", "normal.py")); err != nil {
		t.Fatalf("remove: %v", err)
	}
	del := fx.pass(t, wtPassOptions{freshSince: time.Now()})
	if del.deleted == 0 {
		t.Errorf("deletion pass must report removed file, got %+v", del)
	}
	if fx.doc(t, "src/normal.py") != nil || fx.chunkCount(t, "src/normal.py") != 0 {
		t.Errorf("deleted file must have no document and no chunks")
	}
	after := fx.pass(t, wtPassOptions{freshSince: time.Now()})
	if after.remaining != 0 || after.indexed != 0 {
		t.Errorf("post-delete pass must be idle: %+v", after)
	}
}

// ---- Additional constraint tests for the cross-pass zero-chunk memory ----

type wtFailOnceEmbedder struct {
	inner *wtDeterministicEmbedder
	mu    sync.Mutex
	fails int
	calls int
}

func (e *wtFailOnceEmbedder) failIfNeeded() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	if e.fails > 0 {
		e.fails--
		return errors.New("injected embed failure")
	}
	return nil
}

func (e *wtFailOnceEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	if err := e.failIfNeeded(); err != nil {
		return nil, err
	}
	return e.inner.Embed(ctx, text)
}

func (e *wtFailOnceEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if err := e.failIfNeeded(); err != nil {
		return nil, err
	}
	return e.inner.EmbedBatch(ctx, texts)
}

func (e *wtFailOnceEmbedder) Dimensions() int { return e.inner.Dimensions() }
func (e *wtFailOnceEmbedder) Close() error    { return nil }

func (e *wtFailOnceEmbedder) stats() (calls int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

// wtDeleteDocFailStore injects failures on DeleteDocument while delegating everything else.
type wtDeleteDocFailStore struct {
	store.VectorStore
	mu      sync.Mutex
	failDoc map[string]error
}

func (s *wtDeleteDocFailStore) DeleteDocument(ctx context.Context, path string) error {
	s.mu.Lock()
	err, ok := s.failDoc[filepath.Base(path)]
	s.mu.Unlock()
	if ok && err != nil {
		return err
	}
	return s.VectorStore.DeleteDocument(ctx, path)
}

func (s *wtDeleteDocFailStore) ListDocumentSummaries(ctx context.Context) (map[string]store.DocumentSummary, error) {
	lister, ok := s.VectorStore.(interface {
		ListDocumentSummaries(context.Context) (map[string]store.DocumentSummary, error)
	})
	if !ok {
		return nil, errors.New("inner store has no summary capability")
	}
	return lister.ListDocumentSummaries(ctx)
}

func TestWTZeroChunkIndexFailureNotRemembered(t *testing.T) {
	fx := newWTCrossPassFixture(t, "wt-p3-fail-ns")
	rel := "src/flaky.py"
	content := "def flaky_func():\n    return 'must-eventually-index'\n"
	fx.writeAt(t, rel, content, time.Now())

	emb := &wtFailOnceEmbedder{inner: fx.emb, fails: 1}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if _, err := runWorktreePass(ctx, fx.counting, fx.root, emb, fx.chunker, fx.scanner, wtPassOptions{zeroChunk: fx.zeroChunk}); err != nil {
		t.Fatalf("pass1 runWorktreePass: %v", err)
	}
	if fx.doc(t, rel) != nil {
		t.Fatalf("precondition: a failed index must not create a document")
	}

	second, err := runWorktreePass(ctx, fx.counting, fx.root, emb, fx.chunker, fx.scanner, wtPassOptions{zeroChunk: fx.zeroChunk})
	if err != nil {
		t.Fatalf("pass2 runWorktreePass: %v", err)
	}
	if fx.doc(t, rel) == nil || fx.chunkCount(t, rel) == 0 {
		t.Fatalf("file must be retried after a transient embed failure (never recorded as zero-chunk): pass2=%+v embedCalls=%d", second, emb.stats())
	}
	if second.indexed == 0 {
		t.Errorf("pass2 must index the retried file, got indexed=%d", second.indexed)
	}
}

func TestWTZeroChunkGhostDocumentCleanupFailureAbortsPass(t *testing.T) {
	// Both pass shapes must propagate the failure: the rescan catch-up and
	// the bounded regular pass call finishIndexFile from different sites.
	for _, tc := range []struct {
		name string
		opts wtPassOptions
	}{
		{name: "rescan_catchup", opts: wtPassOptions{rescan: true}},
		{name: "bounded_regular", opts: wtPassOptions{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newWTCrossPassFixture(t, "wt-p3-deldocfail-"+tc.name)
			rel := "pkg/to_clear.py"
			fx.writeAt(t, rel, "def has_old_chunks():\n    return 'old'\n", time.Now())
			fx.pass(t, wtPassOptions{})
			if fx.doc(t, rel) == nil {
				t.Fatalf("precondition: document must exist before truncation")
			}
			fx.writeAt(t, rel, "", time.Now().Add(time.Minute))

			readyBefore := fx.doc(t, wtReadyMarkerRel)
			if readyBefore == nil {
				t.Fatalf("precondition: the converged scope must carry a ready marker")
			}
			wrapped := &wtDeleteDocFailStore{
				VectorStore: fx.counting,
				failDoc:     map[string]error{filepath.Base(rel): errors.New("injected DeleteDocument failure")},
			}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			opts := tc.opts
			opts.zeroChunk = fx.zeroChunk
			res, err := runWorktreePass(ctx, wrapped, fx.root, fx.emb, fx.chunker, fx.scanner, opts)
			if err == nil {
				t.Fatalf("pass must return the DeleteDocument error instead of reporting success")
			}
			if res.ready {
				t.Errorf("ready marker must not be reported when pass errored: %+v", res)
			}
			if after := fx.doc(t, wtReadyMarkerRel); after == nil || !after.ModTime.Equal(readyBefore.ModTime) {
				t.Errorf("a failed pass must not touch the ready marker: before=%v after=%v", readyBefore.ModTime, after)
			}
			if d := fx.doc(t, rel); d == nil {
				t.Errorf("the stale document must be kept when its cleanup fails, so a later pass retries")
			}

			// Without the injected failure the next pass completes the cleanup
			// and the scope converges.
			if done := fx.pass(t, wtPassOptions{rescan: true}); !done.ready || done.aborted {
				t.Errorf("cleanup pass should converge and write ready: %+v", done)
			}
			if d := fx.doc(t, rel); d != nil {
				t.Errorf("stale document must be gone once the cleanup succeeds, got %+v", d)
			}
			again := fx.pass(t, wtPassOptions{rescan: true})
			if again.indexed != 0 || fx.chunkCount(t, rel) != 0 {
				t.Errorf("scope must stay converged after the cleanup: %+v", again)
			}
		})
	}
}

func TestWTZeroChunkMemoryTracksContentHashAndDeletion(t *testing.T) {
	fx := newWTCrossPassFixture(t, "wt-p3-hash-ns")
	rel := "pkg/blank.py"
	fx.writeAt(t, rel, "", time.Now().Add(time.Minute))
	fx.pass(t, wtPassOptions{})
	if got := fx.zeroChunk[rel]; got != wtSHA256(t, "") {
		t.Fatalf("empty content must be remembered by its hash, got %q", got)
	}

	// Different blank content (still zero chunks) is looked at exactly once more.
	fx.writeAt(t, rel, "  \n\t\n", time.Now().Add(2*time.Minute))
	fx.pass(t, wtPassOptions{})
	if got := fx.zeroChunk[rel]; got != wtSHA256(t, "  \n\t\n") {
		t.Fatalf("memory must follow the new content hash, got %q", got)
	}
	ver := fx.chunkVersion(t)
	third := fx.pass(t, wtPassOptions{})
	if third.indexed != 0 || fx.chunkVersion(t) != ver {
		t.Errorf("unchanged blank content must not be reprocessed: %+v", third)
	}

	// Real content clears the memory entry and gets indexed.
	content := "def now_real():\n    return 'p3-real'\n"
	fx.writeAt(t, rel, content, time.Now().Add(3*time.Minute))
	fx.pass(t, wtPassOptions{})
	if _, kept := fx.zeroChunk[rel]; kept {
		t.Errorf("indexed content must clear the zero-chunk memory entry")
	}
	if d := fx.doc(t, rel); d == nil || d.Hash != wtSHA256(t, content) || fx.chunkCount(t, rel) == 0 {
		t.Errorf("real content must be indexed: doc=%+v", d)
	}

	// Truncate again so the memory is repopulated, then delete the file: the
	// memory entry must go with it.
	fx.writeAt(t, rel, "", time.Now().Add(4*time.Minute))
	fx.pass(t, wtPassOptions{})
	if _, kept := fx.zeroChunk[rel]; !kept {
		t.Fatalf("precondition: truncated file must be remembered again")
	}
	if err := os.Remove(filepath.Join(fx.root, filepath.FromSlash(rel))); err != nil {
		t.Fatalf("remove: %v", err)
	}
	removed := fx.pass(t, wtPassOptions{})
	if removed.indexed != 0 || removed.remaining != 0 {
		t.Errorf("a removed zero-chunk file must not cause index work: %+v", removed)
	}
	if _, kept := fx.zeroChunk[rel]; kept {
		t.Errorf("deleting a file must drop its zero-chunk memory entry")
	}
	if fx.doc(t, rel) != nil {
		t.Errorf("deleted file must not keep a document")
	}
}

func TestWTZeroChunkRunnerMemoryLifecycle(t *testing.T) {
	r := &wtIndexRunner{}
	rootA := "/tmp/p3-scope-a"
	rootB := "/tmp/p3-scope-b"

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			root := rootA
			if g%2 == 1 {
				root = rootB
			}
			for i := 0; i < 50; i++ {
				m := r.zeroChunkFor(root)
				if m == nil {
					continue
				}
				_ = m
			}
		}(g)
	}
	wg.Wait()

	ma := r.zeroChunkFor(rootA)
	ma["pkg/empty.py"] = "hash-1"
	if got := r.zeroChunkFor(rootA); got["pkg/empty.py"] != "hash-1" {
		t.Fatalf("zeroChunkFor must return the same per-scope memory across calls, got %v", got)
	}
	if other := r.zeroChunkFor(rootB); len(other) != 0 {
		t.Fatalf("scopes must not share zero-chunk memory: rootB=%v", other)
	}

	r.forgetScope(rootA)
	if got := r.zeroChunkFor(rootA); len(got) != 0 {
		t.Fatalf("forgetScope must drop scope memory, got %v", got)
	}
	if got := r.zeroChunkFor(rootB); len(got) != 0 {
		_ = got
	}

	// Concurrent lookups and forgetScope calls must be race-free.
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			root := rootA
			if g%2 == 1 {
				root = rootB
			}
			for i := 0; i < 100; i++ {
				if i%7 == 0 {
					r.forgetScope(root)
					continue
				}
				r.zeroChunkFor(root)
			}
		}(g)
	}
	wg.Wait()
}

// wtSyncLogBuf is a race-safe log sink for asserting on pass logs.
type wtSyncLogBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *wtSyncLogBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *wtSyncLogBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *wtSyncLogBuf) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func TestWTReconcileRunnerStopsHandingOffZeroChunkFiles(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	stub := newWTOllamaStub(t, 3)
	fx := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)

	// Two zero-byte files plus a stale backlog file that forces the first
	// catch-up to run.
	if err := os.MkdirAll(filepath.Join(fx.root, "pkg"), 0o750); err != nil {
		t.Fatalf("mkdir pkg: %v", err)
	}
	wtWriteFile(t, filepath.Join(fx.root, "empty_one.py"), "")
	wtWriteFile(t, filepath.Join(fx.root, "pkg", "empty_two.py"), "")
	oldMtime := time.Now().Add(-time.Hour).Truncate(time.Second)
	for _, name := range []string{"empty_one.py", filepath.Join("pkg", "empty_two.py"), "b.go"} {
		p := filepath.Join(fx.root, name)
		if err := os.Chtimes(p, oldMtime, oldMtime); err != nil {
			t.Fatalf("chtimes %s: %v", p, err)
		}
	}

	r := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}

	sink := &wtSyncLogBuf{}
	origWriter := log.Writer()
	log.SetOutput(sink)
	defer log.SetOutput(origWriter)

	// First reconcile: seed-fast-ready queues one catch-up.
	if err := r.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	wtWaitCatchup(t, r)

	// Two consecutive reconciles afterwards must neither hand off nor churn.
	for round := 0; round < 2; round++ {
		sink.Reset()
		verBefore := func() int64 {
			st, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, 3, fx.ws.Embedder.CacheNamespace())
			if err != nil {
				t.Fatalf("store: %v", err)
			}
			defer st.Close()
			e, err := st.Registry().Get(ctx, fx.rootSlash)
			if err != nil || e == nil {
				t.Fatalf("registry entry missing: %v", err)
			}
			return e.ChunkVersion
		}
		vBefore := verBefore()
		if err := r.reconcile(ctx, fx.rootSlash); err != nil {
			t.Fatalf("reconcile round %d: %v", round, err)
		}
		vAfter := verBefore()
		out := sink.String()
		var ours []string
		for _, ln := range strings.Split(out, "\n") {
			if strings.Contains(ln, fx.rootSlash) {
				ours = append(ours, ln)
			}
		}
		for _, ln := range ours {
			if strings.Contains(ln, "handed") {
				t.Errorf("round %d still hands files to catch-up: %s", round, ln)
			}
		}
		if vAfter != vBefore {
			t.Errorf("round %d advanced chunk_version with zero new chunks: before=%d after=%d", round, vBefore, vAfter)
		}
		t.Logf("round %d registry logs: %s", round, strings.Join(ours, " | "))
	}
}
