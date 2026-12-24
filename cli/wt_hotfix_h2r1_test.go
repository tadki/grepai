package cli

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

// wtCountingStore wraps a real worktree store and counts the calls the
// reconcile engine makes — chiefly point document reads, so a regression in
// the batch-summary design shows up as a red assertion (optionally with a
// per-call delay to make the old cost visible in wall time too).
type wtCountingStore struct {
	inner store.VectorStore
	delay time.Duration

	mu         sync.Mutex
	getDoc     int
	deleteFile map[string]int
}

func newWTCountingStore(inner store.VectorStore, delay time.Duration) *wtCountingStore {
	return &wtCountingStore{inner: inner, delay: delay, deleteFile: map[string]int{}}
}

func (c *wtCountingStore) SaveChunks(ctx context.Context, chunks []store.Chunk) error {
	return c.inner.SaveChunks(ctx, chunks)
}

func (c *wtCountingStore) DeleteByFile(ctx context.Context, filePath string) error {
	c.mu.Lock()
	c.deleteFile[filePath]++
	c.mu.Unlock()
	return c.inner.DeleteByFile(ctx, filePath)
}

func (c *wtCountingStore) Search(ctx context.Context, q []float32, limit int, opts store.SearchOptions) ([]store.SearchResult, error) {
	return c.inner.Search(ctx, q, limit, opts)
}

func (c *wtCountingStore) GetDocument(ctx context.Context, filePath string) (*store.Document, error) {
	c.mu.Lock()
	c.getDoc++
	c.mu.Unlock()
	if c.delay > 0 {
		time.Sleep(c.delay)
	}
	return c.inner.GetDocument(ctx, filePath)
}

func (c *wtCountingStore) SaveDocument(ctx context.Context, doc store.Document) error {
	return c.inner.SaveDocument(ctx, doc)
}

func (c *wtCountingStore) DeleteDocument(ctx context.Context, filePath string) error {
	return c.inner.DeleteDocument(ctx, filePath)
}

func (c *wtCountingStore) ListDocuments(ctx context.Context) ([]string, error) {
	return c.inner.ListDocuments(ctx)
}

func (c *wtCountingStore) Load(ctx context.Context) error    { return c.inner.Load(ctx) }
func (c *wtCountingStore) Persist(ctx context.Context) error { return c.inner.Persist(ctx) }
func (c *wtCountingStore) Close() error                      { return c.inner.Close() }

func (c *wtCountingStore) GetStats(ctx context.Context) (*store.IndexStats, error) {
	return c.inner.GetStats(ctx)
}

func (c *wtCountingStore) ListFilesWithStats(ctx context.Context) ([]store.FileStats, error) {
	return c.inner.ListFilesWithStats(ctx)
}

func (c *wtCountingStore) GetChunksForFile(ctx context.Context, filePath string) ([]store.Chunk, error) {
	return c.inner.GetChunksForFile(ctx, filePath)
}

func (c *wtCountingStore) GetAllChunks(ctx context.Context) ([]store.Chunk, error) {
	return c.inner.GetAllChunks(ctx)
}

func (c *wtCountingStore) ListDocumentSummaries(ctx context.Context) (map[string]store.DocumentSummary, error) {
	lister, ok := c.inner.(interface {
		ListDocumentSummaries(context.Context) (map[string]store.DocumentSummary, error)
	})
	if !ok {
		return nil, fmt.Errorf("inner store has no summary capability")
	}
	return lister.ListDocumentSummaries(ctx)
}

func (c *wtCountingStore) counts() (getDoc int, deleteFile map[string]int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cp := make(map[string]int, len(c.deleteFile))
	for k, v := range c.deleteFile {
		cp[k] = v
	}
	return c.getDoc, cp
}

// wtGateEmbedder is an in-process embedder that announces every call on
// entered and blocks until the test sends a token on gate, giving the test
// byte-exact control of the pass's pace without an HTTP stub.
type wtGateEmbedder struct {
	dims    int
	entered chan struct{}
	gate    chan struct{}
}

func newWTGateEmbedder(dims int) *wtGateEmbedder {
	return &wtGateEmbedder{dims: dims, entered: make(chan struct{}, 64), gate: make(chan struct{}, 64)}
}

func (e *wtGateEmbedder) Embed(_ context.Context, _ string) ([]float32, error) {
	select {
	case e.entered <- struct{}{}:
	default:
	}
	<-e.gate
	vec := make([]float32, e.dims)
	vec[0] = 1
	return vec, nil
}

func (e *wtGateEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i := range texts {
		vec, err := e.Embed(ctx, texts[i])
		if err != nil {
			return nil, err
		}
		out[i] = vec
	}
	return out, nil
}

func (e *wtGateEmbedder) Dimensions() int { return e.dims }
func (e *wtGateEmbedder) Close() error    { return nil }

// wtWaitEmbedSignal waits for the gate embedder's next call.
func wtWaitEmbedSignal(t *testing.T, e *wtGateEmbedder) {
	t.Helper()
	select {
	case <-e.entered:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for an embed call")
	}
}

// TestWTSCatchupTerminatesOnZeroChunkFiles covers §SPEC-024: a rescan-mode
// pass over a tree holding empty and whitespace-only files converges (and
// writes the ready marker) instead of re-processing the zero-chunk files
// forever — each of them enters IndexFile at most once in the pass — while a
// file created mid-pass is still picked up.
func TestWTSCatchupTerminatesOnZeroChunkFiles(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-zerochunk-namespace"
	root := filepath.Join(t.TempDir(), "zerochunk")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	wtWriteFile(t, filepath.Join(root, "empty.py"), "")
	wtWriteFile(t, filepath.Join(root, "blank.py"), "   \n\n\t\n")
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	for i := 1; i <= 2; i++ {
		name := "backlog" + string(rune('0'+i)) + ".go"
		wtWriteFile(t, filepath.Join(root, name), "package main\n\nfunc ZeroChunkBacklog"+string(rune('0'+i))+"() int { return "+string(rune('0'+i))+" }\n")
		wtSetMtime(t, filepath.Join(root, name), base.Add(time.Duration(i)*time.Second))
	}
	rootSlash := filepath.ToSlash(filepath.Clean(root))

	st, err := store.NewWorktreePostgresStore(ctx, dsn, rootSlash, dims, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, rootSlash)
		_ = st.Close()
	})
	prefixStore := newWorktreePrefixStore(st, rootSlash, "workspace:Seed")
	counting := newWTCountingStore(prefixStore, 0)

	scanner, chunker := wtTestScannerChunker(t, root)
	emb := newWTGateEmbedder(dims)

	type passOut struct {
		res wtPassResult
		err error
	}
	done := make(chan passOut, 1)
	go func() {
		res, err := runWorktreePass(ctx, counting, root, emb, chunker, scanner, wtPassOptions{rescan: true})
		done <- passOut{res: res, err: err}
	}()

	// While the first backlog file is being embedded, a fresh edit appears;
	// then let that first embed finish.
	wtWaitEmbedSignal(t, emb)
	wtWriteFile(t, filepath.Join(root, "fresh.go"), "package main\n\nfunc ZeroChunkFreshEdit() int { return 9 }\n")
	emb.gate <- struct{}{}

	// Drive the pass: release one embed at a time until it converges.
	var out passOut
	deadline := time.After(30 * time.Second)
	for {
		select {
		case out = <-done:
			goto finished
		case <-emb.entered:
			emb.gate <- struct{}{}
		case <-deadline:
			t.Fatal("the rescan pass never terminated on a tree with zero-chunk files")
		}
	}
finished:
	if out.err != nil {
		t.Fatalf("pass error: %v", out.err)
	}
	if out.res.aborted {
		t.Fatal("the pass must not abort")
	}
	if !out.res.ready {
		t.Fatalf("the pass must converge and write the ready marker: %+v", out.res)
	}

	_, deletes := counting.counts()
	if deletes["empty.py"] != 1 {
		t.Fatalf("the empty file must enter IndexFile at most once in the pass, DeleteByFile calls=%d", deletes["empty.py"])
	}
	if deletes["blank.py"] != 1 {
		t.Fatalf("the whitespace-only file must enter IndexFile at most once in the pass, DeleteByFile calls=%d", deletes["blank.py"])
	}
	for _, name := range []string{"backlog1.go", "backlog2.go", "fresh.go"} {
		if !wtHasDoc(t, ctx, st, rootSlash+"/"+name) {
			t.Fatalf("%s must be indexed by the pass", name)
		}
	}
}

// TestWTSPassStoreRoundTripsBounded covers §SPEC-025: on a converged scope a
// full regular pass makes no per-file point document reads (the summaries are
// loaded once), and a rescan-mode pass that indexes a few files issues point
// reads in proportion to those files — never files×indexed. The counting
// store adds 2ms per point read so the old per-file design would take an
// obvious amount of wall time.
func TestWTSPassStoreRoundTripsBounded(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-roundtrips-namespace"
	const fileCount = 200
	root := filepath.Join(t.TempDir(), "roundtrips")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	for i := 0; i < fileCount; i++ {
		name := "f" + stringsPad(i) + ".go"
		wtWriteFile(t, filepath.Join(root, name), "package main\n\nfunc RoundTrip"+stringsPad(i)+"Body() int { return "+stringsPad(i)+" }\n")
	}
	rootSlash := filepath.ToSlash(filepath.Clean(root))
	st, err := store.NewWorktreePostgresStore(ctx, dsn, rootSlash, dims, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, rootSlash)
		_ = st.Close()
	})
	prefixStore := newWorktreePrefixStore(st, rootSlash, "workspace:Seed")
	scanner, chunker := wtTestScannerChunker(t, root)
	emb := &wtDeterministicEmbedder{dims: dims}

	// Converge the tree once with a direct pass (the setup, not the subject).
	if _, err := runWorktreePass(ctx, prefixStore, root, emb, chunker, scanner, wtPassOptions{}); err != nil {
		t.Fatalf("initial convergence: %v", err)
	}

	// (a) A converged regular pass: point reads must not scale with the tree.
	counting := newWTCountingStore(prefixStore, 2*time.Millisecond)
	start := time.Now()
	if _, err := runWorktreePass(ctx, counting, root, emb, chunker, scanner, wtPassOptions{}); err != nil {
		t.Fatalf("converged pass: %v", err)
	}
	elapsed := time.Since(start)
	getDocA, _ := counting.counts()
	if getDocA > 9 {
		t.Fatalf("a converged pass over %d files must not issue per-file point reads, GetDocument calls=%d", fileCount, getDocA)
	}
	// 200 point reads at 2ms would be 400ms+ of pure delay; the batch design
	// finishes far below that even including the 200-file scan.
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("the converged pass took %s (old per-file reads would dominate)", elapsed)
	}

	// (b) A rescan-mode pass indexing a few files: point reads track the
	// indexed files, not files×indexed.
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	for i := 0; i < 3; i++ {
		name := "new" + stringsPad(i) + ".go"
		wtWriteFile(t, filepath.Join(root, name), "package main\n\nfunc RoundTripNew"+stringsPad(i)+"Body() int { return "+stringsPad(i)+" }\n")
		wtSetMtime(t, filepath.Join(root, name), base.Add(time.Duration(i)*time.Second))
	}
	countingB := newWTCountingStore(prefixStore, 0)
	resB, err := runWorktreePass(ctx, countingB, root, emb, chunker, scanner, wtPassOptions{rescan: true})
	if err != nil {
		t.Fatalf("rescan pass: %v", err)
	}
	if !resB.ready || resB.indexed != 3 {
		t.Fatalf("the rescan pass must index the 3 new files and converge: %+v", resB)
	}
	getDocB, _ := countingB.counts()
	if getDocB > 9 {
		t.Fatalf("the rescan pass must not issue point reads proportional to files×indexed, GetDocument calls=%d", getDocB)
	}
}

// stringsPad renders a small int as a zero-padded decimal.
func stringsPad(i int) string { return fmt.Sprintf("%03d", i) }

// TestWTSRegularPassFreshEditIndexedWhileBacklogQueued covers §SPEC-026: with
// both old backlog and one fresh edit present, the regular slot inline-indexes
// exactly the fresh edit and hands all backlog to the catch-up.
func TestWTSRegularPassFreshEditIndexedWhileBacklogQueued(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	stub := newWTTokenEmbedStub(t)
	fx := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fx.ws.Embedder.CacheNamespace()

	// Zero-diff seed so the seed catch-up has no work and the watermark is
	// established at seed time.
	wtWriteFile(t, filepath.Join(fx.root, "b.go"), wtFastContentBOld)
	base := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	wtSetMtime(t, filepath.Join(fx.root, "b.go"), base)

	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("seed reconcile: %v", err)
	}
	wtWaitCatchup(t, runner)

	st, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer st.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, fx.rootSlash)
	})

	for i := 1; i <= 3; i++ {
		name := "oldbacklog" + string(rune('0'+i)) + ".go"
		wtWriteFile(t, filepath.Join(fx.root, name), "package main\n\nfunc OldBacklog"+string(rune('0'+i))+"() int { return "+string(rune('0'+i))+" }\n")
		wtSetMtime(t, filepath.Join(fx.root, name), base.Add(time.Duration(i)*time.Second))
	}
	wtWriteFile(t, filepath.Join(fx.root, "fresh.go"), "package main\n\nfunc FreshWhileBacklogQueued() int { return 7 }\n")
	wtSetMtime(t, filepath.Join(fx.root, "fresh.go"), time.Now())

	stub.release <- struct{}{} // the single fresh edit's inline embed
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("regular reconcile: %v", err)
	}

	if !wtHasDoc(t, ctx, st, fx.rootSlash+"/fresh.go") {
		t.Fatal("the fresh edit must be inline-indexed by the regular slot")
	}
	for i := 1; i <= 3; i++ {
		name := "oldbacklog" + string(rune('0'+i)) + ".go"
		if wtHasDoc(t, ctx, st, fx.rootSlash+"/"+name) {
			t.Fatalf("old backlog (%s) must be left to the catch-up, not inlined", name)
		}
	}

	stub.release <- struct{}{}
	stub.release <- struct{}{}
	stub.release <- struct{}{}
	wtWaitCatchup(t, runner)
	for i := 1; i <= 3; i++ {
		name := "oldbacklog" + string(rune('0'+i)) + ".go"
		if !wtHasDoc(t, ctx, st, fx.rootSlash+"/"+name) {
			t.Fatalf("%s must be converged by the catch-up", name)
		}
	}
}
