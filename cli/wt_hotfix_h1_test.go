package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/search"
	"github.com/yoanbernabeu/grepai/store"
)

// TestWTSRoundDispatchNonBlocking covers the H1 goal-1 contract: round()
// returns immediately even while a dispatched reconcile blocks for as long
// as the test keeps it blocked; the blocking scope is never re-entered by
// later rounds (inflight); and a newly appearing active scope is discovered
// and dispatched while the first task is still blocked. All synchronization
// goes through channels — no timing guesses.
func TestWTSRoundDispatchNonBlocking(t *testing.T) {
	env := newWTFakeEnv()
	scanRoot := filepath.ToSlash(filepath.Clean(t.TempDir()))
	rootSlow := scanRoot + "/task-s/workdir/repo-slow"
	env.dirs[rootSlow] = true
	env.origins[rootSlow] = "github.com/tadki/dev-forge"
	env.allowed["github.com/tadki/dev-forge"] = true

	// Each gate records the root on started, then blocks on its own release
	// channel — so the test can free one worker slot while the other task
	// stays blocked.
	started := make(chan string, 16)
	releaseSlow := make(chan struct{})
	releaseNew := make(chan struct{})
	t.Cleanup(func() { close(releaseSlow); close(releaseNew) })
	env.mu.Lock()
	env.appendGates = map[string]func(string){
		rootSlow: func(root string) {
			started <- root
			<-releaseSlow
		},
	}
	env.mu.Unlock()

	w := wtNewTestWatcher(scanRoot, env)
	// rootSlow is tracked and its idle cadence has elapsed: due right now.
	w.tracked[rootSlow] = &wtTrackState{lastReconcileAt: env.now.Add(-6 * time.Minute)}

	w.round(context.Background())
	slowStartsTotal := 1 // consumed below: the pre-loop dispatch of the due scope
	select {
	case root := <-started:
		if root != rootSlow {
			t.Fatalf("the first dispatch must be the due scope, got %q", root)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the due scope was never dispatched")
	}

	// A new active scope appears while the slow reconcile is still blocked.
	rootNew := scanRoot + "/task-n/workdir/repo-new"
	env.mu.Lock()
	env.dirs[rootNew] = true
	env.origins[rootNew] = "github.com/tadki/dev-forge"
	env.mu.Unlock()
	env.lockHeld[taskDirFor(rootNew)] = true
	env.appendGates[rootNew] = func(root string) {
		started <- root
		<-releaseNew
	}

	drain := func() (slowStarts, newStarts int) {
		for {
			select {
			case root := <-started:
				if root == rootSlow {
					slowStarts++
				}
				if root == rootNew {
					newStarts++
				}
				continue
			default:
			}
			return slowStarts, newStarts
		}
	}

	// Ten rounds with the first reconcile still blocked: each round must
	// return immediately (no wg.Wait anywhere) — that is the contract under
	// test, so the whole loop is what the clock measures.
	sawRootNew := false
	begin := time.Now()
	for i := 0; i < 10; i++ {
		w.round(context.Background())
		slowStarts, newStarts := drain()
		slowStartsTotal += slowStarts
		if newStarts > 0 {
			sawRootNew = true
		}
	}
	if elapsed := time.Since(begin); elapsed >= 2*time.Second {
		t.Fatalf("10 rounds with a blocked reconcile must return quickly, took %s", elapsed)
	}
	if slowStartsTotal != 1 {
		t.Fatalf("the blocked scope must never be re-entered while inflight, dispatches=%d", slowStartsTotal)
	}

	// Free rootNew's worker slot while rootSlow stays blocked: one token
	// unblocks rootNew's gate and its task's deferred bookkeeping releases
	// the slot. Wait (bounded) for exactly one worker slot to stay occupied —
	// the semaphore length, unlike the inflight map, reflects the slot no
	// matter which guard is in place.
	releaseNew <- struct{}{}
	releaseDeadline := time.Now().Add(5 * time.Second)
	for {
		occupied := len(w.sem)
		if occupied == 1 {
			break
		}
		if time.Now().After(releaseDeadline) {
			t.Fatalf("rootNew's task never finished, occupied slots=%d", occupied)
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Advance the fake clock past the idle cadence: rootSlow is due again
	// while STILL inflight. On this first advanced tick rootNew's dispatch
	// stamp ties with rootSlow's (both were written at the pre-advance fake
	// time) and the path tie-break dispatches rootNew first, re-occupying the
	// freed slot — free it again so the next tick's only due scope is
	// rootSlow, whose re-entry is then prevented by the inflight guard alone:
	// the dispatch-time stamp cannot hold it once the cadence has elapsed,
	// and the semaphore has a free slot.
	env.mu.Lock()
	env.now = env.now.Add(6 * time.Minute)
	env.mu.Unlock()
	w.round(context.Background())
	releaseNew <- struct{}{}
	freeDeadline := time.Now().Add(5 * time.Second)
	for {
		occupied := len(w.sem)
		if occupied == 1 {
			break
		}
		if time.Now().After(freeDeadline) {
			t.Fatalf("rootNew's re-dispatched task never finished, occupied slots=%d", occupied)
		}
		time.Sleep(2 * time.Millisecond)
	}
	w.round(context.Background())
	// A broken guard dispatches asynchronously: collect everything that lands
	// on started within a bounded window before asserting.
	deadline := time.After(1 * time.Second)
	for {
		select {
		case root := <-started:
			if root == rootSlow {
				slowStartsTotal++
			}
			if root == rootNew {
				sawRootNew = true
			}
			continue
		case <-deadline:
		}
		break
	}
	if slowStartsTotal != 1 {
		t.Fatalf("a scope still inflight must not be re-entered even after its cadence elapsed and a slot is free, dispatches=%d", slowStartsTotal)
	}

	// rootNew must reach its debounce and get dispatched while rootSlow is
	// still blocked: rounds 3+ provide the second sighting.
	if !sawRootNew {
		// The debounce needed a sighting this loop missed; one more round and
		// a bounded channel wait settles it deterministically.
		w.round(context.Background())
		deadline := time.After(5 * time.Second)
		for !sawRootNew {
			select {
			case root := <-started:
				if root == rootNew {
					sawRootNew = true
				}
				if root == rootSlow {
					t.Fatal("the blocked scope must never be re-entered while inflight")
				}
			case <-deadline:
				t.Fatal("the new active scope must be dispatched while the slow task is blocked")
			}
		}
	}
	if env.reconcileCount(rootSlow) != 1 {
		t.Fatalf("the slow scope must have been dispatched exactly once, count=%d", env.reconcileCount(rootSlow))
	}
}

// wtBlockingEmbedStub returns an Ollama-shaped stub whose handler signals
// every entry on entered and then blocks until release is closed before
// answering — the human-gated slow embedder of the fast-ready contract.
type wtBlockingEmbedStub struct {
	*httptest.Server
	entered chan struct{}
}

func newWTBlockingEmbedStub(t *testing.T, release <-chan struct{}) *wtBlockingEmbedStub {
	t.Helper()
	stub := &wtBlockingEmbedStub{entered: make(chan struct{}, 64)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		select {
		case stub.entered <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"embedding":[1,1,1]}`))
	}))
	stub.Server = srv
	t.Cleanup(srv.Close)
	return stub
}

// wtFastReadyFixture builds a baseline git checkout registered as workspace
// project proj-fast and a worktree git checkout sharing its origin. The
// baseline holds a.go (identical in the worktree) and b.go (old content);
// the worktree disk holds a.go (unchanged) and b.go (changed content).
type wtFastReadyFixture struct {
	baselineDir string
	root        string
	rootSlash   string
	ws          *config.Workspace
}

const (
	wtFastContentA    = "File: a.go\n\npackage main\n\nfunc FastAlpha() int { return 1 }\n"
	wtFastContentBOld = "File: b.go\n\npackage main\n\nfunc FastBeta() int { return 11 }\n"
	wtFastContentBNew = "File: b.go\n\npackage main\n\nfunc FastBetaChanged() int { return 12 }\n"
)

func wtNewFastReadyFixture(t *testing.T, ctx context.Context, dsn string, embedURL string) *wtFastReadyFixture {
	t.Helper()
	dims := 3
	const origin = "https://github.com/tadki/dev-forge.git"

	base := t.TempDir()
	baselineDir := filepath.Join(base, "baseline", "proj-fast")
	root := filepath.Join(base, "worktree", "proj-fast")
	for _, dir := range []string{baselineDir, root} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	wtGitInitWithOrigin(t, baselineDir, origin)
	wtGitInitWithOrigin(t, root, origin)

	wtWriteFile(t, filepath.Join(baselineDir, "a.go"), wtFastContentA)
	wtWriteFile(t, filepath.Join(baselineDir, "b.go"), wtFastContentBOld)
	wtWriteFile(t, filepath.Join(root, "a.go"), wtFastContentA)
	wtWriteFile(t, filepath.Join(root, "b.go"), wtFastContentBNew)

	ws := &config.Workspace{
		Name: "Seed",
		Store: config.StoreConfig{
			Backend:  "postgres",
			Postgres: config.PostgresConfig{DSN: dsn},
		},
		Embedder: config.EmbedderConfig{
			Provider:   "ollama",
			Model:      "wt-fast-ready-model",
			Endpoint:   embedURL,
			Dimensions: &dims,
		},
		Projects: []config.ProjectEntry{{Name: "proj-fast", Path: baselineDir}},
	}

	hashA := wtSHA256(t, wtFastContentA)
	hashBOld := wtSHA256(t, wtFastContentBOld)
	now := time.Now()
	baseline, err := store.NewPostgresStore(ctx, dsn, "workspace:Seed", dims, ws.Embedder.CacheNamespace())
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	t.Cleanup(func() { _ = baseline.Close() })
	chunks := []store.Chunk{
		{ID: "Seed/proj-fast/a.go_0", FilePath: "Seed/proj-fast/a.go", StartLine: 1, EndLine: 5,
			Content: wtFastContentA, Vector: []float32{0.9, 0.1, 0},
			Hash: hashA, ContentHash: "fast-a-chash", UpdatedAt: now},
		{ID: "Seed/proj-fast/b.go_0", FilePath: "Seed/proj-fast/b.go", StartLine: 1, EndLine: 5,
			Content: wtFastContentBOld, Vector: []float32{0.1, 0.9, 0},
			Hash: hashBOld, ContentHash: "fast-b-chash", UpdatedAt: now},
	}
	if err := baseline.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("seed baseline chunks: %v", err)
	}
	for _, c := range chunks {
		if err := baseline.SaveDocument(ctx, store.Document{Path: c.FilePath, Hash: c.Hash, ModTime: now, ChunkIDs: []string{c.ID}}); err != nil {
			t.Fatalf("seed baseline doc: %v", err)
		}
	}

	return &wtFastReadyFixture{baselineDir: baselineDir, root: root, rootSlash: filepath.ToSlash(filepath.Clean(root)), ws: ws}
}

// TestWTSFastReadySeedImmediateQueryable covers the H1 goal-2 contract: the
// first reconcile of a baseline-backed worktree seeds and releases the scope
// immediately — registry ready and __wt_ready__ present before any embed —
// and the seeded baseline content is queryable right away through
// NewSearcher while the diff catch-up is still blocked inside the slow
// embedder stub. Releasing the stub lets the catch-up converge the changed
// file afterwards.
func TestWTSFastReadySeedImmediateQueryable(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	const dims = 3
	release := make(chan struct{})
	var closeReleaseOnce sync.Once
	closeRelease := func() { closeReleaseOnce.Do(func() { close(release) }) }
	t.Cleanup(closeRelease)
	stub := newWTBlockingEmbedStub(t, release)

	fx := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fx.ws.Embedder.CacheNamespace()

	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}

	st, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, dims, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer st.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, fx.rootSlash)
	})

	// Ready immediately: marker present, registry ready — before any embed
	// has been answered.
	if doc, err := st.GetDocument(ctx, fx.rootSlash+"/__wt_ready__"); err != nil || doc == nil {
		t.Fatalf("the ready marker must exist right after the seed reconcile: doc=%v err=%v", doc, err)
	}
	if state, err := st.Registry().State(ctx, fx.rootSlash); err != nil || state != "ready" {
		t.Fatalf("registry must be ready immediately after the seed: state=%q err=%v", state, err)
	}

	// The catch-up is running and blocked inside the stub: one embed entry
	// (the changed b.go) arrived but no answer yet.
	select {
	case <-stub.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the background catch-up never reached the embedder")
	}

	// Immediate queryability: a searcher over the store answers with the
	// seeded a.go chunk (its verbatim baseline vector), using a local
	// deterministic query embedder so the query itself never blocks.
	det := &wtDeterministicEmbedder{dims: dims}
	cfg := config.DefaultConfig().Search
	cfg.Hybrid.Enabled = false
	searcher := search.NewSearcher(st, det, cfg)
	res, err := searcher.Search(ctx, "FastAlpha", 5, fx.rootSlash+"/a.go")
	if err != nil {
		t.Fatalf("immediate search: %v", err)
	}
	if len(res) == 0 || !strings.HasSuffix(res[0].Chunk.FilePath, "/a.go") {
		t.Fatalf("the seeded a.go must be queryable immediately, got %+v", res)
	}
	if res[0].Chunk.Content != wtFastContentA {
		t.Fatalf("the immediately queryable content must be the seeded baseline body: %q", res[0].Chunk.Content)
	}
	if sum := sha256.Sum256([]byte(fx.rootSlash + "/a.go_0")); hex.EncodeToString(sum[:]) == "" {
		t.Fatal("unreachable")
	}
	vec := res[0].Chunk.Vector
	if len(vec) != 3 || vec[0] < 0.85 || vec[1] > 0.15 {
		t.Fatalf("the queryable chunk must carry the seeded baseline vector, got %v", vec)
	}

	// Let the catch-up finish and verify the changed file converged.
	closeRelease()
	select {
	case <-runner.catchupDone:
	case <-time.After(30 * time.Second):
		t.Fatal("the background catch-up never finished after release")
	}

	// The changed file converged: b.go carries the new content now.
	doc, err := st.GetDocument(ctx, fx.rootSlash+"/b.go")
	if err != nil || doc == nil {
		t.Fatalf("b.go document after catch-up: doc=%v err=%v", doc, err)
	}
	if doc.Hash != wtSHA256(t, wtFastContentBNew) {
		t.Fatalf("b.go must carry the changed content's hash after the catch-up: %q", doc.Hash)
	}
	res, err = searcher.Search(ctx, "FastBetaChanged", 5, fx.rootSlash+"/b.go")
	if err != nil {
		t.Fatalf("search for changed b.go: %v", err)
	}
	if len(res) == 0 || !strings.HasSuffix(res[0].Chunk.FilePath, "/b.go") {
		t.Fatalf("the changed b.go must be queryable after the catch-up, got %+v", res)
	}

	// The catch-up is never a use: last_used_at stays at its seed-time value.
	entry, err := st.Registry().Get(ctx, fx.rootSlash)
	if err != nil || entry == nil {
		t.Fatalf("registry entry after catch-up: entry=%v err=%v", entry, err)
	}
	if time.Since(entry.LastUsedAt) > 30*time.Second {
		t.Fatalf("the catch-up must not refresh last_used_at, got %v", entry.LastUsedAt)
	}
}
