package cli

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

// wtHangingEmbedStub is an Ollama-shaped embedder whose every request never
// returns (it blocks until the test releases it), simulating a hung embed
// service: without the inline hard timeout the regular slot would be held
// until the Ollama HTTP client's 60s timeout.
type wtHangingEmbedStub struct {
	*httptest.Server
	entered chan struct{}

	releaseOnce sync.Once
	release     chan struct{}
}

func newWTHangingEmbedStub(t *testing.T) *wtHangingEmbedStub {
	t.Helper()
	stub := &wtHangingEmbedStub{entered: make(chan struct{}, 16), release: make(chan struct{})}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case stub.entered <- struct{}{}:
		default:
		}
		<-stub.release
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"embedding":[1,1,1]}`))
	}))
	stub.Server = srv
	t.Cleanup(func() { stub.ReleaseAll(); srv.Close() })
	return stub
}

// ReleaseAll unblocks every current and future embed request (the embed
// service "recovers").
func (s *wtHangingEmbedStub) ReleaseAll() {
	s.releaseOnce.Do(func() { close(s.release) })
}

// TestWTSRegularPassSeededDeltaIsBacklog covers §SPEC-027: while the catch-up
// slot is occupied by another scope, a freshly seeded worktree's
// checkout-written delta (mtime just before the seed) is BACKLOG — a regular
// pass on it inline-indexes nothing and issues no embed request; a file
// written AFTER the seed is fresh and IS inline-indexed by the next regular
// pass.
func TestWTSRegularPassSeededDeltaIsBacklog(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	stub := newWTTokenEmbedStub(t)

	// Scope A: its seed catch-up embeds the changed b.go and blocks on the
	// token-gated embed — the catch-up slot stays occupied for the test.
	fxA := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fxA.ws.Embedder.CacheNamespace()
	runner := &wtIndexRunner{ws: fxA.ws, origins: newWTOriginResolver(fxA.ws), idleTTL: 24 * time.Hour}
	runner.processEpoch = time.Now()
	if err := runner.reconcile(ctx, fxA.rootSlash); err != nil {
		t.Fatalf("reconcile A: %v", err)
	}
	if p := wtWaitEmbed(t, stub); !strings.Contains(p, "FastBetaChanged") {
		t.Fatalf("A's catch-up embed expected, got %.60q", p)
	}
	// Release A's embed so its catch-up converges — but A's scope is now
	// fully indexed and its catch-up worker is free for B's catch-up later.
	stub.ReleaseOne()
	wtWaitCatchup(t, runner)

	// Scope B: zero-diff seed (b.go matches baseline), so the seed completes
	// with the freshness watermark = seed time. B's catch-up is queued
	// behind A's blocked one.
	fxB := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	wtWriteFile(t, filepath.Join(fxB.root, "b.go"), wtFastContentBOld)
	wtSetMtime(t, filepath.Join(fxB.root, "b.go"), time.Now().Add(-2*time.Hour).Truncate(time.Second))
	if err := runner.reconcile(ctx, fxB.rootSlash); err != nil {
		t.Fatalf("reconcile B: %v", err)
	}
	stB, err := store.NewWorktreePostgresStore(ctx, dsn, fxB.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("B store: %v", err)
	}
	defer stB.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stB.DeleteProjectData(cctx, fxB.rootSlash)
		_ = stB.DeleteProjectData(cctx, fxA.rootSlash)
	})

	// Let B's queued catch-up run (zero-diff: nothing to embed) so B's scope
	// is free before the regular passes below.
	wtWaitCatchup(t, runner)

	// Old backlog files on B (mtimes well before the seed): the regular slot
	// must inline-index zero of them.
	base := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	for i := 1; i <= 3; i++ {
		name := "backlog" + string(rune('0'+i)) + ".go"
		wtWriteFile(t, filepath.Join(fxB.root, name), "package main\n\nfunc Backlog"+string(rune('0'+i))+"Body() int { return "+string(rune('0'+i))+" }\n")
		wtSetMtime(t, filepath.Join(fxB.root, name), base.Add(time.Duration(i)*time.Second))
	}
	if err := runner.reconcile(ctx, fxB.rootSlash); err != nil {
		t.Fatalf("regular reconcile B (backlog only): %v", err)
	}
	for i := 1; i <= 3; i++ {
		name := "backlog" + string(rune('0'+i)) + ".go"
		if wtHasDoc(t, ctx, stB, fxB.rootSlash+"/"+name) {
			t.Fatalf("the regular slot must not inline old backlog (%s)", name)
		}
	}
	// Let the queued catch-up converge the backlog (release 3 embeds).
	for i := 0; i < 3; i++ {
		select {
		case <-stub.entered:
			stub.ReleaseOne()
		case <-time.After(10 * time.Second):
			t.Fatal("B's catch-up never embedded its backlog")
		}
	}
	wtWaitCatchup(t, runner)

	// A file written AFTER the seed is fresh: the next regular pass
	// inline-indexes it (the regular slot is NOT blocked by A's catch-up —
	// only the catch-up slot is). The reconcile blocks inside the inline
	// embed (token-gated stub), so run it in a goroutine and release it.
	wtWriteFile(t, filepath.Join(fxB.root, "postseed.go"), "package main\n\nfunc PostSeedFreshEdit() int { return 5 }\n")
	wtSetMtime(t, filepath.Join(fxB.root, "postseed.go"), time.Now())
	done := make(chan error, 1)
	go func() { done <- runner.reconcile(ctx, fxB.rootSlash) }()
	select {
	case p := <-stub.entered:
		if !strings.Contains(p, "PostSeedFreshEdit") {
			t.Fatalf("the post-seed edit must be the inline-indexed file, got %.60q", p)
		}
		stub.ReleaseOne()
	case <-time.After(10 * time.Second):
		t.Fatal("the post-seed edit was not inline-indexed by the regular pass")
	}
	if err := <-done; err != nil {
		t.Fatalf("regular reconcile B (post-seed edit): %v", err)
	}
	if !wtHasDoc(t, ctx, stB, fxB.rootSlash+"/postseed.go") {
		t.Fatal("the post-seed edit must be indexed by the inline pass")
	}

	// The backlog was already converged by the catch-up above (released 3
	// embeds); re-check for completeness.
	for i := 1; i <= 3; i++ {
		name := "backlog" + string(rune('0'+i)) + ".go"
		if !wtHasDoc(t, ctx, stB, fxB.rootSlash+"/"+name) {
			t.Fatalf("%s must be converged by the caught-up backlog pass", name)
		}
	}
}

// TestWTSRegularPassInlineEmbedBounded covers §SPEC-028: a hung embed during
// the regular slot's inline indexing must not hold the slot until the Ollama
// client's 60s timeout — the pass returns bounded by the per-embed timeout
// and the timed-out file is handed to the catch-up, which indexes it once the
// embed service recovers.
func TestWTSRegularPassInlineEmbedBounded(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	stub := newWTHangingEmbedStub(t)
	fx := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fx.ws.Embedder.CacheNamespace()

	// Zero-diff seed: the seed catch-up converges without any embed, so the
	// only embed in this test is the fresh edit's.
	wtWriteFile(t, filepath.Join(fx.root, "b.go"), wtFastContentBOld)
	base := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	wtSetMtime(t, filepath.Join(fx.root, "b.go"), base)

	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}
	runner.processEpoch = time.Now()
	runner.inlineFileTimeout = 300 * time.Millisecond // test-scaled hard cap

	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("seed reconcile: %v", err)
	}
	wtWaitCatchup(t, runner) // seed catch-up: nothing to embed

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

	// A fresh edit whose embed will hang.
	wtWriteFile(t, filepath.Join(fx.root, "hung.go"), "package main\n\nfunc HungInlineEdit() int { return 1 }\n")

	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- runner.reconcile(ctx, fx.rootSlash) }()

	select {
	case <-stub.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the regular pass never reached the hung embed")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("the inline embed must be bounded far below the 60s client timeout, took %s", elapsed)
	}

	// The pass returns (bounded by the inline timeout), leaving the file to
	// the catch-up.
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("bounded regular pass returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the regular pass did not return after the hung inline embed timed out")
	}
	if wtHasDoc(t, ctx, st, fx.rootSlash+"/hung.go") {
		t.Fatal("the hung file must not carry a document before the catch-up re-indexes it")
	}

	// Recover the embed service: the handed-off catch-up indexes the file.
	stub.ReleaseAll()
	wtWaitCatchup(t, runner)
	if !wtHasDoc(t, ctx, st, fx.rootSlash+"/hung.go") {
		t.Fatal("the timed-out file must be re-indexed by the catch-up once the embed recovers")
	}
}
