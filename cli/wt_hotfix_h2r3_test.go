package cli

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

// TestWTSCatchupSkipKeepsScopeOwner covers §SPEC-020's ownership face behind
// HIGH-1: a catch-up skipped because another task holds the scope must leave
// the holder's mutex flag untouched — whoever acquires the scope releases it.
//
// (a) asserts the flag directly: after a skipped catch-up the flag still
// belongs to the original holder and a second acquire fails.
//
// (b) runs the real queue path end to end: the single catch-up worker is
// occupied by another scope's long catch-up, the regular reconcile holds the
// subject scope inside an in-flight embed, the queued catch-up is skipped,
// and the recycle must defer (errScopeTaskBusy) both before and after that
// skip; once the reconcile finishes, the recycle succeeds and nothing
// resurrects the scope.
func TestWTSCatchupSkipKeepsScopeOwner(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	stub := newWTTokenEmbedStub(t)
	fx := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	fxA := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fx.ws.Embedder.CacheNamespace()

	// One runner (like production: a single catch-up worker for all scopes);
	// generous regular-pass budgets keep the in-flight embed blocked until
	// the test releases it, instead of tripping the inline timeout.
	runner := &wtIndexRunner{
		ws:                     fx.ws,
		origins:                newWTOriginResolver(fx.ws),
		idleTTL:                24 * time.Hour,
		regularPassMaxFiles:    8,
		regularPassMaxDuration: 60 * time.Second,
		inlineFileTimeout:      60 * time.Second,
	}

	// Settle the subject scope: seed-fast ready, its seed catch-up converged.
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if p := wtWaitEmbed(t, stub); !strings.Contains(p, "FastBetaChanged") {
		t.Fatalf("seed catch-up embed expected, got %.60q", p)
	}
	stub.ReleaseOne()
	wtWaitCatchup(t, runner)

	st, err := store.NewWorktreePostgresStore(ctx, dsn, fx.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("worktree store: %v", err)
	}
	defer st.Close()
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		_ = st.DeleteProjectData(cctx, fx.rootSlash)
		_ = st.DeleteProjectData(cctx, fxA.rootSlash)
	})

	t.Run("skip keeps the flag of its owner", func(t *testing.T) {
		if !runner.tryAcquireScope(fx.rootSlash) {
			t.Fatal("the stand-in holder must acquire the idle scope")
		}
		runner.enqueueCatchup(fx.rootSlash)
		wtWaitCatchup(t, runner) // the worker skipped the task
		runner.scopeBusyMu.Lock()
		stillHeld := runner.scopeBusy[fx.rootSlash]
		runner.scopeBusyMu.Unlock()
		if !stillHeld {
			t.Fatal("catch-up skip must not release a scope flag it never acquired (HIGH-1)")
		}
		if runner.tryAcquireScope(fx.rootSlash) {
			runner.releaseScope(fx.rootSlash)
			t.Fatal("a second acquire succeeded while the original holder still owns the scope")
		}
		runner.releaseScope(fx.rootSlash) // the holder releases its own flag
	})

	t.Run("recycle defers while the reconcile holds the scope, succeeds after", func(t *testing.T) {
		// A's catch-up occupies the single catch-up worker.
		if err := runner.reconcile(ctx, fxA.rootSlash); err != nil {
			t.Fatalf("reconcile A: %v", err)
		}
		if p := wtWaitEmbed(t, stub); !strings.Contains(p, "FastBetaChanged") {
			t.Fatalf("A's catch-up embed expected, got %.60q", p)
		}

		// The subject reconcile takes the scope and blocks inside its inline
		// embed of the fresh edit.
		const fresh = "skipowner.go"
		wtWriteFile(t, filepath.Join(fx.root, fresh), "package main\n\nfunc SkipOwnerGuard() int { return 7 }\n")
		recErr := make(chan error, 1)
		go func() { recErr <- runner.reconcile(ctx, fx.rootSlash) }()
		if p := wtWaitEmbed(t, stub); !strings.Contains(p, "SkipOwnerGuard") {
			t.Fatalf("the reconcile's inline embed expected, got %.60q", p)
		}

		// Queue the scope's catch-up behind the busy worker; the recycle must
		// defer while the reconcile holds the scope.
		runner.enqueueCatchup(fx.rootSlash)
		if err := runner.recycle(ctx, fx.rootSlash); !errors.Is(err, errScopeTaskBusy) {
			t.Fatalf("recycle during in-flight reconcile must defer with errScopeTaskBusy, got %v", err)
		}

		// Unblock A: the worker converges A, then reaches the queued catch-up,
		// which must skip (the reconcile still holds the scope) and leave the
		// holder's flag alone.
		stub.ReleaseOne()
		wtWaitCatchup(t, runner) // A's catch-up converged
		wtWaitCatchup(t, runner) // the queued catch-up skipped
		if err := runner.recycle(ctx, fx.rootSlash); !errors.Is(err, errScopeTaskBusy) {
			t.Fatalf("recycle after the skipped catch-up must still defer with errScopeTaskBusy, got %v", err)
		}
		statsMid, err := st.GetStats(ctx)
		if err != nil {
			t.Fatalf("stats mid: %v", err)
		}
		if statsMid.TotalChunks == 0 {
			t.Fatal("the deferred recycle must not clear the scope's data")
		}
		if state, err := st.Registry().State(ctx, fx.rootSlash); err != nil || state != "ready" {
			t.Fatalf("the in-flight reconcile's scope must stay ready: %q err=%v", state, err)
		}

		// Finish the reconcile; it indexes the fresh edit and marks ready.
		stub.ReleaseOne()
		if err := <-recErr; err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		if !wtHasDoc(t, ctx, st, fx.rootSlash+"/"+fresh) {
			t.Fatal("the in-flight reconcile must index its fresh edit")
		}

		// After the task ends the recycle succeeds; nothing resurrects the scope.
		if err := runner.recycle(ctx, fx.rootSlash); err != nil {
			t.Fatalf("recycle after the reconcile finished: %v", err)
		}
		statsAfter, err := st.GetStats(ctx)
		if err != nil {
			t.Fatalf("stats after: %v", err)
		}
		if statsAfter.TotalChunks != 0 || statsAfter.TotalFiles != 0 {
			t.Fatalf("the post-task recycle must clear the data: %+v", statsAfter)
		}
		if entry, err := st.Registry().Get(ctx, fx.rootSlash); err != nil || entry != nil {
			t.Fatalf("the post-task recycle must delete the registry row: entry=%v err=%v", entry, err)
		}
		if doc, err := st.GetDocument(ctx, fx.rootSlash+"/__wt_ready__"); err != nil || doc != nil {
			t.Fatalf("no ready marker may survive the recycle: doc=%v err=%v", doc, err)
		}
	})
}
