package cli

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
)

// wtTokenEmbedStub is an Ollama-shaped embedder whose every request is
// announced on entered (with the prompt) and then blocks until the test sends
// one token on release. It gives byte-exact control over which file's embed
// is in flight and when it finishes.
type wtTokenEmbedStub struct {
	*httptest.Server
	entered chan string

	mu       sync.Mutex
	prompts  []string
	released int64
	cond     *sync.Cond
}

func newWTTokenEmbedStub(t *testing.T) *wtTokenEmbedStub {
	t.Helper()
	stub := &wtTokenEmbedStub{entered: make(chan string, 32)}
	stub.cond = sync.NewCond(&stub.mu)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Prompt string `json:"prompt"`
		}
		_ = json.Unmarshal(body, &req)
		stub.mu.Lock()
		seq := int64(len(stub.prompts) + 1)
		stub.prompts = append(stub.prompts, req.Prompt)
		stub.mu.Unlock()
		select {
		case stub.entered <- req.Prompt:
		default:
		}
		// Wait until this request's sequence number is released (§: the N-th
		// releaseOne() call lets the N-th embed through).
		stub.mu.Lock()
		for stub.released < seq {
			stub.cond.Wait()
		}
		stub.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"embedding":[1,1,1]}`))
	}))
	stub.Server = srv
	t.Cleanup(func() {
		stub.mu.Lock()
		stub.released = 1 << 40 // release everything on teardown
		stub.cond.Broadcast()
		stub.mu.Unlock()
		srv.Close()
	})
	return stub
}

// ReleaseOne lets the next unreleased embed request through.
func (s *wtTokenEmbedStub) ReleaseOne() {
	s.mu.Lock()
	s.released++
	s.cond.Broadcast()
	s.mu.Unlock()
}

func (s *wtTokenEmbedStub) allPrompts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.prompts...)
}

// wtWaitEmbed waits for the next embed request and returns its prompt.
func wtWaitEmbed(t *testing.T, stub *wtTokenEmbedStub) string {
	t.Helper()
	select {
	case prompt := <-stub.entered:
		return prompt
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for an embed request")
		return ""
	}
}

// wtWaitCatchup waits for one catch-up completion signal.
func wtWaitCatchup(t *testing.T, runner *wtIndexRunner) {
	t.Helper()
	select {
	case <-runner.catchupDone:
	case <-time.After(60 * time.Second):
		t.Fatal("timed out waiting for the catch-up to finish")
	}
}

func wtSetMtime(t *testing.T, path string, at time.Time) {
	t.Helper()
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatalf("chtimes %s: %v", path, err)
	}
}

func wtHasDoc(t *testing.T, ctx context.Context, st *store.WorktreePostgresStore, path string) bool {
	t.Helper()
	doc, err := st.GetDocument(ctx, path)
	if err != nil {
		t.Fatalf("GetDocument %s: %v", path, err)
	}
	return doc != nil
}

// TestWTSFreshEditIndexedBeforeBacklog covers §SPEC-018's freshness face:
// while the catch-up is converging an old backlog file by file, a file
// created and a file modified mid-pass are indexed before the remaining
// backlog — the pass rescans between files and always works the newest mtime
// first, all on the single writer for the scope.
func TestWTSFreshEditIndexedBeforeBacklog(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	stub := newWTTokenEmbedStub(t)
	fx := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fx.ws.Embedder.CacheNamespace()

	// Deterministic mtimes: the fixture's b.go (changed vs baseline) is the
	// newest, then a three-file old backlog.
	base := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	wtSetMtime(t, filepath.Join(fx.root, "b.go"), base)
	writeGo := func(name, body string, at time.Time) {
		wtWriteFile(t, filepath.Join(fx.root, name), body)
		wtSetMtime(t, filepath.Join(fx.root, name), at)
	}
	// A zero-chunk file in the tree: it must neither loop the catch-up
	// (§SPEC-024) nor reach the embedder.
	wtWriteFile(t, filepath.Join(fx.root, "empty.py"), "")
	writeGo("old1.go", "package main\n\nfunc Old1Backlog() int { return 1 }\n", base.Add(-300*time.Second))
	writeGo("old2.go", "package main\n\nfunc Old2Backlog() int { return 2 }\n", base.Add(-200*time.Second))
	writeGo("old3.go", "package main\n\nfunc Old3Backlog() int { return 3 }\n", base.Add(-100*time.Second))

	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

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

	// First catch-up embed: the newest existing edit (b.go).
	if p := wtWaitEmbed(t, stub); !strings.Contains(p, "FastBetaChanged") {
		t.Fatalf("the first catch-up embed must be the newest edit (b.go), got prompt %.60q", p)
	}

	// While b.go is being embedded: a NEW file and a MODIFIED old backlog
	// file appear, both newer than the rest of the backlog.
	writeGo("fresh.go", "package main\n\nfunc FreshMidPassEdit() int { return 9 }\n", base.Add(50*time.Second))
	writeGo("old2.go", "package main\n\nfunc Old2ModifiedMidPass() int { return 22 }\n", base.Add(40*time.Second))

	// Let b.go finish: the next embeds must be the mid-pass edits first, then
	// the remaining (older) backlog.
	stub.ReleaseOne()
	if p := wtWaitEmbed(t, stub); !strings.Contains(p, "FreshMidPassEdit") {
		t.Fatalf("the fresh file must be indexed before the backlog, got prompt %.60q", p)
	}
	stub.ReleaseOne()
	if p := wtWaitEmbed(t, stub); !strings.Contains(p, "Old2ModifiedMidPass") {
		t.Fatalf("the modified backlog file must be indexed before the rest of the backlog, got prompt %.60q", p)
	}
	stub.ReleaseOne()
	p3 := wtWaitEmbed(t, stub)
	stub.ReleaseOne()
	p4 := wtWaitEmbed(t, stub)
	stub.ReleaseOne()
	if !(strings.Contains(p3, "Old3Backlog") && strings.Contains(p4, "Old1Backlog")) {
		t.Fatalf("the remaining backlog must be indexed after the mid-pass edits, got %.60q then %.60q", p3, p4)
	}
	wtWaitCatchup(t, runner)

	for _, p := range stub.allPrompts() {
		if strings.Contains(p, "FastAlpha") {
			t.Fatal("the unchanged file must never be embedded")
		}
	}
	for _, name := range []string{"b.go", "old1.go", "old2.go", "old3.go", "fresh.go"} {
		if !wtHasDoc(t, ctx, st, fx.rootSlash+"/"+name) {
			t.Fatalf("%s must be indexed after the catch-up", name)
		}
	}
}

// TestWTSRegularPassBoundedAndHandsOffBacklog covers §SPEC-026 (superseding
// the earlier §SPEC-018 assertion object): the regular slot inline-indexes
// ONLY fresh edits. With only old backlog present it inlines zero files and
// hands everything to the catch-up; with many fresh edits it stays within
// the file budget and hands the rest off.
func TestWTSRegularPassBoundedAndHandsOffBacklog(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	stub := newWTTokenEmbedStub(t)
	fx := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fx.ws.Embedder.CacheNamespace()

	// Seeded worktree identical to the baseline: the seed catch-up has zero
	// work and establishes the scope's freshness watermark.
	wtWriteFile(t, filepath.Join(fx.root, "b.go"), wtFastContentBOld)
	base := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	wtSetMtime(t, filepath.Join(fx.root, "b.go"), base)

	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}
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

	// Scenario 1: only OLD backlog exists (mtimes well before the watermark).
	for i := 1; i <= 3; i++ {
		name := "backlog" + string(rune('0'+i)) + ".go"
		body := "package main\n\nfunc Backlog" + string(rune('0'+i)) + "Body() int { return " + string(rune('0'+i)) + " }\n"
		wtWriteFile(t, filepath.Join(fx.root, name), body)
		wtSetMtime(t, filepath.Join(fx.root, name), base.Add(time.Duration(i)*time.Second))
	}
	runner.regularPassMaxFiles = 2
	runner.regularPassMaxDuration = 60 * time.Second

	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("backlog-only reconcile: %v", err)
	}
	// The regular slot indexed nothing: all backlog went to the catch-up
	// (blocked at its first embed, nothing written yet).
	for i := 1; i <= 3; i++ {
		name := "backlog" + string(rune('0'+i)) + ".go"
		if wtHasDoc(t, ctx, st, fx.rootSlash+"/"+name) {
			t.Fatalf("the regular slot must not inline old backlog (%s) — that is the catch-up's job", name)
		}
	}
	// Free the catch-up: it converges the backlog.
	stub.ReleaseOne()
	stub.ReleaseOne()
	stub.ReleaseOne()
	wtWaitCatchup(t, runner)
	for i := 1; i <= 3; i++ {
		name := "backlog" + string(rune('0'+i)) + ".go"
		if !wtHasDoc(t, ctx, st, fx.rootSlash+"/"+name) {
			t.Fatalf("%s must be converged by the catch-up", name)
		}
	}

	// Scenario 2: many FRESH edits (mtimes now): the regular slot indexes at
	// most the two-file budget and hands the rest to the catch-up.
	now := time.Now()
	for i := 1; i <= 4; i++ {
		name := "fresh" + string(rune('0'+i)) + ".go"
		body := "package main\n\nfunc Fresh" + string(rune('0'+i)) + "Body() int { return " + string(rune('0'+i)) + " }\n"
		wtWriteFile(t, filepath.Join(fx.root, name), body)
		wtSetMtime(t, filepath.Join(fx.root, name), now.Add(time.Duration(i)*time.Second))
	}
	stub.ReleaseOne() // budget for the two inline fresh files
	stub.ReleaseOne()
	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("fresh-edits reconcile: %v", err)
	}
	indexedInline := 0
	for i := 1; i <= 4; i++ {
		name := "fresh" + string(rune('0'+i)) + ".go"
		if wtHasDoc(t, ctx, st, fx.rootSlash+"/"+name) {
			indexedInline++
		}
	}
	if indexedInline != 2 {
		t.Fatalf("the regular slot must inline exactly its two-file budget of fresh edits, indexed %d", indexedInline)
	}
	if !wtHasDoc(t, ctx, st, fx.rootSlash+"/fresh4.go") || !wtHasDoc(t, ctx, st, fx.rootSlash+"/fresh3.go") {
		t.Fatal("the inline budget must go to the newest fresh edits")
	}
	// The catch-up converges the remaining fresh edits.
	stub.ReleaseOne()
	stub.ReleaseOne()
	wtWaitCatchup(t, runner)
	for i := 1; i <= 4; i++ {
		name := "fresh" + string(rune('0'+i)) + ".go"
		if !wtHasDoc(t, ctx, st, fx.rootSlash+"/"+name) {
			t.Fatalf("%s must be converged by the catch-up", name)
		}
	}
}

// wtParityTree writes the shared parity tree into one root.
func wtParityTree(t *testing.T, root string) {
	t.Helper()
	wtWriteFile(t, filepath.Join(root, "keep.go"), "package main\n\nfunc KeepSame() int { return 1 }\n")
	wtWriteFile(t, filepath.Join(root, "changed.go"), "package main\n\nfunc ChangedNewBody() int { return 2 }\n")
	wtWriteFile(t, filepath.Join(root, "added.go"), "package main\n\nfunc AddedBrandNew() int { return 3 }\n")
	wtWriteFile(t, filepath.Join(root, "empty.txt"), "")
	wtWriteFile(t, filepath.Join(root, "binary.go"), "package main\n\x00\x01\x02binary body\x00\n")
	wtWriteFile(t, filepath.Join(root, "nochunks.go"), "package main\n\nfunc NoChunksYet() int { return 4 }\n")
}

// TestWTSReconcileParityWithIndexAll covers §SPEC-019: the per-file reconcile
// produces exactly the same documents and chunks as a direct upstream
// IndexAllWithBatchProgress over the same tree — keeping the unchanged file,
// re-indexing the changed one, adding the new one, removing the deleted one,
// and handling the empty, binary and metric-less (existing document with no
// chunks) files identically.
func TestWTSReconcileParityWithIndexAll(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-parity-namespace"
	const baselineProject = "workspace:Seed"
	const prefix = "Seed/proj-parity/"

	// Baseline rows the parity tree branches from.
	baseline, err := store.NewPostgresStore(ctx, dsn, baselineProject, dims, ns)
	if err != nil {
		t.Fatalf("baseline store: %v", err)
	}
	defer baseline.Close()
	now := time.Now()
	baseDocs := map[string]string{
		"keep.go":    "package main\n\nfunc KeepSame() int { return 1 }\n",
		"changed.go": "package main\n\nfunc ChangedOldBody() int { return 20 }\n",
		"deleted.go": "package main\n\nfunc DeletedGone() int { return 30 }\n",
	}
	relList := make([]string, 0, len(baseDocs))
	for rel := range baseDocs {
		relList = append(relList, rel)
	}
	sort.Strings(relList)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(cctx, dsn)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close(cctx) }()
		for _, rel := range relList {
			h := "parity-" + rel
			_, _ = conn.Exec(cctx, `DELETE FROM chunks WHERE project_id=$1 AND hash=$2`, baselineProject, h)
			_, _ = conn.Exec(cctx, `DELETE FROM documents WHERE project_id=$1 AND hash=$2`, baselineProject, h)
		}
	})
	for _, rel := range relList {
		content := baseDocs[rel]
		path := prefix + rel
		if err := baseline.SaveChunks(ctx, []store.Chunk{{
			ID: path + "_0", FilePath: path, StartLine: 1, EndLine: 2,
			Content: content, Vector: []float32{1, 0, 0},
			Hash: "parity-" + rel, ContentHash: "parity-c-" + rel, UpdatedAt: now,
		}}); err != nil {
			t.Fatalf("baseline chunk %s: %v", rel, err)
		}
		if err := baseline.SaveDocument(ctx, store.Document{
			Path: path, Hash: "parity-" + rel, ModTime: now, ChunkIDs: []string{path + "_0"},
		}); err != nil {
			t.Fatalf("baseline doc %s: %v", rel, err)
		}
	}

	emb := &wtDeterministicEmbedder{dims: dims}

	build := func(t *testing.T, tag string) (*store.WorktreePostgresStore, string) {
		t.Helper()
		root := filepath.Join(t.TempDir(), "proj-parity")
		if err := os.MkdirAll(root, 0o750); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		wtParityTree(t, root)
		rootSlash := filepath.ToSlash(filepath.Clean(root))
		st, err := store.NewWorktreePostgresStore(ctx, dsn, rootSlash, dims, ns)
		if err != nil {
			t.Fatalf("%s worktree store: %v", tag, err)
		}
		t.Cleanup(func() {
			cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = st.DeleteProjectData(cctx, rootSlash)
			_ = st.Close()
		})
		if _, _, err := st.SeedFromBaseline(ctx, baselineProject, prefix); err != nil {
			t.Fatalf("%s seed: %v", tag, err)
		}
		// "Metric-less" document: the stored doc hash matches the disk file
		// but it carries no chunks, so both paths must re-index it.
		nochunksPath := rootSlash + "/nochunks.go"
		if err := st.SaveDocument(ctx, store.Document{
			Path: nochunksPath, Hash: wtSHA256(t, "package main\n\nfunc NoChunksYet() int { return 4 }\n"),
			ModTime: now, ChunkIDs: []string{},
		}); err != nil {
			t.Fatalf("%s nochunks doc: %v", tag, err)
		}
		return st, rootSlash
	}

	stNew, rootNew := build(t, "per-file")
	scannerNew, chunkerNew := wtTestScannerChunker(t, filepath.FromSlash(rootNew))
	if _, err := reconcileWorktreeIndex(ctx, newWorktreePrefixStore(stNew, rootNew, baselineProject), filepath.FromSlash(rootNew), emb, chunkerNew, scannerNew); err != nil {
		t.Fatalf("per-file reconcile: %v", err)
	}

	stUp, rootUp := build(t, "upstream")
	scannerUp, chunkerUp := wtTestScannerChunker(t, filepath.FromSlash(rootUp))
	prefixUp := newWorktreePrefixStore(stUp, rootUp, baselineProject)
	upIdx := indexer.NewIndexer(filepath.FromSlash(rootUp), prefixUp, emb, chunkerUp, scannerUp, time.Time{})
	if _, err := upIdx.IndexAllWithBatchProgress(ctx, nil, nil); err != nil {
		t.Fatalf("upstream IndexAll: %v", err)
	}

	docsNew, err := stNew.ListDocuments(ctx)
	if err != nil {
		t.Fatalf("list docs new: %v", err)
	}
	docsUp, err := stUp.ListDocuments(ctx)
	if err != nil {
		t.Fatalf("list docs up: %v", err)
	}
	// The ready/seeded markers are wrapper bookkeeping, not reconciled file
	// documents; the parity contract is about the tree's documents/chunks.
	normNew := make([]string, 0, len(docsNew))
	for _, d := range docsNew {
		rel := strings.TrimPrefix(d, rootNew+"/")
		if rel == wtReadyMarkerRel || rel == wtSeededMarkerRel {
			continue
		}
		normNew = append(normNew, rel)
	}
	normUp := make([]string, 0, len(docsUp))
	for _, d := range docsUp {
		rel := strings.TrimPrefix(d, rootUp+"/")
		if rel == wtReadyMarkerRel || rel == wtSeededMarkerRel {
			continue
		}
		normUp = append(normUp, rel)
	}
	sort.Strings(normNew)
	sort.Strings(normUp)
	if strings.Join(normNew, ",") != strings.Join(normUp, ",") {
		t.Fatalf("document sets differ:\nper-file: %v\nupstream: %v", normNew, normUp)
	}

	for _, rel := range normNew {
		if rel == wtReadyMarkerRel || rel == wtSeededMarkerRel {
			continue
		}
		docNew, err := stNew.GetDocument(ctx, rootNew+"/"+rel)
		if err != nil || docNew == nil {
			t.Fatalf("new doc %s: %v", rel, err)
		}
		docUp, err := stUp.GetDocument(ctx, rootUp+"/"+rel)
		if err != nil || docUp == nil {
			t.Fatalf("upstream doc %s: %v", rel, err)
		}
		if docNew.Hash != docUp.Hash {
			t.Fatalf("doc %s hash differs: %q vs %q", rel, docNew.Hash, docUp.Hash)
		}
		if len(docNew.ChunkIDs) != len(docUp.ChunkIDs) {
			t.Fatalf("doc %s chunk_ids differ: %v vs %v", rel, docNew.ChunkIDs, docUp.ChunkIDs)
		}
		for i := range docUp.ChunkIDs {
			if docNew.ChunkIDs[i] != docUp.ChunkIDs[i] {
				t.Fatalf("doc %s chunk_ids[%d] differs: %q vs %q", rel, i, docNew.ChunkIDs[i], docUp.ChunkIDs[i])
			}
		}
		chunksNew, err := stNew.GetChunksForFile(ctx, rootNew+"/"+rel)
		if err != nil {
			t.Fatalf("chunks new %s: %v", rel, err)
		}
		chunksUp, err := stUp.GetChunksForFile(ctx, rootUp+"/"+rel)
		if err != nil {
			t.Fatalf("chunks up %s: %v", rel, err)
		}
		if len(chunksNew) != len(chunksUp) {
			t.Fatalf("chunk count differs for %s: %d vs %d", rel, len(chunksNew), len(chunksUp))
		}
		for i := range chunksNew {
			a, b := chunksNew[i], chunksUp[i]
			if a.StartLine != b.StartLine || a.EndLine != b.EndLine || a.Content != b.Content {
				t.Fatalf("chunk %d of %s differs:\nnew:      %d-%d %q\nupstream: %d-%d %q",
					i, rel, a.StartLine, a.EndLine, a.Content, b.StartLine, b.EndLine, b.Content)
			}
		}
	}
	for path, st := range map[string]*store.WorktreePostgresStore{
		rootNew + "/deleted.go": stNew,
		rootUp + "/deleted.go":  stUp,
	} {
		doc, err := st.GetDocument(ctx, path)
		if err != nil || doc != nil {
			t.Fatalf("deleted.go must be removed by both paths (%s): doc=%v err=%v", path, doc, err)
		}
	}
}

// TestWTSCatchupNeverResurrectsVanishedScope covers §SPEC-020's resurrection
// face: a catch-up queued for a scope whose directory was removed and whose
// registry row was deleted writes nothing and does not recreate the row; a
// catch-up running when the directory vanishes aborts without further writes
// or any ready-state refresh.
func TestWTSCatchupNeverResurrectsVanishedScope(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	stub := newWTTokenEmbedStub(t)
	fxA := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	fxB := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fxB.ws.Embedder.CacheNamespace()

	// One runner (like production: a single catch-up worker for all scopes),
	// so B's catch-up is really queued behind A's.
	runner := &wtIndexRunner{ws: fxA.ws, origins: newWTOriginResolver(fxA.ws), idleTTL: 24 * time.Hour}

	// A slow catch-up for A occupies the single catch-up worker.
	if err := runner.reconcile(ctx, fxA.rootSlash); err != nil {
		t.Fatalf("reconcile A: %v", err)
	}
	if p := wtWaitEmbed(t, stub); !strings.Contains(p, "FastBetaChanged") {
		t.Fatalf("A's catch-up embed expected, got %.60q", p)
	}

	// B seeds fast-ready and queues behind A.
	if err := runner.reconcile(ctx, fxB.rootSlash); err != nil {
		t.Fatalf("reconcile B: %v", err)
	}

	// B's directory vanishes and its data is recycled while its catch-up is
	// still queued.
	if err := os.RemoveAll(fxB.root); err != nil {
		t.Fatalf("remove B dir: %v", err)
	}
	if err := runner.recycle(ctx, fxB.rootSlash); err != nil {
		t.Fatalf("recycle B: %v", err)
	}

	stA, err := store.NewWorktreePostgresStore(ctx, dsn, fxA.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("A store: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stA.DeleteProjectData(cctx, fxA.rootSlash)
		_ = stA.Close()
	})

	stB, err := store.NewWorktreePostgresStore(ctx, dsn, fxB.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("B store: %v", err)
	}
	defer stB.Close()

	// Let A finish; the worker then runs B's queued catch-up, which must
	// skip without writing.
	stub.ReleaseOne()
	wtWaitCatchup(t, runner)
	wtWaitCatchup(t, runner) // A's convergence, then B's skipped task

	statsB, err := stB.GetStats(ctx)
	if err != nil {
		t.Fatalf("B stats: %v", err)
	}
	if statsB.TotalChunks != 0 || statsB.TotalFiles != 0 {
		t.Fatalf("a vanished scope's queued catch-up must not resurrect rows: %+v", statsB)
	}
	if entry, err := stB.Registry().Get(ctx, fxB.rootSlash); err != nil || entry != nil {
		t.Fatalf("the registry row must stay deleted (no re-arm/ready rewrite): entry=%v err=%v", entry, err)
	}
	if doc, err := stB.GetDocument(ctx, fxB.rootSlash+"/__wt_ready__"); err != nil || doc != nil {
		t.Fatalf("no ready marker may be written for a vanished scope: doc=%v err=%v", doc, err)
	}

	// Scenario 2: the directory vanishes while the catch-up is running.
	fxC := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	base := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	for i := 1; i <= 3; i++ {
		name := "c" + string(rune('0'+i)) + ".go"
		wtWriteFile(t, filepath.Join(fxC.root, name), "package main\n\nfunc Run"+string(rune('0'+i))+"Body() int { return "+string(rune('0'+i))+" }\n")
		wtSetMtime(t, filepath.Join(fxC.root, name), base.Add(time.Duration(i)*time.Second))
	}
	if err := runner.reconcile(ctx, fxC.rootSlash); err != nil {
		t.Fatalf("reconcile C: %v", err)
	}
	_ = wtWaitEmbed(t, stub) // C's catch-up picks its newest edit first

	// Directory disappears mid-run; then the in-flight embed is released.
	if err := os.RemoveAll(fxC.root); err != nil {
		t.Fatalf("remove C dir: %v", err)
	}
	stub.ReleaseOne()
	wtWaitCatchup(t, runner)

	stC, err := store.NewWorktreePostgresStore(ctx, dsn, fxC.rootSlash, 3, ns)
	if err != nil {
		t.Fatalf("C store: %v", err)
	}
	defer stC.Close()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = stC.DeleteProjectData(cctx, fxC.rootSlash)
		_ = stB.DeleteProjectData(cctx, fxB.rootSlash)
		_ = stC.Close()
	})

	// Only the one file already in flight may have been written; the pass
	// must abort on the vanished directory instead of indexing the rest.
	remaining := 0
	for i := 1; i <= 3; i++ {
		name := "c" + string(rune('0'+i)) + ".go"
		if !wtHasDoc(t, ctx, stC, fxC.rootSlash+"/"+name) {
			remaining++
		}
	}
	if remaining < 2 {
		t.Fatalf("the mid-run abort must stop indexing the remaining backlog (only %d unindexed of 3)", remaining)
	}
	select {
	case p := <-stub.entered:
		t.Fatalf("no further embed may be issued after the directory vanished, got %.60q", p)
	case <-time.After(200 * time.Millisecond):
	}
}

// TestWTSLifecycleRecycleWaitsForScopeTask covers §SPEC-020's mutex face:
// while an index task holds the scope, both the vanish recycle and the idle
// sweep back off (no data touched, no state change); once the task finishes,
// the recycle succeeds.
func TestWTSLifecycleRecycleWaitsForScopeTask(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	stub := newWTTokenEmbedStub(t)
	fx := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fx.ws.Embedder.CacheNamespace()
	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}

	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if p := wtWaitEmbed(t, stub); !strings.Contains(p, "FastBetaChanged") {
		t.Fatalf("catch-up embed expected, got %.60q", p)
	}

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

	// The task holds the scope: vanish recycle and idle sweep both defer.
	if err := runner.recycle(ctx, fx.rootSlash); !errors.Is(err, errScopeTaskBusy) {
		t.Fatalf("recycle during an index task must defer with errScopeTaskBusy, got %v", err)
	}
	// Backdate last_used so the idle sweep would otherwise pick the scope up.
	if err := st.Registry().Touch(ctx, fx.rootSlash, time.Now().Add(-25*time.Hour)); err != nil {
		t.Fatalf("backdate last_used: %v", err)
	}
	if err := runner.idleSweep(ctx); err != nil {
		t.Fatalf("idle sweep: %v", err)
	}
	statsMid, err := st.GetStats(ctx)
	if err != nil {
		t.Fatalf("stats mid: %v", err)
	}
	if statsMid.TotalChunks == 0 {
		t.Fatal("the deferred recycle must not have cleared the scope's data")
	}
	if state, err := st.Registry().State(ctx, fx.rootSlash); err != nil || state != "ready" {
		t.Fatalf("the deferred idle recycle must not have changed the state: %q err=%v", state, err)
	}

	// Finish the task; the recycle then succeeds.
	stub.ReleaseOne()
	wtWaitCatchup(t, runner)
	if err := runner.recycle(ctx, fx.rootSlash); err != nil {
		t.Fatalf("recycle after the task finished: %v", err)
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
}

// TestWTSCatchupReenqueueAfterCompletion covers §SPEC-021: after a catch-up
// finishes, the same scope can be enqueued again (the queued marker is
// cleared on completion) and a second/third task runs and picks up new
// edits.
func TestWTSCatchupReenqueueAfterCompletion(t *testing.T) {
	dsn := wtTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	stub := newWTTokenEmbedStub(t)
	fx := wtNewFastReadyFixture(t, ctx, dsn, stub.URL)
	ns := fx.ws.Embedder.CacheNamespace()
	runner := &wtIndexRunner{ws: fx.ws, origins: newWTOriginResolver(fx.ws), idleTTL: 24 * time.Hour}

	if err := runner.reconcile(ctx, fx.rootSlash); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	// Seed catch-up embeds the changed b.go.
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
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, fx.rootSlash)
	})

	for round := 1; round <= 2; round++ {
		name := "reenqueue" + string(rune('0'+round)) + ".go"
		wtWriteFile(t, filepath.Join(fx.root, name), "package main\n\nfunc ReenqueueBody"+string(rune('0'+round))+"() int { return "+string(rune('0'+round))+" }\n")
		runner.enqueueCatchup(fx.rootSlash)
		if p := wtWaitEmbed(t, stub); !strings.Contains(p, "ReenqueueBody") {
			t.Fatalf("round %d catch-up embed expected, got %.60q", round, p)
		}
		stub.ReleaseOne()
		wtWaitCatchup(t, runner)
		if !wtHasDoc(t, ctx, st, fx.rootSlash+"/"+name) {
			t.Fatalf("round %d: %s must be indexed by the re-enqueued catch-up", round, name)
		}
	}
}
