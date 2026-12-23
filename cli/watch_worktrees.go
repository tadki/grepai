package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/spf13/cobra"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/daemon"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
)

const (
	// wtReadyMarkerRel is the relative documents path of the first-scan-ready
	// gate marker. It only ever exists in documents (never chunks) so it can
	// never surface in vector or BM25 results.
	wtReadyMarkerRel  = "__wt_ready__"
	wtReadyMarkerHash = "worktree-ready"

	wtDefaultWorkspaceName = "Seed"
	wtDefaultScanRoot      = "/home/jerry/multica_workspaces"

	wtScanInterval    = 30 * time.Second
	wtIdleInterval    = 5 * time.Minute
	wtConfirmInterval = 5 * time.Second
	wtDiscoveryRounds = 2
	wtMaxConcurrent   = 2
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
// native separators so they match what the Scanner enumerates. The ready
// marker is filtered out: otherwise the indexer's end-of-run diff-set would
// treat the marker as a deleted file and remove it.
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
		if rel == wtReadyMarkerRel {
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

// wtErrorCountingEmbedder is what reconcileWorktreeIndex consumes: an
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

// reconcileWorktreeIndex runs one zero-watermark indexing round for a single
// worktree: the stale ready marker is removed first, IndexAll reconciles
// added/changed/deleted files, and the marker is rewritten only when the
// round completed without any embedding error.
func reconcileWorktreeIndex(ctx context.Context, wtStore store.VectorStore, rootPath string, emb embedder.Embedder, chunker *indexer.Chunker, scanner *indexer.Scanner) error {
	if err := wtStore.DeleteDocument(ctx, wtReadyMarkerRel); err != nil {
		return fmt.Errorf("failed to clear worktree ready marker: %w", err)
	}

	counting := newEmbedErrorCounter(emb)
	idx := indexer.NewIndexer(rootPath, wtStore, counting, chunker, scanner, time.Time{})
	if _, err := idx.IndexAll(ctx); err != nil {
		return fmt.Errorf("failed to index worktree: %w", err)
	}

	if counting.errorCount() > 0 {
		log.Printf("watch-worktrees: %d embedding error(s) for %s, ready marker withheld", counting.errorCount(), rootPath)
		return nil
	}

	doc := store.Document{
		Path:     wtReadyMarkerRel,
		Hash:     wtReadyMarkerHash,
		ModTime:  time.Now(),
		ChunkIDs: []string{},
	}
	if err := wtStore.SaveDocument(ctx, doc); err != nil {
		return fmt.Errorf("failed to write worktree ready marker: %w", err)
	}
	return nil
}

// wtEnv carries every external interaction of the watcher so the lifecycle
// state machine is testable without a filesystem, git, Multica or Postgres.
type wtEnv struct {
	statFunc         func(string) (os.FileInfo, error)
	lockHeldFunc     func(taskDir string) (bool, error)
	daemonActiveFunc func(rootSlash string) bool
	originOfFunc     func(rootSlash string) (string, error)
	allowedOrigins   func() map[string]bool
	hasProjectData   func(rootSlash string) (bool, error)
	sleepFunc        func(ctx context.Context, d time.Duration) error
	nowFunc          func() time.Time
	reconcileFunc    func(ctx context.Context, rootSlash string) error
	recycleFunc      func(ctx context.Context, rootSlash string) error
	candidatesFunc   func() []string
}

// wtTrackState is the per-worktree bookkeeping: the last completed reconcile
// time drives the active/idle cadence, and missingObserved is the first half
// of the two-step directory-vanished confirmation.
type wtTrackState struct {
	lastReconcileAt time.Time
	missingObserved bool
}

type wtWatcher struct {
	scanRoot        string
	scanInterval    time.Duration
	idleInterval    time.Duration
	confirmInterval time.Duration
	discoveryRounds int
	env             wtEnv

	mu        sync.Mutex
	tracked   map[string]*wtTrackState
	seenCount map[string]int
}

func (w *wtWatcher) isTaskActive(root string) bool {
	if w.env.lockHeldFunc != nil {
		held, err := w.env.lockHeldFunc(taskDirForRoot(root))
		if err == nil && held {
			return true
		}
	}
	if w.env.daemonActiveFunc != nil {
		return w.env.daemonActiveFunc(root)
	}
	return false
}

// taskDirForRoot derives <...>/<task-dir> from <...>/<task-dir>/workdir/<repo>;
// the Multica .task_lock and .task_owner live in that task directory.
func taskDirForRoot(rootSlash string) string {
	idx := strings.LastIndex(rootSlash, "/")
	if idx <= 0 {
		return rootSlash
	}
	second := strings.LastIndex(rootSlash[:idx], "/")
	if second < 0 {
		return rootSlash
	}
	return rootSlash[:second]
}

// round runs one scan cycle over the union of discovered candidates and
// currently tracked roots.
func (w *wtWatcher) round(ctx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()

	allowed := w.env.allowedOrigins()
	roots := map[string]bool{}
	for _, r := range w.env.candidatesFunc() {
		roots[r] = true
	}
	for r := range w.tracked {
		roots[r] = true
	}
	names := make([]string, 0, len(roots))
	for r := range roots {
		names = append(names, r)
	}
	sort.Strings(names)

	var due []string
	for _, root := range names {
		if _, err := w.env.statFunc(root); err != nil {
			ts, tracked := w.tracked[root]
			if !tracked {
				delete(w.seenCount, root)
				continue
			}
			if !ts.missingObserved {
				// First sighting of a vanished directory: only observe, the
				// confirmation (and its sleep) happens on the next round.
				ts.missingObserved = true
				log.Printf("watch-worktrees: %s missing, awaiting confirmation", root)
				continue
			}
			if err := w.env.sleepFunc(ctx, w.confirmInterval); err != nil {
				return
			}
			now := w.env.nowFunc()
			if _, err := w.env.statFunc(root); err == nil {
				ts.missingObserved = false
				ts.lastReconcileAt = now
				log.Printf("watch-worktrees: %s restored, keeping its index", root)
				continue
			}
			if err := w.env.recycleFunc(ctx, root); err != nil {
				log.Printf("watch-worktrees: recycle %s failed: %v", root, err)
				continue
			}
			log.Printf("watch-worktrees: recycled index for vanished %s", root)
			delete(w.tracked, root)
			delete(w.seenCount, root)
			continue
		}

		origin, err := w.env.originOfFunc(root)
		if err != nil || origin == "" || !allowed[origin] {
			// Only workspace-registered origins may ever be indexed; foreign
			// directories are ignored even while their task lock is held.
			delete(w.seenCount, root)
			continue
		}

		active := w.isTaskActive(root)
		now := w.env.nowFunc()
		if ts, tracked := w.tracked[root]; tracked {
			ts.missingObserved = false
			interval := w.idleInterval
			if active {
				interval = w.scanInterval
			}
			if ts.lastReconcileAt.IsZero() || now.Sub(ts.lastReconcileAt) >= interval {
				ts.lastReconcileAt = now
				due = append(due, root)
			}
			continue
		}

		if !active {
			// Restart rebuild semantics: an untracked, inactive directory is
			// adopted only when it already holds project data; history
			// directories without data are never indexed.
			hasData, err := w.env.hasProjectData(root)
			if err != nil {
				log.Printf("watch-worktrees: data probe for %s failed: %v", root, err)
				continue
			}
			if !hasData {
				delete(w.seenCount, root)
				continue
			}
			w.tracked[root] = &wtTrackState{lastReconcileAt: now}
			log.Printf("watch-worktrees: adopted existing index for %s (idle)", root)
			continue
		}

		// Active but untracked: debounce fresh checkouts for discoveryRounds
		// sightings so a half-written directory is never indexed.
		w.seenCount[root]++
		if w.seenCount[root] < w.discoveryRounds {
			continue
		}
		hasData, err := w.env.hasProjectData(root)
		if err != nil {
			log.Printf("watch-worktrees: data probe for %s failed: %v", root, err)
			continue
		}
		// The adoption round runs the first scan itself; stamping
		// lastReconcileAt now keeps the active/idle cadence correct after it.
		w.tracked[root] = &wtTrackState{lastReconcileAt: now}
		log.Printf("watch-worktrees: adopted %s (active, existing data: %v)", root, hasData)
		due = append(due, root)
	}

	// Global scan concurrency cap; rounds are sequential so each worktree is
	// reconciled by at most one goroutine at a time.
	sem := make(chan struct{}, wtMaxConcurrent)
	var wg sync.WaitGroup
	for _, root := range due {
		wg.Add(1)
		sem <- struct{}{}
		go func(r string) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := w.env.reconcileFunc(ctx, r); err != nil {
				log.Printf("watch-worktrees: reconcile %s failed: %v", r, err)
			}
		}(root)
	}
	wg.Wait()
}

// rebuildTracked reconstructs the tracked set after a process restart: every
// discovered directory that still exists and is either active or already
// holds index data is adopted without triggering scans.
func (w *wtWatcher) rebuildTracked(ctx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()

	allowed := w.env.allowedOrigins()
	now := w.env.nowFunc()
	for _, root := range w.env.candidatesFunc() {
		if _, err := w.env.statFunc(root); err != nil {
			continue
		}
		origin, err := w.env.originOfFunc(root)
		if err != nil || origin == "" || !allowed[origin] {
			continue
		}
		active := w.isTaskActive(root)
		hasData, err := w.env.hasProjectData(root)
		if err != nil {
			log.Printf("watch-worktrees: data probe for %s failed: %v", root, err)
			continue
		}
		if !active && !hasData {
			continue
		}
		w.tracked[root] = &wtTrackState{lastReconcileAt: now}
		log.Printf("watch-worktrees: rebuilt tracking for %s (active: %v, data: %v)", root, active, hasData)
	}
}

func (w *wtWatcher) trackedRoots() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]string, 0, len(w.tracked))
	for r := range w.tracked {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

func (w *wtWatcher) isTracked(root string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.tracked[root]
	return ok
}

// discoverWorktreeRoots walks the scan root (depth-limited) and returns every
// first-level subdirectory of any directory named workdir, which matches both
// the single-layer */workdir/* and two-layer */*/workdir/* Multica layouts.
func discoverWorktreeRoots(scanRoot string) []string {
	roots := []string{}
	cleaned := filepath.Clean(scanRoot)
	walkErr := filepath.WalkDir(cleaned, func(path string, d os.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(cleaned, path)
		if err == nil && rel != "." && strings.Count(filepath.ToSlash(rel), "/") >= 3 {
			return filepath.SkipDir
		}
		if d.Name() != "workdir" {
			return nil
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			log.Printf("watch-worktrees: cannot read %s: %v", path, err)
			return filepath.SkipDir
		}
		for _, entry := range entries {
			if entry.IsDir() {
				roots = append(roots, filepath.ToSlash(filepath.Clean(filepath.Join(path, entry.Name()))))
			}
		}
		return filepath.SkipDir
	})
	if walkErr != nil {
		log.Printf("watch-worktrees: scan-root walk failed: %v", walkErr)
	}
	sort.Strings(roots)
	return roots
}

// normalizeGitOrigin collapses https/ssh/scp spellings of the same repository
// into one lowercase comparable key, so an https worktree still matches an
// ssh main checkout. Non-URL local paths are returned trimmed and case-saved.
func normalizeGitOrigin(raw string) string {
	trimmed := strings.TrimSpace(raw)
	trimmed = strings.TrimSuffix(trimmed, "/")
	trimmed = strings.TrimSuffix(strings.TrimSuffix(trimmed, ".git"), "/")
	if trimmed == "" {
		return ""
	}
	if strings.Contains(trimmed, "://") {
		u, err := url.Parse(trimmed)
		if err != nil || u.Host == "" {
			return strings.ToLower(trimmed)
		}
		return strings.ToLower(u.Host) + "/" + strings.Trim(strings.TrimSuffix(u.Path, ".git"), "/")
	}
	if at := strings.Index(trimmed, "@"); at >= 0 && strings.Contains(trimmed, ":") {
		rest := trimmed[at+1:]
		if colon := strings.Index(rest, ":"); colon >= 0 {
			rest = rest[:colon] + "/" + rest[colon+1:]
		}
		return strings.ToLower(rest)
	}
	if colon := strings.Index(trimmed, ":"); colon > 0 {
		host := strings.ToLower(trimmed[:colon])
		path := strings.Trim(strings.TrimSuffix(trimmed[colon+1:], ".git"), "/")
		if path != "" {
			return host + "/" + path
		}
	}
	return trimmed
}

func wtGitRemoteURL(path string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "git", "-C", path, "remote", "get-url", "origin").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// wtOriginResolver resolves worktree origins against the workspace's
// registered projects with a 10 minute refresh window.
type wtOriginResolver struct {
	ws      *config.Workspace
	mu      sync.Mutex
	cache   map[string]string
	allowed map[string]bool
	fetched time.Time
}

func newWTOriginResolver(ws *config.Workspace) *wtOriginResolver {
	return &wtOriginResolver{ws: ws, cache: map[string]string{}}
}

func (o *wtOriginResolver) refreshLocked(now time.Time) {
	if o.allowed != nil && now.Sub(o.fetched) < 10*time.Minute {
		return
	}
	allowed := map[string]bool{}
	for _, p := range o.ws.Projects {
		if norm := normalizeGitOrigin(wtGitRemoteURL(p.Path)); norm != "" {
			allowed[norm] = true
		}
	}
	o.allowed = allowed
	o.fetched = now
}

func (o *wtOriginResolver) originOf(rootSlash string) (string, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.refreshLocked(time.Now())
	if v, ok := o.cache[rootSlash]; ok {
		return v, nil
	}
	norm := normalizeGitOrigin(wtGitRemoteURL(filepath.FromSlash(rootSlash)))
	o.cache[rootSlash] = norm
	return norm, nil
}

func (o *wtOriginResolver) allowedOrigins() map[string]bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.refreshLocked(time.Now())
	out := make(map[string]bool, len(o.allowed))
	for k, v := range o.allowed {
		out[k] = v
	}
	return out
}

func (o *wtOriginResolver) baselineProjectPath(rootSlash string) string {
	norm, err := o.originOf(rootSlash)
	if err != nil || norm == "" {
		return ""
	}
	for _, p := range o.ws.Projects {
		if normalizeGitOrigin(wtGitRemoteURL(p.Path)) == norm {
			return p.Path
		}
	}
	return ""
}

// wtDaemonChecker answers "is the owning Multica task still active" by
// matching <task-dir>/.task_owner's task_id against the daemon's active task
// list, refreshing that list at most every 10 seconds.
type wtDaemonChecker struct {
	mu      sync.Mutex
	taskIDs []string
	fetched time.Time
}

func (d *wtDaemonChecker) isActive(rootSlash string) bool {
	taskID := wtTaskOwnerID(taskDirForRoot(rootSlash))
	if taskID == "" {
		return false
	}
	for _, id := range d.snapshot() {
		if id == taskID {
			return true
		}
	}
	return false
}

func (d *wtDaemonChecker) snapshot() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.taskIDs != nil && time.Since(d.fetched) < 10*time.Second {
		return d.taskListLocked()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "multica", "daemon", "status", "--output", "json").Output()
	if err != nil {
		log.Printf("watch-worktrees: multica daemon status unavailable: %v", err)
		d.taskIDs = nil
		d.fetched = time.Now()
		return d.taskListLocked()
	}
	var status struct {
		ActiveTasks []struct {
			TaskID string `json:"task_id"`
		} `json:"active_tasks"`
	}
	if err := json.Unmarshal(out, &status); err != nil {
		log.Printf("watch-worktrees: cannot parse daemon status: %v", err)
		d.taskIDs = nil
		d.fetched = time.Now()
		return d.taskListLocked()
	}
	ids := make([]string, 0, len(status.ActiveTasks))
	for _, t := range status.ActiveTasks {
		ids = append(ids, t.TaskID)
	}
	d.taskIDs = ids
	d.fetched = time.Now()
	return ids
}

func (d *wtDaemonChecker) taskListLocked() []string {
	return append([]string(nil), d.taskIDs...)
}

func wtTaskOwnerID(taskDir string) string {
	if taskDir == "" {
		return ""
	}
	data, err := os.ReadFile(filepath.Join(taskDir, ".task_owner"))
	if err != nil {
		return ""
	}
	var owner struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(data, &owner); err != nil {
		return ""
	}
	return owner.TaskID
}

// wtIndexRunner holds the production reconcile/recycle implementations.
type wtIndexRunner struct {
	ws      *config.Workspace
	origins *wtOriginResolver
}

func (r *wtIndexRunner) openWorktreeStore(ctx context.Context, rootSlash string) (*store.PostgresStore, error) {
	inner, err := store.NewPostgresStore(ctx, r.ws.Store.Postgres.DSN, rootSlash,
		r.ws.Embedder.GetDimensions(), r.ws.Embedder.CacheNamespace())
	if err != nil {
		return nil, fmt.Errorf("failed to open worktree store for %s: %w", rootSlash, err)
	}
	return inner, nil
}

func (r *wtIndexRunner) buildChunkerScanner(rootSlash string) (*indexer.Chunker, *indexer.Scanner, error) {
	// Chunking and ignore rules come from the baseline main checkout's
	// .grepai/config.yaml so a worktree indexes with the same face as the
	// project it mirrors; store/embedder always stay on workspace config.
	rootPath := filepath.FromSlash(rootSlash)
	cfg := config.DefaultConfig()
	if baseline := r.origins.baselineProjectPath(rootSlash); baseline != "" && config.Exists(baseline) {
		loaded, err := config.Load(baseline)
		if err != nil {
			return nil, nil, fmt.Errorf("baseline config %s: %w", baseline, err)
		}
		cfg = loaded
	}
	ignore, err := indexer.NewIgnoreMatcher(rootPath, cfg.Ignore, cfg.ExternalGitignore, cfg.Security.Allow)
	if err != nil {
		return nil, nil, fmt.Errorf("ignore matcher for %s: %w", rootPath, err)
	}
	scanner := indexer.NewScanner(rootPath, ignore).
		WithCustomExtensions(r.ws.Chunking.CustomExtensions).
		WithCustomExtensions(cfg.Chunking.CustomExtensions)
	chunker := indexer.NewChunker(cfg.Chunking.Size, cfg.Chunking.Overlap)
	return chunker, scanner, nil
}

func (r *wtIndexRunner) reconcile(ctx context.Context, rootSlash string) error {
	inner, err := r.openWorktreeStore(ctx, rootSlash)
	if err != nil {
		return err
	}
	defer func() { _ = inner.Close() }()

	emb, err := embedder.NewFromWorkspaceConfig(r.ws)
	if err != nil {
		return fmt.Errorf("failed to create embedder: %w", err)
	}
	defer func() { _ = emb.Close() }()

	chunker, scanner, err := r.buildChunkerScanner(rootSlash)
	if err != nil {
		return err
	}

	wtStore := newWorktreePrefixStore(inner, rootSlash, "workspace:"+r.ws.Name)
	if err := reconcileWorktreeIndex(ctx, wtStore, filepath.FromSlash(rootSlash), emb, chunker, scanner); err != nil {
		return err
	}
	log.Printf("watch-worktrees: reconciled %s", rootSlash)
	return nil
}

func (r *wtIndexRunner) recycle(ctx context.Context, rootSlash string) error {
	inner, err := r.openWorktreeStore(ctx, rootSlash)
	if err != nil {
		return err
	}
	defer func() { _ = inner.Close() }()
	if err := inner.DeleteProjectData(ctx, rootSlash); err != nil {
		return fmt.Errorf("failed to recycle %s: %w", rootSlash, err)
	}
	return nil
}

// validatePruneScanRoot normalizes --prune-all's scan root and refuses
// oversized values: pruning deletes every project row beneath the root, so an
// empty, relative or root path must fail loud instead of wiping the store.
func validatePruneScanRoot(root string) (string, error) {
	trimmed := strings.TrimSpace(root)
	if trimmed == "" {
		return "", fmt.Errorf("--scan-root must not be empty for --prune-all")
	}
	if !filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("--scan-root %q must be an absolute path", trimmed)
	}
	cleaned := filepath.Clean(trimmed)
	if filepath.ToSlash(cleaned) == "/" {
		return "", fmt.Errorf("refusing --scan-root %q: pruning from the filesystem root is not allowed", cleaned)
	}
	return filepath.ToSlash(cleaned), nil
}

// pruneAllWorktreeData deletes every non-workspace project's chunks and
// documents rows whose project id lies strictly inside the scan root. It
// connects with pgx directly (never through NewPostgresStore) so a prune with
// mismatched embedder dimensions can never ALTER the shared vector column.
func pruneAllWorktreeData(ctx context.Context, dsn string, scanRoot string) (int, error) {
	scanRootSlash, err := validatePruneScanRoot(scanRoot)
	if err != nil {
		return 0, err
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return 0, fmt.Errorf("failed to connect for prune: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	rows, err := conn.Query(ctx,
		`SELECT DISTINCT project_id FROM chunks
		 UNION
		 SELECT DISTINCT project_id FROM documents`)
	if err != nil {
		return 0, fmt.Errorf("failed to enumerate projects for prune: %w", err)
	}
	var candidates []string
	for rows.Next() {
		var pid string
		if err := rows.Scan(&pid); err != nil {
			rows.Close()
			return 0, fmt.Errorf("failed to scan project id: %w", err)
		}
		if pid == "" || strings.HasPrefix(pid, "workspace:") {
			continue
		}
		if strings.HasPrefix(pid, scanRootSlash+"/") {
			candidates = append(candidates, pid)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("failed to enumerate projects for prune: %w", err)
	}

	removed := 0
	for _, pid := range candidates {
		// Both deletes share one transaction per project: a partial prune
		// (chunks gone, documents with the ready marker left) would defeat
		// the query gate exactly like a partial recycle would.
		tx, err := conn.Begin(ctx)
		if err != nil {
			return removed, fmt.Errorf("failed to begin prune transaction for %q: %w", pid, err)
		}
		defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

		if _, err := tx.Exec(ctx, `DELETE FROM chunks WHERE project_id = $1`, pid); err != nil {
			return removed, fmt.Errorf("failed to prune chunks for %q: %w", pid, err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM documents WHERE project_id = $1`, pid); err != nil {
			return removed, fmt.Errorf("failed to prune documents for %q: %w", pid, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return removed, fmt.Errorf("failed to commit prune for %q: %w", pid, err)
		}
		log.Printf("watch-worktrees: pruned project %s", pid)
		removed++
	}
	return removed, nil
}

var watchWorktreesCmd = &cobra.Command{
	Use:   "watch-worktrees",
	Short: "Keep per-worktree private indexes in sync for Multica worktree directories",
	Long: `Scan the Multica workspaces root for worktree directories and keep a private
semantic index for each of them (project id = the worktree root path).

Every scan-interval each tracked worktree runs a zero-watermark hash
reconciliation; worktrees whose task ended drop to the idle cadence; a
worktree directory that is confirmed gone twice is recycled from the shared
store. The first completed scan of a worktree writes the __wt_ready__ marker
that grepai_search's worktree mode requires before answering.

Single-instance by construction: the PID lock file lives in the dedicated log
directory, separate from the baseline 'grepai watch' lock.`,
	RunE: runWatchWorktrees,
}

func init() {
	watchWorktreesCmd.Flags().String("workspace", wtDefaultWorkspaceName, "Workspace whose registered projects define the origin allow-list")
	watchWorktreesCmd.Flags().String("scan-root", wtDefaultScanRoot, "Root directory scanned for Multica worktree workdirs")
	watchWorktreesCmd.Flags().Duration("scan-interval", wtScanInterval, "Reconciliation cadence for active worktrees")
	watchWorktreesCmd.Flags().Duration("idle-interval", wtIdleInterval, "Reconciliation cadence for worktrees whose task has ended")
	watchWorktreesCmd.Flags().Duration("confirm-interval", wtConfirmInterval, "Wait before re-checking a vanished worktree directory")
	watchWorktreesCmd.Flags().Int("discovery-rounds", wtDiscoveryRounds, "Consecutive sightings required before adopting a new active worktree")
	watchWorktreesCmd.Flags().String("log-dir", "", "Dedicated log directory for the single-instance PID lock (default: <os log dir>/watch-worktrees)")
	watchWorktreesCmd.Flags().Bool("prune-all", false, "Delete every non-workspace index under --scan-root once, then exit")
	rootCmd.AddCommand(watchWorktreesCmd)
}

func runWatchWorktrees(cmd *cobra.Command, _ []string) error {
	workspaceName, _ := cmd.Flags().GetString("workspace")
	scanRootFlag, _ := cmd.Flags().GetString("scan-root")
	scanInterval, _ := cmd.Flags().GetDuration("scan-interval")
	idleInterval, _ := cmd.Flags().GetDuration("idle-interval")
	confirmInterval, _ := cmd.Flags().GetDuration("confirm-interval")
	discoveryRounds, _ := cmd.Flags().GetInt("discovery-rounds")
	logDirFlag, _ := cmd.Flags().GetString("log-dir")
	pruneAll, _ := cmd.Flags().GetBool("prune-all")

	// Non-positive durations would panic time.NewTicker in the watch loop;
	// reject them before any database connection or PID lock is taken.
	for _, guard := range []struct {
		flag  string
		value time.Duration
	}{
		{"scan-interval", scanInterval},
		{"idle-interval", idleInterval},
		{"confirm-interval", confirmInterval},
	} {
		if guard.value <= 0 {
			return fmt.Errorf("--%s must be a positive duration, got %s", guard.flag, guard.value)
		}
	}

	wsCfg, err := config.LoadWorkspaceConfig()
	if err != nil {
		return fmt.Errorf("failed to load workspace config: %w", err)
	}
	if wsCfg == nil {
		return fmt.Errorf("no workspace config found at ~/.grepai/workspace.yaml")
	}
	ws, err := wsCfg.GetWorkspace(workspaceName)
	if err != nil {
		return fmt.Errorf("workspace %q not found: %w", workspaceName, err)
	}
	if err := config.ValidateWorkspaceBackend(ws); err != nil {
		return err
	}

	if pruneAll {
		removed, err := pruneAllWorktreeData(context.Background(), ws.Store.Postgres.DSN, scanRootFlag)
		if err != nil {
			return fmt.Errorf("prune failed: %w", err)
		}
		log.Printf("watch-worktrees: pruned %d project(s) under %s", removed, filepath.ToSlash(filepath.Clean(strings.TrimSpace(scanRootFlag))))
		return nil
	}

	if ws.Store.Backend != "postgres" {
		return fmt.Errorf("watch-worktrees requires the postgres backend; workspace %q uses %q", ws.Name, ws.Store.Backend)
	}

	logDir := logDirFlag
	if logDir == "" {
		base, err := daemon.GetDefaultLogDir()
		if err != nil {
			return fmt.Errorf("failed to resolve default log dir: %w", err)
		}
		logDir = filepath.Join(base, "watch-worktrees")
	}
	// The PID lock file lives inside this dedicated directory, so the
	// baseline `grepai watch` lock (a different directory) can never collide.
	if err := daemon.WritePIDFile(logDir); err != nil {
		return fmt.Errorf("failed to acquire watch-worktrees PID lock in %s: %w", logDir, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	runner := &wtIndexRunner{ws: ws, origins: newWTOriginResolver(ws)}
	daemonChecker := &wtDaemonChecker{}
	w := &wtWatcher{
		scanRoot:        scanRootFlag,
		scanInterval:    scanInterval,
		idleInterval:    idleInterval,
		confirmInterval: confirmInterval,
		discoveryRounds: discoveryRounds,
		env: wtEnv{
			statFunc:         func(p string) (os.FileInfo, error) { return os.Stat(p) },
			lockHeldFunc:     worktreeTaskLockHeld,
			daemonActiveFunc: daemonChecker.isActive,
			originOfFunc:     runner.origins.originOf,
			allowedOrigins:   runner.origins.allowedOrigins,
			hasProjectData: func(rootSlash string) (bool, error) {
				inner, err := runner.openWorktreeStore(ctx, rootSlash)
				if err != nil {
					return false, err
				}
				defer func() { _ = inner.Close() }()
				stats, err := inner.GetStats(ctx)
				if err != nil {
					return false, err
				}
				return stats.TotalFiles > 0 || stats.TotalChunks > 0, nil
			},
			sleepFunc: func(ctx context.Context, d time.Duration) error {
				timer := time.NewTimer(d)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-timer.C:
					return nil
				}
			},
			nowFunc:       time.Now,
			reconcileFunc: runner.reconcile,
			recycleFunc:   runner.recycle,
			candidatesFunc: func() []string {
				return discoverWorktreeRoots(scanRootFlag)
			},
		},
		tracked:   map[string]*wtTrackState{},
		seenCount: map[string]int{},
	}

	w.rebuildTracked(ctx)
	log.Printf("watch-worktrees: tracking %d worktree(s) under %s", len(w.trackedRoots()), scanRootFlag)

	ticker := time.NewTicker(scanInterval)
	defer ticker.Stop()
	w.round(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-daemon.StopChannel():
			return nil
		case <-ticker.C:
			w.round(ctx)
		}
	}
}
