package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
)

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
		if err := pruneOneWorktreeProject(ctx, conn, pid); err != nil {
			return removed, err
		}
		log.Printf("watch-worktrees: pruned project %s", pid)
		removed++
	}
	return removed, nil
}

// pruneOneWorktreeProject commits one project's prune inside its own scope.
// Both deletes share one transaction per project: a partial prune
// (chunks gone, documents with the ready marker left) would defeat
// the query gate exactly like a partial recycle would.
func pruneOneWorktreeProject(ctx context.Context, conn *pgx.Conn, pid string) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin prune transaction for %q: %w", pid, err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	if _, err := tx.Exec(ctx, `DELETE FROM chunks WHERE project_id = $1`, pid); err != nil {
		return fmt.Errorf("failed to prune chunks for %q: %w", pid, err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM documents WHERE project_id = $1`, pid); err != nil {
		return fmt.Errorf("failed to prune documents for %q: %w", pid, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit prune for %q: %w", pid, err)
	}
	return nil
}
