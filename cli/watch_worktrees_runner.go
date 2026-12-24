package cli

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
)

// wtIndexRunner holds the production reconcile/recycle implementations.
type wtIndexRunner struct {
	ws      *config.Workspace
	origins *wtOriginResolver
	idleTTL time.Duration

	mu          sync.Mutex
	registry    *store.WorktreeRegistry
	registryErr error
}

// registryAccessor lazily opens one shared registry connection so the
// per-second discovery tick, the touch refreshes and the sweep do not churn
// connection pools.
func (r *wtIndexRunner) registryAccessor() (*store.WorktreeRegistry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.registry != nil || r.registryErr != nil {
		return r.registry, r.registryErr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	reg, err := store.NewWorktreeRegistry(ctx, r.ws.Store.Postgres.DSN)
	if err != nil {
		r.registryErr = err
		return nil, err
	}
	r.registry = reg
	return reg, nil
}

// registryStates answers the round loop's pending-detection, data-or-not and
// dispatch priority questions from the small registry table. The bool is
// false when the registry cannot be read at all — the watcher may then fall
// back to (capped) store probes.
func (r *wtIndexRunner) registryStates() (map[string]string, bool) {
	reg, err := r.registryAccessor()
	if err != nil {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	states, err := reg.States(ctx)
	if err != nil {
		log.Printf("watch-worktrees: registry states query failed: %v", err)
		return nil, false
	}
	return states, true
}

// touch refreshes last_used_at for the set of scopes whose owning task is
// still active (the watcher-side "use" signal) in one statement.
func (r *wtIndexRunner) touch(roots []string) error {
	reg, err := r.registryAccessor()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return reg.TouchAll(ctx, roots, time.Now())
}

// rearm re-arms a recycled scope at the task-reactivation adoption point.
func (r *wtIndexRunner) rearm(rootSlash string) error {
	reg, err := r.registryAccessor()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return reg.Rearm(ctx, rootSlash, time.Now())
}

// registryDelete removes a registry row the watcher can never adopt.
func (r *wtIndexRunner) registryDelete(rootSlash string) error {
	reg, err := r.registryAccessor()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return reg.Delete(ctx, rootSlash)
}

// idleSweep implements the 24-hour fallback: every registry scope whose last
// use (query or active task) is older than idleTTL gets its data recycled
// and its registry row flipped to recycled, regardless of whether the
// directory still exists.
func (r *wtIndexRunner) idleSweep(ctx context.Context) error {
	reg, err := r.registryAccessor()
	if err != nil {
		return fmt.Errorf("failed to open registry for idle sweep: %w", err)
	}
	now := time.Now()
	expiry := now.Add(-r.idleTTL)
	ids, err := reg.IdleProjects(ctx, r.idleTTL, now)
	if err != nil {
		return fmt.Errorf("failed to list idle worktrees: %w", err)
	}
	for _, id := range ids {
		inner, err := r.openWorktreeStore(ctx, id)
		if err != nil {
			return err
		}
		err = inner.RecycleIdleProject(ctx, id, expiry, now)
		_ = inner.Close()
		if err != nil {
			return fmt.Errorf("failed to recycle idle worktree %s: %w", id, err)
		}
		log.Printf("watch-worktrees: recycled idle worktree %s (unused for %s)", id, r.idleTTL)
	}
	return nil
}

func (r *wtIndexRunner) openWorktreeStore(ctx context.Context, rootSlash string) (*store.WorktreePostgresStore, error) {
	inner, err := store.NewWorktreePostgresStore(ctx, r.ws.Store.Postgres.DSN, rootSlash,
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
	registry := inner.Registry()
	now := time.Now()

	// Lifecycle bookkeeping: first contact registers the scope as pending.
	// A reconcile is deliberately NOT a "use": refreshing last_used_at here
	// would keep every directory-backed scope forever young and the 24-hour
	// idle sweep would never fire (§SEE-1808 R2 HIGH-2). Re-arm is not this
	// function's job either — a recycled scope that comes due is skipped;
	// re-arm happens only at its two real triggers, the query path and the
	// task-reactivation adoption (§SEE-1808 R2 MEDIUM-4).
	switch state, stateErr := registry.State(ctx, rootSlash); {
	case stateErr != nil:
		return fmt.Errorf("failed to read registry state for %s: %w", rootSlash, stateErr)
	case state == "":
		if err := registry.EnsureEntry(ctx, rootSlash, now); err != nil {
			return fmt.Errorf("failed to register worktree %s: %w", rootSlash, err)
		}
	case state == store.WorktreeStateRecycled:
		log.Printf("watch-worktrees: %s is recycled, skipping reconcile until reused", rootSlash)
		return nil
	}

	// Seed from the baseline before the first reconcile: an INSERT..SELECT
	// inside Postgres copies the vectors verbatim (no network, no embedder),
	// and the seeded document hashes make the indexer skip every unchanged
	// file. The seeded marker keeps this a one-time cost per worktree.
	if seeded, err := wtStore.GetDocument(ctx, wtSeededMarkerRel); err != nil {
		return fmt.Errorf("failed to check seed marker for %s: %w", rootSlash, err)
	} else if seeded == nil {
		if entry := r.origins.baselineProjectEntry(rootSlash); entry != nil {
			prefix := r.ws.Name + "/" + entry.Name + "/"
			chunkN, docN, seedErr := inner.SeedFromBaseline(ctx, "workspace:"+r.ws.Name, prefix)
			if seedErr != nil {
				return fmt.Errorf("failed to seed %s from baseline: %w", rootSlash, seedErr)
			}
			log.Printf("watch-worktrees: seeded %s from baseline prefix %s (%d chunks, %d docs)", rootSlash, prefix, chunkN, docN)
			marker := store.Document{
				Path:     wtSeededMarkerRel,
				Hash:     wtSeededMarkerHash,
				ModTime:  time.Now(),
				ChunkIDs: []string{},
			}
			if err := wtStore.SaveDocument(ctx, marker); err != nil {
				return fmt.Errorf("failed to write seed marker for %s: %w", rootSlash, err)
			}
		} else {
			log.Printf("watch-worktrees: no baseline project matches %s origin, skipping seed", rootSlash)
		}
	}

	ready, err := reconcileWorktreeIndex(ctx, wtStore, filepath.FromSlash(rootSlash), emb, chunker, scanner)
	if err != nil {
		return err
	}
	if ready {
		if err := registry.SetState(ctx, rootSlash, store.WorktreeStateReady, time.Now()); err != nil {
			return fmt.Errorf("failed to mark worktree %s ready: %w", rootSlash, err)
		}
	}
	log.Printf("watch-worktrees: reconciled %s (ready: %v)", rootSlash, ready)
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

// pruneAllWorktreeData deletes every non-workspace project's rows in the
// dedicated worktree tables (chunks, documents and the registry row) whose
// project id lies strictly inside the scan root. It connects with pgx
// directly and never creates the dimension-carrying chunk table: on a
// database where the worktree tables don't exist there is nothing to prune.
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

	var chunksTable, docsTable, regTable string
	if err := conn.QueryRow(ctx,
		`SELECT COALESCE(to_regclass('public.grepai_worktree_chunks')::text, ''),
		        COALESCE(to_regclass('public.grepai_worktree_documents')::text, ''),
		        COALESCE(to_regclass('public.grepai_worktree_registry')::text, '')`,
	).Scan(&chunksTable, &docsTable, &regTable); err != nil {
		return 0, fmt.Errorf("failed to check worktree tables for prune: %w", err)
	}
	if chunksTable == "" && docsTable == "" {
		return 0, nil
	}

	rows, err := conn.Query(ctx,
		`SELECT DISTINCT project_id FROM grepai_worktree_chunks
		 UNION
		 SELECT DISTINCT project_id FROM grepai_worktree_documents`)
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
		if err := pruneOneWorktreeProject(ctx, conn, pid, regTable != ""); err != nil {
			return removed, err
		}
		log.Printf("watch-worktrees: pruned project %s", pid)
		removed++
	}
	return removed, nil
}

// pruneOneWorktreeProject commits one project's prune inside its own scope.
// The three deletes share one transaction per project: a partial prune
// (data gone, registry row left) would leave the lifecycle state machine
// claiming a scope whose index rows are already deleted.
func pruneOneWorktreeProject(ctx context.Context, conn *pgx.Conn, pid string, hasRegistry bool) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin prune transaction for %q: %w", pid, err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	if _, err := tx.Exec(ctx, `DELETE FROM grepai_worktree_chunks WHERE project_id = $1`, pid); err != nil {
		return fmt.Errorf("failed to prune chunks for %q: %w", pid, err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM grepai_worktree_documents WHERE project_id = $1`, pid); err != nil {
		return fmt.Errorf("failed to prune documents for %q: %w", pid, err)
	}
	if hasRegistry {
		if _, err := tx.Exec(ctx, `DELETE FROM grepai_worktree_registry WHERE project_id = $1`, pid); err != nil {
			return fmt.Errorf("failed to prune registry row for %q: %w", pid, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit prune for %q: %w", pid, err)
	}
	return nil
}
