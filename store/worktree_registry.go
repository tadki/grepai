package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Worktree lifecycle states (§SEE-1808 D7): pending = adopted but not yet
// seeded+reconciled; ready = __wt_ready__ present and queryable; recycled =
// data cleared by the 24-hour idle sweep, rebuildable on next use. A
// directory-confirmed-vanished recycle deletes the row entirely.
const (
	WorktreeStatePending  = "pending"
	WorktreeStateReady    = "ready"
	WorktreeStateRecycled = "recycled"
)

// WorktreeRegistry is the lifecycle bookkeeping for worktree scopes: one row
// per worktree project id. Both writers refresh last_used_at — the MCP server
// on every query it receives for the scope, and watch-worktrees each round
// for worktrees whose owning task is still active — so the idle sweep only
// recycles scopes nobody used for the whole TTL.
type WorktreeRegistry struct {
	pool *pgxpool.Pool
}

func NewWorktreeRegistry(ctx context.Context, dsn string) (*WorktreeRegistry, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}
	// Only the registry table: the data tables' vector column is dimensioned
	// by the store's embedder config, which a registry-only accessor does not
	// know — creating it here could lock in the wrong dimension.
	if err := ensureWorktreeRegistryTable(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return &WorktreeRegistry{pool: pool}, nil
}

func (r *WorktreeRegistry) Close() error {
	r.pool.Close()
	return nil
}

// Get returns the registry entry for a project id, or nil when absent.
func (r *WorktreeRegistry) Get(ctx context.Context, projectID string) (*WorktreeRegistryEntry, error) {
	var e WorktreeRegistryEntry
	err := r.pool.QueryRow(ctx,
		fmt.Sprintf(`SELECT project_id, state, last_used_at, updated_at FROM %s WHERE project_id = $1`, WorktreeRegistryTable),
		projectID,
	).Scan(&e.ProjectID, &e.State, &e.LastUsedAt, &e.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read worktree registry entry for %q: %w", projectID, err)
	}
	return &e, nil
}

// State returns a scope's lifecycle state, or "" when the scope has no row.
func (r *WorktreeRegistry) State(ctx context.Context, projectID string) (string, error) {
	e, err := r.Get(ctx, projectID)
	if err != nil {
		return "", err
	}
	if e == nil {
		return "", nil
	}
	return e.State, nil
}

// States returns every registry entry as project id -> state.
func (r *WorktreeRegistry) States(ctx context.Context) (map[string]string, error) {
	rows, err := r.pool.Query(ctx,
		fmt.Sprintf(`SELECT project_id, state FROM %s`, WorktreeRegistryTable),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list worktree registry states: %w", err)
	}
	defer rows.Close()

	out := make(map[string]string)
	for rows.Next() {
		var id, state string
		if err := rows.Scan(&id, &state); err != nil {
			return nil, fmt.Errorf("failed to scan worktree registry state: %w", err)
		}
		out[id] = state
	}
	return out, rows.Err()
}

// EnsureEntry inserts the pending row for a first-seen scope; existing rows
// (any state) are left untouched.
func (r *WorktreeRegistry) EnsureEntry(ctx context.Context, projectID string, now time.Time) error {
	_, err := r.pool.Exec(ctx,
		fmt.Sprintf(`INSERT INTO %s (project_id, state, last_used_at, updated_at)
		VALUES ($1, $2, $3, $3)
		ON CONFLICT (project_id) DO NOTHING`, WorktreeRegistryTable),
		projectID, WorktreeStatePending, now,
	)
	if err != nil {
		return fmt.Errorf("failed to ensure worktree registry entry for %q: %w", projectID, err)
	}
	return nil
}

// Touch refreshes last_used_at on an existing row; a missing row stays
// missing (first contact goes through EnsureEntry).
func (r *WorktreeRegistry) Touch(ctx context.Context, projectID string, now time.Time) error {
	_, err := r.pool.Exec(ctx,
		fmt.Sprintf(`UPDATE %s SET last_used_at = $2, updated_at = $2 WHERE project_id = $1`, WorktreeRegistryTable),
		projectID, now,
	)
	if err != nil {
		return fmt.Errorf("failed to touch worktree registry entry for %q: %w", projectID, err)
	}
	return nil
}

// SetState transitions a scope's lifecycle state (pending -> ready after a
// clean reconcile; recycled after the idle sweep; pending again when a
// recycled scope is queried or its task reactivates).
func (r *WorktreeRegistry) SetState(ctx context.Context, projectID, state string, now time.Time) error {
	_, err := r.pool.Exec(ctx,
		fmt.Sprintf(`UPDATE %s SET state = $2, updated_at = $3 WHERE project_id = $1`, WorktreeRegistryTable),
		projectID, state, now,
	)
	if err != nil {
		return fmt.Errorf("failed to set worktree registry state for %q: %w", projectID, err)
	}
	return nil
}

// Delete removes a scope's registry row (directory-confirmed-vanished recycle).
func (r *WorktreeRegistry) Delete(ctx context.Context, projectID string) error {
	_, err := r.pool.Exec(ctx,
		fmt.Sprintf(`DELETE FROM %s WHERE project_id = $1`, WorktreeRegistryTable),
		projectID,
	)
	if err != nil {
		return fmt.Errorf("failed to delete worktree registry row for %q: %w", projectID, err)
	}
	return nil
}

// IdleProjects returns the project ids whose last use is older than idleTTL
// and whose state is still pending or ready — the 24-hour fallback sweep's
// candidates. Recycled scopes are already data-free and never re-listed.
func (r *WorktreeRegistry) IdleProjects(ctx context.Context, idleTTL time.Duration, now time.Time) ([]string, error) {
	rows, err := r.pool.Query(ctx,
		fmt.Sprintf(`SELECT project_id FROM %s
		WHERE state IN ($1, $2) AND last_used_at < $3`, WorktreeRegistryTable),
		WorktreeStatePending, WorktreeStateReady, now.Add(-idleTTL),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list idle worktrees: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("failed to scan idle worktree id: %w", err)
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// WorktreeRegistryEntry is one row of the lifecycle registry.
type WorktreeRegistryEntry struct {
	ProjectID  string
	State      string
	LastUsedAt time.Time
	UpdatedAt  time.Time
}
