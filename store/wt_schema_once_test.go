package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestWTSWorktreeSchemaEnsureRunsOncePerProcess covers the H3 schema face:
// within one process, the worktree schema DDL runs once per (DSN, dimensions)
// — a second store open on the same DSN+dimensions must not re-execute it —
// and a different dimensions value is a different key, so its open re-runs
// the ensure. Proven behaviorally: after the registry table is dropped behind
// the process's back, a same-key second open must leave it dropped (the DDL
// is skipped), while a different-key open rebuilds it.
func TestWTSWorktreeSchemaEnsureRunsOncePerProcess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	const dims = 3

	st1, err := NewWorktreePostgresStore(ctx, dsn, "/tmp/see1812-schema/probe", dims, "wt-schema-once")
	if err != nil {
		t.Fatalf("first store open: %v", err)
	}
	defer st1.Close()

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect for drop: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `DROP TABLE IF EXISTS grepai_worktree_registry`); err != nil {
		t.Fatalf("drop registry table: %v", err)
	}

	// Second open on the same DSN+dimensions: the schema must already be
	// ensured for this process, so the dropped table stays dropped.
	st2, err := NewWorktreePostgresStore(ctx, dsn, "/tmp/see1812-schema/probe2", dims, "wt-schema-once")
	if err != nil {
		t.Fatalf("second store open: %v", err)
	}
	defer st2.Close()
	var registry *string
	if err := conn.QueryRow(ctx,
		`SELECT to_regclass('grepai_worktree_registry')::text`).Scan(&registry); err != nil {
		t.Fatalf("read registry table presence: %v", err)
	}
	if registry != nil {
		t.Fatalf("the schema DDL must run once per process per DSN+dimensions, but the second open recreated %s", *registry)
	}

	// A different dimensions value is a different ensure key: its open runs
	// the ensure and rebuilds what was dropped.
	st3, err := NewWorktreePostgresStore(ctx, dsn, "/tmp/see1812-schema/probe3", dims+1, "wt-schema-once")
	if err != nil {
		t.Fatalf("third store open (different dimensions): %v", err)
	}
	defer st3.Close()
	if err := conn.QueryRow(ctx,
		`SELECT to_regclass('grepai_worktree_registry')::text`).Scan(&registry); err != nil {
		t.Fatalf("read registry table presence after re-ensure: %v", err)
	}
	if registry == nil {
		t.Fatal("a different dimensions key must re-run the ensure and rebuild the dropped table")
	}
}
