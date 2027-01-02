package store

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// see1827HardenDSN returns the isolated loopback test DSN for the harden
// subtests that need a live store, refusing the shared-DSN override the rest
// of SEE-1827 forbids.
func see1827HardenDSN(t *testing.T) string {
	t.Helper()
	if os.Getenv("GREPAI_POSTGRES_TEST_ALLOW_SHARED_DSN") != "" {
		t.Fatal("GREPAI_POSTGRES_TEST_ALLOW_SHARED_DSN must not be set for SEE-1827 harden tests")
	}
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	return dsn
}

// TestSEE1827HardenReadStoreCtorErrorBranches closes the store-package
// statement-coverage gap tidy registered under §SPEC-007: the error and
// success branches of the SEE-1827 read constructors were only exercised by
// cross-package mcp tests, leaving store's own-test coverage below baseline.
func TestSEE1827HardenReadStoreCtorErrorBranches(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("malformed DSN fails before any connection attempt", func(t *testing.T) {
		bad := "grepai-harden-not-a-valid-dsn"
		if _, err := NewPostgresReadStore(ctx, bad, "p", 3); err == nil {
			t.Fatal("NewPostgresReadStore must fail on a malformed DSN")
		} else if !strings.Contains(err.Error(), "failed to connect to postgres") {
			t.Fatalf("unexpected error shape: %v", err)
		}
		if _, err := NewWorktreePostgresReadStore(ctx, bad, "/wt", 3); err == nil {
			t.Fatal("NewWorktreePostgresReadStore must fail on a malformed DSN")
		}
		if _, err := NewPostgresStore(ctx, bad, "p", 3); err == nil {
			t.Fatal("NewPostgresStore must fail on a malformed DSN")
		}
		if _, err := NewWorktreePostgresStore(ctx, bad, "/wt", 3); err == nil {
			t.Fatal("NewWorktreePostgresStore must fail on a malformed DSN")
		}
	})

	t.Run("unreachable loopback port fails the read constructors", func(t *testing.T) {
		dead := "postgres://pgtest@127.0.0.1:1/grepai_test_harden?sslmode=disable&connect_timeout=2"
		if _, err := NewPostgresReadStore(ctx, dead, "p", 3); err == nil {
			t.Fatal("NewPostgresReadStore must fail on an unreachable DSN")
		}
		if _, err := NewWorktreePostgresReadStore(ctx, dead, "/wt", 3); err == nil {
			t.Fatal("NewWorktreePostgresReadStore must fail on an unreachable DSN")
		}
	})

	t.Run("unreachable loopback port fails the write constructors", func(t *testing.T) {
		dead := "postgres://pgtest@127.0.0.1:1/grepai_test_harden?sslmode=disable&connect_timeout=2"
		if _, err := NewPostgresStore(ctx, dead, "p", 3); err == nil {
			t.Fatal("NewPostgresStore must fail on an unreachable DSN")
		}
		if _, err := NewWorktreePostgresStore(ctx, dead, "/wt", 3); err == nil {
			t.Fatal("NewWorktreePostgresStore must fail on an unreachable DSN")
		}
	})

	t.Run("read constructors succeed against the isolated store", func(t *testing.T) {
		dsn := see1827HardenDSN(t)
		ro, err := NewPostgresReadStore(ctx, dsn, "see1827-harden-ro", 3)
		if err != nil {
			t.Fatalf("NewPostgresReadStore on isolated DSN: %v", err)
		}
		ro.Close()
		wro, err := NewWorktreePostgresReadStore(ctx, dsn, "/see1827-harden/wt", 3)
		if err != nil {
			t.Fatalf("NewWorktreePostgresReadStore on isolated DSN: %v", err)
		}
		wro.Close()
	})
}
