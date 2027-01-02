package mcp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// see1827ReproDSNGuard enforces the isolated-loopback contract for the repro
// harness without dialing anything: loopback IP literal, database name prefixed
// grepai_test_ (never grepai), postgres scheme, and no shared-DSN override.
func see1827ReproDSNGuard(dsn, allowSharedEnv string) error {
	if allowSharedEnv != "" {
		return errors.New("GREPAI_POSTGRES_TEST_ALLOW_SHARED_DSN is forbidden for SEE-1827 repro")
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return fmt.Errorf("unparseable DSN: %w", err)
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return fmt.Errorf("DSN scheme must be postgres/postgresql, got %q", u.Scheme)
	}
	host := u.Hostname()
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("DSN host %q is not a loopback IP literal; refusing", host)
	}
	db := strings.TrimPrefix(u.Path, "/")
	if db == "grepai" || !strings.HasPrefix(db, "grepai_test_") {
		return fmt.Errorf("database %q must start with grepai_test_ and not be grepai", db)
	}
	return nil
}

func TestSEE1827ReproGuard(t *testing.T) {
	for _, bad := range []string{
		"postgres://u@192.168.1.210:5435/grepai_test_x",
		"postgres://u@10.0.0.7:5432/grepai_test_x",
		"postgres://u@0.0.0.210:5432/grepai_test_x",
		"postgres://u@localhost:5432/grepai_test_x",
		"postgres://u@127.0.0.1:5432/grepai",
		"postgres://u@127.0.0.1:5432/other_db",
		"mysql://u@127.0.0.1:3306/grepai_test_x",
		"not a url at all: ::",
	} {
		if err := see1827ReproDSNGuard(bad, ""); err == nil {
			t.Errorf("guard accepted forbidden DSN %q", bad)
		}
	}
	if err := see1827ReproDSNGuard("postgres://u@127.0.0.1:5432/grepai_test_ok", "1"); err == nil {
		t.Error("guard must reject non-empty GREPAI_POSTGRES_TEST_ALLOW_SHARED_DSN")
	}
	if err := see1827ReproDSNGuard("postgres://pgtest@127.0.0.1:55438/grepai_test_ok?sslmode=disable", ""); err != nil {
		t.Errorf("guard rejected valid loopback test DSN: %v", err)
	}

	// Non-loopback GREPAI_POSTGRES_TEST_DSN (the SPEC-003 second gate command)
	// must be refused by the repro gate BEFORE any TCP dial happens.
	envDSN := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if envDSN != "" && see1827ReproDSNGuard(envDSN, "") != nil {
		start := time.Now()
		err := see1827GuardReproOpenCheck(envDSN)
		if err == nil {
			t.Fatalf("repro open check must refuse non-loopback env DSN %q", envDSN)
		}
		if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
			t.Fatalf("guard rejection took %v; must reject before dialing", elapsed)
		}
	}
	// Unroutable TEST-NET-1 address: if guard failed open, dial would block.
	start := time.Now()
	if err := see1827GuardReproOpenCheck("postgres://u@192.0.2.123:5432/grepai_test_unreachable"); err == nil {
		t.Error("TEST-NET-1 non-loopback DSN must be refused")
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatal("guard took too long: must not attempt network dial")
	}
}

// see1827GuardReproOpenCheck is the pre-dial check used before opening any
// repro connection or restarting any cluster.
func see1827GuardReproOpenCheck(dsn string) error {
	return see1827ReproDSNGuard(dsn, os.Getenv("GREPAI_POSTGRES_TEST_ALLOW_SHARED_DSN"))
}

func see1827ReproBaseDSN(t *testing.T) string {
	t.Helper()
	if os.Getenv("GREPAI_SEE1827_REPRO") != "1" {
		t.Skip("GREPAI_SEE1827_REPRO is not 1; skipping explicit SEE-1827 repro benchmarks")
	}
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if err := see1827GuardReproOpenCheck(dsn); err != nil {
		t.Fatalf("SEE-1827 repro refuses GREPAI_POSTGRES_TEST_DSN: %v", err)
	}
	return dsn
}

// reproCluster wraps a disposable loopback PG instance that Repro is allowed
// to restart for cold-cache and shared_buffers measurements. It refuses to
// manage clusters whose data_directory is outside /tmp.
type reproCluster struct {
	baseDSN        string
	bindir         string
	libdir         string
	dataDir        string
	logPath        string
	port           string
	listenAddr     string
	socketDir      string
	origSB         string
	extraCacheDirs []string
}

func newReproCluster(t *testing.T, baseDSN string) *reproCluster {
	t.Helper()
	if err := see1827GuardReproOpenCheck(baseDSN); err != nil {
		t.Fatalf("cluster DSN guard: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("connect for cluster discovery: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	c := &reproCluster{baseDSN: baseDSN, logPath: filepath.Join(os.TempDir(), "see1827-repro-pg.log")}
	var isSuper bool
	var isRecovery bool
	rows, err := conn.Query(ctx, `SELECT current_setting('data_directory'), current_setting('port'),
		current_setting('listen_addresses'), current_setting('unix_socket_directories'),
		current_setting('shared_buffers'), (SELECT rolsuper FROM pg_roles WHERE rolname = current_user), pg_is_in_recovery()`)
	if err != nil {
		t.Fatalf("query pg_settings: %v", err)
	}
	if rows.Next() {
		if err := rows.Scan(&c.dataDir, &c.port, &c.listenAddr, &c.socketDir, &c.origSB, &isSuper, &isRecovery); err != nil {
			rows.Close()
			t.Fatalf("scan cluster settings: %v", err)
		}
	}
	rows.Close()
	if !isSuper || isRecovery {
		t.Fatalf("repro requires superuser non-replica loopback PG (super=%v recovery=%v)", isSuper, isRecovery)
	}
	cleanData := filepath.Clean(c.dataDir)
	if !strings.HasPrefix(cleanData, "/tmp/") {
		t.Fatalf("refusing to restart PG data_directory %q: must be a /tmp/... temporary sandbox", c.dataDir)
	}
	c.dataDir = cleanData
	c.logPath = filepath.Join(filepath.Dir(c.dataDir), "see1827-pg-restart.log")
	if err := conn.QueryRow(ctx, `SELECT setting FROM pg_config WHERE name='BINDIR'`).Scan(&c.bindir); err != nil {
		t.Fatalf("read BINDIR: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT setting FROM pg_config WHERE name='PKGLIBDIR'`).Scan(&c.libdir); err != nil {
		t.Fatalf("read PKGLIBDIR: %v", err)
	}
	pgCtl := filepath.Join(c.bindir, "pg_ctl")
	if st, err := os.Stat(pgCtl); err != nil || st.Mode()&0o111 == 0 {
		t.Fatalf("pg_ctl not executable at %s (err=%v)", pgCtl, err)
	}
	c.tCleanupRegistered(t)
	return c
}

func (c *reproCluster) tCleanupRegistered(t *testing.T) {
	t.Cleanup(func() {
		c.restoreOriginal()
	})
}

func (c *reproCluster) restoreOriginal() {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	if !c.isRunning(ctx) {
		_ = c.runPGCtl(ctx, "start", "-D", c.dataDir, "-w", "-t", "90", "-l", c.logPath, "-o", c.optsFor(c.origSB))
	}
	if conn, err := c.connectAdmin(ctx, "postgres"); err == nil {
		_, _ = conn.Exec(ctx, `ALTER SYSTEM RESET shared_buffers`)
		_ = conn.Close(ctx)
	}
	_ = c.restartWithBuffers(ctx, c.origSB, false)
}

func (c *reproCluster) adminDSN(dbName string) string {
	u, err := url.Parse(c.baseDSN)
	if err != nil {
		return c.baseDSN
	}
	u.Path = "/" + dbName
	q := u.Query()
	q.Del("search_path")
	q.Set("sslmode", "disable")
	u.RawQuery = q.Encode()
	return u.String()
}

func (c *reproCluster) connectAdmin(ctx context.Context, dbName string) (*pgx.Conn, error) {
	return pgx.Connect(ctx, c.adminDSN(dbName))
}

func (c *reproCluster) setSharedBuffers(ctx context.Context, sb string) error {
	conn, err := c.connectAdmin(ctx, "postgres")
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	_, err = conn.Exec(ctx, fmt.Sprintf(`ALTER SYSTEM SET shared_buffers = '%s'`, sb))
	return err
}

func (c *reproCluster) runPGCtl(ctx context.Context, args ...string) error {
	pgCtl := filepath.Join(c.bindir, "pg_ctl")
	cmd := exec.CommandContext(ctx, pgCtl, args...)
	cmd.Env = append(os.Environ(), "LD_LIBRARY_PATH="+c.libdir, "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("pg_ctl %s failed: %w\n%s", strings.Join(args, " "), err, out)
	}
	return nil
}

func (c *reproCluster) isRunning(ctx context.Context) bool {
	err := c.runPGCtl(ctx, "status", "-D", c.dataDir)
	return err == nil
}

func (c *reproCluster) optsFor(sharedBuffers string) string {
	s := fmt.Sprintf(`-p %s -h 127.0.0.1 -c listen_addresses='127.0.0.1' -c max_connections=120 -c shared_buffers='%s'`,
		c.port, sharedBuffers)
	if c.socketDir != "" {
		s += fmt.Sprintf(` -k '%s'`, c.socketDir)
	}
	return s
}

func (c *reproCluster) restartWithBuffers(ctx context.Context, sb string, dropOS bool) error {
	if err := c.setSharedBuffers(ctx, sb); err != nil {
		return fmt.Errorf("ALTER SYSTEM shared_buffers=%s: %w", sb, err)
	}
	if c.isRunning(ctx) {
		if err := c.runPGCtl(ctx, "stop", "-D", c.dataDir, "-m", "fast", "-w", "-t", "90"); err != nil {
			return err
		}
	}
	if dropOS {
		dirs := []string{
			filepath.Join(c.dataDir, "base"),
			filepath.Join(c.dataDir, "global"),
			filepath.Join(c.dataDir, "pg_wal"),
		}
		dirs = append(dirs, c.extraCacheDirs...)
		files, err := see1827DropOSPageCache(dirs)
		if err != nil {
			return fmt.Errorf("drop OS page cache after %d files: %w", files, err)
		}
	}
	if err := c.runPGCtl(ctx, "start", "-D", c.dataDir, "-w", "-t", "90", "-l", c.logPath, "-o", c.optsFor(sb)); err != nil {
		return err
	}
	return c.verifyBuffers(ctx, sb)
}

func (c *reproCluster) verifyBuffers(ctx context.Context, sb string) error {
	conn, err := c.connectAdmin(ctx, "postgres")
	if err != nil {
		return fmt.Errorf("post-restart admin connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var gotPort string
	var sbMatch bool
	if err := conn.QueryRow(ctx, `SELECT current_setting('port'), pg_size_bytes(current_setting('shared_buffers')) = pg_size_bytes($1)`, sb).Scan(&gotPort, &sbMatch); err != nil {
		return err
	}
	if !sbMatch || gotPort != c.port {
		return fmt.Errorf("post-restart mismatch: shared_buffers match=%v (want %s) port=%s (want %s)", sbMatch, sb, gotPort, c.port)
	}
	return nil
}
