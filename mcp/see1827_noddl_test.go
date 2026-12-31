package mcp

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

// see1827RequireLoopbackDSN guards every SEE-1827 DB test so a mispointed DSN can
// never touch a shared or non-loopback database. Unlike the legacy tests it never
// accepts GREPAI_POSTGRES_TEST_ALLOW_SHARED_DSN.
func see1827RequireLoopbackDSN(t *testing.T) string {
	t.Helper()
	if os.Getenv("GREPAI_POSTGRES_TEST_ALLOW_SHARED_DSN") != "" {
		t.Fatal("GREPAI_POSTGRES_TEST_ALLOW_SHARED_DSN must not be set for SEE-1827 tests")
	}
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	if err := see1827ValidateIsolatedDSN(dsn); err != nil {
		t.Fatalf("refusing GREPAI_POSTGRES_TEST_DSN for SEE-1827 tests: %v", err)
	}
	return dsn
}

func see1827ValidateIsolatedDSN(dsn string) error {
	u, err := url.Parse(dsn)
	if err != nil {
		return err
	}
	host := u.Hostname()
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return &net.AddrError{Err: "DSN host must be a loopback IP literal", Addr: host}
	}
	db := strings.TrimPrefix(u.Path, "/")
	if !strings.HasPrefix(db, "grepai_test_") || db == "grepai" {
		return &net.AddrError{Err: "database name must start with grepai_test_", Addr: db}
	}
	return nil
}

// see1827WithDSNParams rewrites host/port (proxy address) and sets search_path so
// tests never share public.chunks dimensions or rows with concurrent packages.
func see1827WithDSNParams(t *testing.T, dsn, hostPort, searchPath string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse DSN: %v", err)
	}
	if hostPort != "" {
		u.Host = hostPort
	}
	q := u.Query()
	q.Set("sslmode", "disable")
	if searchPath != "" {
		q.Set("search_path", searchPath)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func see1827CreateSchema(t *testing.T, baseDSN, schema string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	// Keep pgvector in public so dropping a per-test schema never CASCADE-drops
	// the shared extension underneath concurrent package test binaries.
	if _, err := conn.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS vector SCHEMA public`); err != nil {
		t.Fatalf("ensure vector extension in public: %v", err)
	}
	if _, err := conn.Exec(ctx, `DROP SCHEMA IF EXISTS `+schema+` CASCADE`); err != nil {
		t.Fatalf("pre-drop schema %s: %v", schema, err)
	}
	if _, err := conn.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		c, err := pgx.Connect(cctx, baseDSN)
		if err != nil {
			t.Errorf("cleanup admin connect: %v", err)
			return
		}
		defer func() { _ = c.Close(cctx) }()
		if _, err := c.Exec(cctx, `DROP SCHEMA IF EXISTS `+schema+` CASCADE`); err != nil {
			t.Errorf("cleanup drop schema %s: %v", schema, err)
		}
	})
}

// see1827HasDDL reports whether a SQL string sent to Postgres carries any DDL
// (ALTER/CREATE/DROP/TRUNCATE or a DO block, which can wrap DDL in EXECUTE strings).
func see1827HasDDL(query string) bool {
	tokens, hasDO := see1827LexSQL(query)
	if hasDO {
		return true
	}
	for _, tok := range tokens {
		switch tok {
		case "alter", "create", "drop", "truncate":
			return true
		}
	}
	return false
}

func see1827LexSQL(q string) ([]string, bool) {
	var tokens []string
	isDO := false
	for i, n := 0, len(q); i < n; {
		c := q[i]
		next, tok, ok := see1827ScanToken(q, i)
		switch {
		case c == '-' && i+1 < n && q[i+1] == '-':
			i = see1827SkipLineComment(q, i+2)
		case c == '/' && i+1 < n && q[i+1] == '*':
			i = see1827SkipBlockComment(q, i+2)
		case c == '\'' || c == '"':
			i = see1827SkipQuoted(q, i+1, c)
		case c == '$':
			i = see1827SkipDollarQuote(q, i)
		case ok:
			i = next
			if tok == "do" && len(tokens) == 0 {
				isDO = true
			}
			tokens = append(tokens, tok)
		default:
			i++
		}
	}
	return tokens, isDO
}

func see1827ScanToken(q string, i int) (int, string, bool) {
	if !isIdentStart(q[i]) {
		return i, "", false
	}
	j := i + 1
	for j < len(q) && isIdentPart(q[j]) {
		j++
	}
	return j, strings.ToLower(q[i:j]), true
}

func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9') || c == '$'
}

func see1827SkipLineComment(q string, i int) int {
	for i < len(q) && q[i] != '\n' {
		i++
	}
	return i
}

func see1827SkipBlockComment(q string, i int) int {
	depth := 1
	for i < len(q) && depth > 0 {
		if i+1 < len(q) && q[i] == '/' && q[i+1] == '*' {
			depth++
			i += 2
		} else if i+1 < len(q) && q[i] == '*' && q[i+1] == '/' {
			depth--
			i += 2
		} else {
			i++
		}
	}
	return i
}

func see1827SkipQuoted(q string, i int, quote byte) int {
	for i < len(q) {
		if q[i] == quote {
			if i+1 < len(q) && q[i+1] == quote {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return i
}

func see1827SkipDollarQuote(q string, i int) int {
	j := i + 1
	for j < len(q) && q[j] != '$' && isIdentPart(q[j]) {
		j++
	}
	if j >= len(q) || q[j] != '$' {
		return i + 1
	}
	delim := q[i : j+1]
	end := strings.Index(q[j+1:], delim)
	if end < 0 {
		return len(q)
	}
	return j + 1 + end + len(delim)
}

// sqlTapProxy sits between the test DSN and loopback Postgres and records every
// SQL string on the wire (Query, Parse, and cache-hit Execute via Bind) before
// forwarding it, so assertions observe what Postgres actually receives.
type sqlTapProxy struct {
	ln     net.Listener
	target string
	done   chan struct{}
	once   sync.Once
	mu     sync.Mutex
	stmts  []string
	conns  int
}

func startSQLTapProxy(t *testing.T, dsn string) (*sqlTapProxy, string) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse DSN: %v", err)
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen proxy: %v", err)
	}
	p := &sqlTapProxy{ln: ln, target: net.JoinHostPort(u.Hostname(), port), done: make(chan struct{})}
	go p.acceptLoop()
	t.Cleanup(p.close)
	return p, ln.Addr().String()
}

func (p *sqlTapProxy) acceptLoop() {
	defer close(p.done)
	for {
		conn, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		p.conns++
		p.mu.Unlock()
		go p.serveConn(conn)
	}
}

func (p *sqlTapProxy) mark() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.stmts), p.conns
}

func (p *sqlTapProxy) since(mark, connMark int) ([]string, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := append([]string(nil), p.stmts[mark:]...)
	return out, p.conns - connMark
}

func (p *sqlTapProxy) close() {
	p.once.Do(func() {
		_ = p.ln.Close()
		<-p.done
	})
}

func (p *sqlTapProxy) serveConn(client net.Conn) {
	defer func() { _ = client.Close() }()
	backend, err := net.DialTimeout("tcp", p.target, 10*time.Second)
	if err != nil {
		return
	}
	defer func() { _ = backend.Close() }()

	br := bufio.NewReaderSize(client, 64*1024)
	if !p.forwardStartup(client, backend, br) {
		return
	}
	go func() {
		_, _ = io.Copy(client, backend)
		_ = client.Close()
	}()

	states := make(map[string]string)
	portals := make(map[string]string)
	for {
		frame, err := readPGFrame(br)
		if err != nil {
			return
		}
		p.inspectFrame(frame, states, portals)
		if _, err := backend.Write(frame); err != nil {
			return
		}
	}
}

func (p *sqlTapProxy) forwardStartup(client net.Conn, backend net.Conn, br *bufio.Reader) bool {
	for {
		hdr := make([]byte, 4)
		if _, err := io.ReadFull(br, hdr); err != nil {
			return false
		}
		length := binary.BigEndian.Uint32(hdr)
		if length < 8 || length > 1<<20 {
			return false
		}
		rest := make([]byte, int64(length)-4)
		if _, err := io.ReadFull(br, rest); err != nil {
			return false
		}
		code := binary.BigEndian.Uint32(rest[:4])
		if _, err := backend.Write(append(hdr, rest...)); err != nil {
			return false
		}
		if code == 80877103 { // SSLRequest: relay single-byte S/N reply
			resp := make([]byte, 1)
			if _, err := io.ReadFull(backend, resp); err != nil {
				return false
			}
			if _, err := client.Write(resp); err != nil {
				return false
			}
			continue
		}
		return true
	}
}

func readPGFrame(br *bufio.Reader) ([]byte, error) {
	hdr := make([]byte, 5)
	if _, err := io.ReadFull(br, hdr); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(hdr[1:5])
	if length < 4 || length > 64<<20 {
		return nil, errors.New("invalid pg frame length")
	}
	payload := make([]byte, int64(length)-4)
	if _, err := io.ReadFull(br, payload); err != nil {
		return nil, err
	}
	return append(hdr, payload...), nil
}

func (p *sqlTapProxy) inspectFrame(frame []byte, states, portals map[string]string) {
	if len(frame) < 5 {
		return
	}
	body := frame[5:]
	switch frame[0] {
	case 'Q':
		p.addSQL(cstr(body))
	case 'P':
		name, rest := nextCString(body)
		query := cstr(rest)
		states[name] = query
		p.addSQL(query)
	case 'B':
		portal, rest := nextCString(body)
		stmt, _ := nextCString(rest)
		portals[portal] = stmt
	case 'E':
		portal := cstr(body)
		if sqlText, ok := states[portals[portal]]; ok {
			p.addSQL(sqlText)
		}
	}
}

func (p *sqlTapProxy) addSQL(s string) {
	if s == "" {
		return
	}
	p.mu.Lock()
	p.stmts = append(p.stmts, s)
	p.mu.Unlock()
}

func cstr(b []byte) string {
	if idx := indexByte(b, 0); idx >= 0 {
		return string(b[:idx])
	}
	return string(b)
}

func nextCString(b []byte) (string, []byte) {
	if idx := indexByte(b, 0); idx >= 0 {
		return string(b[:idx]), b[idx+1:]
	}
	return string(b), nil
}

func indexByte(b []byte, c byte) int {
	for i := range b {
		if b[i] == c {
			return i
		}
	}
	return -1
}

func see1827AssertNoDDL(t *testing.T, proxy *sqlTapProxy, mark, connMark int) int {
	t.Helper()
	stmts, newConns := proxy.since(mark, connMark)
	if newConns == 0 || len(stmts) == 0 {
		t.Fatalf("observation window recorded newConns=%d stmts=%d; read path bypassed proxy (vacuous guard)", newConns, len(stmts))
	}
	var ddls []string
	for _, s := range stmts {
		if see1827HasDDL(s) {
			ddls = append(ddls, s)
		}
	}
	if len(ddls) > 0 {
		preview := ddls
		if len(preview) > 5 {
			preview = preview[:5]
		}
		t.Fatalf("read path emitted %d DDL statements (first %d): %q", len(ddls), len(preview), preview)
	}
	return len(stmts)
}

func TestSEE1827NoDDLStatementClassifier(t *testing.T) {
	ddlCases := []string{
		`ALTER TABLE chunks ADD COLUMN IF NOT EXISTS content_hash TEXT DEFAULT ''`,
		`create index if not exists idx_x on chunks(id)`,
		`DROP SCHEMA foo CASCADE`,
		`SELECT 1; TRUNCATE chunks`,
		`DO $$ BEGIN EXECUTE 'ALTER TABLE chunks ADD COLUMN x int'; END $$`,
		`/* lead */ CREATE/*mid*/ TABLE t (id int)`,
		`DO $fn$ BEGIN PERFORM 1; END $fn$`,
	}
	for _, q := range ddlCases {
		if !see1827HasDDL(q) {
			t.Errorf("expected DDL detection for %q", q)
		}
	}
	readCases := []string{
		`SELECT id, file_path, content, updated_at, 1 - (vector <=> $1) as score FROM chunks WHERE project_id = $2 ORDER BY vector <=> $1 LIMIT $3`,
		`SELECT position(lower($2) in lower(content)) > 0 FROM chunks`,
		`UPDATE grepai_worktree_registry SET last_used_at = $2 WHERE project_id = $1`,
		`INSERT INTO grepai_worktree_registry (project_id) VALUES ($1) ON CONFLICT (project_id) DO NOTHING`,
		`SELECT 'drop table chunks', "create" FROM chunks -- alter table x`,
		`/* create table x */ SELECT $tag$drop table y$tag$`,
	}
	for _, q := range readCases {
		if see1827HasDDL(q) {
			t.Errorf("false DDL positive for %q", q)
		}
	}
	if err := see1827ValidateIsolatedDSN("postgres://u@192.168.1.210:5435/grepai_test_x"); err == nil {
		t.Error("non-loopback DSN must be rejected")
	}
	if err := see1827ValidateIsolatedDSN("postgres://u@127.0.0.1:5432/grepai"); err == nil {
		t.Error("shared grepai database name must be rejected")
	}
	if err := see1827ValidateIsolatedDSN("postgres://u@127.0.0.1:5432/grepai_test_x"); err != nil {
		t.Errorf("loopback grepai_test_ DSN must pass: %v", err)
	}
}

func TestSEE1827NoDDLWorkspaceBaseline(t *testing.T) {
	baseDSN := see1827RequireLoopbackDSN(t)
	home := wtSandboxHome(t)
	see1827CreateSchema(t, baseDSN, "see1827_ws_noddl")
	schema := "see1827_ws_noddl,public"
	directDSN := see1827WithDSNParams(t, baseDSN, "", schema)

	proxy, proxyAddr := startSQLTapProxy(t, baseDSN)
	proxyDSN := see1827WithDSNParams(t, baseDSN, proxyAddr, schema)

	stub, _ := wtEmbedStub(t)
	ftsPath := filepath.Join(home, "cache", "grepai-hybrid", "seed_fts.sqlite")
	if err := os.MkdirAll(filepath.Dir(ftsPath), 0o755); err != nil {
		t.Fatalf("mkdir fts dir: %v", err)
	}
	ws := wtSaveSandboxWorkspace(t, "Seed", proxyDSN, stub.URL, &config.HybridConfig{
		Enabled: true, K: 60, Backend: config.HybridBackendFTS5, SqlitePath: ftsPath,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	seed, err := store.NewPostgresStore(ctx, directDSN, "workspace:Seed", 3, ws.Embedder.CacheNamespace())
	if err != nil {
		t.Fatalf("seed store (write side): %v", err)
	}
	defer seed.Close()

	now := time.Now()
	chunks := []store.Chunk{
		{ID: "Seed/proj/src/a.go_0", FilePath: "Seed/proj/src/a.go", StartLine: 1, EndLine: 4,
			Content: "File: a.go\n\nfusionProbe alpha handler 路由", Vector: []float32{1, 0, 0}, Hash: "h1", ContentHash: "ch1", UpdatedAt: now},
		{ID: "Seed/proj/src/b.go_0", FilePath: "Seed/proj/src/b.go", StartLine: 1, EndLine: 4,
			Content: "File: b.go\n\nfusionProbe beta worker", Vector: []float32{0.8, 0.2, 0}, Hash: "h2", ContentHash: "ch2", UpdatedAt: now},
	}
	if err := seed.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("seed chunks: %v", err)
	}
	for _, c := range chunks {
		if err := seed.SaveDocument(ctx, store.Document{Path: c.FilePath, Hash: c.Hash, ModTime: now, ChunkIDs: []string{c.ID}}); err != nil {
			t.Fatalf("seed document: %v", err)
		}
	}
	wtBuildFTSFile(t, ftsPath, chunks)

	srv := &Server{workspaceName: "Seed"}
	mark, connMark := proxy.mark()

	r1, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "fusionProbe 路由", "workspace": "Seed", "limit": 10,
	}))
	if err != nil || r1.IsError {
		t.Fatalf("first baseline search failed: err=%v res=%v", err, resultText(t, r1))
	}
	if got := wtDecodeSearchResults(t, resultText(t, r1)); len(got) == 0 {
		t.Fatal("first baseline search returned zero results for seeded data")
	}

	r2, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "fusionProbe 路由", "workspace": "Seed", "limit": 5, "compact": true, "path": "src/", "projects": "proj",
	}))
	if err != nil || r2.IsError {
		t.Fatalf("second baseline search failed: err=%v res=%v", err, resultText(t, r2))
	}
	n := see1827AssertNoDDL(t, proxy, mark, connMark)
	t.Logf("baseline search: %d SQL statements observed via proxy, zero DDL", n)
}

func TestSEE1827NoDDLWorktreeMode(t *testing.T) {
	baseDSN := see1827RequireLoopbackDSN(t)
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)
	see1827CreateSchema(t, baseDSN, "see1827_wt_noddl")
	schema := "see1827_wt_noddl,public"
	directDSN := see1827WithDSNParams(t, baseDSN, "", schema)

	proxy, proxyAddr := startSQLTapProxy(t, baseDSN)
	proxyDSN := see1827WithDSNParams(t, baseDSN, proxyAddr, schema)

	stub, _ := wtEmbedStub(t)
	ws := wtSaveSandboxWorkspace(t, "Seed", proxyDSN, stub.URL, &config.HybridConfig{
		Enabled: true, K: 60, Backend: config.HybridBackendFTS5,
		SqlitePath: filepath.Join(home, "cache", "grepai-hybrid", "seed_fts.sqlite"),
	})
	ns := ws.Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	rootReady := scanRoot + "/see-1827/workdir/repo-ready"
	rootRecycled := scanRoot + "/see-1827/workdir/repo-recycled"
	rootNew := scanRoot + "/see-1827/workdir/repo-never-seen"

	see1827SeedWorktree(t, ctx, directDSN, rootReady, ns, true, store.WorktreeStateReady)
	see1827SeedWorktree(t, ctx, directDSN, rootRecycled, ns, false, store.WorktreeStateRecycled)

	wtFtsPath := wtFTSPathFor(ws.Search.Hybrid.SqlitePath)
	syncer := wtFtsSyncerFor(t, ctx, proxyDSN, wtFtsPath)
	if err := syncer.syncOnce(ctx); err != nil {
		t.Fatalf("initial worktree fts sync: %v", err)
	}

	srv := &Server{workspaceName: "Seed", wtFtsSyncer: syncer}
	mark, connMark := proxy.mark()

	for i, args := range []map[string]any{
		{"query": "fusionProbe 路由", "worktree": rootReady, "limit": 10},
		{"query": "fusionProbe 路由", "worktree": rootReady, "limit": 5, "compact": true, "path": "src/"},
	} {
		res, err := srv.handleSearch(ctx, toolReq("grepai_search", args))
		if err != nil || res.IsError {
			t.Fatalf("ready worktree search %d failed: err=%v res=%v", i, err, resultText(t, res))
		}
	}

	resRec, errRec := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "fusionProbe", "worktree": rootRecycled}))
	expectToolError(t, resRec, errRec, "recycled worktree gate")
	if text := resultText(t, resRec); !strings.Contains(text, wtErrIndexing) {
		t.Fatalf("recycled worktree expected %s token, got %s", wtErrIndexing, text)
	}

	resNew, errNew := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{"query": "fusionProbe", "worktree": rootNew}))
	expectToolError(t, resNew, errNew, "unknown worktree gate")
	if text := resultText(t, resNew); !strings.Contains(text, wtErrNotIndexed) {
		t.Fatalf("unknown worktree expected %s token, got %s", wtErrNotIndexed, text)
	}

	n := see1827AssertNoDDL(t, proxy, mark, connMark)
	t.Logf("worktree search: %d SQL statements observed via proxy, zero DDL", n)
}

func see1827SeedWorktree(t *testing.T, ctx context.Context, dsn, root, ns string, withMarker bool, state string) {
	t.Helper()
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, 3, ns)
	if err != nil {
		t.Fatalf("write-side worktree store: %v", err)
	}
	defer st.Close()

	now := time.Now()
	chunks := []store.Chunk{
		{ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 4,
			Content: "File: src/a.go\n\nfusionProbe worktree alpha 路由", Vector: []float32{1, 0, 0}, Hash: "w-h1", ContentHash: "w-ch1", UpdatedAt: now},
	}
	if withMarker {
		chunks = append(chunks, store.Chunk{ID: root + "/src/b.go_0", FilePath: root + "/src/b.go", StartLine: 1, EndLine: 4,
			Content: "File: src/b.go\n\nfusionProbe worktree beta", Vector: []float32{0.7, 0.3, 0}, Hash: "w-h2", ContentHash: "w-ch2", UpdatedAt: now})
	}
	if err := st.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("save worktree chunks: %v", err)
	}
	for _, c := range chunks {
		if err := st.SaveDocument(ctx, store.Document{Path: c.FilePath, Hash: c.Hash, ModTime: now, ChunkIDs: []string{c.ID}}); err != nil {
			t.Fatalf("save worktree document: %v", err)
		}
	}
	if withMarker {
		if err := st.SaveDocument(ctx, store.Document{Path: root + "/" + wtReadyMarkerRel, Hash: wtReadyMarkerHash, ModTime: now, ChunkIDs: []string{}}); err != nil {
			t.Fatalf("save ready marker: %v", err)
		}
	}
	if err := st.Registry().EnsureEntry(ctx, root, now); err != nil {
		t.Fatalf("registry EnsureEntry: %v", err)
	}
	if err := st.Registry().SetState(ctx, root, state, now); err != nil {
		t.Fatalf("registry SetState: %v", err)
	}
}

func see1827StopSharedSyncer() {
	wtFtsMu.Lock()
	s := wtFtsShared
	wtFtsMu.Unlock()
	if s != nil {
		s.stop()
	}
	wtFtsMu.Lock()
	wtFtsShared = nil
	wtFtsStarted = false
	wtFtsMu.Unlock()
}

func TestSEE1827NoDDLWorktreeLazySyncerStart(t *testing.T) {
	baseDSN := see1827RequireLoopbackDSN(t)
	see1827StopSharedSyncer()
	t.Cleanup(see1827StopSharedSyncer)

	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)
	see1827CreateSchema(t, baseDSN, "see1827_wt_lazy")
	schema := "see1827_wt_lazy,public"
	directDSN := see1827WithDSNParams(t, baseDSN, "", schema)

	proxy, proxyAddr := startSQLTapProxy(t, baseDSN)
	proxyDSN := see1827WithDSNParams(t, baseDSN, proxyAddr, schema)

	stub, _ := wtEmbedStub(t)
	ws := wtSaveSandboxWorkspace(t, "Seed", proxyDSN, stub.URL, &config.HybridConfig{
		Enabled: true, K: 60, Backend: config.HybridBackendFTS5,
		SqlitePath: filepath.Join(home, "cache", "grepai-hybrid", "seed_fts.sqlite"),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	root := scanRoot + "/see-1827/workdir/repo-lazy"
	see1827SeedWorktree(t, ctx, directDSN, root, ws.Embedder.CacheNamespace(), true, store.WorktreeStateReady)

	// Pre-build the lexical file once, then close the syncer so the handler's
	// first query must lazily open the process singleton itself.
	wtFtsPath := wtFTSPathFor(ws.Search.Hybrid.SqlitePath)
	pre := wtFtsSyncerFor(t, ctx, proxyDSN, wtFtsPath)
	if err := pre.syncOnce(ctx); err != nil {
		t.Fatalf("pre-build worktree fts: %v", err)
	}
	pre.close()

	srv := &Server{workspaceName: "Seed"} // wtFtsSyncer nil -> real lazy start
	mark, connMark := proxy.mark()
	res, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "fusionProbe 路由", "worktree": root, "limit": 10,
	}))
	if err != nil || res.IsError {
		t.Fatalf("lazy-start worktree search failed: err=%v res=%v", err, resultText(t, res))
	}
	// Drive one explicit sync pass so the singleton's PG read path is inside
	// the observed window without relying on wall-clock ticker sleeps.
	wtFtsMu.Lock()
	shared := wtFtsShared
	wtFtsMu.Unlock()
	if shared == nil {
		t.Fatal("lazy start did not initialize shared worktree syncer")
	}
	if err := shared.syncOnce(ctx); err != nil {
		t.Fatalf("lazy singleton syncOnce: %v", err)
	}
	see1827StopSharedSyncer()
	n := see1827AssertNoDDL(t, proxy, mark, connMark)
	t.Logf("worktree lazy-start search: %d SQL statements observed, zero DDL", n)
}
