package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/search"
	"github.com/yoanbernabeu/grepai/store"
)

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureSee1827Log(t *testing.T) *lockedLogBuffer {
	t.Helper()
	origOut := log.Writer()
	origFlags := log.Flags()
	lb := &lockedLogBuffer{}
	log.SetOutput(lb)
	log.SetFlags(log.LstdFlags)
	t.Cleanup(func() {
		log.SetOutput(origOut)
		log.SetFlags(origFlags)
	})
	return lb
}

var see1827TimingRe = regexp.MustCompile(`^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} grepai_search_timing mode=([a-z]+) embed_ms=(\d+) dense_ms=(\d+) lexical_ms=(\d+) fallback_ms=(\d+) total_ms=(\d+)$`)

func see1827TimingLines(out string) []string {
	var lines []string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "grepai_search_timing") {
			lines = append(lines, line)
		}
	}
	return lines
}

func parseSee1827TimingLine(t *testing.T, line string) map[string]int64 {
	t.Helper()
	m := see1827TimingRe.FindStringSubmatch(line)
	if m == nil {
		t.Fatalf("timing log line does not match fixed format: %q", line)
	}
	keys := []string{"embed_ms", "dense_ms", "lexical_ms", "fallback_ms", "total_ms"}
	out := make(map[string]int64, len(keys))
	for i, k := range keys {
		v, err := strconv.ParseInt(m[i+2], 10, 64)
		if err != nil {
			t.Fatalf("parse field %s=%q: %v", k, m[i+2], err)
		}
		out[k] = v
	}
	if out["total_ms"] < out["embed_ms"] || out["total_ms"] < out["dense_ms"] {
		t.Fatalf("total_ms=%d must cover embed_ms=%d and dense_ms=%d", out["total_ms"], out["embed_ms"], out["dense_ms"])
	}
	return out
}

func see1827ModeOf(t *testing.T, line string) string {
	t.Helper()
	m := see1827TimingRe.FindStringSubmatch(line)
	if m == nil {
		t.Fatalf("bad timing line %q", line)
	}
	return m[1]
}

func TestSEE1827TimingLogLineFormat(t *testing.T) {
	lb := captureSee1827Log(t)
	start := time.Now().Add(-60 * time.Millisecond)
	tm := search.Timings{Embed: 11 * time.Millisecond, Dense: 22 * time.Millisecond, Lexical: 33 * time.Millisecond, Fallback: 44 * time.Millisecond}
	logSearchTiming("workspace", start, tm)

	lines := see1827TimingLines(lb.String())
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 timing line, got %d: %q", len(lines), lb.String())
	}
	vals := parseSee1827TimingLine(t, lines[0])
	if vals["embed_ms"] != 11 || vals["dense_ms"] != 22 || vals["lexical_ms"] != 33 || vals["fallback_ms"] != 44 {
		t.Fatalf("segment ms values mismatch: %+v", vals)
	}
	if vals["total_ms"] < 60 {
		t.Fatalf("total_ms=%d must cover elapsed since request start (>=60)", vals["total_ms"])
	}
	if see1827ModeOf(t, lines[0]) != "workspace" {
		t.Fatalf("mode mismatch: %s", lines[0])
	}
}

func see1827SlowEmbedStub(t *testing.T, delay time.Duration) *httptest.Server {
	t.Helper()
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"embedding":[1,0,0]}`))
	}))
	t.Cleanup(stub.Close)
	return stub
}

func TestSEE1827TimingLogWorkspaceBaseline(t *testing.T) {
	baseDSN := see1827RequireLoopbackDSN(t)
	home := wtSandboxHome(t)
	see1827CreateSchema(t, baseDSN, "see1827_ws_timing")
	schema := "see1827_ws_timing,public"
	directDSN := see1827WithDSNParams(t, baseDSN, "", schema)

	proxy, proxyAddr := startSQLTapProxy(t, baseDSN)
	proxyDSN := see1827WithDSNParams(t, baseDSN, proxyAddr, schema)

	stub := see1827SlowEmbedStub(t, 35*time.Millisecond)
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
		t.Fatalf("seed store: %v", err)
	}
	defer seed.Close()

	now := time.Now()
	chunks := []store.Chunk{
		{ID: "Seed/proj/src/a.go_0", FilePath: "Seed/proj/src/a.go", StartLine: 1, EndLine: 4,
			Content: "File: a.go\n\nfusionProbe alpha handler 路由", Vector: []float32{1, 0, 0}, Hash: "th1", ContentHash: "tch1", UpdatedAt: now},
	}
	if err := seed.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("seed chunks: %v", err)
	}
	wtBuildFTSFile(t, ftsPath, chunks)

	srv := &Server{workspaceName: "Seed"}
	lb := captureSee1827Log(t)
	mark, connMark := proxy.mark()

	res, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "fusionProbe 路由", "workspace": "Seed", "limit": 10,
	}))
	if err != nil || res.IsError {
		t.Fatalf("baseline search failed: err=%v res=%v", err, resultText(t, res))
	}
	got := wtDecodeSearchResults(t, resultText(t, res))
	if len(got) == 0 || got[0].Content != chunks[0].Content {
		t.Fatalf("tool result content changed: %+v", got)
	}

	lines := see1827TimingLines(lb.String())
	if len(lines) != 1 {
		t.Fatalf("expected 1 timing line for 1 baseline search, got %d: %q", len(lines), lb.String())
	}
	vals := parseSee1827TimingLine(t, lines[0])
	if see1827ModeOf(t, lines[0]) != "workspace" || vals["embed_ms"] < 20 {
		t.Fatalf("expected mode=workspace and measured embed_ms, got %s", lines[0])
	}

	// Hybrid disabled request: lexical and fallback must be logged as 0.
	if err := see1827DisableHybridInSandbox(t, ws.Name); err != nil {
		t.Fatalf("disable hybrid: %v", err)
	}
	res2, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "fusionProbe", "workspace": "Seed", "limit": 5, "compact": true,
	}))
	if err != nil || res2.IsError {
		t.Fatalf("dense-only baseline search failed: err=%v res=%v", err, resultText(t, res2))
	}
	lines = see1827TimingLines(lb.String())
	if len(lines) != 2 {
		t.Fatalf("expected 2 timing lines after 2 searches, got %d", len(lines))
	}
	v2 := parseSee1827TimingLine(t, lines[1])
	if v2["lexical_ms"] != 0 || v2["fallback_ms"] != 0 {
		t.Fatalf("unexecuted legs must be 0, got %s", lines[1])
	}
	see1827AssertNoDDL(t, proxy, mark, connMark)
}

func see1827DisableHybridInSandbox(t *testing.T, wsName string) error {
	t.Helper()
	cfg, err := config.LoadWorkspaceConfig()
	if err != nil || cfg == nil {
		return fmt.Errorf("load workspace config: %v", err)
	}
	wsEntry, err := cfg.GetWorkspace(wsName)
	if err != nil {
		return err
	}
	wsEntry.Search.Hybrid.Enabled = false
	cfg.Workspaces[wsName] = *wsEntry
	return config.SaveWorkspaceConfig(cfg)
}

func TestSEE1827TimingLogWorktreeMode(t *testing.T) {
	baseDSN := see1827RequireLoopbackDSN(t)
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)
	see1827CreateSchema(t, baseDSN, "see1827_wt_timing")
	schema := "see1827_wt_timing,public"
	directDSN := see1827WithDSNParams(t, baseDSN, "", schema)
	proxyDSN := see1827WithDSNParams(t, baseDSN, "", schema)

	stub := see1827SlowEmbedStub(t, 35*time.Millisecond)
	ws := wtSaveSandboxWorkspace(t, "Seed", proxyDSN, stub.URL, &config.HybridConfig{
		Enabled: true, K: 60, Backend: config.HybridBackendFTS5,
		SqlitePath: filepath.Join(home, "cache", "grepai-hybrid", "seed_fts.sqlite"),
	})
	ns := ws.Embedder.CacheNamespace()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	root := scanRoot + "/see-1827/workdir/repo-timing"
	see1827SeedWorktree(t, ctx, directDSN, root, ns, true, store.WorktreeStateReady)

	wtFtsPath := wtFTSPathFor(ws.Search.Hybrid.SqlitePath)
	syncer := wtFtsSyncerFor(t, ctx, proxyDSN, wtFtsPath)
	if err := syncer.syncOnce(ctx); err != nil {
		t.Fatalf("sync worktree fts: %v", err)
	}

	srv := &Server{workspaceName: "Seed", wtFtsSyncer: syncer}
	lb := captureSee1827Log(t)
	res, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "fusionProbe 路由", "worktree": root, "limit": 10,
	}))
	if err != nil || res.IsError {
		t.Fatalf("worktree search failed: err=%v res=%v", err, resultText(t, res))
	}
	got := wtDecodeSearchResults(t, resultText(t, res))
	wantHeader := "File: " + root + "/src/a.go\n"
	found := false
	for _, r := range got {
		if strings.HasPrefix(r.Content, wantHeader) {
			found = true
		}
	}
	if !found {
		t.Fatalf("worktree result content header rewrite missing: %+v", got)
	}

	lines := see1827TimingLines(lb.String())
	if len(lines) != 1 || see1827ModeOf(t, lines[0]) != "worktree" {
		t.Fatalf("expected 1 mode=worktree line, got %q", lines)
	}
	v := parseSee1827TimingLine(t, lines[0])
	if v["embed_ms"] < 20 {
		t.Fatalf("worktree embed_ms too small: %s", lines[0])
	}

	// Remove lexical file -> hybrid disabled -> lexical & fallback segments 0.
	if err := os.Remove(wtFtsPath); err != nil {
		t.Fatalf("remove worktree fts file: %v", err)
	}
	resDense, err := srv.handleSearch(ctx, toolReq("grepai_search", map[string]any{
		"query": "fusionProbe", "worktree": root, "limit": 5,
	}))
	if err != nil || resDense.IsError {
		t.Fatalf("worktree dense-only fallback search failed: err=%v res=%v", err, resultText(t, resDense))
	}
	lines = see1827TimingLines(lb.String())
	if len(lines) != 2 {
		t.Fatalf("expected 2 worktree timing lines after 2 calls, got %d", len(lines))
	}
	v2 := parseSee1827TimingLine(t, lines[1])
	if v2["lexical_ms"] != 0 || v2["fallback_ms"] != 0 {
		t.Fatalf("worktree unexecuted legs must be 0, got %s", lines[1])
	}
}

func TestSEE1827TimingLogBinaryBlackBox(t *testing.T) {
	baseDSN := see1827RequireLoopbackDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	// Resolve caches before wtSandboxHome overrides HOME, otherwise go env
	// computes a fresh GOPATH inside the sandbox and unpacks read-only modules.
	goEnvOut, err := exec.CommandContext(ctx, "go", "env", "GOPATH", "GOMODCACHE", "GOCACHE").Output()
	if err != nil {
		t.Fatalf("go env: %v", err)
	}
	envLines := strings.Split(strings.TrimSpace(string(goEnvOut)), "\n")
	if len(envLines) != 3 {
		t.Fatalf("unexpected go env output: %q", string(goEnvOut))
	}
	home := wtSandboxHome(t)
	scanRoot := filepath.ToSlash(filepath.Join(home, "multica_workspaces"))
	t.Setenv("GREPAI_WORKTREE_SCAN_ROOT", scanRoot)
	see1827CreateSchema(t, baseDSN, "see1827_ws_bb")
	schema := "see1827_ws_bb,public"
	directDSN := see1827WithDSNParams(t, baseDSN, "", schema)
	proxyDSN := see1827WithDSNParams(t, baseDSN, "", schema)

	stub := see1827SlowEmbedStub(t, 10*time.Millisecond)
	ftsPath := filepath.Join(home, "cache", "grepai-hybrid", "seed_fts.sqlite")
	if err := os.MkdirAll(filepath.Dir(ftsPath), 0o755); err != nil {
		t.Fatalf("mkdir fts dir: %v", err)
	}
	ws := wtSaveSandboxWorkspace(t, "Seed", proxyDSN, stub.URL, &config.HybridConfig{
		Enabled: true, K: 60, Backend: config.HybridBackendFTS5, SqlitePath: ftsPath,
	})

	seed, err := store.NewPostgresStore(ctx, directDSN, "workspace:Seed", 3, ws.Embedder.CacheNamespace())
	if err != nil {
		t.Fatalf("seed store: %v", err)
	}
	defer seed.Close()
	chunk := store.Chunk{ID: "Seed/proj/src/a.go_0", FilePath: "Seed/proj/src/a.go", StartLine: 1, EndLine: 4,
		Content: "File: a.go\n\nfusionProbe blackbox handler 路由", Vector: []float32{1, 0, 0}, Hash: "bb1", ContentHash: "bbch1", UpdatedAt: time.Now()}
	if err := seed.SaveChunks(ctx, []store.Chunk{chunk}); err != nil {
		t.Fatalf("seed chunks: %v", err)
	}
	wtBuildFTSFile(t, ftsPath, []store.Chunk{chunk})

	root := scanRoot + "/see-1827/workdir/repo-bb"
	see1827SeedWorktree(t, ctx, directDSN, root, ws.Embedder.CacheNamespace(), true, store.WorktreeStateReady)

	binPath := filepath.Join(t.TempDir(), "grepai-bb")
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, "github.com/yoanbernabeu/grepai/cmd/grepai")
	var cleanEnv []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GOPATH=") || strings.HasPrefix(kv, "GOMODCACHE=") || strings.HasPrefix(kv, "GOCACHE=") {
			continue
		}
		cleanEnv = append(cleanEnv, kv)
	}
	buildCmd.Env = append(cleanEnv,
		"GOTOOLCHAIN=auto",
		"GOPATH="+envLines[0],
		"GOMODCACHE="+envLines[1],
		"GOCACHE="+envLines[2],
	)
	if bOut, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build grepai binary: %v\n%s", err, bOut)
	}

	// Exactly ONE baseline grepai_search request in this process invocation.
	stderrPath, stdoutText := see1827RunMCPBinary(t, ctx, binPath, home, scanRoot, map[string]any{
		"query": "fusionProbe 路由", "limit": 5,
	})
	t.Logf("black-box stderr file: %s", stderrPath)
	stderrBytes, err := os.ReadFile(stderrPath)
	if err != nil {
		t.Fatalf("read stderr capture file: %v", err)
	}
	// Exact black-box criterion: grep -c 'grepai_search_timing ' <stderr file> == 1.
	if n := strings.Count(string(stderrBytes), "grepai_search_timing "); n != 1 {
		t.Fatalf("grepai_search_timing count in stderr = %d, want 1\nstderr:\n%s", n, stderrBytes)
	}
	lines := see1827TimingLines(string(stderrBytes))
	if len(lines) != 1 || see1827ModeOf(t, lines[0]) != "workspace" {
		t.Fatalf("unexpected timing lines: %q", lines)
	}
	vals := parseSee1827TimingLine(t, lines[0])
	if vals["embed_ms"] < 5 {
		t.Fatalf("expected measured embed_ms in binary log, got %s", lines[0])
	}
	if !strings.Contains(stdoutText, "Seed/proj/src/a.go") {
		t.Fatalf("stdout search result missing expected file path: %s", stdoutText)
	}

	// Separate single-search invocation in worktree mode -> 1 worktree timing line.
	wtSyncer := wtFtsSyncerFor(t, ctx, proxyDSN, wtFTSPathFor(ftsPath))
	if err := wtSyncer.syncOnce(ctx); err != nil {
		t.Fatalf("sync worktree fts for black-box: %v", err)
	}
	wtSyncer.close()
	wtStderrPath, wtStdout := see1827RunMCPBinary(t, ctx, binPath, home, scanRoot, map[string]any{
		"query": "fusionProbe 路由", "worktree": root, "limit": 5,
	})
	if !strings.Contains(wtStdout, "src/a.go") {
		t.Fatalf("worktree black-box stdout missing expected file: %s", wtStdout)
	}
	wtStderr, err := os.ReadFile(wtStderrPath)
	if err != nil {
		t.Fatalf("read worktree stderr: %v", err)
	}
	wtLines := see1827TimingLines(string(wtStderr))
	if len(wtLines) != 1 || strings.Count(string(wtStderr), "grepai_search_timing ") != 1 || see1827ModeOf(t, wtLines[0]) != "worktree" {
		t.Fatalf("expected exactly 1 mode=worktree timing line in binary stderr, got %q", wtLines)
	}
	parseSee1827TimingLine(t, wtLines[0])
}

func see1827RunMCPBinary(t *testing.T, ctx context.Context, binPath, home, scanRoot string, args map[string]any) (string, string) {
	t.Helper()
	payload := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"see1827-bb","version":"1.0"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"grepai_search","arguments":%s}}`, mustJSON(t, args)),
	}, "\n") + "\n"

	runDir := t.TempDir()
	stderrPath := filepath.Join(runDir, "stderr.log")
	stderrFile, err := os.Create(stderrPath)
	if err != nil {
		t.Fatalf("create stderr file: %v", err)
	}
	defer stderrFile.Close()

	cmd := exec.CommandContext(ctx, binPath, "mcp-serve", "--workspace", "Seed")
	cmd.Dir = runDir
	cmd.Stdin = strings.NewReader(payload)
	cmd.Stderr = stderrFile
	tmpDir := t.TempDir()
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
		"USERPROFILE=" + home,
		"TMPDIR=" + tmpDir,
		"GREPAI_WORKTREE_SCAN_ROOT=" + scanRoot,
	}
	var stdoutBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("mcp-serve binary failed: %v", err)
	}
	return stderrPath, stdoutBuf.String()
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal json: %v", err)
	}
	return string(b)
}
