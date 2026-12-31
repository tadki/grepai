package mcp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/store"
)

type reproQuery struct {
	ID    string
	Kind  string
	Query string
	Vec   []float32
}

type reproSample struct {
	Dims         int
	CorpusVecs   [][]float32
	CorpusTexts  []string
	Queries      []reproQuery
	Manifest     map[string]any
	SHA256       string
	SampleDirAbs string
}

func loadReproSample(t *testing.T) *reproSample {
	t.Helper()
	dir := filepath.Join("testdata", "see1827")
	manifestBytes, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("read vector manifest: %v", err)
	}
	manifest := map[string]any{}
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("parse vector manifest: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "vectors.f32"))
	if err != nil {
		t.Fatalf("read vectors.f32: %v", err)
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != manifest["vectors_sha256"] {
		t.Fatalf("vectors.f32 sha256 mismatch with manifest.json; fixture corrupted")
	}
	dims := int(manifest["dimensions"].(float64))
	count := int(manifest["corpus_count"].(float64)) + int(manifest["query_count"].(float64))
	if len(raw) != count*dims*4 {
		t.Fatalf("vectors.f32 byte size %d != expected %d", len(raw), count*dims*4)
	}
	vecs := make([][]float32, count)
	for i := 0; i < count; i++ {
		v := make([]float32, dims)
		base := i * dims * 4
		for j := 0; j < dims; j++ {
			v[j] = math.Float32frombits(binary.LittleEndian.Uint32(raw[base+j*4:]))
		}
		vecs[i] = v
	}

	var texts []string
	tb, err := os.ReadFile(filepath.Join(dir, "corpus_texts.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(tb, &texts); err != nil {
		t.Fatal(err)
	}
	var qdefs []struct {
		ID    string `json:"id"`
		Kind  string `json:"kind"`
		Query string `json:"query"`
	}
	qb, err := os.ReadFile(filepath.Join(dir, "queries.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(qb, &qdefs); err != nil {
		t.Fatal(err)
	}
	queries := make([]reproQuery, len(qdefs))
	for i, q := range qdefs {
		queries[i] = reproQuery{ID: q.ID, Kind: q.Kind, Query: q.Query, Vec: vecs[int(manifest["corpus_count"].(float64))+i]}
	}
	abs, _ := filepath.Abs(dir)
	return &reproSample{
		Dims:         dims,
		CorpusVecs:   vecs[:int(manifest["corpus_count"].(float64))],
		CorpusTexts:  texts,
		Queries:      queries,
		Manifest:     manifest,
		SHA256:       hex.EncodeToString(sum[:]),
		SampleDirAbs: abs,
	}
}

// expandRowVector returns an exact copy of the real seed vector for the first
// copy and a tiny Gaussian perturbation (1.5% relative RMS) for later replicas
// so exact KNN tie-breaking is deterministic and semantic clusters stay intact.
func expandRowVector(base []float32, copyIdx int, rng *rand.Rand) []float32 {
	out := make([]float32, len(base))
	copy(out, base)
	if copyIdx == 0 {
		return out
	}
	var sq float64
	for _, x := range base {
		sq += float64(x) * float64(x)
	}
	norm := math.Sqrt(sq)
	std := 0.015 * norm / math.Sqrt(float64(len(base)))
	for d := range out {
		out[d] += float32(rng.NormFloat64() * std)
	}
	return out
}

// buildDenseCorpus builds rows matching the production distribution:
// 25,320 rows under project workspace:Seed (fact 1/3) and 16,365 rows under
// workspace:Other (total 41,685 live rows, fact 2).
type denseCorpusPlan struct {
	SeedChunks  []store.Chunk
	OtherChunks []store.Chunk
	TotalRows   int
}

func buildDenseCorpus(s *reproSample, seedCount, otherCount int) *denseCorpusPlan {
	projects := []string{"king-of-likes", "godot-qa-toolkit", "dev-forge", "godot-mcp", "dev-forge-assets", "grepai"}
	rng := rand.New(rand.NewSource(1827))
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	mk := func(i int, wsPrefix string) store.Chunk {
		seedIdx := i % len(s.CorpusVecs)
		copyIdx := i / len(s.CorpusVecs)
		proj := projects[i%len(projects)]
		rel := fmt.Sprintf("%s/sub_%d/file_%d.ext", proj, (i/len(projects))%17, i/61)
		filePath := wsPrefix + "/" + proj + "/" + rel
		content := s.CorpusTexts[seedIdx] + fmt.Sprintf("\n// chunk-index=%d seed=%d\n", i, seedIdx)
		h := sha256.Sum256([]byte(content))
		return store.Chunk{
			ID:          fmt.Sprintf("%s_c%d", rel, i%61),
			FilePath:    filePath,
			StartLine:   1 + (i%40)*20,
			EndLine:     21 + (i%40)*20,
			Content:     content,
			Vector:      expandRowVector(s.CorpusVecs[seedIdx], copyIdx, rng),
			Hash:        hex.EncodeToString(h[:]),
			ContentHash: hex.EncodeToString(h[:]),
			UpdatedAt:   now.Add(time.Duration(i%3600) * time.Second),
		}
	}
	plan := &denseCorpusPlan{TotalRows: seedCount + otherCount}
	plan.SeedChunks = make([]store.Chunk, seedCount)
	plan.OtherChunks = make([]store.Chunk, otherCount)
	for i := 0; i < seedCount; i++ {
		plan.SeedChunks[i] = mk(i, "Seed")
	}
	for i := 0; i < otherCount; i++ {
		plan.OtherChunks[i] = mk(i, "Other")
	}
	return plan
}

func saveChunksBatches(ctx context.Context, t *testing.T, st *store.PostgresStore, chunks []store.Chunk, batchSize int) time.Duration {
	t.Helper()
	start := time.Now()
	for i := 0; i < len(chunks); i += batchSize {
		end := i + batchSize
		if end > len(chunks) {
			end = len(chunks)
		}
		if err := st.SaveChunks(ctx, chunks[i:end]); err != nil {
			t.Fatalf("SaveChunks batch %d..%d: %v", i, end, err)
		}
	}
	return time.Since(start)
}

// buildBaselineSeedFTS builds seed_fts.sqlite via the Python C-SQLite builder
// script (production seed_fts.sqlite is built by Python hybrid_search.py, not Go
// modernc). Go modernc only writes a plain staging table (no FTS index).
func buildBaselineSeedFTS(ctx context.Context, t *testing.T, path string, chunks []store.Chunk) (time.Duration, int64, map[string]any) {
	t.Helper()
	plainPath := filepath.Join(t.TempDir(), "seed_plain.sqlite")
	db, err := sql.Open("sqlite", plainPath)
	if err != nil {
		t.Fatalf("open plain staging sqlite: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE raw_chunks (chunk_key TEXT, file_path TEXT, start_line INT, end_line INT, project TEXT, content TEXT)`); err != nil {
		db.Close()
		t.Fatalf("create raw_chunks: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`INSERT INTO raw_chunks (chunk_key, file_path, start_line, end_line, project, content) VALUES (?,?,?,?,?,?)`)
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	for _, c := range chunks {
		proj := ""
		if parts := strings.SplitN(c.FilePath, "/", 3); len(parts) == 3 {
			proj = parts[1]
		}
		if _, err := stmt.Exec(c.ID, c.FilePath, c.StartLine, c.EndLine, proj, c.Content); err != nil {
			stmt.Close()
			_ = tx.Rollback()
			db.Close()
			t.Fatalf("insert raw row: %v", err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		db.Close()
		t.Fatal(err)
	}
	_ = db.Close()

	start := time.Now()
	info := runPythonFTSBuilder(ctx, t, "seed", plainPath, path)
	dur := time.Since(start)
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return dur, st.Size(), info
}

func runPythonFTSBuilder(ctx context.Context, t *testing.T, mode, plainPath, outPath string) map[string]any {
	t.Helper()
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Fatalf("python3 not found in PATH: %v", err)
	}
	pyCtx, pyCancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer pyCancel()
	script := filepath.Join("testdata", "see1827", "build_fts.py")
	cmd := exec.CommandContext(pyCtx, py, "-I", "-u", script, mode, plainPath, outPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("python fts builder failed: %v\n%s", err, out)
	}
	res := map[string]any{}
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		t.Fatalf("parse python fts builder output %q: %v", string(out), err)
	}
	return res
}

// staticQueryEmbedder returns a precomputed vector so SearchWithTimings isolates
// store/lexical costs without external HTTP variance.
type staticQueryEmbedder struct {
	vec []float32
}

func (e staticQueryEmbedder) Embed(context.Context, string) ([]float32, error) {
	return append([]float32(nil), e.vec...), nil
}
func (e staticQueryEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i := range out {
		out[i] = append([]float32(nil), e.vec...)
	}
	return out, nil
}
func (e staticQueryEmbedder) Dimensions() int { return len(e.vec) }
func (e staticQueryEmbedder) Close() error    { return nil }

func denseHybridConfig(ftsPath string) config.SearchConfig {
	return config.SearchConfig{
		Dedup: config.DedupConfig{Enabled: true},
		Hybrid: config.HybridConfig{
			Enabled: true, Backend: config.HybridBackendFTS5, SqlitePath: ftsPath, K: 60,
		},
	}
}
