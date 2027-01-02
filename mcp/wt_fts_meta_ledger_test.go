package mcp

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/yoanbernabeu/grepai/store"

	_ "modernc.org/sqlite"
)

// wtFtsMetaCount counts one scope's lexical ledger rows.
func wtFtsMetaCount(t *testing.T, dbPath, projectID string) int {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open lexical file: %v", err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM wt_fts_meta WHERE project_id = ?`, projectID).Scan(&n); err != nil {
		t.Fatalf("count wt_fts_meta rows for %q: %v", projectID, err)
	}
	return n
}

// wtFtsChunkKeyExists reports whether a lexical row with this chunk key is live.
func wtFtsChunkKeyExists(t *testing.T, dbPath, chunkKey string) bool {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open lexical file: %v", err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM chunks_fts WHERE chunk_key = ?`, chunkKey).Scan(&n); err != nil {
		t.Fatalf("count chunks_fts rows for %q: %v", chunkKey, err)
	}
	return n > 0
}

// wtFtsRowidOf returns the live lexical rowid of a chunk key.
func wtFtsRowidOf(t *testing.T, dbPath, chunkKey string) int64 {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open lexical file: %v", err)
	}
	defer db.Close()
	var rowid int64
	if err := db.QueryRow(`SELECT rowid FROM chunks_fts WHERE chunk_key = ?`, chunkKey).Scan(&rowid); err != nil {
		t.Fatalf("read lexical rowid of %q: %v", chunkKey, err)
	}
	return rowid
}

// wtDeleteWorktreeChunkRow removes one chunk row directly in Postgres, the
// way a recycle or a file deletion leaves the dedicated table behind.
func wtDeleteWorktreeChunkRow(t *testing.T, ctx context.Context, dsn, chunkID string) {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect for chunk delete: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `DELETE FROM grepai_worktree_chunks WHERE id = $1`, chunkID); err != nil {
		t.Fatalf("delete chunk row %q: %v", chunkID, err)
	}
}

// wtBumpWorktreeChunkVersion advances the scope's registry version so the
// next sync pass treats the scope as changed.
func wtBumpWorktreeChunkVersion(t *testing.T, ctx context.Context, dsn, root string) {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect for version bump: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx,
		`UPDATE grepai_worktree_registry SET chunk_version = chunk_version + 1 WHERE project_id = $1`, root); err != nil {
		t.Fatalf("bump chunk version for %q: %v", root, err)
	}
}

// wtExecLexical runs a statement directly against the lexical file.
func wtExecLexical(t *testing.T, dbPath, stmt string, args ...any) {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open lexical file: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(stmt, args...); err != nil {
		t.Fatalf("exec %q on lexical file: %v", stmt, err)
	}
}

// wtSaveWorktreeChunks stores additional chunk rows for a scope; every chunk
// write bumps the scope's registry version.
func wtSaveWorktreeChunks(t *testing.T, ctx context.Context, dsn, root string, files map[string]string) {
	t.Helper()
	const dims = 3
	st, err := store.NewWorktreePostgresStore(ctx, dsn, root, dims, "wt-fts-namespace")
	if err != nil {
		t.Fatalf("worktree store %s: %v", root, err)
	}
	defer st.Close()
	vec := []float32{1, 0, 0}
	now := time.Now()
	var chunks []store.Chunk
	for rel, content := range files {
		rel = filepath.ToSlash(rel)
		chunks = append(chunks, store.Chunk{
			ID: root + "/" + rel + "_0", FilePath: root + "/" + rel, StartLine: 1, EndLine: 4,
			Content: content, Vector: append([]float32(nil), vec...),
			Hash: rel + "-hash", ContentHash: "hash-" + rel, UpdatedAt: now,
		})
	}
	if err := st.SaveChunks(ctx, chunks); err != nil {
		t.Fatalf("save chunks for %s: %v", root, err)
	}
}

// TestWTSFTSMetaCleanedOnScopeDeltaDeletes covers §SPEC-030's ledger faces:
// (a) delta deletes remove the scope's wt_fts_meta rows in the same pass, so
// the ledger matches the scope's live lexical rows and Postgres chunks; (b) a
// stale ledger rowid reused by another scope's row must never delete that
// other scope's lexical row; (c) after an idle-style recycle (chunks zeroed,
// registry row kept, version bumped) the scope holds zero lexical and zero
// ledger rows; (d) a ledger polluted with dangling or cross-scope rowids
// heals on the syncer's first pass after the generation bump, and a plain
// restart at the same generation performs no full resync.
func TestWTSFTSMetaCleanedOnScopeDeltaDeletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}

	t.Run("delta deletes clean the ledger in the same pass", func(t *testing.T) {
		dbPath := t.TempDir() + "/worktrees_fts.sqlite"
		s := wtFtsSyncerFor(t, ctx, dsn, dbPath)
		root := "/tmp/see1812-meta-a-" + wtRandomMcpSuffix(t)
		chunks := wtSeedWorktreeScope(t, ctx, dsn, root, map[string]string{
			"src/a1.py": "metaLedger a1 first body",
			"src/a2.py": "metaLedger a2 second body",
		})
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce 1: %v", err)
		}
		if n := wtFtsMetaCount(t, dbPath, root); n != 2 {
			t.Fatalf("after the first sync the ledger must hold 2 rows, got %d", n)
		}

		// a2 is deleted from Postgres; the next pass must drop its lexical row
		// and its ledger row together.
		wtDeleteWorktreeChunkRow(t, ctx, dsn, chunks[1].ID)
		wtBumpWorktreeChunkVersion(t, ctx, dsn, root)
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce 2: %v", err)
		}
		if n := wtFtsMetaCount(t, dbPath, root); n != 1 {
			t.Fatalf("the delta delete must clean the ledger row too: ledger=%d, want 1", n)
		}
		if n := wtFTSRowCount(t, dbPath, root+"/"); n != 1 {
			t.Fatalf("the delta delete must leave 1 lexical row, got %d", n)
		}
	})

	t.Run("stale rowid reuse must not delete another scope's rows", func(t *testing.T) {
		dbPath := t.TempDir() + "/worktrees_fts.sqlite"
		s := wtFtsSyncerFor(t, ctx, dsn, dbPath)
		rootA := "/tmp/see1812-meta-b-a-" + wtRandomMcpSuffix(t)
		rootB := "/tmp/see1812-meta-b-b-" + wtRandomMcpSuffix(t)
		wtSeedWorktreeScope(t, ctx, dsn, rootA, map[string]string{
			"src/a1.py": "reuseLedger a1 body",
		})
		wtSeedWorktreeScope(t, ctx, dsn, rootB, map[string]string{
			"src/b1.py": "reuseLedger b1 body",
		})
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce 1: %v", err)
		}

		// A2 lands at the highest lexical rowid.
		wtSaveWorktreeChunks(t, ctx, dsn, rootA, map[string]string{
			"src/a2.py": "reuseLedger a2 body",
		})
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce 2: %v", err)
		}
		a2Key := rootA + "/src/a2.py_0"
		a2Rowid := wtFtsRowidOf(t, dbPath, a2Key)

		// Delete A2: the delete frees the highest rowid; the old bug leaves
		// A's ledger row pointing at it.
		wtDeleteWorktreeChunkRow(t, ctx, dsn, rootA+"/src/a2.py_0")
		wtBumpWorktreeChunkVersion(t, ctx, dsn, rootA)
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce 3: %v", err)
		}

		// B2 takes the freed highest rowid.
		wtSaveWorktreeChunks(t, ctx, dsn, rootB, map[string]string{
			"src/b2.py": "reuseLedger b2 body",
		})
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce 4: %v", err)
		}
		b2Key := rootB + "/src/b2.py_0"
		if !wtFtsChunkKeyExists(t, dbPath, b2Key) {
			t.Fatal("b2 must be searchable after its insert")
		}
		if wtFtsRowidOf(t, dbPath, b2Key) != a2Rowid {
			t.Fatalf("the test premise requires b2 to reuse the freed rowid %d", a2Rowid)
		}

		// A's ledger still claims the reused rowid: its next delta must not
		// delete B2's lexical row.
		wtBumpWorktreeChunkVersion(t, ctx, dsn, rootA)
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce 5: %v", err)
		}
		if !wtFtsChunkKeyExists(t, dbPath, b2Key) {
			t.Fatalf("the stale ledger rowid must not delete another scope's lexical row (%s)", b2Key)
		}
		if n := wtFtsMetaCount(t, dbPath, rootA); n != 1 {
			t.Fatalf("A's ledger must drop the stale row: ledger=%d, want 1", n)
		}
	})

	t.Run("idle recycle leaves no ledger rows", func(t *testing.T) {
		dbPath := t.TempDir() + "/worktrees_fts.sqlite"
		s := wtFtsSyncerFor(t, ctx, dsn, dbPath)
		root := "/tmp/see1812-meta-c-" + wtRandomMcpSuffix(t)
		chunks := wtSeedWorktreeScope(t, ctx, dsn, root, map[string]string{
			"src/c1.py": "idleLedger c1 body",
			"src/c2.py": "idleLedger c2 body",
		})
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce 1: %v", err)
		}
		if n := wtFtsMetaCount(t, dbPath, root); n != 2 {
			t.Fatalf("premise: ledger must hold 2 rows, got %d", n)
		}

		// Idle-style recycle: the chunks are zeroed, the registry row stays,
		// the version moves on.
		wtDeleteWorktreeChunkRow(t, ctx, dsn, chunks[0].ID)
		wtDeleteWorktreeChunkRow(t, ctx, dsn, chunks[1].ID)
		wtBumpWorktreeChunkVersion(t, ctx, dsn, root)
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("syncOnce 2: %v", err)
		}
		if n := wtFtsMetaCount(t, dbPath, root); n != 0 {
			t.Fatalf("the recycled scope's ledger must be empty, got %d rows", n)
		}
		if n := wtFTSRowCount(t, dbPath, root+"/"); n != 0 {
			t.Fatalf("the recycled scope's lexical rows must be empty, got %d", n)
		}
	})

	t.Run("polluted ledger heals once and restarts stay no-op", func(t *testing.T) {
		dbPath := t.TempDir() + "/worktrees_fts.sqlite"
		rootA := "/tmp/see1812-meta-d-a-" + wtRandomMcpSuffix(t)
		rootB := "/tmp/see1812-meta-d-b-" + wtRandomMcpSuffix(t)
		a1Key := rootA + "/src/a1.py_0"
		b1Key := rootB + "/src/b1.py_0"
		const b1Content = "healLedger b1 body"
		b1SHA := sha256.Sum256([]byte(b1Content))

		wtSeedWorktreeScope(t, ctx, dsn, rootA, map[string]string{
			"src/a1.py": "healLedger a1 body",
		})
		wtSeedWorktreeScope(t, ctx, dsn, rootB, map[string]string{
			"src/b1.py": b1Content,
		})

		// Hand-build a pre-generation lexical file: b1's row is live and its
		// ledger row agrees with it; a1's lexical row is already lost while
		// its ledger row dangles; two more ledger rows dangle or point at B's
		// row — the shape the old bug left on the live library.
		wtExecLexical(t, dbPath, `CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED, end_line UNINDEXED, project UNINDEXED, content, tokenize='trigram')`)
		wtExecLexical(t, dbPath, `CREATE TABLE IF NOT EXISTS wt_fts_meta (chunk_key TEXT PRIMARY KEY, project_id TEXT NOT NULL, rowid INTEGER NOT NULL, sha TEXT NOT NULL)`)
		wtExecLexical(t, dbPath, `INSERT INTO chunks_fts (rowid, chunk_key, file_path, start_line, end_line, project, content)
			VALUES (202, ?, ?, 1, 4, ?, ?)`, b1Key, rootB+"/src/b1.py", rootB, b1Content)
		wtExecLexical(t, dbPath, `INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES (?, ?, 202, ?)`, b1Key, rootB, hex.EncodeToString(b1SHA[:]))
		wtExecLexical(t, dbPath, `INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES (?, ?, 999, 'x')`, a1Key, rootA)
		wtExecLexical(t, dbPath, `INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES ('ghost-dangling', ?, 987654321, 'x')`, rootA)
		wtExecLexical(t, dbPath, `INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES ('ghost-foreign', ?, 202, 'x')`, rootA)

		// The first syncer pass over the pre-generation file must repair the
		// ledger: stale rows dropped, a1 re-inserted from Postgres, b1 kept
		// at its rowid untouched.
		s := wtFtsSyncerFor(t, ctx, dsn, dbPath)
		if err := s.syncOnce(ctx); err != nil {
			t.Fatalf("healing syncOnce: %v", err)
		}
		if n := wtFtsMetaCount(t, dbPath, rootA); n != 1 {
			t.Fatalf("the healed ledger must hold exactly a1's row, got %d", n)
		}
		if !wtFtsChunkKeyExists(t, dbPath, a1Key) {
			t.Fatal("the heal must re-insert a1's lost lexical row")
		}
		if !wtFtsChunkKeyExists(t, dbPath, b1Key) {
			t.Fatal("the heal must not drop another scope's lexical row")
		}
		if got := wtFtsRowidOf(t, dbPath, b1Key); got != 202 {
			t.Fatalf("b1's lexical row must keep its rowid across the heal, got %d want 202", got)
		}

		// A restart at the same generation is a plain no-op: drift behind the
		// syncer's back stays untouched.
		s3 := wtFtsSyncerFor(t, ctx, dsn, dbPath)
		wtExecLexical(t, dbPath, `DELETE FROM chunks_fts WHERE chunk_key = ?`, a1Key)
		wtExecLexical(t, dbPath, `DELETE FROM wt_fts_meta WHERE chunk_key = ?`, a1Key)
		if err := s3.syncOnce(ctx); err != nil {
			t.Fatalf("no-op syncOnce: %v", err)
		}
		if wtFtsChunkKeyExists(t, dbPath, a1Key) {
			t.Fatal("a same-generation restart must not resync the drifted scope")
		}
		if n := wtFtsMetaCount(t, dbPath, rootA); n != 0 {
			t.Fatalf("a same-generation restart must not rebuild the ledger, got %d rows", n)
		}
	})
}
