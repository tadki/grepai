package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestWTDeleteProjectDataGuardsAndScope covers SEE-1801 §SPEC-004:
// DeleteProjectData hard-refuses empty and workspace-scoped project ids,
// deletes every chunks/documents row (including the __wt_ready__ marker) for
// exactly the targeted worktree project id, leaves sibling worktrees and the
// workspace baseline untouched, and LookupByContentHashes only hits rows
// inside the requested project id scope and cache namespace.
func TestWTDeleteProjectDataGuardsAndScope(t *testing.T) {
	dsn := os.Getenv("GREPAI_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("GREPAI_POSTGRES_TEST_DSN is not set")
	}
	isolationGuard(t, dsn)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// The isolated test database's chunks.vector column is created by the
	// upstream store tests with 3 dimensions; every TestWT store must match
	// so ensureSchema never fights over the column type.
	const dims = 3
	const ns = "wt-test-namespace"

	seedProject := "workspace:Seed"
	wtA := t.TempDir()
	wtB := t.TempDir()

	seed, err := NewPostgresStore(ctx, dsn, seedProject, dims, ns)
	if err != nil {
		t.Fatalf("seed store: %v", err)
	}
	defer seed.Close()
	storeA, err := NewPostgresStore(ctx, dsn, wtA, dims, ns)
	if err != nil {
		t.Fatalf("worktree A store: %v", err)
	}
	defer storeA.Close()
	storeB, err := NewPostgresStore(ctx, dsn, wtB, dims, ns)
	if err != nil {
		t.Fatalf("worktree B store: %v", err)
	}
	defer storeB.Close()

	vec := make([]float32, dims)
	vec[0] = 1

	seedChunk := func(s *PostgresStore, id, path, contentHash string) {
		t.Helper()
		err := s.SaveChunks(ctx, []Chunk{{
			ID: id, FilePath: path, StartLine: 1, EndLine: 2,
			Content: "content of " + id, Vector: append([]float32(nil), vec...),
			Hash: id + "-hash", ContentHash: contentHash, UpdatedAt: time.Now(),
		}})
		if err != nil {
			t.Fatalf("seed chunk %s: %v", id, err)
		}
	}

	seedChunk(storeA, wtA+"/src/a.go_0", wtA+"/src/a.go", "hash-a0")
	seedChunk(storeA, wtA+"/src/a.go_1_2", wtA+"/src/a.go", "hash-a12")
	seedChunk(storeB, wtB+"/src/a.go_0", wtB+"/src/a.go", "hash-b0")
	seedChunk(seed, "Seed/proj/main.go_0", "Seed/proj/main.go", "hash-seed")

	seedDoc := func(s *PostgresStore, path string) {
		t.Helper()
		err := s.SaveDocument(ctx, Document{
			Path: path, Hash: path + "-hash", ModTime: time.Now(),
			ChunkIDs: []string{"c1"},
		})
		if err != nil {
			t.Fatalf("seed document %s: %v", path, err)
		}
	}
	seedDoc(storeA, wtA+"/src/a.go")
	seedDoc(storeA, wtA+"/__wt_ready__")
	seedDoc(storeB, wtB+"/src/a.go")
	seedDoc(storeB, wtB+"/__wt_ready__")
	seedDoc(seed, "Seed/proj/main.go")

	seedBefore, err := seed.GetStats(ctx)
	if err != nil {
		t.Fatalf("baseline stats before: %v", err)
	}
	statsB, err := storeB.GetStats(ctx)
	if err != nil {
		t.Fatalf("worktree B stats before: %v", err)
	}

	// Guards: empty and workspace-prefixed project ids are refused.
	if err := storeA.DeleteProjectData(ctx, ""); err == nil {
		t.Fatal("DeleteProjectData with empty project id must fail")
	}
	if err := storeA.DeleteProjectData(ctx, "workspace:Seed"); err == nil {
		t.Fatal("DeleteProjectData with workspace-prefixed project id must fail")
	}
	seedAfterGuard, err := seed.GetStats(ctx)
	if err != nil {
		t.Fatalf("baseline stats after guard attempts: %v", err)
	}
	if seedAfterGuard.TotalFiles != seedBefore.TotalFiles || seedAfterGuard.TotalChunks != seedBefore.TotalChunks {
		t.Fatalf("guard attempts mutated baseline: before=%+v after=%+v", seedBefore, seedAfterGuard)
	}

	// LookupByContentHashes scope (before any deletion): only rows within the
	// requested project ids and this store's cache namespace are returned;
	// empty hash input is a no-op returning an empty (non-nil) map.
	got, err := storeA.LookupByContentHashes(ctx, []string{seedProject, wtA}, []string{"hash-a0", "hash-b0", "hash-a12"})
	if err != nil {
		t.Fatalf("LookupByContentHashes: %v", err)
	}
	if _, ok := got["hash-a0"]; !ok {
		t.Fatalf("hash scoped to worktree A must be found, got %v", got)
	}
	if _, ok := got["hash-a12"]; !ok {
		t.Fatalf("re-chunk sub-block hash scoped to worktree A must be found, got %v", got)
	}
	if _, ok := got["hash-b0"]; ok {
		t.Fatalf("hash belonging to a project outside the scope must not be returned: %v", got)
	}
	empty, err := storeA.LookupByContentHashes(ctx, []string{seedProject}, nil)
	if err != nil {
		t.Fatalf("LookupByContentHashes empty hashes: %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("empty hash input must return an empty map, got %v", empty)
	}

	// Scope: deleting worktree A removes all of its rows (marker included).
	if err := storeA.DeleteProjectData(ctx, wtA); err != nil {
		t.Fatalf("DeleteProjectData(worktree A): %v", err)
	}

	statsA, err := storeA.GetStats(ctx)
	if err != nil {
		t.Fatalf("worktree A stats after delete: %v", err)
	}
	if statsA.TotalFiles != 0 || statsA.TotalChunks != 0 {
		t.Fatalf("worktree A rows must be gone: %+v", statsA)
	}
	if doc, err := storeA.GetDocument(ctx, wtA+"/__wt_ready__"); err != nil || doc != nil {
		t.Fatalf("ready marker must be deleted with the project: doc=%v err=%v", doc, err)
	}

	statsBAfter, err := storeB.GetStats(ctx)
	if err != nil {
		t.Fatalf("worktree B stats after delete: %v", err)
	}
	if statsBAfter.TotalFiles != statsB.TotalFiles || statsBAfter.TotalChunks != statsB.TotalChunks {
		t.Fatalf("worktree B must be untouched: before=%+v after=%+v", statsB, statsBAfter)
	}
	seedAfter, err := seed.GetStats(ctx)
	if err != nil {
		t.Fatalf("baseline stats after delete: %v", err)
	}
	if seedAfter.TotalFiles != seedBefore.TotalFiles || seedAfter.TotalChunks != seedBefore.TotalChunks {
		t.Fatalf("baseline rows must be untouched: before=%+v after=%+v", seedBefore, seedAfter)
	}

	// Atomicity: if the documents DELETE fails, the chunks DELETE must roll
	// back with it — a half-recycled project would keep its ready marker and
	// the query gate would pass while the shared BM25 index still holds its
	// rows. The trigger sabotages only this subtest's unique project id.
	t.Run("failed documents delete rolls back chunks delete", func(t *testing.T) {
		wtX := t.TempDir()
		stX, err := NewPostgresStore(ctx, dsn, wtX, dims, ns)
		if err != nil {
			t.Fatalf("atomicity store: %v", err)
		}
		defer stX.Close()

		if err := stX.SaveChunks(ctx, []Chunk{{
			ID: wtX + "/src/a.go_0", FilePath: wtX + "/src/a.go", StartLine: 1, EndLine: 2,
			Content: "atomicity probe", Vector: append([]float32(nil), vec...),
			Hash: "x-hash", ContentHash: "hash-x0", UpdatedAt: time.Now(),
		}}); err != nil {
			t.Fatalf("seed atomicity chunk: %v", err)
		}
		if err := stX.SaveDocument(ctx, Document{Path: wtX + "/src/a.go", Hash: "x-hash", ChunkIDs: []string{wtX + "/src/a.go_0"}}); err != nil {
			t.Fatalf("seed atomicity document: %v", err)
		}
		if err := stX.SaveDocument(ctx, Document{Path: wtX + "/" + "__wt_ready__", Hash: "x-ready", ChunkIDs: []string{}}); err != nil {
			t.Fatalf("seed atomicity marker: %v", err)
		}

		// The trigger function is keyed on this subtest's unique project id so
		// it can never fire for another test's rows; cleanup uses its own
		// connection because it runs after stX's pool is closed.
		//
		// A short random hex suffix keeps both identifiers well under PG's
		// 63-byte limit (spelling them out of the temp dir path would be
		// silently truncated) and avoids collisions across runs; the DROP
		// IF EXISTS statements make a re-run after a force-killed run safe.
		suffixBytes := make([]byte, 6)
		if _, err := rand.Read(suffixBytes); err != nil {
			t.Fatalf("random probe suffix: %v", err)
		}
		suffix := hex.EncodeToString(suffixBytes)
		fnName := "wt_fail_docs_delete_" + suffix
		trigName := "wt_fail_docs_delete_trg_" + suffix
		maint, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("maintenance connection: %v", err)
		}
		if _, err := maint.Exec(ctx, fmt.Sprintf(`DROP TRIGGER IF EXISTS %s ON documents`, trigName)); err != nil {
			_ = maint.Close(ctx)
			t.Fatalf("drop stale probe trigger: %v", err)
		}
		if _, err := maint.Exec(ctx, fmt.Sprintf(`DROP FUNCTION IF EXISTS %s()`, fnName)); err != nil {
			_ = maint.Close(ctx)
			t.Fatalf("drop stale probe function: %v", err)
		}
		if _, err := maint.Exec(ctx, fmt.Sprintf(
			`CREATE OR REPLACE FUNCTION %s() RETURNS trigger AS $wtprobe$
			BEGIN
				IF OLD.project_id = '%s' THEN
					RAISE EXCEPTION 'wt atomicity probe refuses documents delete';
				END IF;
				RETURN OLD;
			END;
			$wtprobe$ LANGUAGE plpgsql`, fnName, wtX)); err != nil {
			_ = maint.Close(ctx)
			t.Fatalf("create probe function: %v", err)
		}
		if _, err := maint.Exec(ctx, fmt.Sprintf(
			`CREATE TRIGGER %s BEFORE DELETE ON documents FOR EACH ROW EXECUTE FUNCTION %s()`, trigName, fnName)); err != nil {
			_ = maint.Close(ctx)
			t.Fatalf("create probe trigger: %v", err)
		}
		t.Cleanup(func() {
			dropConn, err := pgx.Connect(context.Background(), dsn)
			if err != nil {
				t.Errorf("cleanup: failed to connect for trigger drop: %v", err)
				return
			}
			defer dropConn.Close(context.Background())
			if _, err := dropConn.Exec(context.Background(), fmt.Sprintf(`DROP TRIGGER IF EXISTS %s ON documents`, trigName)); err != nil {
				t.Errorf("cleanup: drop trigger: %v", err)
			}
			if _, err := dropConn.Exec(context.Background(), fmt.Sprintf(`DROP FUNCTION IF EXISTS %s()`, fnName)); err != nil {
				t.Errorf("cleanup: drop function: %v", err)
			}
		})

		err = stX.DeleteProjectData(ctx, wtX)
		if err == nil {
			t.Fatal("DeleteProjectData must fail when the documents delete is sabotaged")
		}

		statsX, err := stX.GetStats(ctx)
		if err != nil {
			t.Fatalf("atomicity stats after failed recycle: %v", err)
		}
		if statsX.TotalChunks != 1 {
			t.Fatalf("the chunks delete must roll back with the failed documents delete, stats=%+v", statsX)
		}
		if doc, err := stX.GetDocument(ctx, wtX+"/src/a.go"); err != nil || doc == nil {
			t.Fatalf("documents row must survive the rolled-back recycle: doc=%v err=%v", doc, err)
		}
		if doc, err := stX.GetDocument(ctx, wtX+"/__wt_ready__"); err != nil || doc == nil {
			t.Fatalf("ready marker must survive the rolled-back recycle: doc=%v err=%v", doc, err)
		}
	})
}
