package store

import (
	"context"
	"testing"
	"time"
)

// TestWTSRegistryVersionTracksChunkWrites covers the R1 §SPEC-007 digest
// support: every chunk-affecting write on the dedicated tables bumps the
// scope's registry chunk_version (and creates the registry row if a direct
// store write precedes any lifecycle contact), documents-only writes never
// bump it, and the idle recycle bumps it too so the lexical syncer can clean
// the scope's rows.
func TestWTSRegistryVersionTracksChunkWrites(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-version-namespace"
	root := "/tmp/see1808-version-" + wtRandomSuffix(t)
	st := wtStoreTestStore(t, ctx, dsn, root, dims, ns)
	reg := st.Registry()

	version := func(t *testing.T) int64 {
		t.Helper()
		e, err := reg.Get(ctx, root)
		if err != nil {
			t.Fatalf("registry get: %v", err)
		}
		if e == nil {
			t.Fatal("registry row must exist after the first chunk write")
		}
		return e.ChunkVersion
	}

	// A direct store write (no lifecycle contact yet) creates the row and
	// bumps from 0.
	if err := st.SaveChunks(ctx, []Chunk{{
		ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 2,
		Content: "version probe", Vector: []float32{1, 0, 0},
		Hash: "v-hash", ContentHash: "v-chash", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("SaveChunks: %v", err)
	}
	v1 := version(t)
	if v1 != 1 {
		t.Fatalf("first chunk write must bump the version to 1, got %d", v1)
	}

	// Documents-only writes never bump the version.
	if err := st.SaveDocument(ctx, Document{Path: root + "/src/a.go", Hash: "v-hash", ChunkIDs: []string{root + "/src/a.go_0"}}); err != nil {
		t.Fatalf("SaveDocument: %v", err)
	}
	if got := version(t); got != v1 {
		t.Fatalf("a documents-only write must not bump the version: %d -> %d", v1, got)
	}

	// Another chunk write bumps again; DeleteByFile bumps as well.
	if err := st.SaveChunks(ctx, []Chunk{{
		ID: root + "/src/b.go_0", FilePath: root + "/src/b.go", StartLine: 1, EndLine: 2,
		Content: "version probe two", Vector: []float32{1, 0, 0},
		Hash: "v2-hash", ContentHash: "v2-chash", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("SaveChunks two: %v", err)
	}
	if got := version(t); got != v1+1 {
		t.Fatalf("second chunk write must bump: want %d got %d", v1+1, got)
	}
	if err := st.DeleteByFile(ctx, root+"/src/b.go"); err != nil {
		t.Fatalf("DeleteByFile: %v", err)
	}
	if got := version(t); got != v1+2 {
		t.Fatalf("DeleteByFile must bump: want %d got %d", v1+2, got)
	}

	// The idle recycle bumps inside its transaction: the lexical syncer's
	// digest must see the change even though the registry row survives. The
	// scope must first look idle again — the recycle refuses fresh scopes.
	if err := st.Registry().Touch(ctx, root, time.Now().Add(-25*time.Hour)); err != nil {
		t.Fatalf("backdate last_used: %v", err)
	}
	if err := st.RecycleIdleProject(ctx, root, time.Now().Add(-24*time.Hour), time.Now()); err != nil {
		t.Fatalf("RecycleIdleProject: %v", err)
	}
	if got := version(t); got != v1+3 {
		t.Fatalf("RecycleIdleProject must bump: want %d got %d", v1+3, got)
	}
	_ = reg
}

// TestWTSRegistryRearmRefreshesLastUsed covers the R1 §SPEC-009 re-arm
// contract: flipping a recycled scope back to pending also refreshes
// last_used_at to the re-arm time, so the 24-hour sweep cannot immediately
// re-recycle a scope that was just brought back.
func TestWTSRegistryRearmRefreshesLastUsed(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-rearm-namespace"
	root := "/tmp/see1808-rearm-" + wtRandomSuffix(t)
	st := wtStoreTestStore(t, ctx, dsn, root, dims, ns)
	reg := st.Registry()

	old := time.Now().Add(-25 * time.Hour)
	if err := reg.EnsureEntry(ctx, root, old); err != nil {
		t.Fatalf("EnsureEntry: %v", err)
	}
	if err := reg.SetState(ctx, root, WorktreeStateRecycled, old); err != nil {
		t.Fatalf("SetState recycled: %v", err)
	}

	now := time.Now()
	if err := reg.Rearm(ctx, root, now); err != nil {
		t.Fatalf("Rearm: %v", err)
	}

	e, err := reg.Get(ctx, root)
	if err != nil || e == nil {
		t.Fatalf("registry entry after rearm: entry=%v err=%v", e, err)
	}
	if e.State != WorktreeStatePending {
		t.Fatalf("rearm must flip the state to pending, got %q", e.State)
	}
	if !e.LastUsedAt.After(now.Add(-time.Minute)) {
		t.Fatalf("rearm must refresh last_used_at to now, got %v", e.LastUsedAt)
	}

	// A freshly re-armed scope is not idle: the sweep must skip it.
	ids, err := reg.IdleProjects(ctx, 24*time.Hour, time.Now())
	if err != nil {
		t.Fatalf("IdleProjects: %v", err)
	}
	for _, id := range ids {
		if id == root {
			t.Fatal("a re-armed (freshly used) scope must not be listed as idle")
		}
	}
}

// TestWTSRegistryVersionBumpNeverTouchesLifecycle pins the H1 single-statement
// upsert semantics: writing chunks on an existing ready scope with a custom
// last_used_at must keep state and last_used_at exactly as they are and bump
// only chunk_version — a chunk write is never a lifecycle event.
func TestWTSRegistryVersionBumpNeverTouchesLifecycle(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-bump-keep-namespace"
	root := "/tmp/see1808-bump-" + wtRandomSuffix(t)
	st := wtStoreTestStore(t, ctx, dsn, root, dims, ns)

	// An existing ready scope with a custom, old last_used_at.
	custom := time.Now().Add(-72 * time.Hour).Truncate(time.Second)
	if err := st.Registry().EnsureEntry(ctx, root, custom); err != nil {
		t.Fatalf("EnsureEntry: %v", err)
	}
	if err := st.Registry().SetState(ctx, root, WorktreeStateReady, custom); err != nil {
		t.Fatalf("SetState ready: %v", err)
	}
	if err := st.Registry().Touch(ctx, root, custom); err != nil {
		t.Fatalf("set custom last_used_at: %v", err)
	}
	before, err := st.Registry().Get(ctx, root)
	if err != nil || before == nil {
		t.Fatalf("registry before write: entry=%v err=%v", before, err)
	}

	if err := st.SaveChunks(ctx, []Chunk{{
		ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 2,
		Content: "bump keep probe", Vector: []float32{1, 0, 0},
		Hash: "bump-hash", ContentHash: "bump-chash", UpdatedAt: time.Now(),
	}}); err != nil {
		t.Fatalf("SaveChunks: %v", err)
	}

	after, err := st.Registry().Get(ctx, root)
	if err != nil || after == nil {
		t.Fatalf("registry after write: entry=%v err=%v", after, err)
	}
	if after.State != WorktreeStateReady {
		t.Fatalf("the chunk write must not change the state, got %q", after.State)
	}
	if !after.LastUsedAt.Equal(custom) {
		t.Fatalf("the chunk write must not change last_used_at: before=%v after=%v", before.LastUsedAt, after.LastUsedAt)
	}
	if after.ChunkVersion != before.ChunkVersion+1 {
		t.Fatalf("the chunk write must bump chunk_version by one: %d -> %d", before.ChunkVersion, after.ChunkVersion)
	}
}
