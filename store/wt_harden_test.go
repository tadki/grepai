package store

import (
	"context"
	"testing"
	"time"
)

// TestWTSHardenRecycleIdleProjectHonorsRearmRace covers the R2 LOW-5 guard:
// the idle recycle only fires when the scope is still idle at the moment of
// its own guarded UPDATE. A query (or task-activity touch) that lands between
// the sweep's listing and the recycle statement wins — the re-armed scope's
// data must survive untouched and its state must stay ready.
func TestWTSHardenRecycleIdleProjectHonorsRearmRace(t *testing.T) {
	dsn := wtStoreTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const dims = 3
	const ns = "wt-rearm-race-namespace"
	root := "/tmp/see1808-race-" + wtRandomSuffix(t)
	st := wtStoreTestStore(t, ctx, dsn, root, dims, ns)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = st.DeleteProjectData(cctx, root)
	})

	now := time.Now()
	if err := st.SaveChunks(ctx, []Chunk{{
		ID: root + "/src/a.go_0", FilePath: root + "/src/a.go", StartLine: 1, EndLine: 2,
		Content: "rearm race probe", Vector: []float32{1, 0, 0},
		Hash: "race-hash", ContentHash: "race-chash", UpdatedAt: now,
	}}); err != nil {
		t.Fatalf("seed chunks: %v", err)
	}
	if err := st.SaveDocument(ctx, Document{Path: root + "/src/a.go", Hash: "race-hash", ChunkIDs: []string{root + "/src/a.go_0"}}); err != nil {
		t.Fatalf("seed doc: %v", err)
	}
	if err := st.Registry().EnsureEntry(ctx, root, now); err != nil {
		t.Fatalf("registry entry: %v", err)
	}
	if err := st.Registry().SetState(ctx, root, WorktreeStateReady, now); err != nil {
		t.Fatalf("registry ready: %v", err)
	}
	// The sweep lists the scope off this stale last_used_at...
	if err := st.Registry().Touch(ctx, root, now.Add(-25*time.Hour)); err != nil {
		t.Fatalf("backdate last_used: %v", err)
	}
	// ...but a query lands between the listing and the sweep's recycle
	// statement: last_used_at is refreshed, state stays ready.
	if err := st.Registry().Touch(ctx, root, now); err != nil {
		t.Fatalf("rearm touch: %v", err)
	}

	if err := st.RecycleIdleProject(ctx, root, now.Add(-24*time.Hour), now); err != nil {
		t.Fatalf("RecycleIdleProject: %v", err)
	}

	entry, err := st.Registry().Get(ctx, root)
	if err != nil || entry == nil {
		t.Fatalf("registry entry after race recycle: entry=%v err=%v", entry, err)
	}
	if entry.State != WorktreeStateReady {
		t.Fatalf("the re-armed scope must not be recycled, state=%q", entry.State)
	}
	stats, err := st.GetStats(ctx)
	if err != nil {
		t.Fatalf("stats after race recycle: %v", err)
	}
	if stats.TotalChunks != 1 || stats.TotalFiles != 1 {
		t.Fatalf("the re-armed scope's data must survive the race recycle: %+v", stats)
	}
}
