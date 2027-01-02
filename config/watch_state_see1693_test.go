package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// TestSee1693WatchStateRoundTrip pins §SPEC-002's storage shape: the state
// lives at <root>/.grepai/watch_state.yaml and carries exactly the
// last_index_time key.
func TestSee1693WatchStateRoundTrip(t *testing.T) {
	root := t.TempDir()
	ts := time.Date(2026, 12, 3, 10, 30, 0, 123456789, time.FixedZone("CST", 8*3600))

	if err := SaveWatchState(root, ts); err != nil {
		t.Fatalf("save watch state: %v", err)
	}

	path := GetWatchStatePath(root)
	if want := filepath.Join(root, ".grepai", "watch_state.yaml"); path != want {
		t.Fatalf("state path must be %s, got %s", want, path)
	}

	got, err := LoadWatchState(root)
	if err != nil {
		t.Fatalf("load watch state: %v", err)
	}
	if !got.Equal(ts) {
		t.Fatalf("last_index_time must round-trip, want %v got %v", ts, got)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read state file: %v", err)
	}
	var parsed map[string]any
	if err := yaml.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("parse state file: %v", err)
	}
	if _, ok := parsed["last_index_time"]; !ok {
		t.Fatalf("state file must carry last_index_time, got keys %v", parsed)
	}
	for k := range parsed {
		if k != "last_index_time" {
			t.Fatalf("watch_state.yaml must carry only last_index_time, found key %q", k)
		}
	}
}

// TestSee1693WatchStateLoadMissingFileYieldsZeroTime pins the fresh-project
// read: a missing state file is not an error and yields the zero time.
func TestSee1693WatchStateLoadMissingFileYieldsZeroTime(t *testing.T) {
	root := t.TempDir()
	got, err := LoadWatchState(root)
	if err != nil {
		t.Fatalf("missing state file must not error, got %v", err)
	}
	if !got.IsZero() {
		t.Fatalf("missing state file must yield zero time, got %v", got)
	}
}

// TestSee1693WatchStateCorruptFileFailsLoad pins the fail-loud read: a
// present-but-garbage state file must surface an error instead of silently
// zeroing the bookkeeping.
func TestSee1693WatchStateCorruptFileFailsLoad(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(GetConfigDir(root), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(GetWatchStatePath(root), []byte("last_index_time: [not-a-timestamp"), 0o644); err != nil {
		t.Fatalf("write corrupt state: %v", err)
	}
	if _, err := LoadWatchState(root); err == nil {
		t.Fatalf("corrupt state file must fail load")
	} else if !strings.Contains(err.Error(), "watch state") {
		t.Fatalf("error must name the watch state file, got %v", err)
	}
}

// TestSee1693WatchStateLoadDirectoryPathFails pins the read side of a state
// path that exists but cannot be read (a directory standing in for the
// file): Load must fail loudly instead of silently zeroing bookkeeping.
func TestSee1693WatchStateLoadDirectoryPathFails(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(GetWatchStatePath(root), 0o755); err != nil {
		t.Fatalf("mkdir state path: %v", err)
	}
	if _, err := LoadWatchState(root); err == nil {
		t.Fatalf("unreadable state path must fail load")
	} else if !strings.Contains(err.Error(), "failed to read watch state file") {
		t.Fatalf("error must name the read failure, got %v", err)
	}
}

// TestSee1693WatchStateSaveMkdirFailureFailsLoud pins the save-side config
// directory failure: a regular file occupying the .grepai path must abort
// the state write.
func TestSee1693WatchStateSaveMkdirFailureFailsLoud(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(GetConfigDir(root), []byte("not a directory"), 0o644); err != nil {
		t.Fatalf("write blocker file: %v", err)
	}
	if err := SaveWatchState(root, time.Now()); err == nil {
		t.Fatalf("state save must fail when .grepai cannot be created")
	} else if !strings.Contains(err.Error(), "failed to create config directory") {
		t.Fatalf("error must name the directory failure, got %v", err)
	}
}

// TestSee1693WatchStateSaveWriteFailureFailsLoud pins the fail-loud state
// write: an existing read-only watch_state.yaml must abort the save.
func TestSee1693WatchStateSaveWriteFailureFailsLoud(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("permission-based counterexample is ineffective for root")
	}
	root := t.TempDir()
	if err := os.MkdirAll(GetConfigDir(root), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	statePath := GetWatchStatePath(root)
	if err := os.WriteFile(statePath, []byte("last_index_time: 2026-01-01T00:00:00Z\n"), 0o644); err != nil {
		t.Fatalf("seed state file: %v", err)
	}
	if err := os.Chmod(statePath, 0o400); err != nil {
		t.Fatalf("chmod state file: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(statePath, 0o644) })

	if err := SaveWatchState(root, time.Now()); err == nil {
		t.Fatalf("state save must fail on a read-only state file")
	} else if !strings.Contains(err.Error(), "failed to write watch state file") {
		t.Fatalf("error must name the write failure, got %v", err)
	}
}

// TestSee1693YamlNodesEqualUndecodableNodes pins the equality helper's
// undecodable-node handling: a node that fails to decode is never treated as
// equal, on either side of the comparison.
func TestSee1693YamlNodesEqualUndecodableNodes(t *testing.T) {
	bad := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!timestamp", Value: "not-a-time"}
	good := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "2026-12-03T00:00:00Z"}

	if yamlNodesEqual(bad, good) {
		t.Fatalf("undecodable left side must not compare equal")
	}
	if yamlNodesEqual(good, bad) {
		t.Fatalf("undecodable right side must not compare equal")
	}
	if !yamlNodesEqual(good, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "2026-12-03T00:00:00Z"}) {
		t.Fatalf("equal scalars must compare equal")
	}
}

// TestSee1693WorktreeAutoInitCopiesWatchState pins the linked-worktree
// behavior: auto-initialization copies the state file together with the
// seeded index, so the worktree keeps the mtime skip; a main worktree
// without a state file must not fail the copy.
func TestSee1693WorktreeAutoInitCopiesWatchState(t *testing.T) {
	main := t.TempDir()
	if err := os.MkdirAll(GetConfigDir(main), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(GetConfigPath(main), []byte("version: 1\nstore:\n    backend: gob\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	ts := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
	if err := SaveWatchState(main, ts); err != nil {
		t.Fatalf("save state: %v", err)
	}

	wt := t.TempDir()
	if err := AutoInitWorktree(wt, main); err != nil {
		t.Fatalf("auto init worktree: %v", err)
	}

	got, err := LoadWatchState(wt)
	if err != nil {
		t.Fatalf("load copied state: %v", err)
	}
	if !got.Equal(ts) {
		t.Fatalf("copied state must keep last_index_time, want %v got %v", ts, got)
	}
}

// TestSee1693WorktreeAutoInitWithoutStateFileToleratesAbsence pins that the
// state copy is best-effort: no state file in the main worktree is fine.
func TestSee1693WorktreeAutoInitWithoutStateFileToleratesAbsence(t *testing.T) {
	main := t.TempDir()
	if err := os.MkdirAll(GetConfigDir(main), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(GetConfigPath(main), []byte("version: 1\nstore:\n    backend: gob\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	wt := t.TempDir()
	if err := AutoInitWorktree(wt, main); err != nil {
		t.Fatalf("auto init worktree: %v", err)
	}
	if _, err := os.Stat(filepath.Join(wt, ".grepai", "watch_state.yaml")); !os.IsNotExist(err) {
		t.Fatalf("no state file must be created when the main worktree has none, stat err=%v", err)
	}
}
