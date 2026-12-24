package config

import (
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestSee1693WatchStateFileIsOwnerOnly pins the state file's privacy: the
// runtime bookkeeping records project mtimes and must stay owner-readable
// only, mirroring the config.yaml write mode.
func TestSee1693WatchStateFileIsOwnerOnly(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("owner-only file modes are a POSIX contract; windows file modes are not enforced")
	}
	root := t.TempDir()
	if err := SaveWatchState(root, time.Now()); err != nil {
		t.Fatalf("save watch state: %v", err)
	}
	info, err := os.Stat(GetWatchStatePath(root))
	if err != nil {
		t.Fatalf("stat state file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("watch_state.yaml must stay owner-only (0600), got %04o", perm)
	}
}

// TestSee1693ConfigSaveReplacesValueWhenKindChanges pins the merge's
// kind-change fallback: when the existing value's YAML kind differs from the
// fresh one, the fresh node must replace it wholesale (a scalar cannot be
// merged into a mapping).
func TestSee1693ConfigSaveReplacesValueWhenKindChanges(t *testing.T) {
	root := t.TempDir()
	// chunking is a mapping in the schema but a scalar in this stale file.
	see1693WriteFixture(t, root, "version: 1\nchunking: 5\n")

	cfg := DefaultConfig()
	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	after, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("re-read config: %v", err)
	}
	if strings.Contains(string(after), "chunking: 5") {
		t.Fatalf("a value whose YAML kind changed must be replaced wholesale, got:\n%s", string(after))
	}

	reloaded, err := Load(root)
	if err != nil {
		t.Fatalf("reload saved config: %v", err)
	}
	if reloaded.Chunking.Size != cfg.Chunking.Size || reloaded.Chunking.Overlap != cfg.Chunking.Overlap {
		t.Fatalf("chunking must fall back to the saved defaults, want %d/%d got %d/%d",
			cfg.Chunking.Size, cfg.Chunking.Overlap, reloaded.Chunking.Size, reloaded.Chunking.Overlap)
	}
}

// TestSee1693ConfigSaveRewritesStaleScalarTags pins the scalar in-place
// update's tag and style rewrite: an existing file whose scalar is quoted (so
// it carries a string tag) where the schema wants an int must still Save into
// a file that Load accepts (§SPEC-004: Load(Save(c)) == c). Keeping the stale
// tag or the existing quoting would emit a string the schema cannot decode.
func TestSee1693ConfigSaveRewritesStaleScalarTags(t *testing.T) {
	root := t.TempDir()
	see1693WriteFixture(t, root, "version: 1\nwatch:\n    debounce_ms: \"500\"\n")

	cfg := DefaultConfig()
	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	reloaded, err := Load(root)
	if err != nil {
		t.Fatalf("saved config must stay loadable, got %v", err)
	}
	if reloaded.Watch.DebounceMs != cfg.Watch.DebounceMs {
		t.Fatalf("debounce_ms must round-trip as an int, want %d got %d",
			cfg.Watch.DebounceMs, reloaded.Watch.DebounceMs)
	}
}

// TestSee1693ConfigSaveRepeatedListElementKeepsSingleComment pins the
// sequence merge's one-to-one reuse: when the fresh list repeats an element
// that exists once in the file, the surviving element's comments must appear
// exactly once, not once per repetition.
func TestSee1693ConfigSaveRepeatedListElementKeepsSingleComment(t *testing.T) {
	root := t.TempDir()
	see1693WriteFixture(t, root, see1693KOLConfigYAML)
	before, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	cfg, err := Load(root)
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	cfg.Ignore = append(cfg.Ignore, "addons/godot_mcp", "addons/godot_mcp")

	if err := cfg.Save(root); err != nil {
		t.Fatalf("save: %v", err)
	}
	after, err := os.ReadFile(GetConfigPath(root))
	if err != nil {
		t.Fatalf("re-read config: %v", err)
	}

	assertSee1693CommentsPreserved(t, before, after)

	reloaded, err := Load(root)
	if err != nil {
		t.Fatalf("reload saved config: %v", err)
	}
	want := append([]string{}, cfg.Ignore...)
	if !reflect.DeepEqual(reloaded.Ignore, want) {
		t.Fatalf("repeated ignore entry must round-trip, want %v got %v", want, reloaded.Ignore)
	}
}
