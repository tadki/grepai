package trace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func roSymFixture(t *testing.T, root string) (*GOBSymbolStore, string) {
	t.Helper()
	path := filepath.Join(root, "symbols.gob")
	w := NewGOBSymbolStore(path)
	ctx := context.Background()
	if err := w.SaveFile(ctx, "main.go", []Symbol{{Name: "Foo", File: "main.go", Line: 3, Kind: KindFunction, Language: "go"}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Persist(ctx); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	return w, path
}

func TestReadOnlyGOBSymbolStoreLoadsExistingWithoutWriting(t *testing.T) {
	_, path := roSymFixture(t, t.TempDir())
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	wantTime := st.ModTime()
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	ro := NewReadOnlyGOBSymbolStore(path)
	ctx := context.Background()
	if err := ro.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	syms, err := ro.LookupSymbol(ctx, "Foo")
	if err != nil || len(syms) != 1 || syms[0].Name != "Foo" {
		t.Fatalf("LookupSymbol on read-only store failed: %v syms=%+v", err, syms)
	}
	if err := ro.Persist(ctx); err != nil {
		t.Fatalf("Persist on read-only store must be a no-op nil, got %v", err)
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	after, _ := os.ReadFile(path)
	info, _ := os.Stat(path)
	if string(before) != string(after) || !info.ModTime().Equal(wantTime) {
		t.Fatalf("read-only store modified index file on disk")
	}
}

func TestReadOnlyGOBSymbolStoreMissingIndexCreatesNothing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "symbols.gob")
	ro := NewReadOnlyGOBSymbolStore(path)
	ctx := context.Background()
	if err := ro.Load(ctx); err != nil {
		t.Fatalf("Load on missing index must return nil, got %v", err)
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := ro.Persist(ctx); err != nil {
		t.Fatalf("Persist must be no-op nil, got %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("index file must not be created: err=%v", err)
	}
	if _, err := os.Stat(path + ".lock"); !os.IsNotExist(err) {
		t.Fatalf("lock file must not be created for a missing index: err=%v", err)
	}
	if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
		t.Fatalf("directory must not be created for a missing read-only load: err=%v", err)
	}
	syms, err := ro.LookupSymbol(ctx, "Foo")
	if err != nil || len(syms) != 0 {
		t.Fatalf("missing store must answer empty results, got %v %+v", err, syms)
	}
}

func TestReadOnlyGOBSymbolStoreRejectsWriteMethods(t *testing.T) {
	_, path := roSymFixture(t, t.TempDir())
	ro := NewReadOnlyGOBSymbolStore(path)
	ctx := context.Background()
	if err := ro.Load(ctx); err != nil {
		t.Fatal(err)
	}

	writes := map[string]func() error{
		"SaveFile": func() error {
			return ro.SaveFile(ctx, "other.go", []Symbol{{Name: "Bar", File: "other.go"}}, nil)
		},
		"SaveFileWithContentHash": func() error {
			return ro.SaveFileWithContentHash(ctx, "other.go", "h", []Symbol{{Name: "Bar", File: "other.go"}}, nil)
		},
		"SaveFileWithSignature": func() error {
			return ro.SaveFileWithSignature(ctx, "other.go", "h", "v1", []Symbol{{Name: "Bar", File: "other.go"}}, nil)
		},
		"DeleteFile": func() error {
			return ro.DeleteFile(ctx, "main.go")
		},
	}
	for name, fn := range writes {
		err := fn()
		if err == nil || !errors.Is(err, ErrSymbolStoreReadOnly) {
			t.Fatalf("%s on read-only store must return ErrSymbolStoreReadOnly, got %v", name, err)
		}
	}

	// In-memory state must also be untouched by rejected writes.
	syms, _ := ro.LookupSymbol(ctx, "Foo")
	if len(syms) != 1 {
		t.Fatalf("rejected write mutated in-memory symbols: %+v", syms)
	}
}

func TestWritableGOBSymbolStoreCloseStillPersists(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "w.gob")
	w := NewGOBSymbolStore(path)
	ctx := context.Background()
	if err := w.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.SaveFile(ctx, "main.go", []Symbol{{Name: "WriterSym", File: "main.go"}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("writable Close must persist to disk: %v", err)
	}
}
