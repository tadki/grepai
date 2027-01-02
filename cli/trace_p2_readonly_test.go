package cli

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/rpg"
	"github.com/yoanbernabeu/grepai/trace"
)

// P2(b): read-only trace enrichment must not persist the GOB RPG index back to disk.
func TestP2EnrichTraceWithRPGDoesNotRewriteGOBIndex(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("USERPROFILE", os.Getenv("HOME"))

	cfg := config.DefaultConfig()
	cfg.RPG.Enabled = true
	cfg.Store.Backend = "gob"
	if err := cfg.Save(root); err != nil {
		t.Fatalf("save config: %v", err)
	}

	catID := "cli-p2-cat"
	fid := rpg.MakeNodeID(rpg.KindFile, "main.go")
	sid := rpg.MakeNodeID(rpg.KindSymbol, "main.go", "AlphaFn")
	st := rpg.NewGOBRPGStore(config.GetRPGIndexPath(root))
	st.GetGraph().AddNode(&rpg.Node{ID: catID, Kind: rpg.KindCategory, Feature: "cli-auth", UpdatedAt: time.Now()})
	st.GetGraph().AddNode(&rpg.Node{ID: fid, Kind: rpg.KindFile, Path: "main.go", UpdatedAt: time.Now()})
	st.GetGraph().AddNode(&rpg.Node{ID: sid, Kind: rpg.KindSymbol, SymbolName: "AlphaFn", Path: "main.go", UpdatedAt: time.Now()})
	st.GetGraph().AddEdge(&rpg.Edge{From: catID, To: fid, Type: rpg.EdgeFeatureParent, UpdatedAt: time.Now()})
	st.GetGraph().AddEdge(&rpg.Edge{From: fid, To: sid, Type: rpg.EdgeContains, UpdatedAt: time.Now()})
	if err := st.Persist(context.Background()); err != nil {
		t.Fatalf("persist rpg: %v", err)
	}
	_ = st.Close()

	rpgPath := config.GetRPGIndexPath(root)
	beforeBytes, err := os.ReadFile(rpgPath)
	if err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	if err := os.Chtimes(rpgPath, old, old); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}
	stInfo, err := os.Stat(rpgPath)
	if err != nil {
		t.Fatal(err)
	}
	wantTime := stInfo.ModTime()

	loadedCfg, err := config.Load(root)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	res := trace.TraceResult{Query: "AlphaFn", Mode: "fast", Symbol: &trace.Symbol{Name: "AlphaFn", File: "main.go"}}
	enrichTraceWithRPG(root, loadedCfg, &res)

	if res.Symbol.FeaturePath != "cli-auth" {
		t.Fatalf("precondition: enrichment must find feature path, got %q", res.Symbol.FeaturePath)
	}

	afterInfo, err := os.Stat(rpgPath)
	if err != nil {
		t.Fatal(err)
	}
	if !afterInfo.ModTime().Equal(wantTime) {
		t.Fatalf("read-only CLI trace enrichment rewrote %s: mtime changed from %v to %v", rpgPath, wantTime, afterInfo.ModTime())
	}
	afterBytes, err := os.ReadFile(rpgPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(afterBytes) != string(beforeBytes) {
		t.Fatalf("read-only CLI trace enrichment changed bytes of %s", rpgPath)
	}
}
