package cli

import (
	"context"

	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
)

// reconcileWorktreeIndex is a test-only helper: it runs one unbounded
// zero-watermark indexing pass for a single worktree (wtPassOptions{}).
// The ready marker is (re)written only when the pass converged without any
// embedding error, and it reports whether the marker was (re)written.
// The production reconcile paths call runWorktreePass directly; this helper
// survives only because the ready-gate / seed / hotfix contract tests drive
// a whole legacy-style pass through one call.
func reconcileWorktreeIndex(ctx context.Context, wtStore store.VectorStore, rootPath string, emb embedder.Embedder, chunker *indexer.Chunker, scanner *indexer.Scanner) (bool, error) {
	res, err := runWorktreePass(ctx, wtStore, rootPath, emb, chunker, scanner, wtPassOptions{})
	if err != nil {
		return false, err
	}
	if res.remaining > 0 || res.aborted {
		return false, nil
	}
	return res.ready, nil
}
