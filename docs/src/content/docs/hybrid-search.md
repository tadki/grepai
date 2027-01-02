---
title: Hybrid Search
description: Combine vector and text search with RRF
---

Hybrid search combines vector similarity with text matching using Reciprocal Rank Fusion (RRF). This improves results for queries containing exact identifiers or keywords.

## How It Works

```
Query: "handleAuth authentication"
        │
        ├─► Vector Search ──► [chunk_a, chunk_b, chunk_c]
        │                      rank 0    rank 1    rank 2
        │
        └─► Text Search ────► [chunk_b, chunk_d, chunk_a]
                               rank 0    rank 1    rank 2
        │
        ▼
    RRF Fusion: score = Σ 1/(k + rank)
        │
        ▼
    [chunk_b, chunk_a, chunk_c, chunk_d]
     (appears in both lists = higher score)
```

1. **Vector search**: Semantic similarity via embeddings (existing behavior)
2. **Text search**: Simple keyword matching in chunk content
3. **RRF fusion**: Combines rankings from both sources

## Configuration

Disabled by default. Enable in `.grepai/config.yaml`:

```yaml
search:
  hybrid:
    enabled: true
    k: 60   # RRF constant (default: 60)
```

`backend` selects the lexical leg (see Technical Details below): `native` (the default when omitted) or `fts5`.

### The `k` parameter

The RRF formula is: `score(doc) = Σ 1/(k + rank_i)`

- **Higher k** (e.g., 100): More weight to documents appearing in multiple lists
- **Lower k** (e.g., 30): More weight to top-ranked documents in each list
- **Default (60)**: Balanced weighting

### Workspace configuration

In workspace mode, hybrid search is configured per workspace in `~/.grepai/workspace.yaml`, under `workspaces.<name>.search.hybrid`:

```yaml
workspaces:
  my-fullstack:
    # name, store, embedder and projects are omitted here
    search:
      hybrid:
        enabled: true
        k: 60            # RRF constant (default: 60)
        backend: fts5    # SQLite FTS5 BM25 leg (default: native)
        sqlite_path: /home/<user>/.cache/grepai-hybrid/my-fullstack_fts.sqlite
```

This section is read by every search of that workspace (`grepai_search` and `grepai search --workspace`), including `worktree` searches — which reuse these settings but read their own SQLite file (see Worktree Lexical Index below). With `backend: fts5`, an omitted `sqlite_path` resolves to `~/.cache/grepai-hybrid/<workspace>_fts.sqlite`; outside workspace mode, `.grepai/config.yaml` must set `sqlite_path` explicitly.

## When to Enable

Enable hybrid search when:

- Queries often include exact function/class names
- You mix natural language with identifiers (e.g., "handleAuth function")
- Vector-only search misses obvious keyword matches
- You search for specific variable or method names

## Examples

| Query | Vector-only | Hybrid |
|-------|-------------|--------|
| `handleUserLogin` | May miss if embedding doesn't capture identifier | Finds exact matches |
| `authentication flow` | Good semantic match | Same quality |
| `validateEmail function in user module` | Partial match | Better: combines semantic + keyword |

## Performance Note

Only the `native` backend loads all chunks into memory for text matching. For very large indexes (100k+ chunks), this may add latency. The `fts5` backend does not: it queries the SQLite BM25 index and reads back only the matching rows, which keeps it viable for large workspace indexes.

With the `native` backend, consider keeping hybrid search disabled for:
- Very large monorepos
- Purely semantic queries (no identifiers)
- Performance-critical use cases

## Technical Details

The lexical leg is pluggable: `backend` selects one of the two implementations below.

### Text Search (`backend: native`)

The default. Simple keyword matching over every chunk:
- Query is tokenized into words (lowercase, min 2 chars)
- Each chunk is scored by: `matches / total_words`
- Results sorted by score

Every chunk is fetched from the store and scored in memory on each search, which is what the Performance Note above is about.

### FTS5 BM25 (`backend: fts5`)

Ranks with real BM25 scores from a local SQLite FTS5 index instead of substring scoring:

- **BM25 ranking**: query terms are split on whitespace. Terms of 3 or more characters are matched against the FTS5 `trigram` index (each term as a quoted phrase, OR-joined) and ranked by SQLite's `bm25()`, best first. Trigram tokenization also makes CJK substrings searchable without a word segmenter.
- **Short-term fallback**: terms shorter than 3 characters (for example 2-character CJK words) cannot match a trigram index. They fall back to the store's `SubstringSearch` (Postgres only; on stores without it they simply do not match), and duplicates are removed with the FTS ordering winning.
- **Fusion**: the BM25 ranking is fused with the vector leg by the RRF formula below (`k` defaults to 60).
- **Index upkeep**: grepai opens the SQLite index read-only and never writes to it. The BM25 index must be built and kept in sync with the store's `chunks` table by a maintenance sync task (the `hybrid_search` maintenance CLI: `index` for a full rebuild, `sync` for an incremental reconcile — for example the `com.litellm.grepai-hybrid-sync` job on the Seed deployment). Without that file the `fts5` search fails with `hybrid BM25 index not found`, and results are only as fresh as the last sync. This describes the baseline index only: worktree rows never enter the `chunks` table, and worktree searches read a separate file that `mcp-serve` maintains itself (see Worktree Lexical Index below).
- **Lexical failure**: when the BM25 leg fails while a search runs (for example `SQLITE_BUSY` because the index file is locked), the search does not fail. It logs the error and returns the vector results on their own, which then go through the usual boost/dedup/truncate pipeline. A missing index file is not this case: the baseline search treats it as an error and fails as described above.

### Worktree Lexical Index (`worktrees_fts.sqlite`)

A `worktree` search uses the ranking described above — BM25 over the worktree lexical file, short terms through `SubstringSearch` over the worktree's own tables — but never reads the baseline SQLite index. The BM25 rows of all worktrees live in one separate file, `worktrees_fts.sqlite`, next to the baseline index (in the directory of `search.hybrid.sqlite_path`, so `~/.cache/grepai-hybrid/worktrees_fts.sqlite` when `sqlite_path` is omitted). Nothing needs to be added to `workspace.yaml` for it.

- **Same table shape**: `chunks_fts` is created with the same statement as in the baseline index, including `tokenize='trigram'`, so trigram matching and `bm25()` ranking behave identically. The file is opened in WAL mode from the start, so writes do not block concurrent searches.
- **Upkeep by `mcp-serve`**: no script or scheduled job maintains this file. The first worktree search that `grepai mcp-serve` serves starts a sync loop inside that process, which then runs once per second. Each pass compares a per-worktree `chunk_version` counter kept in `grepai_worktree_registry` and re-reads only the worktrees whose counter changed. Rows are deleted and rewritten through their SQLite `rowid`, in transactions of at most 500 rows, so a worktree's lexical rows normally follow its index data within seconds. When a worktree's index data is recycled, its lexical rows are removed the same way.
- **One-time ledger repair after an upgrade**: a file written by a version before the current ledger generation may hold ledger entries that point at deleted rows or at rows since reused by another worktree. The first sync pass after such an upgrade drops those entries, logs `worktree lexical syncer: healed wt_fts_meta ledger (generation <n>): removed <n> stale rows` when it removed any, and re-reads every worktree once against Postgres so that lexical rows the ledger had lost are written again. The file then records its generation, and a normal restart neither repeats the repair nor re-reads unchanged worktrees.
- **Starts before the first ready worktree**: with `backend: fts5`, the sync loop is started by the first worktree query `grepai mcp-serve` handles, even when that query is still rejected by the ready check (`worktree_indexing` or `worktree_not_indexed_or_recycled`). The file is created at that point and filled on the loop's next pass with whatever the worktree tables hold. A worktree that has just been seeded therefore gets its lexical rows while it already answers queries: a search in that moment fuses BM25 over the rows synced so far with the complete vector results. Since a background task can never write to a recycled or removed worktree, its lexical rows do not reappear once they have been removed.
- **Kept per worktree**: the sync loop lists each lexical row it writes in a ledger table, `wt_fts_meta`, with its worktree and its SQLite `rowid`, and adds and removes ledger entries in the same transaction as their rows. For a worktree search the BM25 query does not rank the whole shared file: it finds the worktree in the ledger, ranks the matches only inside the `rowid` span that covers that worktree's rows, then fetches the rows in rank order, keeps those under the worktree's path prefix and stops once it has `limit` of them. This returns the same rows and scores as ranking the whole file and keeping the worktree's rows. A `path` inside the worktree narrows the prefix that is kept, not the ranked span; a prefix that belongs to no worktree in the ledger gets no BM25 results instead of a scan of the file.
- **Degradation**: if `worktrees_fts.sqlite` does not exist yet (for example because the sync loop could not be started), or the BM25 leg fails during the query, the worktree search returns the vector results alone instead of failing.

### RRF Fusion

[Reciprocal Rank Fusion](https://plg.uwaterloo.ca/~gvcormac/cormacksigir09-rrf.pdf) merges ranked lists:

```
score(doc) = Σ 1/(k + rank_i) for each source
```

Benefits:
- No need to normalize scores between sources
- Robust to outliers
- Simple and effective
