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

This section is read by every search of that workspace (`grepai_search` and `grepai search --workspace`), including `worktree` searches. With `backend: fts5`, an omitted `sqlite_path` resolves to `~/.cache/grepai-hybrid/<workspace>_fts.sqlite`; outside workspace mode, `.grepai/config.yaml` must set `sqlite_path` explicitly.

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
- **Index upkeep**: grepai opens the SQLite index read-only and never writes to it. The BM25 index must be built and kept in sync with the store's `chunks` table by a maintenance sync task (the `hybrid_search` maintenance CLI: `index` for a full rebuild, `sync` for an incremental reconcile — for example the `com.litellm.grepai-hybrid-sync` job on the Seed deployment). Without that file the `fts5` search fails with `hybrid BM25 index not found`, and results are only as fresh as the last sync.

### RRF Fusion

[Reciprocal Rank Fusion](https://plg.uwaterloo.ca/~gvcormac/cormacksigir09-rrf.pdf) merges ranked lists:

```
score(doc) = Σ 1/(k + rank_i) for each source
```

Benefits:
- No need to normalize scores between sources
- Robust to outliers
- Simple and effective
