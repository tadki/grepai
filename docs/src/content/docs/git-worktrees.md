---
title: Git Worktrees
description: Use grepai seamlessly across git worktrees
---

## Git Worktree Support

grepai automatically detects [git worktrees](https://git-scm.com/docs/git-worktree) and provides zero-config setup for linked worktrees. If you work on multiple branches in parallel using `git worktree add`, grepai handles everything transparently.

### How It Works

When you run any grepai command (`search`, `trace`, `watch`) from a **linked worktree**, grepai:

1. **Detects** that you're in a linked worktree (not the main repository)
2. **Locates** the main worktree's `.grepai/` directory
3. **Auto-initializes** a local `.grepai/` by copying `config.yaml`, `index.gob`, `symbols.gob`, and `watch_state.yaml` (when present) from the main worktree
4. **Adds** `.grepai/` to the worktree's `.gitignore`

This means `search` and `trace` work immediately in any worktree, without re-indexing.

### Quick Start

```bash
# Your main project already has grepai set up
cd /path/to/my-project
grepai watch  # index is built here

# Create a linked worktree for a feature branch
git worktree add ../my-project-feature feature-branch

# grepai works immediately in the linked worktree
cd ../my-project-feature
grepai search "authentication flow"   # uses copied index
grepai trace callers "HandleRequest"   # uses copied symbols
```

No `grepai init` or `grepai watch` required in the linked worktree — it just works.

### Explicit Initialization with `--inherit`

If you prefer to explicitly initialize a worktree (or want to customize the config afterwards), use the `--inherit` flag:

```bash
cd /path/to/my-worktree
grepai init --inherit
```

This will:
- Detect the main worktree automatically
- Copy its configuration
- Display backend information
- Let you proceed to `grepai watch` for incremental updates

You can also combine it with `--yes` for fully non-interactive setup:

```bash
grepai init --inherit --yes
```

### Backend Behavior

Each worktree gets its own `.grepai/` directory for isolation. The behavior differs depending on your storage backend:

| Backend | Behavior |
|---------|----------|
| **GOB** | Index is copied as a seed. Each worktree maintains an **independent index**. Changes in one worktree don't affect the other. |
| **PostgreSQL / Qdrant** | Config is inherited. Each worktree scopes its data within the **shared store**. Embeddings can be reused across worktrees. |

For teams using multiple worktrees, PostgreSQL or Qdrant backends are recommended for shared indexing.

### Worktree Identification

Each repository is identified by a stable **Worktree ID**: a 12-character hex string derived from the SHA-256 hash of the git common directory. This ID is the same for the main worktree and all linked worktrees of the same repository.

```bash
grepai init --inherit
# Output:
# Git worktree detected.
#   Main worktree: /path/to/main-repo
#   Worktree ID:   0adda787cae4
#   Backend:       gob
```

### Running `grepai watch` in a Worktree

After auto-init, you can optionally run `grepai watch` in the linked worktree to get **incremental updates** for worktree-specific changes:

```bash
cd /path/to/my-worktree
grepai watch
```

This re-indexes only the files that differ from the copied seed index, keeping your worktree's index up to date.

### What Gets Copied

| File | Purpose | Required |
|------|---------|----------|
| `config.yaml` | Embedder/store configuration | Yes |
| `index.gob` | Vector index (search seed) | No (optional) |
| `symbols.gob` | Symbol index (trace seed) | No (optional) |
| `watch_state.yaml` | Last-index timestamp for the mtime fast path | No (optional) |

If `config.yaml` is missing from the main worktree, auto-init will not proceed.

`watch_state.yaml` is runtime state, not configuration, and is copied only when present. A missing state file just means the next scan performs content-hash checks and then recreates it. Watch never rewrites the copied `config.yaml`; a legacy `watch.last_index_time` entry in that file is not used.

### Disabling Worktree Discovery

By default, `grepai watch` in the main worktree discovers all linked worktrees, auto-initializes them, and watches them alongside the main project. If you use many short-lived worktrees (e.g. AI-agent sessions) this multiplies indexing work and memory. Opt out in the **main worktree's** `.grepai/config.yaml`:

```yaml
watch:
  discover_worktrees: false
```

The option is re-read on every discovery pass, so toggling it takes effect within seconds — no watcher restart needed. Worktrees already being watched are released on the next pass. The key is only consulted in the main worktree's config; setting it inside a linked worktree's copy has no effect. If the config can't be parsed, discovery is skipped for that pass (fail closed) and a warning is logged.

### Troubleshooting

| Problem | Solution |
|---------|----------|
| Auto-init doesn't trigger | Verify the main worktree has `.grepai/config.yaml`. Run `grepai init` in the main worktree first. Check that `watch.discover_worktrees` is not set to `false`. |
| Search returns stale results | Run `grepai watch` in the linked worktree to update the index with worktree-specific changes. |
| "not a git repository" error | Ensure `git` is installed and the directory is a valid git worktree. |
| Want shared indexing | Switch to `postgres` or `qdrant` backend for cross-worktree index sharing. |
| Too many worktrees indexed / high memory | Set `watch.discover_worktrees: false` in the main worktree's config (see above), or prune stale worktrees with `git worktree remove` + `git worktree prune`. |

### Workspace Mode vs Local Worktree Mode

Everything above describes **single-project** mode: grepai runs inside your own checkout, and each linked worktree gets its `.grepai/` by copying the main worktree's. A shared **workspace** deployment works differently. With `grepai mcp-serve --workspace <name>` the MCP server is deployed separately from your checkouts: it answers from the index of the registered project directories and does not copy a local `.grepai/` into a worktree, so an agent's worktree checkout is not part of the workspace baseline.

To search what a worktree itself contains, pass its absolute path as the `worktree` parameter of `grepai_search`:

```text
Tool: grepai_search
Arguments: {"query": "authentication flow", "worktree": "/abs/path/to/worktree", "path": "src/"}
```

- The worktree is identified by its root path, not by the Worktree ID: the Worktree ID is the same for the main worktree and all linked worktrees, so it cannot tell them apart.
- `file_path` values are absolute paths inside the worktree, and `path` is relative to the worktree root.
- Each worktree's private index is maintained by a separate `grepai watch-worktrees` process that reads the worktree files without writing into the worktree. It is stored apart from the workspace baseline: chunks and documents go to dedicated tables (`grepai_worktree_chunks`, `grepai_worktree_documents`) in the workspace store's Postgres database — the same database as the baseline `chunks`/`documents` tables, which never receive worktree rows — and the lifecycle is tracked in `grepai_worktree_registry`. The worktree root path is the `project_id` in all three tables.
- The rows have the same shape as rows written by the indexer: a chunk's `id` and `file_path` carry the worktree root prefix, and a document's `chunk_ids` keep the relative form `<relative path>_<suffix>` — for the rows the seed copies too. `grepai_worktree_chunks` has the same partial index as the baseline `chunks` table, `(project_id, content_hash, embedding_cache_namespace) WHERE content_hash != ''`, so a lookup that reuses an embedding by content hash does not scan a whole worktree.
- The BM25 rows of all worktrees go to one shared SQLite file, `worktrees_fts.sqlite`, in the directory of the workspace's baseline FTS5 index; worktree data never reaches the baseline index file (see [Hybrid Search](/grepai/hybrid-search/)). Both the tables and the SQLite file live on the workspace side, next to the baseline data (on the Seed deployment: the 210 host, which also runs `mcp-serve` and its sync loop for that file); the machine running `watch-worktrees` keeps no index files of its own.
- Only `grepai_search` supports `worktree`; the other MCP tools keep answering from the regular index. See [MCP Integration](/grepai/mcp/) for the parameter details.

#### Seeded from the Baseline

A fresh worktree usually differs from its baseline project in only a few files, so `grepai watch-worktrees` does not index it from scratch. Before a worktree's first reconcile it copies the baseline project's chunks (vectors included) and documents into the worktree tables inside Postgres (`INSERT ... SELECT`): it takes the baseline rows under `<workspace>/<project>/` of the registered project whose git `origin` matches the worktree's, and rewrites the path prefix to the worktree root. The copy itself moves no vector over the network and does not call the embedding model. The indexer then skips every file whose content hash is unchanged and only processes added, modified and deleted files, which is what makes a new worktree searchable within seconds. If the baseline has no rows for that project, the seed copies nothing and the worktree is indexed in full.

A new worktree does not wait for those files to be indexed. When the seed has copied at least one chunk, `watch-worktrees` marks the index ready as soon as the seed has finished — the copied data already matches the baseline — and `grepai_search` answers from it. The files that differ from the baseline (added, modified or deleted in the worktree) are then caught up in the background, as described under Background Catch-up below. Until that catch-up has processed a file, results for it still reflect the baseline: a file changed or deleted in the worktree can still be returned with its baseline content, and a file added in the worktree is not found yet. When the seed copies nothing, there is no data to serve early, and the index becomes ready only once the worktree's files have been indexed without embedding errors.

#### `grepai watch-worktrees` Flags

| Flag | Default | Purpose |
|------|---------|---------|
| `--workspace` | `Seed` | Workspace whose registered projects define the origin allow-list |
| `--scan-root` | `/home/jerry/multica_workspaces` | Root directory scanned for Multica worktree workdirs |
| `--discovery-interval` | `1s` | Tick cadence for discovering new worktree directories |
| `--scan-interval` | `10s` | Reconciliation cadence for active worktrees |
| `--idle-interval` | `5m0s` | Reconciliation cadence for worktrees whose task has ended |
| `--idle-ttl` | `24h0m0s` | Recycle a worktree's index data after this much time without any use (query or active task), even if the directory still exists |
| `--confirm-interval` | `5s` | Wait before re-checking a vanished worktree directory |
| `--discovery-rounds` | `2` | Consecutive sightings required before adopting a new active worktree |
| `--log-dir` | `<os log dir>/watch-worktrees` | Dedicated log directory for the single-instance PID lock |
| `--prune-all` | `false` | Delete every non-workspace index under `--scan-root` once, then exit |

The five duration flags must be positive; any other value is rejected before a database connection is made.

#### Scheduling

A single `watch-worktrees` process — single-instance through the PID lock in `--log-dir`, separate from the `grepai watch` lock — covers every worktree under `--scan-root`:

1. A round runs every `--discovery-interval`. A new directory is adopted once it has been seen in `--discovery-rounds` consecutive rounds while its Multica task is active; its first index is built in the adopting round.
2. An adopted worktree is reconciled every `--scan-interval` while its task is active. Once the task has ended it is reconciled every `--idle-interval` plus a fixed per-worktree offset of at most a fifth of that interval — 4 to 6 minutes with the default — so that idle worktrees do not all come due in the same round, while the average period across worktrees stays `--idle-interval`.
3. Newly discovered worktrees and worktrees waiting for a (re)build are dispatched before the steady-state reconciliations, with at most 2 reconciliations running at the same time.
4. Dispatching never waits for a running reconciliation. A worktree is due again once its period (`--scan-interval`, or the idle period of rule 2) has elapsed since its last reconciliation was dispatched, so the period is measured from the dispatch, not from the completion. Due worktrees that find no free slot stay due and are dispatched in the next round as soon as a slot frees up; they do not have to wait for another period. Among the steady-state reconciliations, worktrees whose task is active are dispatched before idle ones, so a due active worktree is not queued behind waiting idle ones; within one class, the worktree that has gone longest without a reconciliation is dispatched first.

Only directories whose git `origin` matches a project registered in the workspace are indexed; everything else under `--scan-root` is ignored.

#### Background Catch-up

Indexing the files that differ from the baseline can mean many embedding calls, so `watch-worktrees` keeps that work off the reconciliation slots above. The catch-up runs on an executor of its own — one background task at a time, beside the 2 reconciliation slots and not counted against them — and follows these rules:

- **One writer per worktree**: a catch-up task and a regular reconciliation never run on the same worktree at the same time. A catch-up that comes up while a reconciliation holds the worktree is skipped, and a reconciliation that falls due while a catch-up holds it is skipped too; a later pass picks up whatever is left.
- **Queued at most once**: a worktree with a catch-up queued or running is not queued again. Once its catch-up task has ended — finished, skipped, failed or out of time — it can be queued again.
- **Newest edits first**: a catch-up indexes one file at a time and rescans the tree between files, always taking the file that was modified most recently. A file created or modified while the catch-up is running is therefore indexed ahead of the remaining backlog.
- **Bounded regular reconciliations**: a regular reconciliation loads the worktree's document hashes in one query and indexes only *fresh edits* itself, meaning files modified at or after the worktree's freshness watermark: the later of the start of its previous regular reconciliation and the moment its seed completed (the `watch-worktrees` start time when it is first seen after a restart), less 2 seconds. It starts no further file once it has indexed 8 files or 5 seconds have passed since the pass began, and it gives up on a single file whose indexing takes more than 5 seconds; these three limits are fixed values, not flags. Any other changed file, including the files a fresh checkout differs in, is left to the catch-up executor, so a long backlog never occupies a reconciliation slot. A file whose embedding runs out of time is left to the catch-up as well and is not searchable until a later pass has indexed it. A file deleted from the worktree needs no embedding and is removed by whichever pass sees it first.
- **Time limit**: one catch-up run is given at most 30 minutes. Files it could not finish are handed to a later run by the worktree's next regular reconciliation.

#### Lifecycle and Recycling

A worktree's index lives as long as its directory exists. Two rules recycle it:

- **Directory confirmed gone**: when the directory of a tracked worktree disappears, `watch-worktrees` waits `--confirm-interval` and checks again. Only a second confirmed absence recycles the index; a directory that is back keeps its index.
- **Unused for `--idle-ttl`**: an index that nobody used for `--idle-ttl` (default 24h) is recycled whether or not its directory still exists. `watch-worktrees` checks for such indexes about once a minute.

A use is a `grepai_search` query for that worktree, or an owning Multica task that is still active. Reconciling a worktree is not a use, so periodic reconciliation does not keep an unused index alive.

Recycling deletes the worktree's chunks and documents. The directory rule also deletes its registry row, so a later query gets `worktree_not_indexed_or_recycled`; the idle rule keeps the row with the state `recycled`, so a later query gets `worktree_indexing`. In both cases, as long as its directory exists, the worktree is rebuilt automatically — seeded from the baseline again — when it is queried or its task becomes active again, and answers with results once the rebuild has finished without embedding errors. Its BM25 rows in `worktrees_fts.sqlite` are dropped by the `mcp-serve` sync loop shortly after; there is no separate cleanup step for them.

Recycling is mutually exclusive with indexing. While a reconciliation or a catch-up task is running on a worktree, a recycle due for it is deferred: the directory rule is retried in the next round, the idle rule in the next sweep. Once a worktree has been recycled, or its directory is confirmed gone, it stays that way until a query or an active task asks for it again — a background task that was queued or running for it stops without writing chunks, documents or the ready marker, so a query keeps getting `worktree_indexing` or `worktree_not_indexed_or_recycled` rather than results from a half-built index. A rebuild starts with the seed again, so a rebuilt worktree answers queries as soon as the seed has finished and catches up its differing files in the background, just like a new one.

#### Log Output

Each reconciliation pass — a regular reconciliation or a catch-up — logs one summary line when it finishes:

```text
watch-worktrees: reconcile pass <root> scanned=<n> indexed=<n> deleted=<n> skipped=<n> remaining=<n> aborted=<false|true> elapsed=<duration>
```

`scanned` is the number of files seen by the tree scan, `skipped` the files it left untouched (unchanged since they were last indexed, or already handled in this pass), `indexed` and `deleted` the files the pass indexed and removed, `remaining` the changed files the pass did not get to, `aborted` whether it stopped because the worktree vanished or was recycled, and `elapsed` its wall time. A regular reconciliation logs `handed <n> file(s) to catch-up` right before it hands its `remaining` files over. A reconciliation that releases a worktree right after its seed logs `queryable after seed (<n> chunks, <n> docs); diff catch-up queued` instead of a summary line; the catch-up that follows then logs its own summary line.

#### Pruning

`grepai watch-worktrees --prune-all` deletes, once and then exits, the complete index of every worktree whose root path lies under `--scan-root`: its rows in `grepai_worktree_chunks`, `grepai_worktree_documents` and `grepai_worktree_registry`. The baseline `chunks`/`documents` tables and the baseline FTS5 index are never touched, and an empty, relative or filesystem-root `--scan-root` is refused. The pruned worktrees' rows in `worktrees_fts.sqlite` are dropped by the `mcp-serve` sync loop afterwards.
