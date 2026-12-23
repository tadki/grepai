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
- Each worktree's private index lives in the workspace store under the worktree root path as its project id, and is maintained by a separate `grepai watch-worktrees` process that reads the worktree files without writing into the worktree.
- The index is recycled once the worktree directory is confirmed gone. A worktree that is still being indexed, or whose directory was removed, returns an error instead of results.
- Only `grepai_search` supports `worktree`; the other MCP tools keep answering from the regular index. See [MCP Integration](/grepai/mcp/) for the parameter details.
