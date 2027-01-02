---
title: MCP Integration
description: Use grepai as a native MCP tool for AI agents
---

grepai includes a built-in MCP (Model Context Protocol) server that allows AI agents to use semantic code search as a native tool.

## What is MCP?

[Model Context Protocol (MCP)](https://modelcontextprotocol.io/) is an open standard for AI tool integration, supported by:

- Claude Code
- Cursor
- Windsurf
- Continue
- Other MCP-compatible AI tools

## Benefits

- **Native tool access**: AI models see grepai as a first-class tool, not a shell command
- **Subagent inheritance**: MCP tools are automatically available to subagents
- **Structured data**: JSON responses by default, no parsing required
- **Tool discovery**: MCP tools are automatically discovered by AI models

## Available Tools

| Tool | Description | Parameters |
|------|-------------|------------|
| `grepai_search` | Semantic code search | `query` (required), `limit` (default: 10), `compact` (default: false), `format` (`json` or `toon`), `path`, `workspace`, `projects`, `worktree` (optional) |
| `grepai_trace_callers` | Find callers of a symbol | `symbol` (required), `workspace`, `project`, `compact` (default: false) |
| `grepai_trace_callees` | Find callees of a symbol | `symbol` (required), `workspace`, `project`, `compact` (default: false) |
| `grepai_trace_graph` | Build complete call graph | `symbol` (required), `workspace`, `project`, `depth` (default: 2) |
| `grepai_refs_readers` | Find property/state readers | `symbol` (required), `workspace`, `project`, `compact` (default: false), `format` (`json` or `toon`) |
| `grepai_refs_writers` | Find property/state writers | `symbol` (required), `workspace`, `project`, `compact` (default: false), `format` (`json` or `toon`) |
| `grepai_refs_graph` | Build property usage graph | `symbol` (required), `workspace`, `project`, `compact` (default: false), `format` (`json` or `toon`) |
| `grepai_rpg_search` | Search Repository Planning Graph nodes | `query` (required), `scope`, `kinds`, `limit` (default: 10), `format` (`json` or `toon`) |
| `grepai_rpg_fetch` | Fetch context for an RPG node | `node_id` (required), `format` (`json` or `toon`) |
| `grepai_rpg_explore` | Traverse an RPG graph neighborhood | `start_node_id` (required), `direction`, `depth`, `edge_types`, `limit`, `format` (`json` or `toon`) |
| `grepai_index_status` | Check index health | `verbose` (optional, default: false), `workspace` |
| `grepai_list_workspaces` | List available workspace names | `format` (optional: `json` or `toon`) |
| `grepai_list_projects` | List projects for a workspace | `workspace` (required), `format` (optional: `json` or `toon`) |

## Configuration

### Claude Code

Use the `claude mcp add` command to register grepai as an MCP server:

```bash
# Single project (auto-detects from current directory)
claude mcp add grepai -- grepai mcp-serve

# Explicit project path
claude mcp add grepai -- grepai mcp-serve /path/to/project

# Workspace mode (auto-searches all workspace projects)
claude mcp add grepai -- grepai mcp-serve --workspace my-fullstack
```

**Scope options:**

```bash
# User-level (available in all Claude Code sessions)
claude mcp add grepai -s user -- grepai mcp-serve --workspace my-fullstack

# Project-level (this project only)
claude mcp add grepai -s project -- grepai mcp-serve
```

### Project `.mcp.json`

For team-shareable configuration, create `.mcp.json` at the project root:

```json
{
  "mcpServers": {
    "grepai": {
      "command": "grepai",
      "args": ["mcp-serve"]
    }
  }
}
```

With workspace mode:

```json
{
  "mcpServers": {
    "grepai": {
      "command": "grepai",
      "args": ["mcp-serve", "--workspace", "my-fullstack"]
    }
  }
}
```

This file can be committed to git so the entire team shares the same MCP configuration.

### Cursor

Add to `.cursor/mcp.json` in your project:

```json
{
  "mcpServers": {
    "grepai": {
      "command": "grepai",
      "args": ["mcp-serve"]
    }
  }
}
```

### Windsurf

Add to your Windsurf MCP configuration:

```json
{
  "mcpServers": {
    "grepai": {
      "command": "grepai",
      "args": ["mcp-serve"]
    }
  }
}
```

### Opencode

Add to `.config/opencode/opencode.jsonc` MCP section, or `[YourProject]/opencode.json`

```json
{"mcp" : {
  "grepai": {
    "type": "local",
    "enabled": true,
    "command": ["grepai", "mcp-serve"]
    }
  }
}
```

## Workspace Mode

When started with the `--workspace` flag, the MCP server automatically injects the workspace into search requests. This means AI agents can use `grepai_search` without specifying the `workspace` parameter — cross-project search works by default.

```bash
grepai mcp-serve --workspace my-fullstack
```

**How auto-detection works:**

Without `--workspace`, the MCP server resolves its target in this order:

1. Explicit project path argument (if provided)
2. Walk upward from current directory looking for `.grepai/config.yaml`
3. Auto-detect workspace by checking if current directory is within a workspace project

With `--workspace`, the server skips auto-detection and uses the specified workspace directly. The `grepai_search` tool will search across all workspace projects without the agent needing to pass `workspace` or `projects` parameters.

If no local `.grepai/` project is found but global workspaces are configured, `grepai mcp-serve` can still start without `--workspace`. In that mode, tools can receive `workspace` dynamically in each request.

### Searching a Git Worktree

`grepai_search` has two modes, selected by the optional `worktree` parameter:

- **Without `worktree`**: the regular search described above. In workspace mode the returned `file_path` values carry the `<workspace>/<project>/` prefix, and `path` is relative to each project root.
- **With `worktree`**: only that worktree's private index is searched, so results reflect the worktree's own branch changes rather than the workspace baseline. Pass `worktree=<absolute path>` — the worktree root, or any path inside it (a sub-path is resolved back to the root through its `/workdir/<repo>/` segment). The returned `file_path` values are absolute paths inside the worktree, and `path` is a prefix relative to the worktree root. Do not combine `worktree` with `workspace` or `projects`: a worktree is always searched alone.

The path must be absolute and lie under a scan root allowed by the MCP server (`GREPAI_WORKTREE_SCAN_ROOT`, default `/home/jerry/multica_workspaces`). Worktree indexes are maintained by the separate `grepai watch-worktrees` command and only exist for repositories whose git `origin` matches a project registered in the workspace.

A worktree's private index is stored apart from the workspace baseline. Its chunks and documents live in dedicated tables (`grepai_worktree_chunks`, `grepai_worktree_documents`) of the workspace store's Postgres database, never in the baseline `chunks`/`documents` tables, and its lifecycle is tracked in `grepai_worktree_registry`. The search runs the same hybrid search as the baseline; with `backend: fts5`, its BM25 leg reads a separate `worktrees_fts.sqlite` — in the directory of the baseline SQLite index — instead of the baseline file.

A new worktree does not wait for a full scan: `grepai watch-worktrees` first copies the matching baseline project into the worktree tables inside Postgres and then only indexes the files that differ, which is what makes the worktree searchable within seconds. The index is kept while its directory exists and is recycled in two cases: the directory is confirmed gone, or nobody used the worktree for `--idle-ttl` (default 24h), whether or not the directory still exists. A use is a `grepai_search` query for that worktree or an owning Multica task that is still active. A recycled worktree whose directory still exists is rebuilt automatically once it is queried again or its task becomes active.

A worktree is searchable only while its index is marked ready: the marker (`__wt_ready__`) is written by a scan that finishes without embedding errors and stays in place while later reconciliation rounds run. Until then the tool returns an error containing one of two tokens:

- `worktree_indexing` (retry shortly): the worktree is known — it has a registry entry, or its tables still hold data — but is not marked ready, because its index is being built or rebuilt. A recycled worktree whose rebuild was just triggered by a query reports this token too.
- `worktree_not_indexed_or_recycled`: the registry has no entry for the worktree and its tables hold no data. It was never indexed, its directory was removed, its git `origin` matches no project registered in the workspace, or its data was pruned. The first query for a worktree that is not registered yet also gets this token; that query registers the worktree, so retrying continues with `worktree_indexing` while the index is being built.

A worktree whose seed copied rows from the baseline does not wait for such a scan: its ready marker is written as soon as the seed has finished, because the copied data already matches the baseline, and `grepai_search` answers from that moment on. The files that differ from the baseline — added, modified or deleted in the worktree — are indexed afterwards by a background catch-up, so until the catch-up has processed a file, results for it still reflect the baseline: a file changed or deleted in the worktree can still be returned with its baseline content, and a file added in the worktree is not found yet. A file modified while the catch-up is running is indexed ahead of the remaining backlog. Recycling and indexing do not overlap on a worktree: a recycle waits for an index task still running there, and once a worktree is recycled or its directory is confirmed gone, a background task that was queued or running for it stops without writing anything back.

When the BM25 leg fails during the search, or the worktree lexical file does not exist yet, the tool degrades instead of failing: it returns the vector results alone.

Only `grepai_search` accepts `worktree`. The `grepai_trace_*`, `grepai_refs_*` and `grepai_rpg_*` tools have no `worktree` parameter and keep using the regular index. See [Git Worktrees](/grepai/git-worktrees/) for how this relates to single-project worktree support, for the flags of `grepai watch-worktrees` and for the index lifecycle, and [Hybrid Search](/grepai/hybrid-search/) for the worktree BM25 index.

## Usage

Once configured, AI agents can use grepai tools directly:

**Search example:**

```text
Tool: grepai_search
Arguments: {"query": "user authentication flow", "limit": 5}
```

**Worktree search example:**

```text
Tool: grepai_search
Arguments: {"query": "user authentication flow", "worktree": "/abs/path/to/worktree", "path": "src/"}
```

**Trace callers example:**

```text
Tool: grepai_trace_callers
Arguments: {"symbol": "HandleLogin"}
```

**RPG search example:**

```text
Tool: grepai_rpg_search
Arguments: {"query": "command line search flow", "kinds": "symbol,file", "limit": 5}
```

**Index status example:**

```text
Tool: grepai_index_status
Arguments: {}
```

## Prerequisites

Before using MCP mode, ensure:

1. grepai is installed and in your PATH
2. The project has been initialized (`grepai init`) or a workspace is configured (`grepai workspace create`)
3. The index has been built (`grepai watch` or `grepai watch --workspace my-fullstack`)

## Server-Side Behavior

### Search Timing Log

`grepai mcp-serve` writes one timing line to its stderr for every `grepai_search` request that is handled as a workspace search or a worktree search, whether the search succeeds or the handler returns an error:

```text
2026/12/30 16:10:24 grepai_search_timing mode=workspace embed_ms=1 dense_ms=2 lexical_ms=1 fallback_ms=1 total_ms=10
```

The line begins with the local timestamp of the standard Go logger. `grepai_search_timing` is a fixed marker, so the lines can be collected with `grep grepai_search_timing`.

| Field | What it measures |
|-------|------------------|
| `mode` | `workspace` for the regular search, `worktree` for a search with the `worktree` parameter |
| `embed_ms` | Embedding the query |
| `dense_ms` | The vector leg |
| `lexical_ms` | The text leg. With `backend: fts5` this is the BM25 query alone; with `backend: native` it is the whole text search |
| `fallback_ms` | The short-term fallback of the `fts5` backend, which matches terms shorter than 3 characters (see [Hybrid Search](/grepai/hybrid-search/)) |
| `total_ms` | The whole request inside the handler, from loading the workspace configuration to formatting the result |

- Values are whole milliseconds, truncated. A stage that did not run is reported as `0`, and so is a stage that finished in under a millisecond.
- Stages that do not run stay at `0`: with hybrid search disabled, `lexical_ms` and `fallback_ms` are `0`; a query without short terms leaves `fallback_ms` at `0`. When the handler returns an error before searching (for example `worktree_indexing`), the four stages are `0` and `total_ms` is the time until the error.
- Requests rejected before they reach a search handler write no timing line: a missing `query`, or a `format` other than `json` or `toon`. Searches in single-project mode have no timing line either.
- The line is a log only: the tool result is the same with or without it.
- The lines go to wherever the process that starts `grepai mcp-serve` sends its stderr. To keep them, capture that stream to a file instead of discarding it.

### Search Requests Do Not Change the Postgres Schema

With the `postgres` backend, the two `grepai_search` modes that read the workspace store — the regular search and a `worktree` search — open the store without creating or altering the schema. They connect to the database and ping it, and send no `CREATE`, `ALTER` or `DROP` statement, not even for the first request in the process. The statements that create and upgrade the schema include `ALTER TABLE chunks ... ADD COLUMN IF NOT EXISTS`, which locks `chunks` exclusively; keeping them out of the search path means a search never waits for that lock and never holds it against the indexer.

The schema belongs to the writers. `grepai watch` and `grepai watch-worktrees` still create and upgrade the schema when they open the store, so a search against a database that no writer has initialized yet fails with a query error instead of creating the tables.

This covers the two `grepai_search` modes only. Every other user of the Postgres store opens it as before, with the constructor that creates or upgrades the schema: `grepai_search` and `grepai_index_status` in single-project mode, the `grepai search` and `grepai status` commands, and the two writers above.

Two things a `worktree` search does besides reading are unchanged: it records the use of the worktree in `grepai_worktree_registry`, and the sync loop that maintains `worktrees_fts.sqlite` creates its tables in that SQLite file. Neither touches the Postgres schema.

## Troubleshooting

### Tool not appearing

- Verify grepai is in your PATH: `which grepai`
- Check MCP configuration file syntax
- Restart your AI tool after configuration changes

### Search returns no results

- Ensure the index is built: `grepai status`
- Run `grepai watch` to build/update the index

### Connection errors

- MCP server uses stdio transport (local process communication)
- No network ports are opened
- Check that `grepai mcp-serve` runs without errors when invoked directly
