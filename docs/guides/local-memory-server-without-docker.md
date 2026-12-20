---
title: Local memory server for coding agents that runs without Docker
description: Run ClickHouse Loom locally without Docker using embedded chDB (LOOM_STORAGE=chdb). Compare no-Docker local memory MCP servers for Claude Code, Codex, and Cursor.
seo:
  title: Local memory server for coding agents that runs without Docker
---

# Local memory server for coding agents that runs without Docker

ClickHouse Loom is a local memory server for coding agents that runs without Docker. `loom lite` starts one process with the ClickHouse engine inside it (`LOOM_STORAGE=chdb`), keeps the data in `~/.loom/lite` (`LOOM_CHDB_PATH`), and serves Streamable HTTP MCP at `http://127.0.0.1:7777/mcp` for Claude Code, Codex, Cursor and Gemini CLI. A lesson that names a function or file comes back flagged `fresh`, `moved`, `changed`, `unresolved` or `missing` when that code changes. Memory, the code index and documents sit on that same server.

## How ClickHouse Loom runs locally without Docker

`loom lite` (`server/cli/lite.py`) is one local daemon per data directory. chDB lets one process open the directory and refuses a second (`Cannot lock file`). The supervisor holds `lite.lock` for its lifetime, so only one start runs on that directory. A second `loom lite` on a directory that is already serving prints that server's URL. On Linux and macOS the directory is owner-only (`0700`), including a directory that already exists. On Windows the start checks the owner and the access list and refuses a directory shared beyond the current user, administrators and the system.

The daemon binds `127.0.0.1`. `--port` defaults to 7777. `--path` names the data directory; otherwise the directory is `LOOM_CHDB_PATH`, which defaults to `~/.loom/lite`. `--open` opens the dashboard once `/v1/health/ready` answers 200. The supervisor sets `LOOM_STORAGE=chdb` on the server it starts. Sign-in is off unless you turn it on (`LOOM_AUTH_REQUIRED` defaults to false), and a call with no token acts as the one user on this machine.

```bash
loom lite
```

From a checkout, `loom lite` needs chdb-core at or above the release `server.core.chdb.MIN_CHDB_CORE` names. The machine needs at least 4 GiB, and Python 3.12 or 3.13. [Loom Lite](../architecture/loom-lite.md) is the engine page: defaults, the document extractor, and the settings this mode refuses.

The operations, store modules, migrations and workers are the full server's. Lite changes the transport, not the statements, and MCP clients connect over HTTP and MCP as they do to that server. The analyst SQL operation is the exception: chDB runs every statement as its one user, so `insights.query` answers `ANALYSIS_UNAVAILABLE`.

A team runs the full server, with Docker or on Kubernetes. With `LOOM_STORAGE=chdb` the settings refuse a Postgres memory authority, a cell, and a replica count above 1. Stop this daemon, then move its whole directory onto a ClickHouse server, every row with it, the code index included. The move is a dry run until `--apply`, and `--to-postgres DSN` moves straight to ClickHouse with the Postgres memory authority:

```bash
LOOM_MOVE_CH_PASSWORD=... \
  loom lite --move --to-clickhouse https://default@abc123.us-east-1.aws.clickhouse.cloud --apply
```

At the end it prints the settings that start Loom on the target in place of this daemon's ([moving a deployment](../operations/deployment-moves.md#loom-lite-to-a-clickhouse-server)). A bundle from `--export` imports only into another Loom Lite: to join a team server, move onto its type first, then merge the moved deployment in there ([moving orgs](../operations/consolidation.md)). [Deployment](../operations/deployment.md) and [Kubernetes](../operations/kubernetes.md) are the team server.

Point each coding client at this daemon. A single-user server on this machine takes the call with no token. The link states are in [memory linked to code](../use-cases/memory-linked-to-code.md).

Claude Code, as [`lite/README.md`](../../lite/README.md) records it:

```bash
claude mcp add --transport http loom http://127.0.0.1:7777/mcp -s user
```

Gemini CLI's local entry includes the coding toolset ([Gemini CLI](../features/integrations/gemini-cli.md#or-add-a-plain-mcp-entry)):

```bash
gemini mcp add --transport http loom "http://localhost:7777/mcp?toolset=coding"
```

Cursor uses the same URL and no token ([MCP tools](../features/integrations/cursor.md#mcp-tools)):

```json
{ "url": "http://localhost:7777/mcp?toolset=coding" }
```

The Codex plugin ships pointed at `http://localhost:7777`, and a single-user server on this machine needs no token ([Codex](../features/integrations/codex.md#the-server)). The header and token forms for a team server are in [MCP clients](../features/integrations/mcp-clients.md).

## Local no-Docker memory MCP servers

ClickHouse Loom on embedded chDB is the server in this table that keeps memory, a code index and documents together and flags a lesson when the code it names changes. The other four run with no Docker as well. Pick one of them when its README describes the job and you do not need that code index. Each other row is sourced from that project's repository or docs.

| Server                                | How it runs with no Docker                                                                                                                                               | What it stores                                                                                 | MCP                                                                                          | Lesson flagged when code changes                     | Pick it when                                                                                                 | Source                                                                                   |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- | ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------- |
| ClickHouse Loom                       | `loom lite`. One daemon per data directory. `LOOM_STORAGE=chdb`. Data in `~/.loom/lite`.                                                                                 | Embedded chDB, same statements as the full server except `insights.query`                      | Streamable HTTP at `http://127.0.0.1:7777/mcp` for Claude Code, Codex, Cursor and Gemini CLI | `fresh`, `moved`, `changed`, `unresolved`, `missing` | Memory, code and documents should stay on one server you run, including a later move to Docker or Kubernetes | [Loom Lite](../architecture/loom-lite.md)                                                |
| Basic Memory                          | `uv tool install basic-memory`. Knowledge stays on disk. A hosted workspace is optional. The local install does not name Docker; the README's Postgres test target does. | Markdown files a person and an MCP client both edit                                            | stdio or HTTPS. The README names Claude Code, Codex and Cursor                               | Not described in its README                          | You want Markdown notes on disk, locally or in that hosted workspace                                         | [README](https://github.com/basicmachines-co/basic-memory)                               |
| claude-mem                            | `npx claude-mem install`. A local worker. The README does not require Docker for that install.                                                                           | SQLite at `~/.claude-mem/claude-mem.db`. Optional backup to its cloud                          | MCP search tools. The README names Claude Code, Codex and Cursor                             | Not described in its README                          | You want automatic notes from tool calls on one machine, and no database server to operate                   | [README](https://github.com/thedotmack/claude-mem)                                       |
| Engram                                | One Go binary. The README says no Docker is required.                                                                                                                    | SQLite and FTS5 at `~/.engram/engram.db`. Optional cloud replication                           | MCP over stdio. `engram setup` names Claude Code, Codex, Cursor and Gemini CLI               | Not described in its README                          | You want one local binary and a SQLite store, not a code index                                               | [README](https://github.com/Gentleman-Programming/engram)                                |
| `@modelcontextprotocol/server-memory` | `npx -y @modelcontextprotocol/server-memory`. stdio by default. Docker is an optional install, not the default.                                                          | A JSONL knowledge graph. `MEMORY_FILE_PATH` defaults to `memory.jsonl` in the server directory | stdio, or `--transport streamable-http`                                                      | Not described in its README                          | You want a small local graph of entities and observations, not a code index                                  | [README](https://github.com/modelcontextprotocol/servers/blob/main/src/memory/README.md) |

Basic Memory's [license file](https://github.com/basicmachines-co/basic-memory/blob/main/LICENSE) is AGPL-3.0. claude-mem's [license](https://github.com/thedotmack/claude-mem/blob/main/LICENSE) is Apache-2.0. Engram's README says the MIT license applies to the code. The memory server's README says its [LICENSE](https://github.com/modelcontextprotocol/servers/blob/main/src/memory/README.md#license) file is authoritative: new contributions are Apache-2.0, and some earlier contributions remain MIT. ClickHouse Loom is [Apache-2.0](../../LICENSE).

## Related

- [Loom Lite](../architecture/loom-lite.md) — the embedded engine, the defaults, and what this mode does not run.
- [Best memory MCP server for coding agents](best-memory-mcp-server-for-coding-agents.md) — the wider MCP comparison, including hosted memory APIs.
- [Memory tools for coding agents compared](compare-coding-agent-memory.md) — when ClickHouse Loom fits, and when another project's docs describe the job.
