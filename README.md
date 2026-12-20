<h1 align="center">ClickHouse Loom: the context plane for coding agents</h1>

<p align="center">
  Persistent, symbol-linked memory and code intelligence for Claude Code, Codex, Cursor, and any MCP client.<br>
  Lessons follow refactors and are flagged automatically when code changes — alongside a code index, docs, decisions, and run history.
</p>

<p align="center">
  <a href="https://pypi.org/project/clickhouse-loom/"><img alt="Python SDK on PyPI" src="https://img.shields.io/pypi/v/clickhouse-loom?label=python%20sdk"></a>
  <a href="https://www.npmjs.com/package/@clickhouse/loom"><img alt="TypeScript SDK on npm" src="https://img.shields.io/npm/v/%40clickhouse%2Floom?label=typescript%20sdk"></a>
  <a href="./LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
  <a href="https://glama.ai/mcp/servers/ClickHouse/loom"><img alt="MCP server score" src="https://glama.ai/mcp/servers/ClickHouse/loom/badges/score.svg"></a>
  <a href="https://github.com/ClickHouse/loom/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush"><img alt="CI on main" src="https://github.com/ClickHouse/loom/actions/workflows/ci.yml/badge.svg?branch=main&amp;event=push"></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/ClickHouse/loom"><img alt="OpenSSF Scorecard" src="https://api.scorecard.dev/projects/github.com/ClickHouse/loom/badge"></a>
</p>

<p align="center">
  <!-- languages -->
  English · <a href="./i18n/zh-CN/README.md">简体中文</a> · <a href="./i18n/ja/README.md">日本語</a> · <a href="./i18n/ko/README.md">한국어</a> · <a href="./i18n/pt-BR/README.md">Português (Brasil)</a> · <a href="./i18n/es/README.md">Español</a>
  <!-- /languages -->
</p>

<p align="center">
  <a href="#try-it">Try it</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#what-happens-when-code-moves">When code moves</a> ·
  <a href="#what-loom-is-for">What Loom is for</a> ·
  <a href="#measured-results">Benchmarks</a> ·
  <a href="#get-started">Get started</a> ·
  <a href="https://loom.clickhouse.com/docs/guides/compare-coding-agent-memory">Compare memory tools</a> ·
  <a href="https://loom.clickhouse.com/docs">Documentation</a>
</p>

> **This is not an officially supported ClickHouse product.** [Details](#support)

<p align="center">
  <img src="./docs/assets/screenshots/memory-linked-code.webp" width="88%" alt="A memory's detail in the dashboard: its linked code, one definition current and one changed since a commit">
</p>

ClickHouse Loom is an open-source, self-hosted context plane for coding agents: persistent, symbol-linked memory with automatic stale-memory detection tied to AST and code changes, plus a code index, document search, decision records, and run history on one server. Run it locally with no Docker via [Loom Lite](./docs/architecture/loom-lite.md) (embedded chDB and embedded Keeper), or self-host for a team on Docker or Kubernetes. A lesson that names a function or file is linked to that code.

A coding agent does not carry one session's lessons into the next unless they were
stored. A note kept apart from the code stays as written when its function is renamed
or rewritten.

A read whose text still names the old function carries where that code is now:
``(code moved: `reader::fetch_rows` is now `reader::load_rows` at src/reader.py:12-40)``.
[Memory linked to code](https://loom.clickhouse.com/docs/use-cases/memory-linked-to-code)

## How it works

1. **Index your repositories.** Definitions, callers and change impact.
   [Code index](./docs/use-cases/code-intelligence.md)
2. **Agents save lessons** linked to the symbols and files they are about. The
   Claude Code and Codex plugins show a file's lessons before an edit. The Cursor
   plugin has no hooks, so it does not. Any agent, Cursor included, reads the
   lessons from Loom's code tools.
   [Memory linked to code](https://loom.clickhouse.com/docs/use-cases/memory-linked-to-code) ·
   [Cursor](./docs/features/integrations/cursor.md)
3. **Corrections.** Agents report a wrong or missing lesson, and a person accepts
   each fix. This loop is still rolling out.
   [Roadmap](https://github.com/ClickHouse/loom/issues/1232) ·
   [Curator](./docs/architecture/curator.md) ·
   [Knowledge reports](./docs/features/knowledge.md#knowledge-reports)

Loom is an open-source ([Apache-2.0](./LICENSE)), self-hosted MCP server. Agents
reach it over MCP, HTTP, Python or TypeScript, and memory and the code index are
stored in [ClickHouse](https://loom.clickhouse.com/docs/use-cases/self-hosted-clickhouse).
In an authenticated team deployment, each agent uses a token scoped to namespaces and
read or write roles. [Check shared memory and denied access](./docs/getting-started/connect-a-coding-agent.md#share-a-team-namespace-with-separate-credentials).
Run locally with no Docker via [Loom Lite](./docs/architecture/loom-lite.md) (embedded chDB and embedded Keeper), or self-host for a team with Docker or [on Kubernetes with the Helm chart](./docs/operations/kubernetes.md).
A deployment can choose [Postgres at first boot](./docs/operations/postgres.md) for live
memory and knowledge state. The dashboard brings memories, repositories, tasks and runs
into one place.

## What happens when code moves

A memory is linked to a definition only when a name matches one. On a later
indexed commit the link follows that definition when one successor is clearly
it: the same name after a file move, or a rename whose text is the same or
close. Unchanged tokens read `moved`, and a read whose text still uses the old
name says where the code is now. If it cannot be placed, the link reads
`unresolved` when the worker is unsure and `missing` when it is not found.
The old name or path is rewritten in the text only in the repository's code
namespace, when the swap is certain, the memory is not pinned, locked,
verified or attested, the repository is indexed on one branch, and model
calls are on.
Every other memory keeps its text; `namespace.validate` lists those edits as
`code_rename_edits`.
[Linking](./docs/concepts/memory.md#memories-linked-to-code) ·
[a rename's text](./docs/use-cases/memory-linked-to-code.md#bring-a-lessons-text-up-to-a-rename)

A token change, or a method whose class was renamed, reads `changed` and names
the commit. Whitespace, comments and most formatter changes stay `fresh`. The
claim stays as written. `retire_removed` (the default) leaves a memory whose
code is all gone out of search; `flag` only flags; `revise` re-anchors a claim
that still holds and stores a `suggestion` when it does not. Search usually
ranks a `changed`, `unresolved` or `missing` memory below the next three
results on the first page. A pinned, locked or verified memory stays in
search. `namespace.validate` lists `changed`, `unresolved` and `missing`
links as `code_links_stale`. The check runs after the commit is indexed.
An uncommitted or unpushed edit is not on that commit, so it changes no link.
[Policies](./docs/use-cases/memory-linked-to-code.md#what-you-get) ·
[What happens when linked code changes?](./docs/use-cases/memory-linked-to-code.md#what-happens-when-linked-code-changes)

A fact that names no indexed definition is not rechecked when the repository
does not change. A price that was true on Monday is still served on Friday. A
default read drops a row past `valid_to`, and past `expires_at` when a writer
or the namespace set an expiry; with neither, the row stays served. Extraction
sets `valid_to` only when the text states an end. A read can ask `as_of` for
what held on a date. On main, not yet in a release, the same reads also take
`known_as_of` for what was recorded by then, and `memory.amend` records a
correction for a closed past period without changing the current text.
[Validity](./docs/features/memory/writing.md#validity-time-valid_at-and-valid_to) ·
[past-time reads](./docs/features/memory/past-time-reads.md) ·
[expiry](./docs/features/memory/retention-and-erasure.md#writer-set-expiry)

## Try it

**Fastest solo start — no Docker (Loom Lite, embedded chDB + embedded Keeper):**

Needs at least 4 GiB of memory. No Docker, no separate database server, and no API key needed to start:

```bash
# Run with Node.js (22.15+ or 23.11+) — installs its own Python 3.13 runtime on first run
npx @clickhouse/loom-lite

# Or run with uv / pipx (Python 3.12 or 3.13)
uvx --python 3.13 clickhouse-loom-lite
pipx install --python 3.13 clickhouse-loom-lite && clickhouse-loom-lite
```

Loom Lite serves the dashboard at **http://127.0.0.1:7777/**, the HTTP API at `/v1/<op>`, and MCP at `/mcp`, storing data in `~/.loom/lite`. To keep it running across sessions at login on Windows, macOS or Linux (`systemd --user`), run `npx @clickhouse/loom-lite service install` (or `clickhouse-loom-lite service install`).
[Loom Lite package guide](./lite/README.md) ·
[npm launcher guide](./lite/npm/README.md) ·
[Local memory server without Docker](./docs/guides/local-memory-server-without-docker.md) ·
[Loom Lite architecture](./docs/architecture/loom-lite.md)

**Try in the browser (nothing installed):**

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/ClickHouse/loom?quickstart=1)
([what it runs and who can reach it](./docs/getting-started/quickstart.md#try-it-in-github-codespaces))

**Full server with Docker** (personal or team; on Windows, in a WSL 2
terminal where `docker` works: Docker Desktop with its WSL integration on, or Docker Engine
installed in the distribution):

```bash
curl -fsSL https://github.com/ClickHouse/loom/releases/latest/download/install.sh -o loom-install.sh && sh loom-install.sh && rm loom-install.sh
```

Run it from your home directory, or another
[directory only you can write to](./docs/getting-started/quickstart.md#fast-path-released-image-no-clone).
The installer starts Loom and ClickHouse, applies migrations and prints the dashboard URL:
**http://localhost:7777/**; on a new install it then checks that a memory saves and reads
back. On a terminal it also offers to connect Claude Code, Codex and the VS Code editor
profile when it finds them and, on a new install, opens the dashboard. It says
[adoption telemetry](./docs/features/observability/telemetry.md#self-hosted-adoption) is
on before the server starts; `LOOM_ADOPTION_TELEMETRY_ENABLED=false` in front of
`sh loom-install.sh` installs with it off. The image includes
the server, workers, dashboard and Python, TypeScript and Go compiler indexers, plus the
C++ one on `amd64`; TypeScript dependencies are prepared automatically.
[Quickstart and pinned releases](./docs/getting-started/quickstart.md)

## What Loom is for

### Core

- **Memory linked to code.**
  [Memory linked to code](https://loom.clickhouse.com/docs/use-cases/memory-linked-to-code)
- **The code index.** Definitions, callers and change impact.
  [Code index](./docs/use-cases/code-intelligence.md) ·
  [Language support and limits](./docs/features/code-index/overview.md#language-support)
- **The knowledge factory and corrections.** Runbooks and lessons from agent work
  become answers backed by sources.
  [Build a knowledge factory](https://loom.clickhouse.com/docs/use-cases/knowledge-factory) ·
  [Curator](./docs/architecture/curator.md) ·
  [Knowledge reports](./docs/features/knowledge.md#knowledge-reports) ·
  [Software factory memory workflow](https://loom.clickhouse.com/docs/use-cases/multi-agent#memory-for-a-software-factory)
- **Memory shared across coding agents.** Plugins load context at session start and
  capture the session as it runs.
  [Memory for coding agents](https://loom.clickhouse.com/docs/use-cases/agent-memory) ·
  [Choose a memory setup](https://loom.clickhouse.com/agent-memory-selector) ·
  [Compare memory options](https://loom.clickhouse.com/docs/guides/compare-coding-agent-memory) ·
  [Connect a coding agent](./docs/getting-started/connect-a-coding-agent.md)

### Also

- **Document search with citations**, including PDF, `.docx` and `.pptx` files the
  extractor converts. [Document search](./docs/use-cases/document-search.md)
- **Memory for an agent application**, per user, from the Python or TypeScript SDK.
  [Your first agent](./docs/getting-started/first-agent.md)
- **A multi-user server**, with namespaces, roles and tokens.
  [Multi-user mode](./docs/getting-started/quickstart.md#start-in-multi-user-mode) ·
  [Namespaces and sharing](./docs/features/namespaces-and-sharing.md) ·
  [MCP client setup](https://loom.clickhouse.com/docs/features/integrations/mcp-clients)
- **Shared context for multi-agent work**: shared memory, task inboxes and decisions.
  [Multi-agent](./docs/use-cases/multi-agent.md)
- **Memory, recall, audit and erasure for autonomous agents.**
  [Memory for autonomous agents](https://loom.clickhouse.com/docs/use-cases/autonomous-agents)
- **A record of agent work**: searchable conversations when recording is on, session
  briefs, runs with their goals, outcomes and model costs when supplied, and PR and
  tracker history. [Runs and PR history](./docs/use-cases/runs-and-pr-history.md)
- **Coding-agent cost**, as [measured](#measured-results) below.
  [Coding-agent cost](./docs/use-cases/coding-agent-cost.md)

**Memory for a software factory.** The agents that implement and review code share
lessons, issue context and source provenance across sessions, and recheck a
code-linked lesson against the current source before review. The same service
supports multi-agent workflows and autonomous bots.
[Software factory memory workflow](https://loom.clickhouse.com/docs/use-cases/multi-agent#memory-for-a-software-factory) ·
[Autonomous-agent memory](https://loom.clickhouse.com/docs/use-cases/autonomous-agents)

Every use case, and when another tool fits better: [use cases](./docs/use-cases/index.md) ·
[Compare memory tools for coding agents](./docs/guides/compare-coding-agent-memory.md).
[Choosing memory for a software factory](https://github.com/ClickHouse/loom/discussions/939)
covers memory architecture, data ownership and operating responsibilities.

## When Loom does not fit

Your orchestration runs the agents, tests and approvals. Offering a tool does not
guarantee the model uses it. Loom is not an in-process library for one agent's
short-lived memory, nor an agent framework.
[When Loom does not fit](./docs/getting-started/overview.md#when-it-does-not-fit)

<p>
  <img src="./docs/assets/screenshots/code-callers.webp" width="32%" alt="A repository's Explore tab: payments.fx.convert with its definition and callers">
  <img src="./docs/assets/screenshots/memories.webp" width="32%" alt="Loom dashboard showing shared agent memories, a pinned fact and flagged conflicts">
  <img src="./docs/assets/screenshots/document-search.webp" width="32%" alt="Find a passage on the Documents page: three passages from a refunds policy, an on-call runbook and an FX note, each cited by document, revision and lines">
</p>

## Measured results

| Evaluation                     | With Loom | Without Loom | Efficiency gain                    | Scope                              |
| ------------------------------ | --------- | ------------ | ---------------------------------- | ---------------------------------- |
| Coding-agent answer quality    | **0.84**  | 0.78         | **20% lower** model cost           | 24 questions × 3 paired runs       |
| Coding-agent file localization | **96.4%** | 91.4%        | **21% lower** model cost           | 36 questions × 10 paired runs      |
| Memory vs full-history answers | **94%**   | 90%          | **91% fewer** reader prompt tokens | 100 paired LongMemEval-S questions |

Both coding setups use Claude Code (`claude-sonnet-5`) on the ClickHouse codebase;
cost is the whole session's model bill, excluding Loom's server-side model calls, hosting
and indexing. Answer quality
measures coverage of a verified answer's key points, with a contradiction penalty.
File localization counts whether the right file is among the up to three files the agent is
asked to name at the end of its answer.

The memory row compares retrieved memories with full conversation history using
the same `gpt-5` reader. Token savings exclude memory construction; the 94% vs 90%
accuracy difference is descriptive, not statistically established.

**Separately, Loom's `memory.ask` configuration scored 96.6% answer accuracy on all
500 LongMemEval-S questions.** This is a product evaluation with its own configured
answer models, not the fixed-reader comparison above.

Results are specific to the tested workloads.

[Protocols and reproducible artifacts](./docs/benchmarks/results.md) ·
[detailed results](#benchmark-details) ·
[evaluate on your workload](./docs/getting-started/evaluate.md)

## Get started

### 1. Choose your setup

- **Solo, no Docker (Loom Lite):** single-process local server backed by embedded chDB and
  embedded Keeper (`npx @clickhouse/loom-lite` or `clickhouse-loom-lite`), bound to `127.0.0.1` with data in
  `~/.loom/lite`. Move it whole onto a ClickHouse server later with
  `clickhouse-loom-lite --move` (`loom lite --move` with the `loom` CLI)
  ([moving to the full server](./docs/use-cases/loom-lite.md#moving-to-the-full-server)).
- **Personal use with Docker (default full server):** no login, localhost-only access and a
  `dev/local` namespace. One person can connect multiple agents, with compiler-tier code
  indexers bundled in the image.
- **Team use (Docker or Kubernetes):** authenticated accounts and namespace access controls.
  [Start in multi-user mode from the first boot](./docs/getting-started/quickstart.md#start-in-multi-user-mode) ·
  [Kubernetes Helm chart](./docs/operations/kubernetes.md).

Single-user and team deployments support the same Loom features, including configured LLMs and embeddings.
Single-user is not a reduced-feature edition. You can also
[switch an existing installation without deleting its data](./docs/getting-started/quickstart.md);
grant new accounts access to the existing namespaces.

The install command and the Codespaces button are in [Try it](#try-it).

The installation lives in `~/.loom` (`LOOM_INSTALL_DIR` chooses another directory): the
Compose file and the startup settings in `~/.loom/.env`. Running the install command again
upgrades in place and keeps your `.env` settings.

Keep single-user mode localhost-only. For shared access, follow the
[team deployment guide](./docs/operations/deployment.md#identity-modes), including TLS.

**Adoption telemetry is on by default.** A self-hosted server sends ClickHouse an
adoption report for each completed 12-hour UTC window, plus activity snapshots every 30
minutes: an installation UUID, the Loom, ClickHouse and Postgres versions and hosting
labels, request and active-user counts, and the email domains of namespace contact
addresses with their activity. That domain activity feeds the public
[adoption page](https://loom.clickhouse.com/adoption). Full email addresses, names,
customer content and credentials are not sent. The installer says so before the server
starts. To install with it off, put `LOOM_ADOPTION_TELEMETRY_ENABLED=false` in front of
`sh loom-install.sh`, which keeps it in `~/.loom/.env`. On a running install, add that
line to `~/.loom/.env` and recreate the server
(`docker compose --project-directory "$HOME/.loom" up -d --force-recreate loom`): running
the install command again would also install the release it names.
[What is sent and how to disable it](./docs/features/observability/telemetry.md#self-hosted-adoption).

### 2. Configure models and API keys

**The stock installation boots without keys or network.** Storage, the dashboard,
structural code indexing and semantic search work, on a small local embedding model the
image carries; the fake LLM gives no AI-generated answers.

| Component  | Configure for real use                             | Without configuration                                                       |
| ---------- | -------------------------------------------------- | --------------------------------------------------------------------------- |
| Embeddings | Provider, embedding model, dimensions and API key. | `local` (bge-small on CPU): semantic retrieval, weaker than a hosted model. |
| LLM        | Provider, model and API key.                       | `fake-echo-1`: no meaningful extraction, summaries or answers.              |

Open **Settings → Models & keys**, choose both providers and models, enter their
keys, then click **Test & apply**. No Docker restart is needed; changing the embedding
space rebuilds the existing index. To keep `local` and add an LLM, change only the
LLM: nothing is re-embedded.

**One OpenAI API key can serve both roles.** Claude needs a separate embedding provider.
OpenAI, Gemini and OpenAI-compatible embedding endpoints are supported. Your agent's
CLI login or subscription does not supply Loom's provider keys.

Prefer environment configuration? Edit `~/.loom/.env`, then recreate the server:

```bash
docker compose --project-directory "$HOME/.loom" up -d --force-recreate loom
```

A key alone does not change the pinned models (the local embedder and the fake LLM); set
the provider and model too.
Saved dashboard settings take precedence over `.env`. Follow
[models and API keys](./docs/getting-started/models-and-keys.md) for provider recipes
and health checks.

**Everything else is in one file.** [`loom.example.yaml`](./loom.example.yaml) lists
every setting with its default and what it does, by area: the ClickHouse connection,
timeouts and budgets, rate limits, workers, and the `*_enabled` switches that turn
features on and off. Set any of them as `LOOM_<NAME>` in `~/.loom/.env` and recreate the
server; a deployment that mounts a config file can set them in a copy of this file
instead ([how settings are read](./docs/operations/deployment.md#how-settings-are-read)). One marked
`live` also changes while Loom runs: `loom settings set <name> <value>`, or Admin → Deployment
settings. `loom settings list --changed` shows what differs from the defaults and
where each value came from ([runtime settings](./docs/operations/runtime-settings.md)).

### 3. Connect your agents

To auto-detect every installed coding agent and MCP client on your machine and wire Loom's
MCP entry (plus hooks) in one pass, run `loom install` with no `--client` flag:

```bash
# Auto-detect installed clients and configure MCP + hooks
loom install
```

`loom install` detects Claude Code, Codex, Cursor, VS Code, Claude Desktop, Copilot CLI,
Gemini CLI, Cline, Windsurf, Zed, OpenCode, and Kiro. Pass `--hook` to install code hooks
for Cursor, Copilot CLI, Gemini CLI, and OpenCode without prompting, `--dry-run` to preview
changes, or `--client <name>` to target specific clients
([CLI reference](./docs/reference/cli.md#connect-a-client)).

To install the native Claude Code or Codex plugins directly on a personal installation (no
token needed):

```bash
# Claude Code
claude plugin marketplace add ClickHouse/loom
claude plugin marketplace update loom
claude plugin install clickhouse-loom@loom

# Codex
codex plugin marketplace add ClickHouse/loom
codex plugin add loom@loom
```

Start a new session; the first one connects to `http://localhost:7777`. In Codex, run
`codex` interactively once and approve the plugin's hooks; until then only the tools
work. Tell the agent something worth keeping, then ask about it in the next session.

Cursor lists Loom as a [plugin](https://cursor.com/marketplace/clickhouse/clickhouse-loom)
and an [MCP server](https://cursor.com/marketplace/mcp/loom).
For a team marketplace on a Teams or Enterprise plan, a team admin can also import this
repository; its [Cursor plugin](./docs/features/integrations/cursor.md#plugin) installs
the MCP entry and Loom's skills. On the machine running a
personal installation, the button below adds the [local MCP
entry](./docs/features/integrations/cursor.md#mcp-tools), which needs no token:

[![Add Loom to Cursor](https://cursor.com/deeplink/mcp-install-dark.svg)](https://cursor.com/en/install-mcp?name=loom&config=eyJ1cmwiOiJodHRwOi8vbG9jYWxob3N0Ojc3NzcvbWNwP3Rvb2xzZXQ9Y29kaW5nIn0%3D)

In VS Code, check for or
[add Loom in Copilot](./docs/features/integrations/vscode.md#check-for-an-existing-entry)
from the session's MCP settings. On the machine running a personal installation, the
buttons below add a local entry to the editor profile, which needs no token:

[![Add Loom to VS Code](https://img.shields.io/badge/VS_Code-Add_Loom-0098FF?logo=visualstudiocode&logoColor=white)](https://vscode.dev/redirect?url=vscode%3Amcp%2Finstall%3F%257B%2522name%2522%253A%2522loom%2522%252C%2522type%2522%253A%2522http%2522%252C%2522url%2522%253A%2522http%253A%252F%252Flocalhost%253A7777%252Fmcp%2522%257D)
[![Add Loom to VS Code Insiders](https://img.shields.io/badge/VS_Code_Insiders-Add_Loom-24bfa5?logo=visualstudiocode&logoColor=white)](https://insiders.vscode.dev/redirect?url=vscode-insiders%3Amcp%2Finstall%3F%257B%2522name%2522%253A%2522loom%2522%252C%2522type%2522%253A%2522http%2522%252C%2522url%2522%253A%2522http%253A%252F%252Flocalhost%253A7777%252Fmcp%2522%257D)

For a team server, pass
`--config "server_url=https://<loom>/mcp?toolset=coding&schema_profile=plugin" --config token=…`
to Claude Code, or point Codex at it as described in [connect a coding
agent](./docs/getting-started/connect-a-coding-agent.md). Create tokens in **Settings →
Tokens**. Cursor and other MCP clients, and [the
SDK](./docs/getting-started/first-agent.md), are covered there too.

## Why Loom

- **Memory that carries forward.** Share decisions and findings across agents and
  sessions. Each fact records who wrote it, version history and conflict review make
  corrections traceable, and a namespace can be rolled back to any point in time.
  [Memory](./docs/concepts/memory.md)
- **Code intelligence with evidence.** Find definitions, callers, change impact and
  relevant tests; connect code to commits, pull requests and issues. Use source
  locations, completeness signals and per-tier freshness to check a result.
  [Code index](./docs/features/code-index/overview.md)
- **Grounded retrieval.** Search permitted memories, documents, conversations and
  tracker records. Answers cite their sources; low-confidence retrieval can abstain.
  [Retrieval](./docs/concepts/retrieval-and-ranking.md)
- **Multi-agent handoffs.** Assign work through durable task inboxes with leases,
  retries, review rules and outcomes. Your agents execute the workflow; Loom
  preserves the handoffs. [Task queues](./docs/features/tasks-and-decisions.md)
- **Control over agent data.** Manage namespace access, provenance, retention, audit
  records and verified erasure. Context remains queryable in ClickHouse.
  [Security](./docs/architecture/security.md)

## Integrations

| Integration                                                                                                                                                                                                                                                                                   | What it connects                                                              |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| [Claude Code](./docs/features/integrations/claude-code.md), [Codex](./docs/features/integrations/codex.md), [Cursor](./docs/features/integrations/cursor.md) and [other MCP clients](./docs/features/integrations/mcp-clients.md) ([all integrations](./docs/features/integrations/index.md)) | Memory and code intelligence in your existing agent workflow.                 |
| [Python](./docs/reference/python-sdk.md), [TypeScript](./docs/reference/typescript-sdk.md), [Rust](./docs/reference/rust-sdk.md), [Go](./sdk/go/README.md), [.NET](./sdk/dotnet/README.md) and [HTTP](./docs/reference/operations.md)                                                         | Your own agents and applications.                                             |
| [Langfuse](./docs/features/integrations/langfuse.md)                                                                                                                                                                                                                                          | Request traces, model costs, retrieval scores and prompt-version attribution. |
| [ClickStack / HyperDX](./docs/features/integrations/clickstack.md)                                                                                                                                                                                                                            | OpenTelemetry traces, logs and metrics in ClickHouse.                         |

Langfuse and ClickStack are optional integrations, not bundled services in the Docker stack.

## Benchmark details

### Detailed retrieval, reader and code-search results

| Evaluation                                            | Result                                                                                             |
| ----------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| LongMemEval-S evidence retrieval (500 questions)      | **98.6%** of questions with at least one supporting session in the first 30 memories.              |
| LongMemEval-S fixed `gpt-5` reader (500 questions)    | **92.0%** answer accuracy from the top 200 memories.                                               |
| LoCoMo (all 10 conversations)                         | **89.6%** answer accuracy; **90.8%** correct abstentions on adversarial questions.                 |
| MemoryAgentBench fact-question sample (500 questions) | **99.0%** SubEM; **95.7%** token-overlap F1 on generated answers.                                  |
| Conceptual code search (36 questions)                 | Gold-file recall **91.2%** at 5 / **97.2%** at 10; MRR **0.91**.                                   |
| SWE-bench Verified file localization (200 issues)     | Issues with a changed file in the first 10: **82%** vs **57%** for BM25; **76.5%** in the first 5. |
| Tracker duplicate detection (104 pairs)               | Recorded older duplicate ranked first **87.5%** of the time.                                       |

These measure different tasks, not one aggregate score. SWE-bench measures
file localization, not issue resolution. The [results ledger](./docs/benchmarks/results.md)
includes scoring definitions, small-sample evaluations, weaker and negative findings,
and the full protocols, models and artifacts.

[Methodology](./docs/benchmarks/methodology.md) ·
[coverage and known gaps](./docs/benchmarks/coverage.md) ·
[run the benchmarks](./docs/benchmarks/running.md)

## Documentation and contributing

For shared agent context, code intelligence and permissioned retrieval, start with the
[documentation](https://loom.clickhouse.com/docs). For deployment requirements, see the
[prerequisites](./docs/getting-started/overview.md#prerequisites).

[Deployment](./docs/operations/deployment.md) · [FAQ](./docs/faq.md) ·
[Contributing](./CONTRIBUTING.md) · [Security reporting](./SECURITY.md) ·
[`llms.txt`](https://loom.clickhouse.com/docs/llms.txt) ·
[`llms-full.txt`](https://loom.clickhouse.com/docs/llms-full.txt)

## Support

This is not an officially supported ClickHouse product, and ClickHouse support does not cover it. It is provided on an "AS IS" basis, without warranty, under the [Apache License 2.0](./LICENSE); see Sections 7 (Disclaimer of Warranty) and 8 (Limitation of Liability). Bug reports and questions can be filed in [GitHub issues](https://github.com/ClickHouse/loom/issues); responses are not guaranteed. Report security issues as described in [SECURITY.md](./SECURITY.md).

Apache-2.0 · [License](./LICENSE) · [Notice](./NOTICE)
