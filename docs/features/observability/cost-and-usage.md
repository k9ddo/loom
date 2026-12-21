---
description: Track coding-agent token usage, cache activity, and estimated model cost by session. Check for unpriced turns and view Loom's server-side spend separately.
seo:
  title: Track coding-agent token usage and cost by session
---

# Cost and usage

Loom records reported token usage and estimated provider costs for embedding and LLM
calls against the operation that made them, in the per-operation ledger
`loom.agent_events`. Missing usage or prices leave gaps; a zero estimate does not prove
zero provider spend. The `cost.*` ops read that ledger through a one-minute roll-up. A
separate series, `loom.agent_turn_usage`, holds what a coding agent spent on its own
model turns. The two never overlap: one estimates Loom's provider usage, the other records
the agent's.

This page also covers memory **usage** (recalls, evidence, reliance), which the
`usage_fold` worker folds back into ranking.

## Where the numbers come from

```mermaid
flowchart LR
  subgraph Request["An operation or a worker pass"]
    A["embedder / LLM client"] -->|tokens, USD| B["cost accumulator<br/>(per request)"]
  end
  B -->|one row per op| E["loom.agent_events"]
  W["worker pass<br/>emit_worker_cost_event_for"] -->|kind = worker| E
  E -->|REFRESH EVERY 1 MINUTE| R["loom.agent_cost_rollup_daily"]
  R --> S["cost.summary"]
  E -->|live tail past the roll-up mark| S
  E --> BS["cost.budget_status<br/>budget guard"]
  H["plugin Stop hook"] -->|cost.record_turns| T["loom.agent_turn_usage"]
  T --> AS["cost.agent_summary"]
```

1. **Accumulator.** The transport binds a cost accumulator
   (`server/observability/cost_accumulator.py`) per operation; embedders and LLM clients
   report tokens and dollars into it. Prices come from `PRICE_PER_1K_TOKENS` in the same
   module; spans flag the gaps
   ([cost accounting](../../architecture/llm-architecture.md#cost-accounting)).
2. **Ledger row.** When the op finishes, the accumulator drains into its `agent_events`
   row: `input_tokens`, `output_tokens`, `embedding_tokens`, `upstream_cost_usd`, `model`,
   `llm_calls`, `unpriced_calls` and `cost_by_model`, plus identity, latency and outcome
   ([the ledger](./telemetry.md#the-ledger)).
3. **Worker spend.** A worker pass that spent calls `emit_worker_cost_event_for`
   (`server/workers/cost_event.py`): an `agent_events` row with `kind='worker'` under the
   `(org, namespace)` the work was for, plus the `loom.cost.usd` and `loom.tokens`
   counters. A deferred `memory.set_from_messages` gets one `worker.extraction_queue` row
   for each replay that spent, with the request's agent, user and session as well.
   `LOOM_WORKER_LEDGER_ROWS` (on) also writes a `worker.<name>.pass` row for each pass
   that spent or failed, with what the pass itself drained on the same counters.
4. **Roll-up.** A refreshable materialized view appends to `loom.agent_cost_rollup_daily`
   (`AggregatingMergeTree` on `(org, namespace, agent, day, operation)`) every minute. It
   folds the current and the previous month (UTC) by when ClickHouse took each row
   (`ingested_at`), not by the row's `ts`, so a row whose flush was delayed is still
   counted once; a row is folded at least 70 seconds after ClickHouse took it. Each month
   keeps its own mark, a row with every key empty that commits with the rows it vouches
   for. `cost.summary` reads the roll-up and the marks in one scan and merges the ledger
   rows past each month's mark, so a readout is exact; when a refresh lands between its
   two reads it reads again, and after three tries it answers `BACKEND_UNAVAILABLE`. The
   roll-up keeps no count of unpriced calls, so the same statement counts the window's
   ops that made one from the ledger, by the caller's groups. A ledger row dated before
   the previous month, or whose insert committed more than 70 seconds after ClickHouse
   took it, is never folded: `loom.cost.rollup_missed_rows` counts them. Budgets read
   their own hourly roll-up ([the spend read](../../architecture/cost-budgets.md#the-spend-read))
   and are unaffected. Any other dimension needs a ledger scan.

## `cost.summary`

| Field                                        | Meaning                                                                                                                                                                                                                                                                                            |
| -------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `org`, `from_date`, `to_date`                | required; `to_date` is inclusive                                                                                                                                                                                                                                                                   |
| `namespace`                                  | one namespace; omit for an org-wide roll-up across the namespaces you can read                                                                                                                                                                                                                     |
| `group_by`                                   | any of `namespace`, `agent`, `day`, `operation` (the default), `memory_key`, `user_id`, `model`, `traffic_class`, `instance_label`, `build_commit`, `bot`, `source`, `idp_group`; or one of `prompt_id`, `run_id`, `session_id` alone ([by turn, run and session](#spend-by-turn-run-and-session)) |
| `agent`, `operation`                         | filters                                                                                                                                                                                                                                                                                            |
| `user_id`, `traffic_class`, `instance_label` | filters that force an events scan                                                                                                                                                                                                                                                                  |
| `include_cache`                              | read the exact-prompt LLM response cache's totals (default on)                                                                                                                                                                                                                                     |
| `measures`                                   | any of `storage`, `index_memory`, `compute`, read beside the ledger's sums ([storage, index memory and compute](#storage-index-memory-and-compute)); none by turn, run or session                                                                                                                  |

Each row carries `ops`, `errors`, `tokens` (LLM input plus output), `embed_tokens`,
`cost_usd`, `unpriced_ops`, `latency_p50_ms` / `p95` / `p99`, `response_tokens` and
`response_tokens_basis`. `response_tokens` is what the row's ops handed back to the
agent, in estimated tokens: UTF-8 bytes divided by four, by content class
([telemetry](telemetry.md#the-ledger)). `response_tokens_basis` names that basis,
`estimated_bytes_by_class`; the figure is never a provider's count. Rows an older build
wrote count JSON characters divided by four, so a window that spans an upgrade mixes
the two (`build_commit` tells them apart). The output adds `total_ops`,
`total_errors`, `total_cost_usd`, `total_unpriced_ops`, and `cache_hits` /
`cache_saved_usd`: LLM calls served from the response cache and their estimated
price-table savings. `total_cost_usd` sums recorded cost estimates, excluding those cache
savings. `group_by_values` lists the `group_by` values the server accepts.

`unpriced_ops` counts the ops that called a model the price table has no price for that
kind of call (completion or embedding; see [unpriced models](#limits-and-failure-modes)).
Their tokens count, their price does not, so when `total_unpriced_ops` is above 0,
`cost_usd` and `total_cost_usd` leave part of the spend out. Group by `model` to name the
models. A marked request, one that touched a [mirror](../../architecture/document-sources.md),
counts in `unpriced_ops` only for a verified platform admin without namespace-role
restrictions, since its model is shown to nobody else.

Grouping or filtering by a dimension the roll-up lacks (`memory_key`, `user_id`, `model`,
`traffic_class`, `instance_label`, `build_commit`, `bot`, `source`, `idp_group`) switches
to a scan of `agent_events`: same shape, more reads. Per-row `cache_hits` and
`response_tokens` are filled only on the scan path; a roll-up row reads `response_tokens`
as `null`.

Grouped by `model`, each model an op called gets its own spend and tokens, read from the
ledger row's `cost_by_model`: an op that answers on a cheap model and escalates to a
stronger one books each model's share under that model, and its embedding calls under
the embedding model, whose `embed_tokens` they fill. An op of two models counts in both
rows' `ops` and `errors`, and once in `total_ops` and `total_errors`, under its costliest
model, which also carries its `cache_hits`, its `response_tokens` and its count in
`total_unpriced_ops`. A model row's `unpriced_ops` counts the ops whose calls of that
model had no price. An op that called no model reads under `''`.
A row without `cost_by_model` (written by a build that does not fill it) books its whole
spend, embedding included, under the row's `model`, the LLM model it spent most on.

`traffic_class` is the class the request ran under (`production`, `interactive`, `bench`
or `background`): its token's claim, for a call with a token its namespace's registry
row, or its own hint, else `interactive`
([traffic classes](../../operations/monitoring.md#rate-limits-and-traffic-classes)). It
reads `''` on a row with `kind = 'worker'`, which a worker pass or an operator command
writes, and on a refusal recorded before the call was classified, unless the token
carries a claim. `instance_label` is the process that wrote the row. A bench run with a
service-account token on a namespace that is not a bench is `production` by class and a
bench by label.

### By bot, by source and by identity-provider group

- **`bot`** is the bot a call ran as, from the ledger row's `bot` column; a call that
  ran as no bot reads `''`.
- **`source`** is the registered knowledge source a row books to, the
  `args['source_id']` of its ledger row, and each row also carries `source_name`. A
  source's sync turn writes one `worker.knowledge_source_sync.turn` row (or
  `worker.knowledge_source_requests.turn` for a requested turn) in the source's
  namespace, with what the turn spent, whether or not it spent anything. A turn that
  failed, was blocked or was rate limited counts in `errors`, with its sync status as
  the row's `error_code`; one that raised, with the exception's name. Mining books
  to the source too: one `worker.knowledge_source_sync` row for each document whose
  mining spent. A call by a source worker that proves a source's turn, and a push setup
  call, book to that source. `source_name` is the registry's name for the source, a
  removed source's included, or `''` when the registry no longer holds the id (its
  namespace was erased, or a newer source took its name), never held it, or the source
  lives in a namespace the summary does not read. A row of no source reads `source`
  `''`. Rows written before a build that records the source read `''`.
- **`idp_group`** is each identity-provider group (`group:<id>`) the calling subject is a
  member of when the summary runs, as grants read them. Group history is not kept, so
  a member who left a group no longer counts in it, back to the start of the window.
  A call counts in each of its caller's groups, so the rows overlap. `total_ops`,
  `total_errors`, `total_cost_usd` and the cache totals come from one read over the
  scope, with each call counted once. A call by a caller in no group, or by no caller
  (a worker), reads `''`. Under the Postgres authority the summary sends the org's
  memberships with its read: past `LOOM_COST_GROUP_MEMBERS_CEILING_ROWS` member rows
  (2,000,000 by default, a deleted group's included; 0 = off) it answers 422
  `SCOPE_TOO_LARGE`. Each process runs at most `LOOM_COST_GROUP_READS_MAX_CONCURRENT` of
  these summaries at once (4 by default), each holding its memberships until its reads are
  done, and one org at most half of them: past its half a summary answers 429 `RATE_LIMITED`
  (`reason` `group_reads_org_busy`, `retry_after_s` 2); when every one is busy it waits
  while its op's budget lasts, then answers 503 `OVERLOADED` (`reason` `group_reads_busy`,
  `retry_after_s` 1).

### Spend per source

A namespace admin reads each source's spend over the last 30 days on its catalogue card
(`knowledge.catalog`'s `cost_30d`, the dashboard's Catalogue tab and `loom sources
catalog`): the sum of the namespace's ledger rows booked to the source
(`args['source_id']`), that is its sync turns, its mining and the source worker's calls
that prove its turns. `embedding_usd` is the rows' `embedding` entries of
`cost_by_model` (a row with no breakdown counts whole when it made no model call), and
`extraction_usd` the rest, the model calls'. A mirrored source's turn writes its spend to
its mirror's private ledger (`loom.agent_events_private`), booked to the source as well;
only a platform admin's card counts those rows (`includes_mirrors`), since they follow
items a namespace admin may not be admitted to.

### Storage, index memory and compute

`measures` adds three figures the ledger does not hold:

| Measure        | Row field            | What it counts                                                                                                                                                                                                    |
| -------------- | -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `storage`      | `storage_bytes`      | bytes on disk today: each active part's `bytes_on_disk` in each table keyed by `org` and `namespace`, times the namespace's share of the part's rows                                                              |
| `index_memory` | `index_memory_bytes` | bytes of the namespace's loaded vector index graphs (documents and memories) today, as their build rows record them; a graph still building, or whose row does not say how its bytes were counted, counts nothing |
| `compute`      | `compute_cpu_s`      | ClickHouse CPU seconds (user plus system) of the statements tagged with the operation and request id of a summary's ledger row, over the window, on every replica                                                 |

Storage and index memory are per namespace: they fill rows grouped by `namespace` alone,
and the single row when `group_by` is empty, where they are the scope's sum. A namespace
that holds bytes but made no call the summary counts in the window gains a row with zero
ops, the largest first, while the answer holds fewer than 5,000 rows. An answer already
cut at 5,000 rows gains none, since a namespace past the cut may have made calls; the
totals count every namespace either way. Compute fills every row. A call counts once in
each row its ledger rows fall in, so, like `ops`, in each `model` and `idp_group` row it
belongs to, and once in `total_compute_cpu_s` whatever the grouping. The output adds
`total_storage_bytes`, `total_index_memory_bytes`, `total_compute_cpu_s` and
`compute_from`, the first day every replica's query log still holds. Compute before that
day is not counted. A measure not asked for reads `null`.

With any of `LOOM_COST_UNIT_PRICE_STORAGE_GIB_MONTH`,
`LOOM_COST_UNIT_PRICE_INDEX_MEMORY_GIB_MONTH` or `LOOM_COST_UNIT_PRICE_CPU_S` set, each
row's `estimated_cost_usd` and `total_estimated_cost_usd` price the measures read: the
sizes per GiB-month (2^30 bytes, a month of 30 days) held over the window's days, and
the CPU per second. A figure is `null` when no measure it holds has a price, as on a row
grouped by `bot` that holds no size and no priced CPU, and `estimated` is `true` when
the totals carry one. These are the deployment's estimates, not a bill, and `cost_usd`
(model spend) is unchanged. A read with `measures` is priced as its own budget shape:
storage reads every such table's rows of the scope, and compute reads every statement of
the window in each replica's query log, whatever its org, so its cost grows with the
window and the deployment's traffic. A query log of 10.3 million rows in 30 days took
about 2 s to read over 7 days and about 10 s over 30 days on one thread: read compute
over a short window, and a long one past the statement timeout answers 504.

What the measures leave out:

- **Storage** is one replica's copy, the replica that answers. It covers the tables
  whose sort key starts with `org` and that have a `namespace` column; tables not keyed
  by `org` first, or without a `namespace` column, count toward no namespace. Rows a
  lightweight delete masked still count in their part until it merges, toward no
  namespace. The billing meter `held.ch_bytes`
  ([billing](../../operations/billing.md#what-is-metered)) is a different figure: per
  org, over every table with an `org` column, each table's rows times its mean bytes per
  row. Storage apportions each part's own bytes by its rows over fewer tables, so the two
  differ for the same org.
- **Compute** counts statements tagged `<op> <request id>`: requests, a registered
  source's sync turn (`worker.<name>.turn st_<id>`) and its mining leg
  (`worker.knowledge_source_sync st_<id>`) once a document of it spent. A mining leg that
  spent nothing, a removed source's retirement, other worker passes, private work (whose
  statements carry an empty `log_comment`) and statements already rotated out of
  `system.query_log` count nothing. A request id a caller chose (`X-Request-Id`) and
  reused for calls of the same operation in the org counts the statements of all of them
  in each of their rows.
- **Index memory** reads the build rows, not a process's memory.

```bash
curl -s "$LOOM_BASE_URL/v1/cost.summary" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org": "acme", "from_date": "<YYYY-MM-DD>", "to_date": "<YYYY-MM-DD>",
       "group_by": ["namespace", "operation"]}'
```

```python
from datetime import date
from loom import Agent

async with Agent(org="acme", namespace="support", agent="ops-report") as a:
    today = date.today()
    s = await a.cost.summary(from_date=today.replace(day=1), to_date=today, group_by=["operation"])
    # namespace=None for the org-wide roll-up
```

The dashboard's **Usage** page reads `cost.summary` and `cost.budget_status`. Its
breakdown offers bot, source and identity-provider group, and its storage, index memory
and compute section reads the last seven days by namespace when you choose **Measure**.

## Spend by turn, run and session

`cost.summary` grouped by `prompt_id`, `run_id` or `session_id` gives one row per turn, run
or session: its calls, the reads among them that found nothing, the time to its first
read that returned items, and where its time and money went.

- **Turn**: the prompt id a caller declares on each call, the `X-Loom-Prompt-Id` header
  over HTTP or `prompt_id` in an MCP call's `_meta.loom`
  ([the ledger](./telemetry.md#the-ledger)). An id labels the call's row and grants
  nothing.
- **Run**: the run the call named ([how a call names its run](../runs.md#how-a-call-names-its-run)).
- **Session**: the `session_id` of the call's identity.

A turn dimension is the only dimension of the call, the call reads no `measures`, and the
window covers at most 31 days; anything else answers 422 `VALIDATION_FAILED`. The read is one scan of
`agent_events`, and the answer holds at most 5,000 groups: the undeclared group first,
then the most recently started. Without `namespace`, each group sums only the rows in the
namespaces you read: a turn that also called a namespace you cannot read counts none of
those calls. Marked requests count only for a platform admin, as on every grouping finer
than a namespace's days.

Each row carries the summary's columns (`ops`, `errors`, `cost_usd`, `unpriced_ops`, the
latencies, `response_tokens`) and these:

| Field                               | Meaning                                                                                                             |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `prompt_id`, `run_id`, `session_id` | the group's id, the one grouped by; `''` is the undeclared group                                                    |
| `started_at`                        | when the group's first call started: its row's time, which is when it ended, less its latency                       |
| `calls`                             | the group's request rows; `ops` also counts the worker rows that carry its id (see below)                           |
| `calls_empty`                       | its search and fetch reads that answered nothing (see below)                                                        |
| `response_tokens`                   | estimated tokens its ops handed back, by `response_tokens_basis`; a trend figure, never a provider's count          |
| `loom_ms`, `provider_wait_ms`       | over its calls, Loom time (latency less the waits on model providers and live sources) and those waits, in ms       |
| `first_evidence_ms`                 | from the start of the first call to the end of the first read that returned at least one item; `null` when none did |
| `top_ops`                           | the ten most frequent ops, `{op, n}`, most calls first, ties by name                                                |

The reads that count are the search and fetch ops: `search.query`, `memory.search`,
`memory.get`, `memory.bulk_get`, `knowledge.search`, `knowledge.get`, `knowledge.grep`,
`code.search`, `code.symbol` and `facts.traverse`. A read that succeeded is evidence when
its ledger row records a found item (`out_found = 'true'`, or `out_found_n`,
`out_section_hits` or `out_hits` above 0), and empty when it records none: a missed key, a
bulk read that found no key, a sectioned search with no hit, or an abstention. A read
whose answer records neither counts as neither. Admin and listing reads, such as
`grants.list` or `namespace.audit`, are never evidence, though their rows carry
`out_hits`. `first_evidence_ms` starts when Loom received the first call, not when the
agent began the turn, so it follows one deployment's trend; it is not the time to first
evidence a benchmark measures.

The undeclared group `''` holds the rows that name no turn, run or session: calls that
declared no id, rows whose session is `-`, and rows a server that predates the turn
columns wrote during a rolling upgrade. It sums like any group and has no
`first_evidence_ms`, since it is many turns. A worker pass a call started carries the
call's prompt id, so a turn's `ops` and cost count it, but not its time: its row records no
provider wait, and a pass the call ran inline is already in the call's latency. It carries
the call's session only where the worker knows it, and no run: by run, and by session
where the worker does not know it, the pass counts in `''`. A server that predates these
groupings answers 422 to them and leaves `group_by_values` out of its answers.

```bash
loom call cost.summary from_date=<YYYY-MM-DD> to_date=<YYYY-MM-DD> 'group_by:=["prompt_id"]'
```

On the dashboard, **Usage** offers **By turn**, **By run** and **By session** when the
server lists them in `group_by_values`. Each reads every namespace you can read, names
`''` "undeclared", labels the response tokens as estimated, and finds a row by part of
its id.

## Daily spend caps

Each namespace has a daily spend cap over the current hour and the 24 before it
([the spend read](../../architecture/cost-budgets.md#the-spend-read)): its own
`daily_cost_cap_usd` (set with
`namespace.register`, or `collection.budget_set` for a collection) when above 0, else
`LOOM_DEFAULT_DAILY_COST_CAP_USD` (`1.0`). 0 on both means uncapped.

`daily_user_cost_cap_usd` sets the same separate allowance for each named logical
`user_id` in the namespace. 0 inherits `LOOM_DEFAULT_DAILY_USER_COST_CAP_USD` (default 0);
0 on both tiers disables user caps. `memory.ask`, `code.ask`, `knowledge.synthesize` and
the expansion and pick calls of `code.search` check both ceilings; `memory.ask` uses their
largest spend fraction for budget-pressure routing, including whole-document synthesis.
Workers and operations that record cost without a named user remain namespace-only.
Deferred extraction records each request's user, so its spend counts toward that user's
allowance and the namespace's.
These are soft spend controls:
concurrent calls can overshoot, and the logical user is the request's cost attribution,
not the authenticated account or a billing identity.

Activate user caps and budget warnings only after every serving build supports
migration 107. Keep the global and namespace user caps at zero and alert inboxes empty
while any build is older or unknown. Before rollback, follow the [maintenance and
warning cleanup procedure](../../architecture/cost-budgets.md#activation-and-rollback);
older builds cannot enforce user caps or protect stored private warnings. Save the
policies and reapply them after upgrading the whole fleet again.

The guard (`namespace_over_cap` / `namespaces_over_cap` in
`server/observability/budget.py`) gates selected model work. Over the cap, these guarded
callers skip their paid step, or refuse where noted:

| Where        | Gated                                                                                                                                                                      |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| workers      | entity extractor, code summarizer, code ingest, conflict resolver, link suggestions, knowledge gaps, query history, document source sync                                   |
| request path | `memory.ask` and `code.ask` synthesis (retrieval still answers), `knowledge.synthesize`, the `expand` leg and pick call of `code.search`, `knowledge.gaps.draft` (refuses) |

Callers not in the table do not check the cap, for example embeddings in direct
`memory.set` and search requests, and deferred extraction. The guard defaults to
**fail-open**: a failed spend read counts as under the cap. The conflict resolver,
knowledge gaps, query history, document source sync and the definition drafting step
that query history and `knowledge.gaps.draft` share pass `fail_open=False` and instead
fail closed: a failed spend read skips that model work.

The link suggestion pass checks its own share of the cap
(`LOOM_MEMORY_LINK_SUGGESTIONS_CAP_SHARE`) and leaves the same share to every other caller:
it skips its call once its own spend reaches its share or the namespace's spend reaches
the rest of the cap, and, in an uncapped namespace, once its own spend reaches
`LOOM_MEMORY_LINK_SUGGESTIONS_FALLBACK_CAP_USD`
([link suggestions](../memory/link-suggestions.md#model-and-cost)). A failed spend read
makes no call either, but is not a reached cap: the job waits for the next pass.

The native assistant checks its own share of the cap (`LOOM_ASSISTANT_BUDGET_SHARE`)
instead. It refuses a question with a retry hint once its share or the namespace's whole
cap is spent, or when its spend cannot be read.

`cost.budget_status` reports the same computation:

| Output field              | Meaning                                                                                                                                                                                                            |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `spent_24h_usd`           | Spend in USD over the current hour and the 24 before it for a namespace or user, over the last 24 hours org-wide; user mode withholds it as `null` except for a platform admin without namespace-role restrictions |
| `cap_usd`, `cap_source`   | the effective cap and where it came from: `namespace`, `global`, `uncapped`, or `org` for the org-wide form                                                                                                        |
| `over_cap`, `pct_of_cap`  | Whether recorded estimated cost reaches the selected cap; share used (`null` when uncapped or user spend is withheld)                                                                                              |
| `namespaces_with_spend`   | org-wide form only                                                                                                                                                                                                 |
| `partial`, `unpriced_ops` | `partial` is true when an op in the same window called a model with no price, so `spent_24h_usd` and `over_cap` count priced spend only; `unpriced_ops` counts those ops (`null` when user spend is withheld)      |

Omit `namespace` for the org-wide form, which is always uncapped and sums the namespaces
you can read. Supply both `namespace` and `user_id` for one user's allowance and verdict;
`cap_source` then reads `namespace_user`, `global_user`, or `uncapped`.
`namespace_over_cap` separately reports whether the namespace ceiling blocks that user.
A token pinned to one user cannot select another user's status. Caps and routing count
recorded estimated cost even when the response withholds its amount. `partial` and
`unpriced_ops` leave marked requests out except for a platform admin without
namespace-role restrictions, since a marked request's model is shown to nobody else.

Set `budget_alert_inbox` with `namespace.register` or the namespace settings dialog (for
a collection, `collection.budget_set` or the Documents page's **Budget…**) to an existing task
inbox owned by that namespace. Empty disables warnings. A point budget check or
`cost.budget_status` poll sends `budget.warning` when the observed spend reaches
`LOOM_COST_BUDGET_ALERT_SHARE` (default 0.8) of a cap. Namespace checks warn for the
namespace; user checks can also warn for that named user. There is no scan of every
user's spend. Delivery is bounded and asynchronous: a failed delivery does not change
the budget decision, and a later check retries it. Repeated checks deduplicate within
each UTC day for the same scope, inbox, cap and share; the next day can send a reminder.
Warnings wait until every live replica supports their erasure metadata.
User warnings report the user, cap and warning share, with exact spend set to `null`
for every recipient, including webhooks and warnings triggered by an operator.
Namespace warnings retain the namespace total. A verdict or threshold crossing reveals
bounds on spend, and changing a cap can narrow those bounds; these policy signals do
not grant access to marked work, models or outcomes.
Updates and watch streams show only warnings inside the caller's user and session
scope. A scope without the required identity receives no warnings. Other task events
retain their shared inbox visibility.

The $1 default bounds runaway guarded model work on a laptop. A production namespace
that ingests heavily needs its own cap, or the guarded workers stop partway through the
day.

## The coding agent's own spend

The Claude Code plugin's `Stop` hook (`integrations/claude-code-plugin/hooks/loom-usage.mjs`)
reads the transcript tail, deduplicates assistant turns by message id (skipping
sidechains) and posts their usage counters to `cost.record_turns`. The server prices each
turn into `loom.agent_turn_usage` (`ReplacingMergeTree` on
`(org, namespace, session_id, message_id)`), so a re-sent turn overwrites itself.

A turn carries `input_tokens` (uncached), `cache_read_tokens`, `cache_creation_5m_tokens`,
`cache_creation_1h_tokens` and `output_tokens`; cache writes are split by TTL because they
price differently. Models the price table does not know are named in `unpriced_models` and
stored with `cost_usd=0`, `priced=false`: read that as unknown, not free.

A turn may also carry `prompt_id`, the prompt it answered, and `reasoning_tokens`, the
share of `output_tokens` the provider reported as reasoning
([join a turn with Loom's calls](#join-a-turn-with-looms-calls)).

`cost.agent_summary` reads the series over a date window, grouped by `namespace`,
`agent`, `day`, `model` (default), `consumer`, `session_id` or `prompt_id`. Rows carry
turns, sessions, token classes, `reasoning_tokens`, `cost_usd` and `unpriced_turns`.

### Track token usage and cost by session

Connect a coding client with writer access to the reporting namespace and finish a turn.
The [Claude Code plugin](../integrations/claude-code.md#what-the-hooks-do) reports usage by
default when the turn stops. For the report, use a viewer token with `read_scope: namespace`
and access to the same namespace. Replace `acme` and `support` with your org and namespace.
This request reads today's UTC turns and groups them by session.

```bash
usage_day="$(date -u +%F)"
curl -fsS "$LOOM_BASE_URL/v1/cost.agent_summary" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  --data-binary @- <<JSON
{
  "org": "acme",
  "namespace": "support",
  "from_date": "$usage_day",
  "to_date": "$usage_day",
  "group_by": ["session_id"]
}
JSON
```

Read each row's `session_id`, `turns`, `input_tokens`, `output_tokens`, `cache_read_tokens`
and `cache_write_tokens` to see where tokens went. `cost_usd` uses Loom's model price
table. If `unpriced_turns` is positive, label the dollar amount as the priced portion and
keep those turns in the token totals. Add `model` to `group_by` to identify the unpriced
model in each session.

If a session spans UTC days, extend the date range to include its turns. For a daily view,
group by `day`. The server buffers incoming turns, so retry a report for a turn that just
finished. If it stays empty, check the client's namespace, writer access, and `LOOM_USAGE`
setting. Large reports can hit the [row limit](../../reference/operations/cost.md#costagent_summary),
so use smaller date windows when you need the full set of sessions.

### Join a turn with Loom's calls

A client that declares a prompt id on its Loom calls (the `X-Loom-Prompt-Id` header, or
`prompt_id` in an MCP call's `_meta.loom`) can post the same id as each turn's `prompt_id`.
`cost.agent_summary` grouped by `prompt_id` then gives the client's own turns and tokens per
prompt, and [`cost.summary` grouped by `prompt_id`](#spend-by-turn-run-and-session) gives
Loom's calls of the same prompt: the two rows share the key. The Claude Code plugin's `Stop`
hook sends the prompt id its hook calls declare: a turn takes the id the transcript records
on its prompt, else, for the turns after the transcript's last prompt, the id the `Stop`
payload names. A turn of an earlier prompt whose id the transcript does not record gets
none.

A malformed id (more than 128 characters, or a character outside letters, digits and
`_ . : -`) is stored as `''`, the undeclared group, as a call's prompt id is; the turn is
still recorded. `reasoning_tokens` is already inside `output_tokens`, so neither
`cost_usd` nor the token totals change with it. A turn whose `reasoning_tokens` exceeds
its `output_tokens` is stored with `reasoning_tokens` 0 and counted in the answer's
`reasoning_dropped`. A server that predates these fields records the turn without them,
and the hook does not send it again, so that turn stays in the undeclared group.

```bash
loom call cost.agent_summary from_date=<YYYY-MM-DD> to_date=<YYYY-MM-DD> 'group_by:=["prompt_id"]'
```

## Which agents are talking to Loom

`agents.connected` rolls `agent_events` up per agent over `window_hours` (24, up to 720):
`last_seen`, `first_seen` (within 30 days), `ops`, `namespaces_touched`,
`primary_namespace`, `cost_usd`. Use it to confirm a new client reached the server, or to
see which client drives spend. It counts an agent's own calls: a worker's row, such as
the replay of the agent's deferred extraction, adds no op, last-seen time or cost here.

## Memory usage counters

**Usage** is what agents did with a memory: recalled it, cited it as evidence, used it in
a run, or used it in a run that ended badly. Events land in `loom.memory_usage_events`;
`loom.memory_usage_totals` (`SummingMergeTree`) sums them per memory. A memory keeps its
id across revisions, so its totals cover every version.

`evidence_count`, `recall_count` and `last_recalled_at` on a `loom.memory` row are the
counts of its write: the defaults, what a revision carried, or what a bulk import seeded.
Every read of them (`memory.get` and `memory.list` by score under the ClickHouse authority,
the newest-first `memory.list`, `memory.stack`, `memory.search`'s evidence count, snapshots
and instance exports, the retention census) takes each as the greater of the row's and its
totals': evidence is 1 for the first write plus each evidence event, recall the recall
credits, and the last recall the later time (`server/core/usage_counters.py`). Nothing
rewrites the row for them. Under the Postgres authority, `memory.get`, `memory.bulk_get` and
`memory.list` by score serve the counter row the usage fold last wrote, up to one fold pass
behind the totals; a row a replica showed later than the fold's visibility lag is raised by
the daily `usage_reconcile` walk. With `LOOM_USAGE_FOLD_ENABLED` off both stop and the rows
stay at the last fold ([usage
counters](../../architecture/storage-authority.md#usage-counters)).

The `usage_fold` worker (every 300 s, `LOOM_USAGE_FOLD_ENABLED`, on) folds the totals onto
`loom.memory_reinforcement.reinforcement_count` and `last_reinforced_at`, which the search
leg's reinforcement boost reads, and under the Postgres authority onto the same three
counters in `loom.memory_usage_counters`, beside the heads
([usage counters](../../architecture/storage-authority.md#usage-counters)). Each pass
re-reads the totals stamped up to `LOOM_USAGE_FOLD_VISIBILITY_LAG_SECONDS` (120) before its
first read, so an event a replica shows late is still folded
([how the fold reads](../../architecture/clickhouse.md)).

Each target is an **absolute** value recomputed from the totals, never an increment, so
re-runs, overlapping passes and restarts do not double-count. Reliance counts more than
exposure: `used` is weighted by `LOOM_MEMORY_USED_REINFORCEMENT_WEIGHT`, `memory.ask`
citations by `LOOM_MEMORY_USED_CITED_REINFORCEMENT_WEIGHT`, and harm subtracts with
`LOOM_MEMORY_HARM_REINFORCEMENT_WEIGHT`, floored at the write-time value. See
[retrieval and ranking](../../concepts/retrieval-and-ranking.md).

An agent's label (`used`, `evidence` or `harm` from `run.complete`, `memory.outcome` or
`memory.outcome_run`) carries the `run_id` it was posted under and the `actor` that
posted it; the server's own events carry neither. `run.retract_credit` cancels a run's
labels with compensating events of negated `event_count`, so the totals sum them away and
the next fold writes the reinforcement back from what is left, keeping as its last
activity the later of the last recall, the newest credit that still counts, and the
memory's own last write. A retracted evidence label lowers the evidence count a read
serves back towards the row's own, as it lowers the search boost. See
[taking back a run's credit](../runs.md#taking-back-a-runs-credit).

The fold also records `acted` events, which no ranking reads: a key a run was shown and then
rewrote, tombstoned, superseded or named as a duplicate's canonical. Each pass looks up each
org's keys once and retries a failed lookup after the others; it starts no lookup after the
lookups have run for a quarter of the pass's time budget
(`LOOM_MEMORY_USAGE_FOLD_PASS_TIME_BUDGET_S`). An org whose lookup failed twice or was not
started in time is left uncredited and marks the pass partial; the other orgs are credited.
The next pass re-reads only the last two minutes of writes, or after a full page that page's
last second if that is earlier, so it credits that org's writes inside that window and the
older ones are lost. Once a page that one second fills is two minutes old, the watermark moves
past that second: any more of its pairs beyond the page go uncredited, none of it is re-read,
and the pass logs a warning naming `LOOM_MEMORY_USAGE_FOLD_ACTED_MAX_ROWS_PER_PASS`.

`recall_count` counts **recall credits** only: a `memory.search` from a reader that closes
the loop (`server/memory/app/recall_credit.py`). How often agents were shown a memory is
kept apart, in `loom.memory_served_daily` (`server/memory/app/served_reads.py`): every agent
read that recalls memory, credited or not, adds one row per key its answer returned. That is
`memory.search`, `search.query`, `context.pack` (the stored rows whose item lines its
`rendered` answer still holds after every section and pack budget, memory stack rows
included, and none from a memories search that abstained), `memory.stack`, `memory.ask`,
`procedure.match` and `memory.for_file` (the rows its pre-edit block prints). A hit the op
trims before answering is not counted; what a client discards from an answer is its own. Not
counted either: a `memory.search` sent with `auto_touch: false`, a `memory.ask` with
`reinforce: false`, a read by the dashboard or the assistant, a measurement read (a bench
label, or the `*` / `-` agent with no named consumer), a key lookup (`memory.get`,
`memory.bulk_get`, `memory.list`: the agent names the key it reads), an op that runs a
search for its own use (`decision.precedents`, `memory.apply`, the workers' passes), or the
code plane's reads that annotate code with the memories naming it (`code.review_brief`, the
lesson notes on code results). The table is a `SummingMergeTree` per memory, agent and day;
no retrieval ranks on it and `usage_fold` never reads it.

A read lands on the newest live row of the key inside the reading request's scope: for a
namespace-wide reader, whichever user or session wrote it; for a token narrowed to one user
or session, a row of its own. Under the Postgres authority the row is picked through an
index of the live heads, so a namespace-wide read costs one head per asked key, not the
namespace ([storage authority](../../architecture/storage-authority.md#search)).
`memory.get` with `include_recall_breakdown` reads the key's live rows inside the same
scope and answers `served_count` and `last_served_at` (never below `recall_count`, which a
bulk import can seed with no reads behind it); the inspector's **Last recalled** shows
them. `memory.health` counts a row as recalled, not silent, on its own recall credit or a
served row on any live copy of its key within `silent_after_days`. `namespace.worklist`
orders the memories that wait for a decision by their key's served reads ([the
worklist](../namespaces-and-sharing.md#the-worklist)). Two records are behind an item
there: the served rows answer its `served_count` and the answer's `served_total`, and the
[read receipts](../../architecture/read-receipts.md#reading-the-table) answer the runs
its key was served to. They can differ: a served row is written for a retrieval read by
a named agent or consumer, a receipt for every read of a receipted operation, a key
lookup included, and only a receipt under a run label counts as a run.

**A team on the coding plugins** sees `recall_count` stay at 0 unless its tokens name a
consumer. The session primer and prompt recall are `context.pack` calls, whose memory
search runs with `auto_touch` off, and the pre-edit block is `memory.for_file`: neither
writes a credit. The model's own `loom_search` runs a memory search that can, but a credit
needs a named consumer: a token minted with `loom mint-token --consumer <name>`, or a
`consumer` field on the call, which every op takes and no MCP tool lists. With one, a
search over MCP reads inside the session's run and is credited; a read over HTTP is
credited inside a run or session, or once the consumer has posted `run.complete`,
`memory.outcome` or `memory.outcome_run` within
`LOOM_MEMORY_REINFORCEMENT_CLOSER_WINDOW_DAYS` (14). `namespace.summary`'s
`recent_recalls` counts `memory.search` calls alone, so it stays at 0 for that team too.
What does move:

- `namespace.summary`'s `served_7d`: the memories the namespace served to agents in the
  last seven days, one for each key a read returned, context packs included.
- `served_count` and `last_served_at`: the primer, prompt recall and `loom_search` add a
  served row for each key they return. `memory.for_file` names no agent, so the pre-edit
  block adds one only for a named consumer.
- `memory.health`'s `recalled_ever`, `silent` and `silent_share`, which read a served row
  as a recall.
- `evidence_count`, when a later write merges into the row: an extraction or a
  `memory.bulk_set` entry that restates it, or a `memory.set` that restates it under the
  `auto_reinforce` conflict policy.

## Settings

| Setting                                       | Default | Effect                                                                                                       |
| --------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------ |
| `LOOM_DEFAULT_DAILY_COST_CAP_USD`             | `1.0`   | per-namespace daily cap when the namespace sets none; 0 = uncapped                                           |
| `LOOM_BUDGET_SPEND_CACHE_SECONDS`             | `60`    | how long a process answers cost checks from one read of a namespace's caps and spend; 0 reads on every check |
| `LOOM_BUDGET_SPEND_STALE_SECONDS`             | `600`   | how long that read still answers a fail-open check while the next reads fail                                 |
| `LOOM_WORKER_LEDGER_ROWS`                     | `true`  | a `worker.<name>.pass` ledger row per pass that spent or failed                                              |
| `LOOM_COST_UNIT_PRICE_STORAGE_GIB_MONTH`      | unset   | estimated USD per GiB-month of storage, for `cost.summary`'s `estimated_cost_usd`                            |
| `LOOM_COST_UNIT_PRICE_INDEX_MEMORY_GIB_MONTH` | unset   | estimated USD per GiB-month of loaded vector index memory                                                    |
| `LOOM_COST_UNIT_PRICE_CPU_S`                  | unset   | estimated USD per ClickHouse CPU second                                                                      |
| `LOOM_USAGE_FOLD_ENABLED`                     | `true`  | runs `usage_fold`, and `usage_reconcile` under Postgres                                                      |
| `LOOM_USAGE_FOLD_VISIBILITY_LAG_SECONDS`      | `120`   | how far behind its first read each fold pass re-reads; 1 = the boundary second                               |
| `LOOM_USAGE_RECONCILE_INTERVAL_SECONDS`       | `86400` | seconds between starts of the usage reconcile walk                                                           |

See the [configuration reference](../../reference/configuration.md#runtime) for the full list.

## Limits and failure modes

- **Unpriced models.** Pricing checks the exact model ID in `PRICE_PER_1K_TOKENS`,
  then the part after its last `/`, then that part with every `.` replaced by `-`.
  Fallback matches require at least one nonzero input or output rate; exact zero-priced
  entries retain their behavior. Colon suffixes remain unchanged. An ID that does not
  resolve contributes zero to Loom's cost estimate. Its provider charge remains unknown
  to Loom. A call counts as priced only when its model has a price for that kind of call:
  a completion price for a completion, an embedding price for an embedding. A call on a
  model priced only as the other kind still adds that kind's rate to the estimate. The
  op's ledger row counts the calls with no price for their kind in `unpriced_calls`, even
  when the caller reported a dollar figure, so `cost.summary` counts the op in
  `unpriced_ops` and `cost.budget_status` answers `partial`. A row written by a build
  that does not count them reads 0. The dashboard's **Spending** view names the models
  with no price. Every price lives in that one table; `tests/unit/test_one_price_table.py`
  fails on a rate table anywhere else in `server/` or `bench/`.
- **Long-context rates.** A request whose input, cached tokens included, passes its
  model's long-context threshold is priced at that tier's rates for every token, from
  `server/observability/cost_accumulator.py` (`_LONG_CONTEXT`). A model that table does
  not list bills its base rate at any length.
- **Telemetry is best-effort.** The ledger emitter is batched and never fails a request; a
  crash can lose the unflushed queue (`LOOM_EVENTS_STREAM_FLUSH_INTERVAL_S` bounds the
  window when the events stream is on).
- **A cap is not a hard limit.** The guard reads spend before a batch, so one batch can
  overshoot, and each process answers from a read up to `LOOM_BUDGET_SPEND_CACHE_SECONDS`
  old, so the processes together can pass a cap by what they spend in that time ([each
  process's read](../../architecture/cost-budgets.md#each-processs-read)). Callers outside
  the guarded table, deferred extraction included, are not gated ([daily spend
  caps](#daily-spend-caps)).
- **Failed requests can have spent.** `loom.ops.paid_errors` counts requests that failed
  after spending upstream, by operation; their cost and error code are still on the
  ledger row (`loom.agent_events` rows with `success = 0` and `upstream_cost_usd > 0`).

## Related

- [Telemetry](./telemetry.md): the ledger's columns, `loom.cost.usd` and `loom.tokens`.
- [Audit log](./audit.md).
- [Namespaces and sharing](../namespaces-and-sharing.md): registering a namespace's cap.
- [Operations reference: cost](../../reference/operations.md#cost).
