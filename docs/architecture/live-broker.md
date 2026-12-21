# Live broker

A live leg is one read of a registered upstream at request time, such as a connected
source's native search ([live-source search](live-source-search.md)). Every leg runs
through one broker, `server/live/app/broker.py`, which gives it a deadline, a breaker, a
share of its org's and its registration's legs in flight, its credential's upstream
budget, a span and one audit row; it answers repeated calls from a cache, shares one
upstream call among identical legs and runs a leg once more after a transient failure. A
leg's failure is its own result: the broker raises nothing to its caller but the caller's
own cancellation.

## A run

`broker.run(legs, deadline, reach)` takes the legs of one request, the request's
monotonic deadline and the caller's reach:

1. **Classify.** Every leg is checked before any starts, all checks at once: the caller
   reads the registration's namespace, and the operation's audience when it names one
   (`not_found` otherwise); the reach could be read (`unavailable: reach_unverified`
   otherwise); a caller with no person behind it reaches no connected or on-behalf-of
   registration (`skipped: identity`); the registration serves
   (`unavailable: registration_refused` otherwise, [below](#checks-and-their-age)). A
   registration of another org reads `not_found`.
2. **Start together.** The admitted legs are started in one event-loop turn, so their
   starts differ by less than 50 ms.
3. **Read the cache.** A leg whose operation has a cache time answers from this
   process's cache when the same call, by the same principal set, was read within the
   leg's serve bound ([cache](#cache)). Identical legs that miss share one upstream call
   ([shared calls](#shared-calls)).
4. **Take a slot.** Each leg takes a slot of its org's share and of its registration's
   `max_in_flight` in this process ([in-flight shares](#in-flight-shares)). A leg over
   either waits in arrival order and reads `skipped: budget` once less than
   `live_leg_min_ms` (200 ms) would be left. The wait is a wait on the org's other
   upstream calls, so the request's latency budget leaves it out, as it does the calls
   themselves. Up to `ORG_FLOOR` (4) legs of one request never wait for each other; past
   the process's share, its further legs wait for its own slots.
5. **Ask the breaker.** The registration's breaker in this process refuses a leg while
   open: `unavailable: breaker_open`, with the cooldown left as `retry_after_s`.
6. **Run.** A leg with less than `live_leg_min_ms` left is not started
   (`cut_off: deadline`). Otherwise its runner runs inside a span, under its deadline and
   inside its credential's [upstream budget](#upstream-budget), and runs once more after
   a transient failure ([retry](#retry)).
7. **Judge.** One rule (`outcomes.breaker_verdict`) judges every final outcome, returned
   or raised, for the breaker.
8. **Record.** The results, in the order of the legs, join the request's record of live
   legs (`broker.request_legs()`), each leaves one audit row, and each counts once in the
   metrics unless it ran under [private work](#private-work).

`broker.run_service_legs(legs, deadline)` runs Loom's own legs, under no caller: every
namespace is admitted, the context's principal is `service`, the rows are
`live.service_run`, and the results stay out of the request's record.
`broker.run_service(org, namespace, source, operation, params, deadline)` runs one approved
operation by name through it, always from the source; parameters its declaration refuses
read `refused` and send nothing.

## Deadlines

The run keeps 50 ms after its last leg for the audit insert and the caller's assembly:
every leg is cut at `cut = deadline − 50 ms`. A leg's runner gets two instants in its
`LegContext`:

- `deadline`: where it stops its upstream call, the earlier of the cut and
  `now + max_execution_s` of the registration;
- `request_deadline`: the broker's own cut of the runner.

They are equal except for a ClickHouse leg, whose runner stops its statement
`CANCEL_WAIT_S` (2 s) before the cut, or half the time left when less, so the statement's
cancel is sent and confirmed before the broker cuts the runner. A runner that ignores its
`deadline` is cut at `request_deadline`, never earlier, and reads `cut_off: deadline`.
At the cut a leg still running gets 100 ms to end by its own deadline, which records its
failure in the breaker; one that does not is cancelled without a wait. A caller's own
cancellation cancels every leg, writes each leg's row, and is re-raised, but a call later
legs share runs on to its own deadline ([shared calls](#shared-calls)).

A ClickHouse statement still running at its `deadline` is killed
(`KILL QUERY WHERE query_id = … SYNC`) while its response is still open, and the response
is closed only after: closed first, a statement that stopped on the close would leave
nothing to kill, and the kill's answer would prove nothing. The kill goes to the leg's
pinned host, then, unless that answer lists the statement, to every replica host at once,
since the connection may have reached any of them; each is bounded by `request_deadline`.
A kill draws nothing from the budget. `cancel_confirmed` in the leg's stats is true when a
kill's answer listed the statement or the target ended it at its own time limit. A runner
the broker cuts at `request_deadline` closes its response at once and leaves the kill
running, whose answer then reaches only `loom.live.cancel_total`. A leg whose estimate or
budget draw reaches its `deadline` reads `cut_off: deadline` without sending its
statement, so nothing is killed.

## In-flight shares

`live_legs_in_flight_per_org` (32) caps one org's live legs across the deployment. Each
process takes its share, the cap divided by the processes the rate limits count
(replicas × web workers), never below the lower of the cap and `ORG_FLOOR` (4), so a
request can still run 4 legs at once when the processes outnumber the cap. A request's legs
past its process's share wait for its own first ones: at the default cap of 32, a search
of `knowledge_live_search_max_sources` (16) sources runs at most 32 ÷ processes of them at
once, and 4 from 8 processes on. The deployment then runs at most the larger of the cap and
`min(cap, 4) × processes` legs of one org at once; raise the cap with the process count for
a full fan-out on every process.

A registration's `max_in_flight` (4 unless it declares another) caps its legs in each
process, and is never divided among processes: a deployment of N processes runs up to N ×
`max_in_flight` legs of one registration at once, and the registration's upstream budget,
which every process shares, bounds the calls they send. A leg waits while either its org
or its registration is full; a waiter of a full org or registration never holds back one
of another.

The shares are counted per process, with no coordination between processes: a slot is
taken and freed on one event loop.

## Upstream budget

Every upstream call a leg's runner sends draws on its credential's
[upstream budget](upstream-budgets.md) first. The broker opens the budget's scope around
the leg's attempts (`budget_scope`): the `live` class, the caller's principal set as the
principal (`service` for Loom's own legs), the leg's deadline as the scope's, and 5
seconds at most of waiting out one refusal. A source's native search draws on the budget
its sync turns draw on, its account connection's or its own (`source_draw.key_parts`), at
the rate its admin declared (`Leg.declared`, from `source_draw.declared_of`); any other
leg draws on its registration's id as the credential and its engine as the upstream
(`budget_prefix`). The renewal of a search's hits opens the same scope.

- A budget that refuses past the wait reads `rate_limited`, and nothing is sent. So does
  an upstream's own rate limit, which its client reports to the budget, pausing it for
  every process. `retry_after_s` holds the whole seconds until the budget lets its next
  call out.
- A budget store that does not answer reads `unavailable`, and nothing is sent: a call
  nobody accounts for fails closed.
- The breaker records neither: they say nothing of the upstream's health.

A ClickHouse leg of a `query` or `search` operation draws twice, once for its estimate
and once for its statement; a refused second draw answers `rate_limited` with the
estimate already taken, and counts one upstream call.

## Cache

Each process keeps the results of operation legs (`op`, `sql`, `promql`) whose operation
sets a cache time (`cache_ttl_s`), in the bounded cache `live.results`. A result is kept
under the call and its reader: the org, the registration's id, credential generation and
active spec, the operation, the digest of its parameters, the columns and row bound asked
for, and the caller's principal set. A rotation or a new spec misses, a narrower result
never answers a wider call, and a result read for one principal set never answers
another. Search legs, which their hits' renewal keeps current, Loom's own legs and a call
for its estimate alone (`estimate_only`), which reads no rows, are not cached.

A kept result answers a leg while its age, counted from before the call it came from, is
under the leg's serve bound, the lowest of:

- the operation's `cache_ttl_s`;
- the registration's `permission_lag_s` (60 s unless it declares another), so a cached
  answer outlives an access the upstream withdrew by no more than the registration
  allows; 0 caches nothing, and each identical read calls the source itself;
- `live_cache_ttl_max_s` (300 s; 0 caches nothing, and each identical read calls the
  source itself).

The cache holds at most `live_cache_max_entries` (10,000) results and a weight bound of an
eighth of the process's memory share, at least 32 MiB and at most 256 MiB, each result
weighed at 8 bytes per byte of row JSON. The share is the container's memory limit over its
web processes, or half of it on chDB, whose engine shares the process; with no limit to
read, the bound is 256 MiB. The least recently used result leaves first. Only a `searched`
result is kept, only when four of it fit that bound (8 MiB of row JSON at 256 MiB, 1 MiB at
32 MiB), so one result never empties the cache, and only for what is left of its serve
bound when it lands: a call slower than the bound keeps nothing. A leg answered from the
cache takes no slot, asks no breaker, draws nothing, reads `from_cache: true` in its audit
row and counts no upstream call.

A cached answer, and one [shared](#shared-calls) with an identical leg, leaves the same
`live_op` and `live_item` [read receipts](read-receipts.md#live-legs) as the leg whose call
read the upstream, though what they stand for may be up to the leg's serve bound old: the
receipts name the call an answer served, not when the upstream answered it.

## Result bytes

Each process holds at most a 32nd of its memory share of live rows across its requests
(`result_bytes_per_process`), at least 8 MiB and at most 128 MiB of row JSON (about eight
times that in Python objects); with no limit to read, 128 MiB. A run holds its rows' bytes
under a lease, reserved 1 MiB at a time as an engine reads them, and gives them all back
when it returns: `run`, `run_service_legs` and `run_service` open one when none is open,
and a `live.query` request opens one around all its calls, so its rows count until its
handler returns; the reply the transport then serializes from them is not counted. A
[shared call](#shared-calls) reserves under a lease of its own, given back when
it ends, and each leg that answers with its rows then counts their bytes under its own
lease, past the bound, since the rows exist. A call that finds the bound held reads
`skipped: budget` when it kept no row, and `cut_off: bytes` with the rows it kept
otherwise. A page read of a [handle](#reply-shares-and-handles) lists the window's
pages without their rows, reserves each page's bytes under its request's lease, and then
reads the rows of only the pages granted: a window the bound cuts short answers the rows
granted with `cut.reason: cap` and the next offset, and one it grants no page of answers
`skipped: budget`.

## Reply shares and handles

`live.query` fits its calls to the reply budget once every call has answered
(`server/live/app/query.py`). The builder measures each row as it decodes it, so a
call's need is a prefix sum over its rows in its format. The reply with no rows is
measured once, with each call that can store its rows answered as a cut whose handle and
`next` are at least as long as any it is given, so the cuts never take the budget past
its end; a call that answers whole leaves that room unused. `fairshare.allocate` shares
what the measure leaves by water-filling: from the smallest need up, each call takes the
lower of its need and an equal part of what is left. A call over its share keeps the
whole rows its share covers, found by bisection on the prefix sums. The filled reply is
then measured with `units.reply_chars`, which equals MCP's measure and bounds HTTP's,
with the clamp entry and `degraded` notes the transport adds; what it is over is taken
from the largest previews, a whole row at a time, at most three times before every
preview is emptied. A routed call arrives fitted to its own share and is never cut.

A cut call's rows go to `loom.live_handles` (`server/live/app/handles.py`), all of them,
the preview's too, so a handle pages the whole result in order. The rows are split into
pages of at most 1 MiB, one ClickHouse row per page, numbered across the handle, with
the call that made it on page 0 only. Every row carries the identity tuple, the writer's
`actor`, `source_class` and the caller's principal; a read answers only for the same
principal, and re-checks on every read that the caller still reads the namespace and,
for an operation with an audience, still holds it, so a caller who lost a grant stops
paging before the handle expires. An unknown id and another caller's answer alike. A
reach check that cannot be made answers `OVERLOADED` with a 5 s wait.

The id is `lh_<expiry in base 36>_<32 random hex>`, so an expired id is recognised
without a read and answers alike whether or not its rows exist; only the caller that made
it, still admitted, gets the call that makes the result again, from page 0, read up to
900 s past the expiry, the margin the table's TTL keeps. Every page read filters
`expires_at > now64(3)`, lists page 0 for its header beside the window's pages, and reads
rows only of the window's pages, with sequential consistency: a `next` often reaches
another replica than the one that took the insert of its pages. TTL drops a part whole
once every row in it is 900 s past its expiry; a partition holds one hour of expiries and
takes such a drop at most every 900 s (the table's `merge_with_ttl_timeout`, 4 hours by
default), so a row is gone within 75 minutes of that.

A read the byte bound stopped stores a handle with `rows_total_at_least`, and the last
page of it answers `truncated` with no `cut`. The rows of each organization's unexpired
handles are bounded by `live_handle_max_bytes_per_org`. The cut calls of a request are
stored in one insert, after one read of the org's bytes that then counts each call stored
before the next, and a call that a later trim cuts is stored in one more; a call past
the bound, and every call before every replica runs the table's migration, is not
stored and answers no `next`. A failed store drops the `next` and records a
degradation, never the reply.

## Shared calls

Legs of the same cache key that miss share one upstream call in this process. The first
makes it, under its own deadline, and stores its result; a later one waits for it until
its own cut at most, never cancels it, and answers with its result and no upstream call
of its own. A leg joins only a call asked less than its serve bound ago, the bound a kept
result answers it under, so a shared answer is never older than a cached one could be: a
leg whose bound the running call is past makes its own call, which the legs after it join
instead. The call runs on to its own deadline when the first leg's run is cancelled. Each
leg's request counts its wait for the call as a wait on the upstream, which its latency
budget leaves out.

When the first leg's own time, not the registration's `max_execution_s`, ended the call,
a later leg with more time runs the call once more: after a `cut_off: deadline`, when its
cut is at least `live_leg_min_ms` past the first leg's, and after a `skipped: budget`,
when its cut is at least `live_leg_min_ms` past the first leg's last instant of waiting
for a slot. The other later legs share that second call as they did the first.

## Retry

A runner's failure it marks transient (`LegFailure(transient=True)`), or a dropped
connection, runs the leg once more while `live_leg_min_ms` is left, with
`LegContext.attempt` 1 and a new nonce, in the same slot, breaker probe and budget scope;
the retry draws on the budget again. A dropped connection is a `ConnectionError` (a reset,
refused or aborted connection, a broken pipe) or an HTTP client's network or protocol
error, found along the error's cause chain, so a client's own error raised from one
counts. A runner whose driver wraps a dropped connection in an error of its own, such as
the ClickHouse driver's `Network Error`, which a read timeout raises too, marks a dropped
connection transient itself. A second failure, a failure the runner does not mark
transient, a timeout, any other `OSError`, a rate limit, even one marked transient, and a
cut at the deadline are not retried. The breaker judges the final outcome only.

## Breakers

Each process keeps a breaker per registration (`SourceCircuit`, in the bounded cache
`live.breakers`; an evicted breaker restarts closed). It opens after
`live_breaker_failures` (3) failures in a row, refuses for `live_breaker_cooldown_s`
(60 s), then lets one probe through; a leg beside the probe reads `breaker_open` with
`retry_after_s` 1. Both settings are read at each decision.

What counts:

| Outcome                                                                                                                                                                                                                                                | Breaker                     |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------- |
| `searched`, `partial`; `cut_off` at the engine's own bound (`bytes`, `hits`, `series`)                                                                                                                                                                 | success                     |
| `cut_off: deadline`; `unavailable: upstream_error` of no class, `timeout` or `other`                                                                                                                                                                   | failure                     |
| an `upstream_error` the upstream gave this one request (`unknown_identifier`, `access_denied`, `limit`, `columns_mismatch`), a refusal, a skip, `not_found`, `rate_limited`, a cancellation, an answer that sent nothing upstream (`upstream_calls` 0) | no verdict: frees the probe |

An ad hoc statement's error that the target answered with a code, and its cut at the
deadline, are the statement's own and free the probe, so a reader's statements never open
the breaker that the source's named operations share. A dropped connection or a stalled
read still counts.

Outside [private work](#private-work), each transition is written as a `live.breaker`
audit row with its `from` and `to` states, under the registration's name and namespace as
its latest leg gave them, logged, and counted in `loom.live.breaker_transitions`.

## Spans and audit rows

A leg runs inside a span named after it, `live <operation>`, `live search <source>` or
`live adhoc <source>` for an ad hoc statement, with `loom.live.engine`,
`loom.live.registration` and `loom.live.outcome`. When the span is recorded, the runner
gets its W3C `traceparent` to send upstream; under private work there is no span and no
`traceparent`.

Each leg leaves one `live.leg` audit row (`live.service_run` for Loom's own legs). Its
actor is the caller's writer actor, and `system:live` for Loom's own legs and for a run
without a token; a breaker's `live.breaker` rows are always `system:live`. Its subject
holds ids, counts and digests, never a value, a parameter or a query: `source_id`,
`source_name`, `engine`, `credential_mode`, `operation_id`, `digest` (of the operation
and its parameters, or of the statement), `params_digest`, `state`, `reason`, `rows`,
`bytes`, `rows_read`, `bytes_read`, `remote_query_id`, `elapsed_ms`, `from_cache` and
`estimate`: the `rows`, `marks` and `parts` of the leg's estimate, null where the caller
was shown none, or null for a leg with no estimate. The
rows of one run go in one fail-open insert per namespace, answered once ClickHouse queued
them, and awaited through a shield so a late cancel never drops one.

A [fresh read](#fresh-reads)'s `verify` leg also names the one item it read, as
`locators`: the copy's address, whether or not the upstream answered. A search leg's hits
are named by its receipts instead.

A leg run under [private work](#private-work) leaves the same row with only the fields
that name its registration and operation (`source_id`, `source_name`, `engine`,
`credential_mode`, `operation_id`, `digest`) and `private: true`.

A leg's row goes to the caller's org; Loom's own legs and a run without a token write to
the registration's. The row of a leg on another org's registration, which read
`not_found`, goes to the caller's org under no namespace, with the fields that name the
registration or an operation of its spec empty (`source_id`, `source_name`, `engine`,
`credential_mode`, `operation_id`, `digest`): that org never learns of the call, the
caller's log holds none of its names, and `leg_states` leaves the row out.

`broker.leg_states(org, namespaces)` reads each registration's state across the
deployment from these rows: its outcomes over the last day, and its breaker, open when
any live process's last transition opened it (a process that stopped beating is left
out). A private leg's row holds no outcome and is left out. Legs in flight are per process
and not served.

## Reach

`LiveReach` is whom a live read answers. Its `principal` is
`server.auth.context.principal_of(auth)`, the one principal-set digest, so no live code
assembles a digest of its own. `admits(namespace, role)` reads the caller's role through
`authz.row_reach`, once per namespace and role for the request, at serve time: legs
classified at once share the read in flight. A grant is never folded into the principal.
An operation's `audience` admits every reader when empty, else a caller holding
`role:writer` or `role:admin` on the namespace, or the caller named by `subject:<s>`.
A reach that cannot be read refuses: a missing or unreadable token, or a role check that
raises, makes every leg read `unavailable: reach_unverified`, and no upstream is called.

## Private work

Work that reads a mirrored or connected source, or a person's own account, runs as
private work, which keeps what it read out of logs, spans and metrics ([the
mirror](document-sources.md#the-mirror)). This is all of it
(`server.core.diagnostics.private_work`, and `private_sync.scope`, which runs a mirrored
source's sync turn and backfill, the retirement pass, `loom rechunk` over a mirror and a
source worker's upload into a mirror):

- source access's own reads of a namespace's mirrored registrations and access evidence
  (`source_access.prepare` and its checks), and of the mirrors and their publication
  checks, for every read that prepares a plan on a namespace that holds an active
  mirrored source; for some, such as `knowledge.corrections.open`,
  `knowledge.reports.request_removal` and `knowledge.inspect`'s `finding` form, they are
  the only private part;
- a read whose plan source access marks, because a namespace it reads holds an active
  mirrored source or its registrations cannot be read, from the plan on:
  `knowledge.synthesize`, `knowledge.inspect`'s namespace report,
  `knowledge.source.inspect`, the whole `memory.ask` answer, `memory.stack`,
  `context.pack` and the repository docs; the `search.query` sections;
  `knowledge.search`'s search and the page it renders, while the read of its sources'
  states beside it, its coverage and its metrics run outside it; and `knowledge.list`
  from its row reads on, its copy-freshness stamps and its `stale` and `mine` selection
  read first, outside it;
- the response of a marked `search.query`, built from its sections: one whose plan is
  marked, or a session-protected `live: true` search, which its live leg marks;
- a read that reaches a mirror's copy or counts runs that part alone: `knowledge.get`,
  `outline` and `download` look up and admit a mirror's copy when the namespace holds no
  document at the address (a download then serves the copy's bytes there too), and the
  report reads (`knowledge.reports.submit`, `get`, `list`, a resolve through `update`, and
  `run.revision_runs` naming a report) look up or admit a report's target or filed copy
  the same way when it is a mirror's copy; the rest of each read runs outside it, for
  `knowledge.get` the namespace's own document and the marks, discussion, drafts and holds
  it serves included; in `knowledge.catalog` that part is the read of a mirror's item
  counts, before which it marks the request itself when its plan was not marked and the
  caller administers the source's items;
- a mirrored source's private sync pass and its turn backfill, and `loom rechunk` over a
  mirror's documents;
- the write of a source worker's upload whose copy lands in the namespace's mirror
  (`knowledge.source.worker.put`);
- the source retirement pass (`knowledge_source_retire`), an assigned source's copy-age
  scan and retirement included;
- a connected source: adding, checking and updating it, every native search of it, and a
  fresh re-read of a mirrored copy or of a connected account;
- connecting an account: the OAuth callback and the source worker's finish step;
- the [MCP source worker](mcp-source-worker.md)'s enrollment, setup, credential,
  authorization, approval and read operations;
- adding, checking, rotating and updating a crawl source;
- the owner and access checks `knowledge.source.list` and `knowledge.source.inspect`
  make, and the owner check `knowledge.source.update` makes before it sets a connected
  source's rate;
- `knowledge.access.explain`'s reading of an item's copies, their access lists and the
  person's grants;
- the native assistant's answer on a namespace that holds an active mirrored source,
  with its cost check and the slot, token and caller line it takes before it streams;
- the commit of a marked request's own event row.

A leg run under private work records no metric, opens no span, sends no `traceparent`, and
its failure and breaker log lines are dropped. Its `live.leg` audit row is its only
record, and it names the registration and the operation alone. The leg's state, reason,
counts and time say what a person's own account answered: [the mirror
rule](document-sources.md#access-follows-the-source) keeps a marked request's work figures
and outcome from every reader of the namespace, an administrator included, so the row
holds none of them, and the breaker's transitions, which say the same, leave no row. What
the row keeps is what readers already see: the actor and time a marked request's own event
row shows, and the source, which `knowledge.source.list` lists to every reader of its
namespace.

A model call made under private work skips the embedding, query-entity and verb-synonym
caches, and a `memory.ask` whose plan is marked also bypasses the LLM response cache
(`llm.cache.bypass`) and writes no precedent. Otherwise a call is judged as one outside
it: [the switch, the customer and the endpoint
check](llm-architecture.md#the-customer-of-a-model-call) read the org the request was
admitted for or, in a worker pass or `loom rechunk`, the org `customer.for_org` names.
Provider health, the `providers` block of `/v1/health`, counts its outcome as any other
call's, except for work under `private_sync.scope` (above), which records none; of the
work a request does, only a source worker's upload into a mirror runs there. A record
keeps each provider's label, when it last answered and last failed, and a failure's error
kind and HTTP status, never the text the call carried or the org it was for.

### Marked requests

A request that touches a mirror or a person's own account is marked
(`request_work.mark_mirrored`), as [the mirror](document-sources.md#the-mirror) requires,
whether or not anything was admitted. These mark it:

- a read whose plan source access marks (above), and `knowledge.catalog`'s read of a
  mirror's item counts;
- a `search.query` live leg, a native search of a connected source, and a fresh re-read
  of a mirrored copy or of a connected account;
- connecting an account, and the MCP source worker's resource setup and protected reads;
- a source worker's upload whose copy lands in the namespace's mirror;
- an operation on a connected, crawl or worker source that checks its owner or operator,
  such as adding, checking, updating, rotating, pausing, removing or syncing it;
- `knowledge.source.list` and `knowledge.source.inspect` when a source they show is
  connected or a crawl source, whatever the caller's role, or when they show a worker
  registration to its owner or an administrator, and `knowledge.source.inspect` of a
  shared source whose readers are checked against its permissions, whatever the caller's
  role, on a deployment that requires sign-in;
- the native assistant's admission of an answer on a namespace that holds an active
  mirrored source, or whose sources cannot be checked.

Some of these are not private work themselves. From the mark on, the rest of that HTTP
request, a later entry of an MCP batch included, fails the check private work fails
(`public_diagnostics`): its log lines are dropped, as are the metrics, egress rows and
host labels that check gates, and a span that ends after the mark, the request's own
included, is not exported, nor is a Langfuse score posted. A log line or metric written
before the mark is kept.

## Fresh reads

A fresh read re-reads one cited copy upstream, through its source's own credential, and
answers the item's current state (`server/live/app/fresh.py`). `fresh.item_of` names the
copy a document row is (`server.core.fresh.FreshItem`): the row must be one a source's
sync wrote, under the source's tag, or for a mirrored copy under its registration's
`source-id:` tag and address. `fresh.verify` reads it in one `verify` leg and answers
`Fresh`, or `FreshUnavailable` with the reason none was read.

Each kind registers one reader (`server/knowledge/app/read_item.py`):

| Kind     | Re-reads                                                                                                                                                                                                                                                                                                                                                              | `gone` on                                                                                                                     |
| -------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `slack`  | a thread's parent in one request: its newest reply's time, as the sync stamps the revision; it reads changed on the sync's own refetch test against the copy's reply count, message count and read time (`thread_behind`): a parent edited since the copy was read, a deleted parent the copy still holds, or a reply count that changed; a channel-day has no reader | not found, and missing from the channel's history while Slack returns an older message of the channel, or shown deleted there |
| `linear` | a document's state, last update and link in one request; its text as for `notion`, while it is in one of the source's projects; in another project it is `moved`                                                                                                                                                                                                      | trashed, archived or not found                                                                                                |
| `notion` | a page's last edit, title and link; its blocks only when the text is asked for and the revision differs from the copy's                                                                                                                                                                                                                                               | in the trash or not found                                                                                                     |
| `gdrive` | a file's last change, name and link, a native document's text as above, and for a mirrored source the file's current permissions                                                                                                                                                                                                                                      | trashed or not found                                                                                                          |

A not-found the kind's evidence does not confirm reads `unknown`, which answers
`unavailable`, never `gone`: the evidence is the one the kind's sync removes a copy on,
so a slack thread that may be below the oldest history Slack returns, whose copy the
sync keeps, reads `unknown` too. A reader maps only its client's typed errors and logs
nothing. The text is read after the state, in a call of its own: an error its client
answers there, a text past the size bound included, keeps the state read and drops only
the text. A connected account whose standing fails during the text call, or whose
checkout expires, is no client error and still fails the read: `read_item.read_once`
answers `credential` or `deadline`, which the fresh read answers as `unavailable` or
`deadline`. The live plane imports the readers inside its functions.

- **Who may read.** The caller's role on the source's namespace is read first, so a
  namespace the caller may not read says nothing of its sources (`not_permitted`); a
  [reach](#reach) that cannot be read answers `unavailable`, whatever its org. A
  `shared` source reads under its own credential, as a `service` leg. A `connected`
  source reads only for its owner, under the owner's own account, checked again around
  the call; anyone else, or a caller with no person, reads `not_permitted`. Any other
  credential mode, a kind with no reader, an address its reader does not bind, and a
  mirrored copy of an earlier source of the same name read `no_binding`.
- **Exclusion rules.** Before the leg runs, the source's active exclusion rules are read
  and each is judged on the copy as stored (`read_item.excluded`, through
  `source_rules.copies_matched`, in the mirror for a mirrored source): a field rule on
  the copy's channel, its starter from its turn map or its text's length. A copy a rule
  removes whole reads `excluded` and its upstream is not read. A fresh read is an
  upstream read, so it applies the rules as the sync gate does, every active rule from
  its save, a rule whose change is still pending included; governance's sweep waits for
  that change to apply before it removes the copy, so while it is pending a fresh read
  refuses a copy that search still serves. Rules that cannot be read answer
  `unavailable`, as they block a sync turn. What the read returns is not judged again:
  an item that changed upstream into a rule's match reads changed, so its source's sync
  is asked to run, and that sync's gate keeps the item from being stored and notes the
  copy for governance to remove.
- **A mirrored copy.** A present item is shown only when its current access list, read
  now, admits the caller (`source_access.current_access_admits`): by the caller's
  verified identity, the list's owner and the source's group evidence within
  `knowledge_source_acl_stale_seconds`, as a mirror read admits a copy. A caller with no
  verified identity passes only a list open to anyone. A connected source's list also
  admits its owner, whose own account read it, even when the store withholds the share
  list; any other withheld list, and evidence that cannot be read, admit nobody.
  Otherwise the answer is `no_access` with every other field empty. A mirrored or
  connected item is read as [private work](#private-work), in a request that carries the
  privacy flag.
- **Budget and failures.** The leg draws on the budget its source's sync turns draw on
  (`source_draw.key_parts`), so a sync's pause holds the read too. On the state call, an
  upstream 429 or a budget that refuses reads `rate_limited` with `retry_after_s`, and an
  upstream failure runs once more and then counts against the breaker. A credential that
  does not open, or that the upstream refuses on the state call, reads `unavailable` and
  frees the breaker, since it is the source's alone. A client error of the text call
  drops the text, with no second run and nothing counted against the breaker. A read is
  never answered from the cache.
- **The copy.** A fresh read never writes the copy: the leg's audit row and the sync
  request below are its only writes. An item that is gone, moved or changed asks its
  source's sync to run after the reply, under the namespace's sources lease and while the
  source is active under the same id, at most once a source every `FRESH_SYNC_SPACING_S`
  (60 s) in a process. The request stamps no delivery time, and retiring the copy stays
  with the sync's own evidence.

## Registrations

A registered upstream is one row per version in `loom.live_sources`, keyed by
`(org, namespace, source_name)`, the newest serving; `loom.live_specs` holds its
operations by spec digest. `server/live/app/registrations.py` is the one way in: `row` and
`head` read the newest version from a per-process cache of 5 s, which a write in the
process clears and another process's write reaches within that time. Every write holds
the namespace's registration claim (`live.sources/<org>/<namespace>`), reads its head
again there with `fresh=True` and goes through `registrations.write`, under the org's
writer fence (`live_sources.writer/<org>`), which the namespace erasure takes too. The
write is refused with `ERASURE_RUNNING` while an erasure of the namespace runs or has run
since the request began, and with `rollout_incomplete` until every live replica runs the
migration that adds both tables, so no build that cannot erase them meets a row. A live
registration counts in the in-use check of a namespace name
(`server/identity/store/namespace_census.py`), so a new owner of a deleted name never
inherits its host and credential.

A registration's `ad_hoc_sql` holds the role of the act that turned its ad hoc SQL on: 0
off, 30 a namespace admin, 40 an org admin. A statement runs only while `live_sql_enabled`
is on and the stored role reaches `live_sql_approval_role`, so raising the setting turns
off every switch a lower role turned on, with no write; only an act of the higher role
turns one on again. A re-add that leaves the field out keeps the stored value and who set
it. A re-add or a rotate that moves the target (another host, port, TLS, login or replica
hosts) keeps the switch only for a caller who holds `live_sql_approval_role`, and
otherwise stores 0, as the move sends the spec back to approval. The audit row of an add
or a rotate records the switch as the change left it (`ad_hoc_sql`), whether the call sent
it or not. The call reads the statement's text once, off the event loop, and the leg
carries what the text rules passed (`Leg.lexed`). An ad hoc leg (`kind` `sql`) runs
`run_sql_leg`: the target's `EXPLAIN QUERY TREE` of a query as its `guard` statement,
judged by `server/live/domain/guard.py`, then a `SELECT` or `WITH` query's estimate
against the live source's `estimate_max_rows`, then the statement, killed at the leg's
deadline as an operation's is. With `estimate_only`, a query answers its estimate once its
plan passed, and a `DESCRIBE`, `SHOW` or `EXPLAIN ESTIMATE` form, which has none, answers
before anything is sent. The text rules read a bare word in ASCII only, as ClickHouse
does, and refuse any other character outside a string, quoted name, heredoc or comment:
ClickHouse skips a Unicode space between tokens, which the rules would otherwise read as
punctuation and so miss the `(SELECT` or `name (` it splits. The plan prints a quoted name
raw, so the text rules refuse a name that holds a line break or an escape, and the plan
reader refuses (`unparsed`) a line that is neither a node nor a section header ClickHouse
prints, and a second line at the root's indent. ClickHouse runs a scalar subquery, an
`EXISTS`, an `ANY` or `ALL` comparison and an `EXPLAIN` in brackets while it plans
`EXPLAIN QUERY TREE`. The text rules therefore refuse every `EXPLAIN` in brackets, and
every subquery but one right after the `FROM` or a `JOIN` of a query, the whole set of an
`IN`, a set operation's operand or a common table expression's body in the `WITH` list
that opens a query: a subquery there reads no table before the plan is judged. ClickHouse
reads each of those keywords as a name after `AS`, in a dotted name and where a value
starts (`SELECT from, (SELECT …)`, `in((SELECT …))`,
`substring(1 + select FROM (SELECT …))`), and parses no call `name (SELECT …`, so the
rules take a subquery only right after the keyword, and a `FROM` or `JOIN` only at the
statement's top or in a query's brackets: never after a comma, whose `FROM` list may open
at such a name, and never filling brackets of its own unless it is a set operation's first
operand. The table function rule errs the other way: a word after `AS` may start a `FROM`
list and ends none, and each `FROM` of a query starts one, so a name spelled `FROM` never
hides the query's own (`SELECT DISTINCT as FROM numbers(1)` reads a column named `as`). A
`PARALLEL WITH` joins a second statement and is refused as one. `guard.PlanReader` judges
the plan line by line as it arrives and keeps only the open path from the root, with each
open query's reads that need a filter and the filters on their columns, so a table read is
held to its filter when its query ends; the first refusal stops the read. The plan's text
counts against the process's live results (`broker.reserve_result_bytes`) as rows do, more
than the reader holds. A failed leg counts the statements it sent before the one that
failed (`LegFailure.sent_before`), an estimate's included. The broker caches no ad hoc
leg.

A namespace admin adds a ClickHouse target with `live.source.add`
([guide](../guides/live-clickhouse-registration.md)). The add runs its engine's checklist
on what it would store before it takes the claim, so a slow target never holds the claim,
and stores nothing when a check fails:

1. **Host.** `registrations.vet(org, host)` is the one vetting of a registration host,
   for each replica host too and for every later connection (`registrations.pin`). A host
   must resolve to public addresses, or, when the operator lists it in
   `live_private_hosts`, to private or loopback ones; a link-local, multicast,
   unspecified or instance-metadata address is refused for every host. The refusal names
   the host, never the address. It asks the outbound host check with the source's org,
   which lists the hosts of the org's sources whose spec is approved too
   ([approved live hosts](security.md#approved-live-hosts)).
2. **TLS.** Plain HTTP only to a loopback address.
3. **Login.** One statement on a client pinned to the vetted address, sending no
   `readonly` setting, since a user held at `readonly = 1` refuses a statement that sets
   it. The driver's exception type and ClickHouse's code pick one of three fixed
   sentences; the driver's text, which can name the login and the address, is never
   logged or answered.
4. **Read only** (items 4 to 10, `server/live/app/checklist.py`), on the login's
   connection: `readonly` and `allow_ddl`, the pinned limits, the grants, the
   quota, the settings every statement sends, and a read of each object. A setting is
   judged by the server, never by the client library: each trial carries a value Loom
   computes in its text (`SELECT 1 SETTINGS readonly = 0`, a limit raised tenfold,
   `'break'`), and counts as refused only for the codes 164 (`READONLY`) and 452
   (`SETTING_CONSTRAINT_VIOLATION`); the settings item reads `system.settings.readonly`
   and runs one statement sending them all. `system.processes` must be unreadable or
   filtered by a row policy, which the plan of a count over it shows: a count of other
   users' rows is 0 whenever nobody else runs a statement. The objects are read at most
   `limits.max_in_flight` at once, and their description is stored in `objects_json`,
   bounded at 2 MiB, with a row count only for an attested object.
5. **Live profile** (item 11), when `ch_profile_live` names an operator's settings
   profile: `enabledProfiles()` of the login, which counts inherited profiles, holds it.
   The profile carries the operator's workload, priority or thread settings for live
   reads, which run on the registration's own host, never on Loom's serving compute.

Every statement on a target is read raw (`server/live/store/remote_clickhouse.py`) and
parsed on the event loop: the driver's own query path parses in the loop's default
executor, whose threads Loom's own ClickHouse reads need.

The password is sealed (`live_sources.credential`) and opened only to connect. A re-add
merges first: each field the caller left out keeps its stored value. One without the
credential may change what the source reads, never where or as whom it connects
(`checklist.target`), so a stored credential never reaches a host it was not sent for. A
rotate checks the new credential on the stored target first, so a failed rotate keeps the
working one. A re-add or rotate that moves the target drops the stored golden check, which
never ran there, and the registration reads `pending` until its spec is approved on the
new target. `live.source.add`, `.rotate` and `.remove` are kept off MCP: the first two
carry a credential, and a person removes a source.

### Specs and approval

A registration's named operations are its spec (`server/live/domain/spec.py`).
`live.source.set_spec` parses it with its engine adapter's `parse_spec`: the shape, then
what no shape states (one body, one `SELECT` or `WITH` statement with no `SETTINGS` or
`FORMAT` clause, each placeholder a declared parameter of a type it binds and `Nullable`
for an optional one, bounds within the registration's limits, golden parameters that
bind), each refusal a field path, the operation's id and a fixed rule, never a value. The
card text goes through the catalog card lint. The canonical form, card texts by table and
operations by id, is what the digest (`digests.spec_digest`), the stored rows and the diff
an admin reads all take. A pending spec is one header row (`operation = ''`, the card
texts and the operation ids) and one row per operation, each holding its canonical
definition; `registrations.write_next` stamps them with the version of the registration
row written beside them, so a spec row always replaces the one its key held. A header of
another format reads as no spec and no card texts. The approved spec sent again keeps its
rows active and withdraws another pending spec; it is the pending one itself only where
its golden item does not stand, after a move to another target.

`live.source.approve` takes the digest, never the text. It reads the pending rows back,
refuses them unless they still give the digest, parses them again against the
registration's limits as they are now, and runs the golden check (item 12,
`checklist.check_spec`) before it takes the namespace's claim. The check first vets the
host and every replica host as item 1 does (a refusal fails item 1); then each operation's
statement, bound to its golden parameters, runs as `SELECT * FROM (<statement>) LIMIT 0` on
one connection to the pinned host, `limits.max_in_flight` at once, each statement bounded at
10 s and the check at 60 s (`APPROVE_CHECK_S`, below the op's 90 s client timeout), with
the `log_comment` `{"loom_check": 12, "op": "<id>"}`. The header it answers must equal the
declared columns. A failure names the operation and a fixed class, `columns_mismatch` with
the first column that differs or the class of the target's error code
(`outcomes.upstream_class`), never the target's text. A connection the check cannot make
fails the item of its cause instead: the host (1) for a refused pin, the login (3) for a
stored credential that cannot be opened or a failed login. A pass activates the spec's
rows, retires the prior active spec's, clears `pending_spec`, raises `generation`,
merges the golden item into the stored items and lists the source's hosts for the org's
live calls, so the outbound host check admits them without `outbound_hosts_allowlist`
([approved live hosts](security.md#approved-live-hosts)); `live.source.set_spec` answers
those it would add in `hosts_added`. It keeps `checked_at` and `check_ok_at`: approval
stores no item but the golden one, so it never extends serving past the check age.
`live.source.approve` is kept off MCP, since a person approves a spec. `live.source.list`
reads the listed registrations' active operations in one statement, each row counted only
under the digest its key asked for, and shows a caller the operations whose `audience`
admits it; the answer to an add, rotate, check or approval, which only a namespace admin
reads, lists every one.

### Checks and their age

The `live_registration_check` worker passes every 60 s and runs the checklist again, every
item before the golden one, on the registrations whose `checked_at` is
`live_registration_recheck_s` old, the longest unchecked first (`sources.recheck`;
`live.source.check` runs it for one registration at once). The golden item keeps what
approval found. A run is bounded at 40 s as a whole, starts only while the pass has 60 s
left before its 240 s deadline, and holds a per-registration claim
(`live.check/<org>/<namespace>/<name>`) sized from that bound, so a slow target ends its
own run, never the pass. The write reads the head again under the namespace's claim and
drops the verdict when the credential, the target or the objects changed meanwhile. A
failing run writes `refused` and keeps `check_ok_at` and `objects_json` from the last
passing one; a run cut at its bound writes only `checked_at`, which moves the registration
behind the others due. A worker run that turns a registration refused writes a
`live.source.notice` audit row, and each worker run that reads it refused, when its
namespace names a reminder inbox, sends a `live.source.refused` inbox event, stored once
per registration and UTC day, so a notice a failed read or delivery lost goes out on a
later run. Under `enforce`, a process that has not read the approved live hosts yet runs
no re-check: item 1 would refuse a host only they list, and the refused state would stand
until the next run, so the pass checks nothing and `live.source.check` answers
`BACKEND_UNAVAILABLE` with a 30 s wait
([approved live hosts](security.md#approved-live-hosts)).

`registrations.serving_state` is the one rule for whether a registration serves, read by
the broker's classify step and by `live.source.list` (`serving`, `check_expires_at`): a
pending or refused registration reads its check state; a ready one serves until
`check_ok_at` plus `live_registration_check_max_age_s`, and reads `stale` past it or with
no passing check. Native sources have no checklist and are not aged.

### Cards

`server/live/app/cards.py` builds a registration's [schema cards](../features/live-queries.md#schema-cards)
and serves its catalogue card. A schema card is a knowledge document at
`live-card:<source>:<db.table>`, built by `server/live/domain/cards.py` from the stored
`objects_json`, the approved spec's card texts and the value index, and written through
`knowledge.upsert`'s handler as `worker:live-schema-cards`, class `derived`, with the
review route `internal:live-schema-cards`. The knowledge plane refuses every other writer
at that prefix (`require_live_card_writer`, 422 `LIVE_CARD_LOCKED`) on each route that
writes, moves, restores or removes a document, so a card's text changes only through the
target's comments or an approved spec. The document metadata `source_revision` holds the
SHA-256 of the card's text, so a card that did not change is told apart without reading
it.

A cards run starts right after an add, a rotate and an approval, and after a re-check
whose run stored another `objects_json`, once the namespace's claim is released. It runs
in a task with an empty context (`detached_task`), so it carries no caller's token and no
worker pass: the check worker's pass only schedules it, and a pass that stops never cuts
it. At most two runs go at once in a process. A run takes steps, each under the
registration's own claim (`live.cards/<org>/<namespace>/<name>`, 60 s of work): a step
reads the head again, leaves a removed or refused registration as it is, and writes or
retires at most 8 cards whose digest differs from the stored one. The values are read
once per run, before the first step's writes; a run takes at most 33 steps, ends at a step
that only met cards a legal hold keeps, and refreshes the namespace's catalogue index at
its end. Another process holding the claim is tried three times, 10 s apart. The value
reads go to the registration's pinned host as its user, at most `limits.max_in_flight` at
once and 20 s for all of them, each a `SELECT DISTINCT` over the first 100,000 rows with
a 10 s `max_execution_time`, the `log_comment` `{"loom_check": "values"}` and the
`query_id` `loom_check_<hex>_values`; an Enum column's values come from its type.

An applied `live.source.remove` takes the registration's cards claim (waiting 20 s for a
step, then 503 `OVERLOADED`), retires every card under the source's prefix, four at a
time, then writes the tombstone under the namespace's claim, which a retirement never
holds. A card a legal hold keeps stays and is counted in `cards_kept`; a failed retirement
fails the remove before the tombstone, so it may be sent again. The op's client timeout
is 180 s.

`LiveCards` is the catalogue's provider of live sources (`catalog.register_provider`): a
card of type `registration` per live registration, read in three statements whatever
their number (the registrations, then their specs' operations and headers together, kept
5 s), with the operations each reader's role and subject admit, and an index line of each
registration and operation. An operation's line names it, its title, the first sentence
of its description, its parameters and its tags, and holds no probe state, so a probe
never embeds a line again; its search hit takes the probe state from the card.

## Metrics

`loom.live.legs` {`kind`, `state`, `reason`}, `loom.live.leg_duration` (s) {`kind`,
`state`}, `loom.live.breaker_transitions` {`kind`, `state`} and `loom.live.cache`
{`outcome`: `hit`, `miss`, `shared`, `left`, `stored`}; `reason` is a coverage or
refusal reason, empty for none and `other` for anything else, so every attribute is a
closed set ([telemetry](../features/observability/telemetry.md#live-legs)). The alerts
`LoomLiveLegFailing`, `LoomLiveCeilingHits` and `LoomLiveBreakerOpen` read them
([alerts](../operations/alerts.md#loomlivelegfailing)). `loom.live.cancel_total`
{`confirmed`} counts the ClickHouse statements stopped at their deadline, by whether the
target proved each stopped. `kind` is the registration's
engine, but a `verify` leg's is its source's kind, in the leg metrics and its breaker's
transitions alike. `loom.live.verifies` {`kind`, `outcome`} counts
[fresh reads](#fresh-reads): `outcome` is the item's state or the reason none was read.
They count only the legs and reads outside [private work](#private-work), so a connected
source's search is in none of them, and its `live.leg` rows hold no outcome. The check
pass counts `loom.live.check_failures` {`reason`} and `loom.live.owner_notices` {`kind`},
and sets the gauge `loom.live.registrations_unsafe` on the workers-lease holder, which
`LoomRemoteRegistrationUnsafe` reads
([alerts](../operations/alerts.md#loomremoteregistrationunsafe)); a process that loses the
lease sets it to 0, since a gauge keeps exporting its last value.
`loom.live.handle_refusals` {`reason`: `org_bytes`, `fleet`} counts the cut calls whose
rows were not stored as a handle.

## Rolling upgrades

The broker adds no table: its rows are audit rows of new event types, which a build
before it never reads. The registration tables are written only once every live replica
runs their migration (`registrations.require_fleet`), so a build before them, whose
namespace erasure does not know them, never meets a row; `live.source.list` serves before
that, reading an empty table. `live.source.set_spec` and `.approve` write
`loom.live_specs` under the same gate; a build before them serves neither op and lists no
operations. After a rollback, a namespace erasure the earlier build runs
leaves the namespace's registrations: request it again once this build serves alone
([rolling upgrades](rolling-upgrades.md#the-rules)). The `knowledge_live_search_*` limits
lost their old upper bounds; raise one past an old bound only after every replica runs
this build, since an older replica refuses the value. A `search.query` request's
`live_deadline_ms` is named in `ignored_args` by a build that does not know it
([rolling upgrades](rolling-upgrades.md)).
The cache, the shared calls and the per-registration limit live in each process and
start empty, so builds side by side share none of them; the upstream budget is the
deployment's, and every build that draws on it shares it. A leg's `retry_after_s` is
optional; a build that does not know it leaves it out. The check pass and the age rule run
on this build only, and an earlier build serves no ClickHouse leg; a `live.source.refused`
inbox event is written only once every live replica can erase task events, and an earlier
reader shows it by its type. A fresh read adds no table or column: a kind a build registers
no reader for reads `no_binding` there, its audit row's `locators` is one more subject
field, and its sync request is the one a delivery writes, less the delivery time.
A call that sends `estimate_only` is refused with 422 by an earlier build, whose calls take
no unknown key, so an estimate alone is never answered as a full read. An earlier build
runs a ClickHouse statement with no estimate, no kill at its deadline and no refusal of a
range that leaves out its start, and answers a too-wide range's `rewrite` with `param`,
`schema` and `value` where this build sends `text` and `params`. A leg's `estimate` is one
more audit subject field. Ad hoc SQL adds no column: an earlier build refuses a call with
`source` and `sql` with 422, names `live.source.add`'s `ad_hoc_sql` in `ignored_args` and
keeps the stored switch on its re-add, so turn a source's switch on once every replica
runs this build.

`loom.live_handles` is written only once every replica runs its migration
(`machines.fleet_at_cached`), so until then a cut call answers its preview and `cut`
with no `next`, and an earlier build's namespace or user erasure, which does not know
the table, meets no row during a roll forward. A build before the request fields serves a
request's `handle_ttl_s` as an unknown field, named in `ignored_args`, and refuses a page
read for the `calls` it does not send; a call's `max_rows` or `format` it refuses as an
unknown key. After a rollback the pages this build stored stay until their TTL drops
them, within 75 minutes of `live_handle_ttl_s` and the 900 s margin passing, and an
erasure the earlier build completes meanwhile leaves them: request it again once this
build serves alone ([rolling upgrades](rolling-upgrades.md#the-rules), rule 591, and the
[rollback note](../operations/upgrades.md#rollback)).
