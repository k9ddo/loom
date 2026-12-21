# Live queries

`live.query` runs the approved operations of a namespace's live sources and answers their
current rows. A namespace admin registers a live source and approves its spec
([register another ClickHouse](../guides/live-clickhouse-registration.md)); a reader of the
namespace then calls the spec's operations by name, with typed parameters. One request
holds up to 16 calls. They run in parallel, through the [live broker](../architecture/live-broker.md),
and answer in request order, each with its own `status`. Where an admin turned it on, a
call may send one SQL statement instead ([ad hoc SQL](#ad-hoc-sql)). The op is
experimental.

## Call an operation

Each call names one operation as `<namespace>/<live source>/<operation>`, the `address`
that `live.source.list` shows, with `params` matching its declared parameters:

```bash
loom call live.query --data '{
  "calls": [
    {"op": "analytics/events/errors_by_service",
     "params": {"start": "now-1h", "end": "now", "service": "checkout"}},
    {"op": "analytics/events/errors_by_service",
     "params": {"start": "now-1d", "end": "now"}, "fields": ["n"]}
  ]
}'
```

A call can also send:

- `id`, a label echoed on its answer (`c<position>` when unset);
- `fields`, the columns to return in this order (every declared column when unset);
- `estimate_only`, to answer only the call's [estimate](#estimates-and-ceilings) and
  read no rows;
- `max_rows`, the most rows to return. Loom reads one row more to tell whether more
  exist; a call stopped there answers `truncated`, `rows_total_at_least` and a `cut` with
  `reason: limit`. Unset, every row up to `live_result_max_bytes` is read;
- `format`, how the rows are written: `objects` (the default), `table` or `csv`
  ([formats](#formats)).

With `calls`, the request can send `deadline_ms`, the longest it waits for them,
`max_age_s`, the oldest cached result a call may be answered from (0 reads the source),
and `handle_ttl_s`, how long a result it stores stays readable
([reply budget and handles](#reply-budget-and-handles)).

Parameters keep their JSON types: the string `"10"` is not an int, and is refused. A time
is `now`, `now-1h` or `now+2d` (units `s`, `m`, `h`, `d`, `w`), or an ISO 8601 time with
`Z` or an offset. Values are sent to the source as bound query parameters, never in the
statement's text, so a value that looks like SQL matches only itself.

## Find an operation

Each live source has a [catalogue](knowledge.md) card, and each of its approved
operations has an index line of its own, so `search.query` (`loom_search`) finds an
operation by what it does. An operation's hit has `type: "operation"`, its address as
`name`, its `kind`, the first sentence of its description, the source's `state`, and
`probe_state`, what its last golden-parameter probe found (`ok`, `failing` or `unknown`).
Its `next` is a `live.query` call with the spec's golden parameters, which can be sent
unchanged:

```json
{
  "op": "live.query",
  "arguments": {
    "calls": [
      { "op": "analytics/events/errors_by_service", "params": { "start": "now-1h", "end": "now" } }
    ]
  }
}
```

`knowledge.get` of `catalog://<namespace>/<live source>` reads the source's card: its
operations with their parameters and last probe, an example call of each, the addresses of
its tables' schema cards, and whether it runs ad hoc SQL. A reader sees only the
operations whose audience admits them, in hits and on the card. The index lines hold no
probe state, so a probe that changes state embeds nothing again.

## Schema cards

Each table a live source may read has a schema card: a knowledge document at
`live-card:<live source>:<db>.<table>` in the source's namespace, which `knowledge.get`
reads and `knowledge.search` finds like any document, so a column's name finds its
table's card. A card holds:

- the table's description: the approved spec's card text for it, else the first sentence
  of the table's comment, else "No description.";
- its sort and partition keys, and how many of its columns carry a comment
  (`Columns with a comment: 7 of 9.`);
- for a table an admin attested, the band of its row count, never the count itself;
- every column with its type and comment, a column's card text replacing its comment;
- for an attested table, the values of the columns an admin chose: an Enum column's from
  its type, any other column's from the first rows of the table, so that list is a sample
  and a value missing from it may still exist. A column with more distinct values than
  `live_value_index_max_values`, a value longer than 256 characters, or a read that did not
  finish in 20 s, leaves the column out of the list with the reason.

The cards are written as `worker:live-schema-cards`, with the class `derived`, right after
an add, a rotate and an approval, and after a re-check that found the tables described
differently. A card changes only through the table's comments or the source's approved
spec: any other writer's `knowledge.upsert`, `knowledge.add`, `knowledge.bulk_add`,
`knowledge.ingest`, `knowledge.update_metadata`, `knowledge.delete`, `knowledge.bulk_delete`,
`knowledge.move`, `knowledge.restore` or `knowledge.dedup_resolve` at a card's address answers
422 `LIVE_CARD_LOCKED`. An applied `live.source.remove` retires every card of the source; one
a legal hold keeps stays, and `cards_kept` counts it.

A call the source refuses for a name it no longer knows answers a `rewrite` with
`class: "unknown_identifier"`; when a table held that name at the last check, the rewrite's
`card` names the table's schema card. The schema excerpt of a refused ad hoc statement
names each table's card too.

## Answers

An answered call reads `status: ok` with:

- `columns`, the (name, type) of each column, and `rows`, in the call's format;
- `row_count`, the rows the reply carries, and `rows_total` when every row was read, or
  `rows_total_at_least` when reading stopped at a bound;
- `truncated` when the reply carries fewer rows than the operation answered, with a
  `cut` that says why and, when the rest is stored, a `handle` and `cut.next`;
- `as_of`, when the source read the rows, and `operation_digest`, the digest of the
  operation and its bound parameters;
- `complete_through` and `provisional`, for an operation that declares an ingestion lag
  ([provisional windows](#provisional-windows));
- `estimate`, what the call would read ([estimates](#estimates-and-ceilings));
- `hint`, a sentence for a call over a time window that read no rows;
- `receipt`, which identifies the full result ([receipts](#receipts));
- `stats`: `elapsed_ms`, `upstream_calls` (the estimate counts as one), and
  `cancel_confirmed` for a call cut at its deadline ([deadlines](#deadlines-and-cancel)).
  `rows_read` and `bytes_read` stay null for a ClickHouse source; its own
  `system.query_log` holds them under the call's query id.

Rows come as JSON values by column type: a `Decimal` as its exact text, a 64-bit or wider
integer as a number within ±(2^53 − 1) and as its decimal text past that, a float as a
number (`null` for one that is not finite), a `DateTime` or `DateTime64` as UTC ISO 8601
with `Z`, and arrays, tuples and maps by their element types.

A call that does not answer `ok` says why in `reason`, a fixed word, and how to fix it in
`rewrite`, whose `text` is one sentence for a person and whose other keys are for an agent.
No answer holds the source's own error text, host or user. The request's `request_id` is
in every answer.

| `status`       | `reason`                  | `rewrite`                                                                                                | What to do                                                                                                                                                                                                                                                   |
| -------------- | ------------------------- | -------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `not_found`    | `unknown_operation`       | `operations`: up to five close matches the caller can call, each with its parameters and an example call | Use one of the matches, or check the address.                                                                                                                                                                                                                |
| `refused`      | `param_invalid`           | `param`, `schema`, `value`                                                                               | Send the parameter as its schema says. `param` is `fields` for a column the operation does not answer.                                                                                                                                                       |
| `refused`      | `sql_disabled`            | `rule` (null), `operations`, `excerpt`                                                                   | Use one of the operations: ad hoc SQL is off for this source.                                                                                                                                                                                                |
| `refused`      | `sql_refused`             | `rule`, `operations`, `excerpt`                                                                          | Fix the statement as `text` says, or use one of the operations ([ad hoc SQL](#ad-hoc-sql)).                                                                                                                                                                  |
| `refused`      | `required_filter_missing` | `text`, `params`: the two ends of the time range                                                         | Send both ends, no further apart than the operation's widest range ([time ranges](#time-ranges)).                                                                                                                                                            |
| `refused`      | `estimate_over_budget`    | `text`, `params`: the parameters that narrow the call                                                    | Narrow `params` and call again: the estimate is over the operation's ceiling, and the statement did not run ([estimates](#estimates-and-ceilings)).                                                                                                          |
| `unavailable`  | `upstream_error`          | `class`, `identifier`                                                                                    | `class` is `unknown_identifier`, `access_denied`, `timeout`, `limit`, `columns_mismatch` (the source's columns no longer match the approved spec) or `other`; `identifier` names the column, parameter or table at fault when it is one the source declares. |
| `unavailable`  | `breaker_open`            |                                                                                                          | Retry after `retry_after_s`: the source failed repeatedly.                                                                                                                                                                                                   |
| `unavailable`  | `registration_refused`    |                                                                                                          | A namespace admin fixes the source's checks or approves its spec.                                                                                                                                                                                            |
| `unavailable`  | `reach_unverified`        |                                                                                                          | Retry: Loom could not check your access.                                                                                                                                                                                                                     |
| `unavailable`  |                           |                                                                                                          | Retry: the store that counts the source's calls did not answer, so nothing was sent.                                                                                                                                                                         |
| `rate_limited` |                           |                                                                                                          | Retry after `retry_after_s`.                                                                                                                                                                                                                                 |
| `cut_off`      | `deadline` or `bytes`     |                                                                                                          | Ask for a longer `deadline_ms`, fewer `fields` or a narrower call. A call cut at `bytes` keeps the rows read.                                                                                                                                                |
| `skipped`      | `budget`                  |                                                                                                          | Retry, or send fewer calls at once: the call waited until its deadline for a slot among the calls in flight, or the server held as many live rows as it may ([limits](#limits)).                                                                             |
| `refused`      | `reply_budget_too_small`  | `min_reply_chars`, `bound_by`                                                                            | The call's first row does not fit the reply. Ask for fewer `fields`, or a larger `reply_chars` when `bound_by` is `call`.                                                                                                                                    |
| `not_found`    | `handle_not_found`        |                                                                                                          | Run the call that made the handle again: the handle is unknown, or another caller's.                                                                                                                                                                         |

An address in a namespace you cannot read answers exactly as one that names nothing:
`not_found`, with close matches drawn only from the namespaces you read. Close matches are
listed for the first four distinct addresses of a request. Past 512 operations you can
call, they come from the sources whose address is nearest the one sent. A call whose close
matches cannot be read answers its sentence alone.

## Estimates and ceilings

Before a `query` or `search` operation's statement runs, the source estimates it with
`EXPLAIN ESTIMATE`, under the same parameters and settings. An estimate over the call's
ceiling, the lower of the operation's `estimate_max_rows` and the live source's, refuses
the call as `estimate_over_budget`, and the statement never runs. A `get` or `status`
operation reads by key and is not estimated.

The answer's `estimate` holds `rows`, `marks` and `parts`, the `ceiling`, `estimable` and
`counts_withheld`. The source counts rows before any row policy filters them, so the
counts are null, and `counts_withheld` true, unless every table the estimate lists, and a
view operation's view, is attested to have no row policy (`attested_objects`,
[registration](../guides/live-clickhouse-registration.md)). A ceiling still applies to
withheld counts. A source that keeps no marks (a table outside the MergeTree family)
answers no estimate: `estimable` is false and the statement runs.

A call with `estimate_only` answers its estimate and no rows, and is never answered from
the cache. For a `get` or `status` operation it sends nothing to the source.

## Time ranges

An operation's time range is a pair of `datetime` parameters. A call reads at most the
narrower of the pair's `max_range_s` and the live source's: a call that leaves out the
start, or spans more, is refused as `required_filter_missing` before anything is sent.
An end left out reads up to now.

## Provisional windows

An operation that declares `ingestion_lag_s` answers `complete_through`, the read's
`as_of` less the lag: every row up to it has arrived at the source. A window that ends
after it reads `provisional: true`, and the same call later may answer more rows.

## Deadlines and cancel

A ClickHouse call's statement runs at most the live source's `limits.max_execution_s`,
and stops up to 2 s before the request's deadline, leaving time to cancel it. The source
gets that time, in whole seconds, as the statement's `max_execution_time`. A statement
still running at its deadline is killed by its query id, on the host it ran on and then
on the source's replicas, and the call answers `cut_off: deadline`.
`stats.cancel_confirmed` is true when the source's answer to the kill, or its own time
limit, proved that the statement stopped. From ClickHouse 26.10 a user may kill its own
statements; an earlier server needs the grant on `system.processes` that the
[registration guide](../guides/live-clickhouse-registration.md#prepare-the-user-on-the-target)
names.

## Ad hoc SQL

Where ad hoc SQL is on, a call may send one statement in place of an operation: `source`
names the live source as `<namespace>/<live source>`, and `sql` holds the statement.

```bash
loom call live.query --data '{
  "calls": [
    {"source": "analytics/events",
     "sql": "SELECT service, count() AS n FROM analytics.events WHERE day = today() GROUP BY service"}
  ]
}'
```

A statement runs only while two switches are on: the deployment's `live_sql_enabled`, off
by default, and the live source's own `ad_hoc_sql`, which a namespace admin turns on
([owner guide](../guides/live-clickhouse-registration.md#ad-hoc-sql)). The source's switch
holds the role of the admin who turned it on. With `live_sql_approval_role` set to
`org_admin`, only an org admin may turn it on, and a switch a namespace admin turned on
stops serving. While either switch is off, a call reads `refused: sql_disabled`. An ad hoc
call takes no `params` and no `fields`.

The guard reads the statement's text first. Strings, quoted names, heredocs and comments
are read as ClickHouse reads them, so a `;` or a keyword inside one is not the
statement's own. A quoted name may hold no backslash and no line break, and a `$` outside
a string, quoted name or comment must open a heredoc. Outside them the text is ASCII: a
letter or a space outside ASCII, such as a no-break space, is refused as `syntax`. The text must be one statement, with
no second one after a `;` or a `PARALLEL WITH` (one trailing `;` is allowed), that starts
with one of these forms:

- `SELECT`, or `WITH` followed by a query;
- `DESCRIBE [TABLE] <table>`, `SHOW COLUMNS FROM <table>` or
  `SHOW CREATE [TABLE|VIEW] <table>`, naming one of the source's tables. ClickHouse reads
  `SHOW CREATE user`, `quota`, `roles` and the like as an access entity's definition, so a
  table spelled as one takes `SHOW CREATE TABLE`;
- `SHOW TABLES [FROM <db>]` or `SHOW DATABASES`;
- `EXPLAIN ESTIMATE` of a query.

The text may hold no `SETTINGS` clause, no `FORMAT` clause at its end and no
`{name:Type}` parameter. It may not read a table function, and it may not call a function
that reaches a table, a dictionary, a setting or a file by name, such as `dictGet`,
`joinGet`, `getSetting` or `getSettingOrDefault`. A subquery may stand only right after
the `FROM` or a `JOIN` of a query as a table, as the whole set of an `IN`, as a set
operation's operand, or as a common table expression's body in the `WITH` list
(`WITH name AS (…)`); in brackets of its own there, only as a set operation's first
operand. The source runs any other subquery while it plans the statement, so one would
read a table before Loom has read the plan: a scalar subquery, including one beside other
values in an `IN` set (`IN ((SELECT …), 0)`) or in `WITH FILL` or `INTERPOLATE`, an
`EXISTS`, and a comparison with `ANY` or `ALL`. ClickHouse reads a keyword as a name after
`AS`, in a dotted name and where a value starts, so `SELECT 1 AS from, (SELECT …)` holds a
scalar, `in((SELECT …))` calls a function and `substring(1 + select FROM (SELECT …))`
reads a column named `select`: a subquery after a comma of a `FROM` list (write
`CROSS JOIN (SELECT …)` instead), one filling brackets of its own (`IN ((SELECT …))`) and
one after a `FROM` in a call's brackets are refused too. An `EXPLAIN` in brackets (`(EXPLAIN …)`) is refused wherever it stands:
the source runs it while it plans, as a table too. A statement that breaks one of these
rules sends nothing.

A query then goes to the source as `EXPLAIN QUERY TREE`, its `guard` statement, and Loom
reads the plan as it arrives, stopping at the first line that breaks a rule:

- every table the plan reads must be one of the source's `objects`; a query with no
  `FROM` reads `system.one`, which is allowed;
- a table with a required filter must be filtered on its column in the `WHERE`,
  `PREWHERE` or join condition of the query that reads it. A filter on an outer query over
  a subquery does not count, and one inside a common table expression counts for the
  table it reads;
- `EXPLAIN ESTIMATE` is answered only over tables in `attested_objects`.

A `SELECT` or `WITH` query is then estimated as an operation's statement is
([estimates](#estimates-and-ceilings)), against the live source's `estimate_max_rows`, and
runs only after that, as its `run` statement, killed at its deadline as an operation's
is. A `DESCRIBE` or `SHOW` form has no plan and runs as written. A call with
`estimate_only` answers a query's estimate once its plan passed; a `DESCRIBE`, `SHOW` or
`EXPLAIN ESTIMATE` form has no estimate, so it answers `estimable: false` and sends
nothing.

The guard is defence in depth. The database user stays the boundary: its grants decide
what a statement may read, and its pinned limits what it may cost.

An answered ad hoc call reads as an operation's does, with `generated: true`, `op` holding
the source's address, and `statement_digest`, the digest of the statement with its
whitespace collapsed, in place of `operation_digest`. A column name the result repeats
takes a `_<n>` suffix no other column has, so `SELECT n, n` answers `n` and `n_2`. Loom
never logs or stores the statement's text.

A refused statement reads `refused: sql_refused`, and its `rewrite` holds:

- `rule`, the rule it broke, and `text`, a sentence that says how to fix it;
- `operations`, up to three of the source's operations you can call, those that read the
  tables the statement names first, each with an example call that runs as it is sent;
- `excerpt`, the schema of up to two tables, those the statement names first: the first
  sentence of the table's comment and up to 40 columns with their types and comments.

The rewrite holds at most 4,000 characters: the excerpt lists fewer columns first, then
leaves out its second table.

| `rule`                | The statement                                                           |
| --------------------- | ----------------------------------------------------------------------- |
| `multiple_statements` | holds more than one statement.                                          |
| `leading_keyword`     | starts with a form the guard does not run.                              |
| `show_target`         | is a `DESCRIBE` or `SHOW` form that does not end with one table name.   |
| `settings_clause`     | holds the word `SETTINGS`; quote a column of that name.                 |
| `format_clause`       | holds a `FORMAT` clause.                                                |
| `parameter`           | holds a `{name:Type}` parameter.                                        |
| `syntax`              | could not be read; `text` names the character.                          |
| `table_function`      | reads a table function, a parameterized view among them.                |
| `by_name_lookup`      | calls a function that reaches a table, dictionary or setting by name.   |
| `subquery`            | holds a subquery the source runs while it plans the statement.          |
| `table_not_allowed`   | reads a table that is not one of the source's `objects`.                |
| `table_not_attested`  | asks `EXPLAIN ESTIMATE` over a table that is not in `attested_objects`. |
| `required_filter`     | reads a table without its required filter.                              |
| `unparsed`            | has a plan Loom could not read, or one the source could not plan.       |
| `too_complex`         | has a plan too large to check.                                          |
| `unknown_identifier`  | names a column, table or function the source does not know.             |
| `access_denied`       | reads what the source's database user may not read.                     |

## Reply budget and handles

The calls of a request share the reply budget, the `reply_chars` the request sends or
the transport's ceiling. Each call needs what its rows add to the reply, measured as they
were read. The budget left after the reply's other fields is shared in equal parts, and a
part a call does not need goes back to the others: a call within its share answers whole
beside a large one, which answers the rest. A call larger than its share answers the
whole rows that fit, a preview, never a row cut in two, with:

- `truncated` and `cut`: `reason` is `reply_budget`, or `transport_ceiling` when the
  transport's own ceiling (over MCP, `mcp_reply_max_chars`) is the bound, and
  `remaining` the rows left;
- `handle`: `id`, `expires_at`, the `bytes` stored and the rows it holds;
- `cut.next`, the call that reads the next page. Call it as given.

A call whose first row alone needs more than the budget leaves answers `refused` with
`reason: reply_budget_too_small`, and `rewrite` gives `min_reply_chars` and `bound_by`
(`call`, `connection` or `transport_ceiling`); its share goes to the other calls. A
request over HTTP with no `reply_chars` has no budget, and every call answers whole.

A page read sends `handle`, `offset` and `limit` (1000 rows by default, at most 10,000),
and may send `format`. It sends no `calls`, and none of `deadline_ms`, `max_age_s` and
`handle_ttl_s`, which apply to calls alone; a request with any of them is refused. It
reads Loom's copy, never the source, so following `next` until a page has none returns
the rows of the first call, in order. A page is fitted to the budget as a call is, and
one cut short names the next offset of the same handle. A page's rows count against the
live rows the server holds at once, as a call's do: at that bound a page answers the rows
that fit with `cut.reason: cap` and a `next`, or `skipped: budget` when none fit. When
`live_result_max_bytes` stopped the call's read, the call and its handle give
`rows_total_at_least`, and the last page stays `truncated` with no `cut`.

A handle stores every row its call read and lives `handle_ttl_s` seconds,
`live_handle_ttl_s` at most, a longer one named in `applied`. Only the caller that ran
the call reads it, while that caller can still read the namespace and call the
operation. An unknown handle and another caller's answer alike, `not_found` with
`reason: handle_not_found`. An expired handle answers 422 with `reason: handle_expired`
and `expired_at`; for the caller that made it, `next` is the call that makes the result
again. An organization holds at most `live_handle_max_bytes_per_org` bytes of unexpired
handles: past it, and while the fleet is still upgrading, a cut call answers its preview
and `cut` with no `next`.

## Formats

`format` writes the same rows three ways; `columns` names their columns in each:

- `objects`, one object per row, keyed by column;
- `table`, one array per row in the order of `columns`, without the columns whose value
  every row shares. Those are in `constants`, by name; put back at their places in
  `columns`, they rebuild each row. A table of one row has no `constants`;
- `csv`, one text: a header line of the column names, then one line per row. A string
  is written as is, `null` as an empty field, and any other value as its JSON. A field
  holding a comma, a quote or a line break is quoted, its quotes doubled.

A preview, a page and a handle are the same rows in any format, and `table` usually
needs fewer characters than `objects`, so more rows fit a reply.

## Receipts

`receipt` identifies a call's full result, however many of its rows the reply carries:
`op`, the operation address, `params`, the parameters as bound (relative times resolved),
`params_digest`, their digest, `rows`, the rows read, and `digest`. `digest` is the sha256
hex of the JSON array `[op, params_digest, columns, rows_sha256]`, where `columns` is the
list of `[name, type]` pairs and `rows_sha256` the sha256 hex of each row, as the JSON
array of its values in column order followed by a newline, in order. JSON here is
Python's `json.dumps` with its defaults: the separators `", "` and `": "`, and every
non-ASCII character escaped as `\uXXXX`. Anyone holding every row of an `objects` or
`table` reply and the pages of its handle, a table's constants put back, recomputes it,
so a chart or a citation that names the digest shows rows that were not altered. A
`csv` reply carries the same digest, but its rows cannot recompute it: csv writes `null`
and `""` alike, and a number as its text. To check a digest from a `csv` call, page its
handle as `objects`.

## What the source sees

Every statement Loom sends to a source carries, in the source's `system.query_log`:

- a query id, `loom_<request id>_<nonce>_<call position>_<attempt>_<part>`, where the
  nonce is 8 hex drawn for each attempt, so a retried or repeated request id never reuses
  a query id, and `part` is `estimate`, `run` or `kill`, or `guard` for an ad hoc
  statement's plan. A statement of Loom's own work reads `svc` as its request id, and a
  checklist statement reads `loom_check_<32 hex>_<part>`;
- a `log_comment`, `{"loom_request": "<request id>", "op": "<address>", "principal": "<tag>"}`,
  where an ad hoc statement's address is `<namespace>/<live source>/adhoc`;
- a `quota_key`, the same tag: a keyed hash of the caller's principal set, so a quota on
  the source can count callers apart without learning who they are;
- the parameter values, as the source's log keeps any statement's parameters.

## Limits

| Setting                         | Default | Bounds                                                                           |
| ------------------------------- | ------- | -------------------------------------------------------------------------------- |
| `live_query_max_calls`          | 16      | Calls in one request; more answers 422 with `reason` `limit_exceeded`.           |
| `live_query_deadline_s`         | 30      | The wait of a request that sends no `deadline_ms`.                               |
| `live_query_deadline_max_s`     | 120     | The longest wait; a longer `deadline_ms` is lowered and named in `applied`.      |
| `live_result_max_bytes`         | 64 MiB  | Row JSON one call reads; reading stops there with `cut_off: bytes`.              |
| `live_handle_ttl_s`             | 900     | The life of a handle; a longer `handle_ttl_s` is lowered and named in `applied`. |
| `live_handle_max_bytes_per_org` | 1 GiB   | Unexpired handle bytes of one organization; past it a cut call gets no `next`.   |
| `live_sql_enabled`              | off     | Whether any live source may run ad hoc SQL.                                      |
| `live_sql_approval_role`        | `admin` | Who may turn on a live source's ad hoc SQL: `admin` or `org_admin`.              |
| `live_value_index_max_values`   | 1000    | Distinct values of one chosen column a schema card lists; 0 lists none.          |

The Python and TypeScript SDKs wait 130 s for this op; a deadline above 125 s needs a
longer client timeout.

Each server process runs a share of `live_legs_in_flight_per_org` calls of one org at
once, and at most a live source's `limits.max_in_flight` calls on it. A call over either
waits for a slot until its deadline, then reads `skipped: budget`. Each process also holds
at most a 32nd of its memory share of live rows across its requests (at least 8 MiB, at
most 128 MiB), a row still being read included. A call that finds it full before its first
row reads `skipped: budget`, and one that finds it full later reads `cut_off: bytes` with
the rows it kept.

## Where to use it

- `live.query` ([reference](../reference/operations/live.md#livequery)): call approved
  live operations with `loom call live.query`, or over MCP through `loom_op`.
