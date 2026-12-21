# SQL surface

The SQL surface is a set of read-only ClickHouse views over a tenant's memories, memory
history, conversations, request ledger and runs. An org's own SQL client, BI tool or
warehouse job reads them with a ClickHouse user that `loom sql-access` makes. That user
reads the views its grant names and nothing else, and each view shows only the orgs and
namespaces the user was granted.

## Version and compatibility

Each view's name carries its version: `sql_v1_memories` is version 1. Column names, types
and meanings are a public contract:

- A `v1` view may gain columns. It never loses or renames a column, and a column never
  changes its type or meaning.
- A change that would break that rule ships as a `sql_v2_*` view beside `v1`. Both serve
  for at least one release, and the release notes name the `v1` view that is going.
- Select columns by name: `SELECT *` picks up added columns.

## Views

Every view is in Loom's database (`loom` unless `LOOM_CH_DATABASE` names another) and
carries the identity columns `org` and `namespace`. `sql_v1_memories`, `sql_v1_memory_history`,
`sql_v1_agent_events` and `sql_v1_runs` also carry `agent`, `user_id` and `session_id`;
`sql_v1_conversations` carries `agent` and `user_id`; `sql_v1_usage_daily` carries `agent`.
A join can match any part of the [identity tuple](../concepts/identities-and-namespaces.md)
that both sides carry.

### `sql_v1_memories`

One row per memory (identity and key): its current version. A deleted or erased memory is
absent, and so is a rejected one. Other statuses are listed with their `status`:
`memory.list` hides `duplicate`, `superseded` and `proposed` rows unless asked, so filter
on `status = 'active'` for what a default listing shows. A memory past its `expires_at` is
listed with its value until the expiry sweep acts on it, as `memory.list` lists it; add
`(expires_at IS NULL OR expires_at > now())` for what `memory.search` serves.

| Column                                                             | Meaning                                                                                            |
| ------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------- |
| `org`, `namespace`, `agent`, `user_id`, `session_id`, `run_id`     | who the memory belongs to and the run that wrote it (`-` for none)                                 |
| `memory_key`, `memory_id`, `memory_type`                           | the key, the memory's id (one version with `version`), its type (`fact`, `decision`, ...)          |
| `value`                                                            | the value as `memory.get` serves it, or NULL when withheld                                         |
| `value_withheld`                                                   | `''` when `value` is served, `sensitive` for a `high` row, `redacted` for a redacted version       |
| `content_sha256`                                                   | the SHA-256 of the value, NULL whenever `value` is: a short secret's hash can be guessed           |
| `version`, `status`, `confidence`, `pinned`, `tags`                | as on `memory.get`                                                                                 |
| `sensitivity`, `source_class`, `actor`                             | the label, the provenance class, the token subject that wrote it                                   |
| `created_at`, `updated_at`, `expires_at`, `valid_at`, `invalid_at` | when it was written and last changed, when it expires, when the fact became and stopped being true |

`value` is the row's JSON column for a value that is an object and its stored text for any
other. The column of a row stored with ClickHouse's date inference on holds a string that
reads as a date or a time as a `Date` or a `DateTime`, so the view renders such a string
in ClickHouse's spelling (`2024-1-1` as `2024-01-01`), where `memory.get` serves it as
written. Loom parses a value it stores with the inference off; a version written without a
new value keeps the column's rendering of the row it copies.

For a report that selects counts by agent and provenance, see
[Count active memories by agent and source](../use-cases/self-hosted-clickhouse.md#count-active-memories-by-agent-and-source).

### `sql_v1_memory_history`

One row per version of every memory, the version of a deletion included (`status =
'tombstoned'`, `tombstoned_at` set). A rejected version is absent. The columns are those of
`sql_v1_memories` without `expires_at`, `valid_at` and `invalid_at`, plus `tombstoned_at`.
`value` and `content_sha256` are NULL for a redacted version and for every version of a key
that was ever labelled `high`: the version before the sensitivity sweep labelled a row holds
the same value unlabelled.

### `sql_v1_conversations`

One row per stored conversation turn of each user: `org`, `namespace`, `agent`, `user_id`,
`thread_id`, `msg_id`, `role`, `content`, `tokens`, `run_id` and `ts` (the turn's latest
write). A turn deleted or compacted away (`tombstoned_at` set) is absent, and an erased one
is gone with its row. A turn carries no sensitivity label, so `content` is served as written,
as `conversation.get` serves a thread's turns; the cross-thread listings' check for text that
reads as `high` runs in Loom, not in SQL.

### `sql_v1_agent_events`

The request ledger: one row per op call or worker pass, `kind` `''` for a request.
`ts`, `org`, `namespace`, `agent`, `user_id`, `session_id`, `run_id`, `operation`, `kind`,
`request_id`, `trace_id`, `latency_ms`, `success`, `error_code`, `status_class`,
`memory_key`, `input_tokens`, `output_tokens`, `embedding_tokens`, `llm_calls`,
`upstream_cost_usd` (model spend in USD), `bytes_written`, `model`, `consumer`, `subject`
(the token subject that called) and `transport`. Request arguments are not in it. An erased
end user's rows read `user_id` `<erased>`.

It holds the 31 whole UTC days before today and today so far; each statement reads its own
`now()`. The window length and its alignment to UTC days are part of the `v1` contract.

### `sql_v1_usage_daily`

`sql_v1_agent_events` summed per UTC `day`, `org`, `namespace`, `agent`, `operation` and
`kind`, over the same window: `ops`, `errors`, `input_tokens`, `output_tokens`,
`embedding_tokens`, `llm_calls`, `upstream_cost_usd`, `bytes_written`, `latency_sum_ms` (with
`ops`, a mean across rows), and `latency_p50_ms` and `latency_p95_ms`, approximate and per
row: they do not combine across rows. Every `day` but today's is a whole day.

### `sql_v1_runs`

One row per [run](../features/runs.md) stored in a granted namespace, read from the run
ledger at query time:

| Column                                                         | Meaning                                                              |
| -------------------------------------------------------------- | -------------------------------------------------------------------- |
| `org`, `namespace`, `run_id`, `agent`, `user_id`, `session_id` | the run's identity, as stored                                        |
| `status`                                                       | `active`, `completed`, `failed` or `cancelled`                       |
| `started_at`, `completed_at`                                   | when the run began and ended; `completed_at` is NULL for an open run |
| `grade`, `graded_at`                                           | the grade (`''` when ungraded) and when it was set                   |
| `memories_reported`                                            | how many memory keys the run reported as used, never the keys        |

It has no goal, request, expected outcome, response or metadata of a run, no memory key,
and no grade reason or grade reference.

The view shows every run row. Three kinds of row are written by the server and are not
runs an agent began: [an MCP session's own run](../features/runs.md#mcp-sessions), whose
`run_id` is `mcp-` and 40 hex digits; a curator pass, whose `run_id` is `cur-` and 10
decimal digits; and a request for the curator's opinions, whose `run_id` is `curq-` and 10
decimal digits. A count of the runs each namespace's agents made, with how many passed,
leaves all three out:

```sql
SELECT namespace, count() AS runs, countIf(grade = 'pass') AS passed
FROM loom.sql_v1_runs
WHERE NOT match(run_id, '^mcp-[0-9a-f]{40}$') AND NOT match(run_id, '^curq?-[0-9]{10}$')
GROUP BY namespace
```

### What a read costs

A view runs the caller's filter on the rows it returns, so a filter on `ts`, `day`,
`thread_id`, `memory_key` or `run_id` narrows the answer, not what is read. Every read of
`sql_v1_memories`, `sql_v1_memory_history`, `sql_v1_conversations` and `sql_v1_runs` reads the
grant's whole scope: the history sorts every version in it, the conversations view groups
every turn in it, content included, and the runs view reads the run rows of the granted
namespaces, which the run ledger stores next to each other, with the rows that share a
granule with them, never the whole ledger. These grow with what the scope stores, and a
wide scope can exceed
the read caps below. Each read of a ledger view reads the grant's whole scope over the
window: at most from the start of the month the window opens in, usually close to the
window itself. A wider grant (`*` namespaces, `--all`) reads more. The SQL user's read caps
apply to that read (`LOOM_CH_ANALYSIS_MAX_ROWS_TO_READ`, `_MAX_EXECUTION_S`,
`_MAX_MEMORY_BYTES`, `_MAX_THREADS`), so a busy scope can exceed them: narrow the grant, or
raise those settings, which `insights.query` shares, and run `loom sql-access grant` again,
which writes them into the SQL users' profiles. A read past the row cap answers ClickHouse's
row-limit error, never a count of the rows read by then. Events older than the window are not on the
surface; the [analytics export](../operations/analytics-export.md) writes daily usage totals,
under hashed names, to the operator's bucket. `loom.agent_events` itself has no TTL unless
`LOOM_RETENTION_AGENT_EVENTS_DAYS` sets one.

## What the views never show

The memory views apply the rules of Loom's own listings
([sensitivity](../architecture/security.md#sensitivity)); the conversation view serves a
turn as `conversation.get` does, above. None of them shows:

- the value of a `high` row and its hash, in the current view and in every version of its
  key in the history;
- a redacted version's value and its hash;
- a rejected memory, a deleted or erased memory, and a deleted conversation turn;
- any row of a namespace classified `restricted` in `loom.namespaces` or `loom.code_repos`,
  whatever the grant, from the moment it is classified: Loom audits each read of a
  [restricted namespace](../architecture/security.md#restricted-namespaces), which a view
  cannot;
- any row of a mirror (a namespace named `acl-` and 24 hex digits), whatever the grant:
  each of its documents is shown only to a reader its store's permission list admits
  ([document sources](../architecture/document-sources.md#the-mirror)), which a view
  cannot check; and any row of a namespace named `crs-` and 24 hex digits, which is
  reserved for code stores;
- tables outside the six views: tokens, grants, secrets, the audit log, documents,
  embeddings and request arguments; and a view the user's grant does not name;
- the `system` tables that show other users' statements, such as `system.query_log`,
  `system.mutations` and `system.processes`. ClickHouse refuses them to a user without a
  grant only with `access_control_improvements.select_from_system_db_requires_grant` on (the
  default), so `loom sql-access grant` logs in as each user it sets a password for and
  drops it when `system.processes` answers. In Loom's database, `system.tables` lists
  only the views the user was granted.

Documents are counted through
[`insights.query`](operations/insights.md#insightsquery), not through a view: its
`loom.documents` rows carry a document's `tags`, `source_link` and `dated_at`, so one
statement counts a namespace's documents per tag, per source link or per month. It grants
no column of a document's text: `metadata`, `content_preview` and the chunks stay with
`knowledge.search` and `knowledge.get`. A document with no source date has `dated_at`
equal to its write time, and one with no link has an empty `source_link`. The op is
experimental, and its rows
are ClickHouse's copy, as the views' are: under the Postgres memory authority a
document's commit is in Postgres first, and a count can miss a commit ClickHouse does
not hold yet ([knowledge documents](../architecture/storage-authority.md#knowledge-documents)).
To count the documents a search would find, mirrored ones included, the statement reads
a [document set](#document-sets).

The memory and conversation views read the tables the
[erasure saga](../features/memory/retention-and-erasure.md) deletes from and its residue
census counts, so an erased user's or namespace's rows leave them with the tables. So does
the runs view: a deleted run row stops showing, and an erased user's runs leave it with
their rows. The ledger views keep their rows, which hold no content: a user erasure rewrites
the user's `user_id` to `<erased>`, as it does in `loom.agent_events`.

## Document sets

An `insights.query` statement can read named document sets. `doc_sets` names each set
with the filters of a `knowledge.search` ordered by date (`query`, `match`, `contains`,
`contains_whole`, `tags`, `tags_every`, `uri_prefix`, `sources`, `kinds`, `since`,
`until` and `date`), and the statement reads the set as the table `docs_<name>`:

```json
{
  "sql": "SELECT count() FROM docs_oom",
  "doc_sets": { "oom": { "contains": "out of memory", "tags": ["incident"] } }
}
```

Loom resolves each set as the caller before the statement runs. A set holds the
documents of the namespace, and the mirrored copies the caller may read, that a
`knowledge.search` with the same filters and `order: "recent"` would list, newest first,
each document once. It holds no text, only what names each document:

| Column        | Type                 | Holds                                                      |
| ------------- | -------------------- | ---------------------------------------------------------- |
| `source_uri`  | `String`             | the document's address                                     |
| `title`       | `String`             | its title, up to 512 characters                            |
| `tags`        | `Array(String)`      | its tags                                                   |
| `source_link` | `String`             | its link at the source, empty when it has none             |
| `dated_at`    | `Nullable(DateTime)` | its source date                                            |
| `created_at`  | `Nullable(DateTime)` | when its source says it was created; null when it does not |

A set has six columns, so `source_uri IN docs_oom` fails: join on
`source_uri IN (SELECT source_uri FROM docs_oom)`. The `loom.documents` table holds only
the namespace's own documents, so count a set's mirrored members from the set's own
columns.

A name is a lower-case letter followed by up to 30 lower-case letters, digits or
underscores. The statement must read every set it names after `FROM` or `JOIN`, and name
every `docs_<name>` it reads that way; otherwise the call answers `VALIDATION_FAILED` with
`reason` `doc_set_unreferenced` or `doc_set_unsupplied` and the set's `name`. A call names
at most `insights_doc_sets_max` sets (8 by default, up to 32), and past it answers
`limit_exceeded` naming the setting. A set's filters are refused as the search refuses
them, and a `query` with no word to match (a run of three or more letters or digits)
answers `reason` `doc_set_no_word`: a search ordered by date reads it as no query and
would list every document.

The answer's `doc_sets` reports each set: `documents`, its rows; `from_mirrors`, the
members only a mirror holds; `form` (below); and `resolve_ms`. A set holds at most
`insights_doc_set_max_documents` documents (10,000 by default) and an equal share of
64 MiB across the call's sets; a set cut there answers `truncated: true` and
`cut.reason: "cap"`. The sets resolve within `insights_doc_set_resolve_timeout_s`
(5 seconds by default), and a set still resolving then is read with what it holds, with
`cut.reason: "deadline"`. The statement runs in both cases, and `coverage` says what the
reads left out. The answer's `statement` is the SQL headed by one comment line per set,
`-- doc_set <name>: <filters as JSON>`, and `sql_digest` is that statement's digest, so a
citation names the sets as well as the SQL. Without `doc_sets`, the answer has no
`statement`, and `sql_digest` is the digest of the SQL alone.

A set reaches the statement in one of two forms. Neither needs a grant:

- `external`: a table sent with the statement, which needs the ClickHouse the analyst
  user's statements run on (`LOOM_CH_ANALYST_HOST`, else the serving one) to accept
  external data, as its HTTP interface does.
- `parameter`: a query parameter the statement unrolls into the table, which needs that
  ClickHouse to accept query parameters. A set in this form holds at most 1,500 documents
  and 100,000 bytes.

Each replica tries the external form first, then the parameter form, whenever its probe
of the analyst user passes. Until the first try answers, a call with `doc_sets` answers
`OVERLOADED`. Where neither form works, it answers `ANALYSIS_UNAVAILABLE`, statements
without sets keep serving, and `/v1/health` reports `analysis_doc_sets_unavailable`.

## Freshness

The views read ClickHouse at query time; nothing is copied. Postgres holds live memory
([storage authority](../architecture/storage-authority.md)), and `loom.memory` and
`loom.memory_versions` are projections the publication lanes publish after each commit,
in a pass every `LOOM_PG_PUBLISH_INTERVAL_MS` (100 ms by default). A committed memory
write is in `sql_v1_memories` and `sql_v1_memory_history` once its send lands, normally
within about one interval; one a send left owed lands at a later pass, which can take
longer. The views wait for nothing: unlike `memory.search`, which answers
`PROJECTION_BEHIND` past `LOOM_PG_PROJECTION_WAIT_MS`, a view serves what ClickHouse holds.
Conversations and the request ledger are written to ClickHouse directly.

## Access

A SQL user of the surface is a ClickHouse user with `SELECT` on the views its grant names
and no other grant, on one of two settings profiles that hold the same settings,
`loom_sql_surface_views` and `loom_sql_surface`:

- `readonly = 1`: a statement changes no setting but `final`, `join_use_nulls`,
  `group_by_use_nulls` and `transform_null_in`, which leave every view's rows as they are and
  which clients send on their own (`pg_clickhouse` among them). Any other setting could cut
  a view's filter short: an overflow mode, `additional_table_filters`, PREWHERE under
  `FINAL`.
- values the profile holds whatever the server's defaults are: `apply_deleted_mask = 1`
  and `apply_patch_parts = 1` (a removed row stays hidden), `use_query_cache = 0` and
  `use_query_condition_cache = 0` (both key on the statement's text, which every user
  shares), `use_skip_indexes_if_final_exact_mode = 1`,
  `do_not_merge_across_partitions_select_final = 0` and
  `optimize_move_to_prewhere_if_final = 0` (`FINAL` reads each key's latest version),
  every overflow mode `'throw'` (read and timeout with their `_leaf` forms, set,
  transfer, join, sort, distinct, group by and result),
  `send_logs_level = 'none'`, no introspection functions, and `query_plan_filter_push_down = 0`
  and `enable_optimize_predicate_expression = 0`, so a caller's filter runs on what a view
  returns and never on another tenant's rows (a filter that raises an error on a value
  would quote it);
- `insights.query`'s ceilings, except its result caps, since a SQL client reads whole
  result sets: `LOOM_CH_ANALYSIS_MAX_EXECUTION_S`, `_MAX_ROWS_TO_READ`, `_MAX_MEMORY_BYTES`
  and `_MAX_THREADS`, and `_MAX_CONCURRENT` statements at a time.

With `LOOM_CH_PROFILE_ANALYST` set, both profiles start with `INHERIT` of that operator
profile, the one `insights.query` runs under, so its workload and priority apply to SQL
users too and every setting above wins over it. The profiles change on the next
`loom sql-access grant`, which rewrites both, and under the Postgres authority on the next
setup of the surface, whose probe user is made the same way
([below](#under-the-postgres-authority)). A profile name ClickHouse does not know leaves
both profiles as they were: it fails that command, and the setup opens the surface without
its probe. Where `LOOM_CH_ANALYST_HOST` names a compute of its own for `insights.query`,
point SQL clients at the same host, so their reads stay off the serving compute.

Each view runs with its definer's privileges (`SQL SECURITY DEFINER`, the user that ran the
migration) and admits only the rows whose `(org, namespace)` the table `loom.sql_access`
grants to `currentUser()`, the user that sent the statement, read through the view
`loom.sql_surface_scope`, less the restricted namespaces `loom.sql_surface_restricted`
lists. A user with no granted row reads nothing, and so does every other ClickHouse user,
Loom's own included. Under the Postgres authority both read Postgres
([below](#under-the-postgres-authority)).

A grant's scope is namespaces and views. `--views` takes a comma-separated list of the short
names `memories`, `memory_history`, `conversations`, `agent_events`, `usage_daily` and `runs`
(the view is `sql_v1_<name>`), and the user reads exactly those views over every namespace
in its scope. A grant of `runs` alone on a team member's personal namespace serves that
namespace's run rows and none of the memories, memory versions, conversation turns or
request ledger stored there. A user that needs different views on different namespaces is
two SQL users.

- With no `--views`, a new SQL user gets the five views other than `sql_v1_runs`, and an
  existing one keeps the views it holds: a rescope or a password rotation never changes
  them. When `grant` cannot read which views an existing user holds, or the user holds none,
  it refuses before anything changes and asks for `--views`.
- With `--views` on an existing user, `grant` sets its views to exactly the ones named.
- An unknown name or an empty list is refused before anything changes, and the refusal
  lists the six names.

A count of sessions across the members of
[a team that shares a namespace](../features/namespaces-and-sharing.md#a-namespace-a-team-shares)
needs no grant on the surface: [`run.list`](operations/run.md#runlist) (role `viewer`) lists the runs
of the namespace it addresses, each with its `session_id`, and its first page answers
`total`, the number of runs its filters match. A run is stored in the namespace its
`run.begin` addressed, and
[an MCP session's own run](../features/runs.md#mcp-sessions) in the caller's default
namespace, whichever namespace its calls name: the runs stored in the shared namespace are
listed there, under any member's token, and those stored in a member's personal namespace
are listed there, under that member's own token, or counted through `sql_v1_runs` by a SQL
user granted `runs` on those namespaces.

```bash
loom sql-access grant --user acme_bi --org acme --namespaces support,research
loom sql-access grant --user acme_bi --org acme --namespaces '*'   # every namespace of acme
loom sql-access grant --user ops_bi --all                          # the whole deployment
loom sql-access grant --user acme_bi --org acme --namespaces support --rotate
loom sql-access grant --user lead --org acme --namespaces alice-home,bob-home --views runs
loom sql-access list
loom sql-access revoke --user acme_bi
```

- `grant` creates the user when there is none and prints its password once; Loom keeps no
  copy. It prints the views after the namespaces, as in
  `it reads acme/alice-home through runs`. `--org` and `--all` exclude each other, and
  `--all` takes no `--namespaces`. Run again, it sets the user's scope to exactly what it
  names: namespaces it no longer names stop showing once the new rows reach the replica
  that serves the read; `revoke` ends the login at once. `--rotate` prints a new password.
- `grant` works in an order that never widens what a user reads before the command ends.
  It checks the name, the scope and the view names, and for an existing user with no
  `--views` reads its views: a refusal here changes nothing. It then writes both settings
  profiles, creates the user on `loom_sql_surface_views` or puts an existing user on that
  profile alone, takes from an existing user each view it is not to read, writes the scope
  rows, grants the views, and reads an existing user's views back. A step that fails leaves
  fewer views or a narrower scope than the command named, never a view or a namespace it
  did not name. A view the user keeps is read over the new scope from the scope write on,
  as it is when the command succeeds. When the views read back are not the ones
  named, because another `grant` of the same user ran meanwhile, the command takes away
  the views it did not name and exits 2: run it again. Two grants of one user at once
  that name different namespaces can leave both sets of namespaces granted, read through
  the views the user is left with, until `grant` is run again: run the grants of one user
  one after the other. Under the Postgres authority Loom runs their scope writes one after
  the other itself. When a step after a new password fails, `grant` says so; run it again
  with `--rotate --views` and the names it prints.
- `list` prints each scope row with the user's views in a fourth column. The column reads
  `views not read` when ClickHouse refuses the command the read of `system.grants`, and is
  empty only for a user that holds no view and therefore reads nothing.
- `--all` is for a deployment whose data belongs to one org. On a shared
  deployment grant each tenant its own org.
- `grant` refuses a scope that names a restricted namespace, and a wildcard that would
  reach one only the code repo configuration classifies: the views cannot read that
  configuration, so run the command with the server's. A namespace restricted there after
  a grant that reaches it is in that grant's views: `list` names each such grant, to
  replace with the other namespaces by name, and exits 2.
- `revoke` takes the scope rows away first, then drops the user. A namespace a grant names
  counts as in use until `revoke` takes that row away: its name is not handed to a new owner,
  and a first write into it registers it without an owner. A `*` grant names no namespace:
  it reads every namespace of the org, those created later included, so never give one on an
  org that sign-ups share (`LOOM_SELF_SIGNUP_ORG`).
- The command runs as `LOOM_CH_USER`, which needs access management: `CREATE USER`,
  `ALTER USER`, `DROP USER`, `CREATE SETTINGS PROFILE` and `ALTER SETTINGS PROFILE`,
  `SELECT ... WITH GRANT OPTION` on the six views (which also lets it revoke them), and
  `SHOW USERS` with reads of `system.users`, `system.settings_profile_elements` and
  `system.grants`. A refusal for lack of the grant option on a view, or of the read of
  `system.grants`, names the statement to run, one of the two
  [below](#the-two-profiles-and-an-upgrade). When only the read back after a grant is
  refused, the views are already set and the command exits 2. It refuses a name already
  taken by a ClickHouse user that is on neither profile, and Loom's own users
  (`LOOM_CH_USER`, the reader user, `loom_analyst`, `default`).
- Drop a user with `revoke`, not with `DROP USER`: its scope rows stay granted until
  `revoke` writes them again, and a later user of the same name with `SELECT` on the views
  would read them.

### Who can see a grant

[`insights.sql_access`](operations/insights.md#insightssql_access) (role `viewer`) lists
the SQL users whose grant covers one namespace, so the members of a namespace can see
that it is read through the views. `loom sql-access list` prints every grant of the
deployment and is the operator's.

```bash
loom call insights.sql_access org=acme namespace=alice-home
```

- Each entry of `grants` is one SQL user: the `views` it holds, by their short names; how
  its grant covers the namespace (`scope`: `namespace` for a row that names it,
  `organization` for `*` over the org, `deployment` for `--all`), the widest when several
  of its rows cover it; and `updated_at`, when that row was last written.
- A caller with `admin` on the namespace reads each `user`. Any other member reads
  `user: null`: that a grant exists, its views and its scope.
- No entry names another namespace the user reads, and the answer lists no user whose
  grant does not cover the namespace asked about.
- A restricted namespace answers `restricted: true` and no grant, whatever scope row
  names it: the views leave it out. A namespace that only the server's repository
  configuration restricts is still served by the views, so its grants are listed and
  `restricted_in_configuration_only` is true.
- The answer lists at most 500 SQL users, by name, and sets `truncated` when more are
  granted.
- `statement` says the answer in a sentence, the same on the command line and in the
  dashboard, as in `1 SQL user is granted this namespace and reads it through runs.`
- The server reads the users' views from `system.grants` as `LOOM_CH_USER`. Where
  ClickHouse refuses that read, every entry has `views: null` and `views_unread` is true,
  never an empty list: grant the read with the second statement
  [below](#the-two-profiles-and-an-upgrade). A user that holds no view is listed with
  `views: []` and reads nothing.
- After `loom sql-access revoke` the user's rows cover nothing and the list is empty.
- A token narrowed to one user or session is refused, as is a caller with no role on the
  namespace.

The dashboard shows the same answer on the **SQL read access** line of a namespace's
settings and of its row menu ([the dashboard](../features/dashboard.md#the-pages)).

### The two profiles and an upgrade

Every `grant` puts its user on `loom_sql_surface_views`, and creates and alters both
profiles with the same settings. A user is a SQL user of the surface when it carries
either profile. A build that knows only `loom_sql_surface` gives every SQL user it grants
the five views other than `sql_v1_runs`, so it must not manage a user whose grant names
its views: it does not recognise a user on `loom_sql_surface_views`, its `grant` refuses
the name, and its `revoke` takes the user's scope rows away and leaves the user to drop by
hand ([rolling upgrades](../architecture/rolling-upgrades.md#the-rules)). A user that build
created keeps `loom_sql_surface` and its five views until this build grants it.

A deployment that granted `LOOM_CH_USER` the five views by name, and not the database,
grants it the read of the grants before the next `grant` of a user that exists (a rescope
or a rotation reads the user's views), and the sixth view before the first `--views runs`:

```sql
GRANT SELECT ON loom.sql_v1_runs TO <user> WITH GRANT OPTION;
GRANT SELECT ON system.grants TO <user>;
```

### Under the Postgres authority

Under the Postgres authority `loom.sql_access` is a Postgres table, copied once from the
ClickHouse table at the upgrade, and the two source views read it, and the restricted
namespaces of the org directory and of the code repo registry, from Postgres at each query:
a grant, a revoke or a restriction holds from its commit on, on every replica, and
ClickHouse keeps no copy of a grant.

ClickHouse reads Postgres as a role of the surface's own, `loom_sql_surface_<id>` (the first
16 hex digits of the deployment id), through the named collection `<database>_sql_surface`
and three PostgreSQL-engine tables over it. The role holds `USAGE` on schema `loom` and
`SELECT` on three Postgres views, and owns or holds nothing else in any database of the
cluster but `CONNECT` on Loom's database; each read is filtered on the caller's name, and
its sessions are bounded: `statement_timeout` 30 s and `transaction_timeout` 60 s
(`idle_in_transaction_session_timeout` on Postgres 16). Their number is the role's
connection limit, `LOOM_SQL_SURFACE_PG_CONNECTIONS`, which the [connection
budget](../operations/postgres.md#connection-budget) counts once for the cell. Each replica
builds a pool for each of the three tables, and every pool gets an equal share of the limit,
so a burst waits in ClickHouse instead of being refused by Postgres. Where
`LOOM_CH_ANALYST_HOST` names a compute of its own, its replicas build pools of their own
from the same tables: they share the limit, and every check below runs on them too.
`loom migrate` sets the role's limit, makes the split from the replicas it counts, and
records that count and the limit in each table's comment. A limit under three connections
per replica would leave a pool none, so the setup fails and names the limit to set. After
setting `LOOM_CH_ANALYST_HOST`, changing the limit or adding replicas to either compute, run
`loom migrate` again: until then the role and the pools keep the recorded split, and
`loom doctor` fails when the limit set now differs from the recorded one, or the replicas it
counts could open more sessions than that limit. When the limit set now is under three
connections for each of those replicas, it names the limit to set, as the setup would.

Every boot checks this setup before it serves, and sets it up only when the views were never
pointed at Postgres or a table they read is missing; `loom migrate` always sets it up:

- When Loom's own Postgres role may set the surface's role up, it creates the role, or gives
  it a new password, and sets the role's limit, bounds and grants. A superuser may; a role
  with `CREATEROLE` may create the role, and alter it only with the ADMIN option on it,
  which Postgres gives the role that creates it. Postgres receives the password as a SCRAM
  verifier, and only the collection holds it, out of `system.query_log`. Otherwise an admin
  creates the role, or gives the one that exists a password, with the statements
  `loom migrate` prints, removes every entry beyond the setup's grants they leave, and sets
  `LOOM_SQL_SURFACE_PG_PASSWORD` to its password; Loom then checks that role and never
  changes it. When Loom's role holds `CREATEROLE` and lacks only the ADMIN option on the
  role that exists, `loom migrate` first prints
  `GRANT <role> TO <Loom's role> WITH ADMIN OPTION, INHERIT FALSE, SET FALSE`, the
  membership Postgres gives a role that creates another. With it Loom's role may alter the
  surface's role, so that role stays Loom's and each `loom migrate` gives it a new password.
  `loom doctor` checks the role as Postgres holds it now, so a limit or grant changed in
  Postgres since the last `loom migrate` fails it. The rule it and the setup check: the ACLs
  of `loom.sql_access` and the three views, with their columns, hold no grant to `PUBLIC`
  and none their owner did not make, and the role holds `USAGE` on schema `loom`, `SELECT`
  on the three views and nothing else (`CONNECT` on Loom's database aside): no other
  privilege, grant option, membership, attribute or object it owns, no grant it made, and no
  member that inherits it or may `SET` it but Loom's own role. A grant the owner made to a
  named role, such as a backup role's `SELECT` on every table of schema `loom`, is an
  admin's and stays. Both name every entry beyond that in one run, each as
  `<object>: <privilege> to <grantee> granted by <grantor>` (grantor `unknown` for an object
  whose ACL Postgres lists only as a shared dependency of the role), an object the role owns
  as `<object>: owned by <role>`, and an attribute as `role <role>: <attribute>`. For a role
  Loom owns, `loom migrate` sets the role's password, limit, bounds and grants in one
  transaction: it revokes, as the owner of schema `loom` and its relations, every privilege
  the owner granted the role on the schema, on the three views and on each relation whose
  ACL, or a column's, names the role, with `CASCADE`, which takes the grants made through
  such a grant option as Postgres runs it, then reads the rule's entries again and commits
  only when none is left. Otherwise it rolls back and refuses the role, naming each entry
  left with its grantor for an admin to remove. A relation the role holds nothing on gets no
  revoke, so its catalog row stays as it was. The transaction holds the catalog rows it
  revokes on, which DDL on those objects changes too, so each statement waits for a lock
  half of Postgres's `deadlock_timeout`, at least 1 ms and at most 100 ms. When DDL waits on
  the transaction while the transaction waits on it, the setup gives up first and the DDL
  goes on, unless the DDL had already waited on the setup for `deadlock_timeout` less that
  bound when the setup began to wait: Postgres's deadlock check then cancels the DDL. When
  the DDL commits while the setup waits for its row, the statement fails with an internal
  error such as `tuple concurrently updated`, or, when the DDL dropped the relation, as on a
  relation that does not exist. The setup tries the transaction again after such an error or
  lock wait, other than a corrupted page or index, reading the relations to revoke on again,
  five tries in all, 1 to 4 s apart; past them it closes the surface, naming the error.
  `loom doctor` runs the same statements, without the password, in a transaction it always
  rolls back, when the role holds anything beyond the setup's grants: a statement log or an
  audit log shows them. They wait for a lock as the setup's do, and after such a lock wait
  or error the doctor reports the role as not checked. It names `loom migrate` only when
  nothing is left after them. The setup never removes `SUPERUSER`, and a Loom role that is
  not a superuser may not alter such a role, so the setup sends a superuser role no
  statement and names `SUPERUSER` for an admin to remove first. Postgres refuses these
  revokes on a relation they name that Loom's role neither owns nor holds a privilege on, so
  the setup names such a relation and the `GRANT SELECT` that lets them run. A grant is
  revoked by its grantor, and Postgres takes the grant of a grantor other than the object's
  owner with that revoke only when the grantor is not a superuser and the object's ACL, or
  for a column its table's, holds an item granting the option to the grantor itself.
  Otherwise it runs the revoke as the owner when the grantor is a superuser, else as a role
  the grantor inherits the option from (the owner counts) or as the grantor with no option,
  which revokes nothing; either way the grant stays. Such a grant, for example a column
  grant made through an option on its table that a revoke of that option leaves, is named
  with `which a revoke by its grantor leaves`. To remove such a grant, an admin takes
  `SUPERUSER` from the grantor if it has it and may give it back afterwards, the object's
  owner grants the grantor the privilege on the same object `WITH GRANT OPTION` unless the
  grantor holds that option itself, the grantor revokes its grant, and, if the owner granted
  it the option, the owner takes back what that grant added: the privilege, or only its
  grant option (`REVOKE GRANT OPTION FOR`) when the owner had granted the grantor the
  privilege before, so the grantor keeps what it held. An admin fixes every difference in an
  admin's role, which Loom never alters.
- `LOOM_CH_USER` needs `NAMED COLLECTION ADMIN` on the collection,
  `TABLE ENGINE ON PostgreSQL` and `SELECT ON system.server_settings` (`loom ch-setup`
  prints them). A replicated ClickHouse stores named collections in Keeper
  (`named_collections_storage.type`), so that every replica holds the same password. A
  replica logs in with the old password until the collection's change reaches it, so when a
  replica fails to connect to Postgres, Loom makes the tables again and reads them again,
  three reads at most, 5 s apart: a replica that cannot reach Postgres fails the setup on
  the third read.
- ClickHouse reaches Postgres at the first host of `LOOM_PG_DSN`, or at
  `LOOM_SQL_SURFACE_PG_HOST`, with the DSN's `sslmode`; `verify-ca` and `verify-full` need
  the CA, from the file the DSN's `sslrootcert` names or from `LOOM_SQL_SURFACE_PG_CA_PEM`.
  Each `loom migrate` writes every key it has a value for into the collection again, the
  DSN's database included, so a Postgres restored under another database name is read from
  then on. A key it no longer has a value for, an `sslmode` the DSN dropped or a CA neither
  source names, stays in the collection until an admin deletes it, with
  `ALTER NAMED COLLECTION <database>_sql_surface DELETE sslmode` (or `sslrootcert_pem`),
  and runs `loom migrate` again, which makes the three tables again from the collection.
- Last, Loom logs in as the surface's probe user, `loom_sql_surface_probe_<id>` (a name
  `loom sql-access` refuses), which holds the six views and no scope row, and reads each
  view: an error or a row fails the setup. When the probe cannot run (`LOOM_CH_USER` lacks
  access management, ClickHouse has no profile `LOOM_CH_PROFILE_ANALYST` names, or a
  ClickHouse user that is not a SQL user holds the probe's name), the surface opens
  unchecked: `loom migrate` says so and `loom doctor` warns.

A setup that fails leaves both source views reading no table and admitting no row, so every
SQL user reads nothing and no query opens a Postgres session, until a later `loom migrate`
succeeds; boots do not try again. The boot and `loom migrate` go on, `/v1/health` reports
`sql_surface_unprovisioned` with the cause, and `loom doctor` checks each replica's read of
both views (`sql_surface`) and the session it opens to Postgres (`sql_surface_link`: it
fails unless the DSN asks `sslmode=verify-full`, the session is TLS and it carries the
role's bounds, and warns for a client address that is globally routable). Each serving
process reads the views' state again on every heartbeat (`LOOM_INSTANCE_HEARTBEAT_SECONDS`),
so its `/v1/health` follows a `loom migrate` that opened or closed them.

Under ClickHouse-only nothing here runs: the source views read `loom.sql_access`, the
directory and the code repo registry in ClickHouse.

## Querying

From the org's own Postgres, see [Query Loom from Postgres](../guides/query-from-postgres.md).

```sql
SELECT memory_key, value, updated_at
FROM loom.sql_v1_memories
WHERE namespace = 'support' AND status = 'active'
ORDER BY updated_at DESC
LIMIT 20;

SELECT day, sum(upstream_cost_usd) AS spend
FROM loom.sql_v1_usage_daily
WHERE day >= toDate(now(), 'UTC') - 30
GROUP BY day ORDER BY day;
```
