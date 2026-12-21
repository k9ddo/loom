---
description: Read what a memory key held at an earlier record time or about a date in the world, with a verdict and a statement of what the answer covers.
seo:
  title: Read agent memory at a past time
---

# Past-time reads

`memory.get`, `memory.get_by_id`, `memory.bulk_get` and `memory.list` answer for another
time when the request carries a time field. The answer comes from the key's version
history, not from today's row, and says two things a plain read does not: a `verdict`
for the key and a `coverage` block for the answer as a whole. `memory.search`,
`search.query` and `memory.ask` take the same time fields and search what was recorded
then ([search and ask](#search-and-ask)). `skill.get` and `namespace.guide_get` take
`known_as_of` and answer the revision in force then
([skills and guides](#skills-and-guides)).

A request with no time field is today's read. Its answer has none of the fields on this
page.

## The two clocks

| Field         | Clock       | Question it asks                                                  |
| ------------- | ----------- | ----------------------------------------------------------------- |
| `known_as_of` | Record time | What would a read at that instant have returned?                  |
| `as_of`       | World time  | What does memory say held on that date?                           |
| `version`     | Record time | The revision with exactly this version stamp (`memory.get` only). |

`known_as_of` counts the versions written at or before the instant and returns the newest.
`as_of` reads what is held now and returns the version whose content held on the date:
its stated `valid_at` when it has one, else the event date it carries, else the time of
the key's first write, each stand-in only when it is before the version's `valid_to`. A
version with no stated start whose event date and first write fall on or after its
`valid_to` held from an unknown time until that end, with a null `valid_from`: it reads
as a version stated to hold from the earliest time, so it answers at any date before
its end. Send both to ask what Loom believed at `known_as_of` about the date `as_of`.
`version` cannot be combined with either. `stated_dates_only: true` makes an `as_of` read
count only versions with a stated `valid_at`.

```bash
curl -s -X POST "$LOOM_BASE_URL/v1/memory.get" \
  -H "Authorization: Bearer $LOOM_TOKEN" -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"local","agent":"bot","memory_key":"customer/4812/plan",
       "known_as_of":"<YYYY-MM-DD>T09:00:00Z"}'
```

## Verdicts

Every answer for another time carries `verdict`. Only `value` and `redacted` set
`found: true`.

| Verdict                 | Meaning                                                                                    |
| ----------------------- | ------------------------------------------------------------------------------------------ |
| `value`                 | A version answers. Its text, writer, source class and version are those of that version.   |
| `no_recorded_assertion` | No version of the key answers at the instants asked.                                       |
| `not_retained`          | The retention window removed what would answer.                                            |
| `withdrawn`             | The version that held on the date is no longer served; `status` names why.                 |
| `ended`                 | The version's stated validity ended before the date, or it had expired by the record time. |
| `redacted`              | The version is redacted. The answer is its marker (`redacted_at`, `redaction_reason`).     |
| `pending`               | The answer can still change: a write at or below the record time may not have landed yet.  |

A read by key with `known_as_of` and no `as_of` judges no version by its status: a key
whose newest version at the record time is a rejected one answers `value`, with that
version's text and `status: rejected`.

A `value` answer also carries:

| Field           | Meaning                                                                                                                     |
| --------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `recorded_at`   | When the version was written.                                                                                               |
| `superseded_at` | When the next version of the key was written; null when it is the newest.                                                   |
| `since`         | `current` when the key still holds this content, `changed` when it does not, `deleted` when the key has been deleted since. |
| `valid_from`    | The date the version holds from; null when it held from an unknown time until its `valid_to`.                               |
| `valid_basis`   | Where `valid_from` comes from: `stated`, `anchor` (the event date) or `first_write`; with no `valid_from`, where it would.  |
| `withheld`      | `refused` when the text matches a deletion: the answer names the version and omits its text.                                |

With `fields` on `memory.get` or `memory.bulk_get`, an answer for another time keeps
`verdict`, `since`, `withheld` and `coverage` beside the fields named, so a text that is
withheld, or whose key was deleted since, still says so.

## Corrections of a past period

`memory.amend` records what a key held during a period that is over, without changing
its current text ([amend or update](./writing.md#amend-or-update)). The corrected text
is a version of the key that answers only for world times inside its span
`[valid_from, valid_to)`, from the record time of the correction onward. A read as
recorded before the correction answers what was held then.

A key is set to A, stated as valid from 1 January and recorded on 10 January. On 20
January the span 5 to 15 January is amended to B:

| About (`as_of`) | As recorded on (`known_as_of`) | Answer                  |
| --------------- | ------------------------------ | ----------------------- |
| 7 January       | 9 January                      | `no_recorded_assertion` |
| 7 January       | 12 January                     | A                       |
| 7 January       | 21 January                     | B                       |
| 3 January       | 21 January                     | A                       |
| 17 January      | 21 January                     | A                       |

When the span ends after the current text's start, or the current text held from an
unknown time until its end, that start moves to the end of the span: here the current
text states `valid_at` 15 January after the amend, and the version recorded on 10
January still answers for the dates before the span. A span that ends at or before the
current text's start leaves it alone. Current text above a correction that holds from
before the span's end, as an older build may have written it, answers from the span's
end. A second correction inside the first answers for its own
span, and the first answers around it. A redacted correction answers `redacted`, and an
erasure that reaches the key removes its corrections with it.

## Coverage

`coverage` says what the answer rests on. `memory.bulk_get` returns one block for the whole
call and a `verdict` for each key; `missing` lists the keys with `found: false`. The block is
the shared coverage model of the [read envelope](../../reference/read-envelope.md#coverage)
with its past-time fields set.

| Field            | Meaning                                                                                |
| ---------------- | -------------------------------------------------------------------------------------- |
| `clock`          | `record`, `world`, or `both` when the request named both times.                        |
| `known_as_of`    | The record time read. `record_defaulted: true` when the request named none.            |
| `as_of`          | The world time asked about, or null.                                                   |
| `complete`       | True when `gaps` is empty.                                                             |
| `gaps`           | What the answer leaves out, each with a `reason`.                                      |
| `kinds`          | For memory: `level: exact`, and `retained_from` when the server reports it (below).    |
| `todays`         | What is read as of now whatever the instant asked: `access`, the caller's permissions. |
| `precision`      | The resolution of the record clock and whether the instants are `settled`.             |
| `retention_days` | The retention window in force on the namespace's memory, or null.                      |
| `valid_basis`    | On an `as_of` read, how many answers rest on each basis.                               |
| `summary`        | One sentence that states the above. The MCP result's text starts with it.              |

| Gap reason                | When it is listed                                                                                                                |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `before_retained_history` | The record time is older than the oldest version the namespace holds.                                                            |
| `retention_window`        | A key answered `not_retained`, or the namespace is older than its retention window, so keys may have left.                       |
| `pending`                 | The record time is inside the settle window, or a key's history is behind its row.                                               |
| `cut`                     | No version one read counted decides, and the key holds at least as many versions at or below the record time as one read counts. |
| `date_not_stated`         | On an `as_of` read, `count` answers rest on a date the writer did not state.                                                     |
| `below_precision`         | On a list, `count` keys hold two stored rows of one version that differ, so the page rests on either.                            |

One read counts a key's newest 256 versions at or below the record time. `cut` is listed
for a key that holds at least that many, on a read by key and on a list alike, and only
when none of the 256 decides it.

A gap of a list carries `count`, the number of the page's keys it applies to. A list
counts a key under `below_precision` when the two rows differ in status, delete stamp
or content hash. A list with `known_as_of` and no `as_of` also counts a key whose two
rows differ in what a filter of the request tests: `memory_type`, `tags`,
`source_trace` or `pinned_only`. The key is then judged as a read of it is, never by
either row alone.

`retained_from` is the time of the oldest version the namespace holds. Computing it reads
the namespace's whole version range, so a read of content reports it only with
`LOOM_PAST_TIME_RETAINED_FROM=true`; by default it is null and the read only checks
whether the history reaches the record time, which decides `before_retained_history`
either way. `namespace.history_coverage` always reports it
([what can be answered](#what-can-be-answered)). A read that found a version of a key it asked for skips the check. Otherwise
the check reads the namespace's versions in key order up to the first key that held one
by the record time: one granule for a recent time, and up to the namespace's whole
version range for a time near the start of its history.

The settle window is the read timeout plus the write timeout plus 60 seconds. A record
time nearer than that answers with the `pending` gap, and a key with no version yet
answers `pending` instead of `no_recorded_assertion`.

## What a past-time read never returns

A read of the past serves nothing its writer removed since.

- **A key with no row today.** An erasure, or the retention window, removes the row; its
  versions are not served. The key answers as one that never existed.
- **A key an erasure may reach.** While an erasure of the namespace, of a namespace list
  that names it or of the key's user is unfinished, the key answers as one that never
  existed. So does a key an erasure stamped deleted in place.
- **A key past the retention window.** It answers `not_retained` until a merge removes
  its row, after which it answers as a key with no row today. Under a window a key
  leaves at its own expiry or one window after its first write, whichever is earlier.
  A key deleted and written again serves no version of the earlier life once that life
  is one window old.
- **A `high` key past its expiry.** With no retention window in force, a key labelled
  `high` in any version whose row is past its expiry answers as one that never existed.
  Under a window it answers `not_retained`, as any key past its expiry does.
- **A redacted version.** It answers with its marker, never with the text of the version
  before or after it. An expiry that anonymized a key redacts every earlier version.
- **A deleted text.** A version whose text matches a deletion the same user asked for
  answers `withheld: refused` with no text. The deleted key's own versions stay readable
  by `version` and say `since: deleted`.
- **A `high` value the caller excludes.** A key labelled `high` in any version is treated
  as `high` for every version: the answer's `sensitivity` is `high`, the read leaves a
  `memory.sensitive_read` audit row, and `omit_high_value` on `memory.get_by_id` omits
  the text.

A key that never existed, a key of another namespace or user, and a key dropped for one
of the first two reasons, or as a `high` key past its expiry under no window, answer
alike, coverage included. `memory.history` applies the same rules: it lists a revision,
a delete aside, only where a read of that version would serve it or answer with its
marker.

## Lists

`memory.list` with `known_as_of`, `as_of` or both lists what the scope held then. Each
entry passes the guards a read of its key passes and carries a `verdict` (`value` or
`redacted`) with the fields of a `value` answer, and `actor`, `source_class` and
`valid_to` of the version served. The scope fields and `prefix`, `memory_type`, `tags`,
`tags_every`, `source_trace`, `pinned_only`, `conflicted_only`, `include_duplicates`,
`include_superseded`, `include_proposed`, `fields` and `preview_chars` apply as on
today's list, to the version each entry serves. An entry whose text is redacted or
withheld is a marker with no text, and a key labelled `high` in any version is listed
with no value, hash or entities.

The list serves what today's list served then: a version past its `expires_at` is
listed until the expiry sweep's version, and `include_superseded` and `include_proposed`
list those statuses about a world time, where `memory.get` at the same time answers
`ended` or `withdrawn`.

```bash
curl -s -X POST "$LOOM_BASE_URL/v1/memory.list" \
  -H "Authorization: Bearer $LOOM_TOKEN" -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"local","agent":"*","user_id":"*","session_id":"*",
       "prefix":"customer/","known_as_of":"<YYYY-MM-DD>T09:00:00Z","limit":100}'
```

Entries come in key order: `agent`, `user_id`, `session_id`, then `memory_key`. While
more keys follow, the answer carries `next_cursor` and `truncated: true`; send the same
request with `cursor` set to it for the next page. The cursor holds a position and the
record time the first page read, so every page of one list reads one instant, on any
server, whatever is written between the pages. The position is the last key the page
covers, sealed with the deployment's secret, so a cursor names no key. It reads back
only with the scope, time fields and filters it was issued for; any other request with
it is a `VALIDATION_FAILED`. A cursor does not outlive the secret it was sealed with:
after the deployment's sealing secret is replaced, a cursor issued before is a
`VALIDATION_FAILED` and the list is started again. A list with `as_of` and no
`known_as_of` reads the record time of its first page on every later page, and each
later page answers as the first did: `record_defaulted: true` and settled. A record
time the request names inside the settle window carries the `pending` gap on every
page read inside that window.

A key that [a read of the past never returns](#what-a-past-time-read-never-returns)
takes no place on a page. The answer for a scope that holds a dropped key is the answer
for the same scope without it: the entries, the counts, the coverage, whether
`next_cursor` is present, and every later page.

A key the world time, `stated_dates_only` or a filter leaves out is not listed, and one
page judges at most 1,000 such keys. A page holds `limit` entries while more follow,
except when it ends at that bound: it then holds the entries it found, which may be
none, with `truncated: true` and a `next_cursor`. Follow the cursor until the answer has
none.

The list reads the scope's version history after the cursor to name a page's keys, so
the cost of a page grows with the versions the scope holds after the cursor, not with
`limit`. A scope with more
version rows than the server's limit on a caller-shaped read
([`LOOM_CH_CALLER_SHAPED_MAX_ROWS_TO_READ`](../../reference/configuration.md)) is refused
with a 422 as its read starts, on ClickHouse's count of the rows the statement would
read: the statement stops at its first block and the scope is not read. The message
says to narrow it with a prefix, an agent, a user or a session.

The statement that names the keys leaves out the keys of a user whose erasure is
unfinished. It matches the user id as the erasure spells it: a key of that user under
another spelling of the id, and a key with a version a consolidation wrote, are named
and then dropped after their versions are read. A key whose row an erasure removed or
stamped deleted is known only by its head, which is read after the keys are named. When
the keys named first leave a page short, the list names the keys that follow, 4,096 at
a time, and reads their heads in runs of four times the last run. It reads the versions
of the keys the page still needs, and of four times the keys the last read left
unlisted, up to the keys the page may still judge. A request that cannot find its page
in time fails as any request does.

A key whose row is stored while the history holds no version of it, as a write cut off
between the two leaves it, is named by no page: the keys are named from the history. One
more statement reads the rows of the keys the page covers that the history holds no
version of, at most 1,000 of them, and the page lists `pending` with their number, so
`complete` is false. A read of such a key by its key answers `pending`. The statement
reads the rows and the version rows between the page's cursor and its last key, and from
the cursor to the end of the scope on the page that ends the list. Its rows and its
version rows count together against the limit on a caller-shaped read, so the page that
ends a list is refused with the same 422 when the two together pass the limit. Its cost
is measured below.

Under the Postgres memory authority that statement reads ClickHouse's copy of the rows.
A key whose first write is a parked delivery has no row there, so no page lists the key
or counts it as `pending`; a read of that key by its key answers `pending`.

A page answers under one reading of the erasure ledger. A page that reads its keys in
several runs reads the ledger after each run, and when a later run finds an erasure the
runs before it did not, the page is read again from its position. No entry judged
before that erasure is returned, and under an erasure that may reach the namespace the
page is empty with no `next_cursor`, as the first page of such a namespace is. A page
of one run reads the ledger once. A page is read at most three times: while erasures
keep arriving in the org, so that each of the three readings finds one the reading
before it did not, the request fails with a 503 `BACKEND_UNAVAILABLE`; send it again
once the erasures have landed.

Measured on namespaces of keys with ten versions each, written by five agents for
1,000 users, for the first page of 100 of the whole namespace with no filter, over 20
requests one at a time against one ClickHouse server on 8 cores:

| Keys    | Version rows | Rows read naming the keys | Bytes read | Statement time | Request, median | Request, p95 |
| ------- | ------------ | ------------------------- | ---------- | -------------- | --------------- | ------------ |
| 5,000   | 50,000       | 50,000                    | 5.6 MB     | 60 ms          | 0.31 s          | 0.34 s       |
| 150,000 | 1,500,000    | 1,500,000                 | 171.0 MB   | 747 ms         | 1.00 s          | 1.14 s       |
| 250,000 | 2,500,000    | 2,500,000                 | 284.8 MB   | 1,197 ms       | 1.52 s          | 1.78 s       |

The first page of a whole namespace answers inside 1.5 s at p95 up to 150,000 keys and
misses it at 250,000 keys. A page after a cursor reads the rows after its position: half
the rows and about half the statement time from the middle of the namespace. A prefix
that names 100 keys of 100 users answered in 0.63 s at the median and 0.81 s at p95 on
the namespace of 150,000 keys, and in 0.60 s and 0.81 s once each of those users had
deleted a memory.

The statement that reads the rows the history holds no version of is not in the request
times above. On the same namespaces, at the median of five runs:

| Keys    | Range                 | Rows read | Bytes read | Memory  | Statement time |
| ------- | --------------------- | --------- | ---------- | ------- | -------------- |
| 150,000 | The first page of 100 | 1,280     | 35 kB      | 6.5 MB  | 74 ms          |
| 150,000 | The last page of 100  | 1,232     | 33 kB      | 5.8 MB  | 87 ms          |
| 150,000 | The whole scope       | 1,650,896 | 48.7 MB    | 40.1 MB | 456 ms         |
| 250,000 | The first page of 100 | 1,408     | 38 kB      | 6.3 MB  | 99 ms          |
| 250,000 | The last page of 100  | 1,344     | 37 kB      | 5.9 MB  | 101 ms         |
| 250,000 | The whole scope       | 2,750,896 | 82.0 MB    | 42.8 MB | 625 ms         |

A page of 100 reads the rows and the version rows of its own keys. The whole scope is
what a search reads, and a list whose first page holds every key. The statement keeps
the set of the history's keys out of the key condition
(`use_index_for_in_with_subqueries = 0`): built as a key condition, the set makes the
whole scope take 14.0 s at 150,000 keys and 41.7 s at 250,000.

A page behind a run of dropped keys costs more. On the namespace of 5,000 keys, with
the rows of its first 1,000 keys removed, the first page named the scope twice and read
the heads of the run in six statements:

| `limit` | Statements | Rows read | Bytes read | Statement time | Request |
| ------- | ---------- | --------- | ---------- | -------------- | ------- |
| 1       | 13         | 139,832   | 14.5 MB    | 533 ms         | 0.80 s  |
| 100     | 10         | 134,456   | 14.4 MB    | 455 ms         | 0.75 s  |

Leaving out the users under an erasure costs the naming statement a read of the erasure
ledger: 54.7 ms with it against 54.2 ms without, at the median of five runs over the
50,000 version rows of that namespace with no erasure recorded.

A run of keys the fence drops after their versions are read costs more than a run the
head check drops: the page walks the run in reads of 2, 8, 32, 128, 512 and more keys,
and reads the text and the refusal scopes of each read before the fence drops its keys.
With every user of the first 1,000 keys under an unfinished erasure that spells the user
id in another case, the first page of the namespace took:

| Keys    | Keys dropped | `limit` | Statements | Rows read | Bytes read | Statement time | Request |
| ------- | ------------ | ------- | ---------- | --------- | ---------- | -------------- | ------- |
| 5,000   | 1,000        | 1       | 29         | 205,664   | 32.4 MB    | 1,543 ms       | 4.28 s  |
| 5,000   | 1,000        | 100     | 18         | 179,208   | 27.5 MB    | 1,243 ms       | 3.49 s  |
| 150,000 | 1,050        | 1       | 29         | 3,110,432 | 360.8 MB   | 3,497 ms       | 6.38 s  |
| 150,000 | 1,050        | 100     | 18         | 3,081,596 | 356.2 MB   | 2,673 ms       | 4.96 s  |

An erasure that failed stays unfinished, so a list over such a run keeps this cost until
the erasure completes.

A list that lists few of the keys it judges reads the scope in pages of at most 1,000
judged keys, and each page names the scope after its cursor twice (once with
`limit: 1000`). With `as_of` before the first write of every key, so that no key applies,
each page is empty with a cursor until the last:

| Keys    | Pages | First page: statements | Rows read | Statement time | Request | Page, median | The whole list |
| ------- | ----- | ---------------------- | --------- | -------------- | ------- | ------------ | -------------- |
| 5,000   | 5     | 15                     | 140,424   | 1,091 ms       | 2.00 s  | 1.72 s       | 8.2 s          |
| 150,000 | 150   | 16                     | 3,041,123 | 2,824 ms       | 4.27 s  | 2.35 s       | 365.2 s        |

The first pages of such a list on 150,000 keys miss the 1.5 s budget (the slowest took
4.27 s); a prefix, an agent, a user or a session narrows what each page names. The
figures of these two tables are single requests on a machine that ran other work.

The other statements of a request read the page's own keys: their versions without
text, the text of the one version each entry serves, the bounds and heads, and the
erasure ledger with the refusal check. With ClickHouse alone, the refusal check reads
the refusal scopes of every user of the page in the statement that reads the erasure
ledger, and sends one more statement for the page when any of those users holds a
deletion, two more when a scope holds a deleted text longer than eight tokens. Under the
Postgres memory authority the ledger is read alone; the check then sends one statement
for the sizes of the scopes of every user of the page and, when a scope holds a
deletion, one statement for each 2,000 pairs of user and fingerprint, with at most one
round for anchors and one for passages, all on one pooled connection. The figures come
from `system.query_log`:

```sql
SELECT read_rows, read_bytes, query_duration_ms
FROM system.query_log
WHERE type = 'QueryFinish' AND position(log_comment, '<request id>') > 0
ORDER BY event_time_microseconds
```

## Search and ask

`memory.search`, `search.query` (the `loom_search` tool) and `memory.ask` answer from
what was recorded at another time when the request carries `known_as_of` or `as_of`.
`as_of_basis: "knowledge_time"` on `memory.search` and `memory.ask` reads `as_of` as a
record time, as `known_as_of` is; `stated_dates_only` works as on a read by key.

```bash
curl -sX POST http://localhost:7777/v1/memory.search \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"local","query":"when does the launch ship",
       "known_as_of":"<YYYY-MM-DD>T09:00:00Z"}' \
  | jq '{hits: [.results[] | {memory_key, matched_on, since, recorded_at}], coverage: .coverage.summary}'
```

The search reads the version history of the addressed namespace and nothing else:

1. **The set searched** is each key's newest version at the record time, in the
   request's scope, that today's search would serve in its status: one statement over
   `loom.memory_versions`, with the erasure fence applied in it. A key is left out when
   it was deleted since, when the version held was redacted, when an expiry anonymized
   that version or a later one, when any of its versions is `high`, and when a
   consolidation wrote it.
2. **Two legs rank the set.** The vector leg orders the stored vectors of the keys
   whose text is unchanged since, by distance to the query: a vector is kept only for a
   key's current text, so a key edited since has none for its old text. The words leg
   scores the first 2,048 characters of each version's text against the query's words.
   The two orders are fused by reciprocal rank. `search_mode` `semantic` or `lexical`
   keeps one leg.
3. **The guards of a read by key** then judge the candidates in rank order: the head
   check, the retention window, the rule of the two clocks and the refusal check. A
   candidate they turn down is not a hit, and the coverage counts it as a read of that
   key does.
4. **The block** caps the rows of one key and keeps the key's newest row, as a search
   with no time field does ([paging](./search-and-ask.md#paging)). The cap reads the
   candidates the rule kept, before any text is read, so about a world time the newest
   row is the one valid then. `candidates_total` counts those candidates, plus the
   fused candidates the guards did not judge. A row of the block that the guards
   turn down once its text is read (the erasure fence hides it, or its version has left
   the history) takes none of the `top_k` places: the next kept candidates are served
   in its place, from one further read of at most `top_k` of them.
5. **A key whose history is behind its row** is no candidate, since the legs rank
   versions of the history. One statement reads the rows in the request's scope that the
   history holds no version of, at most 1,000 of them, and the coverage lists `pending`
   with their number. Under the Postgres memory authority it reads ClickHouse's copy of
   the rows, so a key whose first write is a parked delivery is not counted.

Each hit carries, beside the fields of a hit of today's search:

| Field                                                   | Meaning                                                                                              |
| ------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `matched_on`                                            | `vector` (the stored vector of a text unchanged since) or `words`. A `words` hit has `similarity` 0. |
| `version`, `recorded_at`, `actor`                       | The version served, when it was recorded and who wrote it.                                           |
| `since`, `superseded_at`                                | `current` when the key still holds that text, else `changed` and when the next version replaced it.  |
| `valid_from`, `valid_to`, `valid_basis`, `status_dated` | When the content holds and whether its writer stated it, as on a read by key.                        |
| `withheld`                                              | `refused` on a hit whose text a later deletion withholds; its `content_excerpt` is empty.            |

Every field of a hit comes from the version row, never from today's row.

The answer's `coverage` has the shape described above, and three things are particular
to a search:

- `todays` is `["ranking", "vectors", "access"]`: the order is computed with today's
  vectors and embedding model, and the caller's grants are checked as of now. Naming
  them leaves `complete` as it is.
- `kinds` names `shared` at level `exact`, with `retained_from` where the history of
  the namespace's shared copies starts, and every kind the op returns with no time
  field and does not read at another time at level `none`, with the reason
  `this search does not read this kind at a past time`: documents, conversations and
  tracker records on `search.query`. A read of the kind itself may answer at another
  level. The coverage sentence says that only this namespace was searched.
- The gap `cut` means candidates ran out before `top_k` hits were found although more
  may match, or the query could not be embedded and the words leg answered alone
  (`degraded` names the provider). It is listed for the kind whose candidates may be
  missing: `memory` for the private rows, `shared` for the shared copies. The two kinds
  are judged apart, so `cut` is also listed for a kind when one of its candidates the
  search did not judge ranks at or above the last hit, and when a leg returned as many
  candidates of the kind as it may and a candidate it ranked after them could score,
  from that leg alone, what the last hit scores. A candidate that only the vector leg
  returned is scored by its vector rank alone, and one that only the words leg returned
  by its words rank alone, although the leg that left it out may rank it just past its
  limit. The gap does not answer for what a candidate's vector rank and words rank
  together would place among the hits, whether one leg returned it or neither did.

**One namespace.** `namespace_scope: "all_mine"` is refused beside a time field.
`search.query` with a time field and no `namespace_scope` reads the addressed namespace
only; over MCP, `loom_search` with a time field does the same.

**Shared copies.** A search at a record time also returns the copies the namespace
shared then, as a search with no time field adds today's, and `scope: "shared"` returns
those copies alone. A shared hit carries the agent `_shared`, the version that was
current at the time asked, who promoted it as `actor`, and `since`: `current` while that
version is still the shared copy, `changed` when the key was promoted again since
(`superseded_at` says when), `deleted` when the copy was demoted since. A demote records
no request to remove content, so the copy of then is served. With `as_of` and no
`known_as_of` the record time is now, and the copies are today's: a shared copy has no
validity columns.

The text comes from `loom.shared_versions`, which keeps every row written to
`loom.shared` once the table exists; `retained_from` on the `shared` kind is the time of
its first row in the namespace. Two gaps name what that history cannot answer for:

- `before_retained_history` with no count when the time asked is before that first row,
  and no copy is served; with a count, the number of live copies that were shared at the
  time asked and have no row in the history, because they were promoted before it began
  and not since.
- `pending` with a count: the copies whose current row has not reached the history. A
  key that was demoted at the time asked is counted too while its current row is live
  and above the history's newest row of it, and the history holds no row of it after
  that time: the rows missing may hold a promote at or before that time. A copy stays
  counted, and unserved, after an erasure removed a later version of its key: the
  erased version's current row stays above the history's newest row of the key, as a
  demote the history has not received does, and a read does not tell the two apart. The
  answer then reads incomplete although the copy of the time asked could be served.

A copy counted in a gap is not served: its text at the time asked cannot be proved. A
copy promoted before the history began and promoted again after the time asked is
neither served nor counted, since no row held shows that it was shared then.

The guards of a read of the past apply. A copy whose text matches a refusal is a hit
with no text (`withheld: "refused"`), and so is a copy whose record of the rows it was
promoted from names no user Loom can check a refusal for. A copy a redaction scrubbed is
no hit and takes none of the `top_k` places: the next ranked copy is served.
`candidates_total` counts the ranked copies, less each one read that the history no
longer serves. A copy that is not served does not reduce the number of private rows the
search judges.
While an erasure that may reach the namespace is unfinished no shared copy is served,
whoever it was promoted from, and the answer states the shared copies as for a namespace
that shares nothing: no gap of theirs and none of them in `candidates_total`. The private
hits keep the `rank_score` of the ranking the copies took part in. A request that requires
a tag, or filters by run, user or session, returns no shared copy: a copy lies under no
user and carries no tag, so `exclude_tags` leaves every copy in. A read by key
(`memory.get`, `memory.get_by_id`, `memory.bulk_get`, `memory.list`) returns no shared
copy with a time field, as without one, and names `shared` at level `none` with the reason
`this op reads no shared copy`. `loom history search --shared` searches the copies alone
and marks each `(shared)` after its key; the dashboard's Recall page labels a shared hit
**Shared copy**.

**One ranking.** The options that shape today's ranking (recipes, rerankers, boosts,
the graph and summary legs, paging) are not read. An option the search cannot honour
exactly is refused with `PAST_TIME_UNSUPPORTED`: `namespace_scope: "all_mine"`,
`page`, `legs` with `sessions`, `bodies` `unit` or `source`,
`entity_filter`, a hard `category`, `quality_filter`, `min_similarity`,
`min_body_chars` and `source_span_chars`, and on `search.query` a `sections` list
without `memory` and the literal filters (`contains`, `match: "all"`, `uri_prefix`).
`memory.search_trace` refuses a time field: it scores today's
vectors.

**`memory.ask`** writes its answer from the hits of that search alone: no knowledge
document, typed record, precedent or cached answer is read, and none is written. With
no hit, or with the text of every hit withheld, it abstains without calling a model.
`source` is `synthesized`, `retrieval_only` or `abstained`.

**`search.query`** returns the memory section alone; its other sections are empty and
`coverage`, at the top of the answer, names them. The text of a `loom_search` result
starts with the coverage sentence.

A search at another time counts no recall, credits nothing, parks no page and reads no
cache. It leaves what today's search leaves as the record of a read: the receipt of
each hit served with its text and one exposure-ledger row.

`loom history search QUERY --namespace <ns> --known-as-of <time>` prints one line a hit
and the coverage sentence last; `--answer` asks `memory.ask` and prints the answer above
the hits.

The budget of one search at another time is the 95th percentile of today's search of the
same rows plus 1.5 s.

A search at another time costs about twice a search of today. Each of the two legs
computes the set searched, an aggregation over every version row of the namespace at or
before the time asked: ClickHouse builds the set of an `IN` once for each statement, so
the legs, which run at once, do not share it. The statement that reads the rows the
history holds no version of runs after the hits are judged and reads the rows and the
version rows of the request's scope once: 1,650,896 rows, 48.7 MB and 40.1 MB of memory
in 456 ms on a scope of 150,000 keys with ten versions each, and 2,750,896 rows, 82.0 MB
and 42.8 MB of memory in 625 ms on 250,000 keys, measured with the list's figures above.
Its rows and its version rows count together against the limit on a caller-shaped read.

A burst of searches at another time is admitted like any other requests and takes in
proportion to that cost. The bound is three times: the burst takes at most three times
what the same burst of today's searches takes, and today's searches beside it take at
most three times what they take beside that burst.

`tests/integration/test_past_time_search_scale.py` asserts the budget and both bounds of
a burst of twenty, on 5,000 keys with ten versions each unless `LOOM_PAST_TIME_KEYS`
names another count, and prints the figures of the machine it runs on:

```bash
LOOM_PAST_TIME_KEYS=5000 pytest tests/integration/test_past_time_search_scale.py -m slow -s -p no:randomly
```

## Changes between two times

`memory.changes` lists the keys whose newest version differs between two record times,
with the kind of each change (`added`, `revised`, `retired`, `deleted` or `restored`),
the two versions and no text. Its `coverage` block has the shape described above, and
`counts` holds the changed keys of each kind over the whole window on every page
([what changed between two times](./history-and-provenance.md#what-changed-between-two-times-memorychanges)).
`memory.history` takes `since`, `until` and `cursor` to page one key's revisions in a
period.

## Skills and guides

What an agent did at a past time depended on the skill it was served and on its
namespace's guide as much as on its memories. `skill.get` and `namespace.guide_get`
take `known_as_of` and answer which revision was in force then. Both kinds have one
clock, the record time, so neither takes `as_of`.

| Operation             | Answers at `known_as_of`                                 | Recorded to     |
| --------------------- | -------------------------------------------------------- | --------------- |
| `skill.get`           | The revision of a namespace's skill published then       | the second      |
| `namespace.guide_get` | The guide revision that was current then, cleared or not | the millisecond |

Both answers carry `since` (`current` when that revision is still the one in force,
`changed` when it is not), `superseded_at` (when it stopped being in force, null while
`current`) and `coverage`. The block names the kind read (`skills` or `guides`) at
`exact` with `retained_from`: the first stored act of the skill (for a caller who may
not write to the namespace, the oldest `publish` of a revision they may read), or its
newest delete when that is later, or the first stored revision of the guide. Every other
kind is at `none`. A read by `revision` is today's read and carries none of these
fields.

- **A skill.** The acts recorded by the time asked are folded by the rule that decides
  what is served today, so the answer is the revision a session was served then.
  `recorded_at` is when it was published. Its text is under `content` and `files` only
  while it is still the published revision; otherwise it is under `unserved_content`
  and `unserved_files`, as text to read and never to follow
  ([read a skill](../skills.md#read-a-skill-as-it-was-served-at-a-time)). `state` and
  `revision_state` are today's, and the block's `todays` says so. Nothing published
  then answers `found: false`. A time before the skill's newest delete lists
  `before_retained_history`, since the rows a delete removes cannot be told from rows
  that never were. Until they are removed, a revision deleted since answers
  `found: false` with `since: "deleted"`. Its text is returned at no time.
  `open_draft` is null, and `history` holds the acts recorded by the time asked.
- **A guide.** The answer is the newest revision written by the time asked, with
  `updated_at` as its record time. A revision that cleared the guide answers
  `found: false` with its number.
- **Access is today's.** A caller who may not write to the namespace reads a revision
  at a time only where a read by its number would answer it today: a skill that serves
  nothing now, a draft and a rejected revision answer as a skill that does not exist,
  with the block of a skill that holds no history.
- **Gaps.** A time before the first stored act or revision lists
  `before_retained_history`: rows a delete or an erasure removed cannot be told from
  rows that never were. An act stamped in the second asked, or a guide revision in the
  millisecond asked, is counted and listed as `below_precision` with `count: 1`, since
  it may have been written just after the time asked. For a caller who may not write to
  the namespace, the acts listed are those that decide what is served, such as a
  `publish` or an `archive`, and the delete the block is dated from; a save, a reject
  and any other delete are listed to the namespace's writers alone. A time inside the
  settle window lists `pending`.
- **Erasure.** While an erasure of the namespace is unfinished, and after it, both
  reads answer as a namespace that holds neither.
- **Refusals.** `known_as_of` with a non-zero `revision` answers `AS_OF_AMBIGUOUS`; a
  time after now `KNOWN_AS_OF_IN_FUTURE`; `kind: "builtin"` with `known_as_of`
  `PAST_TIME_UNSUPPORTED`, since a built-in skill is the serving build's file and has
  no recorded history. `skill.list` and `namespace.guide_history` take no time field.

A read at a time notes a read receipt only when it answers the text the skill serves
now. `loom history get --skill <name> --namespace <ns> --known-as-of <time>` and
`loom history get --guide --namespace <ns> --known-as-of <time>` print the revision,
whether it changed since, its text (a skill's under "not served now" when it is) and the
coverage sentence last. In the dashboard, a skill's page and the guide dialog show
"As recorded at": with a time set they show the revision of then, read-only, with
"changed since" or "removed since".

## Documents

`knowledge.get` and `knowledge.search` take `known_as_of` and answer from the chunks
of the ingestion that was live then. Documents have one clock, the record time, so
neither takes `as_of`. `knowledge.get` also takes `revision`, which answers one
ingestion by its number and is not combined with a time
([reading a document at a past time](../knowledge.md#reading-a-document-at-a-past-time)).

| Operation          | Answers at `known_as_of`                                  | Block              |
| ------------------ | --------------------------------------------------------- | ------------------ |
| `knowledge.get`    | The document's passages of the ingestion live then        | `history_coverage` |
| `knowledge.search` | The best passages among those live then, in one namespace | `coverage`         |

- **Levels.** A document not written since the time asked is answered whole
  (`as_recorded: "exact"`). One written since is `identified`: the passages recorded
  then, with today's title, description, tags and metadata, since the full text and the
  row of an earlier ingestion are not stored. A mirrored copy keeps no history: it
  answers `found: false` with the kind at `none`.
- **Ranges and pages.** On an exact answer `lines` and `chars` serve that span of the
  text, and a reply budget pages it as it pages a read of today, each `cut.next`
  carrying the same `known_as_of` or `revision`. An identified answer holds passages, not
  one text: `lines` or `chars` is refused with `PAST_TIME_UNSUPPORTED`, and a reply budget
  serves the passages a whole passage at a time, `cut.next` naming the passages served.
  A document written again between two pages can turn an exact answer identified: a
  `lines` or `chars` continuation is then refused, and the read starts again without
  them.
- **What is today's.** `todays` names `access` on every answer; `title`, `description`
  and `tags` on a `knowledge.get` of passages of an earlier ingestion of a document live
  now; `title`, `tags`, `ranking` and `vectors` on a search, which ranks with the model,
  the statistics and the reranker in use now.
- **Gaps.** `todays` counts the answers whose text is an earlier ingestion's.
  `before_retained_history`: the time is before the namespace's oldest stored
  ingestion. `retention_window`: the time is older than the chunk retention window,
  the audit log's, or, in a namespace that holds a document of class `imported`,
  the time a replaced version of such a document is kept
  (`LOOM_KNOWLEDGE_RETIRED_VERSION_PURGE_SECONDS`, seven days by default), so a chunk
  or a restore's record of then may be gone.
  `below_precision`: a retirement is stamped in the second asked, the precision a
  retirement is recorded to; a delete a restore undid since counts by the restore's
  record. `knowledge.get` lists it only when a retirement decides the answer: a
  document whose row, live or deleted, was stamped at or before the time asked is
  answered from that stamp, which is exact. `not_recorded`: a document in the answer
  was restored after the time asked with no recorded delete time (`restored_since` on
  the document or the hit), so it may have been deleted then. `cut`: more restore
  records follow the time asked than one read takes, or a search left out a document
  whose passages of then are stored under another embedding model (below). `pending`:
  the time asked is inside the settle window, or, on a read by `revision`, the record
  time of the ingestion that answers is.
- **Another embedding model.** A search reads the passages stored under today's
  embedding model. When an ingestion live at the time asked is stored under another
  model alone and a hit of it would be served, the block lists `cut`, and its sentence
  says that documents live then hold passages under another embedding model. An
  ingestion stored under today's model too, as a moved document's can be, is one the
  search reads and lists nothing. The ingestion is judged as a hit is: it is inside the
  request's filters, and its document is live now, was not deleted at the time asked, is
  no withheld copy and is under no unfinished erasure. After `LOOM_EMBEDDING_MODEL`
  changed, a search at a time before a document was written again under the new model
  does not find that document, and `loom rechunk --apply` does not change that, since it
  writes a new ingestion. The gap names no document and carries no count:
  `knowledge.list` gives the addresses of the namespace's documents, and `knowledge.get`
  with the same `known_as_of` reads each as it was, since it reads an ingestion's
  passages under whichever model stores them. One search judges at most 256 ingestions
  with passages under another model, those stored under today's model too included; when
  it left none of them out and more follow, the block lists `cut` in the words of a read
  cut at its bound.
- **Deleted and restored.** A document deleted at the time asked answers
  `found: false`, and so does one whose delete was undone later: the record a
  `knowledge.restore` writes holds the delete time and the version it restored. A
  document deleted since is read by its address (`since: "deleted"`) and is not found
  by a search.
- **Erasure.** A chunk an erasure stamped is never returned, and while an erasure that
  may cover a document is unfinished the document answers as one that does not exist.
- **Withheld copies.** A copy of an assigned source nobody verified within the bound is
  never returned, whatever it served at the time asked: `knowledge.get` with
  `known_as_of` or `revision` answers `found: false`, as at an address that holds
  nothing, and a search at a time leaves the copy out
  ([copies of a connection nobody verified](../../architecture/document-sources.md#copies-of-a-connection-nobody-verified)).
- **Refusals.** `known_as_of` with `revision` answers `AS_OF_AMBIGUOUS`; either with
  `include_superseded` `VALIDATION_FAILED`; a time after now `KNOWN_AS_OF_IN_FUTURE`;
  `as_of` `PAST_TIME_UNSUPPORTED`. A search at a time reads one namespace in relevance
  order: `namespaces`, `namespace_scope: "all_mine"`, `order: "recent"`, a `cursor` and
  `live_sources` answer `PAST_TIME_UNSUPPORTED`.

A read at a time leaves the receipt today's read leaves and writes nothing else.
`loom history document` and `loom history search --documents` print these answers with
the coverage sentence last.

## Typed records and definitions

`memory.record.query` takes both time fields and reads the records' version history, not
the current records. With `known_as_of` it returns the records the query with no time
field returned at that record time. With `as_of` it returns, for each logical key, the
record that applied at that world time: among the records that had started by then
(`valid_at`, or the time the record was first written when it states none), the one
first written last decides the key. It is served while it holds: its status is `active`
or `superseded`, and its `valid_to` is empty or after the time asked. A time equal to
`valid_to` is outside the record. A `rejected` or tombstoned record that decides a key
serves nothing, and no older record of the key comes back. A record written with no key
is its own logical key. Filters and predicates select as they do with no time field.

Each row is the version row chosen and carries `version`, `recorded_at`, `since`
(`current`, `changed` or `deleted`) and `superseded_at`, and under `as_of` its
`valid_basis` (`stated` or `first_write`). The coverage block names the memory kind at
`exact`, lists `before_retained_history` for a record time before the namespace's first
record version and `pending` inside the settle window, and under `as_of` counts the rows
that state no date under `date_not_stated`. An answer that holds a record is never before
the retained history, so by default the read asks where the record history starts only
for an empty answer. With `LOOM_PAST_TIME_RETAINED_FROM=true` every read asks and reports
it as `retained_from` ([coverage](#coverage)). A record an erasure removed is not
returned at any time: the erasure deletes its version history, a read that runs during
the erasure drops the records it may reach, and a record whose current row is gone or
was tombstoned in place is dropped. A redaction of a decision deletes its record, and no
other record stands in for it.

`memory.definitions.list` takes `known_as_of`. It lists the definitions the namespace
shared at that record time, from the history of shared copies, and grades each against
its source as the memory history held it then, with the rules that grade today's list.
A source labelled `high` in any version is `high` at every record time, as for every
read of the past, so a definition whose source was labelled `high` after the time asked
reads `lapsed` at that time too, with `sensitive` when no other reason lapses it first.
The coverage block names shared copies and memory at `exact`; a time before the first
shared version of a definition lists nothing and names `before_retained_history`. A copy
an erasure
removed or a redaction scrubbed is not listed or counted, nothing is listed while an
erasure that may reach the namespace is unfinished, and a copy whose text its writer
deleted since is listed by its key with no term and no verdict.

`loom history list --records <schema> --namespace <ns>` with `--known-as-of` or
`--as-of` prints one line a record, and `--filter FIELD=VALUE` keeps the records whose
field holds that text. `loom history list --definitions --namespace <ns> --known-as-of
<time>` prints one line a definition and their count against the ceiling. Both print the
coverage sentence last, and exit 3 with `--fail-incomplete` when the answer is not
complete.

## Reads that filter today's state by a date

Four graph reads and one tracker read take `as_of` and keep no history. Each answers
from today's state and says so in the block it returns when the field is sent.

- `facts.list`, `facts.related`, `facts.traverse` and `facts.path` filter today's graph
  to the edges valid at `as_of`. The block names the graph at `today_only`, lists the gap
  `todays`, and is never complete.
- `tracker.duplicate_check` takes only items created before `as_of` as candidates, each
  with its open or closed state then. The block names the tracker at `identified` and
  lists `ranking`, `vectors`, `access` and `title` as today's. An empty `as_of` is now
  and returns no block.

None of the five has `known_as_of`: sending it is refused with `PAST_TIME_UNSUPPORTED`.

Every operation whose request has a time field returns the coverage block when the field
is sent, with three exceptions. `namespace.rollback` is a write whose `as_of` is the time
it restores to, `memory.search_trace` refuses every time field, and the `as_of` of
`code.changed_paths` is a commit, not a time. Every other operation refuses the three
field names.

## What can be answered

`namespace.history_coverage` (viewer) says what a read of a namespace at another time
can answer for, before any content is read. Its answer holds no key, no value and no
identifier of a row.

- An instant: `known_as_of`, `as_of`, both, or neither. Neither asks about now. The
  answer's `coverage` states what holds for the whole namespace, as the block of a
  `memory.get` or a `memory.list` at the same scope and time states it: the same clock,
  instants, precision and retention window, and the gaps `before_retained_history`,
  `retention_window` and `pending`. A gap that one key or one page decides (`cut`,
  `date_not_stated`, `below_precision`, a key that is `not_retained` or whose history is
  behind) is listed by the read of content alone, so that read may be incomplete where
  this answer is complete. `kinds` names every kind of content, `retained_from` of
  memory is always read, and `valid_basis` is null, since no answer is counted.
- A period: `since`, with `until` defaulting to now, both record times. `coverage` is
  the block at `until`, `coverage_start` the block at `since`, and `changes` holds the
  counts of `memory.changes` for the same bounds: `added`, `revised`, `retired`,
  `deleted` and `restored`. `memory.changes` lists `before_retained_history` in its one
  block when `since` is before the history; here that gap is in `coverage_start`.

A request names an instant or a period. `until` without `since`, `since` beside
`known_as_of` or `as_of`, and an `until` at or before `since` are refused with
`VALIDATION_FAILED`; a record time after now with `KNOWN_AS_OF_IN_FUTURE`.

Each kind is answered at one level:

| Kind            | Level        | Why the level is not exact                              |
| --------------- | ------------ | ------------------------------------------------------- |
| `memory`        | `exact`      |                                                         |
| `shared`        | `exact`      |                                                         |
| `documents`     | `identified` | the passages recorded then, with today's title and tags |
| `skills`        | `exact`      |                                                         |
| `guides`        | `exact`      |                                                         |
| `receipts`      | `none`       | this kind is not read at a past time                    |
| `graph`         | `today_only` | the graph is read as projected today                    |
| `conversations` | `none`       | this kind is not read at a past time                    |
| `code`          | `none`       | this kind is not read at a past time                    |
| `tracker`       | `none`       | this kind is not read at a past time                    |

`exact` is the content held then; `identified` is the items held then with some of
today's content; `today_only` is today's state; `none` means no read of the past reads
the kind. A kind at `none` is not a gap and does not make the block
incomplete.

`retained_from` of `skills` is when the namespace's oldest stored act on a skill was
recorded, of `guides` when its oldest stored guide revision was written, and of
`documents` when its oldest stored ingestion was recorded: one aggregate each, with no
text. A caller who may not write to the namespace is dated from
the oldest `publish` act, since the time of a draft is its writers' to read. A caller
who may not read the namespace is given neither.

The bounds and the counts are read under the caller's read scope: a token bounded to
one user learns where that user's rows start, not where the namespace's do. While an
erasure that may reach the namespace is unfinished, the answer is the one the
namespace gives without the rows the erasure may reach, and nothing in it says an
erasure is pending. The op writes nothing: no receipt, no exposure-ledger row and no
usage event.

An instant reads the oldest version of the namespace, one aggregate over its version
range: on 250,000 keys with ten versions each it answers in 108 ms at the median and
187 ms at the 95th percentile, inside its 500 ms budget. A period adds the counts pass
of the change list and is held to that list's budget of 1.5 s.

```bash
LOOM_PAST_TIME_KEYS=250000 python -m pytest tests/integration/test_history_coverage.py -m slow -s
```

`loom history coverage --namespace <ns>` prints one line a kind, what the answer would
leave out, for a period the counts, and the coverage sentence last; `--fail-incomplete`
exits 3 when the block, or either block of a period, has a gap. In the dashboard, the
time control of the Memories page and of a memory's **History** section asks this
operation when a time is chosen, before the page reads content, and shows its sentence
until the content answer's own block arrives. Its popover lists the kinds and the
gaps, and for a time before the retained history it offers **Earliest recorded**, which
sets "As recorded at" to the start of the history.

## Refusals

| Code                    | When                                                                                                                                                                                                                                                                                                                                         |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `PAST_TIME_UNSUPPORTED` | A time field on an op that has none, over HTTP or MCP. `unsupported_args` names it.                                                                                                                                                                                                                                                          |
| `PAST_TIME_UNSUPPORTED` | A time field with `follow`, `if_version` or `include_recall_breakdown` on `memory.get`, or with a `chunk:` key.                                                                                                                                                                                                                              |
| `PAST_TIME_UNSUPPORTED` | A time field on `memory.list` with `offset`, `sort_by: score`, `quotas`, `count_only`, `known_version`, `include_tombstoned`, `contains`, `instruction_state` or `marker`.                                                                                                                                                                   |
| `PAST_TIME_UNSUPPORTED` | A time field on a search or an ask with an option [only today's state answers](#search-and-ask), and any time field on `memory.search_trace`.                                                                                                                                                                                                |
| `PAST_TIME_UNSUPPORTED` | `known_as_of` on `skill.get` with `kind: "builtin"`.                                                                                                                                                                                                                                                                                         |
| `AS_OF_AMBIGUOUS`       | `known_as_of` with a non-zero `revision` on `skill.get` or `namespace.guide_get`.                                                                                                                                                                                                                                                            |
| `PAST_TIME_UNSUPPORTED` | `known_as_of` on `knowledge.search` with `namespaces`, `namespace_scope: "all_mine"`, `order: "recent"`, a `cursor` or `live_sources`.                                                                                                                                                                                                       |
| `PAST_TIME_UNSUPPORTED` | `lines` or `chars` on a `knowledge.get` at a past time that answers the passages of an earlier ingestion (`as_recorded: "identified"`).                                                                                                                                                                                                      |
| `AS_OF_AMBIGUOUS`       | `known_as_of` with `revision` on `knowledge.get`.                                                                                                                                                                                                                                                                                            |
| `AS_OF_AMBIGUOUS`       | `version` with `known_as_of` or `as_of`.                                                                                                                                                                                                                                                                                                     |
| `KNOWN_AS_OF_IN_FUTURE` | A record time after now, `since` and `until` of `memory.changes` and of `namespace.history_coverage` included.                                                                                                                                                                                                                               |
| `VALIDATION_FAILED`     | `stated_dates_only` with no time field; a `cursor` with no time field, or with a scope, time field or filter other than the ones it was issued for; an `until` at or before `since` on `memory.changes` or `namespace.history_coverage`; on `namespace.history_coverage`, `until` without `since`, or `since` with `known_as_of` or `as_of`. |

A read of the past writes nothing: it counts no recall and refreshes no expiry.
`memory.bulk_get` with a time field reads each key under the identity the request names,
without the fallback to the user's other sessions that today's read applies.

## Python

With a time field, `get` and `get_by_id` return the whole answer and never `None`, so
the verdict and the coverage are always there to read.

```python
answer = await agent.memory.get("customer/4812/plan", known_as_of=moment)
if answer["verdict"] == "value":
    print(answer["value"], answer["since"])
if not answer["coverage"]["complete"]:
    print(answer["coverage"]["summary"])
```

`list` takes the same time fields and `cursor`:

```python
page = await agent.memory.list(prefix="customer/", known_as_of=moment)
while True:
    for entry in page["entries"]:
        print(entry["memory_key"], entry["verdict"], entry["since"])
    if not page.get("next_cursor"):
        break
    page = await agent.memory.list(
        prefix="customer/", known_as_of=moment, cursor=page["next_cursor"]
    )
```

`loom history list --namespace <ns> --known-as-of <time>` prints a page with its
coverage, `--all` follows the cursor to the end, and `--fail-incomplete` exits 3 when
the answer has a gap.

`search` and `ask` take `known_as_of`, `as_of` and `stated_dates_only`. The search
result carries `coverage`, and each hit `matched_on`, `recorded_at` and `since`:

```python
hits = await agent.memory.search("when does the launch ship", known_as_of=moment)
for hit in hits:
    print(hit.memory_key, hit.matched_on, hit.since, hit.content_excerpt)
print(hits.coverage["summary"])

answer = await agent.memory.ask("when does the launch ship", known_as_of=moment)
print(answer["answer"], answer["coverage"]["complete"])
```

## What a run was served

`run.reliance` with `include_content` returns, for each revision a run was served, the
text the history holds of it beside what the item says today
([what it was served, as it was then](../runs.md#what-it-was-served-as-it-was-then)).
Its `coverage` has the record clock, `known_as_of` the instant of the call with
`record_defaulted: true`, and these kinds:

| Kind        | Level                                                                 | Gaps                                                                                                                                    |
| ----------- | --------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `receipts`  | `identified`                                                          | `before_retained_history` (no receipt at or before the run's start), `not_recorded` (no served item, or reported and never read), `cut` |
| `memory`    | `exact`, or `identified` when a revision matched by `nearest_version` | `retention_window`, `not_recorded` (revisions with `match: "none"`), `cut`                                                              |
| `documents` | `identified`                                                          | `not_recorded`, `cut`; the title, tags and access are today's                                                                           |
| `skills`    | `exact`                                                               | `not_recorded`                                                                                                                          |

The three content kinds are listed only with `include_content`. `complete` is true only
when no gap is listed. The removal rules above apply to each text: an erased key
answers as one the history never held, a redacted version is its marker, and a `high`
key's text is read by key alone. `run.list` with `served_key` carries the `receipts`
kind.

## A client checks the coverage

Every SDK raises when a request with a time field gets an answer whose `coverage` has
no `clock`, the field a read of another time always sets:
`PastTimeNotAnswered` in Python and TypeScript, `Loom::PastTimeNotAnswered` in Ruby,
`Error::PastTimeNotAnswered` in Rust, and an error with code `PAST_TIME_NOT_ANSWERED` in
Go, Java and .NET. A block without `clock` covers today: `search.query` answers one on
every request. A server that does not read the time fields, such as an older build
during a rolling upgrade, serves today's row and names the field in `ignored_args`; the
check keeps that row from being read as the answer for the time asked. The error is
retryable. `namespace.rollback` and `memory.search_trace`, whose answers have no
`coverage` block, are not checked, and neither is `tracker.duplicate_check`, whose `as_of`
is a string that is empty for now. The Java and .NET clients take the two time fields on their
typed `get` and reach every other op through their generic call. The Python client
applies the same check to `run.reliance` sent with `include_content`, `keys` or
`request_id`, and to `run.list` sent with `served_key`.

Search over another time is described in
[validity time](./writing.md#validity-time-valid_at-and-valid_to); the version list of
one key is in [history and provenance](./history-and-provenance.md#versions-memoryhistory).

In the dashboard, the Memories page lists the namespace at another time and the
**History** section of a memory reads the key at another time: see the Memories row of
[the pages](../dashboard.md#the-pages). The records of a schema, under **Structure**
in Settings, take the two times and mark each record with what happened to it since. The
graph explorer shows, under its date, that the graph is today's filtered by that date,
with the coverage sentence of the walk or path shown.
