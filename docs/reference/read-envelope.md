# Read envelope

The read envelope is the set of fields a read answer uses to state what it covered, which
request options it served differently, where it was cut and the one call that reads the
rest. Each field keeps one name, type and meaning on every answer that carries it. An
answer carries only the fields its op has adopted, which the op's entry in the
[operations reference](operations.md) lists: the answers about another time carry
`coverage`, and `search.query`, `knowledge.search`, `memory.search` and `context.pack`
always do. This page lists the fields, the coverage block and its vocabularies, the
summary sentence, the evidence fields every document hit carries, the reply budget, and how
`render_next` renders a continuation for each transport.

## Envelope fields

| Field                     | Type                    | Meaning                                                                         |
| ------------------------- | ----------------------- | ------------------------------------------------------------------------------- |
| `coverage`                | object or null          | What the read covered and what it may leave out ([coverage](#coverage)).        |
| `applied`                 | list of objects         | Request options served differently from how they were asked.                    |
| `truncated`               | boolean                 | The answer was shortened.                                                       |
| `cut`                     | object or null          | Where the reply was cut, what it left out and the call that reads the rest.     |
| `ignored_args`            | list of strings or null | Request fields this server does not read.                                       |
| `namespaces_unread_count` | integer or null         | How many namespaces the caller may read that the read did not. Never the names. |
| `set_changed`             | boolean or null         | The set a continuation reads changed since its first page.                      |

An `applied` entry:

| Field       | Meaning                                                                                                               |
| ----------- | --------------------------------------------------------------------------------------------------------------------- |
| `field`     | The input field.                                                                                                      |
| `requested` | The value the request sent.                                                                                           |
| `served`    | The value the read used.                                                                                              |
| `setting`   | The setting that bounded it, when one did, by its settings field name, such as `knowledge_live_search_timeout_max_s`. |
| `reason`    | Why it was served differently, as a code, such as `no_query`.                                                         |

`cut`:

| Field       | Meaning                                                                                                   |
| ----------- | --------------------------------------------------------------------------------------------------------- |
| `reason`    | `deadline`, `cap`, `limit`, `hub`, `nodes`, `reply_budget` or `transport_ceiling`.                        |
| `dropped`   | Items left out.                                                                                           |
| `clipped`   | Items served in part.                                                                                     |
| `remaining` | Items still to read, when known.                                                                          |
| `next`      | The call that reads the rest ([continuation](#continuation)). Absent when the connection cannot reach it. |
| `next_live` | The call that reads the rest of the live results.                                                         |

## Coverage

A block with `clock` set answers a read of another time: it carries the past-time fields
listed in [past-time reads](../features/memory/past-time-reads.md#coverage), and adds a
field of this table only when the field is set. A block without `clock` answers a read of
the present and always carries `complete`, `legs`, `sources`, `withheld`, `trimmed` and
`summary`; the other fields appear when set.

| Field                 | Meaning                                                                                                                                                                   |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `complete`            | True exactly when every selected leg was searched, every listed source is current, no source is named in `connect_to_read` or `source_withheld` and nothing was withheld. |
| `legs`                | One entry per corpus or source the read searched ([legs](#legs)).                                                                                                         |
| `sources`             | The sources the read drew on and how current each copy is ([sources](#sources)).                                                                                          |
| `sources_current`     | How many current sources the summary view left out of `sources`.                                                                                                          |
| `sources_more`        | How many more sources that are not current the summary view left out.                                                                                                     |
| `withheld`            | Items held back, counted by reason ([withheld and trimmed](#withheld-and-trimmed)).                                                                                       |
| `trimmed`             | Items a request option left out, counted by reason. A trim never makes the answer incomplete.                                                                             |
| `gaps`                | What a read of another time leaves out.                                                                                                                                   |
| `facet_counts_scope`  | Which items the answer's facet counts cover, such as the whole filter set.                                                                                                |
| `delegation`          | Set on a read a bot makes for a person under that person's delegation.                                                                                                    |
| `connect_to_read`     | Sources in scope the caller reads only once they connect and present their own account ([source notes](#source-notes-and-rechecks)).                                      |
| `source_withheld`     | Sources in scope an admin withheld until they acknowledge what the source exposes.                                                                                        |
| `rechecked`           | How many of the top hits the read rechecked live.                                                                                                                         |
| `recheck_unavailable` | The refs of served hits whose access could not be rechecked live. No view cuts it.                                                                                        |
| `source_notes_more`   | How many entries of `connect_to_read` and `source_withheld` the summary view left out.                                                                                    |
| `summary`             | The block in one fixed sentence ([summary sentence](#summary-sentence)).                                                                                                  |

Coverage counts only what the caller may read. A namespace the caller cannot read is
never named, and an item whose access list excludes the caller is counted nowhere.

### Legs

| Field                        | Meaning                                                                                                     |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `leg`                        | `memory`, `knowledge`, `profile`, `conversations`, `tracker`, `catalog`, `skills`, `live` or `live:<name>`. |
| `state`                      | The leg state below.                                                                                        |
| `reason`                     | A leg reason below, or the error code of a leg that failed.                                                 |
| `hits`                       | Hits the leg returned, when it reports them.                                                                |
| `ms`                         | Milliseconds the leg took.                                                                                  |
| `retry_after_s`              | Seconds until a rate-limited or broken upstream takes the leg's next call.                                  |
| `namespaces`                 | The readable namespaces a fan-out or scope limit concerns.                                                  |
| `namespaces_more`            | How many more names the summary view left out of `namespaces`.                                              |
| `held_back`                  | `{count, reason}`: hits held back behind a leading answer.                                                  |
| `vector`                     | `{namespace, method, skipped}` per namespace: the vector index method used, or why it was not.              |
| `rerank`                     | `{endpoint, state, reason}`: the second-stage reranker, `applied` or `skipped`.                             |
| `lexical`, `literal`, `tier` | How the leg's word, literal and tiered reads ran.                                                           |

A leg or a source leaves out its null fields. The documents leg's `lexical` says how its
keyword ranking scored: `exhaustive` (every posting or every chunk's text), `pruned` (the
postings that can reach the page) or `capped` (a sample of a namespace's postings, which
leaves the leg `partial` with `lexical_capped`); it is absent when no keyword ranking ran
([rank, then read rows](../architecture/clickhouse.md#rank-then-read-rows)). Its `literal`
says what the request's literal did: `filter` when every hit holds `contains`, `first` when
the literal leg ran and one of its matches leads the answer, `none` when it ran and none
leads, and `dropped` when it failed; it is absent when neither applied
([identifiers in the query](../features/knowledge.md#identifiers-in-the-query)).

| State          | Meaning                                         |
| -------------- | ----------------------------------------------- |
| `searched`     | The leg ran to the end.                         |
| `partial`      | The leg ran over part of its scope.             |
| `cut_off`      | The leg stopped at a bound, such as a deadline. |
| `rate_limited` | An upstream budget or breaker stopped the leg.  |
| `unavailable`  | The leg failed.                                 |
| `skipped`      | The leg did not run.                            |
| `refused`      | The caller may not read the leg.                |
| `not_found`    | The leg names nothing that exists.              |

| Reason                    | Meaning                                                             | Narrows |
| ------------------------- | ------------------------------------------------------------------- | ------- |
| `filtered_out`            | The request's filters leave the leg out.                            | yes     |
| `no_query`                | The leg needs words to search.                                      | yes     |
| `not_at_record_time`      | The leg has no past-time view.                                      | yes     |
| `identity`                | The leg needs a user or session.                                    | yes     |
| `order_recent`            | The leg is not used when ordering by date.                          | yes     |
| `audience`                | The leg is not readable by the audience.                            | no      |
| `not_permitted`           | The caller may not read the leg.                                    | no      |
| `deadline`                | The leg ran out of time.                                            | no      |
| `timeout`                 | The leg's call timed out.                                           | no      |
| `hits`, `bytes`, `series` | A result, size or series cap was reached.                           | no      |
| `breaker_open`            | Paused after repeated failures.                                     | no      |
| `fanout_limit`            | Too many namespaces; `namespaces` names the readable ones left out. | no      |
| `scope_ceiling`           | The scope is past its limit.                                        | no      |
| `not_configured`          | The leg is not configured.                                          | no      |
| `sources_unread`          | Source states could not be read.                                    | no      |
| `cards_unread`            | Source cards could not be read.                                     | no      |
| `lexical_capped`          | Very common words were ranked over a sample of the chunks.          | no      |
| `owner`                   | The live source is another person's connected account.              | yes     |
| `kind`                    | The live source's kind is not searched live.                        | no      |
| `budget`                  | The org ran too many live legs at once.                             | no      |
| `source_limit`            | The live source is past the limit of sources one search reads.      | no      |
| `registration_refused`    | The live registration failed its checks.                            | no      |
| `reach_unverified`        | The caller's access to the live source could not be verified.       | no      |
| `upstream_error`          | The live source answered with an error.                             | no      |
| `mapping_changed`         | The live source's tool changed and needs approval.                  | no      |

A leg `skipped` for a reason that narrows was left out by the request: it is listed, but
not selected, so it never makes the answer incomplete. A corpus the request did not ask
for is not listed.

| `held_back` reason      | Hits held back because                             |
| ----------------------- | -------------------------------------------------- |
| `home_fact_leads`       | a fact of the addressed namespace leads the answer |
| `tracker_verdict_leads` | a duplicate-check verdict leads the answer         |
| `loom_output`           | they quote Loom's own earlier output               |
| `below_precision_floor` | they rank below the memory precision floor         |

A leg's `held_back` counts every hit it held back, under the reason that led; the
answer's `trimmed` counts the same hits, `below_floor` for those under the precision
floor and `answer_first` for the rest.

These reads list one leg per corpus:

| Read                  | Legs                                                                               | States and reasons                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| --------------------- | ---------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `search.query`        | `memory`, `knowledge`, `profile`, `conversations`, `tracker`, `live`, those it ran | `partial` with `fanout_limit` (or `scope_ceiling` on memory) and the names left unread, with `lexical_capped` or `sources_unread` on `knowledge`, or with `timeout` on `live` when its own bound left sources unasked; `cut_off` with `deadline` when the search's deadline stopped the leg, `timeout` when its own bound did; `unavailable` with the error code; `skipped` with `filtered_out`, `identity`, `no_query`, `not_permitted` or `not_configured` |
| `conversation.search` | `conversations`                                                                    | `searched`, or `partial` with `fanout_limit` and the names left unread                                                                                                                                                                                                                                                                                                                                                                                       |
| `knowledge.search`    | `knowledge`                                                                        | `searched`, or `partial` with `fanout_limit` and the names left unread, with `lexical_capped`, or with `sources_unread` when the source states could not be read                                                                                                                                                                                                                                                                                             |
| `memory.search`       | `memory`                                                                           | `searched`, or `partial` with `fanout_limit` (or `scope_ceiling`) and the names left unread                                                                                                                                                                                                                                                                                                                                                                  |
| `context.pack`        | one per section the request asked for, in pack order                               | `searched`; `partial` with `sources_unread` on `knowledge`; `cut_off` with `deadline` for a section the pack's deadline cut; `unavailable` with the error code; `skipped` with `filtered_out` under `reviewed_only`, with `identity` on `conversations` and `runs` under a narrowed request, or with `no_query` for a section without the words it searches by                                                                                               |
| `skill.list`          | `skills`                                                                           | `searched`, or `partial` with `fanout_limit` and the names left unread                                                                                                                                                                                                                                                                                                                                                                                       |

The sections of `context.pack` are `skills`, `other_namespaces`, `working_memory`,
`profile`, `namespace_health`, `namespace_guide`, `mentor`, `memory_stack`, `memories`,
`procedures`, `knowledge`, `conversations` and `runs`, each listed under its own name when
the request asked for it. The `vocabulary` section has no leg: it reads the namespace's
own terms, not a search. A request narrowed to one user or session does not run
`skills`, `other_namespaces`, `namespace_health` or `mentor`, which are not listed, nor
`conversations` or `runs`, which are listed `skipped` with `identity`. A section without
the words it searches by is listed `skipped` with `no_query`: `memories` outside a startup
pack, `procedures` without a situation or a query, `knowledge` without a query, and
`conversations` without a query word long enough to index.

`search.query` lists the tracker leg only to a caller who reads a tracker namespace, or
skipped under `reviewed_only` or a token scoped below the namespace, which run no tracker
discovery; it lists the live leg only when the request asks for live sources ([unified
search](../features/unified-search.md#sections-the-deadline-and-coverage)).

### Sources

| Field            | Meaning                                                      |
| ---------------- | ------------------------------------------------------------ |
| `name`, `kind`   | The source and its reader.                                   |
| `mode`           | How it is read: indexed, a rolling window, cached or live.   |
| `state`          | `current`, `behind`, `not_syncing`, `paused` or `unknown`.   |
| `last_synced_at` | When the source last synced.                                 |
| `lag_bound_s`    | Seconds the source may go unsynced and still read `current`. |

`search.query`, `knowledge.search` and `context.pack` list the active sources of the
namespaces their documents leg read: a source shown to every reader of its namespace,
and a mirrored source when the search read its mirror for the caller. That is every
viewer of the namespace for a shared source, the owner alone for a source a worker
syncs, and for a connected or crawled source while its owner's or operator's authority
holds. The listing is per source, as `knowledge.source.list` names every source: a
viewer whose access list admits none of a mirrored source's copies still sees the
source and its state, since the answer's completeness rests on it. A source is listed
under its own name, those that are not current first. The first rule that matches gives
its state:

| Rule                                                                                                                                                           | State                                 |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------- |
| Its assignment is paused.                                                                                                                                      | `paused`                              |
| It has no stored sync state, or the state cannot be read.                                                                                                      | `unknown`                             |
| A worker syncs it: `current` within a day of a verified healthy turn; `not_syncing` past a day, after a failed turn or when it needs a person; else `unknown`. | `current`, `not_syncing` or `unknown` |
| Its last turn failed, or its credential, owner or governance stopped it.                                                                                       | `not_syncing`                         |
| Its status is one this build does not know.                                                                                                                    | `unknown`                             |
| It never synced, or last synced longer ago than its bound, below.                                                                                              | `behind`                              |
| Otherwise.                                                                                                                                                     | `current`                             |

A source without a sync time never reads `current`. `lag_bound_s` is
`LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS` times
`LOOM_KNOWLEDGE_SOURCE_AGE_OBJECTIVE_FACTOR` (3 by default), rounded up, past which the
source reads `behind`, or for a source a worker syncs a day, past which it reads
`not_syncing`. A source that reads `not_syncing` keeps its bound; one that reads
`unknown` for a status this build does not know has none. Each server judges the
sources of a namespace when it reads them, with the sync interval as it is then, and keeps
the judged sources for `LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS`. The states are read
beside the search, one read at a time for each namespace, which every search that needs
it waits for. A read that fails or finds more than 10,000 active sources keeps no state
and leaves the documents leg `partial` with `sources_unread`; a read past that bound is
not sent again for the same namespaces until `LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS`
have passed. A search whose read is still running 100 ms after it answered, or at the
deadline of its section when that comes first, reports the same, and the read runs on to
keep the states for the next search. A worker turn that verifies its source drops the
states kept for its namespace, so the next search on that replica reads them again.

### Withheld and trimmed

| `withheld` reason    | Items held back because they are                                     |
| -------------------- | -------------------------------------------------------------------- |
| `unverified_copy`    | copies whose freshness could not be verified                         |
| `stale_copy`         | copies older than their source allows                                |
| `acl_stale`          | copies with a stale access list                                      |
| `audience`           | not readable by every member of the audience                         |
| `label`              | labelled for other readers                                           |
| `changed_since_page` | changed, or no longer readable, since a continuation's page was made |
| `unplaceable`        | outside their source's scope                                         |

`unverified_copy` and `stale_copy` count the copies of an assigned source that a ranked
read of the documents leg left out because no worker verified them within the bound,
`stale_copy` those past `LOOM_KNOWLEDGE_SOURCE_WORKER_COPY_MAX_AGE_SECONDS`. Each ranked
read counts the copies that rank ahead of the last row it serves, each document once: a
keyword ranking those that score at least its page's last hit, and one from a
namespace's postings, which leaves such copies out, ranks them from their text beside it
to count them; when that count fails, the page is still served and `degraded` names
`knowledge: withheld_copies_uncounted`. `acl_stale` counts a mirrored copy the caller's
access list admits but whose source's listing or group read is older than
`LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS`, and the source stays listed; a copy whose
access list excludes the caller is counted nowhere. The copies of a source whose listing
is past that bound are never searched for the answer: each ranked read of mirrored copies
counts them from one more read of its own, closed at the read's page size, so a source
that stopped syncing costs that read however many copies it holds.

| `trimmed` reason | Items a request option left out                  |
| ---------------- | ------------------------------------------------ |
| `answer_first`   | held back by a leading answer                    |
| `below_floor`    | below the similarity floor                       |
| `no_created_at`  | without a creation date, on a creation-date read |
| `archived`       | archived                                         |

### Source notes and rechecks

A note in `connect_to_read` or `source_withheld` names a source in scope that served the
caller nothing:

| Field       | Meaning                                                                                                  |
| ----------- | -------------------------------------------------------------------------------------------------------- |
| `name`      | The source's name.                                                                                       |
| `namespace` | The collection that holds it, which the caller reads.                                                    |
| `link`      | `connect_to_read` only: the dashboard's Connected accounts page for the source's kind. Absent otherwise. |

A note carries no item of the source, no title and no count, and a source is listed once
per reason. Either list makes the answer incomplete. `recheck_unavailable` names only hits
the answer serves: each was admitted by its stored access list and is served as last
synced, so it leaves `complete` alone, and a hit the recheck found the caller can no
longer read is dropped with no trace in coverage. An answer served from several searches
follows one rule per search. Under a code scope, `search.query` and `knowledge.search`
carry the notes of the scoped repository's search beside the base search's whenever the
repository search answered, whether or not one of its hits is served, so a repository
source the caller must connect to read is named even when that search found nothing.
With `glossary`, `knowledge.search` carries the notes of the glossary's pass beside the
ordinary search's once a passage of the pass is served.

## Summary sentence

`summary` is written for a person, in fixed words built from counts and readable names. It
names legs and reasons in words; the codes stay in `legs`. Its clauses, each present only
when it has content:

```text
Searched memory, conversations. Partly searched: documents (source states could not be
read). Not searched: issues and releases (unavailable), live sources (cut off: ran out of
time). Skipped by the request: the profile (your filters leave it out). Behind: team-wiki.
Sync state unknown: shared-docs. Withheld until an admin acknowledges what the source
exposes: Handbook. Connect and present your account to read: Team wiki, Design docs
(https://loom.example.com/settings/connected-accounts?kind=wiki). Access to 1 hit could
not be rechecked live; it is served as last synced. Withheld: 2 unverified copies.
Trimmed by request options: 3 held back by a leading answer. An empty result is not
evidence of absence.
```

A block in which no selected leg was searched or partly searched opens with "Searched
nothing.", and one in which some were partly searched and none whole opens with its
"Partly searched" clause. Beside the `live` leg, a live source that was searched is
named only as "live sources"; one that was not is named on its own. A clause of sources
lists at most five names per state, then "and N more". The connect clause groups its
sources by link, since the sources of one kind share one, and names each link once after
at most five of its sources. The last sentence ends every answer that is empty or not
complete.

## Summary view

The summary view cuts a block until its JSON fits 1,000 characters or no cut is left. It
lists only the sources that are not current and counts the rest in `sources_current`,
lists a live source's leg (`live:<name>`) only when it was not searched, since the `live`
leg's state and hits stand for the others, and drops the `vector` entries that used the
configured method and were not skipped. While the block is too long it then cuts, in
order: `connect_to_read` and `source_withheld` to five entries each and then one, each
leg's `namespaces` to one name, `sources` to five and then one, each source to `name`,
`kind` and `state`, each `vector` list to its skipped entries, each leg to `leg`, `state`,
`reason` and its names, and finally every remaining name, counting what it cut in
`source_notes_more`, `namespaces_more` and `sources_more`. No cut touches
`recheck_unavailable`, so an agent can tell each served hit that was not rechecked. The
full view lists everything.

The bound holds for eight legs over 100 sources, three of them not current, where the
memory, document and conversation legs each stop at the fan-out limit over 200
namespaces and the other five legs were searched, and for a search whose 16 live sources
were all searched. No cut drops a leg or shortens the summary, which names every leg but
the live sources searched and up to five sources per state that is not current, so more
legs, legs that were not searched or long source names can keep a block above 1,000
characters.

## Evidence fields

Every document hit, from `knowledge.search` and from the document leg of `search.query`,
carries the same evidence fields beside its text. They say where the hit came from and
how far to rely on it. Each is computed from the reads the search makes for its page
(its legs, the page's documents, the lifecycle and the sources' sync state), and none is
filled with a guess. A value Loom does not know is `null`, and
no time earlier than 1971 is served: an upstream that sends 0 for an unknown time, or a
stored epoch, reads `null`.

| Field          | Type            | Meaning                                                                                                                                                                                    |
| -------------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ref`          | string          | The hit's stable ref, `doc:` and 24 hex characters: the same namespace, address, chunk and document version give the same ref on every search. It names no stored address.                 |
| `created_at`   | string or null  | When the item was created at its source, ISO 8601 in UTC; `null` when the source does not say.                                                                                             |
| `authority`    | string          | The grade an admin set on the hit's source (`primary`, `authoritative`, `corroborating`); `unrated` for a source with no grade and for a hit no source wrote.                              |
| `evidence`     | string          | `discovery`: the hit is a passage a search found, not the whole item.                                                                                                                      |
| `matched_by`   | list of strings | How the hit matched, the most exact first (below).                                                                                                                                         |
| `text_range`   | object or null  | Where the hit's text sits in the text `knowledge.get` serves of its document by default (below).                                                                                           |
| `rerank_score` | number or null  | The score the reranker gave the hit; `null` when no reranker ordered it, or the reranker gives no score (`builtin:openai` orders without one).                                             |
| `ranked_by`    | string or null  | What ordered the hit (below).                                                                                                                                                              |
| `synced_from`  | object or null  | Where a copy a source wrote came from: the source's `name`, its `kind`, the host's `document_id` and `synced_at`; `null` for a hit no source wrote.                                        |
| `next`         | object          | The read that opens the hit's whole document: `knowledge.get` with its `source_uri` and `namespace`, and on a search about another time its `known_as_of` ([continuation](#continuation)). |

A search about another time (`known_as_of`) serves what its hits' documents say today
(`created_at`, `synced_from`, the item's author) and reads neither the hidden passages
of the version it found nor its sources' grades: its hits' `text_range` is `null` and
`authority` is `unrated`.

`authority` is read on every search, so a grade an admin changes through
`knowledge.source.update` shows on the next search, and no stored chunk or vector is
written again. `synced_from.synced_at` is a string, `""` when unknown, never `null`; the
[knowledge page](../features/knowledge.md#searching) lists each kind of origin under imported copies.

`matched_by` lists each kind once, in this order:

| Kind      | The hit matched                                                                                                       |
| --------- | --------------------------------------------------------------------------------------------------------------------- |
| `literal` | the request's literal string (`contains`), which every hit holds, or an identifier of the query the literal leg found |
| `words`   | the query's words, in the BM25 leg                                                                                    |
| `meaning` | the query's meaning, in the vector leg                                                                                |
| `key`     | an identifier the query names, in the exact-key leg                                                                   |
| `title`   | the item's title; no leg of `knowledge.search` reports it                                                             |

A hybrid hit lists each leg that ranked it. A page served by one leg lists that leg's
kind, and a search ordered by date lists `words` when its query has words.

`ranked_by` is `fusion` for a hit in the fused order, `rerank:<reranker>` for one the
reranker ordered, and `null` on a search ordered by date (`order: "recent"`). A reranker
orders the first `knowledge_search_rerank_top` hits, and `builtin:local` the first 30 of
them; the hits after those keep the fused order and read `fusion`. A reranker that scores
its hits orders the ones it scored, even in the fused order, and a hit its reply leaves
out follows them in the fused order and reads `fusion`.

`text_range` counts code points of the default text from 0, `char_end` exclusive, and
lines from 1, both ends inclusive: `line_end` is the line of the hit's last character.

`knowledge.get` reads that text by the same counts: `chars: {start, end}` with
`text_range`'s `char_start` and `char_end` serves the hit's text. Its answer carries
`body_total`, the characters of the whole text, `range`, the span the page serves, and
`complete`, `true` when the pages of the read, this one included, cover the whole text of
one version ([reading ranges and pages](../features/knowledge.md#reading-ranges-and-pages)).

| Field        | Meaning                                                                   |
| ------------ | ------------------------------------------------------------------------- |
| `char_start` | The first character of the hit's text.                                    |
| `char_end`   | The character after its last.                                             |
| `line_start` | The line its first character is on; `null` for a chunk that records none. |
| `line_end`   | The line its last character is on; `null` when `line_start` is.           |

The default read leaves out the passages an original file hid from its readers. Each cut
moves the text after it, so a hit keeps its range only while no such passage starts
before the hit's end, and is `null` otherwise. It is `null` too for a chunk whose
metadata records no `char_start`, for a chunk cut from another revision of the text than
the one the read serves (an older version's chunk a search finds before it is retired,
or a chunk that records no revision), for a chunk of an
[ingested file](../features/knowledge.md#ingesting-files), whose `locator` places it in
the source file instead, and for a hit whose document row was not read.

A hit of a meeting or chat also names the author of each passage it cites in
`locator.authors`, each `{name, at, permalink}` (`name` is `unknown` for a passage with
no speaker label), up to `knowledge_hit_authors_max`, and counts them all in
`locator.authors_total`. Any other hit whose source names the item's author carries that
one author.

## Reply budget

Every read op takes `reply_chars`, the most characters its reply may hold. The reply budget
is the lowest of:

- the call's `reply_chars`, from 1 to 1,000,000;
- the connection's `?reply_chars=` on the MCP URL ([endpoint](mcp.md#endpoint));
- over MCP, the live setting `mcp_reply_max_chars` (48,000 by default, from 8,000 to
  1,000,000), read on every call.

HTTP and the SDKs bound a reply only when the call sends `reply_chars`. Over MCP a reply is
measured as the larger of its text and its structured content serialized with non-ASCII
characters escaped; over HTTP, as the compact JSON body. A call's `reply_chars` that a lower bound replaced is named in
`applied` as `{field: "reply_chars", requested, served}`, with
`setting: "mcp_reply_max_chars"` when the transport ceiling replaced it, whether or not the
reply was then cut.

A reply over its budget is cut by its op's shape. The cut sets `truncated` and `cut`, whose
`reason` is `transport_ceiling` when `mcp_reply_max_chars` bound the reply and
`reply_budget` otherwise:

| Shape    | Ops                                                                                                                                                | Cut                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| -------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `items`  | `search.query`, `knowledge.search`, `memory.search`, `conversation.search`, `knowledge.list`, `ops.capabilities`, `knowledge.outline`, `skill.get` | The last items in serve order are left out and counted in `dropped`. When not even the first fits, its longest text field (`content`, `content_excerpt`, `value`, `text`, `body` or `description`) is served in part, ending in `…[clipped: read the item by its address]`, and counted in `clipped`; a `next` that replays the call ([continuing a cut answer](#continuing-a-cut-answer)) resumes inside the clipped item, and any other `next` after it. A field rendered from a list's items is left out when the cut leaves out or clips one of them: the memory reader block and its instructions (`reader_block`, `reader_instructions`). A `search.query`, `knowledge.search`, `memory.search` or `conversation.search` cut parks the hits it leaves out and names the page that reads them in `next` ([parked continuation](#parked-continuation)). A `knowledge.list` cut names the call that reads on in `next` and in `next_cursor`, and sets `next_cursor` to null when it has none. An `ops.capabilities` cut names the call that lists the ops after the last one kept in `next` and in `next_cursor`, so every op is reachable over MCP. `knowledge.outline` serves its `section_content` first and then its `sections`, and `skill.get` its `content` (the `SKILL.md`) and then its `files`: a reply that the text alone overflows is cut inside the text, with every item left out. Both continue as [a cut answer](#continuing-a-cut-answer) does. |
| `rows`   | `insights.query`                                                                                                                                   | The last rows are left out and counted in `dropped`, and `row_count` counts the rows served. There is no `next`: narrow `limit` or `sql`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `ranges` | `context.fetch`                                                                                                                                    | The text is cut. A `context.fetch` cut names the call that reads on in `next` and in `next_offset`: by characters, the offset after the text served; with `pattern`, the matches whose line was served whole, and at least one.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `self`   | `code.read`, `code.diagram`, `code.rename_plan`, `knowledge.get`                                                                                   | The op fits its answer to the budget as it builds it. The transport cuts only an answer that still does not fit, as it cuts any other read (below); a cut of a `code.read`, `code.diagram` or `code.rename_plan` answer has no `next`. A `knowledge.get` page names the call that reads on in `cut.next`: the same range from `reply_offset`, the characters it has served, checked against `reply_set`, the version the first page read. A transport cut of a page's text leaves out `range`, `hidden_passages`, `bidi_controls`, `cut.next` and `cut.remaining`, and says `complete: false`; a cut of one of the page's lists counts the entries it leaves out in `dropped` and keeps the text, `range`, `cut.next` and `complete`. A `knowledge.get` read at a past time is paged the same way when its answer is the text (`as_recorded: "exact"`), and a passage at a time, never clipped, when it is the passages of an earlier ingestion (`identified`): `reply_offset` then counts passages and `reply_set` digests them.                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `whole`  | `erasure.speaker_preview`, `memory.chain`                                                                                                          | Never cut, and refused over its budget: a confirmation erases what a preview lists, and a chain's edges name its nodes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |

Any other read is cut as `items` in its largest top-level list, or as `ranges` in its
longest top-level text when that is larger, each measured on the uncut answer; the
envelope's own fields are never cut. Its `next` replays the call from where the cut
stopped ([continuing a cut answer](#continuing-a-cut-answer)). An answer that carries its
own `cut` (`knowledge.catalog`) keeps its `reason`, and its `dropped` and `clipped` add the
reply budget's.

A reply that does not fit with one item kept, whole or clipped, or one character of its
text, and a `whole` reply over its budget, is refused `422 VALIDATION_FAILED` with
`detail.reason` `reply_budget_too_small`:

| Field             | Meaning                                                                                                                                               |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `min_reply_chars` | The least budget that serves the reply: a retry with it serves at least one item, whole or clipped, or one character.                                 |
| `bound_by`        | The bound that set the budget: `call`, `connection` or `transport_ceiling`.                                                                           |
| `narrow`          | The input fields that make the reply smaller.                                                                                                         |
| `next_step`       | What to do. Only a refusal bound by the call offers a larger `reply_chars`: a connection's value or the transport ceiling caps every call on its own. |

Over MCP the refusal is an `isError` result with this body in `structuredContent`. A cut
or refused reply records no read receipt for an item it leaves out, and the ledger row of
the call records the budget (`args.reply_chars`) and the cut (`args.cut`, as
`<reason>:<dropped>:<clipped>`).

### Parked continuation

A `search.query`, `knowledge.search` or `conversation.search` reply cut by its budget parks
the hits it left out and names the call that reads them in `cut.next`: the same op with
`page` (`page/<id>@<offset>`), `org`, `namespace`, `query`, every other field the op
requires and `reply_chars`. A relevance search never continues by replaying the call,
which would rank again: a write between pages would repeat or skip a hit. The parked list
holds the address of each document, conversation and tracker hit, never its text: a
document chunk's key at the version it was served at, a conversation turn's ref, a tracker
record's number in its tracker namespace and org. A record of a duplicate check is parked
with the check's reading of it (its relation, confidence, reasons, linked fixes by number
and release), which a page cannot compute again. A memory hit is parked as a
`memory.search` page parks it: the row with its identity, its version and its text. An
answer at another time (`as_of` or `known_as_of`) parks nothing, since a page reads
today's rows: its cut names no `next`. The list is kept for
`search_page_ttl_s` (1,800 seconds by default), under the caller's org, namespace and
identity, which the erasure of a namespace or a user covers as it covers a `memory.search`
page, and only the caller who made it can read it.

A page runs no search. Each parked hit is read again by its address, under the caller's
access at that time and the filters of the first call:

- a document chunk at the version it was served at. A chunk of the repository that a code
  scope added is read under the repository search's filters, which leave out the tags
  asked for, and a passage the glossary added under the glossary search's `match: any`.
- a mirrored copy only while its access list admits the caller.
- a memory row under the checks of a `memory.search` page.
- a tracker record while the caller reads its tracker namespace.

A document chunk's write time met the first call's `since_seconds` when it was served, so
the page does not count that window back again. A hit that changed since, was removed or
excluded, or that the caller can no longer read is left out and counted in
`coverage.withheld.changed_since_page`. The others are served in the order of the first
answer, in the shape it served them in: a document hit with its `matched_by`, its
`ranked_by`, its `siblings_folded`, its `glossary_name` and the span `narrow_spans`
narrowed it to; a conversation turn with its `msg_id` and an excerpt centred on the first
call's words. A duplicate check's records are served with the check's reading of each and
their linked fixes' titles as read now, under its verdict, or under `related` when none of
the records on the page is a duplicate. A page that serves none of its hits counts them
so and carries no `abstain_code`.

A section that cannot be read on a page, such as a tracker that does not answer, is listed
`unavailable` with the error code, as it is in a search, and its hits are not counted as
changed. A page of a `knowledge.search` with `include_hidden` is read only by a person over
HTTP, as the search is; for anyone else the documents leg is `refused`. Under
`lifecycle: exclude_archived` a page leaves out a hit whose source was archived after the
cut; when the archives cannot be read it serves the hits as `include` would and says so in
`applied`, as a search does.

Under a reply budget a page reads its list in two windows at most. The first holds as many
hits as the first answer kept, scaled by the page's budget against the first answer's, and
at least four. When some of them were withheld, the second holds four more for each one
missing. A page whose reply leaves hits out, or whose windows end before the list does,
names the rest of the same list in its own `cut.next`, even when the reply is within its
budget. With no budget a page reads the whole list. Each page counts the hits it withholds
among those it read, so when a page is cut again, a withheld hit it read past the cut is
counted again by the next page.

A `page` that is unknown, expired, made by another caller or for another op answers no
hits with `abstain_code: "page_expired"` and `coverage.complete: false`. `search.query`
then runs none of its sections. Over MCP the answer is an `isError` result whose text says
to run the search again, as is a `memory.search` page that answers `page_expired`.

A `memory.search` reply cut by its budget parks the hits it left out, each with its text,
its identity and its version, as a page of the same kind as its ranked tail, under the
filters its hits were kept by (`reviewed_only`, `since` and `until`, the hard tag filter),
and names the call that reads it in `cut.next`: the call with that `page`. The page is read
with the checks of any `memory.search` page and runs no search, and a page cut again parks
its own dropped hits under the same filters, so every page of a reviewed-only search checks
its hits' reviews again. The answer's `next_page` still reads the ranked tail after the
uncut answer: follow `cut.next` first. An answer at another time parks nothing and its cut
names no `next`.

The memory section of `search.query` carries its own `cut`, with `reason: "limit"`, when
`memory.search` ranked more hits than it served. Its `next` reads the section's next page.

### Continuing a cut answer

A cut reply names the call that reads the rest in `cut.next`. A `rows` reply counts the
rows it left out instead, a `code.read`, `code.diagram` or `code.rename_plan` answer names
what it left out in its own fields, and a connection that cannot call the op gets no
`next` ([continuation](#continuation)). Follow `next` as given until a reply carries none:
every item is served once, and each character of a text or of a clipped item once.

An op with no cursor, parker or paging of its own continues by replaying the call. Its
`next` is the call as sent with three more arguments: `reply_offset`, the positions of the
uncut answer earlier pages served (the characters of its leading text, then its items in
serve order), `reply_item_offset`, the characters of a clipped item they served, and
`reply_set`, a digest of the uncut answer. The handler answers as before, and the reply is
served from that position, under a budget or with none. These fields are not for a caller
to set: MCP listings leave them out, and only a `next` sends them. A replay whose answer
digests otherwise than the first page's is still served from its position, with
`set_changed: true`: the answer changed between pages, so an item may be repeated or
missed. A replay is answered under the caller's own token, so a `next` another caller
sends answers that caller's result and says `set_changed`.

An op's own cursor (`memory.search`'s `next_page`, another op's `next_cursor`) stays on a
cut page and reads the page after the uncut answer: follow `cut.next` first, then the
cursor.

## Continuation

`next` holds the one call that continues or completes a read as an op and its arguments
(`NextCall`). `server.transport.next_render.render_next` renders it for the connection
that asks:

| Connection                           | Rendered as                                                            |
| ------------------------------------ | ---------------------------------------------------------------------- |
| HTTP                                 | `{"op": "<op>", "arguments": {...}}`                                   |
| MCP, the op's tool listed            | `{"tool": "<the op's tool>", "arguments": {...}}`                      |
| MCP, the op routed through `loom_op` | `{"tool": "loom_op", "arguments": {"op": "<op>", "arguments": {...}}}` |
| Anything else                        | absent: the cut keeps its counts                                       |

Anything else is an op the server does not know or, on MCP, a write on a read-only
connection, or an op whose tool the listing does not carry and that `loom_op` does not
route, as for an op hidden from MCP. A listing that carries a hidden op's tool, as the
`assistant` toolset carries `memory.search`, renders it as that tool. The call names no
tool: the tool comes from the operation registry, so a continuation names only what the
connection can call.

HTTP serves each continuation as the op answers it, `{"op", "arguments"}`. An MCP result
renders each continuation its op's output declares (a document hit's `next`, a cut's
`next` and `next_live`) for the listing of the connection's URL (`?toolset=` and
`?schema_profile=`), whose `tools/list` names the same tools. Nothing else is read: a
string under `next`, such as a memory hit's or a refusal's next step, and JSON a caller
wrote, such as a task's `brief`, are left as they are.

Over MCP a document hit leaves out its evidence fields at their documented default
([results](mcp.md#results)). It also leaves out its `next` when that is the read of its
own whole document, `knowledge.get` with its `source_uri` and `namespace`, except on a
compact-shaped profile. HTTP keeps both. On `?schema_profile=full` each tool's
`outputSchema` declares a continuation as rendered, `{tool, arguments}`, and also accepts
`{op, arguments}`, as a previous build serves it during a rolling upgrade.

## Related

- [Past-time reads](../features/memory/past-time-reads.md#coverage)
- [Read envelope architecture](../architecture/read-envelope.md)
- [MCP](mcp.md)
