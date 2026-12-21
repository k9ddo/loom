# Source governance

A namespace admin sets how long a source's documents live: its retention, in days after
each item's own time (a meeting's start, a document's last change). A change that deletes
stored documents is previewed, confirmed with the source's name, and waits one hour as a
pending change anyone with the admin role can cancel. Once it applies, the documents past
retention are deleted for good with the decisions mined only from them, and the source
never fetches them again.

A namespace admin also adds exclusion rules: a typed rule (a title, an attendee, a
meeting series, one occurrence, one document, an author, a label, a container, a path, a
length) keeps matching items out before they are fetched, or a length rule before they
are written, and deletes the stored items it matches for good. A person removes one
document for good with a `document` rule, or a whole source with its documents
([removing a source for good](#removing-a-source-for-good)); each records why and who
asked.

This page covers the controls, change and rule tables, the preview and its hash, the
pending change, exclusion rules, the sync gate that keeps items out before a fetch, the
governance pass, a recording source's follow-the-store, the blocked sync state, the
rolling-upgrade gate, both memory authorities, what removing a source does and removing
one for good. The
documents a removal leaves and how they are purged is
[decision lineage](decision-lineage.md#purge); legal holds are
[legal holds](legal-holds.md).

## Tables

| Table                         | Key                                                                 | Holds                                                                                                                                                                                                                                |
| ----------------------------- | ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `knowledge_source_controls`   | `(org, namespace, source_name)`, RMT(version)                       | a served source's retention, its scope, the explicit scope the person sent, a recording source's `recording_links` switch, and the source id it was written for                                                                      |
| `knowledge_source_changes`    | `(org, namespace, source_name, change_id)`, RMT(version)            | each confirmed change: its cause, state (`pending`, `cancelled`, `applied`), when it applies, the values it sets and keeps, its counts by item type, who confirmed it, and a removal for good's reason and requester                 |
| `knowledge_source_kept_items` | `(org, namespace, source_name, item_id)`, RMT(version), TTL 90 days | items a recording or gdrive source read to recognize and kept out: past retention, or under the id of the rule that matched after `describe` or an export's parse; with their item time, so a later listing does not read them again |
| `knowledge_source_rules`      | `(org, namespace, source_name, rule_id)`, RMT(version)              | each exclusion rule: its kind, typed value, normalized match keys, note, state (`active`, `removed`), who added and removed it, a `document` rule's reason and requester, and the source id it was written for                       |

The controls are their own tables and not fields of the source's `options_json`. Every
writer of a source row rewrites `options_json` whole, and a build a release behind would
write back a row without fields it does not know, dropping a retention the newer build
set. A table no older build reads cannot lose a value that way. All four tables are
retired with the source's other rows by the erasure step `knowledge_sources.retire`.

The governance pass keeps one row per governed source in `loom.code_index_state` under
the key `knowledge_source_governance:<source name>`: when the source was last governed,
its counts (`retention_pending`, `retention_unknown_time`), the ids of changes whose
candidate records are not settled yet, the purges chat thread rewrites still owe
(`purge_owed`, each address with the revision below which its versions go), where the
retention and thread legs stopped, and for exclusion rules the rules swept, where an
unfinished sweep goes on, and what each rule deleted. A recording source's store check
keeps its row under `knowledge_source_store_check:<source name>`
([follow-the-store](#follow-the-store)). Neither prefix is `knowledge_source:`, so no
sync state read finds them.

## Retention and its scope

A source's retention reaches its items by scope. On `recording` every item is a meeting
transcript; on `gdrive` the default scope is `discussions` (Meet transcripts) and `all`
reaches every document; `notion` and `linear` hold no transcripts and take `all`, sent
explicitly; on `slack` every item is a discussion. Each item's time is its own: a
meeting's start, a page's or file's last change, a thread's or a channel-day's last
message. A document with no item time is never deleted by retention and is counted as
`retention_unknown_time`.

A chat thread kept for its newer messages loses those older than the cut-off, as its
own rewrite rather than a removal: the thread is written again without them, and every
version below the new revision is purged with its chunks and vectors, whatever the
retired-version purge waits. The sync writes such a thread without them when it reads
it, and the governance pass cuts a stored one no read reaches; either records the purge
in `purge_owed`, and the pass runs it. A channel-day is kept or removed whole. A held
thread is left as it is and records no deferral, since a release removes a deferred
document whole; it counts in `retention_pending` and `retention_pending_held` until the
hold ends, and the next pass rewrites it then. A hold covers a thread by its address,
by its own source, or by any other source the thread is tagged with, and the sync, the
preview, the counts and the pass test it the same way. The preview counts the threads no
hold keeps as `would_delete.shortened` and the held ones as
`would_delete.shortened_on_hold` (admins), apart from the documents it deletes, and the
hash holds the count of both. The cut cannot be undone, so a change that shortens a
thread, a held one included, takes the confirm and the pending hour, as one that
deletes documents does
([preview, confirm and the pending hour](#preview-confirm-and-the-pending-hour)).

The retention that deletes a source's documents first is answered as
`effective_retention`: the source's own (counted from item time), or its namespace's or
org's (counted from when Loom stored the copy).

Only a source whose copies live in the namespace takes retention (a shared-credential
source). A connected, crawl or worker source keeps its copies elsewhere: `set_retention`
and an add with `retention` refuse it with `BAD_CONFIG` (`not_governable`).

## Recording links

A recording source's controls row also holds its `recording_links` switch: whether a
citation of its transcripts carries the meeting's Zoom share link, kept with no
passcode. `knowledge.source.add` writes it with `recording_links` in the controls row it
writes before the source row, and `knowledge.source.update` changes it under the sources
lease, from the row as it is then and after every other refusal of the update, so a
refused update leaves it as it was; turning it on needs `confirm` equal to the source's
name (`CONFIRM_REQUIRED` with the number of transcripts otherwise), turning it off needs
nothing. Another kind refuses the field with `BAD_CONFIG`, and an update whose controls
row does not decode answers 409 `PRECONDITION_FAILED` with `reason`
`retention_unreadable`. Every discussion read checks the switch
(`discussion_hits.links_allowed`): search hits, `knowledge.get`, citation checks,
synthesized answers, `context.pack` and decision quotes serve a stored link only while a
live recording source of that name has a controls row of its own source id with the
switch on. No row, a row of another source id, a row that does not decode or a failed
read serves none. The source's sync turn then makes storage follow
([knowledge](../features/knowledge.md)).

## Exclusion rules

`knowledge.source.set_rules` adds, previews, removes and cancels a governed source's rules
(namespace admin; not on MCP): a served source's, and a mirrored source's `document` rules,
which delete its copy in the namespace's mirror. A mirrored source takes no other kind
(`rule_kind`): the governance pass serves namespace sources only. Each source kind takes these kinds, once its turn feeds
every listed item to the gate:

| Kind             | Value                                                                                                | Match key                             | Sources                                  |
| ---------------- | ---------------------------------------------------------------------------------------------------- | ------------------------------------- | ---------------------------------------- |
| `title_contains` | `text`, 3 to 64 characters                                                                           | `t:` and the normalized text          | recording, gdrive, notion, linear, slack |
| `participant`    | one of `email`, `slack_user_id`, `speaker_name`                                                      | the turn map's speaker key            | recording, gdrive, slack                 |
| `meeting`        | `meeting_id`, 9 to 12 digits                                                                         | `m:<id>`                              | recording                                |
| `occurrence`     | `meeting_id`, `date` and `timezone`                                                                  | `o:<id>:<from>:<to>`, the UTC day     | recording                                |
| `thread`         | `permalink`, or `channel_id` and `thread_ts`                                                         | `c:<channel>:<ts>`                    | slack                                    |
| `document`       | `address`: a stored address, or a Drive or Slack link resolved to it                                 | `a:<address>`                         | recording, gdrive, notion, linear, slack |
| `author`         | `author_id`, an upstream account id of at most 256 characters with no space; or `non_human` `"true"` | `u:` and the lower-cased id; `u:*bot` | slack                                    |
| `label`          | `label`, 1 to 100 characters                                                                         | `l:` and the normalized label         | a kind whose spec declares it            |
| `container`      | `container_id`, at most 256 characters, case kept                                                    | `k:<id>`                              | slack                                    |
| `path_prefix`    | `path`, at most 1,024 characters, stored with one leading `/` and no trailing one                    | `p:<path>`                            | a kind whose spec declares it            |
| `min_length`     | `chars`, 1 to 1,000,000, stored without leading zeros                                                | `n:<chars>`                           | recording, gdrive, notion, linear, slack |

The last five are field rules: each compares one field an item carries, where its kind
first carries it ([where a kind checks a field
rule](document-sources.md#where-a-kind-checks-a-field-rule)). An `author` rule matches
the account that started a thread or wrote an item, compared without regard to case, and
`non_human` any bot, app, integration or webhook; a `participant` rule matches any thread
the person wrote in. A `container` rule compares a chat item's channel id. A
`path_prefix` rule matches the path and everything below it, `/` every path. A
`min_length` rule matches an item whose text is shorter than `chars` characters, and is
decided once the text is read, before the write. An item that does not say the field is
never matched and stays.

A participant key is the turn map's own `speaker_keys` value, built by the same
normalizer, so a rule and a stored transcript agree on who attended. A recording's title
rule reads the meeting topic only: the listing's title is Loom's `Meeting <id> <time>`,
which a short text would match by its id or time, so an instance without a topic is
decided after `describe`, and a stored transcript without one is counted `no_topic` and
never matched. Drive attendees are read for the check and never stored. A Slack title
rule reads the first 200 characters of a thread's first message, and a Slack participant
rule by email or name needs the token scope that reads it (`users:read.email`,
`users:read`), checked when the rule is saved (`RULE_UNCHECKABLE`). A source holds at
most 100 active rules, a call adds or removes at most 20, and a note holds at most 200
characters.

A dry run answers one preview per added rule (stored matches, up to 20 samples, items the
rule cannot be decided on and why, and the `name_only` and `over_half` warnings) and, when
an added rule matches a stored item, `would_delete` with a `preview_sha256`; a removal's
answers `returns_now`, the items it excluded that the store still lists inside retention.
Adding a rule that deletes needs the name in `confirm` and the hash, as a retention change
does; removing a rule needs the name. The confirm writes the rule under the sources lease,
from a fresh read of the rules and changes, and opens one pending change per matching
rule (cause `rule:<rule id>`), which waits the hour; `cancel_pending` with its id removes
that rule and deletes nothing. A rule's pending change is written before the rule's row,
and a removed rule's row before its change is cancelled; the governance pass reads rules
before changes, and reads both again with sequential consistency before it sweeps. A
change whose rule is not active deletes nothing, so a write that fails part way, or a
pass that reads between two writes, never deletes before the hour ends. A new rule's
number is past every rule row and every rule id a change names, so the change a failed
rule write leaves never names a later rule. A `document` rule deletes its copy at once,
or defers it when a legal hold covers the copy, and its note is the document's title, the
only place an admin later reads which document it names. It records why (`reason`:
`privacy`, the default, `legal`, `quality` or `other`) and who asked (`requester`: an
email address or a `human:`, `process:` or `user:` principal, the caller by default,
stored case-folded so a user erasure finds it); free text is refused
(`requester_invalid`) and any other kind refuses both (`field_not_for_kind`). The preview
hash binds both, so a confirm with another reason or requester answers `preview_stale`.
The source's admins are emailed which source lost how many documents and why, one email
for each reason that removed any. A mirrored source's document rule deletes at the
confirm, since the governance pass does not visit a mirror: when a confirm fails after
its rule is written, the sync gate keeps the document from being fetched again, and
sending the same rule again removes the copy, as it does for any rule the governance row
does not mark swept. A mirrored source's rule keeps no note and its preview samples name
no title: every admin reads the rules, and a mirrored copy's title is only for the
readers its access admits. Whether the mirror holds a copy at an address is not withheld
from who may remove it: a `document` rule or an exclusion of an address with no live
copy is refused (`unknown_document`, `not_a_copy`), and one with a copy is counted, so
a namespace admin, and for an exclusion the owner of a connected source, learns whether
an address they already have holds a mirrored copy, never its title or text. That is on
purpose: a privacy removal says whether it found the document, since one that accepted
an address holding no copy would leave a mistyped request's document in place while the
person who sent it reads it as removed.

From the moment a rule is saved the sync never fetches what it matches, and never writes
what a length rule matches:

- each listed item is checked before its fetch, and again after `describe` and after an
  export is parsed when only those say who attended or what the topic is; an item a rule
  excludes is recorded in the sync state's `kept_out` under the rule id (at most 500 per
  rule), which is what `returns_now` counts;
- a rule decided at write (a length) is checked before each write, on what the fetch
  read, after that write's read of the rules version: an item it matches is recorded in
  `kept_out` the same way and not written. A recording or Drive item is also remembered
  at its item time, so the next listing skips it with no fetch while that time is
  unchanged; an item of another kind is fetched again when a listing names it again: a
  full listing, or an incremental one once it changed;
- a turn notes the rules version when it opens and reads it again before each fetch and
  each write, so a rule saved during a turn applies to the rest of that turn;
- an item the listing excludes whose stored copy is at another revision, and an item a
  write refuses whatever its copy's revision, is noted for governance (`rule_stale`),
  which removes that copy: a page edited below a length rule does not keep serving its
  older text. A refused write notes a copy at the same revision too, since what the
  fetch read can differ from it there: a chat thread's revision, its newest reply's
  time, does not move on an edit or a deleted reply. A later write at the address takes
  the note away, so governance never removes a copy the rules let through; a chat read
  that finds a noted copy current (an item edited back) writes it again rather than
  skip it, so that write's check keeps or drops the note.

The governance pass's rule leg deletes the stored matches of each rule whose change has
applied, decided on the document's head, through the document funnel. A held match is
deferred under a record that names the rule, the last that swept it when two match, and
the `("*", "rule")` evaluator removes it when the hold is released while the rule its
record names is active, or, once that rule is gone, when another rule of the source
whose change has applied matches the copy. The table is deleted with the namespace and
never by a user erasure: a rule that names a person is what keeps that person's meetings
out. A user erasure's step `source_rules.blank_requester` blanks the user where they are
a rule's or a change's requester and writes `<erased>` where they added, removed or
confirmed one, in every version of both tables, then counts both again and fails while a
row still names them, since the census does not count these tables. A speaker erasure rewrites a document rule's note that names the person
(`retitle_document_notes`), since the copy that carried the title is usually purged
before it runs. A rule row this build cannot decode blocks the source
(`exclusion_rules_unreadable`) until a removal names it with `confirm`. An occurrence
key's UTC window is not compared when a row is decoded: it comes from the time-zone
database, which an update can move, and the match computes it from the value.

Source details' **Excluded** is the one list of what a source excludes: the restorable
exclusions with **Let back in**, then each rule by number with what it deleted, then each
`document` rule newest first under the title its note holds, all with **Open the rule**,
which opens **Privacy and retention…** at that rule's **Remove…**. A reader who is not an
admin is told how many rules there are, never their values or notes.

### Profile rows

The kinds `reference`, `facet`, `machine_block`, `boilerplate`, `trust` and `profile` of
`knowledge_source_rules` are reserved for source-profile rows, which this build neither
writes nor applies. A profile row never keeps an item out, so every exclusion reader
leaves these kinds out in its statement (`server/knowledge/store/source_rules.py`): the
sync gate, the governance pass, `knowledge.source.set_rules`, list and inspect. A row of
one of these kinds therefore never blocks a sync as an unreadable rule, never moves the
rules version a turn rechecks, counts toward neither the 100 rules nor a read's row
limit, and is never listed among a source's rules; `set_rules` answers `rule_not_found`
for its id. A kind that is neither an exclusion kind nor a profile kind still blocks the
source. The next rule number and the next version still pass every row of the table,
and removing a source blanks its profile rows with its rules. The namespace erasure step
deletes them with the table's other rows (`knowledge_sources.retire`).

## Preview, confirm and the pending hour

`knowledge.source.set_retention` is a partial update. A change that deletes nothing (a
longer retention, turning it off) is in force at once and answers `previous`. A change
that deletes stored documents, or cuts older messages from a chat thread, held ones
included, takes three calls:

1. A dry run answers `would_delete`: documents by item type, the mined decisions deleted
   with them and those a person kept, the documents in scope with no item time, the held
   documents (admins), the chat threads that lose older messages (`shortened`, the held
   ones in `shortened_on_hold` for admins), and a `preview_sha256`.
2. The confirm sends the source's name in `confirm` and the hash. Without the name it
   answers `CONFIRM_REQUIRED` with the counts in `detail.would_delete`. A hash that no
   longer matches answers `PRECONDITION_FAILED` (`preview_stale`) with fresh counts.
3. The change waits one hour as a pending change. `cancel_pending` with its id, sent
   alone, cancels it and answers `restored`, a sentence of what stays. A change that only
   shortens threads is a pending change of no documents and records no candidate.

A dry run reads at most 200,000 of the source's documents in scope past the cut-off,
and at most 200,000 chat threads it shortens; past either it answers 422
`SCOPE_TOO_LARGE` and changes nothing. Documents with no item time are counted, never
read, since retention never deletes them. A longer retention puts fewer documents past
its cut-off, so a source that large sets one first and shortens it in steps.

The hash covers the change's values and the addresses it deletes, as of a 5-minute
bucket. The confirm recomputes the plan for each bucket of the last hour and accepts the
one that matches, so a confirm a few minutes after the preview is answered as the person
saw it; one an hour later, or after documents changed, is refused with the new counts.
The hash is never stored.

While a retention change is pending, another change of that source answers
`PRECONDITION_FAILED` (`change_pending`, with the change). A cancel of a change that
already applied answers `change_applied`; an id the source does not hold answers
`RESOURCE_NOT_FOUND` with `detail.reason` `change_not_found`. A change row this build
cannot decode answers `change_unreadable` with `change_ids`; cancelling each id clears
it.

### Lease discipline

Every write of controls, changes and governance rows, and of the sync state's `blocked`
key, is made under the namespace's sources lease after a re-read, so a confirm and a
pass never write over each other. Plans and counts are read outside the lease. Inside
it, the confirm compares the state it planned against with a fresh read (controls,
changes, source id) and refuses with the current counts when it moved. Statements under
the lease are bounded: a confirm that deletes nothing takes at most 7, one that opens a
change at most 8 (10 when it also rewrites an unreadable controls row), a cancel 7.
Turning `follow_store` on also re-reads the store check: at most 8 when it deletes
nothing (10 when the check found transcripts whose copies are gone already, since it
writes `unsettled`, 2 statements), 9 when it opens a change (11 with the rewrite).
Turning it off takes at most 9, since it also writes `unsettled`; starting a check takes 5.
Governance takes the source's turn lease first, then the sources lease, the same order a
sync turn takes them.

The change's candidate records (`document_removals`, one per document it deletes) are
written after the lease. The pass applies a change only once its hour has passed, and
deletes only documents still due on their head, so a candidate record the cancel left is
cancelled by the next pass's settle step.

## The sync gate

A sync turn of a served source, Slack's included, opens a gate before it lists: it reads
the controls and the acting change rows, the namespace's held set, and the source's
exclusion rules with their version. When any of them cannot be read the turn lists
nothing and the source shows `blocked` (below). A Slack turn checks each thread on its
listing and each channel-day's messages one by one ([a Slack
source](document-sources.md#governance-on-a-slack-turn)). With the gate open, each listed
item is checked right after its address and before any fetch:

- An item past the source's retention is kept out: never fetched, never written, none of
  the pass bound. The turn records its id in the sync state's `kept_out` by reason, at
  most 500 per reason and 2,000 in all; a full complete turn drops ids no longer listed.
- `recording` and `gdrive` describe an item's type only after the fetch (a Drive export
  may be a Meet transcript). A gdrive item under `discussions` is fetched once, recognized
  and not written, and recorded in `knowledge_source_kept_items` with its modified time.
  The next full listing reads those rows and skips an item whose time is unchanged; a
  changed time fetches it again.
- An item an exclusion rule matches is kept out the same way, under the rule's id
  ([exclusion rules](#exclusion-rules)).

The gate keeps a past-retention item out whether or not a legal hold covers it: a hold
keeps the copy already stored and defers only its removal, in the pass, which runs every
removal through the document funnel.

## The governance pass

The `knowledge_source_governance` worker (every 15 minutes, a pass of at most 10 minutes)
runs the sources leg first, then the release leg (what released legal holds let go), then
the catalogue leg ([card tags](#card-tags)), then the opt-out leg
([attribution opt-out](#attribution-opt-out-leg)). A failed sources leg is noted on the pass and
the release leg still runs; a failed catalogue or opt-out leg is noted and the other legs'
counts stand. Five deployment-wide reads (the active sources, the governance rows, the controls
that can delete, the sources with an active exclusion rule, the due changes) decide which
sources a pass takes, and why:

- work, every pass: a source with no governance row or one written for another source id,
  a due pending change, `unsettled` ids, removals the last visit left, or `blocked`
  reasons;
- a recheck: a source whose controls can delete, that has an active exclusion rule
  (only a visit finds a rule's sweep and its stale copies) or that owes a thread purge
  (`purge_owed`), last governed 14 minutes ago or more;
- a recount: any other source, last governed 6 hours ago or more.

Work comes first, then rechecks, then recounts, each least recently governed first. A
source with none of these is not visited, and an idle namespace costs no statement.

For each source, under its turn lease:

1. Apply the due pending changes: a retention change's controls take its `next` values,
   and the change becomes `applied`.
2. Remove the documents past retention, in pages of 500, at most 1,000 per source per
   pass for this step and the next two together, each decided on the document's head
   (`_still_due`) and removed through `document_removals.privacy_remove`. A held document
   is deferred, not removed. Every removal of one call shares one pass id.
   On a chat source, once that step ends on a short page, rewrite each thread whose first
   message is past the cut-off and whose last is not, oldest first message first, 500 to
   a page as that step reads, 50 at a time with the controls version read before each,
   and within the same per-source bound. A visit that stops before a short page keeps
   where it stopped (`thread_after`), and the next goes on from there, so a thread the
   leg cannot rewrite is read once a sweep. Each is decided on its head and its turn map:
   its turns past the cut-off are cut (`speaker_text.remove_turns` with no placeholder,
   so the text reads as a write of the kept messages), and the new revision is stored
   through the document funnel against the version read, with the head's description, the
   first kept message's time, the kept count and the new text's hash, and audited as
   `knowledge.document.rewritten` with `cause` `retention`, the pass id and counts, never
   a word of the text. Once the leg stops, `document_purge.purge_documents` purges every
   version below each of the visit's rewrites with `vectors="now"`, at most 1,000
   addresses (`document_purge.MAX_ADDRESSES`) to a call; after a call that fails, the
   rest wait for the next visit. A head that moved since the read waits for the next
   sweep; a head whose map keeps no message is removed through `privacy_remove`. Each
   rewrite is stored without the sync gate, so it is judged as a sweep judges a stored
   copy: one that a rule whose sweep already passed the thread (swept, or its cursor
   past it) matches, such as a cut shorter than a length rule, is noted in the sync
   state's `rule_stale` for step 3 to remove. The notes are written right after their
   page's writes, so a later page that fails leaves them noted. A rule whose sweep is
   still to reach the thread judges the cut copy once that sweep gets there. Each
   rewrite's purge is recorded in `purge_owed` before the page's writes and leaves once
   the purge ran, so a visit that ends between the two (an error, a stopped worker)
   leaves it to the next. A purge that fails stays owed, and so does a write whose
   delivery to ClickHouse is still owed under the Postgres authority, since a purge then
   would leave ClickHouse no live row of the thread. Each visit runs the owed purges
   first, in calls of the same bound, once no delivery of the head is owed and no hold
   covers the thread; one whose document is gone, or whose head is below its revision
   (the write never committed), is settled with nothing purged. A thread whose purge is
   still owed is not rewritten again until it ran, and while more than 1,000 purges are
   owed (`OWED_MAX`) the leg rewrites nothing until fewer are. The sync owes the purge
   of each thread it writes without a stored version's older messages in the same key,
   under the sources lease and before the write, rather than in its own purge queue,
   which keeps at most 500 entries and drops a held one; a thread whose purge it cannot
   owe is not written and waits for a later turn. A source that owes a purge is a
   recheck, not work, so a purge a hold keeps for months never puts it ahead of the
   sources with work. The thread page leaves out the held addresses and sources'
   documents in its statement, so held threads never fill a page.
3. Sweep each active exclusion rule not swept yet whose change is not pending. The rules,
   then their pending changes, are read again with sequential consistency, so a rule
   whose change the namespace read missed waits. A sweep scans the stored copies from
   the rule's cursor until it holds what the visit may still remove, and removes those
   its head still matches at the revision scanned, in batches, under the rule's id; the
   rules version is read before each batch, so a rule removed meanwhile stops. A scan
   that reaches the end marks the rule swept and drops its cursor, and the mark and
   cursor of a rule no longer active are dropped. Then each copy a turn or step 2 noted
   under a swept rule (`rule_stale`) is removed, and its entry leaves the sync state.
4. On a recording source that follows the store, remove what Zoom deleted: the
   candidates of an applied `store_check` change and those of its follow sweeps
   ([follow-the-store](#follow-the-store)). With the switch off the leg removes nothing:
   an applied `store_check` change turned it on, so off means it was turned off since, and
   step 5 cancels those candidates. A follow id in `unsettled` is a turn-off governance
   has not settled yet: step 5 cancels it, again if the op's own cancel finished, before
   the leg reads it again.
5. Settle each of the row's `unsettled` change ids: an applied rule change once its rule
   is swept or no longer active (removed, or never written); another applied change once
   the visit's legs, the store leg among them, have finished (a short page, or nothing to
   remove); either once it is more than 8 days old; a cancelled change, or an id with no
   change row that reads (such as the follow and check ids that turning `follow_store`
   off leaves), at once. Its candidate records are cancelled once, by the change id (a
   Zoom store check's by its check id), and the id leaves the row. A change still pending
   is left.
6. Write the counts, and clear or set `blocked`.

A source the pass cannot finish (its budget ran out) is first in the next pass. The
pass's public counts are `removed`, `deferred`, `shortened`, `candidates_cancelled`,
`sources` and `blocked`, with the catalogue leg's `tags_rewritten`, `tags_pending`,
`cards_refreshed` and `cards_probed`, and the opt-out leg's `optout_namespaces` and
`optout_rewritten`;
the counters `loom.knowledge.governance.removed` and `.deferred`
carry the source kind, the cause and, for a removal a person asked for (a `document`
rule's or a source's removal for good), its reason ([telemetry](../features/observability/telemetry.md)).

### Released holds

A legal hold defers a removal; when the hold is released, the worker's release leg asks
the evaluator registered for the deferral's cause. The `("*", "retention")` evaluator
answers `remove` for a document still past its source's retention, `cancel` for one that
is not (retention shortened away, the source gone, the head changed), and `keep` when
the controls or the head cannot be read. The `("*", "rule")` evaluator answers `remove`
while the rule its record names is active on the source, without judging the match
again; when that rule is gone it judges the copy on the source's other rules whose
change has applied, since the record names only the last of two rules that swept it,
and answers `remove` on a match. It answers `cancel` once no rule holds (the rule
removed, its change cancelled, the source gone, the copy no longer the source's), and
`keep` when the rules, the head or the copy cannot be read. The
`("recording", "store_deleted")` evaluator answers `remove` for a document whose head
is gone, while the source follows the store, or when the record belongs to the check of
an applied `store_check` change; `cancel` otherwise and once the source is gone; `keep`
while the controls or the applied changes cannot be read. It never asks Zoom again.

A hold's answers carry `conflicts.past_retention`, how many documents the hold keeps
that their source's retention would delete, and `conflicts.rule_matched`, how many of
the documents its targets cover an exclusion rule deletes once no hold covers them:
the rule deferrals whose rule is still active on their live source. A deferral whose
rule was removed is not counted, though the release removes it if another rule matches
the copy then; that takes reading the copies, more than a count reads. The dashboard
and the CLI warn with both before a hold is placed.

### Card tags

Every copy of a source, and every document of a repository's document set, carries its
card's tags (`server/knowledge/domain/card_tags.py`): the admin's tags, the item tags of
its item (a Slack copy's `channel:<id>`), and the facet tags Loom computes for a native
kind: `channel:<name>` on a Slack copy, `created:<YYYY-MM>` from its item's creation time,
`author:<name>` on the item types the source's `author_tags` covers, and a served source's
`repo:<id>`. A write stamps them, and lists the admin and item tags it added in the
copy's metadata (`source_catalog_tags`); a worker source's put keeps the worker's own tags
beside them. A facet tag is never listed, since its prefix finds it, so the list holds no
person's name: an erasure that takes an author and their `author:` tag off a copy, under
any build, leaves their name in no metadata value. A tag the writer gave the copy itself
is never listed either, even when the card holds it too.

A card edit, a channel rename or a changed `repo` or `author_tags` reaches the copies
already stored through the catalogue leg (`server/knowledge/app/catalog_leg.py`). It takes
each card owner whose copies are in its namespace: an active source shown to every reader
of the namespace, and a repository set with a card, of an org that takes work. The active
sources and the inactive namespaces are read once per pass for the sources leg and this
one. It reads the cards and the states of every owner across orgs, one statement each for
as many keys as a parameter carries, and a chat source's channel names in one read of the
sync states per org, eight reads at a time. An owner is due when the digest of its wanted
tags or its card's version differs from the one it last applied, when its last scan did
not finish, or when its last full check is older than
`knowledge_source_sync_full_interval_seconds`; unfinished owners go first, then the
oldest check, four at a time, each under its lease (a source's sync turn lease), and none
starts past 95% of the pass's deadline. A visit reads its
source's registration, its card, its channel names and its state again under the lease,
with sequential consistency, since an edit, a sync turn or another replica's visit may
have moved them after the pass's first read; a source removed or replaced since is left.

A write path reads a card through a cache of `runtime_overrides_refresh_seconds`, so
another process may stamp a copy from the card as it was for that long after an edit.
The first scan after a card edit therefore waits until that long has passed since the
card's write, leaving the owner pending for the next pass. An edit that changes no tag is
scanned for as well: one undone within that window leaves the digest as it was, and a
copy stamped from the version between would otherwise keep its tags until the full
check. A source's writers hold its sync turn lease, which its visit takes, so a scan that
starts later sees every copy a cached card stamped. The code index writes a repository
set's documents under no lease the visit takes, and a write that stamped from a cached
card may store its copy after the scan passed its address; a repository set's first full
scan after a card edit therefore leaves the owner pending for one more.

A scan pages the owner's copies by address, 2,000 at a time, and rewrites up to 200 that
differ under one claim hold, one read of their heads, one suite admission, one copy of
their chunks to the new versions with the new tags, and one insert of their rows. A copy's
text never changes and nothing is embedded again, so the `tags` filter of a search follows
the card at once. A copy keeps every other column of its head, its permission list
among them. A rewrite takes off a tag the last stamp listed and any tag under the
owner's facet prefixes, so a worker's own tags and a kind's own tags stay, those it shares
with the card among them. When another write holds one copy of a batch, the batch is
tried again in halves, down to single copies, and a copy that another write holds, or
that a required suite holds, waits for the next pass. When a rewrite's publication falls
to the delivery worker, the anchor reconcile it asks for brings the rewrite's anchors and
marks, as for any write a request did not publish. The leg's state of each owner is one
`loom.code_index_state` row (`catalog_tags:<source id>`, or
`catalog_tags:repo:<repository>`) with the digest, the card's version, when the last scan
ended, where an unfinished one stopped and whether one more scan is owed.

A mirrored source's copies are brought to its card at the end of its sync turn, under the
turn's lease and inside its private scope, since nothing of a mirror leaves it: the
governance pass, whose counts are public, never reaches one. That retag has bounds of its
own, set when the turn ends: it starts no page or batch 5 seconds later, nor within 5
seconds of the sync pass's deadline, writes 5 batches of 200 copies at most, and reads at
most as many pages of 2,000 as check the current copies of a mirror of
`knowledge_source_max_documents` within `knowledge_source_sync_full_interval_seconds` when
the source takes a turn each sync pass (passes at most the sync interval plus a pass's
deadline apart: 5 pages at the defaults). The rest waits for the source's next turn, so a
large mirror holds the other mirrored sources' turns back by about 5 seconds. Rewrites are
bounded more tightly than the check: 1,000 copies a turn, about 57,000 a day at the
defaults, so a card edit that changes every copy of a larger mirror reaches them all over
more than one full listing interval, and a source that misses turns takes longer.
`knowledge.source.list` and `.inspect` answer `card.tags_pending` for a source shown to
every reader of its namespace, true while its copies may not all carry the card's tags;
the gauge `loom.source.tags_pending` counts the owners the last pass left so
([telemetry](../features/observability/telemetry.md)).

Before its retags, the leg refreshes the [catalogue](../features/knowledge.md#catalogue)'s
rows of each source it takes (`server/knowledge/app/catalog_stats.py`): its items, its
copies counted per item and access list, and its four clocks, one generation of
`loom.knowledge_source_stats` rows. A source is due when its newest clocks row is missing
or 15 minutes old; missing rows go first, then the oldest, four at a time, each under its
sync turn's lease, and none starts past 85% of the pass's deadline, a share no retag can
take, so a large retag never holds a source's clocks back. A due source left marks the
pass behind. The clocks row is written at every refresh and names the item and count
generations that stand, so a read takes their rows by key rather than grouping over every
generation the TTL keeps; the item rows and the count rows are written only when they
changed or the generation that stands is a day old. A generation stands six days at most:
a count kept through failed count reads stops standing then, and the card answers no count
rather than one of rows the table's 7-day TTL took. A failed read of the stats themselves
is noted and marks the pass behind, and the retags run all the same.

Counting the copies is the costly read: a `FINAL` read of the copy namespace's documents.
The first visit of a copy namespace reads it once for every due source whose count is due
there, the groups split by ownership tag and writer, at most 20,001 groups a source; the
namespace's other visits wait for that read. The due sources are visited one copy
namespace at a time in turn, so the four visits running at once start in different
namespaces and their count reads run side by side. A visit that starts writes its clocks
row however long the count takes, so a slow count never leaves a pass with nothing
refreshed. A count is due when there is none, when it is a day old, or when the source's
copies changed since: one cheap read per namespace gives each source's mark, the row count
and newest row version of the rows that carry its ownership tag, which any write or delete
of its copies moves, whichever path made it, and another source's write does not. A
background merge that drops a copy's older versions moves the row count too, so a write can
cause one more count of its source once its versions merge. A mark that merges leave alone
would count distinct addresses, about twice the read and six times the memory on every
pass, to save one count after a write. A sync turn that wrote nothing leaves the mark as
it was, so it causes no count. A source with
more than 20,000 item and access-list groups gets no count rows and is not counted again
for a day. A mirrored source's rows are refreshed at the end of its sync turn, in its
mirror, after its retag, its copies counted there under the same rule, so one mirrored
source's write recounts that source alone. Nothing is written until every live replica
runs the table's migration, so every build that erases a namespace deletes its rows; the
pass counts the sources it refreshed as `cards_refreshed`.

Beside the retags, a probe lane runs the examples of each active source's card
([card examples](../features/knowledge.md#card-examples-and-field-checks)) when they
changed since their last run or that run is a day old, and once more for a card that no
longer has examples while its last probe still flags it, which clears it. Mirrored
sources are included: the probe searches as a plain reader of the namespace, which a
mirror's access list admits only where it admits anyone. One probe runs at a time, the
oldest first, in no retag slot, so a probe waiting on the embedder holds no owner back;
none starts past 95% of the pass's deadline, and one still running then is cut with
nothing written and marks the pass behind. A retag that raises stops the lane too, so no
probe outlives the pass. The pass counts the cards it probed as `cards_probed`, and the
gauge `loom.catalog.cards_probe_failing` counts the active sources whose newest probe
flags their card ([telemetry](../features/observability/telemetry.md)).

Beside the retags and the probes, an index lane refreshes the
[catalogue index](../features/knowledge.md#catalogue-hits)
(`catalog_section.refresh_index`) of each active namespace that holds an active source or
rows of `loom.knowledge_catalog_index`, of an org that takes work, so the lines of a
namespace whose last source was removed become tombstones too. An inactive namespace that
holds rows, such as one erased by a build that predates the index, is refreshed as retired:
each of its lines becomes a tombstone, with no card read and nothing embedded, and the
tombstones are purged 30 days later. Four namespaces refresh at
once, each under its index lease, in no retag slot. A refresh embeds the lines whose text,
model or emitted width changed, inside the pass, in batches of 64; it starts no batch once
20 seconds have passed since it began or past 95% of the pass's deadline, so a batch
started before then can run past it, and the next pass embeds the rest. A namespace not
started by then marks the pass behind. The lane takes the namespaces in name order from the
first one the last pass did not start, which the worker's cursor keeps, and goes round, so
a pass that runs out of time does not leave the same namespaces behind each time. Nothing
is read or written until every live replica runs the index table's migration. A refresh
that fails is noted on the pass and keeps the lines it had; it marks no owner's tags
pending and does not mark the pass behind, and the other namespaces go on. A retag that
raises stops this lane too.

### Attribution opt-out leg

A namespace's attribution opt-out list
([namespaces and sharing](../features/namespaces-and-sharing.md#attribution-opt-out))
rewrites its stored meeting maps right after the change is confirmed, and after a
meeting is moved into the namespace, for up to 60 seconds. The leg finishes what that
left: it reads the namespaces whose list is not empty with a digest of each list, 5,000
at a time in key order until it has read them all, and runs the rewrite
(`attribution_optout.rewrite_namespace`) of each whose digest differs from the one it
last recorded, or that it last ran 24 hours ago, which catches maps a released hold let
go and a rewrite that stopped.

A run rewrites each free map whose head names a listed person, then purges the versions
below every free head that no longer names one while a version below it does
(`speaker_matches.VERSIONS_NAMING`): the run's own rewrites, a meeting a sync wrote again
after the confirm, which `write_item` already relabelled, and a rewrite ClickHouse holds
since its publication. The leg records the digest and the time in a
`loom.code_index_state` row of the namespace, `attribution_opt_out`, under either memory
authority, only for a run that settled. A run that left a purge owed (a rewrite whose head
moved since its load, or one ClickHouse is still owed), or that could not read the list
or the holds over a page, is run again at the next pass. A namespace whose run failed is
noted on the pass and the leg goes on to the next. It starts no namespace once the pass's
deadline has passed, and a namespace it leaves with maps to rewrite marks the pass behind.

### Audit rows and pass ids

Each document a pass removes or defers leaves one `knowledge.document.removed` or
`knowledge.document.deferred` audit row with the sha256 of its address
(`address_sha256`), its item time and type, the cause, the source's name and the pass id;
the purge worker's `knowledge.document.purged` row carries `address_sha256`,
`purge_cause` and the purge's own pass id. The opt-out leg's purge of the versions below
a rewritten map's head writes the same row with `older_versions: true`, since the map
stays. No row holds a title, an address or an upstream id. The release leg's
`knowledge.delete` row names its documents by their hashes in `address_sha256s`, with
reason `legal_hold_released` and its pass id, and so do a
source retirement's `knowledge.delete` row and a `knowledge.source.exclude` row
(`address_sha256s` for the addresses excluded, `released_sha256s` for those let back in).

The Events tab of the audit log draws the rows of one pass as one line, grouped by
namespace, event type and pass id, and for a removal or a deferral by cause too: one pass
id covers one `govern_source` call, whose retention, follow-the-store and rule legs each
remove, and one line names one cause. Purges of older versions alone are a line apart
from whole purges, since one erasure id names both. The client builds the groups from the
rows it has loaded and reads a pass back when it is expanded; nothing is stored for a
group.

`audit.list` with `document` (an address, or a Drive or Slack link) matches the address's
forms against these hashes and the clear addresses of person deletes, moves and restores,
on the `(org, namespace, event_type)` prefix for ten event types; with `document_source`
and `document_day` it first reads the hashes of that source's `.removed` and `.deferred`
rows whose item time falls on the day, from the day's start less an hour, since no such
row is older than its meeting
([checking a document](../features/memory/retention-and-erasure.md#checking-whether-a-document-was-deleted)).
Both need a namespace admin.

## Blocked sources

A served source whose governed state cannot be read is `blocked`: its sync state's
`blocked` key lists the reasons, and `sync.status` reads `blocked` with the first reason
as `sync.reason`. Nothing is listed, fetched, written or deleted for it until the state
reads again.

| Reason                       | Cause                                                                                | Remedy                                                               |
| ---------------------------- | ------------------------------------------------------------------------------------ | -------------------------------------------------------------------- |
| `retention_unreadable`       | the controls row, or an acting change row, does not decode                           | set the retention again, on or off, or cancel each unreadable change |
| `holds_unreadable`           | the namespace's legal holds could not be read                                        | check again (a sync request)                                         |
| `exclusion_rules_unreadable` | a rule row does not decode, or the rules could not be read                           | remove the unreadable rules, named with `confirm`; check again       |
| `suppression_unreadable`     | reserved for the words kept out after erasures                                       | —                                                                    |
| `optout_unreadable`          | a recording or Drive source's namespace's attribution opt-out list could not be read | check again (a sync request)                                         |

A sync turn and a pass both write the reasons they checked and found, so a reason clears
at the first turn or pass that reads the state.

## In the dashboard

A namespace admin opens **Privacy and retention…** from a source's row menu, before
**Retire**, or from the source's details. On a source whose copies live elsewhere the
item stays in the menu, unavailable, and says that retention applies to a source whose
copies live in the namespace. The dialog reads the source with `knowledge.source.inspect`
as it opens and names it by its name. Its Retention section moves through these steps:

| Step        | What it shows                                                                                                                                                                                                                  | What it sends                                                                                                                                         |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| loading     | a loading line, no field                                                                                                                                                                                                       | nothing                                                                                                                                               |
| load failed | the error and **Try again**                                                                                                                                                                                                    | the read again                                                                                                                                        |
| unreadable  | a warning that the values are defaults, not what was saved; **Delete automatically** as **On** and **Off** with neither picked, and on gdrive a scope with neither picked; **Save** stays off until one is                     | **On**: a dry run of the days (and scope) picked; **Off**: the turning-off step                                                                       |
| editing     | **Delete automatically**, the days inside the kind's sentence, **Applies to** on gdrive, the namespace's or org's retention when it deletes first; a pending change that does not decode adds **Cancel the unreadable change** | **Save**: a dry run of the fields that changed (notion and linear always name `all`); the unreadable change's dry run, then a `cancel_pending` per id |
| quiet       | the dry run deletes nothing now: "No meeting transcript is older than 30 days."                                                                                                                                                | **Save**: the change, with no confirm                                                                                                                 |
| confirming  | the counts of the dry run, never a clock time (the hour starts at the confirm), and "Type _name_ to confirm"; **Delete and save** stays off until the name is typed                                                            | the change with `confirm` and the dry run's hash; `preview_stale` previews again and says the documents changed                                       |
| turning off | what keeps the documents without retention, by kind                                                                                                                                                                            | `retention_days: 0`, with no dry run                                                                                                                  |
| waiting     | a retention change already pending, when it applies, **Stop the deletion** and **Keep it**                                                                                                                                     | `cancel_pending`, or nothing                                                                                                                          |

Its **Exclusion rules** section lists every rule with who added it, what it deleted and
**Remove…**, which counts what comes back before the typed confirm (a `document` rule's
asks to let its document back in). **Add a rule** offers the kinds the source takes,
previews the matches and asks for the source's name when the rule deletes stored items;
the row's **Cancel** of a rule's pending change removes the rule through `set_rules`, and
a source blocked on unreadable rules offers **Save the exclusion rules again**.

The Documents page's **Exclude from its source…** sends an admin's `document` rule as a dry run
first, with the copy's title as the note; that one call says whether the source takes
rules, what deleting the copy removes, whether a legal hold covers it, and a Zoom
transcript's series (`meeting_id`). A source that takes none (`not_governable`,
`kind_not_ready`), a server without the op, and a writer get the restorable exclusion's
one-step confirm. Otherwise a dialog offers the restorable exclusion
(`knowledge.source.exclude`), **Delete for good now** (the `document` rule with `confirm`
and the dry run's hash) and, with a meeting id, **Never read this meeting series**, a
`meeting` rule whose own dry run is sent only when it is picked. A held copy cannot be
excluded, since excluding retires it and the hold refuses that, while a `document` rule's
deletion waits for the hold: the dialog opens on **Delete for good now** with the
restorable choice unavailable. A dry run that names a stored `document` rule for the copy
counts nothing, and a copy that rule names is still listed only while a hold keeps it, so
the dialog treats it as held, with nothing to add. A refused dry run leaves **Delete for
good now** unavailable with its words.

A recording source's dialog adds a Links section: turning **Recording links** on asks for
the source's name under the number of transcripts the server counted; turning them off
sends at once. Its **Delete transcripts Zoom has deleted** switch moves through the store
check: with no check, a failed or a stale one it offers **Check Zoom now**
(`start_store_check`); while one runs it shows "Checked 512 of 1,030." and reads the
source again every 10 seconds; from a done check, **Review and turn on…** sends the dry
run and then the same typed confirm as a retention change. Another kind shows that
documents deleted at the store are always removed. Each recording source's row shows the
check to admins: running, done (with **Review and turn on…**), failed or stale (with
**Check again**), and nothing once the source follows the store. The row of a served
source with no retention and no pending deletion says what keeps its documents ("No
retention: kept while Drive has them"), as `loom sources show` does, and Source details
summarise the retention, the pending deletions and what removals did to the decisions
mined from the source. The add form's **Delete automatically** sends `retention` with a
shared credential; on an answer whose `ignored_args` names it, the dialog stays open with
an alert that the source was added without retention and that **Privacy and retention…**
sets it after the upgrade, and offers only **Close**. The Zoom add form's **Delete
transcripts Zoom has deleted** sends `retention.follow_store`, and the form reads the
source back to say when the server did not apply it. Retiring a source without its
documents says that its retention ends and that its pending deletions are cancelled.

## Follow-the-store

Zoom deletes cloud recordings after the account's retention period, and its listing shows
only recent meetings, so a recording missing from a listing says nothing. A recording
source that follows the store (`follow_store` on its controls row) asks Zoom about each
stored transcript and removes those Zoom answers it deleted. Other kinds follow their
store always: a document deleted in Drive, Notion, Linear or Slack is removed by the sync,
and `follow_store` on them answers `BAD_CONFIG` (`follow_store_fixed`).

### Evidence of deletion

Loom acts on positive evidence only. The store check asks Zoom's "get meeting recordings"
(`GET /meetings/{uuid}/recordings`, `recording.recording_state`) for each stored
transcript's meeting instance (`metadata.ingested_from`):

| Zoom's answer                      | Series visible to the credential | Verdict                                                    |
| ---------------------------------- | -------------------------------- | ---------------------------------------------------------- |
| a completed transcript file        | any                              | present                                                    |
| recordings with no transcript file | yes                              | missing (the transcript file was deleted)                  |
| 404                                | yes                              | missing                                                    |
| 404 or no transcript file          | no, or not known                 | unknown                                                    |
| 403 on the recording               | any                              | unknown                                                    |
| a server error or a timeout        | any                              | unknown, asked once more at the end of the sweep           |
| 429                                | any                              | none: the slice ends and the credential waits 60 s         |
| 401, or a refused token exchange   | any                              | the check fails: "Zoom refused the credential: rotate it." |

A series is visible when Zoom answers its instance listing for the meeting id. A
transcript's meeting id is `metadata.source_meeting_id`, else the one its title names
(`sources.meeting_id_of`), else the instance listings' uuid-to-id map, else the source's
one configured id. A meeting id the source no longer configures is listed too, once a
slice, the first time Zoom answers 404 or no transcript for one of its transcripts; a
transcript with no meeting id is visible only when every configured id is. When no
configured id is visible the check fails: "Zoom no longer shows this source's meetings
to its credential." Only a missing verdict writes a candidate record
(`document_removals`, cause `store_deleted`); the check itself never deletes.

#### A recording in Zoom's trash

Moving a recording to the trash is how its owner deletes it: Zoom deletes it for good 30
days later with no further step, and the owner can restore it until then. What "get
meeting recordings" answers for a trashed recording has not been checked on a live
account. Either answer follows the store's deletion; only the timing differs:

- 404 (code 3301): the check and the follow sweeps count the recording missing once it is
  in the trash, so Loom removes its copy while the owner could still restore the
  recording.
- 200 with the files: the recording reads present while it is in the trash, so Loom
  removes its copy at the first follow sweep after Zoom deletes it for good (30 days after
  it was trashed), then the next governance pass. By then the meeting is more than 30 days
  old and only the weekly sweep asks about it, so that is within a week of the deletion.

An operator with a Zoom account finds out which applies:

1. Record a test meeting to the cloud with the audio transcript on, wait until its
   transcript is ready, and take the instance's `uuid` from Zoom's recording list
   (`GET https://api.zoom.us/v2/users/{userId}/recordings`).
2. Take a token of a server-to-server app with the recording read scope: a `POST` to
   `https://zoom.us/oauth/token` with `grant_type=account_credentials` and the app's
   `account_id`, its client id and secret as Basic auth.
3. Call `GET https://api.zoom.us/v2/meetings/{uuid}/recordings`, the uuid URL-encoded
   twice when it starts with `/` or holds `//`. It answers 200 with a `TRANSCRIPT` file.
4. Move the recording to the trash in the Zoom web portal and call the same URL again. A
   404 with code 3301, or a 200 with no completed `TRANSCRIPT` file, is the first case; a
   200 with that file is the second.
5. Delete the test recording from the trash.

### The store check and its states

`set_retention` with `start_store_check`, sent alone, starts a check (`sc_` and 12 hex
characters): it writes the state row `running`, with `total` from the source's document
count and the id of the check it replaces, under the sources lease (five statements). The
new check's first slice cancels the replaced check's open candidates before it records
any, since an open record of an address hides it from a new one; when that cancel fails,
the id stays for the next slice. A running check is answered as is; a pending
`store_check` change refuses with `change_pending`, since a new check would cancel the
candidates that change is bound to; a source that follows the store refuses with
`BAD_CONFIG` (`follow_store_on`), since its sweeps ask Zoom already and governance removes
only the follow and confirmed candidates; source syncing off on the deployment refuses
with `BAD_CONFIG` (`sync_off`). The answer's `store_check.check_id` is the id a later
`store_check` change names in `next.check_id`; the audit row of a start has the action
`store_check` and the same `check_id`, and a call answered with the running check reads
`unchanged`.

The state row in `loom.code_index_state` holds the source id in `state_value` and a JSON
`detail`: the check's id, the id of the check it replaced until its first slice cancels
that one's candidates, state, `checked`, `total`, `missing_at_store`, start and end,
error, keyset cursor, the retry list (at most 200), `next_attempt_at`, and the two follow
sweeps. A row of another source id reads as `none`; a row that does not decode reads
`failed` ("Loom couldn't read this check; check again."), never `done`. Every write is a
read, merge and write under the sources lease, so a start and a worker slice never write
over each other. The answer's `stale` is computed at read: a `done` check whose
`usable_until` (7 days after it finished) has passed.

### Turning it on

`follow_store: true` is saved in a change of its own (`one_change` with a retention
field) and needs a done check: otherwise a dry run answers `store_check` with no
`would_delete`, and a confirm answers 409 `PRECONDITION_FAILED` (`store_check_required`).
From a done check, the plan is the check's candidates whose documents are still live
copies of the source, the same at every `as_of`, so the preview hash and its buckets work
as for retention. With no item it is on at once, and when the check found transcripts
whose copies are gone already, the check id goes into `unsettled` under the lease and
its candidates are cancelled after it: no change settles them, and their open records
would hide those addresses from the follow sweeps. Otherwise the confirm opens a pending
change of cause `store_check`, `previous` `{"follow_store": false}` and `next`
`{"follow_store": true, "check_id": …}`. The confirm also re-reads the check under the
lease, so a check replaced or gone stale after the preview refuses. The check wrote the
candidate records, so the confirm writes none.

Cancelling a pending `store_check` change cancels by its `pc_` id, which names no
candidate: the check stays done with its candidates, and **Review and turn on…** previews
the same documents until the check goes stale or is replaced. `follow_store: false` is in
force at once. Under the lease it puts the follow id and the ids of the checks that turned
the switch on into `unsettled`, then writes the controls; after the lease it cancels their
candidates. Either switch, like a retention save, rewrites a controls row that does not
decode with the defaults and clears `retention_unreadable`. A retry finds the switch off and answers unchanged, so governance finishes a
cancel the op did not. A governance pass that reads the new controls removes nothing, and
one that read the old ones stops at its next batch's version check. A held transcript that
check found stays deferred and is removed when its hold is released
([released holds](#released-holds)). Beside a pending retention change it answers
`change_pending`, since that change's `next` carries `follow_store: true` and would turn it
back on when it applies. A follow sweep reads the controls again when it ends, a failed one
too (its records are written before a later page or its save can fail), and cancels the
follow id's candidates when the source no longer follows, since the op's cancel may have
run before its records.

### The worker

The `knowledge_store_check` worker (every 300 s, a pass of at most 240 s, 15 s after a
pass that left work, `LOOM_KNOWLEDGE_STORE_CHECK_BEHIND_INTERVAL_SECONDS`) finds its
sources with three statements: the controls rows with `follow_store` on, every store check
row that names a source id, and the active sources. A served recording source with a
running check or with `follow_store` on is due. A store check row no active source holds
(a removal by a build without follow-the-store leaves one, as does a slice that saved
after its source was removed) is settled first: under that name's store check lease, the
candidates of its source's follow id, its check and the check that one replaced are
cancelled, then the row is emptied unless it changed meanwhile. One statement more finds
which of their namespaces are inactive, and those rows are left alone. A source added
again under such a name waits until its row is settled. It serves the due sources in
lanes, one
per credential (the first 16 hex characters of the credential's sha256, held in memory
only), at most 32 lanes side by side; with more credentials, those left out come first in
the next pass, from a cursor that names a lane by its first source's id. The next pass
starts at the lane that holds that source, else at the first lane named after it, so a
lane whose sources changed between passes keeps its turn. Each lane asks
Zoom twice a second (`PACE_S` 0.5 s), well under Zoom's per-account limit beside the
sync's own calls, and stops at 80% of the pass. Within a lane the running checks go first,
oldest first, each taking an equal share of the time left; follow sweeps keep at least a
quarter of the lane's time (`FOLLOW_FLOOR`) while a check runs. A follow sweep reads the
stored transcripts of the last 30 days every day and every stored transcript every week,
each resuming from its cursor, and writes `store_deleted` candidates under the change id
`follow_store:<source id>`.

A source the store made wait has no slice and is not counted as work left, so it does not
keep the worker on its 15 s cadence. A 429, or a server error on the token exchange or an
instance listing, makes the credential wait 60 s: the slice ends, and the later sources of
its lane take the same wait without asking Zoom. A follow source whose credential Zoom
refused, or which sees none of its meetings, waits an hour (a check fails instead). The
first pass after the wait takes it up. A slice that changed nothing writes no state row,
and a slice that raised is noted as the pass's failure, which takes the supervisor's retry
wait.

The worker never deletes and never takes a source's turn lease: the governance pass
removes the candidates (step 4 of [the pass](#the-governance-pass)), decided on each
document's head. A document whose head is gone is removed (the record closes, with no
tombstone); a live head is removed only when it still carries the source's tag and, if the
record names a document id, that id; any other is cancelled, since the sync writes a
transcript again only when Zoom lists it. A controls version that moved between batches
stops the leg until the next pass.

Each verdict counts on `loom.knowledge.store_check.checked`, by `mode` (`check` or
`follow`) and `verdict`; the pass's public counts are `checked`, `missing` and `failed`
([telemetry](../features/observability/telemetry.md)).

### Throughput

A lane serves about 0.8 × 240 / 0.5 ≈ 384 requests a pass. A busy cycle is 240 + 15 =
255 s, about 14 passes an hour, so a lane asks about 5,400 times an hour; with more than
32 credentials, each gets 5,400 × 32 / M. A check of 10,000 transcripts alone on its
credential takes about 1.9 hours, about 2.5 hours beside follow sources, and two checks on
one credential beside follow sources about 4.9 hours. Follow mode at 10,000 stored
transcripts (1,000 of them recent) needs about 2,400 requests a day per source. The floor
of a quarter of a lane, about 32,000 requests a day, keeps about 13 such sources per
credential on schedule while a check runs and about 50 without one, so every stored
transcript is asked about at least every 7 days.

## Rolling upgrades and the fleet gate

Migration 254 adds the three tables. A build a release behind reads neither and never
rewrites them, so it cannot drop a retention set here, and it never fetches by them. So
that no such build syncs an item past a retention it does not read, every write of
source controls (`set_retention` that writes or starts a store check, an add with
`retention` or `recording_links`, an update of `recording_links`) answers `OVERLOADED`
with `retry_after_s` 30 until every live replica runs migration 254; a dry run is
answered. The governance worker runs on the leader only. The rule is
[rolling upgrades](rolling-upgrades.md) rule 334. Migration 260 adds the rules table,
and every rule write waits for it the same way (rule 367). A build that reads every
row of the rules table as an exclusion rule takes a [profile row](#profile-rows) for one
it cannot decode and blocks the source, so no profile row may be written while such a
build serves. For the same reason a rule of the kinds `author`, `label`, `container`,
`path_prefix` or `min_length` is written, by `set_rules` or by an add, only once every
live replica runs migration 295 (rule 530); a dry run, and a call that adds only the
earlier kinds, are answered. A replica without follow-the-store keeps the switch as
stored but neither checks Zoom nor removes what Zoom deleted (rule 401).

The thread cut needs no gate (rule 483). Its two keys of the governance row,
`thread_after` and `purge_owed`, hold no change id, and a build a release behind keeps
both as stored when it writes the row, so an owed purge waits for this build's next pass
rather than being lost. That build writes a thread whole and applies a change that only
cuts threads at once; this build's next pass cuts them.

## Memory authorities

Under the Postgres memory authority document lifetimes are bounded by source retention
and namespace retention, never by table TTLs: governance removes through the document
funnel (`knowledge_heads` first), and the purge worker finishes. The four tables and the
governance rows stay in ClickHouse in both modes, placed with `knowledge_sources` for the
move to Postgres ([storage authority](storage-authority.md)).

## Removing a source

Retiring or deactivating a source, under the sources lease, writes its pending changes
`cancelled`, writes its controls back to the defaults (so a governance leg that is running
stops before its next batch), and resets its governance row, keeping the `unsettled` ids
and adding the changes just cancelled. A recording source's row also gains its follow id
(`follow_store:<source id>`, when it followed), its store check's id and the id of the
check it replaced, when that check has not run yet, and its store check row is written
empty. A removal cancels those ids' candidate records after the lease; what it could not
finish, and the ids of sources retired with their namespace or repository, the next
governance pass settles while the namespace is active. A store check row a removal left
(by a build without follow-the-store) is settled by the store check worker
([the worker](#the-worker)), and a check started on a source added again under the name
cancels that row's candidates before it writes its own. A source added again under the
name reads none of it: every row names the source id it was written for. Erasing the
namespace deletes the four tables' rows once every sync turn and governance visit of its
sources has ended.

## Removing a source for good

`knowledge.source.remove` with `delete_documents` removes every copy of a source's
documents for good (a person's act: MCP refuses the field). It waits for the fleet
([rolling upgrades](rolling-upgrades.md) rule 522), then, under the sources lease, counts
the live copies where they live (the namespace, the mirror for a mirrored source, the
source's key range for an assigned one) and writes a change of cause `source_removed`,
state `applied`, with the count, the reason, the requester and who confirmed it, before
the retired source row, and stamps the change and the queue entry with one time, to the
millisecond. The retirement queue takes the change only at its entry's own time, so a
change left by an earlier request that failed before it retired the source never turns
a later removal that keeps the copies restorable into one for good, even within the
same second. After the lease it removes copies
through `document_removals.privacy_remove` for up to the request's bound and answers
what is left, then emails the source's admins (a mirrored source's count withheld). The
sync worker's retirement of the removed source and the retirement queue's entry read the
change first: with it, they remove the rest the same way, page by page, skip what is
already deferred under the change, and clear the request once only held copies are left;
a held copy waits under cause `source_removed`, and the `("*", "source_removed")`
evaluator removes it at the release. Once the live copies are gone, each removal also
records the source's copies deleted restorably inside the restore window (by a removal
that kept them, an exclusion or the sync), no earlier than the source's registration, so
an earlier source of the same name keeps its own: a restore of one answers `purged`, and
the purge deletes every version. A copy a privacy record already covers is left alone. A change they cannot read skips the source with a
logged error and never falls back to a restorable retirement; without one (a removal
that kept its documents), they retire restorably. A worker pass removes inside its
time budget and its document bound, which each removed copy lowers. The audit row names
the reason, the requester sent (a principal, or an email address as its org-salted person
hash, `requester_person_sha256`, the form an erasure's audit row gives a person; none
when the caller is the requester, whom the row names as its actor), what is left and the
change id; the change row holds the requester in full.

## Every action on every surface

| Action                                        | Op                                                        | MCP      | Python SDK                                    | TypeScript SDK                                   | CLI                                                                                 | Dashboard                                                                                                   |
| --------------------------------------------- | --------------------------------------------------------- | -------- | --------------------------------------------- | ------------------------------------------------ | ----------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| Read retention, pending changes, counts       | `knowledge.source.list`, `knowledge.source.inspect`       | yes      | `agent.client.knowledge.source_inspect`       | `loom.call("knowledge.source.inspect", …)`       | `loom sources show`; `loom knowledge source list`, `inspect`                        | the source's row; Source details' **Privacy and retention**                                                 |
| Preview, confirm, cancel                      | `knowledge.source.set_retention`                          | no       | `agent.client.knowledge.source_set_retention` | `loom.call("knowledge.source.set_retention", …)` | `loom sources retention`                                                            | **Privacy and retention…**; the row's **Cancel**                                                            |
| Add, preview, remove an exclusion rule        | `knowledge.source.set_rules`                              | no       | `agent.client.knowledge.source_set_rules`     | `loom.call("knowledge.source.set_rules", …)`     | `loom sources rules`; `loom knowledge source add --rule-json`                       | **Privacy and retention…** → Exclusion rules; Source details' **Excluded**                                  |
| Delete one document or its series for good    | `knowledge.source.set_rules` (`document`, `meeting`)      | no       | `agent.client.knowledge.source_set_rules`     | `loom.call("knowledge.source.set_rules", …)`     | `loom sources rules add --document --reason`, `--meeting`                           | the Documents page's **Exclude from its source…**                                                           |
| Remove a source with its documents for good   | `knowledge.source.remove` `delete_documents`              | no       | `agent.client.knowledge.source_remove`        | `loom.call("knowledge.source.remove", …)`        | `loom knowledge source remove --delete-documents --reason`                          | a source's **Retire…** → **Remove its documents for good**                                                  |
| Set retention when adding                     | `knowledge.source.add` `retention`                        | no       | `agent.client.knowledge.source_add`           | `loom.call("knowledge.source.add", …)`           | `loom knowledge source add --retention-days`, `--retention-scope`, `--follow-store` | the add form's **Delete automatically**; the Zoom add form's **Delete transcripts Zoom has deleted** switch |
| Turn recording links on or off                | `knowledge.source.add`, `update` `recording_links`        | `update` | `agent.client.knowledge.source_update`        | `loom.call("knowledge.source.update", …)`        | `loom sources links`; `loom knowledge source add --recording-links`                 | the Zoom add form's **Recording links** switch; **Privacy and retention…**                                  |
| Check Zoom, follow Zoom's deletions           | `set_retention` `start_store_check`, `follow_store`       | no       | `agent.client.knowledge.source_set_retention` | `loom.call("knowledge.source.set_retention", …)` | `loom sources retention --check-store`, `--follow-store`                            | **Privacy and retention…**; the row's **Review and turn on…**                                               |
| Warn of documents a hold keeps past retention | `knowledge.legal_hold.place`, `get`, `list` (`conflicts`) | yes      | `agent.client.knowledge.legal_hold_place`     | `loom.call("knowledge.legal_hold.place", …)`     | `loom holds`                                                                        | the hold dialog and the hold page                                                                           |
| Recently deleted past retention               | `knowledge.list` `deleted_only` (`past_retention`)        | yes      | `agent.client.knowledge.list`                 | `loom.call("knowledge.list", …)`                 | `loom docs deleted`                                                                 | Recently deleted (Restore unavailable)                                                                      |
| Check whether a document was deleted          | `audit.list` `document` or `document_day`                 | yes      | `agent.audit.list(document=…)`                | `loom.call("audit.list", …)`                     | `loom audit document`                                                               | Audit log, **Check a document**                                                                             |

`set_retention` and `set_rules` are not served on MCP, nor `remove` with
`delete_documents` or `exclude` with `mode: privacy` (`OP_NOT_ON_MCP`, naming where a
person does it): they delete documents for good, and only a person decides that, at a
surface that shows the counts and asks for the source's name. An agent reads the retention and the rule counts through
`knowledge.source.inspect`. Nor is `knowledge.source.add`, whose input can carry a
credential: an agent turns recording links on or off with `knowledge.source.update`.
