# Speaker erasure

A person's words in a meeting transcript, a Slack thread or an issue's comments sit in
documents other people also wrote in. A user or namespace erasure removes whole rows; it
cannot remove one person's turns from a shared transcript. `erasure.speaker_preview` is
the first step of that erasure: an admin names one person by email, Slack member id,
upstream account (`KIND:ID`) or the name transcripts show, and Loom answers where that
person's turns are, each upstream id it matched and the step that found it
([upstream ids and how they were found](#upstream-ids-and-how-they-were-found)), a
repository's change-history rows by the person's login and the mirrors of per-item
sources ([change history and mirrors](#change-history-and-mirrors)), what it could not
check, the names the person may appear under, the titles that name them, the documents
on legal hold, and the decisions that quote or name them. It changes nothing in the
sources and writes its record, hashes only
([what the preview writes](#what-the-preview-writes)).
`erasure.request` with `scope_type` `speaker` then erases what the preview answered, the
code plane's rows by the person's code-host logins and the person's words in each mirror
the request includes ([the erasure](#the-erasure)), and keeps the person's turns out of
every later write of those namespaces ([suppression](#suppression)). The caller's side is in
[retention and erasure](../features/memory/retention-and-erasure.md#a-persons-words-and-items-across-sources).

## Who may preview

`erasure.speaker_preview` needs the writer role on the org; the handler authorizes every
namespace it names (`skip_namespace_authz`), since `namespaces` is a list:

| Request                      | Admitted when                                                                                                                                                    |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| One namespace                | The caller is admin there (`authz.row_in_scope`, a grant counts), or an org admin whose org-wide view reaches it.                                                |
| Several namespaces           | An org admin (`authz.org_wide_admin`) whose org-wide view reaches each of them.                                                                                  |
| `["*"]`                      | An org admin. Loom searches the first 500 namespaces, by name, that hold a turn map or a discussion document, leaving out what the org-wide view does not reach. |
| A mirror's or a store's name | Never: `acl-` and `crs-` names are refused by name, and the namespace list of `["*"]` leaves them out in SQL (`not_reserved_sql`).                               |

The org-wide view (`server/erasure/app/speaker_authz.py`) is what an org admin reaches
without a grant, on a token its principal uses itself (`authz.org_wide_admin`): every
namespace but the restricted ones hidden from them (`restricted_namespaces_hidden_from`),
the repositories their reach does not cover (`repositories_hidden`) and the collections
they may not read (`sharing.readable`; a platform admin reads every collection). The
preview answers titles, addresses and turns, so an org admin who names a namespace outside
that view is refused with the words of a missing grant, "Previewing an erasure needs admin
on '{namespace}'.", the same answer as for a namespace that does not exist, and `["*"]`
leaves such namespaces out. When the restricted namespaces or the repositories cannot be
told, the view admits nothing: a named namespace the caller is not admin of is refused,
and `["*"]` answers "cannot preview '{org}': namespace classification unavailable". The
erasure's own check (`erasure.request`) reads the view without the repositories left out:
deleting what the person wrote in a repository reads none of it.

A decision found in another namespace (a decision copied there from this namespace's
documents) is listed only when the caller administers that namespace. Otherwise it is
counted in `decisions_outside_scope`, whether it quotes or names the person, and nothing
of it is answered. A decision that quotes the person on any page of documents is listed
as quoting only, never also as naming.

## How one person is matched

A turn map (`loom.discussion_turns`) stores each document's participants and speaker
turns at one revision, and its `speaker_keys`: `email:<address>`, `slack_id:<member id>`
and `name:<normalized label>` (`discussion.speaker_key`, with `discussion.normalize_name`:
NFKC, case folded, spacing collapsed). The preview builds the same keys from the
identifiers given, so the statements match by key and never parse text.

The matcher (`server/erasure/domain/speaker_match.py`) decides per document which turns
and which participants are the person's:

- A turn whose participant carries one of the person's emails matches by email.
- In a chat, a turn whose participant carries one of the person's Slack member ids
  matches by Slack ID. A meeting store's user id is never compared.
- A turn whose participant carries one of the person's upstream ids (`uid:<kind>:<id>`,
  a kind of `discussion.UID_KINDS`) matches by account.
- A turn whose label is one of the names given matches by name, unless its participant
  has an email, or a participant of that name has an email that is not the person's. Two
  people of one name are never merged by name.
- A participant with no turn (listed on the meeting, never transcribed) matches by the
  same rules and is listed as `participant_only`.

A document's `match_basis` is `email` when anything in it matched by email, else `uid`
(an upstream id the preview matched, or a keep-out entry's), else `slack_id`, else
`name_only`. Name-only matches can be other people of the same name: every surface lists
them first. Each document's `role` says what the person is to it: `participant` when no
turn of it is theirs (an attendee, a mail thread's recipient), else `spoke` in a meeting
or a chat, and in a written thread `authored` when its first turn, the body, is theirs,
else `commented`. An issue's map lists its author first and holds no body turn when the
body is empty, so its first turn is taken as the body only when that author wrote it: a
first comment by someone else never makes them the issue's author. A participant marked as
the last editor of a passage another author created (`Participant.edits_unattributed`) has
no unit of their own there: the source credits the edit to the passage's author, so the
document is not listed for that edit and is counted under `edits_unattributed`.

The Slack member ids of an email come from the workspaces the namespaces' Slack sources
read: one `auth.test` a token and one `users.lookupByEmail` a workspace and email, with
workspaces asked side by side. A token without `users:read.email`, or a workspace that did
not answer, is a line of what could not be checked, never a "no member" answer.

A transcript stored with no turn map, or with a turnless `section` map, is read back
from its `<label>: <text>` paragraphs (`speaker_text.paragraph_turn_map`) or a Meet
export's markers. Such a map has no participants, so only a name finds the person in it.

## Upstream ids and how they were found

`identifiers.upstream_ids` takes `KIND:ID` values, the id as the source writes it, at most
20: `KIND` is the code host's (`github`, `speaker_match.UPSTREAM_KINDS`); a chat member id
goes in `slack_user_ids`. Any other kind is refused 422 with the kinds named.

Before any block, the preview resolves the person's ids (`speaker_match.resolve`), each
with its `step`:

1. `email`: a chat member id a chat map stores beside one of the person's emails on one
   participant (S8, over the namespaces searched).
2. `slack_id`: every member id the chat workspaces' lookup by email found, in each
   workspace; an id also stored keeps `email`. An email's stored id never hides another
   the lookup found, such as an account made again or one of another workspace.
3. `supplied`: each id given, which keeps `supplied` where an email also resolved it. A
   code-host login is always given: no map stores one beside an email.

`identifiers.left_out_slack_user_ids` names member ids the first two steps found that are
not the person's, such as another member's account under a reused email: they are none
of the person's ids, no `resolved` line lists them, and no names pass asks them. An id is
given or left out, never both (422). A left-out id matches no document, but a document
that stores the email beside it still matches by the email, and the erasure, keyed by the
email, removes those turns too.

S8 reads at most 100 rows a namespace, one past that bound (`LIMIT BY namespace`), so a
namespace with many ids never takes another's share. A namespace holding the row past its
bound was not read in full: none of its ids is answered, and it is left unsearched, in
`unchecked_namespaces`, rather than searched for part of the person's ids.

An erasure request takes at most 20 Slack member ids (`scopes.MAX_IDENTIFIERS`), and the
request built from the answer carries every chat member id the answer matched. So the
preview takes the namespaces in name order, each while the ids given, those its maps store
beside an email and those its workspaces' lookups found, with the earlier namespaces' ids,
number at most 20; a namespace that would take them past is left unsearched, in
`unchecked_namespaces`, and none of its ids keys another. An id left out does not count.
The answer names no id of a namespace it left unsearched, so leaving ids out helps only
with ids it shows from the namespaces it searched; previewing the namespaces left
unsearched again checks each one whose own ids fit. A namespace that stays unchecked on
its own, such as one where an address several members share sits beside more than 20
ids, is previewed with the person's member ids or names instead of the email, which
leaves out the documents that match only by the email.

The chat member ids key every block, wherever S8 or a lookup found them: an erasure built
from the answer (`speaker_request_from_preview`, `speakerRequestFromPreview`) sends them
as `slack_user_ids`, and the erasure keys every namespace it names by each one, so a block
keyed by fewer would list less than the erasure removes. S1m, which picks the namespaces a
block reads in full, takes them all too. A block answers them in `matched_ids` where its
namespace holds a chat source or a chat document (S3m), or a map storing one beside an
email: every block whose documents they may key. Each such block also lists every chat
member id found from an email in `resolved`, by email: with the workspace whose lookup
found it, or with no workspace for an id only S8 found. A request builder of an earlier
release reads only `resolved`, so it still keys the request by every id a listed document
was matched by. A code-host login given is the person's in every repository namespace
searched, answered as the change histories searched write it: a login is compared
case-insensitively, so `octo` given is answered as `Octo` where the rows write `Octo` (in
each spelling they hold), and as given where none holds it, since a keep-out entry and a
text name the login as stored. Each entry of `matched_ids` holds the id in clear beside
`id_sha256` (`person_hash(org, 'uid', '<kind>:<id>')`), and for a chat member id its
`display_names` (the labels of its turns this preview lists), its `current_name` and
`no_display_name` when it has neither. The current names come from one names pass a chat
workspace (`knowledge/app/person_directory.py`), on the workspaces the lookup by email
already answered (no second `auth.test`), with the workspace's token on its drawer's
budget (`users.info`): each workspace that a searched namespace reads is asked every chat
member id, since every block may answer each one. A workspace read only by namespaces left
unsearched is not asked, so it spends no budget and names no id. A pass that fails or runs
out of time, or a chat source whose token opens no workspace that answered (`auth.test`
failed, its budget refused the call, or its credential no longer opens), never reads as
"no name" in that source's namespace: an id with no name carries no `no_display_name`
there, and each such chat source answers `directory_unreadable` in a block that matched an
id with no name. Another namespace, whose own chat sources answered, still says when an id
has no name there. The ids find the documents their maps key: each block matches with the
chat member ids and `uid:<kind>:<id>` keys added to the person's.

`search_forms` holds every form a text may name the person by (`keep_out.forms_of`):
the emails, the ids given and matched, each chat member id's `@` forms with its display
names and current name, and the names given, each once. The ids and the forms are
answered to the requester only, who may read every item the preview lists; the preview
record, the audit row and every later record hold hashes alone.

## What could not be checked

Each namespace's `unchecked` lines name a source and a count, per reason:

| Reason                      | Means                                                                                                                                                                                                       |
| --------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `no_participant_emails`     | Transcripts whose participant list holds no email: an email cannot find the person there. The hint says when the app lacks the participants scope.                                                          |
| `no_participants_stored`    | Transcripts with no participant list at all: no map yet, none kept, or a Zoom app without the participants scope, which the hint names.                                                                     |
| `names_only`                | Meet exports, which carry names only.                                                                                                                                                                       |
| `slack_email_scope_missing` | Slack documents of a workspace whose token may not read emails.                                                                                                                                             |
| `slack_unreachable`         | Slack documents of a workspace that did not answer.                                                                                                                                                         |
| `directory_unreadable`      | A chat source whose workspace's member names could not be read (a refused or failed call, the deadline, or no workspace answered for its token), where the block matched a member id it may hold; no count. |
| `no_author_ids`             | A source whose items name their authors by an account its maps do not key (`KindSpec.authors_unkeyed`), or a repository whose change history is read from elsewhere: no email or id finds them; no count.   |
| `edits_unattributed`        | Documents that hold only the person's edits of passages others created: the source credits each edit to the passage's author, so the erasure leaves them.                                                   |

When nothing matched and something could not be checked (an unchecked line, a namespace
left unsearched, or a mirror line whose count the caller may not see), `leads_with_unchecked`
is true and every surface shows the lines before the empty result. Name suggestions come
from the same reads: labels of the person's strong matches that the names given lack, and
labels of the unchecked sources, the uploads among them (S4t reads an upload's missing
`source:` tag as ''), that resemble a name given or an email's local part, each with its
item count per source and a sample turn. A label whose sampled participant its map marks
as a bot or an app (`non_human`, which a chat sync sets from the workspace's member
directory) is never suggested. A suggestion matches nothing until it is added as a name.

## Change history and mirrors

A repository namespace whose entry reads its change history from the code host
(`person_rows.login_repositories`) lists the rows the person's code-host logins wrote
(`pr_history.rows_by_author`, the whole ledger, a login compared case-insensitively):
their merged changes, review comments, issues and unmerged changes by `author`, and the
read-back rows of their merged changes by `pr_number`, since a read-back row holds no
author. Each `code_rows` entry is `{repository, number, row_kind, time}`, newest first; a
block lists 1,000 and counts the rest in `code_rows_more`. Under `["*"]` the repository
namespaces in the caller's view that hold a row by the logins are searched too, counted
under the same bound as S0's; the read binds those repository namespaces, so it stays in
each table's (org, namespace) key range, and an org with none reads nothing. The same
read (`authors_by_namespace`, over the named repository namespaces otherwise) answers how
each searched namespace's rows spell the logins.

An entry whose history is read from elsewhere (another forge's API, `forgejo`, or the
mirror's git log, `git`; `person_rows.histories_elsewhere`) names its authors by that
forge's accounts or by the commits' author names, which no code-host login is, so its rows
are not searched by login. With logins given, its namespace's block answers an `unchecked`
line `no_author_ids` named by the repository, with no count; under `["*"]` each such
namespace in the caller's view is searched for that line, counted under the same bound.

Each namespace with per-item sources answers one `mirrors` line for the namespace's live
mirror, where their copies live (`mirrors.live_mirrors`, one read for every such
namespace, the first live mirror by name as the sync reads it; a source's registry row
names none): the mirror's name and the sources whose copies it holds, and the person's
live documents there (S1c) for a platform admin only. A per-item source is a mirrored one,
or one assigned to a worker and switched to `namespace` access while the copies the switch
left in the mirror wait to be retired: such sources' copies there are counted as their
retirement counts them (`source_retirements.holding_at`), one read of each mirror for all
of its such sources, and one with none left there is on no line. A namespace with no live
mirror yet holds no copy and answers no line. The line is the same whether the person has
items there or not, so it tells nobody else anything. A person erasure takes the text out
of the change-history rows ([`speaker.code_rows`](#steps)) and erases the person's words
in the copies of each mirror line its request includes, whether or not the requester can
read the mirror; a line it leaves keeps its copies, which removing the source or erasing
the namespace removes. The line names a switched source in `retiring`: the switch is
retiring its copies, which need no action.

## Statements

Every statement is in `server/knowledge/store/speaker_matches.py` and binds speaker keys,
never text but S5's pattern. Four run once for all namespaces (S0 only for `["*"]`, S8
only with emails); the others run per namespace that may hold the person:

| Statement | Reads                                                                                                                                                                   |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| S0        | The org's namespaces with a turn map or a discussion document, by name, never a reserved name (both legs carry `not_reserved_sql`).                                     |
| S6        | The saga's: the heads of a namespace whose map names the person by email, Slack id or a name alone, by address after a given one.                                       |
| S1m       | Which of the namespaces have a map naming one of the person's keys.                                                                                                     |
| S3m       | Per namespace and source, the documents that cannot be checked, by reason.                                                                                              |
| S5m       | Per namespace, the live discussion titles and topics holding a token sequence of a name given or an email's local part.                                                 |
| S1, S1d   | The live and the deleted heads whose map at the head's revision names a key: a match at an older revision is not listed.                                                |
| S1c, S1dc | How many heads S1 or S1d holds in all, read only when its list of 1,001 is full.                                                                                        |
| S2        | With names given, the heads no map places, read back from their text.                                                                                                   |
| S4t       | With a source that cannot be checked, its 500 most common labels, from the turn maps' speaker keys alone.                                                               |
| S4        | The item counts of the labels kept for the suggestions, each with a sample document where the label speaks, not only attends.                                           |
| S5        | The titles naming a suggested label.                                                                                                                                    |
| S7        | Under the Postgres memory authority, the map keys of heads ClickHouse is still owed.                                                                                    |
| S8        | The member ids the chat maps store beside one of the person's emails on one participant, each map at its latest revision naming one, 100 rows a namespace and one more. |

The change-history reads are in `server/code/store/index/pr_history.py`: `rows_by_author`
and `authors_by_namespace` bind the logins and the namespaces and read each table's live
rows with `FINAL`.

S4t reads only the speaker keys and the heads' tags, since it runs over every map of a
namespace. S4 reads the turn labels for its sample, but only of the maps that hold one of
the few labels kept, and keeps only those labels, so its memory grows with the labels
kept. A kept label can still sit in most maps of a namespace, such as the person's own
label in a daily meeting: S4 then reads the turn labels of those maps.

S5 and S5m match a title by whole words: one re2 pattern (`title_pattern`) holds a
needle's words as consecutive words of the title, case ignored, the way
`text_names_person` splits words. A needle inside a longer word ("ana" in "Management")
is no match, so the 200 titles a namespace answers are titles that name the person. The
needles are `normalize_name` words, so the title is matched in NFKC with ß as "ss":
"Anna Weiß" names the title "1:1 Anna Weiss", and full-width letters read as their plain
forms.

Under the Postgres memory authority a head can be committed in Postgres before its
ClickHouse row lands. The preview reads the namespace's owed heads (one Postgres
statement, `documents.heads_owed_in`), then S7 for their maps at those revisions, so a
head that matches is listed at its committed revision, live or deleted. A namespace with
more than 1,000 owed heads is not read in part: it is answered in
`unchecked_namespaces`.

## Bounds

One call holds at most 4 namespace blocks at once, each reading pages of 20 documents, so
memory stays bounded whatever the namespaces hold. One 20-second deadline covers the call:
the chat lookups by email and the names passes end within its first 10 seconds (each Slack
call bounded by the time left), no block starts after it, and a namespace left is answered
in `unchecked_namespaces`, never dropped. The mirror lines count the copies worker
sources at namespace access left in at most 200 mirrors, in namespace order
(`MAX_MIRRORS_COUNTED`), 4 at once, each in one ClickHouse statement for every 500 such
sources it holds and, under the Postgres memory authority, one Postgres statement before
them; a namespace whose mirror is past them is answered in `unchecked_namespaces`, and one
previewed alone is always counted. A namespace lists at most 1,000 live and 1,000
deleted documents, and counts the rest in `documents_more`: every head past the list whose
map names one of the person's keys (S1c), not only the one S1 read past it. At most 200
titles and 500 decisions of each kind, and 1,000 change-history rows (the rest counted in
`code_rows_more`). `["*"]` runs S0 over the caller's org-wide view
(`every_namespace_scope`: no restricted namespace it may not read, no collection it may
not read, no mirror) with a limit one past `erasure_preview_org_max_namespaces` (100,000
by default, 10,000 to 1,000,000), a live setting of the platform admin. More rows refuse
the preview 422 `preview_org_too_large`, naming and counting none of them, since the count
of a view's namespaces is itself something the caller may not be meant to learn; the
message names the setting and `namespace.list`, and previews of named namespaces, 500 a
call, reach every one. The dashboard answers the refusal with its own line and opens the
Chosen namespaces picker, and `loom erasure speaker preview --unchecked-from FILE`
previews the next 500 namespaces a saved preview did not check, its saved file listing the
rest.

## Legal holds

Each listed document reads the namespace's active holds once and the head's every
`source:` tag ([legal holds](legal-holds.md#what-a-hold-covers)), so a document is
`on_hold` with the holds that cover it, `H-7`, whichever of its sources a hold names, a
deleted head included. When the holds cannot be read the preview answers 503
`HOLDS_UNREADABLE`: it never lists a held document as erasable.

## The preview's hash and its changes

`turn_sha256` hashes a turn's speaker and its words, spacing and case ignored, so a
re-sync that only reflows text keeps it. `preview_sha256` hashes each answered
namespace's part: per document, the selected labels' name hashes and the selected turns'
hashes, whatever their order. The confirmation computes the same parts from the preview's
record, one namespace at a time. A
`selection` from an earlier answer narrows each document it names to the matched labels
it names (`[]` leaves the document out); a document it does not name erases every label
matched in it. The CLI and the dashboard send only the documents the admin narrowed, each
with the names added since, so a name added from a suggestion is selected wherever it
matches. `earlier` with `earlier_revisions` make the answer's `changes` say what moved in
the sources since: turns of the person that changed, new turns by them, threads or
transcripts with new turns by others only, new documents that match, and documents
deleted. A live document still at the revision the earlier answer read has no line,
listed or not: a turn matched or selected only now, or the document left off the list,
comes from the request (its identifiers, its selection, the list's cap). In a document that moved, a turn selected only
now is new when the earlier answer selected turns of its label that are still there; any
other, such as the turn of a name added since, is only said to be selected. The turns a
selection leaves out are never compared, so a moved document that holds some is only
said to have changed. A namespace whose `earlier` or `selection` names no document is
searched as if neither named it.

## What the preview writes

Each page of a namespace block hands its rows of the preview record to one writer, which
inserts them before the answer, in `loom.speaker_erasure_items` under the answer's
`preview_id`, in ClickHouse only: a preview has no ledger row, which every Postgres row of
the table references. The writer inserts once 1,000 rows or 8 MiB of values wait, and
no insert carries more than either, so an org-wide preview of many small namespaces makes
a few inserts. A block holds one page of document rows and one entry per decision found,
which it hands the writer at its end. Every row carries one `requested_at`, so the
table's 90-day TTL ends the record whole. One `preview_namespace` row marks each
namespace answered, so a namespace answered with nothing listed is told from one the
record does not hold, and its value holds that stamp. One `preview_doc` row per listed document holds its revision,
whether it is deleted or held, the name hashes of every label matched, and per selected
turn its hash and its identity (`passage_identity`: the first 16 hex characters of the
SHA-256 of the turn's link, else a meeting turn's recording file and start offset, else
its time, else `body` for a written item's body; '' for none). One `preview_runs` row per
listed document with the person's words holds `runs`: keyed hashes (`quote_run_hashes`,
salted by the org) of each run of the person's words a decision is matched on, never
text, and `by_turn`, each selected turn's runs as indexes into `runs`. They are rows of
their own because they outweigh the rest and a confirmation reads them only for a passage
gone from its document. One `preview_derived` row per decision found holds its key,
whether it `quotes` or only `names` the person, its state (`listed`, `past_cap` or
`outside` the caller's reach) and the documents it was found from. One `preview_ids` row
per namespace that matched an upstream id holds each id's kind, `id_sha256` and step,
which the erasure's receipt lists.

The op also writes its audit row. The row keeps the namespaces, the count of each identifier
kind (`upstream_ids` among them), the documents listed, the preview's hash and
`person_sha256`: each identifier as
`sha256("loom-person:v1:" + org + ":" + speaker key)`, salted by the org and a version
string and never by a deployment secret, so rotating a secret cannot change what a later
step compares. The default audit subject hashes inputs unsalted, so the op sets its own.
The answer names the person (emails, sample turns, titles), so the op keeps no replay
(`replays=False`): a replay in `loom.idempotency` would outlive any erasure.

## The erasure

A speaker scope is a new scope, not a user or namespace erasure narrowed: those delete
whole rows, while this one rewrites shared documents, keeps their other speakers, and
must keep the person out of later syncs, which no row deletion can. Its own tables carry
what no other scope needs: the suppression entries and the write-ahead lists.

`erasure.request` takes the scope in its request form, the JSON the SDK's
`speaker_request_from_preview` and the dashboard's `speakerRequestFromPreview` build from
a preview answer (one shared fixture keeps the two equal): the preview's `preview_id`,
the namespaces checked, the identifiers (each upstream id the answer matched other than a
chat member id in `upstream_ids`), the selection's edits only (each listed document left
out, `[]`, or with names deselected; at most 5,000), a `keep` or `retitle` choice per
title, `mirrors` (each mirror line's code -> `include` or `leave`; the builders include
every line the admin does not leave, and a line not named is left), and whether to also
delete the decisions that only name the person and to retitle later meetings. Every other document the record lists is erased with every name matched
in it, so the body stays the same size however many documents hold the person. A
`preview_turns` key is accepted, never read, and named in `ignored_args`. A request with
no `preview_id`, which only a client older than the server builds, answers
`PRECONDITION_FAILED` `preview_stale` with a message that says to reload the dashboard or
upgrade the CLI or SDK, then preview again. No namespace may already keep
`erasure_keep_out_max_entries` people out (`suppressions_full`, with `namespace` and
`setting`). Both are checked before anything is read. The server then reads each
namespace's record once, with its selected documents. A record that holds none of the
namespaces answers `PRECONDITION_FAILED` `preview_stale`, naming the documents the
selection edits: one an earlier release took, or one more than 89 days old, whose marker
stamp leaves the saga less than a day to copy it before the TTL. A record that holds
only some, an edit of a document the record does not list, or a `preview_sha256` that is
not the hash of the record with this selection answers `VALIDATION_FAILED`
`preview_mismatch`, as does a `mirrors` code that is not the live mirror of one of the
namespaces. Each previewed passage of the person in a selected document is then judged
against the document's head (live, else deleted) and the copies below it
(`speaker_match.gone`, by the passage's identity and its recorded runs, never by a
revision number or by who made the change):

| Finding           | When                                                                                                                      | Answer                                                      |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| `kept`            | The person's turn is in the head unchanged.                                                                               | Erased as the head reads at the confirmation.               |
| `changed`         | The person's turn of the passage's identity holds other words, or a passage with no identity is gone.                     | `PRECONDITION_FAILED` `preview_stale`, naming the document. |
| `moved`           | The passage is gone and another author's turn in the head holds one of its runs.                                          | `PRECONDITION_FAILED` `preview_stale`, naming the document. |
| `erased`          | The passage is gone, and a revision below the head or a deleted head still holds one of its runs, or a copy was not read. | Refuses nothing; the saga purges every version.             |
| `already_removed` | The passage is gone and no copy holds a run of it.                                                                        | Refuses nothing; the receipt counts it.                     |

A passage shorter than a run counts as held where any copy holds text. The read below a
head takes at most 64 rows an address and 1,000,000 characters a row (S9); a read that
stopped short counts as held. A change to other people's turns, a reply or another
author's edit, never refuses: the document is erased as it reads at the confirmation. The ledger stores the scope hashed (`speaker:v1`: each identifier as
`person_hash`, the narrowed labels as name hashes), and a requester who is the person as
`person:<hash>`. A request that names an upstream id or includes a mirror then waits until
every live replica runs migration 321 (`scopes.PERSON_SOURCES_MIGRATION`), and answers 503
`OVERLOADED`, reason `rollout_incomplete`, until then, having written nothing
([rolling upgrade](#rolling-upgrade)). The request answers `in_progress` at once: the saga
runs detached, and `erasure.status` follows it.

Who may erase is who may preview: admin on the one namespace named, or an org admin for
several. Status and list show a speaker saga by one rule (`speaker_authz.saga_visible`):
to a caller who administers at least one of its namespaces, org admins included, and
whose view reaches every one of them. A restricted namespace hidden from the caller, or
a collection the caller may not read, hides the saga from an org admin too. A scope that
does not parse is shown to org admins only. `erasure.list` with
`person_email` finds the speaker sagas of one person by the email's hash; the ledger
holds no email.

### Steps

| Step                     | Does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `speaker.suppress`       | Writes one suppression entry per namespace (`entry_id` from the erasure id and the namespace, so a resume writes the same one), then waits for every sync turn that read the entries before they existed: it reads each source's turn lease holder and waits until that holder's turn ends, for at most the longest sync pass plus the lease's TTL.                                                                                                                                                                                                                                                                                                                                                       |
| `speaker.decisions`      | Records, then purges with every version and copy, each decision in reach that quotes the person (and names them, when asked): the namespaces named, or every namespace for an org admin's erasure, the decisions mined from the included mirrors' copies, and the decisions read back from the descriptions of the changes the person's logins authored, which `speaker.code_rows` strips. The cached answers of those namespaces go with them. A key the purge does not confirm within its wait leaves the step to run again over the recorded keys.                                                                                                                                                     |
| `speaker.rewrite`        | Rewrites each found document's head without the person's turns, participants and the titles that name them, through the knowledge write funnel (`handle_knowledge_upsert` with no expected revision, refused when the document was written since the version read); removes deleted documents for good; retitles the `document` exclusion rule notes that name them. Each mirror the request includes is read the same way, by strong matches alone, since a preview lists nothing there. Each listed document whose head no longer holds a selected turn of the person, or that has no head, is recorded `already_removed` when no copy holds a passage of the person the preview showed, else `erased`. |
| `speaker.code_rows`      | Writes each of the code plane's rows by the person's code-host logins in the scope's namespaces again without its text, under a newer version with every other column kept, then deletes every version that still holds text (`speaker_code_rows.strip_text_rows`): a change's title, description excerpt and lexemes, a review comment's body, an issue's title, and a read-back row's title, body and claimed blocks. A read-back row names no author, so its rows are those of the changes the logins authored, read 1,000 numbers at a time. The logins are found again from the rows whose author hashes to a stored upstream id. Run again, it finds nothing left.                                  |
| `speaker.receipts`       | Deletes the read receipts in both stores and scrubs the ledger rows that name the person as the person read for or the audience by an identifier that is no Loom user id and name no Loom user id in any role, and deletes the person's hourly spend rollup rows: in the scope's namespaces and every mirror they have had ([read receipts](read-receipts.md#erasure)). Its spellings are the person's `unmapped:<id>` values and addresses found in those rows, less each address that names a Loom principal; a check that cannot be read fails the step before any statement. It records nothing: each run reads the rows again.                                                                       |
| `speaker.purge_versions` | Purges every version below each rewritten head, every version of each removed document, and every version of each document recorded `erased` (below its live head, every row of an address with no head, and a deleted head removed for good), in the scope's namespaces and the included mirrors (`purge_documents`, `purge_cause` `erasure`). A head's `knowledge.document.purged` row adds `older_versions: true`, since the document stays; a removed document's row does not.                                                                                                                                                                                                                        |
| `verify.residue`         | Waits until two source claims have passed since the entries were written, and for the sync turns again, then counts what is left per census key.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |

The rewrite sends no expected revision because a plan that only takes the person off the
participants leaves the text unchanged, and a guarded write of the same text stores
nothing; `read_version` still refuses a write over a newer one. An answer that stored
nothing is taken as a moved head: the head is read again and planned anew, once.

`speaker.suppress` first copies the preview record under the erasure's id, so the ledger
row covers it under either authority and every step reads it as the saga's own. It reads
the record a page at a time, the run hashes 20 rows a read, and inserts through the same
bounds as the writer, across namespaces. Merges remove a record past its TTL part by
part, so a namespace's record is copied only while its marker stamp is more than an hour
from the TTL, when no row of it is gone. Each namespace's marker is copied last, in the
insert of its other rows or a later one, so a saga that holds the marker holds the
namespace's whole record. A namespace that neither a record young enough nor the saga's
copy holds fails the step `PRECONDITION_FAILED` `preview_stale` before any entry or
write: the saga would otherwise erase only the edits there, or miss the documents whose
rows a merge removed, and report success. A namespace's selection is the record's
documents with every name matched, overlaid by the stored edits; a scope an earlier build stored, with no `preview_id`, holds every selected
document in its selection and copies nothing. Before a write, `speaker.decisions` and
`speaker.rewrite` record what they are about to change in `loom.speaker_erasure_items`
(the address and revision read, the removed turns' hashes, decision keys): ClickHouse
and, under the Postgres authority, Postgres too, read as the union. A resume reads the
items back and acts on exactly what was recorded, and a replay after a restore of either
store finds the lists in the other. `speaker.purge_versions` purges below the recorded
heads. `speaker.receipts` records nothing: the receipts step finds its rows again on each
run.

No count of the person's items refuses a request or stops a saga. Every list is read a
page at a time in (namespace, address) order: the recorded items 1,000 a read (both
stores, merged, an item one store lacks written back to it), the documents a step loads
20 at a time, the selected ones first, then the heads ClickHouse is still owed, then the
strong matches past the selection, S6 by address 1,000 a read. Each page is recorded
before its writes, so a resume continues over the record. Decision keys are purged 1,000
recorded keys a batch, and the census reads them in the same batches.

The renderer (`speaker_text.remove_turns`) replaces each removed turn with a placeholder
paragraph, drops the person from the participants and the turn map, and gives a title
that names them `Meeting · <start> UTC`. A Slack channel's name is never rewritten: Slack
owns it. A held document is listed and left: its wait row has the hold's release erase it
([legal holds and release](#legal-holds-and-release)).

### One run at a time

A run takes the saga's claim (`erasure_speaker/<org>/<id>`, renewed while it runs) and
checkpoints a heartbeat every 120 seconds. A run with no write deadline of its own (a
recovery pass, `loom erasure-re-verify --resume`) has 600 seconds; a run cut by its budget
checkpoints `in_progress` with the hand-off reason, and the recovery worker
(`erasure_recovery`, whose pass may run 900 seconds) resumes it. A second run while the
claim is held answers `in_progress` and writes nothing.

### Census keys and recovery

The residue census (`speaker_saga.speaker_residue`) counts per key, held documents left
out:

| Key                                                                                                 | Counts                                                                                                                                                                       | Reopens                  |
| --------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------ |
| `loom.discussion_turns`                                                                             | The person's turns and participants still in a head, and head turns whose hash a recorded removal holds (a removed turn back under another label).                           | `speaker.rewrite`        |
| `loom.documents`                                                                                    | A title still due its neutral form, a deleted document found since that holds the person, and a recorded deleted document with no privacy removal record.                    | `speaker.rewrite`        |
| `versions:<table>`                                                                                  | Rows below a rewritten head, rows of a removed deleted document, and rows of a document recorded `erased`.                                                                   | `speaker.purge_versions` |
| `loom.decision_sources`                                                                             | Decisions mined after the decisions step started (on the store's clock, which stamps each edge) from a recorded document at or below the revision the saga read.             | `speaker.decisions`      |
| `decisions:<table>`                                                                                 | Rows the recorded decision keys still hold in `loom.memory`, `loom.memory_versions`, `loom.decision_reviews`, and their edges still served in `loom.decision_sources`.       | `speaker.decisions`      |
| `decisions:pg:<table>`                                                                              | Under the Postgres authority, their heads in `memory_current` and revisions in `memory_journal`.                                                                             | `speaker.decisions`      |
| `notes:loom.knowledge_source_rules`                                                                 | `document` exclusion rule notes the retitle would still change.                                                                                                              | `speaker.rewrite`        |
| `loom.read_receipts`, `loom.read_receipts_private`                                                  | Receipts that still name the person as the person read for or the audience by an identifier that is no Loom user id, in the scope's namespaces and their mirrors.            | `speaker.receipts`       |
| `events:<table>`                                                                                    | The same of the ledger rows (`loom.agent_events`, `loom.agent_events_private`) and the person's rows of `loom.agent_spend_hourly`, tables no census row of their own counts. | `speaker.receipts`       |
| `loom.code_pr_history`, `loom.code_pr_reviews`, `loom.code_gh_items`, `loom.code_pr_decision_reads` | Rows by the person's code-host logins, every version, that still hold text.                                                                                                  | `speaker.code_rows`      |

A census that finds residue reopens the step that owns its key and drops that step's
`pg_steps` mark, as for the Postgres-only steps.

Reads served for the person after the erasure was recorded keep adding receipts, ledger
rows and spend rollup rows: a trusted caller that still answers them, or a bot that names
them as its end user. The census counts the receipt and `events:` keys' rows stamped up
to that second only, so a person who is still served does not keep the saga from
completing ([read receipts](read-receipts.md#a-person-erasure)).

The saga keeps the newest-call row of an address a trusted caller acted for
(`loom.subject_last_seen`, an org-wide row keyed by org and subject), and no census key
counts it: the row names no namespace, so an erasure scoped to namespaces cannot tell
whether the calls it records were made in them. It holds the address and the time of the
newest call, no content ([read receipts](read-receipts.md#a-person-erasure)).

`speaker.decisions`, `speaker.rewrite` and `speaker.purge_versions` mark `pg_steps` once
their last Postgres write has committed. A replay after a ClickHouse restore runs all
six steps again; after a Postgres restore, those three less the ones the restored copy
marks. A replay purges exactly the recorded decision keys (a recompute cannot see purged
rows), re-reads each recorded head and rewrites it if it holds the person again, strips
the person's code rows again, and purges below each recorded head.

## Suppression

These writes apply a namespace's active entries (`server/knowledge/app/suppression.py`),
a discussion write with the saga's renderer and match, so a re-sync stores the saga's
text. The direct write ops (`knowledge.upsert`, `knowledge.add`, `knowledge.bulk_add`,
`knowledge.update_metadata`) apply none.

| Write path                                            | Applies                                                                                                                                                                                                                                                                                                                                                                          |
| ----------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A sync turn (`discussion_writes.write_item`)          | The suppressor its gate read (`source_gate.open_gate`), or one read once for a turn the gate does not serve (`discussion_writes.turn_reads`). An unreadable entry list blocks a gated turn (`suppression_unreadable`); in an ungated turn the failed read is kept for the turn and each write fails, its item waiting. Either way it writes nothing that could bring words back. |
| A transcript upload (`ingest_run`)                    | At conversion, then compares the entry ids again under the source claim before the row: an erasure registered meanwhile retries the job.                                                                                                                                                                                                                                         |
| A retried upload's turn map (`_map_published`)        | The map of whichever conversion reproduces the stored text.                                                                                                                                                                                                                                                                                                                      |
| The turn backfill (`turn_backfill`)                   | Under the turn lease: a map an entry changes is kept only when the stored text is the same without the person; else it reads `section`. The entry ids are compared again before the maps are written.                                                                                                                                                                            |
| `knowledge.move` into a namespace (`move._claimed`)   | The target's entries: a document whose text or title they change is refused (`suppressed`, with `suppression_entry`); an unchanged one moves with the suppressed map. The content test runs on a document of any kind, refused the same way.                                                                                                                                     |
| A sync write (`source_sync.write_document`)           | The content test ([upstream ids, forms and change history](#upstream-ids-forms-and-change-history)) with the turn's suppressor: a version an entry holds is not written and the stored copy is retired.                                                                                                                                                                          |
| A source worker's put (`knowledge.source.worker.put`) | The content test: a version an entry holds is answered `unchanged` and not written, and the source's copy is retired.                                                                                                                                                                                                                                                            |
| Any upload (`ingest_run._refuse_kept_out`)            | The content test, before the text is chunked: a version an entry holds fails the job `suppressed`.                                                                                                                                                                                                                                                                               |
| Change history (`pr_history`, backfills)              | The code namespace's entries, by author login: a held author's change, review comment or issue is written with its text empty, and its description is not queued for read-back.                                                                                                                                                                                                  |

A write that carries the head's map for the head's own text
(`discussion_writes.carried_maps`) applies none: the text is already stored. An entry
hits a write by a speaker key's hash (an email, a chat member id, a name, an upstream id)
or a title's word-run hash; a write no entry names costs one hash per key. A `limited`
entry applies only at the documents it names (`added_sha256`, `unit_sha256`). Each entry
that drops turns writes one `speaker.suppressed` audit row in the namespace where the
document is stored, its subject the entry, the erasure, the document's address hash, the
turns and comments kept out (and, for a change-history row, its `kind`), the source id
and the reason `excluded: person`, never the person; a mirrored source's lands in its
mirror. Decisions mined from a held document that quote the person are purged as soon as
they are mined (`speaker_saga.after_mined`): memory is not held. Their keys are written
on the document's wait row first. A key that purge leaves unconfirmed fails the mining
try: each later try purges the keys the row names with those it finds, and so does the
release.

A namespace keeps at most `erasure_keep_out_max_entries` active entries, a live setting
from 1,000 to 50,000. A read of the whole list asks for one row more than the setting;
more rows, or one that does not decode, read as unreadable and the write fails closed.
These writes read the whole list, so a value below a namespace's entries stops them there
until entries are removed or the value is raised:

- every source sync write, of any kind (a gated turn at its gate, which blocks the turn);
- the GitHub change-history pass, its merged-change walk and its backfill commands;
- a transcript upload, a meeting or chat moved into the namespace, and the turn backfill.

Those writes run their content test on the list they read. The content test of a source
worker's put, and of a move or an upload of a document that is no meeting or chat, reads
only the entries that erased the document at its address whole
(`speaker_entries.erased_whole_at`), so those writes go on past the bound. That read finds
those entries' ids from the narrow columns first and then reads every column of those
entries, so each other entry of the namespace costs only its id, state and
`added_sha256`. The direct write ops apply no keep-out.

A sync turn reads the list once, the writes it runs at once (a worker copy turn's visits)
waiting for that read, and drops it when the turn ends (`discussion_writes.turn_reads`),
so a pass holds one list per turn in flight: one turn
at a time, apart from Slack lanes (up to 16 at once) and worker copy turns
(`knowledge_source_worker_turn_concurrency`). Measured against a local ClickHouse with
`PYTHONPATH=$PWD .venv/bin/python bench/keep_out_memory.py --entries <n>`, one process a
size, with entries of about 40 hashes each (the address read is for an address no entry
erased):

| Active entries | Read    | ClickHouse peak | Held by the process while the turn runs | One address read |
| -------------- | ------- | --------------- | --------------------------------------- | ---------------- |
| 10,000         | 30 MiB  | 80 MiB          | about 125 MiB                           | 1.6 MiB          |
| 50,000         | 151 MiB | 417 MiB         | about 620 MiB                           | 8.2 MiB          |

Entries stay until an admin removes one ([words kept out](#words-kept-out)), or a
namespace erasure or the org's deletion removes them (`speaker_suppressions.delete`); no
TTL, since a re-sync would bring the person back.

## Upstream ids, forms and change history

An entry may hold, besides the speaker request's identifiers, the person's upstream ids
(`uid_sha256`: `person_hash(org, 'uid', '<kind>:<id>')`, the source kind lower-cased and
the id as stored), the address hashes of the synced documents the erasure deleted whole
(`added_sha256`), the hashes of the forms a text writes the person by (`form_sha256`),
and the address hashes of the person's documents in a namespace the erasure did not
search (`unit_sha256`, with `limited`). A speaker erasure writes `uid_sha256`, the hash of
every upstream id its request names, once every live replica runs migration 296; the
other columns are read and not written. An entry without upstream ids or forms matches on
the speaker request's emails, chat member ids and names alone.

- **Upstream ids.** A turn map's builder sets `Participant.store_kind` for a store id
  that is an upstream author id (the Slack render sets `slack`), and the map keys the
  participant as `uid:<kind>:<id>` when the kind is one of `discussion.UID_KINDS`, the
  kinds whose builders set it (`Participant.upstream_id`). An entry matches the key's
  hash, and the participant's turns are removed as for an email match (basis `uid`,
  between `email` and `slack_id`). The kind is stored with the participant in
  `loom.discussion_turns`.
- **The content test** (`server/erasure/domain/keep_out.py`). A form is an email, a login
  and its `@` mention, a chat member id's mention, raw mention and display names, a
  numeric account id's raw mention, or a name of up to five words; each is stored as
  `person_hash(org, 'form', f)` (a name as its word-run hash), never in clear. A write
  asks which entries erased the document at its address whole: a sync write
  (`write_document`) asks the suppressor its turn applies, a transcript upload and a
  meeting or chat moved into a namespace ask the suppressor they read for its turns, and a
  write that applies none (a source worker's put, a move or an upload of another document)
  reads only those entries, by `has(added_sha256, <address hash>)`. Only when one did does
  it hash the form-shaped tokens and word runs of the version's title and text, one at a
  time and once for every such entry, until one is a form an entry holds. That hashing
  runs in a worker thread, since it takes about 1.7 s a megabyte of text. A held version
  is not written. A sync write retires the stored copy as an upstream deletion retires
  one (cause `store_retired`, mechanism `erasure`); a put answers `unchanged`, a status
  every worker already handles, and retires the source's copy (reason `kept_out`). Under
  a legal hold either writes a `store_retired` deferral instead, which the release leg
  runs and a later listing does not cancel. A move is refused `suppressed` naming the
  entry, and an upload fails `suppressed`. A version that writes none is stored. An
  address no entry erased is never read.
- **Change history** (`server/code/app/pr_keep_out.py`). A GitHub entry's change history
  names each author by login. The change-history pass reads the code namespace's entries
  at most once per entry, inside the entry lease, and the merged-change walk at most once
  per step; the `backfill-prs`, `backfill-reviews` and `backfill-items` commands read them
  at most once per run. Each reads them on its first rows to write, so a pass or a step
  with nothing to write reads none. The pass writes its audit rows as
  `worker:code-pr-history`, a command as the operator who ran it (`cli:<user>`). A change,
  review comment or issue whose author's `uid:github:<login>` an entry holds is written
  with its text columns empty (title, description excerpt and lexemes; a comment's body;
  an issue's title), its number, author and times kept, so the history keeps its shape and
  no read serves the person's words. Its description is not queued for read-back. Each
  write that kept rows out is followed by one `speaker.suppressed` row per entry, change
  and `kind` of row: `item` for the change's or issue's own text (its history row and its
  item row hold the same text) and `review_comment` for its review comments. Its address
  is the change's or issue's web address (`remote.pr_web_url`, `remote.issue_web_url`), or
  the repository id and the number for an entry whose web address is not known, and its
  source id the repository's id. An unreadable entry list writes nothing.

## Words kept out

An entry (`loom.speaker_suppressions`, one per erasure and namespace, id `sx_<12 hex>`)
holds the erasure id, the reference, the person's identifiers as `person_hash` values,
the narrowed and retitled documents' hashes, the decision reach, the identifier counts,
the upstream ids, documents and forms of
[the keep-out](#upstream-ids-forms-and-change-history) and its state, `active` or
`removed`. It holds no identifier in clear and no requester: it has no TTL, and the
ledger row that names the requester leaves at 90 days.

`erasure.suppressions_list` (`server/erasure/app/suppressions.py`) pages a namespace's
active entries newest first, by `(created_at, entry_id)`, under a cursor bound to the
namespace and to the hash of `person_email`, so a cursor pages no other list. Find by
email filters on `has(email_sha256, person_hash(org, 'email', email))`; the email is
neither stored nor logged. Per page it reads:

| Read                                  | From                                                    | What                                                                                                                                                                                                                                                                                                     |
| ------------------------------------- | ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `speaker_suppressions.page`           | the entries, `FINAL`, `state = 'active'`                | the page, one row more than the limit                                                                                                                                                                                                                                                                    |
| `speaker_suppressions.dropped_counts` | `loom.audit_log`, prefix `(org, namespace, event_type)` | per entry, the turns of its `speaker.suppressed` rows and the documents they were in, each document once at its largest drop (a Slack thread written again writes a row each time); the change-history comments, each change's `kind` of row once at its largest drop, in no document; and the last drop |
| `ledger.speaker_requesters`           | `loom.erasure_requests` by `id`, live rows only         | each erasure's requester and scope namespaces                                                                                                                                                                                                                                                            |

There is no counter table: the audit rows are the record, and an entry's rows sit under
one prefix. A mirrored source's drops are filed under its mirror, so they count for no
entry, as no other figure counts a mirror. The requester is served only where
`speaker_authz.saga_visible` admits the caller to that erasure, its rule applied to the
page's scopes at once (`visible_scopes`: one view read, at most one `row_in_scope` per
namespace): every namespace admin reads an entry's erasure id and reference, but the
requester belongs to the saga's record, which `erasure.status` serves by that rule.

`erasure.suppressions_remove` takes `confirm` equal to the entry id (`CONFIRM_REQUIRED`
otherwise) and writes the entry's next version with every column copied, `state`
`removed`, `removed_by` and `removed_at`; an entry already removed answers
`removed: false`. Every suppressor read takes `state = 'active'`, so the next discussion
write whose gate opens stores the person's turns. A document already rewritten stays
rewritten: Loom keeps no copy of the turns it removed, and only the source can send them
again. The release of a legal hold reads an entry in any state
(`speaker_suppressions.entry`), so a document that waits for the erasure is still erased
on release. A removed entry no longer counts toward `erasure_keep_out_max_entries`. The
op is audited with the entry id, and is hidden from MCP: a namespace admin removes an
entry on the dashboard or the CLI.

## Legal holds and release

A hold wins over a speaker erasure. The saga lists a held document and leaves it, and a
write that an entry hits on a held document stores the person's turns: both write a wait
row (`erasure_hold_waits`, with the entry id and the turns kept) with `reopen_done`, so
turns stored again under a later hold are erased at its release too. A held write where
the person only attends, or only a title names them, writes its wait row too, with no
turn counted. A sync write reads the holds of where its document lives, a mirrored
source's in its mirror: from its gate, or once per turn for a turn the gate does not
serve. Holds that cannot be read fail a write an entry hits, so nothing is stored
without turns a hold may keep. On release the runner (`hold_waits.RELEASE_RUNNERS["speaker"]`,
`speaker_saga.erase_released`) reads the entry and, for each document no other hold
keeps, purges the decisions that quote the person, rewrites the head, removes a deleted
one for good and purges the versions below. The keys of the decisions it finds are
written on the wait row (`decision_keys`) before the purge, which deletes their heads
first: a key the purge leaves unconfirmed is found by no later read, so each pass purges
the keys its row names as well as those it finds, and the document keeps its text and
waits until every one is confirmed. A document that conflicts twice, whose removal a
hold defers, or that still holds the person stays waiting. When the entry is gone (a
namespace erasure removed it with the namespace's documents), the runner rewrites
nothing and still purges the keys its rows name, which may lie in other namespaces of the
entry's reach.

A purge confirms a key only once its rows are gone, and the history and entity mutations
it sends are not waited for, so a decision with history takes two or three purge calls:
`speaker_decisions.purge` waits for the decision tables' mutations and calls again with
the keys left, for up to `PURGE_SETTLE_S` (30 seconds), then answers those still
unconfirmed (a mutation backlog, a busy fence, a content send that may land).

## Attribution opt-out

A namespace's attribution opt-out list
([namespaces and sharing](../features/namespaces-and-sharing.md#attribution-opt-out))
uses the same matching as an erasure (`speaker_match.match_turn_map` over the list's
hashes as one person, `server/knowledge/domain/attribution_optout.py`), and a different
rewrite: `speaker_text.relabel_turns` reads each matched turn's speaker as `Participant`
with `speaker_ref` -1, and removes the matched participants, renumbering the others'
refs and dropping their names from a Drive export's attendee line. No word, title or topic
changes, and a real participant named `Participant` is never tied to a ref.

| Write path                                            | Applies                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A sync turn (`discussion_writes.write_item`)          | After the suppression, to a meeting map: the list the gate read for a recording or Drive source (`source_gate.open_gate`), else one read once a turn (`discussion_writes.turn_optout`). An unreadable list blocks a gated turn (`optout_unreadable`) and fails an ungated write, its item waiting.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| A transcript upload (`ingest_run`)                    | After the suppression, at conversion. An unreadable list fails the try, which is retried.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| A meeting moved in (`knowledge.move`)                 | A copy keeps its chunks, so the move stores the map as it was and starts the namespace's rewrite of stored maps once it answers.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| A stored map (`attribution_optout.rewrite_namespace`) | Right after the change is confirmed or a meeting is moved in, for 60 seconds, then by the source governance worker's opt-out leg: each free map of the namespace and its mirrors that names a listed person is stored again through `speaker_documents.store_rewrite` as `process:attribution-opt-out` unless a source owns it (audit cause `attribution_opt_out`, review route `internal:attribution-opt-out`, which no review policy refuses). Then the versions below every free head that no longer names a listed person while a version below does are purged, the run's rewrites and the heads a later write relabelled alike, a removal the governance journal records first (`namespace.attribution_opt_out`), each with a `knowledge.document.purged` row of `purge_cause` `attribution_opt_out` and `older_versions: true`. A rewrite whose purge waits on its publication to ClickHouse, or on a write since, is purged by the leg's next pass. A held map waits for its hold's release. |

The order matters: suppression runs first, so a person both erased and opted out loses
their turns; relabelled first, their turns would no longer match the suppressor. The
list's read uses sequential consistency, so a write right after a confirm applies it on
any replica. Removing a person from the list changes no stored map.

The list is JSON text on the namespace's registry row (`attribution_optout.encode`), as
`retrieval_defaults` and `proposal_policy` are, in a `String` column on ClickHouse and a
`text` column on the Postgres head. The registry's column map (`pg_registry.COLUMNS`)
mirrors scalars and string arrays between the two stores, so one encoding serves both and
the mirror without a conversion. The encoding is canonical (sorted keys, no spaces), so
the backstop's digest of the text changes exactly when the list does. No statement reads
an entry: the user erasure's step that blanks an adder (`namespaces.forget_optout_adder`)
decodes each listed namespace of the org in Python, blanks every list it reads, and fails
for one it cannot (a newer build's), so a later run reaches it.

## Rolling upgrade

A speaker scope is written only once every live replica runs migration 276
(`machines.fleet_at`): 261 knows the scope, and 276 (`read_receipts.MIGRATION_V2`) the
receipt columns and the private store that `speaker.receipts` erases, which a replica
below it would skip on a resume while its census passed with the receipts left. Until
then `erasure.request` answers 503 `OVERLOADED`, reason `rollout_incomplete`, with the
message `machines.ROLLOUT_INCOMPLETE` and a retry in 30 seconds
([rolling upgrades](rolling-upgrades.md), rule 505). A non-empty `reference` is written
only once every live replica runs migration 261, which stores it; until then the request
answers 503 `OVERLOADED` with its own message and a retry in 30 seconds. After a
rollback, a build N-1 reads an unfinished speaker saga as an unknown scope: memory intake
in the org waits until it abandons the saga, and N-1 applies no suppression entry
([rolling upgrades](rolling-upgrades.md), rule 386).

The preview record needs no migration: it is rows of a table both builds hold, under a
preview id no N-1 reader asks for. A confirmation on build N of a preview build N-1 took
finds no record and answers 409 `preview_stale`: preview again. A request built on N sent
to N-1 names a `preview_id` key N-1 does not know and answers 422; the client previews on
N-1 again or waits for the rollout. A client older than N (a dashboard tab loaded before
the deploy, an earlier CLI or SDK) builds a request with no `preview_id` from any preview:
N answers 409 `preview_stale`, and the message says to reload the dashboard or upgrade
the CLI or SDK before previewing again, since a preview from the same client would build
the same request. A scope N-1 stored has no `preview_id` and lists every selected
document, which N's saga reads as is. An N saga resumed by N-1 fails on the
unknown key and N's `loom erasure-re-verify --resume` finishes it. N-1's `erasure.status`
and `erasure.list` read the same key as an unreadable scope and show the erasure only to
an org-wide admin, so a namespace admin sees an erasure N started only on N until the
rollout ends: it fails closed and names nothing ([rolling upgrades](rolling-upgrades.md),
rule 539).

The upstream ids, change-history rows and mirror lines need no migration. A build N-1
refuses `identifiers.upstream_ids` and `identifiers.left_out_slack_user_ids` with 422,
since its identifiers take no unknown key; N's clients send them only when set. N-1
answers no `matched_ids`, `code_rows`, `mirrors`, `search_forms` or `role`, and N's
dashboard, CLI and SDK builder read their absence as nothing matched there. N-1's request
builders read only `resolved`, which every block the chat member ids key lists in full,
so a request they build from N's answer names every id a listed document was matched by;
N-1's dashboard and CLI print those lines once per such block, an id only a stored map
holds with an empty workspace ("in the Slack workspace ."). N-1 ignores a participant's
`edits_unattributed` key, which no map builder sets yet. The Rust SDK's unchecked reasons
are a closed enum: N's crate fails to parse N-1's `mirrored_source`, and N-1's crate the
reasons N added, so Rust clients are upgraded with the server
([rolling upgrades](rolling-upgrades.md), rule 581).

Migration 321 (`scopes.PERSON_SOURCES_MIGRATION`, no statement) marks the build whose
confirmation takes `identifiers.upstream_ids` and `mirrors`, writes `uid_sha256`, strips
the code rows (`speaker.code_rows`) and rewrites an included mirror's copies. A build N-1
parses no such scope, has no `speaker.code_rows` step and ignores an entry's upstream ids,
so a request that names an upstream id or includes a mirror answers 503 `OVERLOADED`,
reason `rollout_incomplete`, until every live replica runs 321, erasing nothing and
writing no hash; a request by emails, chat member ids and names alone, which leaves every
mirror, is stored as before. The stored scope holds `upstream_ids` and `mirrors` only when
it has them, so N-1 reads a scope without them and fails closed on one with them, and an
N saga N-1 resumes fails on the unknown step, which N's `loom erasure-re-verify --resume`
finishes. `speaker.suppress` also checks migration 296, which 321 implies, before it
writes `uid_sha256`. The confirmation's stale check reads each `preview_doc` turn's `id`
and the `preview_runs` row's `by_turn`; a record an earlier build wrote holds neither, so
a passage of it gone from its document reads as changed, and the confirmation answers 409
`preview_stale`: preview again. After a rollback below the build that runs migration 296,
an entry's upstream ids keep nothing out, so the runbook's check before a rollback stops
one while an active entry holds them
([upgrades](../operations/upgrades.md#rolling-back-below-the-keep-out-of-upstream-ids);
[rolling upgrades](rolling-upgrades.md), the rule for a person erasure by upstream ids and
mirrors).

`erasure.suppressions_list` and `erasure.suppressions_remove` need no migration. A build
N-1 answers both as an unknown operation; it reads only `state = 'active'` entries, so a
removal applies on both builds ([rolling upgrades](rolling-upgrades.md), rule 390).

Migration 296 adds the keep-out columns with empty defaults. They are read and not
written, so every entry applies alike on build N-1 and N. Every writer that applies the
keep-out reads them (a sync write of any kind, a source worker's put, a move, an upload
and the GitHub change-history pass); a held put is answered `unchanged`, which every
worker handles. The direct write ops apply no keep-out on either build. A build N-1 reads
entries by column name and ignores the keep-out columns, and caps a namespace at its own
10,000 entries, so `erasure_keep_out_max_entries` above 10,000 is refused at save (409
`fleet_not_ready`) until every live replica runs migration 296
(`setting_gates.FLEET_GATED`). A removal writes the next version from the row as read,
carrying every column; an N-1 removal writes the columns it lists, and the keep-out
columns keep their empty default. A participant's `store_kind` is a key of
`discussion_turns.participants` that N-1 ignores. Before a rollback to N-1, every
namespace is brought to 10,000 active entries or fewer (`erasure.suppressions_remove`):
N-1 reads a longer list as unreadable, which stops that namespace's discussion writes and
every gated sync turn there until entries are removed
([rolling upgrades](rolling-upgrades.md), rule 531).
