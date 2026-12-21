# Access lists on worker uploads

A source assigned to a worker subject with `access: mirrored` stores each copy with the
access list the worker read upstream beside the document, and a reader reads a copy only
while that list admits the reader and is younger than the source's bound. This page
covers what a list holds, where such a copy lands, how its age is judged, and what waits
for a rolling upgrade. The assignment itself is described in
[document sources](document-sources.md#a-source-a-worker-syncs-for-an-agent), and the
turn a worker runs for it, with the `put` statuses, in
[a worker subject's turn](document-sources.md#a-worker-subjects-turn).

## What a list holds

An upload's `access` is an object with `emails`, `groups`, `domains`, `anyone`,
`checked_at`, the time the worker read the list upstream, ISO 8601 with an offset, and
optionally `discoverability`, how the document is shared ([who discovers a
copy](#who-discovers-a-copy)). The server stores it as the document's access list
(`loom.documents.access_json`), the form every mirrored source's copy carries, with
`checked_at` written in UTC. A list stored without `checked_at` or `discoverability`, as
a native source writes it, keeps its bytes.

| Wire bound                                                                                             | Answer                                                                   |
| ------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------ |
| An unknown key, a time without an offset, an entry empty or past its length (320, 256, 253 characters) | 422 `VALIDATION_FAILED`; no error repeats an entry                       |
| More than 100,000 entries in one field                                                                 | 422 `VALIDATION_FAILED`                                                  |
| More entries than `LOOM_KNOWLEDGE_SOURCE_ACL_MAX_ENTRIES`                                              | `status: access_missing`, `reason: too_many_entries`; nothing written    |
| `checked_at` more than 5 minutes ahead of the server                                                   | `status: access_missing`, `reason: checked_at`; nothing written          |
| `checked_at` up to 5 minutes ahead                                                                     | stored as the server's time, so the list is never trusted past its bound |

A group admits nobody until the source's memberships are known: the access rule names
the limit `groups_not_expanded`. `anyone` admits every signed-in reader, as it does for a
native mirrored source.

## Where a copy lands

A mirrored assignment's copies live in the namespace's mirror, the namespace Loom keeps
for the copies only their own lists admit
([document sources](document-sources.md#a-source-a-worker-syncs-for-an-agent)). The
copy's address is the source's own (`source-doc:<source id>:<sha256 of the document
id>`) followed by `#<source id>`, the mark every mirror copy carries, and the copy keeps
the `source-id:` tag. The first upload that carries a list makes the mirror, under the
namespace's sources lease and with the turn proved again, so no mirror outlives an
erasure that removed the source meanwhile. Until then the source holds no copy, and
`stored` lists nothing.

A namespace source's upload never carries a list: `put` answers 422 with `field: access`
and `reason: namespace_source`, and stores nothing. A mirrored source's upload without a
list answers `status: access_missing` with `reason: absent` and stores nothing, so a copy
is never readable by the whole namespace by omission. The counter
`loom.knowledge.access.withheld` counts each such upload by reason; no log line names an
entry, an address or a document id.

A write into a mirror is private work: the request is marked mirrored, so none of its
diagnostics reaches a shared sink, and its embedding spend is filed under the mirror, as
a native mirrored source's turn files it.

A copy's actor stays `SYNC_WORKER_ACTOR`. The copy is the sync's, whichever subject the
source is assigned to, so the actor-scoped reads and the retirement paths that name the
sync's copies treat it as every other assigned copy. The source's exclusion list names a
document by its namespace address (`source-doc:<source id>:<hash>`), which a document id
gives under either access, so a switch keeps it.
`knowledge.source.exclude` refuses a mirrored source: its entries would name, to every
reader of the namespace, copies only some of them may know of.

## Per-document freshness

A native mirrored source's copies are current while its last listing is younger than
`LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS`. A worker lists in turns of its own, so each
copy carries its own evidence instead: a copy is served while its list's `checked_at` is
within the source's `permission_lag_bound_s` of the read, and no listing is read for the
source. A list from a future clock, or one with no `checked_at`, is no evidence.

`permission_lag_bound_s` is set where the source is assigned: at least twice the sync
interval, so each list is read again before it expires, and at most the cap
`LOOM_KNOWLEDGE_SOURCE_PERMISSION_LAG_MAX_SECONDS` (6 hours unless it is raised). A cap
below twice the sync interval leaves no bound to send, and `loom doctor` warns of it
(`sources_capped`). A larger bound is refused with `BAD_CONFIG`, reason
`bound_above_cap`, naming the setting and its value. Left out, the bound is `LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS`,
raised to twice the sync interval when that is longer, and never above the cap. A source
keeps the bound it stored: every read applies the cap in force, so lowering the cap
narrows each source at its next read and raising it again restores the stored bound with
no rewrite. `knowledge.source.inspect` answers the bound reads apply as
`access_rule.permission_lag_bound_s`, with `capped: true` while the stored one is above
the cap, and `loom doctor` counts those sources (`sources_capped`). At runtime a platform
admin changes the cap (`/v1/admin/settings.set`, `loom settings set`), and the governance
journal records a raise as a widening and a cut as a restriction.

A mirrored source's turn comes every sync interval and lists every document, so each list
is read again; an upload whose text, revision and list are the copy's writes nothing, and
one whose list differs, or whose stored list is past half the bound, writes the document
row alone with the new list and keeps the chunks.

A read binds the source's mirror only while the registration the request first read is
still the latest, still mirrored, still decodes, and the caller reads its namespace; a
check later in the request drops a source whose row was rewritten since. A copy refused
only for its list's age, which the list otherwise admits the reader to, is counted
`acl_stale` in the answer's coverage, as a native source's copy under a stale listing is.

## Default deny

What a list does not name is not admitted: an unread list, an empty one, a group whose
members are unknown. A list that cannot be decoded reads as unread. A copy whose source
cannot be verified (a row that does not decode, a replaced or removed source, a caller
without the viewer role on the namespace) is not served, and a failed read of the
evidence fails the request's mirror leg whole.

## Who discovers a copy

A list admits a reader to a copy; its class decides whether search and listing show the
copy to that reader. The classes:

| Class    | How the document is shared                |
| -------- | ----------------------------------------- |
| `owner`  | with its owner alone                      |
| `named`  | with people named by email                |
| `group`  | with groups                               |
| `org`    | with everyone of a domain                 |
| `link`   | with anyone who holds its link            |
| `public` | with anyone, who may find it by searching |

A worker sends the class as `discoverability`. A list stored without one is classed by
its widest entry: `anyone` is `link` on a source a worker uploads, whose writer classes
its lists, and `public` on a source Loom reads itself, which keeps an `anyone` or a
domain share only when the upstream lets people find the file; then `domains` is `org`,
`groups` `group`, `emails` `named` and `owner` `owner`. An unread list has none.

`knowledge.search`, every other search that reads a mirror, and `knowledge.list` leave
an `org` or `link` copy out for a reader whom the list admits only through a `domains` or
`anyone` entry: the copy is shown to a reader the list names as its owner, by a verified
email or through a group read within the bound. The filter runs after the read check of
each candidate (`ReadPlan.discoverable`), never in the discovery statements, and again
in the check search makes before it reads a hit's text and the one a listing makes before
it sends a page, so a source that turns the switch off during a request hides the copy
there too. No count moves with a copy it leaves out: a hidden copy is not counted
`acl_stale`, and an access set whose copies it hides does not admit the reader to a
catalogue card's counts (`ReadPlan.admits`). A read by address (`knowledge.get` and every read that names its
document) asks only the read check, so a reader who holds the link still opens the
document.

A namespace administrator turns this off for one source with `discover_org_wide`
(`knowledge.source.add`, `knowledge.source.update` sent alone, or
`knowledge.source.worker_assign`, where a call that leaves it out keeps the held value).
It is stored as a key of the source's options (`options_json`), in the history bytes of a
source assigned to a worker, and only when on; a crawl source's selectors are read
without it, so its approval's scope is unchanged. On a crawl source the call also needs
`org_admin` or `platform_admin`, as every change of a crawl source does
(`crawl_sources.require_operator`). On a source assigned to a worker, only the subject
that assigned it changes it (`SOURCE_MANAGED_BY_REGISTRANT`), as every other change of the
assignment. A source worker's own registration refuses it
(`SOURCE_WORKER_OWNED`): its copies are its owner's. `knowledge.source.list` and
`knowledge.source.inspect` answer each source's `discover_org_wide`, and the
[governance journal](governance-journal.md) records turning it on as a widening and off
as a restriction. The class holds no content, and the key is no row of its own, so
erasure is unchanged.

A report names the address of the copy it is about. `knowledge.reports.list` and
`knowledge.reports.get` show that address to a caller whom the copy's list admits now,
whatever its class: the reporter hands the address to the namespace's administrators, as
a link is handed on, and an administrator needs it to act on the report. A caller below
admin lists and reads only the reports they filed, so no other reader of the namespace
finds the address there.

## Which reads serve per-item content

A per-item item is a copy read through its own list, as above. A per-item row is a stored
row derived from such a copy, or one kept in a person's own scope. Every op that answers
content is in one of four classes (`server/operations/content.py`, `CENSUS`), and a unit
test fails on a content op without one:

| Class      | Ops                                                                                             | Per-item content when the call does not ask                                          |
| ---------- | ----------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `bulk`     | `memory.list`, `memory.bulk_get`, `memory.keys`, `memory.export_evidence`, `namespace.snapshot` | no item; the caller's own rows                                                       |
| `recall`   | `context.pack`, `memory.for_file`, `session.brief_get`                                          | none                                                                                 |
| `read`     | every other content op: questions, answers and reads by key or address                          | every item and row the caller's per-item check admits                                |
| `rendered` | `decision.pr_block`, `memory.instructions_plan`                                                 | none, whatever the call sends: the text reaches readers Loom cannot check one by one |

The input of every op but a rendered one takes `include_per_item`: `false` serves no
per-item content, `"own"` the rows the caller wrote and no item, `true` every item and
row the caller's per-item check admits. A rendered op takes no such field, so a call that
sends it has it named in `ignored_args`. The transport resolves the call once, after the
read scope, from the op's class, the field, the client's build and the automatic mark,
and binds the answer for the request (`server/core/per_item_scope.py`); every read takes
it from there and never reads the field. A mirrored copy follows the answer's items in
the read plan (`source_access.prepare`), on every document read and in the knowledge
section and the memory stack of `context.pack`. The resolved `rows` say which
rows carrying per-item entries a read serves; no stored row carries any yet, so none is
left out.

The document search of `knowledge.search`, `search.query` and `context.pack`, and the
knowledge passages of the pack's memory stack, count what the call leaves out, and the
answer carries one `applied` entry, `{field: "include_per_item", requested, served,
reason: "left_out", left_out}`. `served` is `{items, rows}`, the answer's items (`none`,
`admitted`) and rows (`none`, `own`, `admitted`). `left_out` counts the left-out copies
a search that served them would gather before the page is cut
(`source_search.count_left_out`): on each leg, the first ones its statement ranks that
the caller's per-item check admits and search would show, as many as a served leg takes,
of no document the ordinary scan ranked. The bound falls after the check, as it does for
a served copy, so a copy the caller cannot open takes no place in it. The entry is sent
with 0 when nothing was left out, so an answer reads the same whether or not a copy the
caller cannot open matched, and with `left_out: null` when a read of the count failed,
since a partial count would read as exact; so does a read that counts and does not
finish, such as a pack section that fails or that its `deadline_ms` cuts. A call counts
when it leaves per-item content out by its class or by sending `false` or `"own"`; one
that sends `true` counts only on a `bulk` or `recall` op, or when the client marks the
read automatic (below), and never from a person's dashboard session or on a person's
export (`erasure.export` of a `user_id` scope), which no collection limit bounds. An
export of a namespace or a namespace list is an operator's and takes the limits. Other
reads count nothing and answer no entry.
Under a scope that serves no item, only a read that counts binds the sources it leaves
out (`counts_left_out` of `source_access.prepare`), and only its plan marks the call
counted (`ReadPlan.counting`). Any other document read reads no mirror and counts
nothing, so a call whose other reads counted answers `left_out: null`.

The count reads the mirror but does not mark the request ([the
mark](document-sources.md#the-mirror)): it serves no copy, counts only copies the
caller's own check admits, each one the caller may read, runs as private work, so no
log, trace, metric or cache records what it read, and its number reaches the answer's
`applied` entry alone. A call that leaves the mirrored copies out is not marked whatever
the mirror holds, so the mark tells nothing either.

Two request headers change how a call resolves:

- `X-Loom-Read: automatic` marks a read a client makes on its own, as a plugin hook or
  an SDK recall callback does. A marked call that sends `true` takes the `recall`
  collection limit and counts, as a `recall` call does.
- `X-Loom-SDK: <client>/<version>` names a first-party client's build. A build at or
  above its client's entry in `client_build.PER_ITEM_RELEASE` is of the release that
  serves these defaults. Over HTTP, a call that names no such build (an absent or
  malformed header, a client the map does not name, an earlier version) and sends no
  `include_per_item` on one of the reads an earlier release's stores and hooks make on
  their own (`client_build.EARLIER_AUTOMATIC_READS`: `memory.get`, `memory.search`,
  `memory.proposals`, `memory.user_corrections.list`, `session.brief_list`,
  `knowledge.search`, `knowledge.list`, `knowledge.get`, `conversation.get`,
  `conversation.threads`) is served every item its check admits and only its own rows,
  and counts what that left out.

An MCP tool call reads neither header: a model chose to make it, so it is never
automatic and never an earlier client's read.

Each entry is the first version of its client past every release tag: the next minor
above the highest version any tag gives it (`tests/fixtures/previous_release.json`,
written by hand with `make previous-release`). The Go, Ruby and Rust SDKs keep their
version across server releases and carry their entry in the tree. The Python and
TypeScript SDKs carry the server's version, which only the release pull request sets, so
`scripts/release/prepare.py` refuses a release below their entry, in its `bump` and in
the tag run's `check`; until that release a build from `main` names the release already
out and is served as an earlier client, which serves less.

Outside a request the transport bound (a route outside the op endpoint, the MCP primer's
resources and prompts, a worker), a read serves no per-item content and counts nothing.
`GET /v1/knowledge.download` binds the `read` class beside its read scope, from the same
caller facts the op endpoint resolves, so a mirrored copy is downloaded under its list,
as `knowledge.get` reads it.

A person's dashboard session is the token one of the dashboard's three sign-ins minted,
the identity provider's, the password one and self sign-up, each with the claim
`cl: "dashboard"` (`server/auth/sign_in_client.py`); no other mint writes it, and a
token minted from another does not inherit it. The claim says how a token was minted, not
which program holds it: a program given such a token, or a person's password to mint one,
reads as that person's dashboard. A token without it, from a CLI login, a service account,
an agent, a delegation or an earlier server, is no dashboard session.

## The fleet gate

A build before the gate migration reads a list that carries `checked_at` as unread, and
its rewrite of a copy would drop the list. So the mirrored write paths wait for every
live process, in every deployment, to run the migration (`machines.fleet_at` of
`ACCESS_LISTS_MIGRATION`, an unread fleet counting as behind):

- `knowledge.source.worker_assign` and its preview refuse `access: mirrored` with 503
  `OVERLOADED`, `reason: rollout_incomplete`, retry after 30 s, and write nothing.
- A claim offers no mirrored source, and counts none as waiting, until then.
- A claim names `access_lists` among its `server_features` once every process stores
  lists, so a worker can tell a server that stores them. The source worker sends a list
  only to a server whose claim names the word, and only on a mirrored turn; it uploads
  no document that carries a list to any other server, and counts it `withheld_n1`
  ([the engine's access lists](source-mapping.md#access-lists)). A worker release
  before that sends no list, so each upload of a mirrored source's turn is answered
  `access_missing`, and its turn ends at the first one, storing nothing.
- `ops.capabilities` answers `access_lists: enforced` then, and `pending` before.

The dashboard offers the mirrored choice only while `ops.capabilities` answers
`enforced`, and `loom knowledge source assign` exits 1 when the server names `access` in
`ignored_args`.

A second gate, `DISCOVERABILITY_MIGRATION` (`310_discoverability_gate.sql`), covers the
class and the switch, which a build before it does not read: it reads a list with a key
it does not know as unread, rewrites a source's options without `discover_org_wide`, and
reads a crawl source's selectors beside the key as unavailable. Until every live process
runs it, an upload's `discoverability` is left out of the stored list, which is then
classed by its entries, and turning `discover_org_wide` on answers 503 `OVERLOADED`,
`reason: rollout_incomplete`, retry after 30 s; turning it off, and the `dry_run` of
`knowledge.source.add`, do not wait, while `knowledge.source.worker_assign_preview`
waits as the assignment does. The first upload of a document after the gate stores its
class, since a list that differs from the stored one rewrites the document row alone.

## Rolling upgrade

A mirrored assignment exists only once every process stores lists, so no previous build
serves one. A previous build that rewrites the registry row of a namespace assignment
writes what it read; a namespace assignment's stored registration holds no bound, so
the rewrite keeps it whole. The namespace assignments of a previous build keep working
unchanged beside the new one.

A previous build serves per-item content as before: it reads no `include_per_item`,
names it in `ignored_args` and answers no `include_per_item` entry. No row carries
per-item entries yet, so a mixed fleet serves no more per-item content than either build.
From the deploy on, neither the knowledge section nor the memory stack of `context.pack`
serves a mirrored passage to a call that does not send `include_per_item: true`.

Search and listing hide `org` and `link` copies from the deploy on, without waiting for
the gate, since the class of a list stored without one is derived on read; a previous
build still serving during the rollout hides nothing, as before. A row a previous build
rewrites loses `discover_org_wide`, which hides the copies again. Before a downgrade to a
build before the gate, turn the switch off on each crawl source that holds it: the older
build reads that source's selectors as unavailable, and its crawl stops.

## Switching who reads a source

The subject that assigned a source switches its access by sending the assignment again
with the other `access`; a call that leaves `access` out keeps the source's access and
bound (`_kept`), so a pause, a resume and a re-sent selection never switch it. Under the
namespace's sources lease, the switch first queues the retirement of the copies at the
previous home (reason `access_changed`, filed under the namespace for a narrowing and
under the mirror for a widening) and asks for a full turn, then writes the row with the
new access, then drops the replica's copy stamps of the namespace. The entry comes
first: a row write that fails leaves copies retired and sent again to the home they had,
never a narrowing's copies left in the namespace with no entry that withholds them.

- **Narrowing** (`namespace` to `mirrored`) applies at once. While the namespace's entry
  for the source is pending, copy freshness withholds its namespace addresses as past
  every bound (`switched_in`), whatever the source's row says since: removed, or its name
  taken by a newer source. The replica that took the call reads its stamps next with
  sequential consistency, so it withholds them at once, and every other replica within
  the stamp cache's 30 seconds. An entry stays pending while any copy is left. A copy at
  the namespace address of a source whose latest registration, active or not, is
  mirrored answers `knowledge.restore` with `not_restorable`, and so does a copy the
  switch retired once no registration names its source, so no namespace copy of a
  narrowed source is served again.
- **Widening** (`mirrored` to `namespace`) shows the copies to every reader of the
  namespace, so the call confirms it with the `preview_sha256` of its preview. The hash
  covers the change (the op, the org, the namespace, the source's name, id and row
  version, and the new access) and the live grants made on the namespace itself, to
  whichever subject, read strongly: the grants the preview counts as `readers`. Who
  reads by another path is in neither: a group's members, a grant on a collection the
  namespace sits under, a service account that inherits its creator's grants, a token's
  own claims. A confirm that also changes the items, the selection or `max_documents`
  still matches: those change what is synced, not who reads it, and the assignment
  checks them as any other. It holds no count: the copies the preview counts move with
  ingestion, and a hash that moved with them would refuse a confirm for no change in
  who reads. A call without the hash answers 409 `PRECONDITION_FAILED`,
  `reason: preview_required`; one whose hash no longer matches, because a grant on the
  namespace changed or the row was rewritten, answers `reason: preview_changed`. The
  same domain function (`server/identity/domain/widening.py`) builds the hash for every
  confirmed widening.

No turn starts while the entry at either home is pending (`_retirement_pending` reads
both), so the full turn that follows sends every document to the new home only once the
old copies are gone. A second switch while an entry is pending answers 409
`SOURCE_RETIRING`. A switch waits for every live process to run the build that reads it
(`ACCESS_SWITCH_MIGRATION`; [rolling upgrades](rolling-upgrades.md), rule 576).

## Removal and retirement

A mirrored assignment's copies are retired as every mirrored source's are: its removal
queues the retirement under the mirror, and the retirement worker removes the documents
the source's `source-id:` tag names there. Its entry is cleared only once it is older
than a sync turn's bound, as a namespace assignment's is: each upload is a request of
its own, which the turn's lease does not hold, so one in flight at the removal can land
after the copies are gone and is retired by the next pass. A turn that reports revoked access, observes
a document gone or meets an erasure's keep-out retires the copies at the mirror, under
the turn's lease. The copy age scan reads the copies at the mirror, and the namespace's
erasure erases the mirror with the namespace. Under the Postgres authority the walk of
the assigned sources reads an index built for both accesses
(`132_knowledge_sources_assigned_walk.sql`).

A removal with the documents (`delete_documents`) of any assigned source purges its key
range at both homes, the namespace and its mirror when it has one, live copies and those
deleted inside the restore window alike (`mirrors.assigned_homes`): a switch leaves the
copies at the previous home until its retirement takes them, and restorable there after.
The request purges what its bound allows, and the worker the rest, under the removal's
entry, or under the switch's entry at the previous home, which takes the removal's change
once the source's row is inactive. A narrowed source whose namespace has no mirror yet
queues no removal entry, so the switch's entry is what finishes its namespace copies.

## A person's erasure

A speaker erasure neither searches nor changes a mirrored assignment's copies: they are
kept apart for the readers each copy's list admits, as a mirrored Drive source's files
are. The preview names such a source among what it could not check, with no count, and
says so. A worker's upload carries no turns, so its later uploads are stored as sent: an
upload is kept out only where an erasure removed the same document of the namespace
whole, read from the namespace's entries under the document's namespace address, as the
exclusion list names it. Removing the source, or erasing the namespace, removes its
copies.

## What a namespace admin is shown

`knowledge.source.list` and `knowledge.source.inspect` answer a namespace admin three
counts of each assigned source: `access_stale`, its copies whose list is past the
source's bound now, counted in the mirror on a request marked as reading it, left out
when they could not be counted and 0 for a namespace source; `access_missing`, the
documents its last turn could not store for want of a list; and `withheld_n1`, those its
worker kept back because the server stored no lists. Any other caller is answered none of
the three keys and costs no statement.

A read of a mirror is private work, so no read path counts a stale list in a shared
metric. The `LoomAccessListStale` alert reads two counters kept outside it instead. The
copy age scan counts, per namespace of its page with a mirrored source, the sources not
paused that hold a copy whose list is past the bound (one read of the mirror and one
`count_stale_lists`), and its pass adds them to `loom.knowledge.access.stale_sources` once
it leaves its private scope: that catches lists that age with no upload. An upload sent
with a list already past the bound is counted `acl_stale` by
`loom.knowledge.access.withheld`.

## What a reader of the namespace is shown

`knowledge.source.list` and `knowledge.source.inspect` show every reader of the
namespace a mirrored assignment's schedule (its status, when it last synced and was
verified, when its next turn is due, when its copies are withheld and deleted) and none
of its counts: no documents seen, changed, removed or refused, no copies held back, no
reader counts and no held puts, since each describes documents only some readers may
know of. A native mirrored source's counts are shown to none either.

## Explaining access

`knowledge.access.explain` answers whether one person can read one item of a namespace
now, and why, as reason codes only: `{reads, codes}`. It never names a title, a text, a
source, a group or a count, writes nothing, and its ledger row keeps neither the item nor
the person.

The item is the namespace's own document at the address and each copy the namespace's
mirrored sources keep of it, of any source kind. The person is an email or a sign-in
subject. Email, domain and group entries match the verified emails and hosted domain of
the one account the address ties to. The owner entry matches the canonical subject, which
for an address no account ties to is the address itself. An address that ties to more than
one account names no one person, so it is answered `identity_ambiguous` alone.

`reads` is true when the person reads the namespace and either the namespace holds the
document and reads serve it, or a copy's list admits the person within its source's bound,
judged by the rule a read applies. The person reads the namespace as the gate would admit
a sign-in of theirs, from what is stored, never from a token's claim:

- a grant: their own on the namespace, on a shared collection also a group's or
  everyone's, there or on a collection above it; or the namespace is their personal one.
  On a restricted namespace only a grant held directly counts, never the one a service
  account reads through its creator;
- else their org admin row in the org, for a namespace that is not restricted, a
  repository or a shared collection;
- else the deployment's platform admin list naming their login handle or a verified email,
  for a namespace that is not restricted or is a configured repository.

The platform admin list is the deployment's. A caller who is not a platform admin is told
that it names a person's login handle only when the person has a verified email in the
org: an address with no account in the org is answered as one with no admin role, so a
namespace admin cannot test names against the list.

While restricted reads are switched off (`LOOM_RESTRICTED_SERVE=false`), a restricted
namespace admits nobody. Two reads the gate allows are not counted, so the answer is
`no_namespace_grant` for a person only they admit: a role that an identity provider's group
gives at sign-in, which is stored nowhere, and a read of a configured repository the
deployment opens to the whole org, which needs no grant. A copy a worker keeps for its
owner admits its owner alone, as a read admits it. A source's own authority, such as a
crawl's delegation or a connection, is not checked again.

A copy that every read leaves out is `copy_withheld` and admits nobody: the copy of a
source assigned to a worker whose connection nobody verified within the bound, or one a
switch to `access: mirrored` left in the namespace while its retirement waits
([copies of a connection nobody verified](document-sources.md#copies-of-a-connection-nobody-verified)).
Each copy is judged at the namespace and address that store it, against the stamps a read
compares; a mirror holds no stamp, so a mirrored copy is judged by its own list alone.

A namespace admin explains the items of the namespace's shared sources, the ones no person
owns; a platform admin explains any item, a person's connected source included. Which
sources the caller may explain is decided from the registry before any document row is
read, so an item of a personal source costs a namespace admin the same reads, and gets the
same answer, as an item that does not exist: `item_not_found`.

Since the admin may name any address, an answer tells them some facts beyond the
access decision:

- that the item exists, by any code but `item_not_found`;
- whether the address ties to more than one account (`identity_ambiguous`) and, with a
  copy held, whether the person has a verified email (`no_verified_email`);
- whether the person is an org admin or a platform admin, when no grant admits them
  (`org_admin`, `platform_admin`), the second for a person with a verified email in the
  org unless the caller is a platform admin;
- whether a group a copy's list names holds the person (`listed_group`,
  `membership_stale`), never which group;
- whether reads withhold a copy of the item (`copy_withheld`), whoever the person is: its
  source's state, which `knowledge.source.list` shows a viewer of an assigned source.

| Code                 | Meaning                                                                              |
| -------------------- | ------------------------------------------------------------------------------------ |
| `item_not_found`     | No such item in the namespace, or one the caller may not explain                     |
| `namespace_grant`    | A grant gives the person viewer on the namespace, or it is their own                 |
| `org_admin`          | No grant, but the person is an org admin, who reads this namespace                   |
| `platform_admin`     | No grant, but the deployment names the person a platform admin, who reads it         |
| `no_namespace_grant` | Neither a grant nor an admin role gives the person viewer on the namespace           |
| `not_a_person`       | A bot, an agent or a group: only a list open to anyone admits it                     |
| `identity_ambiguous` | The address ties to more than one account, so nothing is judged for it               |
| `no_verified_email`  | The person has no verified email, so no email, domain or group entry matches         |
| `copy_withheld`      | Reads leave the copy out: its source went unverified, or switched to mirrored access |
| `list_unread`        | The copy has no current access list: nobody reads it                                 |
| `list_stale`         | The copy's list, or its source's listing, is older than the source's bound           |
| `anyone`             | The list admits anyone                                                               |
| `listed_owner`       | The person owns the copy                                                             |
| `listed_email`       | A verified email of the person is on the list                                        |
| `listed_domain`      | The person's verified domain is on the list                                          |
| `listed_group`       | The person is in a listed group whose membership was read within the bound           |
| `membership_stale`   | A listed group holds the person, but its membership was read past the bound          |
| `not_listed`         | No entry of the list names the person, or the copy is a worker's for its owner alone |
| `not_discoverable`   | The list admits the person, but search and listing leave the copy out for them       |

`not_discoverable` follows the rule of [who discovers a copy](#who-discovers-a-copy): the
copy is org-wide or link-shared, its source does not set `discover_org_wide`, and the
list's owner, email and group entries do not name the person. `reads` is unchanged by it,
since a fetch by the copy's address serves it.

Each code appears once, in the table's order. A grant, admin role, list, membership,
directory row or copy stamp that cannot be read answers 503 `BACKEND_UNAVAILABLE` and no
code: a failed grant read is never `no_namespace_grant`, and an unread stamp is never
`copy_withheld`, though a read leaves the copy out while its stamps are unread. A namespace
that holds more assigned sources or switches than one stamp read returns
([unverified copies](document-sources.md#copies-of-a-connection-nobody-verified)) has its
stamps unread on every request, so an explain of a copy address there refuses until it
holds fewer.
