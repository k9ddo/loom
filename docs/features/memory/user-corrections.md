---
description: Record the turns where a person tells their coding agent it was wrong, as private events next to the memory the agent was served.
seo:
  title: User corrections in coding sessions
---

# User corrections

A session capture that sends `count_user_corrections: true` records each turn where the
person tells the agent that something it did, said or suggested was wrong and says or
plainly implies what is right ("no, use pnpm, not npm") as a user-correction event,
including a later turn that turns down an idea the agent suggested and names what to do
instead. A bare refusal ("no", "skip that", "not now") says nothing about what is right
and is not one; neither is a new instruction the agent could not have known, or the
person changing an instruction of their own that the agent followed.
An event is private to the person who said it and the namespace's admins. It names the
memory the session was served that the correction contradicts, when there is one. A
correction its author repeats in a second session is offered to them once, to pin as a
memory, and a memory the user said is wrong is marked where it is served. This page covers
what is recorded, which memories the corrections call sees to name the contradicted one,
the switches, who reads an event, offers, the mark and the weekly rate.

A user correction is not a memory. The capture still extracts the instruction as a fact
when it holds beyond the session; the event records that the agent had to be corrected.

## What is recorded

A capture that counts user corrections ([switches](#switches)) makes one more model call,
the corrections call, at the same time as its fact extraction ([extraction](extraction.md)),
whose prompt and input stay the same whether or not the capture counts corrections. The
corrections call runs on the extraction model with a system prompt of its own, which ends
with the operator's [extraction policy](extraction.md#operator-extraction-policy) as the
fact call's does. It is shown the
[memories a correction can name](#which-memories-the-corrections-call-sees), then each user
turn that answers an assistant turn, after the last 800 characters of that assistant turn.
It answers `{"user_corrections": [...]}`, one item per correcting turn. Each item names the
turn, a `subject` in snake_case (`package_manager`), what was wrong and what to do instead
(each at most 80 characters, one line), and, by index into the memories it was shown, the
memory it contradicts and a memory that already states the instruction. A window with no
user turn after an assistant turn makes no call: no turn in it can be a correction. Its
tokens count in the capture's `tokens_in` and `tokens_out`, and its response-cache hits and
misses in `llm_cache_hits` and `llm_cache_misses`. A call that raises stops the other:
when the corrections call is held the fact call stops too and the capture waits whole, and
when the fact call fails the corrections call stops with it.

The server checks the first 10 items of the reply before it records anything:

| Check                                                                         | Dropped as          |
| ----------------------------------------------------------------------------- | ------------------- |
| The turn is a user turn of the window, not empty                              | `turn`              |
| It answers an assistant turn (the last of `last_messages` for the first turn) | `no_assistant_turn` |
| It does not start with `loom:` (a plugin switch line)                         | `switch_turn`       |
| The subject, stray `_` dropped, is 3 to 80 characters of `a-z`, `0-9`, `_`    | `subject`           |
| It says what to do instead                                                    | `instruction`       |
| No earlier item of the reply names the same turn                              | `second_item`       |

Each drop is counted in the `loom.memory.drops` metric under the stage `user_corrections`.

A capture writes two kinds of rows to `loom.memory_user_corrections`:

- one `turn` row for each user turn of the window (not empty, not a switch line);
- one `correction` row for each item that holds.

The turn rows are the denominator of a correction rate. A corrections call that fails,
times out or answers without a `user_corrections` list writes no row at all, so the window
reads as "no data" rather than as a window with no correction; the capture notes the
degradation `user_corrections_unread` and writes its facts as usual. A failure to record
the rows notes `user_corrections_record_failed`, and the capture stands: a read the rows
need (which memories the session was served, the corrections earlier captures recorded
for the window's turns, whether the namespace records, the blacklist, the deleted values)
that fails, or a write that fails or that the refusal
fence refuses after an erasure of their scope.

An event carries the identity tuple of the capture, its session (which is also the
session's [Conversations](../conversations-and-sessions.md) thread) and the turn's `msg_id` and evidence
row, so it opens the turn it came from. A replayed or re-extracted window writes the same
`event_id` again and replaces its rows: a turn counts once, and its latest examination
stands. When the corrections call is shown a turn and lists no item for it, the turn's
correction from an earlier examination is written again as dismissed by
`process:user_corrections`, without its text: it is no longer listed, counted, offered or
marked, and a later call that reports the turn again restores it. A turn the call lists
keeps its earlier correction even when the item fails a check or is past the first 10. A
correction a person dismissed stays dismissed.

## Which memories the corrections call sees

To name the memory a correction contradicts, the corrections call needs that memory in its
prompt. It is shown the namespace's nearest memories that the fact extraction reads, and a
capture window over 1,200 characters reads none of them, which covers nearly every session
capture. The corrections call is therefore also shown the heads of up to 8 memories the
session was served:

1. the keys the plugin kept for the session (`served_keys` on `memory.set_from_messages`);
2. the keys the session's reads served under its run, from [read receipts](../../architecture/read-receipts.md):
   the session start pack, prompt recall and file context.

Of the newest of those keys (32 from each source), the ones whose row shares a word with
what the user said in the window are shown, the most shared words first. A head is the
row's first 200 characters, read under the caller's read scope; a row marked high
sensitivity, a value that reads high, and a session or branch row of another line of work
are never shown. A session-only row is marked `[this session only]`, as the nearest rows
are. Every served key, the older ones too, marks an event that names its memory as served.

Only the corrections call sees the heads. The fact extraction and every step after it (the
hash dedup, the premise and forget steps) read the nearest rows only, as for a capture that
does not count corrections.

## Switches

A capture counts user corrections only when all of these hold. When one does not, it
makes no corrections call, reads no served heads, and writes no row:

| Switch                                                                       | Off means                      |
| ---------------------------------------------------------------------------- | ------------------------------ |
| The capture sends `count_user_corrections: true` (a coding plugin's capture) | not counted                    |
| The capture is a coding plugin's session capture (a `source:` tag)           | not counted                    |
| `LOOM_MEMORY_EXTRACT_SESSION_CAPTURES` (default `true`, a model reads them)  | not counted anywhere           |
| An LLM runs (`LOOM_LLM_PROVIDER` is not `none`, or Models & keys sets one)   | not counted anywhere           |
| `LOOM_MEMORY_USER_CORRECTIONS_ENABLED` (default `true`, live)                | not counted anywhere           |
| The namespace's `user_corrections` is not `false` (`namespace.register`)     | not counted in that namespace  |
| Every live replica runs the migration that adds the table                    | not counted until rollout ends |

A namespace admin turns counting off for a namespace with
`namespace.register(user_corrections=false)`; `namespace.get` and `namespace.list` show the
value, `null` when it was never set. The replica that serves the `namespace.register`
applies the change at once; every other replica reads the switch at most once a minute. A
switch that cannot be read counts nothing. A `namespace.register` that a build without user
corrections serves, during a rollback to it, resets a stored `false` to `null`: after
rolling forward again, check `user_corrections` on the namespaces that turned counting off
and set it again ([rolling upgrades](../../architecture/rolling-upgrades.md)).

An SDK caller of `memory.set_from_messages` that does not send `count_user_corrections`
writes no event.

A coding plugin declares a capture only after it showed the person, at a session start,
the notice that Loom counts user corrections in the namespace, and only while its own
switch is on: `LOOM_USER_CORRECTIONS`, else the plugin option `user_corrections` ("Count
user corrections"), else `user_corrections` in `~/.loom/config.json`, default on. With the
switch off the plugin neither declares a capture nor shows offers. A declared capture also
sends the memory keys the session recalled (`served_keys`, at most 200).

## Who reads an event

`memory.user_corrections.list` answers the namespace's totals over the last `weeks` ISO
weeks (corrections not dismissed, and user turns examined) to every reader, and events only
to those who may read them:

| Caller                                    | Events (`shown`)       |
| ----------------------------------------- | ---------------------- |
| The person who said them (`scope="mine"`) | their own (`own`)      |
| A namespace admin with `scope="all"`      | every author's (`all`) |
| Any other reader                          | none (`totals`)        |
| A token narrowed below the namespace      | none (`totals`)        |

`counting` in the answer says whether a session capture in the namespace that declares it
counts corrections now: every switch above but the first two holds. The author is the person behind the capture's credential, as `kind:subject`; a deferred capture
keeps the person who sent it.

The excerpt of the correcting turn (its first 400 characters) is stored only while the
namespace records conversations. The blacklist blanks the claim, the instruction and the
excerpt of an event that matches a pattern, and so does a value its writer deleted; the event
still counts.

## Offers

A correction its author gave in two or more sessions is an offer, to that author only. The
corrections of an offer come from captures of one repository and share the memory that
already states the instruction, else the memory they contradict, else their subject. An
offer is open while:

- two or more distinct sessions of the author corrected it, none of them dismissed;
- the author has not accepted it;
- the author's newest correction of it is newer than their last decline.

`memory.user_corrections.list` with `offers_only` answers the caller's open offers (at most
20, the newest correction first): the offer id (`uc_` and 16 hex), the newest correction's
subject, what was wrong, what to do instead and the stated memory it names, if any, the
count of sessions, the newest five sessions with their date and their run's goal, and
`reopened_at`, when the caller last reopened it with an undecline. It reads no totals:
`corrections` and `turns` are 0. Nobody else sees an author's offers, and a token narrowed
below the namespace sees none.

The author answers an offer through their agent:

| Op                                  | Effect                                                                                 |
| ----------------------------------- | -------------------------------------------------------------------------------------- |
| `memory.user_corrections.accept`    | pins it for the caller (`apply_to: "me"`, the default) or for the namespace (`"team"`) |
| `memory.user_corrections.decline`   | quiet until the author corrects it again                                               |
| `memory.user_corrections.undecline` | reopens a declined offer, named by its subject or its id                               |

An accept writes through `memory.set` or `memory.pin`, under the namespace's review rules,
so a namespace that reviews proposals answers `proposed`: the memory serves nothing until
an admin accepts it under Review queue → Proposals.

| Offer                                   | `apply_to: "me"`                                                       | `apply_to: "team"`                       |
| --------------------------------------- | ---------------------------------------------------------------------- | ---------------------------------------- |
| No stated memory the caller can read    | writes `user_correction_<group>_<16 hex>` with the instruction, pinned | writes `user_correction_<group>`, pinned |
| States a memory that applies everywhere | writes the caller's own row with the stated memory's words             | pins the stated memory; no second row    |
| States the caller's own person memory   | pins that memory                                                       | writes `user_correction_<group>`, pinned |
| States a session or branch memory       | writes the caller's own row with the stated memory's words             | writes `user_correction_<group>`, pinned |

A stated memory the caller cannot read, that is live under several identities, or that is
another person's own memory counts as no stated memory: its words are never copied. A `me`
row is tagged `scope:person` with the caller's person tag, so the automatic surfaces serve
it only to the caller ([memories kept for one
person](search-and-ask.md#memories-kept-for-one-session-branch-or-person)), and its key
ends in that tag's 16 hex: two authors who accept the same correction for themselves keep
two rows. The team row's value
is the instruction followed by the dates of its sessions. A team key that already holds
other text (another author's row, a proposal, a memory written by hand), or this text in a
memory that serves nothing (rejected or superseded), is never written over: the accept
answers `team_key_held` and names the key. A write that another memory of the same scope
absorbs, merged into its key or stored as its duplicate, pins that memory instead, as for a
stated memory; when the caller may not pin it, the accept answers `merged` or `duplicate`
and records no accept. A team accept retried after its row was written answers from that
row, so a row stored as a duplicate pins the memory it repeats. An accept replayed after it
succeeded answers `already_accepted` with the key. A refused write answers the refusal's
code and records no accept, so the offer stays open.

An id the caller has no open offer for answers `not_found`. Accept, decline, undecline and
dismiss are audited with ids, and a subject only as its SHA-256.

## Marked memories

A memory a user said is wrong carries a label where it is served:

```text
(contradicted by the user on 2026-11-18; confirm first)
```

The label marks search hits of the request's namespace (`contradicted_by_user` holds the
date), the `context.pack` lines built from search hits (not its pinned or listed lines),
`memory.ask` lines and the rows of `memory.for_file`. It is shown to the author of a
correction that contradicts the memory, and to everyone once two or more authors did. A memory is marked while the revision it holds now is the one a correction
contradicted and the correction was not dismissed: any revision of the memory clears the
mark. A row written before content hashes were stored is matched by the time of its
revision. A token narrowed below the namespace sees no mark. When several labels apply,
an out-of-date label wins over the mark, and the mark over a scope label.

Each replica reads the namespace's contradicted memories (at most 2,000 rows, one per
memory, revision and author) at most once a minute, one read at a time. A search waits for
it no longer than its own timeout and `memory.for_file` no more than 20 ms past its rows; a
read that ends later fills the cache for the next request. A dismissal clears that
replica's cache at once, and a read already running does not fill it again.

The namespace's worklist lists each memory that two or more people contradicted at the
revision it holds as the kind `user_contradicted` (Contradicted by the user), newest
correction first ([the worklist](../namespaces-and-sharing.md#memories-contradicted-by-users-in-the-worklist)).
A row written before content hashes were stored is matched by the time of its revision, as
for the mark. Fixing the memory, or dismissing the corrections, removes the entry.

## Dismissing a correction

`memory.user_corrections.dismiss` takes an `event_id` or a `memory_key`. With an event it
dismisses that correction; with a key, every correction of that memory a session was served.
A caller dismisses their own corrections, and a namespace admin anyone's; any other id
answers `not_found`. A dismissed correction no longer marks its memory, counts toward an
offer or counts in the rate, and a replayed capture does not bring it back.

## The weekly rate

`memory.health` answers `user_corrections`: for each of the last `correction_weeks` ISO
weeks (default 12, at most 12), oldest first, the corrections not dismissed, the user turns
captures examined, the sessions, and two rates: corrections per 100 user turns and per
session. A week with no examined turn has no rate (`null`), never 0. The whole series is
`null` until every live replica runs the migration that adds the table, when the read fails
(the answer's `partial` names `user_corrections_unread`), and with `events_only`. The
dashboard's Health page shows the series as a table, newest week first, with the counts
beside each rate.

## In the coding plugins

At a session start the plugin asks for the person's open offers (1.5 s at most; nothing on
an error or from a server without the op). An offer is a line for the agent, one a start;
the others are counted in `Also waiting` and printed at a later start:

```text
Ask the user whether to pin uc_0123456789abcdef (corrected in 2 sessions); accept only on yes, decline on no: use pnpm, not npm
```

and after it one line names the ops: accept on yes, decline on no, and
`apply_to: "team"` only after asking. An offer is shown when it first appears, again only
when its count of sessions rose and a week passed since it was last shown, and at the next
start after an undecline reopened it. The person sees a notice naming the instruction, its
sessions and a link to the Memories page. The
first session start in a namespace that counts corrections shows the notice that Loom
counts them, who sees them, and how to stop it on that machine.

The plugin's file-context lookups send the session's run in `X-Loom-Run-Id`, so the
memories they serve are filed under the session's run ([read
receipts](../../architecture/read-receipts.md)) and a declared capture can name them.

## From the command line

```bash
loom memory user-corrections list --namespace <ns>                 # your corrections and the totals
loom memory user-corrections list --namespace <ns> --all --weeks 4 # every author's, for an admin
loom memory user-corrections dismiss <event_id|memory_key> --namespace <ns>
loom memory user-corrections undecline <subject|offer_id> --namespace <ns>
```

`list` takes `--dismissed` to include dismissed corrections and `--json` for the raw answer.
`dismiss` exits 1 with `no user correction <id> of yours in <namespace>` when nothing was
dismissed, and `undecline` with `no declined offer for <subject> in <namespace>`.

## Erasure

Every row reaches the table through the refusal fence, which holds the erasure lease, so no
row lands after an erasure of its scope. A user, session or namespace erasure deletes the
rows with the raw evidence they came from (`raw_evidence.delete`); a user erasure reaches the
rows filed under the capture's `user_id`. See [retention and erasure](retention-and-erasure.md).

## Operations

| Op                                  | What it does                                                            |
| ----------------------------------- | ----------------------------------------------------------------------- |
| `memory.set_from_messages`          | `count_user_corrections` and `served_keys` declare a counting capture   |
| `memory.user_corrections.list`      | the namespace's totals, the events the caller may read, or their offers |
| `memory.user_corrections.dismiss`   | dismisses a correction, or every served correction of a memory          |
| `memory.user_corrections.accept`    | pins an open offer for the caller or the namespace                      |
| `memory.user_corrections.decline`   | declines an open offer until it is corrected again                      |
| `memory.user_corrections.undecline` | reopens a declined offer                                                |
| `memory.health`                     | `user_corrections`: the weekly rate                                     |
| `namespace.register`                | `user_corrections` turns counting off or on for a namespace             |

Fields: [operations reference](../../reference/operations/memory.md#memoryuser_correctionslist).

## Related

- [Extraction](extraction.md): the coding-session prompt, which the corrections call leaves as it is.
- [Read receipts](../../architecture/read-receipts.md): what a session was served.
- [Memory architecture](../../architecture/memory-architecture.md#user-corrections): the table and its write path.
- [Rolling upgrades](../../architecture/rolling-upgrades.md): why no row is written until the fleet runs the migration.
