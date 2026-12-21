# Read Slack channels into a namespace

A `slack` source reads named public channels of one Slack workspace into a shared
namespace, so the people and agents who read the namespace can search and cite them. It
reads through the bot token of an internal app that you create in your own workspace for
your own Loom. This guide creates the app, invites it, tells each channel's members, and
adds the source on the dashboard, the server CLI, HTTP and the SDKs.

## What is read

| Read                                                                                                     | Never read                                                                              |
| -------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| Public channels of your workspace that you name and invite the app to                                    | Private channels, direct messages and group messages                                    |
| Public channels the app is in whose names a follow item matches, each once its notice is confirmed       | A channel you did not name, even when the app is in it, unless a follow item matches it |
| Threads started in each channel from the time you add it, and those started up to `backfill_days` before | File contents                                                                           |
| Names and email addresses of members, when the app has `users:read` and `users:read.email`               | A channel shared with another organisation                                              |

A thread started before a channel's window is never read, even when people reply to it
later. The window can be widened or narrowed later
([change how far back a source reads](#change-how-far-back-a-source-reads)).

## 1. Create an internal app

Create the app in your workspace from this manifest (**Create New App → From an app
manifest**), then install it in the workspace:

```yaml
display_information:
  name: Loom
  description: Reads the public channels it is invited to, so Loom can cite their decisions.
features:
  bot_user:
    display_name: Loom
    always_online: false
oauth_config:
  scopes:
    bot:
      - channels:history
      - channels:read
      - users:read # optional: names instead of member ids
      - users:read.email # optional: match people exactly, participant review, erasure by email
      - reactions:read # optional: the opt-out reaction
settings:
  org_deploy_enabled: false
  socket_mode_enabled: false
  token_rotation_enabled: false
```

- The app is internal: you create it for your own organisation's Loom. Loom does not
  support a distributed app, which Slack limits to one history request a minute.
  Publishing an app for a hosted product is outside this guide and needs its own legal
  review.
- Install it in one workspace. Loom refuses an app installed for a whole Enterprise org.
- Leave token rotation off. Loom refuses a rotating token (`xoxe.`), since it stores one
  token and cannot refresh it.
- Copy the **Bot User OAuth Token** (`xoxb-…`). Loom refuses a user token (`xoxp-…`).

Loom checks the token's scopes on every probe and every sync turn. It accepts a token
that holds `channels:history` and `channels:read`, and any of `users:read`,
`users:read.email` and `reactions:read`; a token holding any other scope is refused,
so a stored token can never read a private channel or a direct message, or write.

## 2. Invite the app to each channel

In each channel, send:

```text
/invite @Loom
```

Loom reads a channel only while the app is in it. A check names every channel the app is
not in.

## 3. Tell the channels

Before a channel is read, its members are told. Loom writes the notice; nobody fills in a
template. The person adding a channel posts it in every channel, then confirms that they
did (`members_notified`). Loom records who confirmed and when, with the SHA-256 of the
notice, not its text.

For a source of the namespace titled Engineering, read back 30 days, the notice reads:

```text
Loom now reads the public messages of this channel, including threads started in the
30 days before today, so that people and agents with access to Engineering in Loom can
search and cite them. A language model reads them to find decisions. Loom keeps the
messages, and removes any message deleted here unless it is older than every message
Slack still shows. To have a thread excluded or your words removed, reply to the person
who posted this. If you use Loom, you can also choose Ask to remove… on the thread.
```

The notice follows the source's options:

- With `backfill_days` 0, the first sentence reads "Loom now reads the public messages
  of this channel posted from now on, so that …".
- With decision mining off (`mine_decisions: false`), the sentence about the language
  model is left out.
- Without a retention period, Loom keeps the messages, as above. With one, the sentence
  reads "Loom keeps a thread for 90 days after its last message, and removes any message
  deleted here unless it is older than every message Slack still shows." That exception
  is the one in [Copies Slack no longer returns](#copies-slack-no-longer-returns).
- With a retention period shorter than `backfill_days`, the first sentence still names
  `backfill_days`, though reading stops at the retention's cut-off: a retention changed
  later asks for no new notice, so Loom never reads further back than the notice says.
- With an opt-out reaction, the notice adds "To exclude a thread from Loom, add the
  :no_entry_sign: reaction to its first message."

A contact typed in the dashboard's form ("Contact for removal requests") is added to the
end of the text and not stored. Post the notice in every channel before you confirm.
Switching decision mining on or off, changing the retention or setting the opt-out
reaction changes the notice: the dialog that saved the change shows the new text once,
under "The notice changed. Post the new text in …", with **Copy notice**; the update's
answer, `list` and Source details give it too. Post it again in each channel. Loom
records nothing about posting a changed notice.

Where the notice is shown:

- The dashboard shows it above the confirmation box after **Check**, in Add a source and
  Edit items, and in Source details, with **Copy notice**.
- The server CLI prints it after `add --dry-run`, and when `add` or `update` lacks
  `--members-notified`.
- The API answers it as `notice` on a dry run, `add`, `update` and `list`, and in
  `detail.notice` of the `members_not_notified` refusal.

## 4. Add the source

Adding a source needs `admin` on the namespace. The credential is the bot token, bare or
as `{"bot_token": "xoxb-…"}`.

**On the dashboard**, open the namespace's **Sources**, choose **Add a source**, then the
kind **Slack channels**. Paste the channel links or ids, one per line, and the bot
token, and choose **Check**. Once the check passes, post the notice it shows in each
channel, tick the box, and choose **Add**.

**With the server CLI**, a dry run checks every channel and prints the notice and the
command that adds the source:

```bash
loom knowledge source add --namespace eng --name eng-slack --kind slack \
  --link https://acme.slack.com/archives/C0123ABCD --credential-file app-token.txt --dry-run
```

Post the notice, then run the printed command, which ends in `--members-notified`.

**Over HTTP**, send `knowledge.source.add` with `dry_run: true` first, then with
`members_notified: true`:

```bash
curl -s -X POST "$LOOM_BASE_URL/v1/knowledge.source.add" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org": "acme", "namespace": "eng", "name": "eng-slack", "kind": "slack",
       "links": ["https://acme.slack.com/archives/C0123ABCD"],
       "credential": "xoxb-…", "backfill_days": 30, "members_notified": true}'
```

**With the Python SDK**:

```python
added = await agent.client.knowledge.source_add(
    {
        "namespace": "eng",
        "name": "eng-slack",
        "kind": "slack",
        "links": ["https://acme.slack.com/archives/C0123ABCD"],
        "credential": token,
        "backfill_days": 30,
        "members_notified": True,
    }
)
```

**With the TypeScript SDK**, `loom.knowledge.sourceAdd({...})` takes the same body. An
older server that does not know `members_notified` names it in `ignored_args`; both SDKs
then raise `NotAppliedError`, and the CLI and the dashboard say it was not applied.
Retry once every Loom process runs the new build: until then `add` answers 503
`OVERLOADED`.

`backfill_days` is how many days before each channel is added its threads are also read,
0 to 3,650, 30 by default. It applies to channels added later and to Read again too, and
`knowledge.source.update` changes it. A window above 365 days waits until every Loom
process runs the build that knows the wider bound: until then the call answers 503
`OVERLOADED`. A source holds 1 to 50 channels.

An agent on MCP can neither add a source nor confirm that members were told. MCP serves
no `knowledge.source.add`, since its input carries the bot token, and refuses
`members_notified: true` on `knowledge.source.update` with `OP_NOT_ON_MCP`.

## Add or remove a channel

Adding a channel to a source asks for the notice the same way. On the dashboard, **Edit
items** takes the new links, checks them, shows the notice, and saves once the box is
ticked. With the server CLI:

```bash
loom knowledge source update --namespace eng --name eng-slack \
  --link https://acme.slack.com/archives/C0456EFGH
```

prints the notice and the command to run once it is posted, ending in
`--members-notified`. Removing a channel needs no notice: give its link with
`--remove-link`.

## Follow channels by name

A follow item reads the public channels the app is in whose names its patterns match,
so a channel created later and joined by the app is followed without an edit. `include`
and `exclude` each hold up to 20 patterns of 1 to 100 characters, lower case letters,
digits, `-`, `_`, `*` (any run of characters) and `?` (one character); a channel is
followed when an `include` pattern matches its name, or there is none, and no `exclude`
pattern does. A source holds one follow item beside its channels, and the follow item
counts as one of its 50 items.

On the dashboard, **Add a source** and a source's **Edit items** have a **Follow
channels** switch with an **Include** and an **Exclude** list, one pattern a line. A
pattern the server would refuse is named before anything is sent, and so is a 50th
channel beside the follow item on **Add a source**; a source that follows channels needs
no channel link. Turning the switch off in **Edit items** removes the follow item. With
the CLI:

```bash
loom knowledge source add --namespace eng --name eng-slack --kind slack \
  --item-json '{"type": "follow", "include": ["eng-*"], "exclude": ["eng-social"]}' \
  --credential-file app-token.txt
```

An add or an update of the follow item alone needs no `--members-notified`: nothing of a
followed channel is read before its notice is confirmed. Each sync lists the channels
the app is in, and a newly matched channel waits for its notice. `loom knowledge source
list` counts the waiting channels, and `loom knowledge source inspect` names them, the
first 100, with the command to run once the notice is posted in each:

```bash
loom knowledge source update --namespace eng --name eng-slack \
  --confirm-channel C0456EFGH --confirm-channel C0789IJKL \
  --notice-sha256 <hex> --members-notified
```

The confirmation is stored with the SHA-256 of the notice it was given for, and the next
sync reads each confirmed channel from the time of its confirmation, with its
`backfill_days`. When the notice changed since you posted it (a new retention, opt-out
reaction or window), `--notice-sha256` refuses the run and prints the new notice, and a
confirmation given for the old notice starts nothing. A channel already read goes on
being read after the notice changes, as a channel you named does. A channel another
admin confirmed first, or that left the follow item, refuses the run and the command for
the others is printed. A channel not to be read is settled by removing the app from it,
which drops it from the waiting list after two syncs with nothing read, or by an
`exclude` pattern.

On the dashboard, the source's details list the waiting channels to an admin of the
namespace under **Channels waiting for their notice**, the longest waiting first and 50
to a page, each with a checkbox and the time it began to wait; **Select all** chooses the
channels of every page. **Confirm…** shows the notice with **Copy notice**, asks you to
tick that the chosen channels' members were told, and confirms them in batches of 100,
one after another, each sent with the notice's SHA-256. A notice that changed in between
stops the run before the next batch and shows the new text to post; a channel another
admin confirmed first leaves the selection. A reader below admin sees only how many
channels wait, and the source's row on the Sources list reads **N waiting**.

The namespace's work list names each waiting channel to an admin: `namespace.worklist`
kind `channel_pending_notice`
([the worklist](../features/namespaces-and-sharing.md#channels-waiting-for-their-notice-in-the-worklist)),
counted on the Review queue badge and listed on its Other tab, and on the command line:

```bash
loom worklist --namespace eng --kind channel_pending_notice
```

A channel that waits longer than `knowledge_source_pending_notice_incident_days` puts its
source in the org's [`ops.incidents`](../operations/monitoring.md#opsincidents) `sources`
(`notice_waiting`), and the alert
[`LoomSlackFollowBehind`](../operations/alerts.md#loomslackfollowbehind) fires on the
gauge's `notice_overdue` check.

A followed channel the app left, or that turned private or was deleted, stops after two
syncs without it; one an `exclude` pattern now matches stops at once. Its copies are
retired, and read again if the app rejoins while the confirmed notice still reads the
same; one that was private waits for its notice again. A waiting channel an `exclude`
pattern now matches leaves the waiting list, its count and the work list at once,
nothing of it read, and can no longer be confirmed; `ops.incidents` and the alert follow
at the next sync that lists every channel the app is in, or at the next confirmation. A
waiting channel that is archived or shared with another organisation leaves the waiting
list at the next sync, nothing of it read. Past `knowledge_source_follow_max_channels`
(500 by default) channels a follow item reads or waits on, the rest are named on
`inspect` and not read; the channels already read keep their places first, then the
waiting ones, so lowering the limit leaves out a waiting channel before a read one. A
read channel left out this way that turns private or is shared with another organisation
has its copies removed as a read channel's are. A channel another Slack source of the
namespace, added earlier for the same workspace, already reads is left to it. A sync
that cannot list every channel the app is in follows no new channel and stops none; it
goes on reading the confirmed channels it listed, and a channel it read that turned
private or was deleted has its copies removed all the same. Over MCP a confirmation is
refused, as it sends `members_notified`.

## Change how far back a source reads

A wider window changes the notice, so it asks for the notice the same way, in every
channel the source reads. On the dashboard, **Edit items** holds the window ("Read threads
started up to N days before each channel was added"): a wider one is checked, shows the
notice and saves once the box is ticked; a narrower one saves at once. With the server
CLI:

```bash
loom knowledge source update --namespace eng --name eng-slack --backfill-days 400
```

prints the notice and the command to run once it is posted, ending in
`--members-notified`. Over HTTP, send `backfill_days` to `knowledge.source.update`; a wider
one without `members_notified: true` is answered `BAD_CONFIG` `members_not_notified`, with
`detail.notice` and each channel to post it in (`detail.channels`). The answer carries the
stored `backfill_days` and `read_floor_days`.

Each channel keeps the time reading started (`read_from`), so its window moves by the
difference. A wider window is read over the next daily reads, down to the new floor; under
a retention shorter than both windows every floor stays at the retention's cut-off, and
nothing more is read. A narrower one reads no new thread below its floor and removes none
that Loom holds: those are still followed, so the daily read lists down to the oldest of
them ([sizing](#sizing)).

### How far back each channel reads

A channel reads back to its read floor: `backfill_days` before its `read_from`, or the
retention's cut-off when that is later. `knowledge.source.list` and
`knowledge.source.inspect` answer, for a caller shown the source's items:

| Field                          | What it says                                                                                         |
| ------------------------------ | ---------------------------------------------------------------------------------------------------- |
| `read_floor_days`              | The window, or the retention when shorter, which counts back from today.                             |
| `channels[].read_floor`        | The UTC day the channel reads back to.                                                               |
| `channels[].oldest_seen`       | The oldest UTC day Slack returned for the channel in its last completed daily read; `""` before one. |
| `channels[].beyond_api_window` | Copies older than what Slack still returns that Loom keeps, as that read counted them.               |

The dashboard's source details show the same per channel: "Reading back to", "Oldest
seen", and "N copies kept that Slack no longer returns". The server CLI's
`loom knowledge source inspect` prints `read_floor_days` with the source's settings, and
each channel's read floor, oldest seen day and kept copies after its `read_from`.

### Copies Slack no longer returns

Slack can stop returning a channel's older messages, for example under the workspace's
plan or message retention settings. A stored copy Slack no longer lists is removed only
while Slack still returns an older message of its channel: Loom asks Slack for the newest
message older than the copy, once per channel and turn for every older copy. When Slack
returns none, the copy stays until an exclusion rule, retention, a privacy removal (the
channel turned private, shared or deleted) or a re-import removes it, and the reply
re-reads skip it. A channel-day whose first messages Slack no longer returns is kept as
stored in the same way, not written again with only its later messages. The exception
is a message at or after the oldest one Slack still shows that was deleted in Slack,
carries the opt-out reaction or is dropped by a rule: the day is then written again with
only what Slack still shows, so that message leaves, and the earlier messages leave with
it.

So under Slack message retention every copy older than Slack's cut-off stays in Loom,
though Slack deleted it, and a deleted thread older than every message Slack still
returns stays too, since Loom cannot tell that deletion from the end of Slack's history.
The notice tells the members so. To have Loom remove such copies about when Slack does,
set the source's retention to Slack's retention period (Loom counts it from a thread's
last message); to remove one copy, exclude it with a rule.

## Retention, exclusion rules and the opt-out reaction

A Slack source takes a retention period and exclusion rules, at add or later, as any
shared source does: on the dashboard in the Add form or in **Privacy and retention…** on
the source's row, and with the SDK CLI's `loom sources retention` and `loom sources rules`.
Each is checked on what Slack lists, before a thread is read, except a length rule, which
is checked once the thread is read, before it is stored.

- **Retention** counts from a thread's last message. A thread whose last message is older
  is not read, and a stored one is removed; a channel-day is kept or removed whole. A
  thread Loom keeps loses its messages older than the retention: a read of the thread
  leaves them out, and the next pass of the retention worker removes them from the stored
  thread, from every earlier version, its chunks and its vectors too. A thread on legal
  hold keeps them until the hold ends. A retention preview counts these threads apart
  from the documents it deletes (`would_delete.shortened`, "N threads lose older
  messages"), and the held ones apart again (`would_delete.shortened_on_hold`). A change
  that shortens threads, held ones included, is confirmed with the source's name and
  waits an hour before it applies, as one that deletes documents does, so Cancel on the
  source's row stops it. The daily read of a channel starts no earlier than the retention
  allows. A thread Loom removed for retention that gets a new reply is read again within
  about a week, for 120 days after its removal; a thread Loom never held is not read, even
  when people reply to it later.
- **Exclusion rules**: a thread (its link from **Copy link**), a person (an email, which
  needs the `users:read.email` scope, a name, which needs `users:read`, or a Slack member
  ID, which needs neither), or words in the first 200 characters of a thread's first
  message. The dashboard's **Match by** says which of the three a typed person is, preset
  from what was typed. Saving a rule by email or name on a token without its scope is
  refused with `RULE_UNCHECKABLE`, naming the scope. A rule leaves the matching messages
  out of a channel-day, and removes the day once every message matches; a message the
  stored day holds leaves it once the rule is an hour old and can no longer be cancelled.
  A rule's preview counts the stored days it would remove whole (`matches`) and those it
  would only shorten (`partial`).
- **Author, channel and length rules**: who started a thread (a Slack member ID, or any
  bot, app, integration or webhook), a channel by its ID (from the channel's details, so a
  rename keeps the rule), or threads shorter than a number of characters. A person rule
  keeps out every thread the person wrote in; an author rule only the threads they
  started. In a channel-day an author rule leaves out that writer's messages, and a
  channel or length rule judges the day whole.

  ```bash
  loom sources rules add --namespace eng --name eng-slack --non-human --dry-run
  loom sources rules add --namespace eng --name eng-slack --author U0123ABCD --dry-run
  loom sources rules add --namespace eng --name eng-slack --container C0123ABCD --dry-run
  loom sources rules add --namespace eng --name eng-slack --min-length 200 --dry-run
  ```

- Legal holds and speaker erasure apply to Slack documents as to any other: a removal of
  a held thread waits for the hold's end, and speaker erasure finds a person by Slack
  member ID or email.

### The opt-out reaction

A thread whose first message carries the opt-out reaction, from anyone, is not read, and
is removed with its decisions if Loom holds it, its messages inside the retention
included; an unthreaded message that carries it is left out of its day. The token needs
`reactions:read`; setting a reaction on a token without it is refused with `BAD_CONFIG`,
`reason` `scope_missing`.

Setting a new reaction is confirmed with the source's name: Loom cannot count the threads
that carry it before it reads Slack, so the confirmation names how many documents the
source holds. Loom removes the matching threads the next time it reads each channel,
within a day. A removal of a held thread waits for the hold's end, and is cancelled if the
reaction is cleared meanwhile; it still happens if the source was removed. Clearing the
reaction stops the removals, and removed threads come back at their channel's next read.
Source details lists the reaction as the last row of **Excluded**, "Threads with the
:no_entry_sign: reaction", with **Open the setting** for namespace admins.

On the dashboard, the reaction is the last field of **Privacy and retention… → Exclusion
rules**. Elsewhere, it is a command of the Python SDK (`pip install clickhouse-loom`, which runs
it as `python -m loom sources optout-reaction`, signed in with `python -m loom login`; the
server package's `loom` runs it as below):

```bash
loom sources optout-reaction --namespace eng --name eng-slack --reaction no_entry_sign \
  --confirm eng-slack
loom sources optout-reaction --namespace eng --name eng-slack --clear
```

Without `--confirm`, the command asks for the name at a terminal and prints the command to
run anywhere else. Over HTTP, send `optout_reaction` (with `confirm`, the source's name)
to `knowledge.source.update`; without `confirm` a new reaction is answered
`CONFIRM_REQUIRED` with the source's `documents`. The answer's `optout_reaction` is the
reaction the call stored (`""` when it cleared one), null when the call left it as it was.
Adding channels and Read again stay the server CLI's `loom knowledge source update`. An
agent on MCP cannot set a reaction: MCP refuses `optout_reaction` with `OP_NOT_ON_MCP`.

## Refusals

| Answer                                           | Why                                                                                                                                                                |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `BAD_CONFIG`, `reason` `members_not_notified`    | `members_notified` is missing on an add, an added or read-again channel, or a wider `backfill_days`: post `detail.notice` in each channel, then send it as `true`. |
| `BAD_CONFIG`, `reason` `scope_missing`           | An opt-out reaction on a token without `reactions:read`.                                                                                                           |
| `CONFIRM_REQUIRED`                               | A new opt-out reaction without `confirm`: send the source's name; `detail.documents` is how many documents the source holds.                                       |
| `RULE_UNCHECKABLE`                               | A rule by email or name on a token without `users:read.email` or `users:read` (`detail.missing_scope`).                                                            |
| `BACKEND_UNAVAILABLE`                            | The namespace's title could not be read, so the notice could not be built and the confirmed call wrote nothing: retry.                                             |
| `CREDENTIAL_REFUSED`, `reason` `scope_refused`   | The token holds a scope Loom does not allow (`detail.scope`).                                                                                                      |
| `CREDENTIAL_REFUSED`, `reason` `scope_missing`   | The token lacks `channels:history` or `channels:read` (`detail.scope`).                                                                                            |
| `CREDENTIAL_REFUSED`, `reason` `scopes_unknown`  | Slack did not say which scopes the token holds.                                                                                                                    |
| `CREDENTIAL_REFUSED`, `reason` `org_install`     | The app is installed for a whole Enterprise org.                                                                                                                   |
| `CREDENTIAL_REFUSED`, `reason` `rotating_token`  | Token rotation is on for the app.                                                                                                                                  |
| `CREDENTIAL_REFUSED`, `reason` `not_a_bot_token` | The credential is not an `xoxb-` token.                                                                                                                            |
| `CREDENTIAL_REFUSED`, `reason` `other_workspace` | The token belongs to another workspace than the source's.                                                                                                          |
| `SOURCE_UNREACHABLE`, `detail.channels`          | Each channel that cannot be read: `not_in_channel` (invite `@<detail.bot_name>`), `channel_private`, `channel_external`, `channel_not_found` or `archived`.        |
| `SOURCE_UNREACHABLE`, `reason` `rate_limited`    | Slack limited the requests, or the source's upstream budget refused one for longer than the check waits: retry after `detail.retry_after_s`.                       |
| 503 `OVERLOADED`                                 | Not every Loom process runs the build that knows Slack sources yet, or, for a `backfill_days` above 365, the build that knows the wider bound.                     |

## Sync

The sync worker runs only where `LOOM_KNOWLEDGE_SOURCE_SYNC_ENABLED=true`. Each turn
checks the token's scopes, then each channel, then reads it: a thread with replies
becomes one document, and a day's other messages one channel-day document, each with a
link to every message in Slack. New messages and threads appear at the next sync; a
reply to a thread started more than two days ago appears at the channel's next daily
read, within about a day. Decisions are mined from a document once it has been quiet for
six hours.

A message, thread or day of the last two days that is deleted or edited in Slack leaves
Loom, or is rewritten, at the next sync; an older one at the channel's next daily read.
Edits of replies are read again within about 20 hours for threads with a message in the
last 7 days, and within 7 days for older threads. The dashboard's source details, and
`loom knowledge source list` on standard error, say up to when Slack's deletions and
edits are reflected; the Sources row warns once that time is more than 26 hours old.
`knowledge.source.list` and `knowledge.source.inspect` answer the same times in the
source's `sync` block, each '' until it is first known:

| Field                                | Every change made in Slack before it is reflected                        |
| ------------------------------------ | ------------------------------------------------------------------------ |
| `slack_changes_reflected_at`         | deletions and edits a channel's history shows, in every readable channel |
| `slack_reply_edits_reflected_at`     | reply edits in threads with a message in the last 7 days                 |
| `slack_old_reply_edits_reflected_at` | reply edits in older threads                                             |

When Slack asks Loom to wait, or the source's
[upstream budget](../architecture/upstream-budgets.md) refuses a request for longer than
the turn may wait, the turn ends `rate_limited` and the source's `sync.paused_until` shows
when that method's next request goes out. The pause holds back only that method: until
then a turn still sends the other methods' requests, and ends `rate_limited` again at the
paused method's first, which it does not send.

## When a channel changes

| What happened in Slack                          | What Loom does                                                                                       |
| ----------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| The channel became private                      | Stops reading it and removes the threads it read from it; read it again once it is public.           |
| The channel is shared with another organisation | Stops reading it and removes the threads it read from it; read it again once it is no longer shared. |
| The app was removed from the channel            | Stops reading it and removes nothing; invite the app back, then read it again.                       |
| The channel was deleted                         | Removes the threads it read from it; remove the channel from the source.                             |
| The channel was archived                        | Keeps its threads and reads nothing new.                                                             |

Removal runs up to 500 documents a turn, and a document under a legal hold waits for the
hold's end.

### Read a channel again

Reading a channel again starts it from now, with the threads of the source's
`backfill_days`, and tells its members first, as adding a channel does. On the dashboard,
open the source's details (or **Read a channel again…** in the row's menu), press **Read
again…** on the channel, **Check**, post the notice, tick the box and press **Read
again**. With the server CLI:

```bash
loom knowledge source update --namespace eng --name eng-slack --read-again C0123ABCD
```

prints the notice and the command to run once it is posted, ending in
`--members-notified`. Over HTTP, send `read_again: ["C0123ABCD"]` with
`members_notified: true` to `knowledge.source.update`. A channel still private, shared,
deleted, archived or without the app is refused with `SOURCE_UNREACHABLE`, naming it.
After Read again, Loom still follows deletions in Slack of the threads it kept from
before.

## When the token is revoked

A turn whose token Slack refuses with `token_revoked`, `account_inactive` or
`team_access_not_granted` starts a clock, `sync.revoked_since`, and every later turn
refused with one of those words keeps it running. Slack answers these words for a token
whose app was removed from the workspace, whose bot user or workspace was deleted, or
that the workspace no longer lets in. After a day of such turns the source's status is
`credential_revoked`, its Sources row reads **Credential revoked**, and `ops.incidents`
lists it among the org's failing sources.

Once the clock has run `LOOM_KNOWLEDGE_SOURCE_REVOKED_PURGE_DAYS` (10 days by default, at
most 14), Loom deletes the source's live copies for good, as a privacy removal with the
cause `credential_revoked`: they leave every read at once, and `knowledge.restore`
answers `purged`. A document under a legal hold waits for the hold's end. A copy the
source had already retired, such as a document of a channel you removed from the source,
is not live: it stays restorable until its restore window ends, and its versions are
deleted 90 days after it was retired. When no live copy is left, Loom writes one
`knowledge.source.copies_purged` row to the audit log, naming the source, the cause and
how many documents were removed and deferred: the receipt. `sync.revoked_purge_at` says
when the deletion is due, and `loom knowledge source list` prints it on standard error
with the command that stops it:

```bash
loom knowledge source rotate --namespace eng --name eng-slack --credential-file app-token.txt
```

A rotation before then clears the clock and deletes nothing, and so does a turn whose
token passes or is refused with any other word, such as `invalid_auth`, which Slack also
answers for a call from outside the workspace's allowed IP ranges. A turn that gets no
answer about the token, a rate limit or a Slack outage, keeps the clock. Once the
deletion has begun, a rotation stops it and lets Loom read the source again, and
`knowledge.restore` cannot bring back what it deleted.

## Sizing

A Slack turn's calls take at most a quarter of a sync pass's 450-second start window.
Each workers pod runs up to `knowledge_source_sync_concurrency` sync turns at once (4 by
default), Slack sources and every other kind alike, and the upstream budget paces each
token's requests across them ([upstream budgets](../architecture/upstream-budgets.md)).
At the default settings a pod turns about 5 typical sources (20 channels, about 500
messages a day) one after another in each of its turns at once, about 20 a pass. Past
that, each source turns less often than once a pass, its follow times fall behind, and
the alert `LoomSlackFollowBehind` fires:

- raise `knowledge_source_sync_concurrency`, or add a workers pod: under the Postgres
  authority every workers pod runs sync turns;
- split the sources over more Slack apps when one token's turns end `rate_limited`: each
  app has its own token and its own Slack limits;
- raise `knowledge_source_sync_max_pass_seconds`: each 600 seconds more turns about 5
  more sources per turn at once;
- lower `knowledge_source_sync_full_interval_seconds`, so each channel's daily read
  starts sooner;
- set a retention period: a channel's daily read lists no day before its cut-off,
  where a narrower `backfill_days` still lists down to the oldest copy Loom holds.

A channel's daily read lists every message down to its read floor, `backfill_days` before
the channel was added or the retention's cut-off when later, and further down to the
oldest copy Loom holds of the channel, never past that cut-off. So a long window, or an
old, busy source without retention, needs more turns for it as it ages, and narrowing a
window does not shorten its reads while the older copies stay: a narrower window removes
none of them. A history call returns at most 999 messages: a channel with 25 messages a
day and a 3,650-day window without retention lists about 91,000 messages every day, some
90 calls where a channel added today with a 30-day window takes one. A daily read that
does not finish within `knowledge_source_sync_full_interval_seconds` goes on in later
turns, so the next one starts late, `slack_changes_reflected_at` falls behind, and the
Sources row warns once it is more than 26 hours old. Set a retention period to bound such
a source's daily reads. Writes count against the turn's own
`knowledge_source_sync_documents_per_turn` (500 by default): a busy thread is rewritten
at most once an hour, and the first reading of a channel's earlier threads writes them
all, as does the reading a wider window starts, over as many turns as that takes. When a
source's turns stop at the document limit (`cut_reason` `documents`) and its follow
times fall behind, raise it.
