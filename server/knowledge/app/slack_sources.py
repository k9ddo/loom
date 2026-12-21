"""knowledge.source.* for a `slack` source: its add options and attestation, the probe
of its channels, the notice to their members, its config and channel answers, the
scopes its exclusion rules need, and `update`, which adds, removes and reads again
channels, sets the follow item, the backfill window and the opt-out reaction, and
confirms the notice of the follow item's waiting channels.

A slack source reads named public channels through an internal app's bot token. Each
channel is read from when it was added (`read_from`, stamped here, never a caller's),
and the threads started `backfill_days` before, never before the source retention's
cut-off (the read floor). The person adding a channel, or widening the window, says the
members were told (`members_notified`) after posting the notice `notice_for` builds;
without that, a call checks the channels and answers the notice, writing nothing. A
follow item reads the joined public channels its patterns match: each waits for its
notice until a person confirms it was posted there (`confirm_channels`, with
`members_notified`), and is read from that confirmation, so adding or changing the item
needs no attestation.

Every write of a slack source waits until each live process knows the kind
(`source_gates`): an older build's sync would run its folder turn on the row. The
notice names the source's retention and opt-out reaction from its controls; when those
cannot be read it is '', never a notice that leaves either out.
"""

from __future__ import annotations

import dataclasses
import logging
import math
from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, NamedTuple

from server.clients import slack
from server.core.ch import sequential_reads
from server.core.datetimes import utc_now
from server.core.errors import (
    BackendUnavailableError,
    BadConfigError,
    OverloadedError,
    PreconditionFailedError,
    RuleUncheckableError,
    SourceReplacedError,
    ValidationError,
)
from server.core.hashing import sha256_text
from server.core.ttl_cache import TtlCache
from server.knowledge.api.models_sources import (
    KnowledgeSourceAddInput,
    KnowledgeSourceChannel,
    KnowledgeSourceFollow,
    KnowledgeSourceProbe,
    KnowledgeSourceUpdateInput,
    KnowledgeSourceUpdateOutput,
)
from server.knowledge.app import source_controls, source_gates, source_probes
from server.knowledge.app import sources as source_ops
from server.knowledge.domain import kinds, slack_follow
from server.knowledge.domain import slack as slack_domain
from server.knowledge.domain import sources as domain
from server.knowledge.domain.source_controls import (
    RETENTION_UNREADABLE,
    SOURCE_CONTROLS_MIGRATION,
    Controls,
    ControlsUnreadable,
    StoredControls,
    retention_cutoff,
)
from server.knowledge.domain.sources import (
    DEFAULT_BACKFILL_DAYS,
    MAX_BACKFILL_DAYS,
    MAX_SLACK_CHANNELS,
    SLACK_CHANNEL_ID_RE,
    SLACK_FOLLOW_MIGRATION,
    KnowledgeSource,
    channel_items,
    follow_item,
)
from server.knowledge.store import sources as store
from server.memory.app.provenance import writer_actor

if TYPE_CHECKING:
    from server.knowledge.app.source_controls import GovernanceView
    from server.knowledge.domain.source_rules import Rule

log = logging.getLogger("loom.knowledge.sources")

MEMBERS_NOT_NOTIFIED = (
    "members_notified: true is required: post the notice (detail.notice) in each channel, "
    "then try again with members_notified true"
)
OPTOUT_NAME = "optout_reaction: an emoji name, such as no_entry_sign"
OPTOUT_SCOPE = (
    "optout_reaction: the token lacks reactions:read; add the scope, reinstall the app and "
    "rotate the credential"
)
# Why a channel cannot be added, by its status: what a refusal says of it.
_REFUSED_WORDS = {
    "channel_private": "Loom reads public channels only",
    "channel_external": "Loom does not read channels shared with another organisation",
    "not_in_channel": "invite the app to the channel, then try again",
    "channel_not_found": "no such channel in this workspace",
    "archived": "an archived channel has nothing new to read",
}
# A channel's status in the words a check's summary uses.
_STATUS_WORDS = {
    "ok": "readable",
    "channel_private": "private",
    "channel_external": "shared with another organisation",
    "archived": "archived",
    "not_in_channel": "the app is not in it",
    "channel_not_found": "deleted in Slack",
}
_NAMED = 10  # not a setting: channels one message names
# The follow fields a followed channel's answer shows.
_FOLLOW_FIELDS = ("follow", "followed_since", "pending_since", "confirmed_at")
CONFIRM_ALONE = "confirm_channels goes alone: send the other changes in their own call"
NOTICE_CHANGED = "the source's notice changed; post the new notice, then confirm"
# The sources whose lost config was logged by this process, by source id: once each.
_CONFIG_LOST: TtlCache[str, bool] = TtlCache(math.inf, name="slack.config_lost", maxsize=10_000)


def require_add_fields(input: KnowledgeSourceAddInput, kind: str) -> int:
    """The `backfill_days` a slack add reads with (DEFAULT_BACKFILL_DAYS unless given);
    0 for another kind, which takes neither of the slack options."""
    if kind != "slack":
        if input.backfill_days is not None or input.members_notified:
            raise BadConfigError("backfill_days and members_notified: a slack source's options")
        return 0
    if input.credential_mode != "shared":
        raise BadConfigError(
            "a slack source reads with a shared credential: an internal app's bot token"
        )
    return DEFAULT_BACKFILL_DAYS if input.backfill_days is None else input.backfill_days


async def require_attested(
    input: KnowledgeSourceAddInput,
    kind: str,
    backfill_days: int,
    items: list[dict[str, Any]],
    *,
    retention_days: int = 0,
) -> None:
    """A slack add that writes a channel item needs `members_notified`: BAD_CONFIG
    `members_not_notified` with the notice to post, before any Slack request. A dry run
    passes: it answers the notice itself. A follow item reads nothing before each
    channel's notice is confirmed, so it asks none. Another kind takes no attestation."""
    if kind != "slack" or input.dry_run or input.members_notified or not channel_items(items):
        return
    notice = await notice_for(
        input.org,
        input.namespace,
        backfill_days=backfill_days,
        mining=input.mine_decisions,
        retention_days=retention_days,
    )
    raise BadConfigError(MEMBERS_NOT_NOTIFIED, reason="members_not_notified", notice=notice)


async def require_rule_scopes(credential: str, rules: Sequence[Rule]) -> None:
    """A participant rule by email needs users:read and users:read.email, one by name
    users:read: RULE_UNCHECKABLE naming the first scope the token lacks, so no saved rule
    counts every thread unchecked. One auth.test; none for rules by Slack id."""
    need = slack_domain.rule_scopes(rules)
    if not need:
        return
    auth = await _auth(credential)
    if missing := [s for s in need if s not in auth.scopes]:
        raise RuleUncheckableError(
            f"This source cannot check people by {_by(rules)}: its Slack app lacks the "
            f"{missing[0]} scope. Add the scope, reinstall the app, then rotate the credential.",
            missing_scope=missing[0],
        )


def _by(rules: Sequence[Rule]) -> str:
    keys = {k.partition(":")[0] for r in rules if r.kind == "participant" for k in r.match_keys}
    return "email address" if "email" in keys else "name"


async def _auth(credential: str) -> slack.SlackAuth:
    """The token's auth.test, a refusal answered as a probe's (CREDENTIAL_REFUSED,
    SOURCE_UNREACHABLE)."""
    with source_ops._store_refusals():
        try:
            return await slack.auth_test(slack.parse_credential(credential))
        except slack.VendorError as e:
            raise source_probes._slack_refusal(e) from None


async def _title(org: str, namespace: str) -> str | None:
    """The namespace's title as a notice names it; None when it could not be read."""
    # Imported here: server.identity.app.namespace imports server.knowledge.app.sources.
    from server.identity.app.namespace import namespace_title

    try:
        return await namespace_title(org, namespace)
    except Exception as e:  # noqa: BLE001 — an unread title answers no notice, never a guessed one
        log.warning("slack notice of %s: the namespace title was not read: %s", namespace, e)
        return None


def _notice(
    title: str | None,
    *,
    backfill_days: int,
    mining: bool,
    retention_days: int = 0,
    optout_reaction: str = "",
) -> str:
    if title is None:
        return ""
    return slack_domain.notice_text(
        backfill_days=backfill_days,
        namespace_title=title,
        retention_days=retention_days,
        optout_reaction=optout_reaction,
        mining=mining,
    )


async def notice_for(
    org: str,
    namespace: str,
    *,
    backfill_days: int,
    mining: bool,
    retention_days: int = 0,
    optout_reaction: str = "",
) -> str:
    """The notice the person adding channels posts in each, for a source of `namespace`
    with these options; '' when a read it needs failed, so a client offers no
    attestation of a notice it could not show."""
    return _notice(
        await _title(org, namespace),
        backfill_days=backfill_days,
        mining=mining,
        retention_days=retention_days,
        optout_reaction=optout_reaction,
    )


async def _controls(src: KnowledgeSource) -> Controls | None:
    """The source's controls a notice names; None when they cannot be read."""
    try:
        return await source_controls.controls_of(src)
    except ControlsUnreadable:
        return None


def _source_notice(
    title: str | None, controls: Controls | None, *, backfill_days: int, mining: bool
) -> str:
    """A stored source's notice, with its retention and reaction; '' without its controls."""
    if controls is None:
        return ""
    return _notice(
        title,
        backfill_days=backfill_days,
        mining=mining,
        retention_days=controls.retention_days,
        optout_reaction=controls.optout_reaction,
    )


async def follow_notice(src: KnowledgeSource, controls: Controls | None, backfill_days: int) -> str:
    """The notice a followed channel's confirmation names: the source's, with its
    retention, reaction, window and mining; '' when the namespace title or the controls
    were not read. `confirm_channels` stores its hash per channel, and a sync turn starts
    reading a waiting or rejoined channel only while it matches, so reading starts under
    the notice its members were shown."""
    return _source_notice(
        await _title(src.org, src.namespace),
        controls,
        backfill_days=backfill_days,
        mining=domain.mines(src),
    )


def notice_sha256(notice: str) -> str:
    """The SHA-256 of a notice as a followed channel's confirmation stores it; '' for a
    notice not built, which no confirmation names."""
    return sha256_text(notice) if notice else ""


async def follow_notice_sha256(src: KnowledgeSource, detail: dict[str, Any]) -> str:
    """The SHA-256 of the notice a confirmation of `src`'s followed channels names now, as
    `confirm_channels` hashes it, `detail` being its sync state's (`config_of` reads the
    window there); '' when the notice was not built."""
    backfill: int = config_of(src, detail)["backfill_days"]
    return notice_sha256(await follow_notice(src, await _controls(src), backfill))


async def _attested_title(org: str, namespace: str, attested: bool) -> str | None:
    """The namespace title a notice names. A write the caller attests is refused, before
    it writes, when the title was not read: its audit row records which notice the
    members were shown, and an empty one names none."""
    title = await _title(org, namespace)
    if title is None and attested:
        raise BackendUnavailableError(
            "the namespace title was not read, so the notice to channel members could not be "
            "built and nothing was written; retry"
        )
    return title


def _label(channel: str, name: str) -> str:
    return f"#{name}" if name else channel


def _status(found: source_probes.Probe, channel: str) -> str:
    # The probe answers every channel it was given; one it did not is not found.
    return found.statuses.get(channel, "channel_not_found")


def require_channels_readable(found: source_probes.Probe, ids: Iterable[str]) -> None:
    """SOURCE_UNREACHABLE naming each of the channels `ids` that is not readable, with
    the first one's status as `reason`, every one in `channels` and the app's bot name,
    so a client can say whom to invite."""
    failing = [(i, found.names.get(i, ""), s) for i in ids if (s := _status(found, i)) != "ok"]
    if not failing:
        return
    words = "; ".join(
        f"{_label(i, name)}: {s}, {_REFUSED_WORDS.get(s, s)}" for i, name, s in failing[:_NAMED]
    )
    more = f"; and {len(failing) - _NAMED} more" if len(failing) > _NAMED else ""
    raise ValidationError(
        f"the source could not be listed: {words}{more}",
        code="SOURCE_UNREACHABLE",
        reason=failing[0][2],
        channels=[{"id": i, "name": name, "reason": s} for i, name, s in failing],
        bot_name=found.bot_name,
    )


async def probe_for_add(
    items: list[dict[str, Any]], backfill_days: int, credential: str
) -> tuple[KnowledgeSourceProbe, dict[str, Any], source_probes.Probe]:
    """Probe the token and every channel item of a new source, refusing a channel that is
    not readable; the probe's answer, the config the source stores and the probe. A
    follow-only source's probe checks the token and reads its workspace."""
    channels = channel_items(items)
    with source_ops._store_refusals():
        found = await source_probes.probe("slack", {}, credential, items=channels)
    require_channels_readable(found, [i["id"] for i in channels])
    config = {"backfill_days": backfill_days, "team_id": found.found_config["team_id"]}
    return source_ops._probe_answer(found, len(channels), len(channels)), config, found


async def add_answer(
    input: KnowledgeSourceAddInput,
    src: KnowledgeSource,
    probe: KnowledgeSourceProbe,
    initial: dict[str, Any],
    backfill_days: int,
    *,
    retention_days: int = 0,
) -> dict[str, Any]:
    """What an add answers of a slack source beside every kind's fields: its channels
    (a dry run's as probed), `backfill_days` and the notice, with the retention the add
    sets; {} for another kind."""
    if src.kind != "slack":
        return {}
    # A real add with a channel carries the attestation: `require_attested` refused one
    # without it.
    title = await _attested_title(
        input.org, input.namespace, input.members_notified and not input.dry_run
    )
    notice = _notice(
        title,
        backfill_days=backfill_days,
        mining=input.mine_decisions,
        retention_days=retention_days,
    )
    # An add writes no followed channel's entry, so no notice starts one's reading.
    channels = (
        probe.channels
        if input.dry_run
        else channels_answer(
            src, initial, backfill_days=backfill_days, retention_days=retention_days, notice=""
        )
    )
    return {"channels": channels, "backfill_days": backfill_days, "notice": notice}


def stamp(items: list[dict[str, Any]], now: datetime) -> list[dict[str, Any]]:
    """Items as stored: each channel read from `now`, ISO UTC to the second, and the
    follow item as sent. A caller's `read_from` is never kept."""
    at = slack_domain.iso_second(now)
    return [
        {"type": "channel", "id": i["id"], "read_from": at} if i["type"] == "channel" else i
        for i in items
    ]


def initial_state(
    items: list[dict[str, Any]], found: source_probes.Probe, config: dict[str, Any]
) -> dict[str, Any]:
    """The sync-state keys an add writes for its stamped `items`: an entry per channel
    item with the name the probe read, and the copy of the config. The follow item's
    channels get theirs at the first sync turn."""
    entries = _entries(channel_items(items), found)
    return {"slack_channels": entries, "slack_config": config_copy(config)}


def config_copy(config: dict[str, Any]) -> dict[str, Any]:
    """The copy of a source's config its sync state keeps (`slack_config`), which an older
    build's rewrite of the row does not touch."""
    return {"team_id": str(config.get("team_id") or ""), "backfill_days": config["backfill_days"]}


def _entries(items: list[dict[str, Any]], found: source_probes.Probe) -> dict[str, Any]:
    return {
        i["id"]: slack_domain.stored_entry(
            slack_domain.channel_entry(read_from=i["read_from"], name=found.names.get(i["id"], ""))
        )
        for i in items
    }


def _read_again(
    items: list[dict[str, Any]], found: source_probes.Probe, prior: dict[str, Any]
) -> dict[str, Any]:
    """The entries of channels read again: started over from their new `read_from`, as
    the next turn would start them, keeping when each was last seen stopped."""
    out = {}
    for i in items:
        prev = prior.get(i["id"])
        entry = slack_domain.channel_entry(prev if isinstance(prev, dict) else None)
        started = slack_domain.channel_entry(
            read_from=i["read_from"],
            name=found.names.get(i["id"], "") or entry["name"],
            stopped_at=entry["stopped_at"],
        )
        out[i["id"]] = slack_domain.stored_entry(started)
    return out


def _backfill(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= MAX_BACKFILL_DAYS:
        return value
    return None


def config_of(src: KnowledgeSource, detail: dict[str, Any]) -> dict[str, Any]:
    """A slack source's `backfill_days` and, when known, `team_id`: the row's values,
    else the copy in its sync state (`slack_config`), which an older build's rewrite of
    the row does not touch. A `backfill_days` neither holds is 0, never the default: the
    members were told of a window Loom no longer knows, so nothing before each
    channel's `read_from` is read."""
    copy = detail.get("slack_config")
    places = [src.config, copy if isinstance(copy, dict) else {}]
    backfill = next(
        (b for p in places if (b := _backfill(p.get("backfill_days"))) is not None), None
    )
    team = next((t for p in places if isinstance(t := p.get("team_id"), str) and t), "")
    if backfill is None:
        backfill = 0
        if src.source_id not in _CONFIG_LOST:
            _CONFIG_LOST.put(src.source_id, True)
            log.warning(
                "slack source %s/%s: backfill_days unknown (row and sync-state copy lost); "
                "reading from each channel's read_from",
                src.namespace,
                src.name,
            )
    config: dict[str, Any] = {"backfill_days": backfill}
    if team:
        config["team_id"] = team
    return config


def channels_answer(
    src: KnowledgeSource,
    detail: dict[str, Any],
    *,
    backfill_days: int,
    retention_days: int,
    notice: str,
    every_follow: bool = True,
) -> list[KnowledgeSourceChannel]:
    """The source's channel items in item order, each with its read floor, and the name,
    status and last completed walk of its sync entry while that entry is the item's (the
    same `read_from`), else its name and `ok`; then the follow item's channels by state
    and name, a waiting one whose confirmation of the current `notice` ('' when it was not
    built) starts its reading shown `reading` from it, and one its patterns no longer
    match left out (`slack_follow.waits`). Without `every_follow`, only the followed
    channels read: the others are counted in `follow`."""
    entries = _stored_entries(detail)
    cutoff = retention_cutoff(retention_days, utc_now())
    answer = []
    for item in channel_items(src.items):
        read_from = str(item.get("read_from") or "")
        entry, current = _entry_of(entries, item)
        answer.append(
            _channel(item["id"], entry, read_from, backfill_days, cutoff, current=current)
        )
    held = follow_item(src.items)
    if held is None:
        return answer
    follow = slack_follow.FollowItem.of(held)
    confirmed = slack_follow.confirmations(detail.get("follow_confirmed"))
    digest = notice_sha256(notice)
    followed = []
    for cid, raw in entries.items():
        entry = slack_domain.channel_entry(raw if isinstance(raw, dict) else None)
        if entry["follow"] not in slack_domain.FOLLOW_STATES:
            continue
        if entry["follow"] == "pending_notice":
            if not slack_follow.still_matches(entry, follow):
                continue  # a resolution that lists it drops it, nothing of it read
            if conf := slack_follow.starting(entry, confirmed.get(cid), digest):
                entry |= {"follow": "reading", "read_from": conf.at, "confirmed_at": conf.at}
        if not every_follow and entry["follow"] != "reading":
            continue
        read_from = entry["read_from"] if entry["follow"] == "reading" else ""
        followed.append(
            _channel(cid, entry, read_from, backfill_days, cutoff, current=True, followed=True)
        )
    order = {state: n for n, state in enumerate(slack_domain.FOLLOW_STATES)}
    return answer + sorted(followed, key=lambda c: (order[c.follow], c.name, c.id))


def _channel(
    cid: str,
    entry: dict[str, str],
    read_from: str,
    backfill_days: int,
    cutoff: datetime | None,
    *,
    current: bool,
    followed: bool = False,
) -> KnowledgeSourceChannel:
    """One channel as an answer shows it, from its entry; `current`: the entry is the
    item's, so its status and walk show; `followed`: the follow item's, so its follow
    state shows."""
    floor = slack_domain.channel_floor(read_from, backfill_days, cutoff) if read_from else None
    seen = slack_domain.parse_ts(entry["oldest_seen"]) if current else None
    beyond = entry["beyond_api_window"] if current else ""
    return KnowledgeSourceChannel(
        id=cid,
        name=entry["name"],
        status=_shown_status(entry, current),
        read_from=read_from,
        read_floor=floor.isoformat() if floor is not None else "",
        oldest_seen=slack_domain.utc_day(seen).isoformat() if seen is not None else "",
        beyond_api_window=int(beyond) if beyond.isdecimal() else 0,
        **{k: entry[k] if followed else "" for k in _FOLLOW_FIELDS},
    )


def _stored_entries(detail: dict[str, Any]) -> dict[str, Any]:
    stored = detail.get("slack_channels")
    return stored if isinstance(stored, dict) else {}


def _entry_of(entries: dict[str, Any], item: dict[str, Any]) -> tuple[dict[str, str], bool]:
    """A channel item's sync entry, defaults filled, and whether it is the item's (made for
    the same `read_from`): another one shows only its name."""
    raw = entries.get(str(item.get("id") or ""))
    entry = slack_domain.channel_entry(raw if isinstance(raw, dict) else None)
    return entry, entry["read_from"] == str(item.get("read_from") or "")


def _shown_status(entry: dict[str, str], current: bool) -> str:
    """The status a channel shows: its entry's while that entry is the item's, else `ok`."""
    status = entry["status"] if current else "ok"
    return status if status in slack_domain.CHANNEL_STATUSES else "ok"


def check_summary(found: source_probes.Probe) -> str:
    """A check's line: how many channels are readable, and why the first others are
    not, in words."""
    n = len(found.statuses)
    unread = [(i, s) for i, s in found.statuses.items() if s != "ok"]
    channels = "1 channel" if n == 1 else f"{n} channels"
    if not unread:
        return f"{channels}, all readable"
    named = "; ".join(
        f"#{found.names.get(i) or i}: {_STATUS_WORDS.get(s, s)}" for i, s in unread[:_NAMED]
    )
    more = f"; and {len(unread) - _NAMED} more" if len(unread) > _NAMED else ""
    return f"{channels}, {n - len(unread)} readable; {named}{more}"


async def listed(
    src: KnowledgeSource,
    state: dict[str, str] | None,
    titles: dict[str, str | None],
    view: GovernanceView | None,
    *,
    whole: bool = False,
) -> dict[str, Any]:
    """`channels`, `backfill_days`, `read_floor_days`, `notice` and `follow` of a slack
    source as list and inspect answer them to a caller shown its items; {} for another
    kind. `titles` keeps the namespace titles one answer read, so a page reads each once;
    `view` is the source's governance as the answer read it (its retention and
    reaction): the notice is '' without it or when its controls did not decode, and the
    read floor is the window alone. `whole` (inspect): `channels` holds every followed
    channel and `follow` names the ones past the follow limit; else (list, whose page
    holds many sources) only the followed channels read, and the rest are counted."""
    if src.kind != "slack":
        return {}
    detail = domain.json_object((state or {}).get("detail", ""))
    backfill = config_of(src, detail)["backfill_days"]
    if src.namespace not in titles:
        titles[src.namespace] = await _title(src.org, src.namespace)
    notice, retention = "", 0
    if view is not None and not view.controls_unreadable:
        retention = view.retention_days
        notice = _notice(
            titles[src.namespace],
            backfill_days=backfill,
            mining=domain.mines(src),
            retention_days=retention,
            optout_reaction=view.optout_reaction,
        )
    channels = channels_answer(
        src,
        detail,
        backfill_days=backfill,
        retention_days=retention,
        notice=notice,
        every_follow=whole,
    )
    return {
        "channels": channels,
        "backfill_days": backfill,
        "read_floor_days": slack_domain.read_floor_days(backfill, retention),
        "notice": notice,
        "follow": follow_answer(src, detail, notice=notice, skipped_names=whole),
    }


def follow_answer(
    src: KnowledgeSource, detail: dict[str, Any], *, notice: str, skipped_names: bool
) -> KnowledgeSourceFollow | None:
    """A slack source's follow item and its last resolution as its sync state holds them,
    the channels waiting for their notice counted as `channels_answer` shows them
    (`slack_follow.waits`): one a confirmation of the current `notice` ('' when it was not
    built) started is read, and one the patterns no longer match waits for nothing. None
    without a follow item."""
    item = follow_item(src.items)
    if item is None:
        return None
    entries = {cid: e for cid, e in _stored_entries(detail).items() if isinstance(e, dict)}
    confirmed = slack_follow.confirmations(detail.get("follow_confirmed"))
    follow = slack_follow.FollowItem.of(item)
    waiting, oldest = slack_follow.pending_summary(
        entries, confirmed, follow, notice_sha256(notice)
    )
    skipped = detail.get("follow_skipped")
    names = [str(n) for n in skipped] if skipped_names and isinstance(skipped, list) else []
    overlap = sorted(
        str(e.get("name") or cid) for cid, e in entries.items() if e.get("follow") == "overlap"
    )
    return KnowledgeSourceFollow(
        include=item.get("include") or [],
        exclude=item.get("exclude") or [],
        resolved_at=str(detail.get("follow_resolved_at") or ""),
        read=str(detail.get("follow_read") or ""),
        pending=waiting,
        oldest_pending_since=oldest.get("since", ""),
        skipped_count=_count(detail.get("follow_skipped_count")),
        skipped=names,
        overlap=overlap,
    )


def _count(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 0


class _Change(NamedTuple):
    """An update's change of a slack source, checked and its new and read-again channels
    probed before the lease."""

    new: list[dict[str, Any]]
    # The held channels to read again from now.
    again: list[str]
    # Whether it names a channel to add, held or not, or to read again: without the
    # attestation it is the update's check, which writes nothing.
    adds: bool
    removed: list[dict[str, Any]]
    kept: list[dict[str, Any]]
    # The follow item after the update, and whether the update adds, replaces or removes it.
    follow: dict[str, Any] | None
    follow_changed: bool
    # The followed channels read, entries by id in name order, while the update keeps the
    # follow item: a wider window reads further back in them too.
    followed: dict[str, dict[str, str]]
    repo: str | None
    config: dict[str, Any]
    found: source_probes.Probe | None
    probe: KnowledgeSourceProbe
    # The kind options the update sets, parsed; the write lays them over the stored ones.
    options: dict[str, Any]
    # The source's sync-state detail as the change read it.
    detail: dict[str, Any]
    # The source's controls, read once for the floors a wider window moves and the notice
    # a check answers; None when unreadable, and left unread when the update neither
    # widens the window nor may answer the notice.
    controls: Controls | None
    # The backfill window before the update, and whether the new one moves a channel's
    # read floor down: the write then asks for a full pass.
    held_backfill: int
    deepens: bool

    @property
    def backfill(self) -> int:
        """The backfill window after the update."""
        days: int = self.config["backfill_days"]
        return days

    @property
    def backfill_changed(self) -> bool:
        return self.backfill != self.held_backfill

    @property
    def widens(self) -> bool:
        """Whether it sets a wider window. The notice names the window, so without the
        attestation the update is a check, even while a shorter retention bounds every
        channel's reading."""
        return self.backfill > self.held_backfill


async def _change(
    src: KnowledgeSource,
    input: KnowledgeSourceUpdateInput,
    added: list[dict[str, Any]],
    removed_all: list[dict[str, Any]],
    options: dict[str, Any],
) -> _Change:
    """What `input` changes of `src`, `added` and `removed_all` its items to add and
    remove and `options` its kind options, parsed: refused before any probe when it cannot
    be made, and every added channel probed and found readable."""
    if input.include is not None:
        raise BadConfigError("include: not an option of a slack source")
    if input.expected_notice_sha256:
        raise BadConfigError("expected_notice_sha256 goes with confirm_channels")
    removed = channel_items(removed_all)
    held = {i["id"]: i for i in channel_items(src.items)}
    gone = {i["id"] for i in removed}
    both = [i["id"] for i in channel_items(added) if i["id"] in gone]
    if both:
        raise BadConfigError(f"a channel both added and removed: {both[0]}")
    absent = [i["id"] for i in removed if i["id"] not in held]
    if absent:
        raise BadConfigError(f"not a channel of the source: {absent[0]}")
    follow, follow_changed = _follow_change(src, added, removed_all)
    again = domain.channel_ids(input.read_again)
    if unknown := [i for i in again if i not in held]:
        raise BadConfigError(f"read_again: {unknown[0]} is not a channel of this source")
    if both := [i for i in again if i in gone]:
        raise BadConfigError(f"read_again: {both[0]} is also removed by this call")
    # A held channel sent again changes nothing.
    new = [i for i in channel_items(added) if i["id"] not in held]
    switches = (
        input.mine_decisions,
        input.repo,
        input.optout_reaction,
        input.kind_options,
        input.backfill_days,
    )
    if not (new or removed or again or follow_changed) and all(v is None for v in switches):
        raise BadConfigError(
            "name a channel to add, remove or read again, the follow item, optout_reaction, "
            "mine_decisions, repo, backfill_days or a kind option"
        )
    await source_ops._require_source_namespace(src.org, src.namespace)
    await source_ops._require_no_erasure(src.org, src.namespace)
    repo = await source_ops._source_repo(src.org, input.repo) if input.repo is not None else None
    kept = [i for i in held.values() if i["id"] not in gone]
    if not kept and not new and follow is None:
        raise BadConfigError(
            "that removes every channel and the follow item; knowledge.source.remove ends a source"
        )
    if len(kept) + len(new) + (follow is not None) > MAX_SLACK_CHANNELS:
        raise BadConfigError(
            f"at most {MAX_SLACK_CHANNELS} items, channels and the follow item together, for a "
            "slack source"
        )
    detail = domain.json_object((await source_ops._read_state(src)).get("detail", ""))
    config = config_of(src, detail)
    held_days: int = config["backfill_days"]
    days = held_days if input.backfill_days is None else input.backfill_days
    # Each channel keeps its read_from: a new window moves its floor by the difference.
    config["backfill_days"] = days
    checks = input.members_notified is not True and bool(channel_items(added) or again)
    controls = await _controls(src) if days > held_days or checks else None
    followed = _followed_read(detail) if follow is not None else {}
    change = _Change(
        new=new,
        again=again,
        adds=bool(channel_items(added)),
        removed=[held[i["id"]] for i in removed] + _follow_removed(src, follow, follow_changed),
        kept=kept,
        follow=follow,
        follow_changed=follow_changed,
        followed=followed,
        repo=repo,
        config=config,
        found=None,
        probe=KnowledgeSourceProbe(),
        options=options,
        detail=detail,
        controls=controls,
        held_backfill=held_days,
        deepens=_deepens([*kept, *followed.values()], held_days, days, controls),
    )
    if not new and not again:
        return change
    probed = new + [{"type": "channel", "id": i} for i in again]
    credential = source_ops._stored_credential(src)
    with source_ops._store_refusals():
        found = await source_probes.probe("slack", config, credential, items=probed)
    require_channels_readable(found, [i["id"] for i in probed])
    probe = source_ops._probe_answer(found, len(probed), len(probed))
    return change._replace(adds=True, found=found, probe=probe)


def _follow_change(
    src: KnowledgeSource, added: list[dict[str, Any]], removed: list[dict[str, Any]]
) -> tuple[dict[str, Any] | None, bool]:
    """The follow item after an update and whether the update changes it: one in
    `added` replaces the held one (its patterns change), one in `removed`, whatever its
    patterns, removes it. Neither needs a probe or the attestation: nothing of a newly
    matched channel is read before its notice is confirmed."""
    held, sent, dropped = follow_item(src.items), follow_item(added), follow_item(removed)
    if sent is not None and dropped is not None:
        raise BadConfigError("the follow item both added and removed")
    if dropped is not None:
        if held is None:
            raise BadConfigError("the source holds no follow item")
        return None, True
    if sent is not None:
        return sent, sent != held
    return held, False


def _follow_removed(
    src: KnowledgeSource, follow: dict[str, Any] | None, changed: bool
) -> list[dict[str, Any]]:
    """The follow item an update removes, as the source held it."""
    held = follow_item(src.items)
    return [held] if held is not None and changed and follow is None else []


def _followed_read(detail: dict[str, Any]) -> dict[str, dict[str, str]]:
    """The follow item's channels read, their entries (defaults filled) by id, in name
    order."""
    read = {}
    for cid, raw in _stored_entries(detail).items():
        entry = slack_domain.channel_entry(raw if isinstance(raw, dict) else None)
        if entry["follow"] == "reading":
            read[cid] = entry
    return dict(sorted(read.items(), key=lambda kv: (kv[1]["name"], kv[0])))


def _deepens(items: list[dict[str, Any]], held: int, days: int, controls: Controls | None) -> bool:
    """Whether a window of `days` moves the read floor (`channel_floor`) of one of `items`
    (channel items and followed channels' entries) below where `held` put it: a wider one
    does, unless the retention's cut-off holds each floor under both windows. Unreadable
    controls count as no retention."""
    if days <= held:
        return False
    cutoff = controls.cutoff(utc_now()) if controls is not None else None
    floor = slack_domain.channel_floor
    starts = (str(i.get("read_from") or "") for i in items)
    return any(floor(start, days, cutoff) != floor(start, held, cutoff) for start in starts)


async def _require_attested_update(
    src: KnowledgeSource, input: KnowledgeSourceUpdateInput, change: _Change
) -> None:
    """An update naming channels to add or read again, or widening the backfill window,
    needs `members_notified` true: without it, BAD_CONFIG `members_not_notified` with the
    notice to post (with the new window) and the channels to post it in: each such channel
    as probed, and with a wider window every kept channel item and followed channel being
    read. One whose channels are all held is refused alike, so the check never writes the
    removals or switches sent with it."""
    if not (change.adds or change.widens) or input.members_notified is True:
        return
    mining = domain.mines(src) if input.mine_decisions is None else input.mine_decisions
    notice = _source_notice(
        await _title(src.org, src.namespace),
        change.controls,
        backfill_days=change.backfill,
        mining=mining,
    )
    channels = [{"id": c.id, "name": c.name, "status": c.status} for c in change.probe.channels]
    if change.widens:
        # A wider window reads further back in every channel read: its members are told too.
        named = {c["id"] for c in channels}
        entries = _stored_entries(change.detail)
        shown = [(item["id"], *_entry_of(entries, item)) for item in change.kept]
        # A followed channel's entry is always its own.
        shown += [(cid, entry, True) for cid, entry in change.followed.items()]
        reading = []
        for cid, entry, current in shown:
            if cid not in named and _shown_status(entry, current) == "ok":
                reading.append({"id": cid, "name": entry["name"], "status": "ok"})
        channels = reading + channels
    raise BadConfigError(
        MEMBERS_NOT_NOTIFIED, reason="members_not_notified", notice=notice, channels=channels
    )


def optout_asked(input: KnowledgeSourceUpdateInput) -> str | None:
    """The opt-out reaction an update sets, as stored ('' clears it); None when it sends
    none. BAD_CONFIG for a name that is not an emoji's."""
    if input.optout_reaction is None:
        return None
    name = slack_domain.optout_name(input.optout_reaction)
    if name and not slack_domain.valid_optout(name):
        raise BadConfigError(OPTOUT_NAME, reason="optout_reaction")
    return name


async def _optout_change(
    src: KnowledgeSource, input: KnowledgeSourceUpdateInput, name: str
) -> bool:
    """Whether the update writes `name`, refused before the lease: unreadable controls;
    a new non-empty name without `confirm` = the source's name (CONFIRM_REQUIRED, with the
    source's document count: Loom cannot count the threads that carry the reaction before
    it reads Slack); a token without reactions:read. Clearing needs neither."""
    stored = (await _stored_controls(src)).controls
    if name == stored.optout_reaction:
        return False
    if not name:
        return True
    if domain.normalize_name(input.confirm) != domain.normalize_name(src.name):
        documents = await store.count_documents(src.org, *domain.home(src))
        raise ValidationError(
            _optout_confirm_message(name, documents), code="CONFIRM_REQUIRED", documents=documents
        )
    auth = await _auth(source_ops._stored_credential(src))
    if "reactions:read" not in auth.scopes:
        raise BadConfigError(OPTOUT_SCOPE, reason="scope_missing", scope="reactions:read")
    return True


def _optout_confirm_message(name: str, documents: int) -> str:
    return (
        f"Setting an opt-out reaction removes from Loom every stored thread whose first "
        f"message carries :{name}:, and every unthreaded message that carries it, the next "
        f"time Loom reads its channel (within a day). This source holds {documents:,} "
        "documents. Loom cannot count the ones that carry the reaction before it reads "
        "Slack. Send confirm with the source name to set it."
    )


async def _stored_controls(src: KnowledgeSource) -> StoredControls:
    """The source's stored controls; unreadable ones refuse the reaction, retryable."""
    try:
        return await source_controls.stored_controls(src)
    except ControlsUnreadable:
        raise PreconditionFailedError(
            "Loom couldn't read this source's controls: save its retention again with "
            "knowledge.source.set_retention, then set its opt-out reaction.",
            reason=RETENTION_UNREADABLE,
        ) from None


async def _write_optout(fresh: KnowledgeSource, stored: StoredControls, name: str) -> None:
    """Write the reaction into the source's controls as `stored` (read under the sources
    lease the caller holds) has them, its retention and scope carried forward."""
    if stored.controls.optout_reaction != name:
        await source_controls.write_controls(
            fresh,
            dataclasses.replace(stored.controls, optout_reaction=name),
            actor=writer_actor(),
            raw_scope=stored.raw_scope,
        )


async def _write(
    src: KnowledgeSource,
    input: KnowledgeSourceUpdateInput,
    change: _Change,
    items: list[dict[str, Any]],
    stamped: list[dict[str, Any]],
    optout: str | None,
) -> tuple[KnowledgeSource, dict[str, Any]]:
    """Store the change under the sources lease; the source as updated and its sync
    state's detail. Added channels start with their entries and a sync request; a
    channel read again keeps its entry, which its new `read_from` makes the next turn
    start over (keeping when it was last seen stopped). A new opt-out reaction (`optout`,
    None when unchanged) asks for a turn too, so stored threads that carry it leave, and
    so does a changed follow item, so its channels are resolved; a removed one clears its
    state, and the next turn retires its channels' copies. A new backfill window writes
    its config copy, and asks for a full pass when it moves a channel's read floor down."""
    async with source_ops.sources_lease(src.org, src.namespace):
        # The probe ran outside the lease: what it checked holds only for the source as
        # it was read, so a source another change moved meanwhile is retried.
        with sequential_reads():
            fresh = await source_ops._source_or_404(src.org, src.namespace, src.name)
            await source_ops._require_source_namespace(src.org, src.namespace)
            await source_ops._require_no_erasure(src.org, src.namespace)
        if fresh.source_id != src.source_id:
            raise SourceReplacedError(
                f"source {src.name!r} was removed and added again while its new items were "
                "probed; update the current source"
            )
        if source_ops._moved(fresh, src):
            raise OverloadedError("the source changed during the probe; retry", retry_after_s=1)
        # Read before any write, so controls turned unreadable refuse with nothing written.
        controls = await _stored_controls(fresh) if optout is not None else None
        # The config is written back whole: a row an older build rewrote lost it.
        updated = dataclasses.replace(fresh, items=items, config={**fresh.config, **change.config})
        if input.mine_decisions is not None:
            updated = dataclasses.replace(updated, mine_decisions=input.mine_decisions)
        if change.repo is not None:
            updated = dataclasses.replace(updated, repo=change.repo)
        if change.options:
            # Set on the options as they are now, as a switch is.
            options = {**fresh.kind_options, **change.options}
            updated = dataclasses.replace(updated, kind_options=options)
        columns = ("items", "config", "mine_decisions", "repo", "kind_options")
        if any(getattr(updated, c) != getattr(fresh, c) for c in columns):
            # A slack source's credential never moves column: every other one is carried.
            await store.insert_source(updated)
        if optout is not None and controls is not None:
            await _write_optout(fresh, controls, optout)
        state = await source_ops._read_state(updated)
        detail = domain.json_object(state.get("detail", ""))
        keys: dict[str, Any] = {}
        if change.found is not None:
            stored = detail.get("slack_channels")
            prior = stored if isinstance(stored, dict) else {}
            again = [i for i in channel_items(items) if i["id"] in change.again]
            keys["slack_channels"] = {
                **prior,
                **_entries(stamped, change.found),
                **_read_again(again, change.found, prior),
            }
            detail["slack_channels"] = keys["slack_channels"]
        if change.backfill_changed:
            keys["slack_config"] = config_copy(updated.config)
        if change.follow_changed and change.follow is None:
            keys |= slack_follow.cleared_state()
        asked = change.found is not None or bool(optout) or change.deepens or change.follow_changed
        if asked:
            # A full pass when a floor moved down: each channel's walk lists down to it. A
            # request that waits is never narrowed (`_request_over`).
            keys |= source_ops._request_over(detail, full=change.deepens) or {}
        if keys:
            await source_ops._update_state(updated, state, keys)
        if asked:
            await source_ops.start_soon(updated, state)
    return updated, detail


async def _confirm(
    src: KnowledgeSource, input: KnowledgeSourceUpdateInput
) -> KnowledgeSourceUpdateOutput:
    """Start reading follow channels waiting for their notice, after a person posted the
    source's notice in each: `confirm_channels`, with `members_notified` true and nothing
    else in the call. Each confirmation is stored with the hash of the notice it was given
    for (`follow_confirmed`, which no sync turn writes), and the next turn reads each
    channel from it. Refused with nothing written when the notice cannot be built or
    changed since the one the person posted (`expected_notice_sha256`), without the
    attestation (with the notice to post), and when a channel no longer waits: another
    admin confirmed it, a pattern no longer matches it or the app left it."""
    await source_gates.require_fleet(SLACK_FOLLOW_MIGRATION)
    changes = (input.add_items, input.add_links, input.remove_items, input.remove_links)
    switches = (input.mine_decisions, input.repo, input.include, input.backfill_days)
    if any(changes) or input.read_again or input.optout_reaction is not None:
        raise BadConfigError(CONFIRM_ALONE)
    if input.kind_options is not None or any(v is not None for v in switches):
        raise BadConfigError(CONFIRM_ALONE)
    ids = domain.channel_ids(input.confirm_channels)
    if bad := next((i for i in ids if not SLACK_CHANNEL_ID_RE.fullmatch(i)), None):
        raise BadConfigError(
            f"confirm_channels: {domain.shown(bad)} is not a channel id of this source"
        )
    detail = domain.json_object((await source_ops._read_state(src)).get("detail", ""))
    backfill: int = config_of(src, detail)["backfill_days"]
    controls = await _controls(src)
    notice = await follow_notice(src, controls, backfill)
    if not notice:
        raise PreconditionFailedError(
            "Loom couldn't build this source's notice; retry", reason="notice_unread"
        )
    digest = notice_sha256(notice)
    expected = input.expected_notice_sha256.strip().lower()
    if expected and expected != digest:
        raise BadConfigError(NOTICE_CHANGED, reason="notice_changed", notice=notice)
    if input.members_notified is not True:
        entries = _stored_entries(detail)
        channels = [
            {
                "id": i,
                "name": str((entries.get(i) or {}).get("name") or ""),
                "status": "pending_notice",
            }
            for i in ids
        ]
        raise BadConfigError(
            MEMBERS_NOT_NOTIFIED, reason="members_not_notified", notice=notice, channels=channels
        )
    async with source_ops.sources_lease(src.org, src.namespace):
        with sequential_reads():
            fresh = await source_ops._source_or_404(src.org, src.namespace, src.name)
            await source_ops._require_source_namespace(src.org, src.namespace)
            await source_ops._require_no_erasure(src.org, src.namespace)
        if fresh.source_id != src.source_id:
            raise SourceReplacedError(
                f"source {src.name!r} was removed and added again; confirm the current "
                "source's channels"
            )
        state = await source_ops._read_state(fresh)
        detail = domain.json_object(state.get("detail", ""))
        item = follow_item(fresh.items)
        # A removed follow item's entries wait for nothing, though no turn dropped them yet.
        entries = _stored_entries(detail) if item is not None else {}
        follow = slack_follow.FollowItem.of(item or {})
        confirmed = slack_follow.confirmations(detail.get("follow_confirmed"))
        _require_waiting(ids, entries, confirmed, follow, digest)
        now = slack_domain.iso_second(utc_now())
        kept = {
            cid: {"at": c.at, "notice_sha256": c.notice_sha256}
            for cid, c in confirmed.items()
            if cid in entries
        }
        kept |= {cid: {"at": now, "notice_sha256": digest} for cid in ids}
        waiting, oldest = slack_follow.pending_summary(
            entries, slack_follow.confirmations(kept), follow, digest
        )
        keys = {
            "follow_confirmed": kept,
            "follow_pending_count": waiting,
            "follow_pending_oldest": oldest,
            **(source_ops._request_over(detail, full=False) or {}),
        }
        await source_ops._update_state(fresh, state, keys)
        await source_ops.start_soon(fresh, state)
    detail |= keys
    retention = controls.retention_days if controls is not None else 0
    return KnowledgeSourceUpdateOutput(
        name=fresh.name,
        items=fresh.items,
        include=[],
        config={},
        repo=fresh.repo,
        **source_ops.options_shown(fresh),
        confirmed=ids,
        channels=channels_answer(
            fresh, detail, backfill_days=backfill, retention_days=retention, notice=notice
        ),
        backfill_days=backfill,
        read_floor_days=slack_domain.read_floor_days(backfill, retention),
        notice=notice,
    )


def _require_waiting(
    ids: list[str],
    entries: dict[str, Any],
    confirmed: dict[str, slack_follow.Confirmation],
    follow: slack_follow.FollowItem,
    digest: str,
) -> None:
    """BAD_CONFIG `not_pending` naming every one of `ids` that no longer waits for its
    notice (`slack_follow.waits`), so a client confirms the others again without them.
    One confirmed for a notice that changed since (`digest` is the current one's hash)
    still waits; one the `follow` patterns no longer match does not."""
    stale = []
    for cid in ids:
        raw = entries.get(cid)
        entry = raw if isinstance(raw, dict) else {}
        if not slack_follow.waits(entry, confirmed.get(cid), follow, digest):
            stale.append(
                {
                    "id": cid,
                    "name": str(entry.get("name") or ""),
                    "follow": str(entry.get("follow") or ""),
                }
            )
    if stale:
        raise BadConfigError(
            f"confirm_channels: {len(stale)} of the channels are no longer waiting for their "
            f"notice ({stale[0]['id']}, ...); confirm the others again without them",
            reason="not_pending",
            channels=stale,
        )


async def update(
    src: KnowledgeSource, input: KnowledgeSourceUpdateInput
) -> KnowledgeSourceUpdateOutput:
    """Add, remove and read again a slack source's channels, set its follow item, its
    switches, its backfill window and its opt-out reaction, or confirm the notice of its
    waiting channels (`_confirm`). Every refusal runs and every added or read-again channel
    is found readable before the attestation is asked: without `members_notified` true,
    an update naming channels to add or read again, or widening the window, answers the
    notice and writes nothing."""
    if input.confirm_channels:
        return await _confirm(src, input)
    name = optout_asked(input)
    sent = source_ops.sent_options(input.kind_options)
    # Refused before the gate; only the sent keys, which the write lays over the stored ones.
    options = kinds.parse_kind_options("slack", sent, prior={})
    # The shapes the call writes: the items after it, the options it sends and the window.
    # A follow item it removes opens no gate.
    added = source_ops._items_of("slack", input.add_items, input.add_links, "add_")
    removed = source_ops._items_of("slack", input.remove_items, input.remove_links, "remove_")
    held = src.items if follow_item(removed) is None else channel_items(src.items)
    config = src.config
    if input.backfill_days is not None:
        config = {**config, "backfill_days": input.backfill_days}
    gate = source_gates.gate_of("slack", [*held, *added], sent, config)
    controls = SOURCE_CONTROLS_MIGRATION if name is not None else 0
    await source_gates.require_fleet(max(gate, controls))
    change = await _change(src, input, added, removed, options)
    await _require_attested_update(src, input, change)
    optout = name if name is not None and await _optout_change(src, input, name) else None
    title = await _attested_title(src.org, src.namespace, input.members_notified is True)
    now = utc_now()
    stamped = stamp(change.new, now)
    at = slack_domain.iso_second(now)
    items = [{**i, "read_from": at} if i["id"] in change.again else i for i in change.kept]
    items += stamped
    shown = [*stamped, change.follow] if change.follow_changed and change.follow else stamped
    if change.follow is not None:
        items.append(change.follow)
    updated, detail = await _write(src, input, change, items, stamped, optout)
    # The notice as it reads now, so a client can tell when the update changed it.
    in_force = await _controls(updated)
    backfill = change.backfill
    notice = _source_notice(title, in_force, backfill_days=backfill, mining=domain.mines(updated))
    retention = in_force.retention_days if in_force is not None else 0
    return KnowledgeSourceUpdateOutput(
        name=updated.name,
        items=updated.items,
        include=[],
        config={},
        added=shown,
        removed=change.removed,
        probe=change.probe,
        repo=updated.repo,
        **source_ops.options_shown(updated),
        channels=channels_answer(
            updated, detail, backfill_days=backfill, retention_days=retention, notice=notice
        ),
        backfill_days=backfill,
        read_floor_days=slack_domain.read_floor_days(backfill, retention),
        notice=notice,
        optout_reaction=optout,
    )


__all__ = [
    "CONFIRM_ALONE",
    "MEMBERS_NOT_NOTIFIED",
    "NOTICE_CHANGED",
    "OPTOUT_NAME",
    "OPTOUT_SCOPE",
    "add_answer",
    "channels_answer",
    "check_summary",
    "config_copy",
    "config_of",
    "follow_answer",
    "follow_notice",
    "follow_notice_sha256",
    "initial_state",
    "listed",
    "notice_for",
    "notice_sha256",
    "optout_asked",
    "probe_for_add",
    "require_add_fields",
    "require_attested",
    "require_channels_readable",
    "require_rule_scopes",
    "stamp",
    "update",
]
