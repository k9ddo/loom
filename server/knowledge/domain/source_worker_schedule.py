"""When a source assigned to a worker subject is due, whether its turn lists everything,
and what a turn's outcome leaves in the source's sync state. Pure: no I/O.

A worker beside an account host asks for work (`knowledge.source.worker.claim`) and closes
each turn itself (`knowledge.source.worker.commit`). The state row those two ops read and
write is the source's sync state (`server/knowledge/store/sources.py`: a
`knowledge_source:<name>` row on ClickHouse, a `loom.cursors` row in Postgres mode), under
the keys of `TurnState`; a request (`knowledge.source.sync_now`) sets `requested_at` beside
them. Every key `TurnState` reads is in the row's `detail`, so the claims' offers read no
map entry.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any

from server.core.datetimes import as_aware_utc
from server.knowledge.domain import source_worker_held as holds
from server.knowledge.domain.mcp_worker_source import copied_at
from server.knowledge.domain.sources import (
    CUT_ABSENCE_CHECK,
    CUT_RATE_LIMITED,
    CUT_READER_BOUND,
    UPSTREAM_DISABLED,
    disabled_record,
)

OK = "ok"
IMPORTING = "importing"
NEEDS_RECONNECT = "needs_reconnect"
BLOCKED = "blocked"
FAILED = "failed"
REVOKED = "revoked"
# A status only a person ends: by changing the assignment, or for the first two and an
# API the upstream's admin turned off by asking for a sync.
NEEDS_PERSON = frozenset({NEEDS_RECONNECT, BLOCKED, REVOKED, UPSTREAM_DISABLED})
# What a turn that ended without an error leaves.
HEALTHY = frozenset({OK, IMPORTING})

# What a turn's error code leaves: the status, and whether the code is its reason.
_ERRORS: dict[str, tuple[str, bool]] = {
    "reconnect_required": (NEEDS_RECONNECT, False),
    "tool_not_allowed": (BLOCKED, True),
    "server_off": (BLOCKED, True),
    "mapping_changed": (BLOCKED, True),
    "rate_limited": (FAILED, True),
    "upstream_unavailable": (FAILED, True),
    "timeout": (FAILED, True),
    "protocol": (FAILED, True),
    "internal": (FAILED, True),
    "access_revoked": (REVOKED, False),
    "upstream_disabled": (UPSTREAM_DISABLED, True),
}
ERROR_CODES = tuple(sorted(_ERRORS))
MAX_BACKOFF_SECONDS = 6 * 3600  # not a setting: the longest a failing source waits
MAX_CHECKPOINT_BYTES = 4096  # not a setting: the commit op's wire contract
SILENT_SECONDS = 86_400  # not a setting: a day, past which a healthy source counts as silent
# The digest of the field profile the source's reader last read through, as a commit
# names it: '' for a reader without one.
_FIELDS_DIGEST = "fields_digest"
# What a changed field profile leaves in the sync state, `{"from": <digest>, "at": <time>}`,
# until a full listing claimed after it completes with every document it listed sent
# again or held current and every copy it did not name judged (`ended`). `"unsent": true`
# on it says a turn of the listing under way, which may span turns, sent no put for a
# document that may hold a copy (`_UNSENT`).
_PROFILE_CHANGED = "profile_changed"
# The counts of a turn's documents it sent no put for that may hold a copy, which stays
# as it was made: `over_cap` stops only a put to an id with no copy, and `over_cap_moved`
# counts those of a document that moved whose copy stays, at the id listed or at the id
# it moved to.
_UNSENT = (
    "too_large",
    "failed",
    "over_cap_moved",
    "over_budget",
    "access_missing",
    "withheld_n1",
    "profile_refused",
)
# The counts a reader's field profile adds to a turn's, as the sync block names them.
_FIELD_COUNTS = {
    "redactions_domain": "domain",
    "redactions_mask": "mask",
    "redactions_drop": "drop",
}
EXPIRED_WEEK_SECONDS = 7 * 86_400  # not a setting: the week the source list counts expiries in


def _text(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _number(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def parsed_time(value: object) -> datetime | None:
    """A time a sync state stores, as ISO 8601 text, in aware UTC; None for an empty or
    unreadable value, or one that is no text."""
    if not isinstance(value, str) or not value:
        return None
    try:
        return as_aware_utc(datetime.fromisoformat(value))
    except ValueError:
        return None


@dataclass(frozen=True)
class TurnState:
    """The part of a stored sync state the turn ops read; a key of another type reads
    as unset."""

    requested_at: str = ""
    # Whether the waiting request asked for a full listing.
    request_full: bool = False
    # Whether the waiting request accepts a retirement the share guard held: the stored
    # `accept_absent` is that request's own stamp, so one left by a request that ended,
    # or was stamped again, accepts nothing.
    request_accept_absent: bool = False
    # Whether a full request was made while a turn that started with the waiting one
    # ran: that turn's end makes it the waiting request.
    full_again: bool = False
    # The worker's own cursor, at most MAX_CHECKPOINT_BYTES; returned by claim only.
    checkpoint: str = ""
    # The turn whose commit wrote last (the row version it ran on and the digest of its
    # claim), and that turn's highest `seq`.
    turn: str = ""
    turn_seq: int = 0
    # Whether that turn's last commit landed: its retry is answered without its lease.
    turn_done: bool = False
    turn_ended_at: str = ""
    # The registry row's version the last ended turn ran on.
    turn_version: int = 0
    turn_partial: bool = False
    # Whether the last ended turn's time cut the absence check of its complete listing:
    # the stored `absence_cut_at` is that turn's end stamp, so a stamp an earlier turn
    # left, which a build without the key did not clear, says nothing.
    turn_absence_cut: bool = False
    last_full_at: str = ""
    verified_at: str = ""
    # Whole seconds between the last two turns that ended without an error; 0 until the
    # first turn of the source's second pass.
    verified_gap_s: int = 0
    # When the source's copies were last queued for retirement because nobody had
    # verified it within the copy age bound.
    copies_expired_at: str = ""
    failures: int = 0
    not_before: str = ""
    status: str = ""
    reason: str = ""
    # The row version a status that needs a person was decided on.
    decided_version: int = 0
    counts: dict[str, int] = field(default_factory=dict)
    # Copies the commits of that turn retired; with revoked access, every copy the
    # source held when its retirement was queued.
    retired: int = 0
    # `absent` observations the commits of that turn carried, applied or held; 0 for a
    # count stored for another turn (`absent_turn`).
    absent_seen: int = 0
    # The absent total of the last turn that measured its share while its retirement is
    # held, 0 when it was applied; and the copies that share was measured against.
    absent_held: int = 0
    copies: int = 0


def turn_state(detail: dict[str, Any]) -> TurnState:
    counts = detail.get("counts")
    requested_at = _text(detail.get("requested_at"))
    turn = _text(detail.get("turn"))
    turn_ended_at = _text(detail.get("turn_ended_at"))
    return TurnState(
        requested_at=requested_at,
        request_full=detail.get("full") is True,
        request_accept_absent=bool(requested_at) and detail.get("accept_absent") == requested_at,
        full_again=detail.get("full_again") is True,
        checkpoint=_text(detail.get("checkpoint")),
        turn=turn,
        turn_seq=_number(detail.get("turn_seq")),
        turn_done=detail.get("turn_done") is True,
        turn_ended_at=turn_ended_at,
        turn_version=_number(detail.get("turn_version")),
        turn_partial=detail.get("turn_partial") is True,
        turn_absence_cut=bool(turn_ended_at) and detail.get("absence_cut_at") == turn_ended_at,
        last_full_at=_text(detail.get("last_full_at")),
        verified_at=_text(detail.get("verified_at")),
        verified_gap_s=_number(detail.get("verified_gap_s")),
        copies_expired_at=_text(detail.get("copies_expired_at")),
        failures=_number(detail.get("failures")),
        not_before=_text(detail.get("not_before")),
        status=_text(detail.get("status")),
        reason=_text(detail.get("reason")),
        decided_version=_number(detail.get("decided_version")),
        counts={k: _number(v) for k, v in counts.items()} if isinstance(counts, dict) else {},
        retired=_number(detail.get("retired")),
        absent_seen=_number(detail.get("absent_seen")) if detail.get("absent_turn") == turn else 0,
        absent_held=_number(detail.get("absent_held")),
        copies=_number(detail.get("copies")),
    )


def interval_seconds(
    *, selection: str, changed_since: bool, sync_interval: int, full_interval: int
) -> int:
    """Seconds between a source's turns: the sync interval for named documents and for a
    container asked only for what changed, the full interval for a container listed
    whole each time."""
    return sync_interval if selection == "selected" or changed_since else full_interval


def gap_seconds(state: TurnState, *, interval: int) -> int:
    """Seconds between the source's verified turns: the gap its last two left, and
    until the first turn of its second pass `interval`, what its schedule gives
    (`interval_seconds`)."""
    return state.verified_gap_s if state.verified_gap_s > 0 else interval


def needs_person(state: TurnState, version: int) -> bool:
    """Whether no turn starts until a person acts: the status was decided on this row
    version and nothing has asked since. A request ends the wait of `needs_reconnect`,
    `blocked` and `upstream_disabled`; only a new row version ends `revoked`."""
    if state.status not in NEEDS_PERSON or state.decided_version != version:
        return False
    return state.status == REVOKED or not state.requested_at


def due_at(state: TurnState, *, version: int, interval: int, now: datetime) -> datetime:
    """When the source's next turn may start, `now` or earlier when it is due: at once
    for a request, after a partial turn and for a registration changed since the last
    turn, else an interval after that turn ended; and never before `not_before` unless a
    request is set."""
    if state.requested_at:
        return now
    ended = parsed_time(state.turn_ended_at)
    at_once = state.turn_partial or ended is None or version != state.turn_version
    at = now if at_once or ended is None else ended + timedelta(seconds=interval)
    held = parsed_time(state.not_before)
    return at if held is None else max(at, held)


def due(state: TurnState, *, version: int, interval: int, now: datetime) -> bool:
    return due_at(state, version=version, interval=interval, now=now) <= now


def full(state: TurnState, *, version: int, full_interval: int, now: datetime) -> bool:
    """Whether the turn lists everything: the request asks for it, no full listing has
    completed within the full interval, or the registration changed since the last
    turn."""
    listed = parsed_time(state.last_full_at)
    return (
        (bool(state.requested_at) and state.request_full)
        or listed is None
        or now - listed >= timedelta(seconds=full_interval)
        or version != state.turn_version
    )


def verified_stamp(state: TurnState, *, created_at: datetime) -> datetime:
    """When the source's connection was last verified: when its worker last ended a turn
    without an error, or the source's creation when that never happened or its time does
    not parse. A paused source has the stamp any other has."""
    return parsed_time(state.verified_at) or created_at


def unverified_seconds(state: TurnState, *, created_at: datetime, now: datetime) -> float:
    """Seconds since the source's connection was last verified (`verified_stamp`). The
    worker's own statement, which bounds how long a silent worker's copies are served;
    it is no evidence of a reader's permission."""
    return (now - verified_stamp(state, created_at=created_at)).total_seconds()


def silent(
    state: TurnState, *, created_at: datetime, paused: bool, now: datetime, max_age: int
) -> bool:
    """Whether the source is silent: it is not paused, its last turn ended ok or
    importing, and nobody has verified it for more than SILENT_SECONDS and at most
    `max_age`, the copy age bound, so its copies are still stored."""
    if paused or state.status not in HEALTHY:
        return False
    return SILENT_SECONDS < unverified_seconds(state, created_at=created_at, now=now) <= max_age


def source_freshness(
    detail: dict[str, Any] | None, *, worker_copy_digest: str | None, now: datetime
) -> str:
    """Whether the source of a worker's copy is syncing, from the source's sync state
    `detail` (None when it has no row or was not read): `unchanged`, `not_syncing` or
    `unknown`. An MCP worker source's copy (`worker_copy_digest`, the resource digest
    its address names) is judged by its own copied stamp alone: the state keeps one
    per resource. An assigned source's copy is `not_syncing` when the source needs a
    person, its last turn failed or nobody verified it for more than SILENT_SECONDS,
    and `unchanged` only when a verified turn was read and the status is in HEALTHY.
    A state with no stamp, or a status this build does not know, is `unknown`."""
    if detail is None:
        return "unknown"
    if worker_copy_digest is not None:
        status, stamp = OK, parsed_time(copied_at(detail, worker_copy_digest))
    else:
        state = turn_state(detail)
        if state.status in NEEDS_PERSON or state.status == FAILED:
            return "not_syncing"
        status, stamp = state.status, parsed_time(state.verified_at)
    if stamp is None:
        return "unknown"
    if (now - stamp).total_seconds() > SILENT_SECONDS:
        return "not_syncing"
    return "unchanged" if status in HEALTHY else "unknown"


def expired_within(copies_expired_at: str, *, now: datetime) -> bool:
    """Whether a source's copies were retired for their age (`copies_expired_at`, as the
    state holds it) within the last EXPIRED_WEEK_SECONDS; False for an empty or unreadable time."""
    at = parsed_time(copies_expired_at)
    return at is not None and (now - at).total_seconds() <= EXPIRED_WEEK_SECONDS


def outcome(error: str, listing: str) -> tuple[str, str]:
    """(status, reason) a turn that ended with `error` leaves; KeyError for an error code
    the table does not hold."""
    if not error:
        return (OK if listing == "complete" else IMPORTING), ""
    status, named = _ERRORS[error]
    return status, error if named else ""


def backoff_seconds(interval: int, failures: int) -> int:
    """Seconds a source that failed `failures` turns in a row waits: the interval
    doubled for each, MAX_BACKOFF_SECONDS at most."""
    return int(min(interval * 2 ** min(failures, 32), MAX_BACKOFF_SECONDS))


def own_request(state: TurnState, claimed_at: datetime) -> bool:
    """Whether the waiting request is the one the turn claimed at `claimed_at` started
    with: it was set by then. A later one waits for the next turn."""
    asked = parsed_time(state.requested_at)
    return asked is not None and asked <= claimed_at


def accepts_absent(state: TurnState, claimed_at: datetime) -> bool:
    """Whether the turn claimed at `claimed_at` started with a request that accepts the
    retirement the share guard holds: an acceptance asked after the claim is the next
    turn's."""
    return state.request_accept_absent and own_request(state, claimed_at)


def claimed_full(
    state: TurnState, *, version: int, full_interval: int, claimed_at: datetime
) -> bool:
    """Whether the turn claimed at `claimed_at` on row version `version` was answered
    `full`: `full` on the state as that claim saw it, where a request set since is not
    its own."""
    claimed = (
        state
        if own_request(state, claimed_at)
        else replace(state, requested_at="", request_full=False)
    )
    return full(claimed, version=version, full_interval=full_interval, now=claimed_at)


def fields_read(
    detail: dict[str, Any], fields_digest: str | None, *, claimed_at: datetime
) -> dict[str, Any]:
    """The sync state `detail` once a commit of the turn claimed at `claimed_at` named
    the field profile its reader reads through: `fields_digest`, '' for a reader
    without one, or None from a turn that bound no reader or a worker that names none,
    which changes nothing. Another digest than the stored one marks the state
    (`_PROFILE_CHANGED`) at the claim, so the turn's own listing is the one the mark
    waits for, and starts it with no document unsent; a digest that stays the same, ''
    included, never marks it. A state that stores no digest reads as '' once a commit
    landed, since a worker without field profiles made its copies, and a source's first
    commit marks nothing. An earlier change still marked keeps its digest, the one the
    oldest copies may have been made under."""
    if fields_digest is None:
        return detail
    after = {**detail, _FIELDS_DIGEST: fields_digest}
    held = detail.get(_FIELDS_DIGEST)
    if isinstance(held, str):
        was = held
    elif _text(detail.get("turn")):
        was = ""
    else:
        return after
    if was != fields_digest:
        held = detail.get(_PROFILE_CHANGED)
        if isinstance(held, dict) and isinstance(held.get("from"), str):
            was = held["from"]
        after[_PROFILE_CHANGED] = {"from": was, "at": claimed_at.isoformat()}
    return after


def _mark_read_under(detail: dict[str, Any], claimed_at: datetime) -> dict[str, Any] | None:
    """The profile mark of `detail` when it was set by the time a turn was claimed at
    `claimed_at`, so that turn read under the changed profile; None otherwise."""
    mark = detail.get(_PROFILE_CHANGED)
    if not isinstance(mark, dict):
        return None
    marked = parsed_time(mark.get("at"))
    return mark if marked is not None and marked <= claimed_at else None


def profile_noted(
    detail: dict[str, Any], counts: dict[str, int], *, full: bool, claimed_at: datetime
) -> dict[str, Any]:
    """The sync state `detail` once a commit of the turn claimed at `claimed_at`, `full`
    when it lists everything, carried the turn's `counts` so far. A full turn read under
    a changed profile that sent no put for a document that may hold a copy notes it on
    the mark, so the listing it is part of does not clear the mark (`ended`)."""
    after = dict(detail)
    mark = _mark_read_under(detail, claimed_at)
    if full and mark is not None and any(counts.get(k) for k in _UNSENT):
        after[_PROFILE_CHANGED] = {**mark, "unsent": True}
    return after


def ended(
    detail: dict[str, Any],
    *,
    version: int,
    listing: str,
    error: str,
    interval: int,
    full_interval: int,
    claimed_at: datetime,
    now: datetime,
    absence_cut: bool = False,
    absence_checked: bool = False,
    absent_held: bool = False,
    disabled_action: str = "",
) -> dict[str, Any]:
    """The sync state a turn's last commit leaves, from the state `detail` it read; the
    turn was claimed at `claimed_at` on row version `version`, `absence_cut` says its
    time cut the absence check of its complete listing, `absence_checked` that every
    copy the listing did not name was judged, by an absence check that ran to its end or
    for a source whose listing names each document it holds, and `absent_held` that the
    share guard holds the retirement of the copies it found absent. A full listing that
    completes sweeps the record of the puts a required suite holds, and revoked access
    clears it (`source_worker_held`). One read under a changed field profile clears the
    mark when none of its turns noted a document unsent (`profile_noted`), every copy it
    did not name was judged and its absence check retired every copy it found absent,
    and otherwise clears the note, so the next listing is judged on its own. A turn that
    ended `upstream_disabled` records what an admin does (`disabled_action`) and when,
    under the code alone: no upstream text leaves the worker; any other ending clears it."""
    state = turn_state(detail)
    own = own_request(state, claimed_at)
    was_full = claimed_full(
        state, version=version, full_interval=full_interval, claimed_at=claimed_at
    )
    status, reason = outcome(error, listing)
    stamp = now.replace(microsecond=0).isoformat()
    complete = listing == "complete" and not error
    after = dict(detail)
    after.update(
        turn_ended_at=stamp,
        turn_version=version,
        turn_partial=listing == "partial" and not error,
        status=status,
        reason=reason,
        failures=state.failures + 1 if error else 0,
    )
    after.pop("not_before", None)
    after.pop("decided_version", None)
    after.pop("absence_cut_at", None)
    after.pop("disabled", None)
    if status == UPSTREAM_DISABLED:
        after["disabled"] = {"reason": UPSTREAM_DISABLED, "action": disabled_action, "at": stamp}
    if absence_cut:
        after["absence_cut_at"] = stamp
    if status in NEEDS_PERSON:
        after["decided_version"] = version
    if status == FAILED:
        wait = timedelta(seconds=backoff_seconds(interval, after["failures"]))
        after["not_before"] = (now + wait).replace(microsecond=0).isoformat()
    if not error:
        # The gap is kept only between two stamps: a first verified turn writes no key,
        # and a stamp ahead of `now` keeps 0.
        verified = parsed_time(state.verified_at)
        if verified is not None:
            gap = max(0, int((now.replace(microsecond=0) - verified).total_seconds()))
            # A turn that goes on with a partial listing is the same pass over the
            # source, due at once: it keeps the gap that pass began with when that is
            # the longer, and writes none when the pass is the source's first, so the
            # gap says how far apart the passes are.
            if not state.turn_partial:
                after["verified_gap_s"] = gap
            elif state.verified_gap_s:
                after["verified_gap_s"] = max(gap, state.verified_gap_s)
        after["verified_at"] = stamp
    if was_full:
        # A full listing that has not completed leaves none recorded, so every later
        # turn is full until one completes.
        after["last_full_at"] = stamp if complete else ""
        if complete:
            # The listing named every document: a held put it did not repeat is of a
            # document that left the source or whose text is the stored copy's again.
            after = holds.swept(after)
            mark = _mark_read_under(after, claimed_at)
            if mark is not None:
                # A listing that left a copy as it was made keeps the mark for the next:
                # a document it sent no put for, a copy it did not name and no absence
                # check judged, as after a listing resumed from a checkpoint or a check
                # cut short, or one its check found absent and the share guard holds.
                if mark.get("unsent") is True or not absence_checked or absent_held:
                    after[_PROFILE_CHANGED] = {k: v for k, v in mark.items() if k != "unsent"}
                else:
                    after.pop(_PROFILE_CHANGED)
    if status == REVOKED:
        # The source reads no document and every copy goes: nothing it listed is held.
        after = holds.cleared(after)
    # A turn that ended answers the request it started with, unless its listing goes on:
    # after an error the back-off, or the person the status names, decides the next turn.
    if own and (complete or error):
        after.pop("requested_at", None)
        after.pop("full", None)
        # An acceptance is the request's: it goes with it, for one turn only.
        after.pop("accept_absent", None)
        # A full request made while the turn ran waits from here on, stamped after the
        # claim as any request made during a turn is: the next turn starts with it, and
        # after an error it starts that turn as a request made then would.
        after.pop("full_again", None)
        if state.full_again:
            after.update(requested_at=now.isoformat(timespec="microseconds"), full=True)
    return after


def cut_reason_of(state: TurnState) -> str:
    """Which bound cut an assigned source's ended turn short; '' when it ran to its end.
    A partial listing is the worker's or its reader's own bound: the commit says only
    that the listing goes on."""
    if state.turn_partial:
        return CUT_READER_BOUND
    if state.turn_absence_cut:
        return CUT_ABSENCE_CHECK
    if state.status == FAILED and state.reason == "rate_limited":
        return CUT_RATE_LIMITED
    return ""


def shown(detail: dict[str, Any], *, version: int, interval: int, now: datetime) -> dict[str, Any]:
    """What every reader of the namespace sees of an assigned source's sync: the waiting
    request, the last turn's end, status and reason, which bound cut that turn short,
    when the source was last verified, the seconds between its verified turns
    (`gap_seconds`) and when its next turn is due ('' while a person must act), when its
    copies were last retired for their age, when a full listing last completed, the
    retirement the share guard holds with the copies it was measured against (both 0
    when none is held), the turn's counts and the copies it retired as the sync block
    names them, the counts its reader last reported, whether a changed profile is still
    to be rewritten, what the turn's field profile did (None for nothing), and with
    `upstream_disabled` what an admin of the upstream does."""
    state = turn_state(detail)
    counts = state.counts
    refused = {
        k: counts[k]
        for k in ("too_large", "failed", "over_cap", "over_budget", "profile_refused")
        if counts.get(k)
    }
    waiting = needs_person(state, version)
    return {
        "requested_at": state.requested_at,
        "last_synced_at": state.turn_ended_at,
        "status": state.status,
        "reason": state.reason,
        "cut_reason": cut_reason_of(state),
        "verified_at": state.verified_at,
        "verified_gap_seconds": gap_seconds(state, interval=interval),
        "copies_expired_at": state.copies_expired_at,
        "last_full_at": state.last_full_at,
        "absent_held": state.absent_held,
        "copies": state.copies if state.absent_held else 0,
        "next_due_at": ""
        if waiting
        else due_at(state, version=version, interval=interval, now=now)
        .replace(microsecond=0)
        .isoformat(),
        "documents_seen": counts.get("listed", 0),
        "changed": counts.get("uploaded", 0),
        "removed": state.retired,
        "unconverted": sum(refused.values()),
        "unconverted_reasons": refused,
        "reader_stats": reader_stats(detail),
        "profile_changed": isinstance(detail.get(_PROFILE_CHANGED), dict),
        "fields": _fields(counts),
        "disabled": disabled_record(detail) if state.status == UPSTREAM_DISABLED else None,
    }


def _fields(counts: dict[str, int]) -> dict[str, Any] | None:
    """What a turn's field profile did, as the sync block names it; None for nothing."""
    redactions = {form: counts[key] for key, form in _FIELD_COUNTS.items() if counts.get(key)}
    dropped, refused = counts.get("fields_dropped", 0), counts.get("profile_refused", 0)
    if not (dropped or redactions or refused):
        return None
    return {"dropped": dropped, "redactions": redactions, "refused": refused}


def reader_options(detail: dict[str, Any]) -> dict[str, Any] | None:
    """The reader profile's options as the source's worker last reported them; None
    before a turn reported them."""
    options = detail.get("reader_options")
    return options if isinstance(options, dict) else None


def reader_stats(detail: dict[str, Any]) -> dict[str, int]:
    """The counts the source's reader reported with the last turn that sent them; one
    that is no whole number of 0 or more is left out, never shown as 0."""
    counts = detail.get("reader_stats")
    if not isinstance(counts, dict):
        return {}
    return {
        name: count
        for name, count in counts.items()
        if isinstance(name, str) and type(count) is int and count >= 0
    }


__all__ = [
    "BLOCKED",
    "ERROR_CODES",
    "EXPIRED_WEEK_SECONDS",
    "FAILED",
    "HEALTHY",
    "IMPORTING",
    "MAX_BACKOFF_SECONDS",
    "MAX_CHECKPOINT_BYTES",
    "NEEDS_PERSON",
    "NEEDS_RECONNECT",
    "OK",
    "REVOKED",
    "SILENT_SECONDS",
    "TurnState",
    "accepts_absent",
    "backoff_seconds",
    "claimed_full",
    "cut_reason_of",
    "due",
    "due_at",
    "ended",
    "expired_within",
    "fields_read",
    "full",
    "gap_seconds",
    "interval_seconds",
    "needs_person",
    "outcome",
    "own_request",
    "parsed_time",
    "profile_noted",
    "reader_options",
    "reader_stats",
    "shown",
    "silent",
    "source_freshness",
    "turn_state",
    "unverified_seconds",
    "verified_stamp",
]
