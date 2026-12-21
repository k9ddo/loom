"""When a source assigned to a worker subject is due, when its turn lists everything, and
what a turn's outcome leaves in its sync state (`domain.source_worker_schedule`)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.knowledge.api.models_source_worker import KnowledgeSourceWorkerCounts
from server.knowledge.domain import source_worker_schedule as schedule

NOW = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)
INTERVAL = 900
FULL = 86_400
VERSION = 7


def _iso(at: datetime) -> str:
    return at.replace(microsecond=0).isoformat()


def _state(**detail: Any) -> schedule.TurnState:
    return schedule.turn_state(detail)


def _ended(detail: dict[str, Any], **changes: Any) -> dict[str, Any]:
    args: dict[str, Any] = {
        "version": VERSION,
        "listing": "complete",
        "error": "",
        "interval": INTERVAL,
        "full_interval": FULL,
        "claimed_at": NOW - timedelta(seconds=30),
        "now": NOW,
    }
    return schedule.ended(detail, **{**args, **changes})


def test_due_by_interval() -> None:
    """Fails when a source is claimed again before its interval has passed, or is not
    claimed once it has; a source that never ran is due at once."""
    assert schedule.due(_state(), version=VERSION, interval=INTERVAL, now=NOW)
    ended = _state(turn_ended_at=_iso(NOW - timedelta(seconds=INTERVAL - 1)), turn_version=VERSION)
    assert not schedule.due(ended, version=VERSION, interval=INTERVAL, now=NOW)
    assert schedule.due_at(ended, version=VERSION, interval=INTERVAL, now=NOW) == NOW + timedelta(
        seconds=1
    )
    assert schedule.due(ended, version=VERSION, interval=INTERVAL, now=NOW + timedelta(seconds=1))
    # A registration changed since the last turn does not wait for the interval.
    assert schedule.due(ended, version=VERSION + 1, interval=INTERVAL, now=NOW)
    # A listed container without `changed_since` waits the full interval.
    kinds = {"sync_interval": INTERVAL, "full_interval": FULL}
    assert schedule.interval_seconds(selection="selected", changed_since=False, **kinds) == INTERVAL
    assert schedule.interval_seconds(selection="listed", changed_since=True, **kinds) == INTERVAL
    assert schedule.interval_seconds(selection="listed", changed_since=False, **kinds) == FULL


def test_due_by_request() -> None:
    """Fails when a request waits for the interval or for a failure's back-off."""
    waiting = _state(
        turn_ended_at=_iso(NOW),
        turn_version=VERSION,
        not_before=_iso(NOW + timedelta(hours=1)),
        requested_at=_iso(NOW),
    )
    assert schedule.due(waiting, version=VERSION, interval=INTERVAL, now=NOW)
    held = _state(
        turn_ended_at=_iso(NOW - timedelta(days=1)),
        turn_version=VERSION,
        not_before=_iso(NOW + timedelta(hours=1)),
    )
    assert not schedule.due(held, version=VERSION, interval=INTERVAL, now=NOW)
    assert schedule.due_at(held, version=VERSION, interval=INTERVAL, now=NOW) == NOW + timedelta(
        hours=1
    )


def test_a_partial_turn_is_due_at_once() -> None:
    """Fails when a listing that stopped part-way waits an interval for its next turn."""
    partial = _state(turn_ended_at=_iso(NOW), turn_version=VERSION, turn_partial=True)
    assert schedule.due(partial, version=VERSION, interval=INTERVAL, now=NOW)
    after = _ended({}, listing="partial")
    assert (after["status"], after["turn_partial"]) == ("importing", True)
    assert schedule.due(schedule.turn_state(after), version=VERSION, interval=INTERVAL, now=NOW)


def test_full_turn_by_age_and_by_a_changed_registration() -> None:
    """Fails when a turn lists only changes although no full listing completed within
    the full interval, the registration changed, or a request asked for one; and when a
    full listing that did not complete is forgotten."""
    fresh = _state(last_full_at=_iso(NOW - timedelta(seconds=FULL - 1)), turn_version=VERSION)

    def full(state: schedule.TurnState, version: int = VERSION) -> bool:
        return schedule.full(state, version=version, full_interval=FULL, now=NOW)

    assert not full(fresh)
    assert full(_state(turn_version=VERSION))  # no full listing yet
    assert full(_state(last_full_at=_iso(NOW - timedelta(seconds=FULL)), turn_version=VERSION))
    assert full(fresh, version=VERSION + 1)
    asked = {"last_full_at": fresh.last_full_at, "turn_version": VERSION}
    assert full(_state(**asked, requested_at=_iso(NOW), full=True))
    assert not full(_state(**asked, requested_at=_iso(NOW), full=False))

    # A complete listing that was not full leaves the last full listing's time alone.
    kept = _ended({"last_full_at": fresh.last_full_at, "turn_version": VERSION})
    assert kept["last_full_at"] == fresh.last_full_at
    # A full one stamps it, and one that stopped part-way or failed leaves none, so the
    # next turn is full again although the registration's version is now recorded.
    changed = {"last_full_at": fresh.last_full_at, "turn_version": VERSION - 1}
    assert _ended(changed)["last_full_at"] == _iso(NOW)
    for unfinished in ({"listing": "partial"}, {"listing": "partial", "error": "timeout"}):
        after = _ended(changed, **unfinished)
        assert after["turn_version"] == VERSION and after["last_full_at"] == ""
        assert full(schedule.turn_state(after))


def test_the_first_full_listing_s_times_are_set_once() -> None:
    """Fails when a later full listing moves when the source's first one was claimed or
    when its first complete one ended, or a listing that lists only changes sets them."""
    first = NOW - timedelta(hours=2)
    cut = _ended({}, listing="partial", claimed_at=first, now=first + timedelta(minutes=5))
    assert cut["changes_from"] == _iso(first) and "first_full_at" not in cut
    done_at = NOW - timedelta(hours=1)
    done = _ended(cut, claimed_at=done_at - timedelta(minutes=5), now=done_at)
    assert (done["changes_from"], done["first_full_at"]) == (_iso(first), _iso(done_at))
    again = _ended({**done, "turn_version": VERSION - 1})  # a changed registration: full
    assert (again["last_full_at"], again["changes_from"]) == (_iso(NOW), _iso(first))
    assert again["first_full_at"] == _iso(done_at)
    changes_only = _ended({"last_full_at": _iso(NOW), "turn_version": VERSION})
    assert "changes_from" not in changes_only and "first_full_at" not in changes_only


_TABLE = [
    ("", "complete", "ok", ""),
    ("", "partial", "importing", ""),
    ("reconnect_required", "partial", "needs_reconnect", ""),
    ("tool_not_allowed", "partial", "blocked", "tool_not_allowed"),
    ("server_off", "partial", "blocked", "server_off"),
    ("mapping_changed", "partial", "blocked", "mapping_changed"),
    ("rate_limited", "partial", "failed", "rate_limited"),
    ("upstream_unavailable", "partial", "failed", "upstream_unavailable"),
    ("timeout", "partial", "failed", "timeout"),
    ("protocol", "partial", "failed", "protocol"),
    ("internal", "partial", "failed", "internal"),
    ("access_revoked", "partial", "revoked", ""),
]


@pytest.mark.parametrize(("error", "listing", "status", "reason"), _TABLE)
def test_each_error_code_has_its_status(error: str, listing: str, status: str, reason: str) -> None:
    """Fails when an error code leaves another status or reason than its row of the
    table, or a status that needs a person is not pinned to the row version."""
    after = _ended({}, listing=listing, error=error)
    assert (after["status"], after["reason"]) == (status, reason)
    assert after.get("decided_version") == (VERSION if status in schedule.NEEDS_PERSON else None)
    assert ("not_before" in after) == (status == "failed")
    assert after.get("verified_at", "") == ("" if error else _iso(NOW))
    assert after["failures"] == (1 if error else 0)


def test_the_table_holds_every_error_code_and_no_refusal_of_looms_own() -> None:
    """Fails when a code is added without its case above, or a cap or a budget, which
    Loom itself refuses, becomes a status that stops a source."""
    assert {row[0] for row in _TABLE if row[0]} == set(schedule.ERROR_CODES)
    assert not {"over_document_cap", "over_budget"} & set(schedule.ERROR_CODES)
    with pytest.raises(KeyError):
        schedule.outcome("over_budget", "partial")
    # They are counts of the turn, which never stop a source: its status stays `ok`.
    assert {"over_cap", "over_budget"} <= set(KnowledgeSourceWorkerCounts.model_fields)


def test_a_failed_turn_backs_off_to_six_hours_at_most() -> None:
    """Fails when a failing source is retried at the plain interval, or waits longer
    than six hours however often it failed."""
    detail: dict[str, Any] = {}
    waits = []
    for _ in range(8):
        detail = _ended(detail, listing="partial", error="upstream_unavailable")
        waits.append(datetime.fromisoformat(detail["not_before"]) - NOW)
    assert waits[:4] == [timedelta(seconds=INTERVAL * 2**n) for n in (1, 2, 3, 4)]
    assert waits[-1] == timedelta(hours=6) and max(waits) == timedelta(hours=6)
    assert schedule.backoff_seconds(INTERVAL, 10**6) == schedule.MAX_BACKOFF_SECONDS
    # A turn without an error ends the back-off.
    healed = _ended(detail)
    assert healed["failures"] == 0 and "not_before" not in healed


def test_a_status_that_needs_a_person_waits_for_the_row_or_a_request() -> None:
    """Fails when a blocked source is offered again by itself, when a request does not
    offer it, or when anything but a new row version offers a revoked one."""
    for status in ("needs_reconnect", "blocked"):
        state = _state(status=status, decided_version=VERSION)
        assert schedule.needs_person(state, VERSION)
        assert not schedule.needs_person(state, VERSION + 1)
        asked = _state(status=status, decided_version=VERSION, requested_at=_iso(NOW))
        assert not schedule.needs_person(asked, VERSION)
    revoked = _state(status="revoked", decided_version=VERSION, requested_at=_iso(NOW))
    assert schedule.needs_person(revoked, VERSION)
    assert not schedule.needs_person(revoked, VERSION + 1)
    assert not schedule.needs_person(_state(status="failed", decided_version=VERSION), VERSION)


def test_a_turn_answers_only_the_request_it_started_with() -> None:
    """Fails when a request made after the turn's claim is cleared by that turn, or a
    request the turn started with outlives its complete listing or its error."""
    claimed = NOW - timedelta(seconds=30)
    own = {"requested_at": (claimed - timedelta(seconds=1)).isoformat(), "full": True}
    later = {"requested_at": (claimed + timedelta(seconds=1)).isoformat(), "full": True}
    assert "requested_at" not in _ended(own) and "full" not in _ended(own)
    assert "requested_at" not in _ended(own, listing="partial", error="timeout")
    # Its listing goes on: the request stays for the next turn.
    assert _ended(own, listing="partial")["requested_at"] == own["requested_at"]
    for outcome in ({}, {"listing": "partial", "error": "timeout"}):
        assert _ended(later, **outcome)["requested_at"] == later["requested_at"]


def test_a_full_request_made_during_the_turn_waits_once_its_own_is_answered() -> None:
    """Fails when a full request kept beside the one the turn started with (`full_again`)
    is dropped at the turn's end, is stamped at or before the claim so the next turn
    would not start with it, replaces the turn's own request while its listing goes on,
    or outlives the turn as a key."""
    claimed = NOW - timedelta(seconds=30)
    own = {"requested_at": (claimed - timedelta(seconds=1)).isoformat(), "full": False}
    for outcome in ({}, {"listing": "partial", "error": "timeout"}):
        after = _ended({**own, "full_again": True}, **outcome)
        assert (after["requested_at"], after["full"]) == (
            NOW.isoformat(timespec="microseconds"),
            True,
        )
        assert "full_again" not in after
        assert not schedule.own_request(schedule.turn_state(after), claimed)
    # Its listing goes on: both stay for the turn that completes it.
    going_on = _ended({**own, "full_again": True}, listing="partial")
    assert (going_on["requested_at"], going_on["full_again"]) == (own["requested_at"], True)
    # A value that is not `true` is no request, and goes with the turn's own.
    assert not {"requested_at", "full", "full_again"} & set(_ended({**own, "full_again": "yes"}))


def test_a_count_of_absent_observations_is_read_for_its_own_turn_alone() -> None:
    """Fails when the `absent` observations counted for one turn are read as carried by
    another: a build without the share rule records a later turn's commit and leaves
    the count and the turn it is of."""
    counted = {"turn": "7.ws:abc", "absent_turn": "7.ws:abc", "absent_seen": 80}
    assert schedule.turn_state(counted).absent_seen == 80
    assert schedule.turn_state(counted | {"turn": "7.ws:def"}).absent_seen == 0


def test_the_sync_block_shows_the_turn_without_its_cursor() -> None:
    """Fails when a reader is shown the checkpoint or the turn's id, the counts, the
    copies the turn retired, the retirement it holds or the reader's own counts land
    under another name than the sync block's, or the copies a held count was measured
    against are shown when nothing is held."""
    detail = _ended(
        {
            "checkpoint": "cursor-1",
            "turn": "7.ws:abc",
            "counts": {"listed": 9, "uploaded": 4, "too_large": 1, "over_cap": 2, "failed": 0},
            "retired": 5,
            "absent_held": 6,
            "copies": 40,
            "reader_stats": {"markdown_fallback": 2, "redirects_followed": 1},
        },
        listing="partial",
        error="rate_limited",
    )
    shown = schedule.shown(detail, version=VERSION, interval=INTERVAL, now=NOW)
    assert shown == {
        "requested_at": "",
        "last_synced_at": _iso(NOW),
        "status": "failed",
        "reason": "rate_limited",
        "cut_reason": "rate_limited",
        "verified_at": "",
        "verified_gap_seconds": INTERVAL,
        "copies_expired_at": "",
        "last_full_at": "",
        "absent_held": 6,
        "copies": 40,
        "next_due_at": detail["not_before"],
        "documents_seen": 9,
        "changed": 4,
        "removed": 5,
        "unconverted": 3,
        "unconverted_reasons": {"too_large": 1, "over_cap": 2},
        "reader_stats": {"markdown_fallback": 2, "redirects_followed": 1},
        "profile_changed": False,
        "fields": None,
    }
    waiting = _ended({"copies": 40}, listing="partial", error="access_revoked")
    shown = schedule.shown(waiting, version=VERSION, interval=INTERVAL, now=NOW)
    assert (shown["next_due_at"], shown["removed"]) == ("", 0)
    assert (shown["absent_held"], shown["copies"]) == (0, 0)
    listed = _ended({}, listing="complete")
    shown = schedule.shown(listed, version=VERSION, interval=INTERVAL, now=NOW)
    assert shown["last_full_at"] == listed["last_full_at"] != ""
    # A state no reader reported counts in, or one whose counts do not read, shows none:
    # a count that does not read is left out, never shown as 0.
    assert shown["reader_stats"] == {}
    for stored in (
        "2",
        ["markdown_fallback"],
        {"markdown_fallback": "2"},
        {"markdown_fallback": True},
        {"markdown_fallback": -1},
    ):
        unread = schedule.shown(
            {"reader_stats": stored}, version=VERSION, interval=INTERVAL, now=NOW
        )
        assert unread["reader_stats"] == {}
    mixed = {"reader_stats": {"markdown_fallback": "2", "redirects_followed": 3}}
    shown = schedule.shown(mixed, version=VERSION, interval=INTERVAL, now=NOW)
    assert shown["reader_stats"] == {"redirects_followed": 3}


@pytest.mark.parametrize(
    ("listing", "error", "expected"),
    [
        ("partial", "", "reader_bound"),
        ("complete", "", ""),
        *[
            (listing, code, "rate_limited" if code == "rate_limited" else "")
            for code in schedule.ERROR_CODES
            for listing in ("complete", "partial")
        ],
    ],
)
def test_the_cut_reason_follows_the_ended_turn(listing: str, error: str, expected: str) -> None:
    """Fails when a listing that goes on shows no reader bound, a turn that failed for
    another cause than the rate limit shows a reason, or a partial listing that ended
    with an error keeps the reader bound: the error ended it, not the reader."""
    detail = _ended({}, listing=listing, error=error)
    shown = schedule.shown(detail, version=VERSION, interval=INTERVAL, now=NOW)
    assert shown["cut_reason"] == expected
    assert schedule.cut_reason_of(schedule.turn_state(detail)) == expected
    # The turn after it, complete and without an error, shows none.
    after = _ended(detail, now=NOW + timedelta(seconds=INTERVAL))
    assert schedule.shown(after, version=VERSION, interval=INTERVAL, now=NOW)["cut_reason"] == ""


def test_a_cut_absence_check_shows_until_another_turn_ends() -> None:
    """Fails when a turn whose time cut its absence check shows no reason, when the turn
    after it keeps the word, or when a stamp a later turn did not clear, as a build
    without the key leaves it, still shows the word after that turn ended."""

    def word(detail: dict[str, Any]) -> str:
        return str(
            schedule.shown(detail, version=VERSION, interval=INTERVAL, now=NOW)["cut_reason"]
        )

    cut = _ended({}, absence_cut=True)
    assert (word(cut), cut["absence_cut_at"]) == ("absence_check", cut["turn_ended_at"])
    later = NOW + timedelta(seconds=INTERVAL)
    after = _ended(cut, now=later)
    assert word(after) == "" and "absence_cut_at" not in after
    # A build that does not write the key ends the next turn: only the stamp moves.
    assert word({**cut, "turn_ended_at": _iso(later)}) == ""


DAY = schedule.SILENT_SECONDS
BOUND = 7 * DAY


@pytest.mark.parametrize(
    ("status", "paused", "ago", "expected"),
    [
        ("ok", False, DAY, False),  # exactly a day is not yet over it
        ("ok", False, DAY + 1, True),
        ("importing", False, DAY + 1, True),
        ("ok", False, BOUND, True),  # at the bound the copies are still served
        ("ok", False, BOUND + 1, False),  # past it they expire: the pass counts that
        ("ok", True, DAY + 1, False),
        ("importing", True, BOUND, False),
        ("failed", False, DAY + 1, False),
        ("needs_reconnect", False, DAY + 1, False),
        ("blocked", False, DAY + 1, False),
        ("revoked", False, DAY + 1, False),
        ("", False, DAY + 1, False),
        ("ok", False, 60, False),
    ],
)
def test_silent_is_one_predicate(status: str, paused: bool, ago: int, expected: bool) -> None:
    """Fails when a paused source, one whose last turn did not end ok or importing, one
    verified within a day or one past the copy age bound reads as silent, or a healthy
    source nobody verified for over a day does not; and when a source never verified is
    not judged by its creation time."""
    stamp = NOW - timedelta(seconds=ago)
    verified = _state(status=status, verified_at=_iso(stamp))
    args: dict[str, Any] = {"paused": paused, "now": NOW, "max_age": BOUND}
    assert schedule.silent(verified, created_at=NOW - timedelta(days=90), **args) is expected
    # Never verified: the creation time is the stamp, whatever else the state holds.
    never = _state(status=status)
    assert schedule.silent(never, created_at=stamp, **args) is expected


def test_expired_within_counts_a_week() -> None:
    """Fails when a source whose copies expired six days ago is not counted, one of
    eight days ago is, or an empty or unreadable time counts."""
    week = schedule.EXPIRED_WEEK_SECONDS
    assert week == 7 * 86_400
    assert schedule.expired_within(_iso(NOW - timedelta(days=6)), now=NOW)
    assert schedule.expired_within(_iso(NOW - timedelta(seconds=week)), now=NOW)
    assert not schedule.expired_within(_iso(NOW - timedelta(days=8)), now=NOW)
    assert not schedule.expired_within("", now=NOW)
    assert not schedule.expired_within("not a time", now=NOW)


def test_the_stamp_is_the_verified_time_or_the_creation() -> None:
    """Fails when a source's stamp is anything but its last turn with no error, or its
    creation when that never happened or its time does not parse; and when the copy age
    bound counts from another time than the stamp."""
    created = NOW - timedelta(days=90)
    verified = NOW - timedelta(hours=5)
    state = _state(verified_at=_iso(verified))
    assert schedule.verified_stamp(state, created_at=created) == verified
    assert schedule.unverified_seconds(state, created_at=created, now=NOW) == 5 * 3600
    for never in (_state(), _state(verified_at="not a time"), _state(turn_ended_at=_iso(NOW))):
        assert schedule.verified_stamp(never, created_at=created) == created
        assert schedule.unverified_seconds(never, created_at=created, now=NOW) == 90 * 86_400


def test_the_gap_is_kept_when_the_stamp_moves() -> None:
    """Fails when two verified turns 7,200 s apart leave no gap or a wrong one, when a
    first verified turn writes the key, or when a stamp ahead of the turn's end keeps a
    negative gap."""
    first = _ended({}, now=NOW - timedelta(seconds=7200))
    assert "verified_gap_s" not in first
    second = _ended(first)
    assert second["verified_gap_s"] == 7200 and second["verified_at"] == _iso(NOW)
    assert schedule.turn_state(second).verified_gap_s == 7200
    ahead = _ended({"verified_at": _iso(NOW + timedelta(hours=1))})
    assert ahead["verified_gap_s"] == 0
    # A stamp that does not parse is no stamp: the turn writes no gap.
    assert "verified_gap_s" not in _ended({"verified_at": "yesterday"})


def test_a_turn_with_an_error_keeps_the_old_gap() -> None:
    """Fails when a turn that ended with an error moves the verified stamp or the gap,
    or when a turn drops a key of the stored state this build does not know."""
    stamp = _iso(NOW - timedelta(hours=3))
    before = {"verified_at": stamp, "verified_gap_s": 7200, "later_build_key": {"kept": 1}}
    after = _ended(before, error="upstream_unavailable")
    assert (after["verified_at"], after["verified_gap_s"]) == (stamp, 7200)
    assert after["later_build_key"] == {"kept": 1}
    assert _ended(before)["later_build_key"] == {"kept": 1}


def test_the_gap_falls_back_to_the_schedule() -> None:
    """Fails when a source with no stored gap is not judged by its schedule's interval,
    or when a stored gap is not the one answered, by `gap_seconds` and in the sync block."""
    assert schedule.gap_seconds(_state(), interval=FULL) == FULL
    assert schedule.gap_seconds(_state(verified_gap_s=0), interval=INTERVAL) == INTERVAL
    assert schedule.gap_seconds(_state(verified_gap_s=7200), interval=INTERVAL) == 7200
    # A key of another type reads as unset.
    assert schedule.gap_seconds(_state(verified_gap_s="7200"), interval=INTERVAL) == INTERVAL
    at = {"version": VERSION, "now": NOW}
    assert schedule.shown({}, interval=FULL, **at)["verified_gap_seconds"] == FULL
    kept = schedule.shown({"verified_gap_s": 7200}, interval=FULL, **at)
    assert kept["verified_gap_seconds"] == 7200


def test_a_turn_that_goes_on_with_a_partial_listing_keeps_the_longer_gap() -> None:
    """Fails when the short turn that goes on with a partial listing replaces the gap the
    pass began with, so a source with one pass a week reads as verified every few
    minutes; or when the first turn of the next pass does not replace it."""
    week = 7 * 86_400
    first = _ended({}, now=NOW - timedelta(seconds=week))
    partial = _ended(first, listing="partial")
    assert partial["verified_gap_s"] == week and partial["turn_partial"] is True
    later = NOW + timedelta(minutes=5)
    rest = _ended(partial, now=later, claimed_at=later)
    assert rest["verified_gap_s"] == week and rest["turn_partial"] is False
    # A partial listing that goes on over two more turns keeps it too.
    still = _ended(partial, listing="partial", now=later, claimed_at=later)
    assert still["verified_gap_s"] == week
    # The next pass starts a day later: its own gap replaces the week.
    day = later + timedelta(days=1)
    assert _ended(rest, now=day, claimed_at=day)["verified_gap_s"] == 86_400


def test_a_first_pass_of_two_turns_keeps_no_gap() -> None:
    """Fails when the turn that goes on with a source's first, partial listing stores the
    minutes between the two as its gap, so the source is not judged by its schedule."""
    first = _ended({}, listing="partial", now=NOW - timedelta(minutes=5))
    rest = _ended(first)
    assert "verified_gap_s" not in rest
    at = {"version": VERSION, "now": NOW}
    assert schedule.shown(rest, interval=FULL, **at)["verified_gap_seconds"] == FULL


def test_a_complete_turn_answers_an_acceptance_and_waits_its_interval() -> None:
    """Fails when a complete turn keeps the request that accepts a held retirement, or
    leaves the source due before its interval: a kept request starts the next turn at
    once and full, so a source whose absence check never fits in one turn would run full
    turns back to back with no back-off. The commit op calls `ended` the same way for a
    turn whose absence check its time cut."""
    asked = (NOW - timedelta(minutes=1)).isoformat(timespec="microseconds")
    accepting = {"requested_at": asked, "full": True, "accept_absent": asked}
    after = _ended(accepting)
    assert not accepting.keys() & after.keys()
    state = schedule.turn_state(after)
    later = NOW + timedelta(seconds=INTERVAL)
    assert schedule.due_at(state, version=VERSION, interval=INTERVAL, now=NOW) == later
    assert not schedule.full(state, version=VERSION, full_interval=FULL, now=later)
    # The sentinel: a turn whose listing goes on keeps the request for the next turn.
    kept = _ended(accepting, listing="partial")
    assert {k: kept[k] for k in accepting} == accepting


def _held_record() -> dict[str, Any]:
    """A record of two held puts, the first marked by a put of a full turn, and a count
    a full turn made past the bound."""
    entry = {"source_uri": "source-doc:s:", "content_sha256": "c4" * 32, "suite": "handbook"}
    return {
        "checks_held": {
            "aa": {**entry, "listed": True},
            "bb": {**entry, "listed": False},
        },
        "checks_held_over": 5,
        "checks_held_over_pending": 2,
    }


def test_ended_sweeps_the_held_record_only_for_a_completed_full_listing() -> None:
    """Fails when a partial, a failed or a changes-only turn sweeps the record of held
    puts, which would drop a document the listing has not reached yet, or when a
    completed full listing keeps an entry none of its puts held."""
    record = _held_record()
    swept = _ended(record)  # no full listing recorded: the turn is full
    assert swept["last_full_at"] == _iso(NOW)
    assert swept["checks_held"] == {"aa": {**record["checks_held"]["aa"], "listed": False}}
    assert swept["checks_held_over"] == 2 and "checks_held_over_pending" not in swept
    for unfinished in ({"listing": "partial"}, {"error": "timeout"}, {"error": "rate_limited"}):
        kept = _ended(record, **unfinished)
        assert kept["last_full_at"] == ""
        assert {k: kept[k] for k in record} == record, unfinished
    # A turn that lists only what changed says nothing about the documents it did not name.
    listed = {**record, "last_full_at": _iso(NOW - timedelta(hours=1)), "turn_version": VERSION}
    assert {k: v for k, v in _ended(listed).items() if k in record} == record
    # A source with nothing held stores no key of the record.
    assert not {"checks_held", "checks_held_over", "checks_held_over_pending"} & _ended({}).keys()


def test_ended_clears_the_held_record_when_access_is_revoked() -> None:
    """Fails when a turn that ends `revoked` keeps the record: the source then reads no
    document and every copy goes, so nothing it listed is held any more."""
    record = _held_record()
    revoked = _ended({**record, "checkpoint": "cursor-2"}, error="access_revoked")
    assert revoked["status"] == schedule.REVOKED and revoked["checkpoint"] == "cursor-2"
    assert not record.keys() & revoked.keys()
    # A status a person ends by signing in again keeps what the source listed.
    waiting = _ended(record, error="reconnect_required")
    assert {k: waiting[k] for k in record} == record


def test_a_changed_profile_is_marked_until_a_full_listing_after_it_completes() -> None:
    """Fails when a changed profile is not marked, a second change before the rewrite
    replaces the digest the oldest copies were made under or keeps the earlier listing's
    note, or the mark goes with a turn that could not have rewritten every copy: one
    claimed before the change, one that lists only what changed, one cut short, one
    that failed, one whose listing left a copy it did not name unjudged, as a listing
    resumed from a checkpoint or one whose absence check the turn's time cut does, or
    one whose absence check left a copy as it was made because the share guard holds the
    retirement."""
    changed = NOW - timedelta(hours=2)
    first = schedule.fields_read({"fields_digest": "a" * 64}, "b" * 64, claimed_at=changed)
    assert first["profile_changed"] == {"from": "a" * 64, "at": changed.isoformat()}
    noted = {**first, "profile_changed": {**first["profile_changed"], "unsent": True}}
    again = NOW - timedelta(minutes=5)
    mark = schedule.fields_read(noted, "c" * 64, claimed_at=again)["profile_changed"]
    assert mark == {"from": "a" * 64, "at": again.isoformat()}
    marked = {"profile_changed": mark}
    shown = schedule.shown(marked, version=VERSION, interval=INTERVAL, now=NOW)
    assert shown["profile_changed"] is True

    # A full listing claimed after the mark, every copy it did not name judged.
    assert "profile_changed" not in _ended(marked, absence_checked=True)
    before = NOW - timedelta(minutes=10)
    checked = {"absence_checked": True}
    for kept in (
        _ended(marked),
        _ended(marked, claimed_at=before, **checked),
        _ended(marked, listing="partial", **checked),
        _ended(marked, error="timeout", **checked),
        _ended(marked, absence_cut=True),
        _ended(marked, absent_held=True, **checked),
        _ended(
            {**marked, "last_full_at": _iso(NOW - timedelta(hours=1)), "turn_version": VERSION},
            **checked,
        ),
    ):
        assert kept["profile_changed"] == mark
    unreadable = {"profile_changed": {"from": "a" * 64, "at": "not a time"}}
    assert _ended(unreadable, **checked)["profile_changed"] == unreadable["profile_changed"]


def test_only_another_field_profile_digest_marks_the_state() -> None:
    """Fails when a commit whose reader reads through the field profile the state holds,
    none included, marks it, so a profile digest that changed for any other reason would
    show copies to rewrite that no pass sends again; when a commit that names no digest
    changes the state; when a source's first commit marks it; or when another digest
    does not mark it at the turn's claim, from the stored digest, or from '' for a state
    a commit wrote without one."""
    claimed = NOW - timedelta(seconds=30)
    profiled = "c" * 64

    def read(detail: dict[str, Any], digest: str | None) -> dict[str, Any]:
        return schedule.fields_read(detail, digest, claimed_at=claimed)

    assert read({}, profiled) == {"fields_digest": profiled}
    assert read({}, "") == {"fields_digest": ""}
    plain = {"turn": "7.w1", "fields_digest": ""}
    assert read(plain, "") == plain
    assert read(plain, None) is plain
    assert read({"turn": "7.w1"}, "") == plain
    held = {"turn": "7.w1", "fields_digest": profiled}
    assert read(held, profiled) == held
    marked = {"fields_digest": profiled, "profile_changed": {"from": "", "at": claimed.isoformat()}}
    for before in ({"turn": "7.w1"}, plain):
        assert read(before, profiled) == {**before, **marked}
    removed = read(held, "")
    assert removed["profile_changed"] == {"from": profiled, "at": claimed.isoformat()}
    # A second change before the rewrite keeps the digest the oldest copies were made under.
    again = read(removed, "d" * 64)
    assert again["profile_changed"]["from"] == profiled
    assert again["fields_digest"] == "d" * 64


def test_a_full_listing_that_left_a_copy_unsent_keeps_the_mark() -> None:
    """Fails when the mark goes with a full listing any of whose turns sent no put for a
    document that may hold a copy, the earlier turn of a listing that spans two
    included, or when such a listing keeps the next one that sends every document from
    clearing it; or when a document with no copy (`over_cap`), a turn that lists only
    what changed or one claimed before the mark notes a document unsent."""
    mark = {"from": "a" * 64, "at": _iso(NOW - timedelta(minutes=5))}
    marked = {"profile_changed": mark}
    claimed = NOW - timedelta(seconds=30)

    def noted(
        detail: dict[str, Any], counts: dict[str, int], *, full: bool = True, at: datetime = claimed
    ) -> dict[str, Any]:
        return schedule.profile_noted(detail, counts, full=full, claimed_at=at)

    # The first turn refuses a record and stops at its bound; the next completes the
    # listing and refuses none.
    first = _ended(noted(marked, {"listed": 3, "profile_refused": 1}), listing="partial")
    assert first["profile_changed"] == {**mark, "unsent": True}
    resumed = NOW + timedelta(seconds=10)
    second = _ended(
        noted(first, {"listed": 2, "uploaded": 2}, at=resumed),
        claimed_at=resumed,
        now=resumed + timedelta(minutes=1),
        absence_checked=True,
    )
    assert second["profile_changed"] == mark
    # The next full listing, a full interval on, sends every document.
    due = resumed + timedelta(seconds=FULL + 120)
    third = _ended(
        noted(second, {"listed": 5, "unchanged": 5}, at=due),
        claimed_at=due,
        now=due + timedelta(minutes=1),
        absence_checked=True,
    )
    assert "profile_changed" not in third

    unsent = ("too_large", "failed", "over_cap_moved", "over_budget", "access_missing")
    for name in (*unsent, "withheld_n1"):
        assert noted(marked, {name: 1})["profile_changed"]["unsent"] is True, name
    for quiet in (
        noted(marked, {"over_cap": 2}),
        noted(marked, {"failed": 1}, full=False),
        noted(marked, {"failed": 1}, at=NOW - timedelta(minutes=10)),
    ):
        assert quiet == marked
    assert noted({}, {"failed": 1}) == {}
    assert noted(marked, {}) is not marked  # a copy the commit goes on to fill


def test_the_sync_block_shows_what_the_field_profile_did() -> None:
    """Fails when a turn's field profile counts are not shown as the sync block names
    them, a refused document is not an unconverted one, or a turn without a profile
    shows a fields block."""
    counts = {
        "listed": 3,
        "uploaded": 2,
        "fields_dropped": 7,
        "redactions_domain": 2,
        "redactions_mask": 0,
        "redactions_drop": 1,
        "profile_refused": 1,
    }
    detail = _ended({"counts": counts})
    shown = schedule.shown(detail, version=VERSION, interval=INTERVAL, now=NOW)
    assert shown["fields"] == {"dropped": 7, "redactions": {"domain": 2, "drop": 1}, "refused": 1}
    assert shown["unconverted_reasons"] == {"profile_refused": 1}
    assert shown["profile_changed"] is False
    plain = _ended({"counts": {"listed": 3, "uploaded": 3}})
    assert schedule.shown(plain, version=VERSION, interval=INTERVAL, now=NOW)["fields"] is None
