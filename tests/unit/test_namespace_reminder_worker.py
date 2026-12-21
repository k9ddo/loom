"""The reminder worker's pass over seeded namespaces: what holds it, which namespaces
it reads and in which order, when it posts and cancels, and where a cut pass resumes.
A pass takes its `now`; the tasks land in the in-memory tables of test_task_inbox
through the real post and cancel (test_task_reminder_post). The server runs the pass in
tests/integration/test_namespace_reminder.py."""

from __future__ import annotations

import json
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from server.core import lease_writes
from server.core.leases import LeaseBusy
from server.memory.app import reminders as app
from server.memory.app.stewardship import Attention
from server.memory.domain import reminders as rules
from server.memory.domain.stewardship import STATES
from server.memory.workers import namespace_reminder
from server.tasks.domain.reminders import REMINDER_KIND, REMINDER_MIGRATION
from server.workers import pass_context, registry
from tests.unit.clock_fake import ManualClock
from tests.unit.test_task_inbox import ORG, FakeRepo, _register, fake  # noqa: F401 — fixture
from tests.unit.test_task_reminder_post import Desk, desk  # noqa: F401 — fixture

ANA = "ana@example.com"
# A Wednesday; the ISO week runs from Monday the 9th to Sunday the 15th.
NOW = datetime(2026, 3, 11, 12, 0)
OVERDUE = Attention(by_state={"overdue": 2, "current": 1}, should_act={ANA: 2})
SETTLED = Attention(by_state={"current": 3})


@dataclass
class Field:
    """The deployment a pass reads: the namespaces that named an inbox, what each one's
    stewardship derives, how it may be read, and the gates."""

    desk: Desk
    namespaces: list[tuple[str, str, str]] = field(default_factory=list)
    attention: dict[str, Attention | Exception] = field(default_factory=dict)
    served: dict[str, str] = field(default_factory=dict)
    waiting: dict[str, int] = field(default_factory=dict)
    fleet: int = REMINDER_MIGRATION
    revocations_loaded: bool = True
    audit_fails: bool = False
    busy: set[str] = field(default_factory=set)
    # What a pass did, in order: `select`, `audit:<ns>`, `attention:<ns>`.
    log: list[str] = field(default_factory=list)
    leases: list[tuple[str, float]] = field(default_factory=list)
    clock: ManualClock = field(default_factory=ManualClock)
    # Seconds one namespace's derivation takes on the pass's clock.
    turn_seconds: float = 0.0

    async def add(self, namespace: str, derived: Attention | Exception = OVERDUE) -> None:
        inbox = f"{namespace}-reviews"
        await _register(self.desk.repo, inbox, namespace)
        self.namespaces.append((ORG, namespace, inbox))
        self.attention[namespace] = derived

    async def named_inboxes(self, after: tuple[str, str], limit: int) -> list[tuple[str, str, str]]:
        self.log.append("select")
        rows = sorted(n for n in self.namespaces if (n[0], n[1]) > after)
        return rows[:limit]

    async def derive(self, org: str, namespace: str, now: datetime) -> Attention:
        self.log.append(f"attention:{namespace}")
        self.clock.advance(self.turn_seconds)
        derived = self.attention[namespace]
        if isinstance(derived, Exception):
            raise derived
        return derived

    async def how_served(self, org: str, namespace: str) -> str:
        return self.served.get(namespace, "open")

    async def note_worker_access(self, worker: str, *, org: str, namespace: str) -> None:
        if self.audit_fails:
            raise RuntimeError("the audit row was not written")
        self.log.append(f"audit:{namespace}")
        assert worker == "namespace_reminder"

    @asynccontextmanager
    async def lease(self, name: str, *, ttl_s: float) -> AsyncIterator[None]:
        if name in self.busy:
            raise LeaseBusy(name)
        self.leases.append((name, ttl_s))
        yield

    async def run(self, now: datetime = NOW, cursor: str = "") -> tuple[dict[str, int], str]:
        """One pass as the supervisor runs it: its outcome and the cursor it left."""
        ctx = pass_context.begin(app.WORKER, resume_cursor=cursor)
        return await app.run(now), ctx.cursor

    def tasks(self, namespace: str = "") -> list[dict[str, Any]]:
        rows = sorted(self.desk.repo.tasks.values(), key=lambda t: t["version"])
        return [t for t in rows if not namespace or t["namespace"] == namespace]

    def reads(self) -> list[str]:
        return [entry for entry in self.log if entry != "select"]


@pytest.fixture
def land(desk: Desk, monkeypatch: pytest.MonkeyPatch) -> Field:  # noqa: F811
    held = Field(desk)

    async def fleet_at(_ch: object, migration: int) -> bool:
        return held.fleet >= migration

    async def waiting(org: str, namespace: str, now: datetime) -> dict[str, int]:
        return dict(held.waiting)

    monkeypatch.setattr(app, "fleet_at", fleet_at)
    monkeypatch.setattr(app, "get_client", lambda: object())
    monkeypatch.setattr(app.revocation, "loaded", lambda: held.revocations_loaded)
    monkeypatch.setattr(app.store, "named_inboxes", held.named_inboxes)
    monkeypatch.setattr(app.stewardship, "attention", held.derive)
    monkeypatch.setattr(app.curator_gates, "served", held.how_served)
    monkeypatch.setattr(app.restricted_access, "note_worker_access", held.note_worker_access)
    monkeypatch.setattr(app, "cluster_lease", held.lease)
    monkeypatch.setattr(app, "waiting", waiting)
    monkeypatch.setattr(app.time, "monotonic", held.clock.monotonic)
    monkeypatch.setattr(app.settings, "public_base_url", "https://loom.example.com")
    return held


def _outcome(**counts: int) -> dict[str, int]:
    zero = dict.fromkeys(("namespaces", "posted", "cancelled", "skipped", "busy", "failed"), 0)
    return {**zero, **counts}


def test_the_worker_is_built_with_the_curator_off(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the worker hangs off the curator's switch: naming the inbox is the
    opt-in, and a deployment with the curator off still reminds."""
    monkeypatch.setattr(registry.settings, "curator_enabled", False)
    names = registry.enabled_worker_names()
    assert "namespace_reminder" in names and "curator" not in names
    (row,) = [w for w in registry._WORKERS if w.name == "namespace_reminder"]
    assert (row.enabled, row.also_requires) == (None, None)
    spec = registry._spec_for(row)
    assert (spec.interval_seconds, spec.deadline_seconds()) == (3600, 900.0)
    assert spec.pass_callable is namespace_reminder.run_pass
    assert namespace_reminder.WORKER == app.WORKER == "namespace_reminder"
    # No namespace starts later than the budget, which leaves a turn inside the deadline.
    assert app.START_SECONDS == 600 < spec.deadline_seconds()


def test_a_week_starts_on_monday_in_utc() -> None:
    """Fails when the week is the calendar year's, starts on Sunday or is local."""
    assert rules.week_key(datetime(2026, 3, 8, 23, 59)) == "2026-W10"  # a Sunday
    assert rules.week_key(datetime(2026, 3, 9, 0, 0)) == "2026-W11"  # the Monday after
    # The first days of January belong to the last ISO week of the year before.
    assert rules.week_key(datetime(2027, 1, 1)) == "2026-W53"
    assert rules.week_key(datetime(2026, 1, 5)) == "2026-W02"
    aware = datetime.fromisoformat("2026-03-09T01:00:00+05:00")  # still Sunday in UTC
    assert rules.week_key(aware) == "2026-W10"
    assert rules.idempotency_key("team", "2026-W11") == "reminder:team:2026-W11"


def test_the_objective_uses_the_dashboards_words() -> None:
    """Fails when a state is worded otherwise in the task than on the tab, or a state
    has no word."""
    source = Path(__file__).resolve().parents[2] / "frontend/src/lib/stewardship.ts"
    block = source.read_text().split("export const STATE_LABEL", 1)[1].split("};", 1)[0]
    labels = dict(re.findall(r'^\s*(\w+): "([^"]+)",$', block, re.MULTILINE))
    assert set(labels) == set(STATES)
    assert rules.STATE_WORDS == {s: labels[s].lower() for s in STATES if s != "current"}
    assert rules.WAITING_STATES == tuple(s for s in STATES if s != "current")


async def test_one_task_a_week_names_the_steward(land: Field) -> None:
    """Fails when a second pass of the week posts again, when the next week posts
    nothing, or when the brief lacks the account that should act."""
    await land.add("team")
    assert await land.run() == (_outcome(namespaces=1, posted=1), '["", ""]')
    assert await land.run(NOW + timedelta(hours=1)) == (_outcome(namespaces=1), '["", ""]')
    (task,) = land.tasks()
    brief = json.loads(task["brief"])
    assert (task["kind"], task["status"], task["inbox"]) == (
        REMINDER_KIND,
        "blocked",
        "team-reviews",
    )
    assert task["idempotency_key"] == "reminder:team:2026-W11"
    assert (brief["accounts"], brief["responsible"]) == ([ANA], [{"account": ANA, "items": 2}])
    assert brief["objective"] == "Waiting in team: 2 overdue."
    assert brief["url"] == (
        "https://loom.example.com/admin/review_queue?namespace=team&tab=stewardship"
    )
    assert land.leases[0] == ("namespace_reminder:acme:team", 120)

    # The Monday after: the earlier reminder, which nobody took up, gives way to a new one.
    done, _ = await land.run(datetime(2026, 3, 16, 0, 5))
    assert done == _outcome(namespaces=1, posted=1, cancelled=1)
    earlier, newer = land.tasks()
    assert (earlier["status"], earlier["reason"]) == ("cancelled", "superseded")
    assert (newer["status"], newer["idempotency_key"]) == ("blocked", "reminder:team:2026-W12")


def _by_key(land: Field) -> dict[str, tuple[str, str]]:
    """The status and reason of each task, by its create key."""
    return {t["idempotency_key"]: (t["status"], t["reason"]) for t in land.tasks()}


async def test_an_earlier_reminder_open_beside_the_weeks_is_cancelled(
    land: Field, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an earlier reminder whose cancel found the task writer busy stays
    open once the week holds its task: two would be open for the rest of the week."""
    await land.add("team")
    await land.run(NOW - timedelta(days=7))
    fenced, asked = app.tasks.lease_writes.fenced, []

    @asynccontextmanager
    async def busy_once(name: str, **options: Any) -> AsyncIterator[Any]:
        asked.append(name)
        if len(asked) == 1:
            raise lease_writes.FenceUnavailableError("a previous leased write is still settling")
        async with fenced(name, **options) as mark:
            yield mark

    # The cancel finds the fence busy and the post, a moment later, finds it free: the
    # week's task is posted beside the earlier one.
    with monkeypatch.context() as patched:
        patched.setattr(app.tasks.lease_writes, "fenced", busy_once)
        assert (await land.run())[0] == _outcome(namespaces=1, posted=1)
    earlier, week = "reminder:team:2026-W10", "reminder:team:2026-W11"
    assert _by_key(land) == {earlier: ("blocked", ""), week: ("blocked", "")}

    # The next pass cancels the earlier one and leaves the week's task as it is.
    newer = dict(land.tasks()[-1])
    assert (await land.run())[0] == _outcome(namespaces=1, cancelled=1)
    assert _by_key(land) == {earlier: ("cancelled", "superseded"), week: ("blocked", "")}
    assert newer in land.tasks()
    # One open reminder: the pass after that writes nothing.
    events = len(land.desk.repo.events)
    assert (await land.run())[0] == _outcome(namespaces=1)
    assert len(land.desk.repo.events) == events


async def test_a_pass_of_an_earlier_week_leaves_the_newer_weeks_reminder(land: Field) -> None:
    """Fails when a pass whose clock is still in the week before cancels the reminder
    another copy of the worker posted for the new week: that week's key holds a
    cancelled task, so no later pass would post, and the namespace would get none."""
    await land.add("team")
    await land.run()
    # A second copy, started after Monday 00:00 UTC, takes the turn first.
    assert (await land.run(NOW + timedelta(days=7)))[0] == _outcome(
        namespaces=1, posted=1, cancelled=1
    )
    earlier, newer = "reminder:team:2026-W11", "reminder:team:2026-W12"
    events = len(land.desk.repo.events)
    assert (await land.run())[0] == _outcome(namespaces=1)
    assert _by_key(land) == {earlier: ("cancelled", "superseded"), newer: ("blocked", "")}
    assert len(land.desk.repo.events) == events
    # The keys of one namespace order as their weeks do, across the ISO year's end too.
    last, first = rules.week_key(datetime(2027, 1, 3)), rules.week_key(datetime(2027, 1, 4))
    assert (last, first) == ("2026-W53", "2027-W01")
    assert rules.idempotency_key("team", last) < rules.idempotency_key("team", first)


async def test_a_cancel_that_finds_the_writer_busy_is_made_by_a_later_pass(land: Field) -> None:
    """Fails when a pass that finds the task writer busy writes a row or counts a post
    or a cancel, or when the pass that finds it free does not cancel and post."""
    await land.add("team")
    await land.run(NOW - timedelta(days=7))
    land.desk.fence_free = False
    assert (await land.run())[0] == _outcome(namespaces=1, skipped=1)
    earlier, week = "reminder:team:2026-W10", "reminder:team:2026-W11"
    assert _by_key(land) == {earlier: ("blocked", "")}
    land.desk.fence_free = True
    assert (await land.run())[0] == _outcome(namespaces=1, posted=1, cancelled=1)
    assert _by_key(land) == {earlier: ("cancelled", "superseded"), week: ("blocked", "")}


async def test_nothing_waiting_posts_nothing(land: Field) -> None:
    """Fails when a namespace whose every item is current, or that has none, is sent a
    task."""
    await land.add("team", SETTLED)
    await land.add("empty", Attention())
    assert (await land.run())[0] == _outcome(namespaces=2)
    assert land.tasks() == [] and land.desk.repo.events == []


async def test_an_open_reminder_is_cancelled_when_nothing_waits(land: Field) -> None:
    """Fails when a reminder stays open after its reviews were made."""
    await land.add("team")
    await land.run()
    land.attention["team"] = SETTLED
    assert (await land.run())[0] == _outcome(namespaces=1, cancelled=1)
    (task,) = land.tasks()
    assert (task["status"], task["reason"]) == ("cancelled", "nothing waits")
    # The week holds its task: something waiting again posts no second one, and a
    # namespace with the week's task and none open is not read at all.
    land.attention["team"] = OVERDUE
    land.log.clear()
    assert (await land.run())[0] == _outcome(namespaces=1)
    assert len(land.tasks()) == 1 and land.reads() == []


async def test_a_reminder_of_this_week_is_not_rewritten(land: Field) -> None:
    """Fails when a later pass edits the posted brief: its counts are those of the
    moment it was posted."""
    await land.add("team")
    await land.run()
    before = dict(land.tasks()[0])
    land.attention["team"] = Attention(by_state={"overdue": 9}, should_act={ANA: 9})
    assert (await land.run())[0] == _outcome(namespaces=1)
    assert land.tasks() == [before] and len(land.desk.repo.events) == 1


async def test_a_reminder_a_killed_post_left_is_finished_by_the_next_pass(land: Field) -> None:
    """Fails when the week's reminder of a post that a killed process cut after its row
    is left as it is: the week's key stops a second post, so no pass would ever write
    the event the inbox's webhook and the task's history read, or the lease row a
    claim of the reminder needs once a person unblocks it."""
    await land.add("team")
    await land.run()
    before = dict(land.tasks()[0])
    land.desk.repo.events.clear()
    land.desk.repo.leases.rows.clear()
    assert (await land.run())[0] == _outcome(namespaces=1)
    assert land.tasks() == [before]
    (created,) = land.desk.repo.events
    assert (created["event"], created["task_id"]) == ("created", before["task_id"])
    assert list(land.desk.repo.leases.rows) == [str(before["task_id"])]
    # The next pass finds the event and writes nothing.
    assert (await land.run())[0] == _outcome(namespaces=1)
    assert len(land.desk.repo.events) == 1 and len(land.desk.repo.leases.rows) == 1


async def test_an_older_replica_holds_the_pass(land: Field) -> None:
    """Fails when a pass posts while a live replica predates the setting's migration:
    that build's user erasure has no step for the task."""
    await land.add("team")
    land.fleet = REMINDER_MIGRATION - 1
    assert await land.run() == (_outcome(), "")
    assert land.log == [] and land.tasks() == []
    land.fleet = REMINDER_MIGRATION
    assert (await land.run())[0] == _outcome(namespaces=1, posted=1)


async def test_an_unloaded_revocation_list_holds_the_pass(land: Field) -> None:
    """Fails when a pass derives who can act before this process holds the revocation
    list: a revoked steward would read as able to act."""
    await land.add("team")
    land.revocations_loaded = False
    assert await land.run() == (_outcome(), "")
    assert land.log == [] and land.tasks() == []


async def test_a_namespace_that_is_not_served_is_skipped(land: Field) -> None:
    """Fails when a namespace the deployment's workers may not read is read or posted
    for, or when it stops the namespaces after it."""
    await land.add("closed")
    await land.add("team")
    land.served["closed"] = ""
    assert (await land.run())[0] == _outcome(namespaces=2, posted=1, skipped=1)
    assert land.reads() == ["attention:team"]
    assert [t["namespace"] for t in land.tasks()] == ["team"]


async def test_a_restricted_namespace_writes_the_audit_row_before_any_read(land: Field) -> None:
    """Fails when a restricted namespace's content is read with no record of it."""
    await land.add("vault")
    land.served["vault"] = "restricted"
    assert (await land.run())[0] == _outcome(namespaces=1, posted=1)
    assert land.reads() == ["audit:vault", "attention:vault"]


async def test_an_unwritten_audit_row_skips_the_namespace(land: Field) -> None:
    """Fails when the turn goes on to read the namespace after its audit row failed."""
    await land.add("team")
    await land.add("vault")
    land.served["vault"] = "restricted"
    land.audit_fails = True
    ctx_outcome, _ = await land.run()
    assert ctx_outcome == _outcome(namespaces=2, posted=1, failed=1)
    assert land.reads() == ["attention:team"]
    assert [t["namespace"] for t in land.tasks()] == ["team"]


async def test_an_unread_standing_skips_only_that_namespace(land: Field) -> None:
    """Fails when one namespace whose items cannot be read stops the pass, or a task is
    posted from a partial read."""
    await land.add("a-broken", RuntimeError("the grants could not be read"))
    await land.add("b-huge", Attention(too_large=True))
    await land.add("c-held")
    await land.add("team")
    land.busy = {"namespace_reminder:acme:c-held"}
    ctx = pass_context.begin(app.WORKER)
    done = await app.run(NOW)
    assert done == _outcome(namespaces=4, posted=1, busy=1, failed=2)
    assert [t["namespace"] for t in land.tasks()] == ["team"]
    # Both failures are noted on the pass; the cursor still passes every namespace.
    assert ctx.count == 2 and ctx.cursor == '["", ""]'
    assert [what for what, _, _ in ctx.failures] == ["namespace", "namespace"]


async def test_a_cut_pass_resumes_after_the_last_namespace(land: Field) -> None:
    """Fails when a pass starts a namespace past its 600 seconds, or when the pass
    after a cut one starts again from the first namespace."""
    for name in ("a", "b", "c"):
        await land.add(name)
    land.turn_seconds = 400
    done, cursor = await land.run()
    # `a` starts at 0 and `b` at 400; `c` would start at 800.
    assert done == _outcome(namespaces=2, posted=2)
    assert land.reads() == ["attention:a", "attention:b"] and json.loads(cursor) == [ORG, "b"]
    land.log.clear()
    done, cursor = await land.run(cursor=cursor)
    assert done == _outcome(namespaces=1, posted=1)
    assert land.reads() == ["attention:c"] and cursor == '["", ""]'


async def test_the_end_of_the_list_writes_the_start_cursor(land: Field) -> None:
    """Fails when a pass that reached the end sets no cursor: the supervisor would keep
    the previous one, and every later pass would start after the last namespace."""
    await land.add("a", SETTLED)
    await land.add("b", SETTLED)
    done, cursor = await land.run(cursor=json.dumps([ORG, "a"]))
    assert done == _outcome(namespaces=1) and cursor == '["", ""]'
    # The start cursor, an empty one and one that is no pair all read from the start.
    for stored in (cursor, "", "not json", '["one"]', "[1, 2]"):
        land.log.clear()
        assert (await land.run(cursor=stored))[0] == _outcome(namespaces=2)
        assert land.reads() == ["attention:a", "attention:b"]
    # No namespace named an inbox: one statement and nothing else.
    land.namespaces.clear()
    land.log.clear()
    assert await land.run() == (_outcome(), '["", ""]')
    assert land.log == ["select"]


async def test_a_page_ends_the_selection_when_it_is_short(
    land: Field, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a pass reads one page only, or reads the list twice."""
    monkeypatch.setattr(app, "_PAGE", 2)
    for name in ("a", "b", "c"):
        await land.add(name, SETTLED)
    assert (await land.run())[0] == _outcome(namespaces=3)
    assert land.log.count("select") == 2


async def test_a_key_reaches_its_trigger_and_posts(
    land: Field, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a count at its trigger posts nothing, or is left out of the brief."""
    monkeypatch.setitem(rules.TRIGGERS, "checks_failed", 2)
    await land.add("team", SETTLED)
    land.waiting = {"checks_failed": 1}
    assert (await land.run())[0] == _outcome(namespaces=1)
    land.waiting = {"checks_failed": 2}
    assert (await land.run())[0] == _outcome(namespaces=1, posted=1)
    brief = json.loads(land.tasks()[0]["brief"])
    assert brief["waiting"] == {"checks_failed": 2}
    assert brief["objective"] == "Waiting in team: 2 checks failed."
    assert (brief["accounts"], brief["stewardship"]["overdue"]) == ([], 0)


async def test_a_key_without_a_trigger_posts_nothing(land: Field) -> None:
    """Fails when a count that is only shown causes a post by itself; beside a count
    that does, it is in the brief."""
    assert "proposals_pending" not in rules.TRIGGERS
    await land.add("team", SETTLED)
    land.waiting = {"proposals_pending": 40}
    assert (await land.run())[0] == _outcome(namespaces=1)
    assert land.tasks() == []
    land.attention["team"] = OVERDUE
    assert (await land.run())[0] == _outcome(namespaces=1, posted=1)
    brief = json.loads(land.tasks()[0]["brief"])
    assert brief["waiting"] == {"proposals_pending": 40}
    assert brief["objective"] == "Waiting in team: 2 overdue, 40 pending proposals."
