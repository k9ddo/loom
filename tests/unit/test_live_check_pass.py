# ruff: noqa: F811 — the `store` fixture is imported and named in signatures
"""The `live_registration_check` worker's pass: a slow target ends its own re-check, never
the pass; no re-check starts without the time it needs before the pass deadline; a claim
cut at its block's end ends one registration; a registration removed before its re-check
and an engine this build does not serve are left alone; under `enforce` a pass checks
nothing before the process reads the approved live hosts; and the unsafe gauge counts
refused and stale registrations."""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime
from typing import Any

import pytest

from server.core import leases, org_registry
from server.live.app import cards as live_cards
from server.live.app import checklist, egress_hosts, engines
from server.live.app import sources as handlers
from server.live.domain import checks
from server.live.workers import checks as worker
from server.settings import settings
from server.workers import pass_context
from tests.unit.test_live_sources import _GOLDEN, Store, store  # noqa: F401 — fixture reuse

_SLOW = "slow.example.com"
_PASSING = [
    checks.result(code, True)
    for code in (
        "host",
        "tls",
        "login",
        "readonly",
        "ddl",
        "limits",
        "grants",
        "quota",
        "sent_settings",
        "objects",
    )
]


@pytest.fixture
def run(store: Store, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The pass's surroundings: an adapter whose checklist sleeps on the slow host, the
    failures the pass notes, the timeouts counted and the gauge set."""
    seen: dict[str, Any] = {"failures": [], "timeouts": 0, "gauge": None, "checked": []}

    async def checklist_of(c: checklist.Candidate, secret: str, *, principal: str) -> Any:
        seen["checked"].append(c.host)
        if c.host == _SLOW:
            await asyncio.sleep(1)
        return list(_PASSING), "25.8.1", '[{"object": "db.events"}]'

    monkeypatch.setitem(
        engines.ENGINES,
        "clickhouse",
        replace(engines.ENGINES["clickhouse"], checklist=checklist_of),
    )

    async def notify_owner(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(handlers.notices, "notify_owner", notify_owner)

    def timeout(*, reason: str) -> None:
        seen["timeouts"] += reason == "timeout"

    monkeypatch.setattr(handlers.metrics, "record_live_check_failure", timeout)
    monkeypatch.setattr(
        worker.metrics, "set_live_registrations_unsafe", lambda n: seen.__setitem__("gauge", n)
    )
    monkeypatch.setattr(
        pass_context, "note_failure", lambda e, what="": seen["failures"].append(type(e).__name__)
    )

    async def nothing_refused() -> list[str]:
        return []

    monkeypatch.setattr(org_registry, "work_refused", nothing_refused)
    monkeypatch.setattr(org_registry, "takes_work", lambda org, refused: True)
    return seen


def _due(store: Store, name: str, host: str, checked: datetime, **changes: Any) -> None:
    store.seed(
        **{
            "source_name": name,
            "source_id": f"src-{name}",
            "host": host,
            "active_spec": "d1",
            "check_items": _GOLDEN,
            "check_state": "ready",
            "checked_at": checked,
        }
        | changes
    )


def _head(store: Store, name: str) -> dict[str, Any]:
    head = store.newest("acme", "team", name)
    assert head is not None
    return head


async def test_a_slow_registration_does_not_stop_the_pass(
    store: Store, run: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(handlers, "CHECKLIST_S", 0.2)
    _due(store, "slow", _SLOW, datetime(2026, 1, 1))
    _due(store, "quick", "db.example.com", datetime(2026, 1, 2))
    before = _head(store, "slow")
    out = await worker.run_pass()
    assert out == {"checked": 1, "refused": 0}
    assert run["failures"] == ["ValidationError"] and run["timeouts"] == 1
    after = _head(store, "slow")
    assert after["checked_at"] > before["checked_at"]
    for kept in ("check_items", "check_state", "check_ok_at", "objects_json"):
        assert after[kept] == before[kept]
    assert _head(store, "quick")["check_ok_at"] > before["check_ok_at"]


async def test_under_enforce_a_pass_checks_nothing_before_the_approved_hosts_are_read(
    store: Store, run: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _due(store, "quick", "db.example.com", datetime(2026, 1, 1))
    monkeypatch.setattr(egress_hosts, "_read", False)
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    assert await worker.run_pass() == {"checked": 0, "refused": 0}
    assert run["checked"] == [] and run["failures"] == []
    assert _head(store, "quick")["checked_at"] == datetime(2026, 1, 1)


async def test_rechecks_stop_before_the_pass_deadline(
    store: Store, run: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    left = itertools.chain([200.0, 100.0, 59.0], itertools.repeat(59.0))
    monkeypatch.setattr(pass_context, "time_left", lambda: next(left))
    for n, name in enumerate(("first", "second", "third")):
        _due(store, name, f"{name}.example.com", datetime(2026, 1, 1 + n))
    out = await worker.run_pass()
    assert out["checked"] == 2 and run["checked"] == ["first.example.com", "second.example.com"]
    assert _head(store, "third")["checked_at"] == datetime(2026, 1, 3)


async def test_a_cut_claim_ends_one_registration(
    store: Store, run: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    holding = leases.holding

    @asynccontextmanager
    async def cut(name: str, *, ttl_s: float, **kw: Any) -> AsyncIterator[bool]:
        if name.startswith("live.check/"):
            assert ttl_s == leases.claim_ttl_s(handlers.CHECKLIST_S + 10)
        async with holding(name, ttl_s=ttl_s, **kw) as held:
            yield held
        if name.endswith("/first"):
            raise leases.ClaimExpired("the block ran past its share of the claim")

    monkeypatch.setattr(leases, "holding", cut)
    _due(store, "first", "first.example.com", datetime(2026, 1, 1))
    _due(store, "second", "second.example.com", datetime(2026, 1, 2))
    out = await worker.run_pass()
    assert run["failures"] == ["ClaimExpired"]
    assert out["checked"] == 1 and run["checked"] == ["first.example.com", "second.example.com"]


async def test_a_registration_removed_before_its_recheck_is_skipped(
    store: Store, run: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _due(store, "gone", "gone.example.com", datetime(2026, 1, 1))
    _due(store, "kept", "db.example.com", datetime(2026, 1, 2))
    due_for_check = worker.sources.due_for_check

    async def then_removed(*args: Any, **kw: Any) -> list[dict[str, Any]]:
        due = await due_for_check(*args, **kw)
        store.seed(source_name="gone", source_id="src-gone", deleted=1, credential_enc="")
        return due

    monkeypatch.setattr(worker.sources, "due_for_check", then_removed)
    assert await worker.run_pass() == {"checked": 1, "refused": 0}
    assert run["failures"] == [] and run["checked"] == ["db.example.com"]


async def test_an_engine_without_an_adapter_is_left_alone(
    store: Store, run: dict[str, Any]
) -> None:
    _due(store, "other", "db.example.com", datetime(2026, 1, 1), engine="unserved")
    written = len(store.rows)
    assert await worker.run_pass() == {"checked": 0, "refused": 0}
    assert len(store.rows) == written and run["checked"] == []


def test_the_worker_runs_under_its_switch() -> None:
    from server.workers import registry

    [row] = [w for w in registry._WORKERS if w.name == "live_registration_check"]
    assert (row.module, row.enabled, row.interval) == (
        "server.live.workers.checks",
        "live_registration_check_enabled",
        60,
    )


async def test_the_gauge_counts_refused_and_stale_registrations(
    store: Store, run: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(worker, "RECHECK_NEEDS_S", float("inf"))  # count only
    _due(store, "refused", "a.example.com", datetime(2026, 1, 1), check_state="refused")
    _due(store, "stale", "b.example.com", datetime(2026, 1, 1), check_ok_at=datetime(2026, 1, 1))
    _due(store, "pending", "c.example.com", datetime(2026, 1, 1), check_state="pending")
    await worker.run_pass()
    assert run["gauge"] == 2


async def test_a_pass_schedules_the_cards_of_a_changed_table_and_builds_none(
    store: Store, run: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def never(*_: Any, **__: Any) -> Any:
        raise AssertionError("the pass built cards")

    monkeypatch.setattr(live_cards, "run_cards", never)
    monkeypatch.setattr(live_cards, "refresh_schema_cards", never)
    _due(store, "quick", "db.example.com", datetime(2026, 1, 1))
    assert await worker.run_pass() == {"checked": 1, "refused": 0}
    # The check stored another description of the tables: a cards run starts beside it.
    assert store.refreshes == [("acme", "team", "quick")]
