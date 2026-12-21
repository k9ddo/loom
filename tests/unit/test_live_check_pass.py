# ruff: noqa: F811 — the `store` fixture is imported and named in signatures
"""The `live_registration_check` worker's pass: a slow target ends its own re-check, never
the pass; no re-check starts without the time it needs before the pass deadline; a claim
cut at its block's end ends one registration; a registration removed before its re-check
and an engine this build does not serve are left alone; under `enforce` a pass checks
nothing before the process reads the approved live hosts, unless the implicit listing is
off, where it writes an approved source the allowlist omits as refused; and the unsafe
gauge counts refused and stale registrations."""

from __future__ import annotations

import asyncio
import itertools
import json
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime
from typing import Any

import pytest

from server.core import hosts, leases, org_registry
from server.live.app import checklist, egress_hosts, engines, registrations
from server.live.app import sources as handlers
from server.live.domain import checks
from server.live.workers import checks as worker
from server.settings import settings
from server.workers import pass_context
from tests.unit.test_live_sources import _GOLDEN, Store, store  # noqa: F401 — fixture reuse

# The adapter and the host vetting as the build ships them, before `run` replaces the
# adapter's checklist and `store` the vetting.
_SHIPPED = engines.ENGINES["clickhouse"]
_VET = registrations.vet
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


@pytest.fixture
def fresh_allowlist() -> Iterator[None]:
    """The outbound host allowlist built afresh for the test and dropped after it."""
    hosts._allow_cache.clear()
    yield
    hosts._allow_cache.clear()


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


async def test_with_the_listing_off_a_pass_checks_before_any_read_of_the_approved_hosts(
    store: Store, run: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """No approved host is listed with `outbound_hosts_implicit` off, so a re-check waits
    for no read of them."""
    _due(store, "quick", "db.example.com", datetime(2026, 1, 1))
    monkeypatch.setattr(egress_hosts, "_read", False)
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    assert (await worker.run_pass())["checked"] == 1
    assert run["checked"] == ["db.example.com"] and run["failures"] == []
    assert _head(store, "quick")["checked_at"] > datetime(2026, 1, 1)


async def test_with_the_listing_off_a_recheck_refuses_an_approved_source_the_allowlist_omits(
    store: Store, run: dict[str, Any], fresh_allowlist: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The checklist the build ships vets the host first. The source's spec is approved
    and its host read, which lists it for its org while the listing is on; with the
    listing off under `enforce` the pass writes the registration as refused, its host item
    in the check's own sentence, and keeps what the last passing check proved."""
    monkeypatch.setitem(engines.ENGINES, "clickhouse", _SHIPPED)
    monkeypatch.setattr(registrations, "vet", _VET)
    monkeypatch.setattr(hosts, "_observers", [])
    monkeypatch.setattr(hosts, "_approved", {"acme": frozenset({"db.example.com"})})
    monkeypatch.setattr(egress_hosts, "_read", True)
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "")
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    assert hosts.egress_check("db.example.com", live_org="acme") == ""
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    _due(store, "quick", "db.example.com", datetime(2026, 1, 1))
    before = _head(store, "quick")
    assert await worker.run_pass() == {"checked": 1, "refused": 1}
    assert run["failures"] == []
    after = _head(store, "quick")
    assert after["check_state"] == "refused" and after["checked_at"] > before["checked_at"]
    items = {item["code"]: item for item in json.loads(after["check_items"])}
    assert items["host"]["ok"] is False
    assert items["host"]["sentence"].startswith(
        "The host is refused: db.example.com is not on the outbound host allowlist "
        "(outbound_hosts_mode=enforce); a platform admin adds it with "
    )
    # Nothing was connected to, and what the last passing check proved is kept.
    assert store.connects == [] and items["golden"]["ok"] is True
    for kept in ("check_ok_at", "objects_json", "active_spec"):
        assert after[kept] == before[kept]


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
