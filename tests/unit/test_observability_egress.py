"""What a call to an unlisted host leaves behind: a metric tick each call, a log line and a
deployment-level ledger row at most once a minute per host, component and mode, the Health
problem built from those rows, and the egress state `ops.capabilities` reports."""

from __future__ import annotations

import asyncio
import logging
import re
import threading
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import pytest

from server.core import hosts, request_work
from server.core.diagnostics import public_diagnostics, public_log
from server.observability import egress, events, metrics
from server.observability.egress import REFUSALS_READ, EgressRefusal
from server.observability.problems import HealthState, collect_problems
from server.settings import settings
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl
from tests.unit.not_public import NOT_PUBLIC, NotPublic, not_public, unfiltered_lines

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 1, 1, tzinfo=UTC)


class _Counter:
    def __init__(self) -> None:
        self.ticks: list[dict[str, str]] = []

    def add(self, n: int, attributes: dict[str, str]) -> None:
        self.ticks.append(attributes)


class _Emitter:
    def __init__(self) -> None:
        self.events: list[events.AgentEvent] = []

    def emit_threadsafe(self, event: events.AgentEvent) -> None:
        self.events.append(event)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[_Counter, _Emitter]]:
    counter, emitter = _Counter(), _Emitter()
    monkeypatch.setattr(metrics, "_egress_refused", counter)
    monkeypatch.setattr(egress, "get_emitter", lambda: emitter)
    egress._recent.clear()
    monkeypatch.setattr(egress, "_labelled", set())
    yield counter, emitter
    egress._recent.clear()


def test_each_call_ticks_and_one_row_a_minute_is_written(
    world: tuple[_Counter, _Emitter],
) -> None:
    counter, emitter = world
    for _ in range(3):
        egress.observe("unlisted.example.com", "web", "report")
    egress.observe("unlisted.example.com", "workers", "report")
    assert len(counter.ticks) == 4
    assert counter.ticks[0] == {
        "host": "unlisted.example.com",
        "mode": "report",
        "component": "web",
    }
    assert [(e.args["host"], e.args["component"]) for e in emitter.events] == [
        ("unlisted.example.com", "web"),
        ("unlisted.example.com", "workers"),
    ]


def test_a_row_belongs_to_the_deployment_and_holds_no_content(
    world: tuple[_Counter, _Emitter],
) -> None:
    _, emitter = world
    egress.observe("unlisted.example.com", "web", "enforce")
    egress.observe("other.example.com", "cli", "report")
    refused, reported = emitter.events
    for e in (refused, reported):
        assert (e.org, e.namespace, e.agent, e.user_id, e.session_id) == ("", "", "-", "-", "-")
        assert (e.kind, e.operation) == ("egress", "egress.refused")
        assert set(e.args) == {"host", "component", "mode"}
    assert (refused.success, refused.error_code) == (False, "EGRESS_REFUSED")
    assert (reported.success, reported.error_code) == (True, "")


@pytest.mark.parametrize("kind", NOT_PUBLIC)
def test_a_call_while_diagnostics_are_not_public_leaves_the_minutes_line_and_row_to_a_public_one(
    world: tuple[_Counter, _Emitter],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    kind: NotPublic,
) -> None:
    """Such a call writes no tick, line or row: the same call within the minute under an
    ordinary request still writes its own."""
    counter, emitter = world
    rows: list[bool] = []  # whether diagnostics were public when each row was emitted
    monkeypatch.setattr(emitter, "emit_threadsafe", lambda event: rows.append(public_diagnostics()))
    caplog.set_level(logging.WARNING, logger=egress.log.name)
    caplog.handler.addFilter(public_log)  # as the server's logging config installs it
    lines = unfiltered_lines(monkeypatch, egress.log)  # what caplog's filter would hide
    with not_public(kind):
        assert not public_diagnostics()
        egress.observe("unlisted.example.com", "web", "report")
    assert lines == []
    assert egress._labelled == set()  # no host label taken
    with request_work.http_owner({"type": "http"}):
        egress.observe("unlisted.example.com", "web", "report")
    assert rows == [True]
    assert lines == ["egress: reported a call to unlisted host unlisted.example.com (web)"]
    assert [r.getMessage() for r in caplog.records if r.name == egress.log.name] == lines
    assert len(counter.ticks) == 1


@pytest.mark.parametrize("kind", NOT_PUBLIC)
async def test_a_bucket_call_while_diagnostics_are_not_public_is_not_observed_on_its_thread(
    world: tuple[_Counter, _Emitter], monkeypatch: pytest.MonkeyPatch, kind: NotPublic
) -> None:
    """The document bucket's calls run on its own threads, where botocore's `before-send`
    runs the egress check: such a call made where diagnostics are not public (a mirror
    copy's download, a private sync turn's write) ticks nothing there either, and the same
    call under an ordinary request does."""
    import boto3
    from botocore.awsrequest import AWSResponse
    from botocore.config import Config

    from server.core import object_store

    counter, _ = world
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "")
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    hosts._allow_cache.clear()
    sent_from: list[str] = []

    class _Raw:
        def stream(self, **_: Any) -> Iterator[bytes]:
            yield b"<DeleteResult/>"

    def answer(request: Any, **_: Any) -> AWSResponse:
        sent_from.append(threading.current_thread().name)
        return AWSResponse(request.url, 200, {}, _Raw())

    session = boto3.session.Session(
        aws_access_key_id="k", aws_secret_access_key="s", region_name="us-east-1"
    )
    client = hosts.guard_boto_client(
        session.client(
            "s3",
            endpoint_url="http://bucket.example",
            config=Config(s3={"addressing_style": "path"}),
        )
    )
    client.meta.events.register("before-send", answer)  # after the guard: nothing leaves
    monkeypatch.setattr(object_store, "_client", lambda: client)
    with not_public(kind):
        await object_store.delete("docs", ["k"])
    await object_store.delete("docs", ["k"])
    hosts._allow_cache.clear()
    assert len(sent_from) == 2
    assert all(name.startswith("loom-object-store") for name in sent_from)
    assert [t["host"] for t in counter.ticks] == ["bucket.example"]


def test_metric_hosts_past_the_bound_are_other(
    world: tuple[_Counter, _Emitter], monkeypatch: pytest.MonkeyPatch
) -> None:
    counter, _ = world
    monkeypatch.setattr(egress, "_HOST_LABELS", 2)
    for i in range(4):
        egress.observe(f"h{i}.example.com", "web", "report")
    egress.observe("h0.example.com", "web", "report")
    assert [t["host"] for t in counter.ticks] == [
        "h0.example.com",
        "h1.example.com",
        "other",
        "other",
        "h0.example.com",
    ]


def test_the_check_reaches_the_observer_once_wired(
    world: tuple[_Counter, _Emitter], monkeypatch: pytest.MonkeyPatch
) -> None:
    counter, _ = world
    assert egress.observe in hosts._observers
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "api.example.com")
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    hosts._allow_cache.clear()
    hosts.egress_check("unlisted.example.com", component="web")
    hosts._allow_cache.clear()
    assert counter.ticks and counter.ticks[-1]["host"] == "unlisted.example.com"


def test_emit_threadsafe_hands_an_off_loop_event_to_the_drain_loop() -> None:
    emitter = events.EventEmitter()
    seen: list[events.AgentEvent] = []
    emitter.emit = seen.append  # type: ignore[method-assign]
    event = events.AgentEvent(
        ts=NOW,
        org="",
        namespace="",
        agent="-",
        user_id="-",
        session_id="-",
        operation="egress.refused",
        request_id="",
        latency_ms=0,
        success=True,
    )
    emitter.emit_threadsafe(event)  # no loop, no drain task: dropped
    assert seen == []

    async def run() -> None:
        emitter._task = asyncio.get_running_loop().create_task(asyncio.sleep(1))
        thread = threading.Thread(target=emitter.emit_threadsafe, args=(event,))
        thread.start()
        thread.join()
        await asyncio.sleep(0)
        emitter.emit_threadsafe(event)  # on the loop
        emitter._task.cancel()

    asyncio.run(run())
    assert seen == [event, event]


# ------------------------------------------------------------------ Health


def _row(host: str, mode: str = "report", component: str = "web") -> EgressRefusal:
    return EgressRefusal(host, component, mode, NOW)


def _problems(**state: Any) -> dict[str, Any]:
    return {p.code: p for p in collect_problems(settings, HealthState(**state))}


def test_reported_calls_are_info_and_name_no_host_to_anyone() -> None:
    p = _problems(egress_refusals=(_row("a.example.com"), _row("b.example.com", component="cli")))
    problem = p["egress_refused"]
    assert problem.severity == "info"
    assert (
        problem.message == "Calls to 2 unlisted hosts in the last hour; each was reported and sent."
    )


def test_a_refused_call_is_a_warning_and_an_admin_sees_the_hosts() -> None:
    rows = tuple(_row(f"h{i}.example.com", mode="enforce") for i in range(7))
    problem = _problems(egress_refusals=rows, egress_names="hosts")["egress_refused"]
    assert problem.severity == "warn"
    assert problem.message.startswith("Calls to 7 unlisted hosts in the last hour, newest first:")
    assert "h0.example.com from web (refused)" in problem.message
    assert "h4.example.com" in problem.message and "h5.example.com" not in problem.message
    assert "outbound_hosts_allowlist" in problem.fix
    anonymous = _problems(egress_refusals=rows)["egress_refused"]
    assert anonymous.message == "Calls to 7 unlisted hosts in the last hour; some were refused."


def test_both_messages_count_distinct_hosts_and_a_full_read_as_at_least() -> None:
    one = (_row("a.example.com"), _row("a.example.com", component="workers"))
    for names in ("hosts", "none"):
        message = _problems(egress_refusals=one, egress_names=names)["egress_refused"].message
        assert message.startswith("Calls to 1 unlisted host in the last hour"), message
    full = tuple(_row(f"h{i % 10}.example.com", component=f"c{i}") for i in range(REFUSALS_READ))
    for names in ("hosts", "none"):
        message = _problems(egress_refusals=full, egress_names=names)["egress_refused"].message
        assert message.startswith("Calls to at least 10 unlisted hosts"), message


def test_no_rows_no_problem_and_pending_is_its_own_warning() -> None:
    assert "egress_refused" not in _problems()
    pending = _problems(egress_pending=True)["egress_pending"]
    assert pending.severity == "warn" and "ops.capabilities" in pending.fix
    assert "runs a release without the outbound host check" in pending.message


def test_pending_with_the_listing_off_says_the_process_still_lists_endpoint_hosts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The process that holds enforcement up may also run no check at all, which the one
    fleet read does not tell apart: the message names that cause first."""
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    pending = _problems(egress_pending=True)["egress_pending"]
    assert pending.severity == "warn"
    assert "outbound_hosts_implicit is false" in pending.message
    assert "runs no outbound host check or still lists endpoint hosts" in pending.message
    assert "without the outbound host check" not in pending.message
    assert pending.fix.endswith("once every live process reads outbound_hosts_implicit.")
    assert "egress_pending" not in _problems()


_RULE = "outbound_hosts_mode: enforce needs outbound_hosts_allowlist, not 'enforce'"


@pytest.mark.parametrize("started_with", ["off", "report"])
def test_a_stored_mode_this_process_ignores_is_a_warning_and_an_admin_sees_the_rule(
    started_with: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "outbound_hosts_mode", started_with)
    assert "egress_mode_ignored" not in _problems()
    anonymous = _problems(egress_mode_ignored=_RULE)["egress_mode_ignored"]
    assert anonymous.severity == "warn"
    assert anonymous.message == (
        "This process ignores the stored outbound_hosts_mode and checks outbound hosts as "
        f"outbound_hosts_mode={started_with}, the value it started with."
    )
    assert "`loom settings reset outbound_hosts_mode`" in anonymous.fix
    admin = _problems(egress_mode_ignored=_RULE, egress_names="hosts")["egress_mode_ignored"]
    assert admin.message == f"{anonymous.message} The rule: {_RULE}."
    assert (admin.severity, admin.fix) == ("warn", anonymous.fix)


def test_health_and_the_doctor_name_the_mode_the_last_adopt_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """From the stored row to the answer: `enforce` stored alone does not hold beside an
    empty allowlist and the listing on, so this process runs `off`; `/v1/health` says so
    to anyone and with the rule to a platform admin, the doctor with the rule. Once the
    listing is stored off beside it the mode holds and the problem is gone."""
    from server import health
    from server.cli import doctor
    from server.core import settings_overrides as so

    mode, implicit = "outbound_hosts_mode", "outbound_hosts_implicit"
    for name in (mode, "outbound_hosts_allowlist", implicit):
        monkeypatch.setattr(settings, name, type(settings).model_fields[name].default)
    for name in ("_applied", "_started_with", "_left_out"):
        monkeypatch.setattr(so, name, {})
    monkeypatch.setattr(so, "_warned", set())  # `adopt` adds to it in place
    for name in ("_derived", "_adopted"):  # `adopt` rebinds both: put back after the test
        monkeypatch.setattr(so, name, getattr(so, name))
    monkeypatch.setattr(doctor, "_doctor_tier_failures", lambda: None)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))

    def health_problems(**caller: bool) -> dict[str, Any]:
        fields = health._health_provider_fields(ch_ok=True, **caller)
        return {p["code"]: p for p in cast(list[dict[str, Any]], fields["problems"])}

    assert "egress_mode_ignored" not in health_problems()
    so.adopt({so.KIND: {(mode,): "enforce"}})
    assert settings.outbound_hosts_mode == "off"
    anonymous = health_problems()["egress_mode_ignored"]["message"]
    assert "outbound_hosts_mode=off" in anonymous and "The rule" not in anonymous
    admin = health_problems(platform_admin=True)["egress_mode_ignored"]["message"]
    assert "The rule: outbound_hosts_mode: " in admin and "needs outbound_hosts_allowlist" in admin
    told = {p.code: p for p in doctor._doctor_problems()}["egress_mode_ignored"]
    assert told.message == admin
    so.adopt({so.KIND: {(mode,): "enforce", (implicit,): False}})
    assert settings.outbound_hosts_mode == "enforce"
    assert "egress_mode_ignored" not in health_problems(platform_admin=True)
    assert "egress_mode_ignored" not in {p.code for p in doctor._doctor_problems()}


@pytest.mark.asyncio
async def test_the_health_read_is_kept_a_minute_and_a_failure_is_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reads: list[str] = []

    class _Client:
        def __init__(self, fail: bool) -> None:
            self.fail = fail

        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            reads.append(sql)
            assert params == {"limit": REFUSALS_READ}
            if self.fail:
                raise ConnectionError("down")
            return [{"host": "a.example.com", "component": "web", "mode": "report", "last_ts": NOW}]

    egress._health.clear()
    monkeypatch.setattr(egress, "_newest", egress._Newest())
    monkeypatch.setattr(egress, "get_client", lambda: _Client(fail=True))
    assert await egress.refusals_for_health() == ()
    monkeypatch.setattr(egress, "get_client", lambda: _Client(fail=False))
    rows = await egress.refusals_for_health()
    assert rows == (EgressRefusal("a.example.com", "web", "report", NOW),)
    assert await egress.refusals_for_health() == rows
    assert len(reads) == 2 and egress.last_refusals() == rows
    assert "org = '' AND namespace = ''" in reads[0] and "kind = 'egress'" in reads[0]
    egress._health.clear()


@pytest.mark.asyncio
async def test_the_egress_state_follows_the_mode_and_the_fleet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    at: list[bool] = [False]

    async def fleet_at(ch: Any, migration: int) -> bool:
        assert migration == hosts.EGRESS_MIGRATION
        return at[0]

    monkeypatch.setattr(egress.machines, "fleet_at", fleet_at)
    monkeypatch.setattr(egress, "get_client", lambda: object())
    monkeypatch.setattr(egress, "_newest", egress._Newest())
    egress._fleet.clear()
    for mode in ("off", "report"):
        monkeypatch.setattr(settings, "outbound_hosts_mode", mode)
        assert await egress.egress_state() == mode
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    assert await egress.egress_state() == "pending" and egress.last_pending()
    at[0] = True
    egress._fleet.clear()
    assert await egress.egress_state() == "enforced" and not egress.last_pending()
    egress._fleet.clear()


@pytest.mark.asyncio
async def test_with_the_listing_off_the_egress_state_waits_for_the_listing_migration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fleet at the check's migration and below the listing's: `enforced` with the
    listing on, `pending` with it off, each read kept by its own migration, so turning
    the listing off is seen without waiting for the kept read to end."""
    reads: list[int] = []

    async def fleet_at(ch: Any, migration: int) -> bool:
        reads.append(migration)
        return migration <= hosts.EGRESS_MIGRATION

    monkeypatch.setattr(egress.machines, "fleet_at", fleet_at)
    monkeypatch.setattr(egress, "get_client", lambda: object())
    monkeypatch.setattr(egress, "_newest", egress._Newest())
    egress._fleet.clear()
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    assert await egress.egress_state() == "enforced" and not egress.last_pending()
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    assert not egress.last_pending()  # the listing's migration is not read yet
    assert await egress.egress_state() == "pending" and egress.last_pending()
    assert await egress.egress_state() == "pending"
    assert reads == [hosts.EGRESS_MIGRATION, hosts.EGRESS_IMPLICIT_MIGRATION]
    # report and off wait for no process, whatever the listing.
    for mode in ("off", "report"):
        monkeypatch.setattr(settings, "outbound_hosts_mode", mode)
        assert await egress.egress_state() == mode and not egress.last_pending()
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    monkeypatch.setattr(settings, "outbound_hosts_implicit", True)
    assert await egress.egress_state() == "enforced" and not egress.last_pending()
    assert len(reads) == 2
    egress._fleet.clear()


@pytest.mark.asyncio
async def test_the_listing_turned_off_again_is_not_answered_from_the_time_before(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Off, on, off: what `egress_state` answered the first time the listing was off is
    older than its answer for the listing on, so `last_pending` says nothing of the
    listing's migration until `egress_state` answers for it again."""
    oldest = [hosts.EGRESS_IMPLICIT_MIGRATION - 1]

    async def fleet_at(ch: Any, migration: int) -> bool:
        return migration <= oldest[0]

    monkeypatch.setattr(egress.machines, "fleet_at", fleet_at)
    monkeypatch.setattr(egress, "get_client", lambda: object())
    monkeypatch.setattr(egress, "_newest", egress._Newest())
    egress._fleet.clear()
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    assert await egress.egress_state() == "pending" and egress.last_pending()
    monkeypatch.setattr(settings, "outbound_hosts_implicit", True)
    assert not egress.last_pending()  # that answer was for the listing's migration
    assert await egress.egress_state() == "enforced" and not egress.last_pending()
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    assert not egress.last_pending()
    # The kept read answers again, and that answer is then the newest.
    assert await egress.egress_state() == "pending" and egress.last_pending()
    oldest[0] = hosts.EGRESS_IMPLICIT_MIGRATION  # the rollout ends and the kept reads too
    egress._fleet.clear()
    monkeypatch.setattr(settings, "outbound_hosts_implicit", True)
    assert await egress.egress_state() == "enforced"
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    assert not egress.last_pending()
    assert await egress.egress_state() == "enforced" and not egress.last_pending()
    egress._fleet.clear()


# What keeps a refusal row (org '', kind `egress`, no cost, no subject) out of a view.
_EXCLUDES = ("kind = 'request'", "org != ''", "upstream_cost_usd > 0", "subject != ''")


def test_no_view_over_the_ledger_counts_a_refusal_row() -> None:
    """Every materialized view that reads loom.agent_events keeps to rows a refusal row is
    not: requests, a tenant's rows, priced calls or a token's calls."""
    schema = (ROOT / "schemas/schema.sql").read_text()
    views = {}
    for statement in schema.split(";\n"):
        name = re.search(r"CREATE MATERIALIZED VIEW IF NOT EXISTS (\S+)", statement)
        if name and "FROM loom.agent_events" in statement:
            views[name.group(1)] = [k for k in _EXCLUDES if k in statement]
    assert views and all(views.values()), views


# A tenant's request and a refusal row as `observe` writes it, both of one build's process.
_LEDGER = (
    ddl("agent_events"),
    ddl("agent_events_private"),
    "INSERT INTO loom.agent_events (ts, org, namespace, agent, user_id, session_id, operation,"
    " request_id, latency_ms, success, error_code, kind, build_commit, args) VALUES"
    " (now64(3), 'acme', 'team', 'bot', '-', '-', 'memory.set', 'r1', 5, true, '', 'request',"
    " 'b1', map()),"
    " (now64(3), '', '', '-', '-', '-', 'egress.refused', '', 0, false, 'EGRESS_REFUSED',"
    " 'egress', 'b1', map('host', 'unlisted.example.com', 'component', 'web',"
    " 'mode', 'enforce'))",
)


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
@pytest.mark.asyncio
async def test_no_read_across_orgs_counts_a_refusal_row() -> None:
    """The ledger reads that span every org and count its rows (the fleet cost rollup, the
    deploy delta and the analytics export's usage) count the tenant's request alone."""
    from server.insights.store import admin, analytics_export, deploy_delta

    ch = LocalCH(*_LEDGER)
    for operator in (False, True):
        rows = await admin.fleet_cost(3600, 10, "org", operator=operator, ch=ch)  # type: ignore[arg-type]
        assert [(r["key"], int(r["total_calls"])) for r in rows] == [("acme", 1)]
    swap = {"swap": datetime.now(UTC).replace(microsecond=0), "window": 60}
    ops = await ch.query_all(deploy_delta.OPS_SQL, swap)
    assert [r["operation"] for r in ops] == ["memory.set"]
    assert await ch.query_all(deploy_delta.ERRORS_SQL, swap) == []
    (builds,) = await ch.query_all(deploy_delta.BUILDS_SQL, swap)
    assert int(builds["calls"]) == 1
    usage = await ch.query_all(analytics_export.USAGE_SQL, {"day": datetime.now(UTC).date()})
    assert [(r["org"], r["kind"]) for r in usage] == [("acme", "request")]


def test_the_gate_migration_holds_no_statement() -> None:
    """The constant names the one gate migration, and no other migration takes its number."""
    (path,) = (ROOT / "schemas/migrations").glob(f"{hosts.EGRESS_MIGRATION}_*.sql")
    assert path.name == f"{hosts.EGRESS_MIGRATION}_egress_gate.sql"
    assert [p.name for p in path.parent.glob("*_egress_gate.sql")] == [path.name]
    statements = [
        line
        for line in path.read_text().splitlines()
        if line.strip() and not line.lstrip().startswith("--")
    ]
    assert statements == []


def test_the_listing_gate_migration_holds_no_statement() -> None:
    """The constant names the one gate migration of the implicit listing, the newest of
    the two outbound gates, and no other migration takes its number."""
    (path,) = (ROOT / "schemas/migrations").glob(f"{hosts.EGRESS_IMPLICIT_MIGRATION}_*.sql")
    assert path.name == f"{hosts.EGRESS_IMPLICIT_MIGRATION}_egress_implicit_gate.sql"
    assert [p.name for p in path.parent.glob("*_egress_implicit_gate.sql")] == [path.name]
    statements = [
        line
        for line in path.read_text().splitlines()
        if line.strip() and not line.lstrip().startswith("--")
    ]
    assert statements == []


@pytest.mark.asyncio
async def test_ops_capabilities_reports_the_egress_state(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.insights.api.models_ops import OpsCapabilitiesInput
    from server.insights.app.ops import handle_ops_capabilities

    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    out = await handle_ops_capabilities(OpsCapabilitiesInput())
    assert out.egress == "report"
