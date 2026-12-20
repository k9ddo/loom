"""ops.incidents: the current incidents from readiness, provider health, worker streaks
and the org's request failures, beside the org's failing document sources and its Slack
sources with a channel waiting too long for its notice; a failed read is named in
`degraded`, never a 500."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.auth import sharing
from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo, TokenError
from server.code.app.index import repo_registry
from server.core import org_quota, pg, readiness, ttl_cache
from server.core.errors import BackendUnavailableError, WrongCellError
from server.core.principals import personal_name
from server.insights.api.models_ops import OpsIncidentsInput, OpsIncidentsOutput
from server.insights.app import incidents
from server.insights.app.incidents import handle_ops_incidents
from server.observability import degradations, provider_health
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from tests.unit.ch_fake import RecordingCH, server_error
from tests.unit.clock_fake import ManualClock


def _token(
    org: str = "acme",
    namespaces: tuple[str, ...] = ("*",),
    roles: tuple[Role, ...] = (Role.VIEWER,),
    subject: str = "viewer",
    **kw: Any,
) -> AuthInfo:
    return AuthInfo(
        subject=subject,
        org=org,
        namespaces=namespaces,
        roles=roles,
        is_service_account=True,
        **kw,
    )


# The collections a caller reads, before the fixture stands in for it.
_READABLE = sharing.readable

# reads the org whole, as the org-wide rollups' rule has it (`reads_every_namespace`)
ORG_WIDE = _token(roles=(Role.ORG_ADMIN,))

# ops.incidents' own ClickHouse ping, and its answer while ClickHouse is up
PING = "SELECT 1 AS one"
UP = [{"one": 1}]

# The two sources reads of the sync states: the failing sources, and the sources whose
# oldest followed channel waits for its notice.
FAILING_READ = "AS failing"
NOTICE_READ = "follow_pending_oldest"


@pytest.fixture(autouse=True)
def _clean(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(readiness, "_CHECKS", {})
    monkeypatch.setattr(readiness, "_draining", False)
    incidents._cache.clear()
    incidents._locks.clear()
    monkeypatch.setenv("LOOM_INSTANCE_LABEL", "deploy:web:blue")
    monkeypatch.setattr(
        "server.auth.context.restricted_hidden", AsyncMock(return_value=([], False))
    )
    monkeypatch.setattr("server.auth.sharing.readable", AsyncMock(return_value=[]))
    # The org's limits' usage: none counted, no repository.
    monkeypatch.setattr(org_quota, "counted_usages", AsyncMock(return_value={}))
    monkeypatch.setattr(repo_registry, "active_counts", AsyncMock(return_value={}))
    org_quota.reset()
    provider_health.reset()
    degradations.begin()
    yield
    provider_health.reset()
    org_quota.reset()


def _calls(slo_class: str, total: int, failed: int, **windows: int) -> dict[str, Any]:
    """One SLO class's rollup row as either mode's statement answers it: `calls` and
    `failed`, and in the ClickHouse-only mode the objectives' windows (`ok_1h=...`;
    those not given are 0)."""
    row: dict[str, Any] = {"slo_class": slo_class, "calls": total, "failed": failed}
    for window in ("5m", "30m", "1h", "6h"):
        for counted in ("calls", "failed", "ok", "slow"):
            row[f"{counted}_{window}"] = windows.get(f"{counted}_{window}", 0)
    return row


def _per_minute(calls: int, failed: int, ok: int, slow: int) -> dict[str, int]:
    """The objectives' windows of a class that took the same calls every minute."""
    minutes = {"5m": 5, "30m": 30, "1h": 60, "6h": 360}
    return {
        f"{counted}_{w}": n * m
        for w, m in minutes.items()
        for counted, n in (("calls", calls), ("failed", failed), ("ok", ok), ("slow", slow))
    }


@pytest.fixture(params=["clickhouse", "postgres"])
def mode(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    """Each storage authority: the request read branches on it."""
    monkeypatch.setattr(pg, "enabled", lambda: request.param == "postgres")
    return str(request.param)


def _ch(
    monkeypatch: pytest.MonkeyPatch, *, workers=(), sli=(), sources=(), waiting=(), contract=()
) -> RecordingCH:
    ch = (
        RecordingCH()
        .on("loom.worker_status", list(workers))
        .on("sli_minute", list(sli))
        .on(NOTICE_READ, list(waiting))
        .on("loom.code_index_state", list(sources))
        .on("loom.knowledge_source_stats", contract if callable(contract) else list(contract))
        .on(PING, UP)
    )
    return ch.install(monkeypatch)


async def _incidents(org: str = "acme", auth: AuthInfo | None = ORG_WIDE) -> OpsIncidentsOutput:
    set_current_auth(auth)
    try:
        return await handle_ops_incidents(OpsIncidentsInput(org=org))
    finally:
        set_current_auth(None)


@pytest.mark.asyncio
async def test_a_healthy_deployment_answers_ok_with_no_incident(monkeypatch) -> None:
    ch = _ch(monkeypatch, sli=[_calls("code", 500, 3)])

    out = await _incidents()

    assert (out.status, out.incidents, out.requests) == ("ok", [], "read")
    assert out.window_minutes == settings.ops_incidents_window_minutes
    assert degradations.current() == []
    (sli,) = ch.statements("sli_minute")
    assert sli.params["org"] == "acme"  # the caller's org only


@pytest.mark.asyncio
async def test_a_draining_process_is_no_incident(monkeypatch) -> None:
    """Every deploy drains a process, which still answers what it started."""
    _ch(monkeypatch)
    readiness.begin_drain()

    out = await _incidents()

    assert (await readiness.evaluate()).failing == ["draining"]
    assert (out.status, out.incidents) == ("ok", [])


@pytest.mark.asyncio
async def test_each_source_lists_its_incident_errors_first(monkeypatch) -> None:
    readiness.register("clickhouse", lambda: readiness.result(False, "no answer within 2 s"))
    readiness.register(
        "code_registry", lambda: readiness.result(False, "registry unread"), required=False
    )
    provider_health.record_failure("embedding:openai", "ReadTimeout")
    provider_health.record_failure("rerank", "input_order_kept")
    provider_health.record_success("rerank")  # recovered: not an incident
    finished = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=4)
    _ch(
        monkeypatch,
        workers=[
            {
                "worker": "embedding_worker",
                "consecutive_failures": 5,
                "error_class": "DatabaseError",
                "last_finished": finished,
            }
        ],
        sli=[
            _calls("code", 1618, 1618),
            _calls("read", 200, 2),  # under the share
            _calls("write", 5, 5),  # under the floor
        ],
    )

    out = await _incidents()

    assert out.status == "degraded"
    got = [(i.kind, i.subject, i.severity) for i in out.incidents]
    assert got == [
        ("readiness", "clickhouse", "error"),
        ("requests", "code", "error"),
        ("provider", "embedding:openai", "warn"),
        ("readiness", "code_registry", "warn"),
        ("worker", "embedding_worker", "warn"),
    ]
    by = {i.subject: i for i in out.incidents}
    assert by["clickhouse"].detail == "no answer within 2 s"
    assert (
        by["code"].detail == f"1618 of 1618 calls failed on the server in {out.window_minutes} min"
    )
    assert by["embedding:openai"].detail == "ReadTimeout"
    assert by["embedding_worker"].detail == "5 failed passes in a row (DatabaseError)"
    assert 230 <= (by["embedding_worker"].age_s or 0) <= 300


@pytest.mark.asyncio
async def test_the_worker_read_names_the_enabled_workers_and_this_deployments_labels(
    monkeypatch,
) -> None:
    from server.workers.registry import enabled_worker_names
    from server.workers.supervisor import ALERT_THRESHOLD

    ch = _ch(monkeypatch)

    await _incidents()
    incidents._cache.clear()
    monkeypatch.setenv("LOOM_INSTANCE_LABEL", "iso:wt:7864")
    await _incidents()

    deployment, isolated = (s.params for s in ch.statements("loom.worker_status"))
    assert deployment["workers"] == enabled_worker_names() and deployment["workers"]
    assert deployment["deployment"] is True  # every deploy… label, never an iso one
    assert (isolated["deployment"], isolated["label"]) == (False, "iso:wt:7864")
    assert deployment["min_failures"] == ALERT_THRESHOLD
    assert deployment["hours"] == incidents._WORKER_WINDOW_HOURS


@pytest.mark.asyncio
@pytest.mark.parametrize(("provider", "incident"), [("openai", True), ("none", False)])
async def test_a_worker_held_for_an_llm_is_no_worker_incident(
    monkeypatch, provider: str, incident: bool
) -> None:
    """Under LOOM_LLM_PROVIDER=none the supervisor runs no pass of a `needs_llm` worker,
    so the streak its last passes left stays its freshest row for the whole window while
    `workers.status` reads it off. It is no current incident; a worker with no LLM work
    still is."""
    monkeypatch.setattr(settings, "structured_profile_enabled", True)
    monkeypatch.setattr(settings, "llm_provider", provider)
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna" if provider == "openai" else "")
    finished = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=4)
    stored = {
        name: {
            "worker": name,
            "consecutive_failures": 4,
            "error_class": "RateLimitError",
            "last_finished": finished,
        }
        for name in ("structured_profile", "embedding_worker")
    }

    def streaks(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        # The statement keeps the workers it is given (`worker IN {workers}`).
        return [row for name, row in stored.items() if name in params["workers"]]

    (
        RecordingCH()
        .on("loom.worker_status", streaks)
        .on("sli_minute", [])
        .on("loom.code_index_state", [])
        .on(PING, UP)
        .install(monkeypatch)
    )

    out = await _incidents()

    workers = sorted(i.subject for i in out.incidents if i.kind == "worker")
    assert workers == ["embedding_worker", *(["structured_profile"] if incident else [])]


@pytest.mark.asyncio
async def test_a_class_is_an_incident_from_the_failure_share_and_the_call_floor(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    rows = [_calls("read", 200, 2), _calls("write", 5, 5)]
    _ch(monkeypatch, sli=rows)
    monkeypatch.setattr(settings, "ops_incidents_error_share", 0.1)
    monkeypatch.setattr(settings, "ops_incidents_min_requests", 20)
    assert (await _incidents()).incidents == []  # 1% is under the share, 5 calls under the floor
    monkeypatch.setattr(settings, "ops_incidents_error_share", 0.01)
    monkeypatch.setattr(settings, "ops_incidents_min_requests", 5)
    incidents._cache.clear()
    assert [i.subject for i in (await _incidents()).incidents] == ["read", "write"]


@pytest.mark.asyncio
async def test_a_clickhouse_only_deployment_reports_each_objective_and_stays_ok(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Calls that burn both objectives, no class at the incident share: the burns are in
    `objectives` and `status` stays `ok`. The statement that reads them is the one the
    failures come from."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    # calls, failed, ok and slow calls a minute
    minute = {
        "read": (700, 14, 686, 46),
        "write": (347, 0, 347, 156),
        "search": (700, 0, 700, 525),
    }
    rows = [
        _calls(cls, c * 15, f * 15, **_per_minute(c, f, ok, s))
        for cls, (c, f, ok, s) in minute.items()
    ]
    rows.append(_calls("admin", 3, 3, calls_6h=3, failed_6h=3))  # no ok call in 6 hours
    ch = _ch(monkeypatch, sli=rows)

    out = await _incidents()

    assert (out.status, out.incidents, out.requests) == ("ok", [], "read")
    assert out.objectives is not None
    assert [(o.objective, o.slo_class, o.state) for o in out.objectives] == [
        ("server_faults", "", "slow_burn"),
        ("latency", "read", "slow_burn"),
        ("latency", "write", "fast_burn"),
        ("latency", "search", "fast_burn"),
    ]
    faults, _, write, _ = out.objectives
    # 14 failed calls a minute in 1,747: 0.8%, 8 times the 0.1% allowed.
    assert (faults.calls, faults.missed, faults.burn) == (1747 * 60, 14 * 60, 8.01)
    assert (write.calls, write.missed, write.burn) == (347 * 60, 156 * 60, 44.96)
    (sli,) = ch.statements("sli_minute")
    assert "AS failed_6h" in sli.sql and "AS ok_6h" in sli.sql and sli.params["org"] == "acme"


def test_the_fault_objective_counts_every_class_and_needs_5_faults() -> None:
    """The chart judges server faults over every class: 3 faults a minute spread over two
    classes burn as one, and 4 faults in the hour stay under the floor."""
    spread = [
        _calls("read", 0, 0, **_per_minute(50, 2, 48, 0)),
        _calls("write", 0, 0, **_per_minute(50, 1, 49, 0)),
    ]
    (faults, *_) = incidents._objectives(spread)
    assert (faults.objective, faults.calls, faults.missed) == ("server_faults", 6000, 180)
    assert (faults.burn, faults.state) == (30.0, "fast_burn")
    windows = {"calls_5m": 2, "failed_5m": 2, "calls_30m": 20, "failed_30m": 4}
    windows.update(calls_1h=40, failed_1h=4, calls_6h=40, failed_6h=4)
    (quiet,) = incidents._objectives([_calls("write", 0, 0, **windows)])
    assert (quiet.burn, quiet.state) == (100.0, "within")


@pytest.mark.asyncio
async def test_under_the_postgres_authority_the_request_read_is_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rollup's sort key puts `org` last, so no per-org 6-hour read runs where a cell
    holds many orgs: the failures' statement runs alone and `objectives` is null."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = _ch(monkeypatch, sli=[_calls("code", 1618, 1618, ok_1h=500, slow_1h=500)])

    out = await _incidents()

    assert [i.subject for i in out.incidents] == ["code"] and out.objectives is None
    (sli,) = ch.statements("sli_minute")
    assert "sum(requests) AS calls" in sli.sql and "slow" not in sli.sql


@pytest.mark.asyncio
async def test_a_caller_that_reads_no_counts_reads_no_objectives(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    ch = _ch(monkeypatch, sli=[_calls("code", 500, 0, ok_6h=500)])

    out = await _incidents(auth=_token())

    assert (out.requests, out.objectives) == ("not_permitted", None)
    assert ch.statements("sli_minute") == []


@pytest.mark.asyncio
async def test_a_provider_failure_older_than_the_window_is_not_current(monkeypatch) -> None:
    provider_health.record_failure("classify", "caller_type_kept")
    _ch(monkeypatch)
    window_s = settings.ops_incidents_window_minutes * 60
    monkeypatch.setattr(
        provider_health,
        "status",
        lambda: {
            "degraded": True,
            "providers": {"classify": {"failing": True, "last_error_age_s": window_s + 1}},
        },
    )

    out = await _incidents()

    assert out.incidents == []


@pytest.mark.asyncio
async def test_a_failed_read_is_named_in_degraded_and_the_others_answer(monkeypatch) -> None:
    def _down(sql, params):
        raise server_error("Connection refused", code=210)

    readiness.register("migrations", lambda: readiness.result(False, "pending: 200_x.sql"))
    down = RecordingCH().on("loom.worker_status", _down).on("sli_minute", _down)
    down.on("loom.code_index_state", _down).on("loom.knowledge_source_stats", _down)
    down.on(NOTICE_READ, _down).on(PING, _down).install(monkeypatch)

    out = await _incidents()

    assert [(i.kind, i.subject) for i in out.incidents] == [
        ("readiness", "clickhouse"),
        ("readiness", "migrations"),
    ]
    assert out.requests == "unread"  # `ok` would not have covered the org's calls
    assert (out.sources.read, out.sources.failing, out.sources.sample) == ("unread", 0, [])
    notes = degradations.current()
    # The reads run side by side, so their notes land in no fixed order; each lands once.
    assert sorted(n.split(" (")[0] for n in notes) == [
        "ops.incidents: clickhouse_unread",
        "ops.incidents: requests_unread",
        "ops.incidents: source_contract_unread",
        "ops.incidents: sources_unread",
        "ops.incidents: workers_unread",
    ]
    assert "Connection refused" not in " ".join(notes)  # the kind, never the driver's text
    assert provider_health.status()["providers"] == {}  # Loom's own reads, not a provider


@pytest.mark.asyncio
async def test_a_clickhouse_outage_after_the_startup_gates_passed_is_an_incident(
    monkeypatch,
) -> None:
    """The `clickhouse` readiness check only gates startup: once it passed, ops.incidents'
    own ping lists the outage while /v1/health/ready keeps the replica in rotation."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server import boot, health
    from server.core.schema import status

    async def _current(**_: Any) -> dict[str, Any]:
        return {"pending": []}

    monkeypatch.setattr(status, "schema_status", _current)
    monkeypatch.setattr(boot, "SKIPPED_PENDING_MIGRATIONS", ())
    monkeypatch.setattr(boot, "SKIPPED_PG_MIGRATIONS", ())
    down = False

    def _answer(sql, params):
        if down:
            raise server_error("Connection refused", code=210)
        return UP

    ch = RecordingCH().on("", _answer).install(monkeypatch)
    boot.register_readiness_checks(ch)
    gates = {n: e for n, e in readiness._CHECKS.items() if e.startup}
    assert sorted(gates) == ["clickhouse", "migrations"]
    monkeypatch.setattr(readiness, "_CHECKS", gates)
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(readiness, "time", clock)  # incidents' ping cache keeps the real clock
    await readiness.run_startup_gates()
    down = True  # the gates read this same client
    clock.advance(10)  # past the gates' TTL: a 200 below comes from the passed gate

    out = await _incidents()

    got = [(i.kind, i.subject, i.severity) for i in out.incidents]
    assert (out.status, got) == ("degraded", [("readiness", "clickhouse", "error")])
    assert "ops.incidents: clickhouse_unread" in [n.split(" (")[0] for n in degradations.current()]
    app = FastAPI()
    health.attach(app)
    assert TestClient(app).get("/v1/health/ready").status_code == 200


@pytest.mark.asyncio
async def test_a_gate_not_yet_passed_and_a_failed_ping_list_clickhouse_once(
    monkeypatch,
) -> None:
    def _down(sql, params):
        raise server_error("Connection refused", code=210)

    readiness.register(
        "clickhouse", lambda: readiness.result(False, "NetworkError"), ttl_s=2.0, startup=True
    )
    RecordingCH().on("", _down).install(monkeypatch)

    out = await _incidents()

    assert [(i.kind, i.subject) for i in out.incidents] == [("readiness", "clickhouse")]
    assert out.incidents[0].detail == "NetworkError"  # the gate's own reason


@pytest.mark.asyncio
async def test_polls_within_the_ttl_share_one_read_and_a_cached_failure_is_still_named(
    monkeypatch,
) -> None:
    def _down(sql, params):
        raise server_error("Connection refused", code=210)

    ch = RecordingCH().on("loom.worker_status", _down).on("sli_minute", [])
    ch.on("loom.code_index_state", []).on("loom.knowledge_source_stats", [])
    ch.on(PING, UP).install(monkeypatch)

    await _incidents()
    degradations.begin()  # the next poll is another request
    await _incidents()
    await _incidents(org="other", auth=_token(org="other", roles=(Role.ORG_ADMIN,)))

    assert len(ch.statements("loom.worker_status")) == 1
    assert len(ch.statements(PING)) == 1
    assert [s.params["org"] for s in ch.statements("sli_minute")] == ["acme", "other"]
    assert [n.split(" (")[0] for n in degradations.current()] == ["ops.incidents: workers_unread"]


@pytest.mark.asyncio
async def test_polls_that_arrive_while_a_read_is_in_flight_wait_for_it(monkeypatch) -> None:
    """A stalled store: concurrent polls share each read in flight, so they
    do not multiply the reads while ClickHouse is slow."""
    from server.insights.store import ops as ops_store
    from server.knowledge.store import sources as sources_store
    from server.workers import status_store

    calls: list[str] = []

    async def _slow(source: str) -> Any:
        calls.append(source)
        await asyncio.sleep(0.05)
        return True if source == "ping" else (0, []) if source == "sources" else []

    monkeypatch.setattr(status_store, "failing_streaks", lambda *a, **k: _slow("workers"))
    monkeypatch.setattr(ops_store, "request_errors_by_class", lambda *a, **k: _slow("requests"))
    monkeypatch.setattr(ops_store, "request_objectives", lambda *a, **k: _slow("requests"))
    monkeypatch.setattr(sources_store, "failing_sources", lambda *a, **k: _slow("sources"))
    monkeypatch.setattr(ops_store, "ping", lambda *a, **k: _slow("ping"))
    set_current_auth(ORG_WIDE)
    try:
        polls = [handle_ops_incidents(OpsIncidentsInput(org="acme")) for _ in range(8)]
        outs = await asyncio.gather(*polls)
    finally:
        set_current_auth(None)

    assert sorted(calls) == ["ping", "requests", "sources", "workers"]
    assert [o.status for o in outs] == ["ok"] * 8


@pytest.mark.asyncio
async def test_only_a_caller_that_reads_the_org_whole_reads_its_request_counts(
    monkeypatch,
) -> None:
    """The rollup keeps no namespace or user: a member's `*` token, an org admin's
    third-party client session narrowed to some namespaces (no org admin reach), an org
    admin pinned to one user, an org admin's token that carries a role per
    namespace, a token an org admin delegated (capped at admin, since `org_admin` is never
    delegated, flat or per namespace), a `*` token that carries `org_admin` and a creator
    (minted by hand), an org-wide token that names no org, and no token where one is
    required read no counts, and each answer says so in `requests`."""
    import time

    from server.auth.delegation import delegate
    from server.auth.jwt import verify_token

    ch = _ch(monkeypatch, sli=[_calls("code", 1618, 1618)])
    admin = (Role.ORG_ADMIN,)
    parent = _token(roles=admin, token_id="tok-1", issued_at=int(time.time()))
    minted = await delegate(
        parent,
        org="acme",
        requested={"*": None},
        scoped=False,
        ttl_seconds=None,
        is_service_account=True,
    )
    child = verify_token(minted.mint("sa:bot"))
    assert child.namespaces == ("*",) and child.roles == (Role.ADMIN,)
    # A per-namespace child takes its creator's grant on each namespace it names.
    ch.on("loom.namespace_grants", [{"role": "admin"}]).on("loom.namespaces", [])
    minted = await delegate(
        parent,
        org="acme",
        requested={"team": None, "ops": None},
        scoped=True,
        ttl_seconds=None,
        is_service_account=True,
    )
    per_namespace = verify_token(minted.mint("sa:bot2"))
    assert per_namespace.has_ns_roles() and per_namespace.best_ns_role() == Role.ADMIN

    outs = [
        await _incidents(auth=_token()),  # a member
        await _incidents(auth=child),
        await _incidents(auth=per_namespace),
        await _incidents(auth=_token(roles=admin, creator="human:carol")),
        await _incidents(auth=_token(namespaces=("team",), roles=admin, session_id="s1")),
        await _incidents(auth=_token(roles=admin, ns_roles=(("team", "viewer"),))),
        await _incidents(auth=_token(roles=admin, read_scope="own_user", read_user_id="ada")),
        await _incidents(org="*", auth=_token(org="*", roles=admin)),
        await _incidents(org="", auth=_token(org="*", roles=admin)),
        await _incidents(auth=None),
    ]

    assert ch.statements("sli_minute") == ch.statements("loom.code_index_state") == []
    assert [(o.incidents, o.requests) for o in outs] == [([], "not_permitted")] * len(outs)
    assert [o.sources.read for o in outs] == ["not_permitted"] * len(outs)
    assert degradations.current() == []
    whole = await _incidents()
    assert [i.subject for i in whole.incidents] == ["code"] and whole.requests == "read"
    assert whole.sources.read == "read"


@pytest.mark.asyncio
async def test_an_org_admin_with_a_restricted_namespace_hidden_reads_no_counts(
    monkeypatch,
) -> None:
    """The counts would include a restricted namespace the admin holds no grant for; when
    the restricted set, or a restricted namespace's grant, cannot be read, none are read
    and the answer says so."""
    ch = _ch(monkeypatch, sli=[_calls("code", 1618, 1618)])
    hidden = AsyncMock(return_value=(["code-secret"], False))
    monkeypatch.setattr("server.auth.context.restricted_hidden", hidden)

    out = await _incidents()
    assert (out.incidents, out.requests, out.sources.read) == ([], "not_permitted", "not_permitted")
    assert degradations.current() == []
    hidden.return_value = (["*"], False)
    out = await _incidents()
    assert (out.incidents, out.requests, out.sources.read) == ([], "unread", "unread")
    assert degradations.current() == [
        "ops.incidents: requests_unread (ClassificationUnavailable)",
        "ops.incidents: sources_unread (ClassificationUnavailable)",
        "ops.incidents: source_contract_unread (ClassificationUnavailable)",
    ]

    degradations.begin()
    hidden.return_value = (["code-secret"], True)  # its grant could not be read
    out = await _incidents()
    assert (out.incidents, out.requests, out.sources.read) == ([], "unread", "unread")

    # A platform administrator's repository read checks the org's tenancy: a cell that
    # cannot tell, or another cell's org, reads no counts and the other sources answer.
    for refused, kind in (
        (BackendUnavailableError("tenancy unread"), "BACKEND_UNAVAILABLE"),
        (WrongCellError("acme", cell="b"), "WRONG_CELL"),
    ):
        degradations.begin()
        hidden.side_effect = refused
        out = await _incidents()
        assert (out.incidents, out.requests, out.sources.read) == ([], "unread", "unread")
        assert degradations.current() == [
            f"ops.incidents: requests_unread ({kind})",
            f"ops.incidents: sources_unread ({kind})",
            f"ops.incidents: source_contract_unread ({kind})",
        ]
    hidden.side_effect = None
    assert ch.statements("sli_minute") == ch.statements("loom.code_index_state") == []


@pytest.mark.asyncio
async def test_an_org_admin_reading_by_its_reach_reads_counts_only_with_no_repository_hidden(
    monkeypatch,
) -> None:
    """An org admin signed in itself reads the org whole by its reach, which covers no
    repository: the counts would include a repository it cannot read, so with one hidden
    none are read; an unread registry is `unread`, named in `degraded`; with none hidden
    the counts are read."""
    ch = _ch(monkeypatch, sli=[_calls("code", 1618, 1618)])
    repositories = AsyncMock(return_value=["code-closed"])
    monkeypatch.setattr("server.auth.context.repositories_hidden", repositories)
    own = _token(namespaces=("team",), roles=(Role.ORG_ADMIN,), subject="ann")

    out = await _incidents(auth=own)
    assert (out.incidents, out.requests, out.sources.read) == ([], "not_permitted", "not_permitted")
    assert degradations.current() == []
    assert ch.statements("sli_minute") == ch.statements("loom.code_index_state") == []

    repositories.return_value = ["*"]  # the repository registry is unread
    out = await _incidents(auth=own)
    assert (out.incidents, out.requests, out.sources.read) == ([], "unread", "unread")
    assert degradations.current() == [
        "ops.incidents: requests_unread (ClassificationUnavailable)",
        "ops.incidents: sources_unread (ClassificationUnavailable)",
        "ops.incidents: source_contract_unread (ClassificationUnavailable)",
    ]
    assert ch.statements("sli_minute") == ch.statements("loom.code_index_state") == []

    degradations.begin()
    repositories.return_value = []
    out = await _incidents(auth=own)
    assert [i.subject for i in out.incidents] == ["code"] and out.requests == "read"
    assert out.sources.read == "read"
    assert [call.args[1] for call in repositories.await_args_list] == ["acme"] * 3


# What the sources statement answers: the sample, each row with the total.
_FAILING = [
    {"namespace": "team", "source_name": "decks", "status": "credential_invalid", "failing": 7},
    {"namespace": "ops", "source_name": "runbooks", "status": "rate_limited", "failing": 7},
]


@pytest.mark.asyncio
async def test_the_callers_org_failing_sources_are_listed_and_never_degrade_status(
    monkeypatch,
) -> None:
    """A tenant's revoked credential is the tenant's to fix: `sources` names the org's
    failing sources and `status` stays Loom's own health."""
    ch = _ch(monkeypatch, sources=_FAILING)

    out = await _incidents()

    assert (out.status, out.incidents) == ("ok", [])
    assert out.sources.read == "read" and out.sources.failing == 7
    assert [(s.namespace, s.name, s.status) for s in out.sources.sample] == [
        ("team", "decks", "credential_invalid"),
        ("ops", "runbooks", "rate_limited"),
    ]
    (read,) = ch.statements(FAILING_READ)
    assert read.params["org"] == "acme"  # the caller's org, never another
    assert read.params["limit"] == incidents.MAX_SOURCE_SAMPLE == 5
    assert degradations.current() == []


@pytest.mark.asyncio
async def test_no_failing_source_reads_zero(monkeypatch) -> None:
    _ch(monkeypatch)

    out = await _incidents()

    assert (out.sources.read, out.sources.failing, out.sources.sample) == ("read", 0, [])


@pytest.mark.asyncio
async def test_each_org_reads_its_own_sources_once_per_ttl(monkeypatch) -> None:
    ch = _ch(monkeypatch, sources=_FAILING)

    await _incidents()
    await _incidents()
    other = await _incidents(org="other", auth=_token(org="other", roles=(Role.ORG_ADMIN,)))

    assert [s.params["org"] for s in ch.statements(FAILING_READ)] == ["acme", "other"]
    assert [s.params["org"] for s in ch.statements(NOTICE_READ)] == ["acme", "other"]
    assert other.sources.failing == 7  # the route answers every org alike here


_WAITING = [
    {
        "namespace": "team",
        "source_name": "chat",
        "channel_id": "C0100",
        "channel_name": "eng-web",
        "waiting_since": "2026-12-01T09:00:00+00:00",
        "waiting": 2,
    },
    {
        "namespace": "ops",
        "source_name": "alerts",
        "channel_id": "C0200",
        "channel_name": "",
        "waiting_since": "2026-12-02T10:30:00+00:00",
        "waiting": 2,
    },
]

_NOW = datetime(2026, 12, 10, 12, 0, 30, 250, tzinfo=UTC)


@pytest.mark.asyncio
async def test_channels_waiting_past_the_bound_are_listed_and_never_degrade_status(
    monkeypatch,
) -> None:
    """A Slack source whose followed channel waits for its notice past the bound is the
    org's to settle: `sources` counts and names those sources, the longest waiting first,
    and `status` stays Loom's own health."""
    monkeypatch.setattr(incidents, "utc_now", lambda: _NOW)
    ch = _ch(monkeypatch, sources=_FAILING, waiting=_WAITING)

    out = await _incidents()

    assert (out.status, out.incidents, out.sources.read) == ("ok", [], "read")
    assert out.sources.failing == 7 and out.sources.notice_waiting == 2
    assert [s.model_dump() for s in out.sources.notice_waiting_sample] == [
        {
            "namespace": "team",
            "name": "chat",
            "channel_id": "C0100",
            "channel_name": "eng-web",
            "waiting_since": "2026-12-01T09:00:00+00:00",
            "status": "source_notice_waiting",
        },
        {
            "namespace": "ops",
            "name": "alerts",
            "channel_id": "C0200",
            "channel_name": "",
            "waiting_since": "2026-12-02T10:30:00+00:00",
            "status": "source_notice_waiting",
        },
    ]
    (read,) = ch.statements(NOTICE_READ)
    assert read.params["org"] == "acme"
    assert read.params["limit"] == incidents.MAX_SOURCE_SAMPLE
    # Three days before now, to the second, as the sync state writes `since`.
    assert read.params["cutoff"] == "2026-12-07T12:00:30+00:00"
    assert degradations.current() == []


@pytest.mark.asyncio
async def test_the_waiting_bound_is_the_live_setting_read_at_each_read(monkeypatch) -> None:
    monkeypatch.setattr(incidents, "utc_now", lambda: _NOW)
    monkeypatch.setattr(settings, "knowledge_source_pending_notice_incident_days", 5)
    ch = _ch(monkeypatch)

    out = await _incidents()
    incidents._cache.clear()
    monkeypatch.setattr(settings, "knowledge_source_pending_notice_incident_days", 1)
    await _incidents()

    assert (out.sources.notice_waiting, out.sources.notice_waiting_sample) == (0, [])
    assert [s.params["cutoff"] for s in ch.statements(NOTICE_READ)] == [
        "2026-12-05T12:00:30+00:00",
        "2026-12-09T12:00:30+00:00",
    ]


@pytest.mark.asyncio
async def test_a_failed_waiting_read_leaves_the_sources_unread(monkeypatch) -> None:
    """The failing count alone would read as complete: a failed waiting read answers the
    sources `unread`, named in `degraded`, never a partial answer."""

    def _down(sql, params):
        raise server_error("Connection refused", code=210)

    ch = RecordingCH().on("loom.worker_status", []).on("sli_minute", []).on(NOTICE_READ, _down)
    ch.on("loom.code_index_state", _FAILING).on("loom.knowledge_source_stats", [])
    ch.on(PING, UP).install(monkeypatch)

    out = await _incidents()

    assert (out.sources.read, out.sources.failing, out.sources.notice_waiting) == ("unread", 0, 0)
    assert out.sources.sample == [] and out.sources.notice_waiting_sample == []
    assert [n.split(" (")[0] for n in degradations.current()] == ["ops.incidents: sources_unread"]


def _usage(monkeypatch: pytest.MonkeyPatch, documents: int, repos: int = 0) -> AsyncMock:
    """The org's counted documents and its repository indexes; the counts read."""
    counts = AsyncMock(return_value={("acme", "documents"): documents})
    monkeypatch.setattr(org_quota, "counted_usages", counts)
    monkeypatch.setattr(repo_registry, "active_counts", AsyncMock(return_value={"acme": repos}))
    return counts


@pytest.mark.asyncio
async def test_an_org_near_a_limit_lists_a_quota_warning_with_its_share_and_no_count(
    monkeypatch, mode
) -> None:
    """Under the Postgres authority, 85% of the documents limit is a warning any viewer of
    the org reads; its detail names the share, never the count or the limit. A
    ClickHouse-only deployment holds no org to that limit and lists nothing."""
    _ch(monkeypatch)
    _usage(monkeypatch, 850)
    org_quota.set_limit("acme", "documents", 1000)

    out = await _incidents(auth=_token())

    quota = [i for i in out.incidents if i.kind == "quota"]
    if mode == "clickhouse":
        assert quota == [] and out.status == "ok"
        return
    assert [(i.subject, i.severity, i.detail) for i in quota] == [
        ("documents", "warn", "85% of the org's documents limit")
    ]
    assert out.status == "degraded"
    assert "850" not in quota[0].detail and "1000" not in quota[0].detail
    assert degradations.current() == []


@pytest.mark.asyncio
async def test_an_org_at_a_limit_lists_a_quota_error_and_the_repository_limit_holds_in_both_modes(
    monkeypatch, mode
) -> None:
    _ch(monkeypatch)
    _usage(monkeypatch, 1000, repos=17)
    org_quota.set_limit("acme", "documents", 1000)
    org_quota.set_limit("acme", "code_repos", 20)

    out = await _incidents()

    quota = [(i.subject, i.severity, i.detail) for i in out.incidents if i.kind == "quota"]
    repos = ("code_repos", "warn", "85% of the org's code_repos limit")
    if mode == "clickhouse":
        assert quota == [repos]
    else:
        assert quota == [("documents", "error", "100% of the org's documents limit"), repos]


@pytest.mark.asyncio
async def test_another_orgs_call_reads_its_own_usage_and_lists_no_quota(monkeypatch) -> None:
    """The read is cached per org: a call of another org within the TTL reads that org's
    usage and is never served the first org's incident."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "org_default_max_documents", 1000)
    _ch(monkeypatch)
    counts = _usage(monkeypatch, 900)

    acme = await _incidents()
    other = await _incidents(org="other", auth=_token(org="other"))
    again = await _incidents()

    assert [i.kind for i in acme.incidents] == ["quota"] == [i.kind for i in again.incidents]
    assert other.incidents == []
    assert [c.args for c in counts.await_args_list] == [(["acme"],), (["other"],)]


@pytest.mark.asyncio
async def test_a_unit_whose_limit_is_0_is_not_read(monkeypatch) -> None:
    """No memories or documents limit and a repository limit of 0: neither count is read
    (an empty list of orgs sends no statement)."""
    monkeypatch.setattr(settings, "code_self_service_max_repos", 0)
    _ch(monkeypatch)
    counts = _usage(monkeypatch, 900, repos=5)

    out = await _incidents()

    assert out.incidents == []
    counts.assert_awaited_once_with([])
    repo_registry.active_counts.assert_awaited_once_with([])


@pytest.mark.asyncio
async def test_an_unread_usage_lists_no_quota_and_is_named_in_degraded(monkeypatch) -> None:
    _ch(monkeypatch)
    org_quota.set_limit("acme", "documents", 1000)
    monkeypatch.setattr(
        org_quota, "counted_usages", AsyncMock(side_effect=BackendUnavailableError("down"))
    )

    out = await _incidents()

    assert out.incidents == []
    assert [n.split(" (")[0] for n in degradations.current()] == ["ops.incidents: quota_unread"]


@pytest.mark.asyncio
async def test_an_org_wide_token_naming_no_org_reads_no_usage(monkeypatch) -> None:
    _ch(monkeypatch)
    counts = _usage(monkeypatch, 900)

    await _incidents(org="*")

    counts.assert_not_awaited()


@pytest.mark.asyncio
async def test_each_read_carries_the_readiness_bound_to_clickhouse(monkeypatch) -> None:
    """A read past the bound stops on the server too, so a poll after its cached
    failure never runs beside the statement the last one left."""
    from server.core.ch import statement_timeout_var

    seen: dict[str, float] = {}

    def _at(name: str, rows: list[dict[str, Any]]):
        def answer(sql, params):
            seen[name] = statement_timeout_var.get()
            return rows

        return answer

    ch = (
        RecordingCH()
        .on("loom.worker_status", _at("workers", []))
        .on("sli_minute", _at("requests", []))
    )
    ch.on("loom.code_index_state", _at("sources", _FAILING)).on(PING, _at("ping", UP))
    ch.on("loom.knowledge_source_stats", _at("contract", []))
    ch.install(monkeypatch)

    await _incidents()

    bound = settings.readiness_check_timeout_s
    assert seen == {
        "workers": bound,
        "requests": bound,
        "sources": bound,
        "contract": bound,
        "ping": bound,
    }


@pytest.mark.asyncio
async def test_a_sources_read_serves_a_minute_whether_it_answered_or_failed(
    monkeypatch,
) -> None:
    """A source's sync state changes once a pass, and each read parses every one of the
    org's states: a read serves a minute, a failed one too, so a read slower than the
    bound is not started again every few seconds."""
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(ttl_cache, "time", clock)  # not time.monotonic: asyncio.timeout reads that
    reads: list[float] = []

    def _sources(sql, params):
        reads.append(clock.t)
        if len(reads) == 1:
            raise server_error("Connection refused", code=210)
        return _FAILING

    ch = RecordingCH().on("loom.worker_status", []).on("sli_minute", []).on(NOTICE_READ, [])
    ch.on("loom.code_index_state", _sources).on("loom.knowledge_source_stats", [])
    ch.on(PING, UP).install(monkeypatch)

    for step in (0, 6, 50, 11, 6, 53, 1):
        clock.advance(step)
        await _incidents()

    assert reads == [1000.0, 1067.0, 1127.0]


@pytest.mark.asyncio
async def test_a_collection_the_caller_holds_no_grant_for_is_left_out(monkeypatch) -> None:
    """An org admin reaches a collection only through a grant, so the sources of the
    others are neither counted nor named; a platform admin reads every collection. A
    caller is never served the read of a wider reach: one with the same reach shares it."""
    monkeypatch.setattr("server.auth.sharing.readable", AsyncMock(return_value=["col-board"]))
    ch = _ch(monkeypatch, sources=_FAILING)

    await _incidents()
    # The same subject as a platform admin reaches every collection: its own read.
    await _incidents(auth=_token(roles=(Role.PLATFORM_ADMIN,)))
    # Another org admin with the same reach shares the first read.
    await _incidents(auth=_token(roles=(Role.ORG_ADMIN,), subject="other-admin"))

    admin, platform = ch.statements(FAILING_READ)
    notice_admin, notice_platform = ch.statements(NOTICE_READ)
    assert notice_admin.params["col_readable"] == ["col-board"]
    assert "col_prefix" not in notice_platform.params
    assert (admin.params["col_prefix"], admin.params["col_readable"]) == ("col-", ["col-board"])
    assert "startsWith(namespace, {col_prefix:String})" in admin.sql
    assert "col_prefix" not in platform.params and "col_prefix" not in platform.sql


@pytest.mark.asyncio
async def test_the_analyzer_corpus_runs_the_sources_scope_the_builder_makes(monkeypatch) -> None:
    """The analyzer corpus EXPLAINs the sources statement with a copied org admin scope;
    it must be the fragment `collection_clause` builds."""
    from server.auth.context import collection_clause
    from tests.analyzer.cases.workers import SOURCES_SCOPE, SOURCES_SCOPE_PARAMS

    monkeypatch.setattr("server.auth.sharing.readable", AsyncMock(return_value=["col-board"]))
    set_current_auth(ORG_WIDE)
    try:
        assert await collection_clause("acme") == (SOURCES_SCOPE, SOURCES_SCOPE_PARAMS)
    finally:
        set_current_auth(None)


@pytest.mark.asyncio
async def test_org_admins_with_the_same_grants_share_a_read_whatever_their_own_collection(
    monkeypatch,
) -> None:
    """A person's own collection holds no source (`place_refusal`), so it neither keys
    the read nor joins the statement: each admin reaching it does not add a read."""

    async def readable(auth, org):
        return sorted(["col-board", personal_name(org, auth.subject)])

    monkeypatch.setattr("server.auth.sharing.readable", readable)
    ch = _ch(monkeypatch, sources=_FAILING)

    await _incidents()
    await _incidents(auth=_token(roles=(Role.ORG_ADMIN,), subject="other-admin"))

    (read,) = ch.statements(FAILING_READ)
    assert read.params["col_readable"] == ["col-board"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "down",
    [RuntimeError("tree unread"), BackendUnavailableError("tree unread")],
    ids=["unread", "backend"],
)
async def test_an_unread_collection_reach_answers_unread(monkeypatch, down) -> None:
    """The collection tree or a grant cannot be read: `sharing.readable` answers no shared
    collection, or the outage, and the sources are unread rather than a narrower count."""
    from server.auth import sharing

    monkeypatch.setattr(sharing, "readable", _READABLE)
    monkeypatch.setattr(sharing, "tree", AsyncMock(side_effect=down))
    ch = _ch(monkeypatch, sources=_FAILING)

    out = await _incidents()

    assert (out.sources.read, out.sources.failing, out.sources.sample) == ("unread", 0, [])
    assert ch.statements("loom.code_index_state") == []
    assert ch.statements("loom.knowledge_source_stats") == []
    assert [n.split(" (")[0] for n in degradations.current()] == [
        "ops.incidents: sources_unread",
        "ops.incidents: source_contract_unread",
    ]


@pytest.mark.asyncio
async def test_a_collection_reach_slower_than_a_readiness_check_answers_unread(
    monkeypatch,
) -> None:
    """The reach is read before the sources, through the grant cache: it is cut at the
    same bound as the reads, so a slow grant store never holds the answer."""

    async def slow(auth: Any, org: str) -> list[str]:
        await asyncio.sleep(5)
        return []

    monkeypatch.setattr(sharing, "readable", slow)
    monkeypatch.setattr(settings, "readiness_check_timeout_s", 0.05)
    ch = _ch(monkeypatch, sources=_FAILING)

    out = await _incidents()

    assert (out.sources.read, out.sources.failing, out.sources.sample) == ("unread", 0, [])
    assert ch.statements("loom.code_index_state") == []
    assert ch.statements("loom.knowledge_source_stats") == []
    assert [n.split(" (")[0] for n in degradations.current()] == [
        "ops.incidents: sources_unread",
        "ops.incidents: source_contract_unread",
    ]


@pytest.mark.asyncio
async def test_a_member_reads_no_sources(monkeypatch) -> None:
    """A member's `*` token could hold no grant on a restricted namespace whose source
    fails: only a caller that reads the org whole reads them, as for `requests`."""
    ch = _ch(monkeypatch, sources=_FAILING)

    out = await _incidents(auth=_token())

    assert (out.sources.read, out.sources.failing, out.sources.sample) == ("not_permitted", 0, [])
    assert ch.statements("loom.code_index_state") == []


@pytest.mark.asyncio
async def test_an_unread_sources_read_answers_unread_and_is_named_in_degraded(
    monkeypatch,
) -> None:
    def _down(sql, params):
        raise server_error("Connection refused", code=210)

    ch = RecordingCH().on("loom.worker_status", []).on("sli_minute", [])
    ch.on("loom.code_index_state", _down).on("loom.knowledge_source_stats", [])
    ch.on(PING, UP).install(monkeypatch)

    out = await _incidents()

    assert (out.status, out.requests) == ("ok", "read")
    assert (out.sources.read, out.sources.failing, out.sources.sample) == ("unread", 0, [])
    assert [n.split(" (")[0] for n in degradations.current()] == ["ops.incidents: sources_unread"]


def test_any_viewer_polls_it_and_it_reads_no_namespace() -> None:
    op = OPERATIONS_BY_NAME["ops.incidents"]
    assert op.required_role == Role.VIEWER and op.read_only
    assert op.deployment_scoped and op.skip_namespace_authz


@pytest.fixture
def transports(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The real op's flags and role gate on both transports, with a handler that only
    records the org it ran for."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    import server.auth.bearer as bearer_mod
    import server.transport.mcp as mcp
    import server.transport.mcp_call as mcp_call
    import server.transport.mcp_outcome as mcp_outcome
    from server.transport import http as http_mod
    from server.transport import mcp_tools

    tokens = {
        "acme": _token(),
        "acme-team": _token(namespaces=("team",)),
        "acme-admin": ORG_WIDE,
    }
    ran: list[str] = []

    async def _handler(inp: OpsIncidentsInput) -> OpsIncidentsOutput:
        ran.append(inp.org)
        return await handle_ops_incidents(inp)

    def _verify(token: str, *, secret: str | None = None) -> AuthInfo:
        if token not in tokens:
            raise TokenError("bad token")
        return tokens[token]

    async def _noop(*_a: Any, **_k: Any) -> None:
        return None

    op = replace(OPERATIONS_BY_NAME["ops.incidents"], handler=_handler)
    monkeypatch.setattr("server.transport.gates.admitted", _noop)
    monkeypatch.setattr("server.auth.personal_namespace.ensure_personal_namespace_cached", _noop)
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "mcp_auth_mode", "required")
    monkeypatch.setattr(settings, "oauth_enabled", False)
    monkeypatch.setattr(settings, "identity_provider", "", raising=False)
    monkeypatch.setattr(bearer_mod, "authenticate_token", AsyncMock(side_effect=_verify))
    monkeypatch.setattr("server.auth.jwt.verify_token", _verify)
    monkeypatch.setattr(http_mod, "ALL_OPERATIONS", [op])
    monkeypatch.setattr(http_mod, "_emit_event", lambda *a, **k: None)
    monkeypatch.setitem(mcp_call.TOOLS_BY_NAME, "loom_ops_incidents", op)
    monkeypatch.setattr(mcp_call, "_caller_defaults", _noop)
    monkeypatch.setattr(mcp_call, "_emit_mcp_event", lambda *a, **k: None)
    monkeypatch.setattr(mcp_outcome, "_emit_mcp_event", lambda *a, **k: None)
    monkeypatch.setattr(mcp_tools, "_emit_mcp_event", lambda *a, **k: None)
    http_app = FastAPI()
    http_app.include_router(http_mod.build_router())
    mcp_app = FastAPI()
    mcp.attach(mcp_app)
    _ch(monkeypatch)
    return {"http": TestClient(http_app), "mcp": TestClient(mcp_app), "ran": ran}


def _http(c: dict[str, Any], who: str, org: str) -> Any:
    return c["http"].post(
        "/v1/ops.incidents", json={"org": org}, headers={"Authorization": f"Bearer {who}"}
    )


def _mcp(c: dict[str, Any], who: str, org: str) -> dict[str, Any]:
    body = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "loom_ops_incidents", "arguments": {"org": org}},
    }
    r = c["mcp"].post("/mcp", json=body, headers={"Authorization": f"Bearer {who}"})
    assert r.status_code == 200, r.text
    return dict(r.json()["result"])


def test_a_token_of_one_org_naming_another_is_refused_on_both_transports(
    transports: dict[str, Any],
) -> None:
    for who in ("acme", "acme-team"):  # org-wide, and narrowed to one namespace
        r = _http(transports, who, "other")
        assert r.status_code == 403 and r.json()["detail"]["code"] == "AUTH_INSUFFICIENT", who
        out = _mcp(transports, who, "other")
        assert out["isError"] is True and out["structuredContent"]["code"] == "ORG_MISMATCH"
    assert transports["ran"] == []


def test_a_viewer_of_the_org_polls_it_on_both_transports_narrowed_or_not(
    transports: dict[str, Any],
) -> None:
    assert _http(transports, "acme", "acme").status_code == 200
    assert _mcp(transports, "acme-team", "acme")["isError"] is False
    assert transports["ran"] == ["acme", "acme"]


def test_a_body_without_org_polls_the_tokens_org(transports: dict[str, Any]) -> None:
    for who in ("acme", "acme-team"):
        r = transports["http"].post(
            "/v1/ops.incidents", json={}, headers={"Authorization": f"Bearer {who}"}
        )
        assert r.status_code == 200, r.text
    assert transports["ran"] == ["acme", "acme"]


def test_loom_op_reaches_it_and_every_answer_says_whether_the_counts_were_read(
    transports: dict[str, Any],
) -> None:
    """Off the default listing, a client reaches it through `loom_op`; a member's answer
    says its `ok` does not cover the org's calls, an org admin's that it does."""

    def _loom_op(who: str) -> dict[str, Any]:
        body = {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "loom_op",
                "arguments": {"op": "ops.incidents", "arguments": {"org": "acme"}},
            },
        }
        r = transports["mcp"].post("/mcp", json=body, headers={"Authorization": f"Bearer {who}"})
        assert r.status_code == 200, r.text
        return dict(r.json()["result"])

    member, admin = _loom_op("acme"), _loom_op("acme-admin")
    assert member["isError"] is False and admin["isError"] is False
    assert member["structuredContent"]["requests"] == "not_permitted"
    assert admin["structuredContent"]["requests"] == "read"
    assert _http(transports, "acme", "acme").json()["requests"] == "not_permitted"
    assert transports["ran"] == ["acme", "acme", "acme"]
