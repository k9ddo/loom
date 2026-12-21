"""`knowledge.source.list_org` over fakes of its reads: pages bound to (op, org, rows), each
row's state, last sync and bound as `sync_health.health_rows` judges them, the rate as
`rate_view` shows it to a namespace's admins alone, the error a namespace's readers are
shown, a page's state, budget and admin reads run at once and a read that fails the call
stops the others, a budget read that fails reads null, noted when a row would have shown a
rate, a live read that fails reads empty with a note, and a live page keeps one row per name
in the active namespaces. The Postgres page binds its key and the scope; the ClickHouse
statement is pinned in `test_knowledge_sources_ch_path`. CH-free."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import ValidationError as PydanticValidationError

from server.auth import authz, context
from server.auth.context import OrgScopeFilter
from server.auth.jwt import AuthInfo
from server.clients import _vendor
from server.core.errors import AuthInsufficientError, ValidationError
from server.core.read_envelope import Envelope, NextCall
from server.knowledge.api.models_source_health import (
    OrgLiveRow,
    SourceListOrgInput,
    SourceListOrgOutput,
)
from server.knowledge.api.models_sources import (
    DependencyHoldOut,
    FailedCountsOut,
    KnowledgeSourceDisabled,
)
from server.knowledge.app import source_health, sync_health
from server.knowledge.app.sync_health import RateState
from server.knowledge.domain.sources import MIRRORED_ACCESS, KnowledgeSource
from server.knowledge.store import sources as store
from server.live.app import broker
from server.live.app.broker import LiveLegState
from server.observability import degradations
from server.operations.base import Role

ORG = "acme"
NOW = datetime.now(UTC).replace(microsecond=0)
_SCOPE = OrgScopeFilter(accessible=True, where=" AND namespace != 'hidden'", params={})


def _source(namespace: str, name: str, **over: Any) -> KnowledgeSource:
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": namespace,
        "name": name,
        "kind": "gdrive",
        "source_id": f"{namespace}/{name}",
    }
    return KnowledgeSource(**{**fields, **over})


def _state(status: str, synced: datetime, error: str = "") -> dict[str, str]:
    detail = {"status": status, "last_synced_at": synced.isoformat(), "error": error}
    return {"state_value": "", "detail": json.dumps(detail)}


class World:
    """The handler's reads, recorded."""

    def __init__(self) -> None:
        self.sources: list[KnowledgeSource] = []
        self.states: dict[tuple[str, str], dict[str, str]] = {}
        self.rates: dict[str, RateState] | Exception = {}
        self.admins: set[str] = set()
        self.legs: list[LiveLegState] | Exception = []
        self.inactive: set[str] = set()
        self.auth: AuthInfo | None = None
        self.calls: dict[str, int] = {"states": 0, "rates": 0}
        # The sources whose budgets were read.
        self.rated: list[str] = []
        self.checking = 0
        self.overlapped = False
        # The reads of a synced page under way at once, at their most.
        self.reading: set[str] = set()
        self.most: set[str] = set()

    async def _read(self, name: str) -> None:
        self.reading.add(name)
        await asyncio.sleep(0)
        if len(self.reading) > len(self.most):
            self.most = set(self.reading)
        await asyncio.sleep(0)
        self.reading.discard(name)

    async def page(
        self, org: str, scope: Any, after: tuple[str, str], *, limit: int
    ) -> list[KnowledgeSource]:
        assert (org, scope) == (ORG, _SCOPE)
        ordered = sorted(self.sources, key=lambda s: (s.namespace, s.name))
        return [s for s in ordered if (s.namespace, s.name) > after][:limit]

    async def states_of(
        self, org: str, sources: dict[tuple[str, str], str]
    ) -> dict[tuple[str, str], dict[str, str]]:
        self.calls["states"] += 1
        await self._read("states")
        return {k: v for k, v in self.states.items() if k in sources}

    async def rate_states(self, org: str, sources: Any) -> dict[str, RateState]:
        self.calls["rates"] += 1
        self.rated += [s.source_id for s in sources]
        await self._read("rates")
        if isinstance(self.rates, Exception):
            raise self.rates
        return {s.source_id: self.rates[s.source_id] for s in sources if s.source_id in self.rates}

    async def row_in_scope(
        self, org: str, namespace: str, role: Role, *, hides_answer: bool = True
    ) -> bool:
        assert role == Role.ADMIN and not hides_answer
        await self._read(f"admin:{namespace}")
        self.checking += 1
        await asyncio.sleep(0)
        self.overlapped |= self.checking > 1
        await asyncio.sleep(0)
        self.checking -= 1
        return namespace in self.admins

    async def leg_states(self, org: str, namespaces: Any) -> list[LiveLegState]:
        assert (org, namespaces) == (ORG, None)
        if isinstance(self.legs, Exception):
            raise self.legs
        return self.legs

    async def admitted(self, scope: Any, names: Any) -> list[str]:
        return sorted(n for n in set(names) if n != "hidden")

    async def inactive_namespaces(self, pairs: list[tuple[str, str]]) -> set[tuple[str, str]]:
        return {(org, ns) for org, ns in pairs if org == ORG and ns in self.inactive}

    async def org_scope(self, org: str) -> OrgScopeFilter:
        return _SCOPE


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    w = World()
    monkeypatch.setattr(store, "org_sources_page", w.page)
    monkeypatch.setattr(store, "read_states_of", w.states_of)
    monkeypatch.setattr(sync_health, "rate_states", w.rate_states)
    monkeypatch.setattr(authz, "row_in_scope", w.row_in_scope)
    monkeypatch.setattr(context, "resolve_org_scope", w.org_scope)
    monkeypatch.setattr(context, "current_auth", lambda: w.auth)
    monkeypatch.setattr(context, "admitted", w.admitted)
    monkeypatch.setattr(store, "inactive_namespaces", w.inactive_namespaces)
    monkeypatch.setattr(broker, "leg_states", w.leg_states)
    # The handler's clock is the one the rows are written against: a pause two minutes
    # ahead stays ahead however long after import the test runs.
    monkeypatch.setattr(source_health, "utc_now", lambda: NOW)
    degradations.begin()
    return w


async def _list(**body: Any) -> SourceListOrgOutput:
    return await source_health.handle_knowledge_source_list_org(SourceListOrgInput(org=ORG, **body))


def _leg(namespace: str, name: str, **over: Any) -> LiveLegState:
    fields: dict[str, Any] = {
        "namespace": namespace,
        "source_name": name,
        "engine": "clickhouse",
        "breaker": "closed",
        "opened_at": None,
        "outcomes_24h": {"searched": 3},
        "in_flight": None,
        "org_cap": 8,
    }
    return LiveLegState(**{**fields, **over})


async def test_pages_follow_their_cursor_to_the_last(world: World) -> None:
    world.sources = [_source(ns, n) for ns, n in [("b", "x"), ("a", "y"), ("a", "x"), ("c", "z")]]
    world.sources.append(_source("b", "a"))
    seen: list[tuple[str, str]] = []
    out = await _list(page_size=2)
    pages = 1
    while True:
        seen += [(r.namespace, r.name) for r in out.sources]
        if out.next is None:
            break
        assert isinstance(out.next, NextCall) and out.next.op == "knowledge.source.list_org"
        assert out.next.arguments == {
            "org": ORG,
            "rows": "synced",
            "page_size": 2,
            "cursor": out.next.arguments["cursor"],
        }
        out = await _list(**{k: v for k, v in out.next.arguments.items() if k != "org"})
        pages += 1
    assert pages == 3
    assert seen == [("a", "x"), ("a", "y"), ("b", "a"), ("b", "x"), ("c", "z")]


async def test_a_cursor_reads_back_only_for_its_org_and_rows(world: World) -> None:
    world.sources = [_source("a", "x"), _source("a", "y")]
    world.legs = [_leg("a", "x"), _leg("a", "y")]
    synced = await _list(page_size=1)
    live = await _list(rows="live", page_size=1)
    assert synced.next is not None and live.next is not None
    with pytest.raises(ValidationError):
        await _list(rows="synced", cursor=live.next.arguments["cursor"])
    with pytest.raises(ValidationError):
        await source_health.handle_knowledge_source_list_org(
            SourceListOrgInput(org="other", cursor=synced.next.arguments["cursor"])
        )


def test_a_page_holds_at_most_200_rows() -> None:
    assert SourceListOrgInput(org=ORG, page_size=200).page_size == 200
    with pytest.raises(PydanticValidationError):
        SourceListOrgInput(org=ORG, page_size=201)


async def test_row_health_is_health_rows_and_its_rate_is_rate_view(world: World) -> None:
    recent, old = NOW - timedelta(minutes=10), NOW - timedelta(hours=6)
    world.sources = [
        _source("a", "current"),
        _source("a", "behind"),
        _source("a", "failing"),
        _source("a", "paused"),
        _source("a", "worker", credential_mode="worker", worker_subject="sa:bot"),
        _source("b", "mirrored", access=MIRRORED_ACCESS),
    ]
    world.states = {
        ("a", "current"): _state("ok", recent),
        ("a", "behind"): _state("ok", old),
        ("a", "failing"): _state("failed", recent, "token expired"),
        ("a", "paused"): _state("rate_limited", recent),
        ("a", "worker"): _state("ok", recent),
        ("b", "mirrored"): _state("failed", recent, "the mirror's item 7 is gone"),
    }
    pause = RateState(1.0, None, 1.0, NOW + timedelta(seconds=120), 2)
    world.rates = {"a/paused": pause, "a/current": RateState(2.0, 0.5, 0.5, None, 0)}
    world.admins = {"a"}
    out = await _list()
    expected = sync_health.health_rows(
        world.sources, world.states, {"a/paused": pause.paused_until}, NOW
    )
    rows = {r.name: r for r in out.sources}
    for s in world.sources:
        row, h = rows[s.name], expected[s.source_id]
        assert (row.state, row.last_synced_at, row.lag_bound_s) == (
            h.state,
            h.last_synced_at,
            h.lag_bound_s,
        ), s.name
    assert rows["paused"].state == "paused" and rows["behind"].state == "behind"
    assert rows["paused"].rate == sync_health.rate_view(pause, now=NOW)
    assert rows["paused"].rate is not None and rows["paused"].rate.paused_until
    assert rows["current"].rate is not None and rows["current"].rate.learned_rps == 0.5
    assert rows["behind"].rate is not None and rows["behind"].rate.state == "unknown"
    assert rows["failing"].detail == "token expired"
    assert rows["mirrored"].detail == ""
    assert rows["worker"].kind == "mcp"
    assert [r.can_retry for r in out.sources] == [True] * 5 + [False]
    assert world.calls == {"states": 1, "rates": 1}


async def test_a_row_carries_its_failed_items_by_class_as_its_readers_see_them(
    world: World,
) -> None:
    counts = {"item": 1, "dependency": 2, "queued": 3}
    recent = NOW - timedelta(minutes=10)
    world.sources = [
        _source("a", "counted"),
        _source("a", "unread"),
        _source("b", "mirrored", access=MIRRORED_ACCESS),
    ]
    for name in ("counted", "mirrored"):
        state = _state("ok", recent)
        state["detail"] = json.dumps({**json.loads(state["detail"]), "failed_counts": counts})
        world.states[("b" if name == "mirrored" else "a", name)] = state
    world.states[("a", "unread")] = _state("ok", recent)
    rows = {r.name: r for r in (await _list()).sources}
    assert rows["counted"].failed_counts == FailedCountsOut(**counts)
    assert rows["unread"].failed_counts is None, "before a turn that read its waits"
    assert rows["mirrored"].failed_counts is None


async def test_a_row_names_its_status_the_admin_action_and_the_dependency_held(
    world: World,
) -> None:
    """Fails when a row cannot say that the upstream turned its API off and what an admin
    does, which dependency holds the source, or reads anything more to say it."""
    recent = NOW - timedelta(minutes=10)
    off = {"reason": "accessnotconfigured", "action": _vendor.DEFAULT_ACTION, "at": "t"}
    hold = {"dependency": "embedder", "since": "s", "until": "u", "backoff_s": 30.0}
    world.sources = [_source("a", "off"), _source("a", "held"), _source("a", "new")]
    for name, extra in (("off", {"disabled": off}), ("held", {"dependency_hold": hold})):
        status = "upstream_disabled" if name == "off" else "dependency_hold"
        state = _state(status, recent, "e")
        state["detail"] = json.dumps({**json.loads(state["detail"]), **extra})
        world.states[("a", name)] = state
    rows = {r.name: r for r in (await _list()).sources}
    assert (rows["off"].state, rows["off"].status) == ("not_syncing", "upstream_disabled")
    assert rows["off"].disabled == KnowledgeSourceDisabled(**off)
    assert rows["held"].status == "dependency_hold" and rows["held"].disabled is None
    assert rows["held"].dependency_hold == DependencyHoldOut(**hold)
    assert (rows["new"].status, rows["new"].disabled, rows["new"].dependency_hold) == (
        "",
        None,
        None,
    )
    assert world.calls == {"states": 1, "rates": 1}


async def test_a_connected_source_shows_no_rate_and_its_budget_is_not_read(
    world: World,
) -> None:
    world.sources = [
        _source("a", "mine", credential_mode="connected", owner_subject="u"),
        _source("a", "shared"),
    ]
    world.rates = {"a/mine": RateState(1.0, None, 1.0, NOW + timedelta(seconds=60), 1)}
    world.admins = {"a"}
    mine, shared = (await _list()).sources
    assert mine.rate is None and mine.state != "paused"
    assert shared.rate is not None
    assert world.rated == ["a/shared"]


async def test_a_row_the_caller_does_not_administer_shows_no_budget(world: World) -> None:
    """A budget shows to the namespace's admins alone: a row the caller cannot retry reads
    no rate, and its state leaves the budget's pause out, as coverage and the card do."""
    world.sources = [_source("a", "x"), _source("b", "x")]
    world.states = {(ns, "x"): _state("ok", NOW - timedelta(minutes=10)) for ns in ("a", "b")}
    pause = RateState(1.0, None, 1.0, NOW + timedelta(seconds=120), 2)
    world.rates = {"a/x": pause, "b/x": pause}
    world.admins = {"a"}
    administered, viewed = (await _list()).sources
    assert (administered.can_retry, administered.state) == (True, "paused")
    assert administered.rate == sync_health.rate_view(pause, now=NOW)
    assert (viewed.can_retry, viewed.state, viewed.rate) == (False, "current", None)


async def test_an_unread_budget_reads_null_with_a_note(world: World) -> None:
    world.sources = [_source("a", "x")]
    world.states = {("a", "x"): _state("rate_limited", NOW)}
    world.rates = TimeoutError("budget store")
    world.admins = {"a"}
    out = await _list()
    assert [(r.rate, r.state) for r in out.sources] == [(None, "current")]
    assert degradations.current() == ["knowledge.source.list_org: rate_unread (TimeoutError)"]


async def test_an_unread_budget_no_row_would_show_is_not_noted(world: World) -> None:
    """The budgets are read beside the admin checks: a page of namespaces the caller does
    not administer shows no rate, so a failed budget read leaves no note."""
    world.sources = [_source("a", "x")]
    world.states = {("a", "x"): _state("ok", NOW)}
    world.rates = TimeoutError("budget store")
    out = await _list()
    assert [(r.rate, r.can_retry) for r in out.sources] == [(None, False)]
    assert world.calls["rates"] == 1
    assert degradations.current() == []


async def test_live_rows_map_leg_states_without_in_flight(world: World) -> None:
    opened = NOW - timedelta(minutes=5)
    world.legs = [
        _leg(
            "a",
            "events",
            breaker="open",
            opened_at=opened,
            outcomes_24h={"searched": 3, "unavailable:breaker_open": 1},
        ),
        _leg("hidden", "secret"),
    ]
    out = await _list(rows="live")
    assert out.live == [
        OrgLiveRow(
            namespace="a",
            name="events",
            engine="clickhouse",
            breaker="open",
            opened_at=opened,
            outcomes_24h={"searched": 3, "unavailable:breaker_open": 1},
            org_cap=8,
        )
    ]
    assert "in_flight" not in out.live[0].model_dump()
    assert out.sources == [] and out.next is None


async def test_a_live_row_of_an_inactive_namespace_is_left_out(world: World) -> None:
    world.legs = [_leg("a", "events"), _leg("retired", "events"), _leg("z", "orders")]
    world.inactive = {"retired"}
    out = await _list(rows="live")
    assert [(r.namespace, r.name) for r in out.live] == [("a", "events"), ("z", "orders")]


async def test_a_name_added_again_reads_as_one_live_row(world: World) -> None:
    """A registration removed and added again keeps a leg state per source id: one row,
    its outcomes summed, the worse breaker and its earliest opening, and a page that ends
    on it skips nothing."""
    opened = NOW - timedelta(minutes=5)
    world.legs = [
        _leg("a", "events", outcomes_24h={"searched": 2, "unavailable:upstream_error": 1}),
        _leg(
            "a",
            "events",
            engine="native",
            breaker="open",
            opened_at=opened,
            outcomes_24h={"unavailable:upstream_error": 3},
        ),
        _leg("a", "orders"),
    ]
    first = await _list(rows="live", page_size=1)
    assert first.live == [
        OrgLiveRow(
            namespace="a",
            name="events",
            engine="native",
            breaker="open",
            opened_at=opened,
            outcomes_24h={"searched": 2, "unavailable:upstream_error": 4},
            org_cap=8,
        )
    ]
    assert first.next is not None
    second = await _list(rows="live", page_size=1, cursor=first.next.arguments["cursor"])
    assert [r.name for r in second.live] == ["orders"] and second.next is None


async def test_an_unread_live_table_reads_empty_with_a_note(world: World) -> None:
    world.legs = TimeoutError("audit")
    out = await _list(rows="live")
    assert (out.live, out.next) == ([], None)
    assert degradations.current() == ["knowledge.source.list_org: live_unread (TimeoutError)"]


async def test_a_page_reads_its_states_budgets_and_admin_checks_at_once(world: World) -> None:
    world.sources = [_source(ns, "x") for ns in ("a", "b", "c")]
    world.admins = {"b"}
    out = await _list()
    assert [r.can_retry for r in out.sources] == [False, True, False]
    assert world.overlapped
    assert world.most == {"states", "rates", "admin:a", "admin:b", "admin:c"}


async def test_a_failed_state_read_stops_the_page_s_other_reads(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.sources = [_source(ns, "x") for ns in ("a", "b")]
    stopped: list[str] = []

    async def hangs(name: str) -> bool:
        try:
            return await asyncio.Event().wait()
        finally:
            stopped.append(name)

    async def fails(org: str, sources: Any) -> Any:
        await asyncio.sleep(0)
        raise TimeoutError("states")

    monkeypatch.setattr(store, "read_states_of", fails)
    monkeypatch.setattr(sync_health, "rate_states", lambda org, sources: hangs("rates"))
    monkeypatch.setattr(authz, "row_in_scope", lambda org, ns, *a, **k: hangs(f"admin:{ns}"))
    with pytest.raises(TimeoutError):
        await _list()
    # Stopped before the call failed, not left running past its answer.
    assert sorted(stopped) == ["admin:a", "admin:b", "rates"]


async def test_a_failed_scope_check_stops_the_live_page_s_directory_read(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.legs = [_leg("a", "warehouse")]
    stopped: list[str] = []

    async def fails(scope: Any, names: Any) -> list[str]:
        await asyncio.sleep(0)
        raise TimeoutError("scope")

    async def hangs(pairs: Any) -> set[tuple[str, str]]:
        try:
            await asyncio.Event().wait()
            return set()
        finally:
            stopped.append("inactive")

    monkeypatch.setattr(context, "admitted", fails)
    monkeypatch.setattr(store, "inactive_namespaces", hangs)
    with pytest.raises(TimeoutError):
        await _list(rows="live")
    assert stopped == ["inactive"]


async def test_the_answer_is_an_envelope_with_no_unread_count(world: World) -> None:
    out = await _list()
    assert isinstance(out, Envelope) and out.namespaces_unread_count is None
    assert out.coverage is None and out.cut is None


async def test_only_an_org_wide_admin_lists_the_org(world: World) -> None:
    world.sources = [_source("a", "x")]
    scoped = AuthInfo(
        subject="ana",
        org=ORG,
        namespaces=("a",),
        roles=(Role.ORG_ADMIN,),
        is_service_account=False,
        ns_roles=(("a", "admin"),),
    )
    world.auth = scoped
    with pytest.raises(AuthInsufficientError):
        await _list()
    world.auth = AuthInfo(
        subject="ops",
        org=ORG,
        namespaces=("*",),
        roles=(Role.ORG_ADMIN,),
        is_service_account=False,
    )
    assert authz.org_wide_admin(world.auth, ORG)
    assert [r.name for r in (await _list()).sources] == ["x"]


async def test_no_scope_reads_nothing(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    async def closed(org: str) -> OrgScopeFilter:
        return OrgScopeFilter(accessible=False, where="", params={})

    monkeypatch.setattr(context, "resolve_org_scope", closed)
    world.sources = [_source("a", "x")]
    assert (await _list()).sources == []
    assert world.calls == {"states": 0, "rates": 0}


async def test_the_postgres_page_binds_its_key_and_the_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.store import pg_sources

    monkeypatch.setattr(store.pg, "enabled", lambda: True)
    seen: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        seen.append((sql, args))
        return []

    monkeypatch.setattr(pg_sources.pg, "fetch", fetch)
    scope = OrgScopeFilter(
        accessible=True,
        where=" AND namespace IN {ns_list:Array(String)}",
        params={"ns_list": ["a", "b"]},
    )
    assert await store.org_sources_page(ORG, scope, ("a", "x"), limit=3) == []
    [(sql, args)] = seen
    assert "WHERE org = $1 AND active AND" in sql and "NOT n.active" in sql
    assert "(namespace, name) > ($2, $3) AND namespace = ANY($4::text[])" in sql
    assert sql.endswith("ORDER BY namespace, name LIMIT $5")
    assert args == (ORG, "a", "x", ["a", "b"], 3)
