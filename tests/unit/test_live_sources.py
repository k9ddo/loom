"""A namespace admin's live source registration: the add, rotate, remove and list handlers
over an in-memory store, with the target's connection faked."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

import aiohttp
import pydantic
import pytest
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError

from server.auth import authz, fail_closed, machines
from server.core import lease_writes, leases, request_work
from server.core.datetimes import naive_utc_now_ms
from server.core.errors import (
    ErasureRunningError,
    LoomServerError,
    NotFoundError,
    OverloadedError,
    ValidationError,
)
from server.core.listed_names import quoted_name, quoted_scope
from server.core.secrets_at_rest import seal, unseal
from server.knowledge.app import gaps
from server.live.api.models_sources import (
    LiveSourceAddInput,
    LiveSourceListInput,
    LiveSourceRemoveInput,
    LiveSourceRotateInput,
    LiveSourceRow,
)
from server.live.app import broker, cards, checklist, engines, registrations
from server.live.app import sources as handlers
from server.live.domain import checks
from server.live.domain.model import LegFailure, Limits, SourceRow
from server.live.store import remote_clickhouse, sources
from server.live.store import specs as spec_store
from server.settings import settings
from tests.fixtures.live.engine import Hang, ScriptedEngine
from tests.fixtures.live.registrations import leg, operation, reach
from tests.fixtures.live.remote import FakeTarget
from tests.unit.clock_fake import ManualClock

ROOT = Path(__file__).resolve().parents[2]
PURPOSE = remote_clickhouse.CREDENTIAL_PURPOSE
PUBLIC = "203.0.113.10"


@dataclass
class Store:
    """Every version written, the operations of each spec, the target's connections and
    the hosts vetted."""

    rows: list[dict[str, Any]] = field(default_factory=list)
    specs: list[dict[str, Any]] = field(default_factory=list)
    operations: dict[tuple[str, str, str, str], int] = field(default_factory=dict)
    connects: list[dict[str, Any]] = field(default_factory=list)
    vetted: list[tuple[str, str]] = field(default_factory=list)
    addresses: dict[str, str] = field(default_factory=dict)
    login_error: BaseException | None = None
    fleet: bool = True
    erasing: bool = False
    held: set[str] = field(default_factory=set)
    # Run once, after the next head read answers: another write moving the head.
    race: Callable[[], Any] | None = None
    # The target's answers to the checklist's statements after the login.
    target: FakeTarget = field(default_factory=FakeTarget)
    # The cards runs scheduled, the registrations whose schema cards were retired, the
    # namespaces whose catalogue index was refreshed, and the cards a hold keeps.
    refreshes: list[tuple[str, str, str]] = field(default_factory=list)
    retired: list[str] = field(default_factory=list)
    published: list[tuple[str, str]] = field(default_factory=list)
    cards_kept: int = 0

    def newest(self, org: str, ns: str, name: str) -> dict[str, Any] | None:
        mine = [
            r for r in self.rows if (r["org"], r["namespace"], r["source_name"]) == (org, ns, name)
        ]
        return dict(max(mine, key=lambda r: r["version"])) if mine else None

    def heads(self, org: str, ns: str) -> list[dict[str, Any]]:
        names = sorted(
            {r["source_name"] for r in self.rows if (r["org"], r["namespace"]) == (org, ns)}
        )
        out = [self.newest(org, ns, n) for n in names]
        return [r for r in out if r is not None and not r["deleted"]]

    def namespaces(self) -> list[tuple[str, str]]:
        return sorted({(r["org"], r["namespace"]) for r in self.rows})

    def seed(self, **changes: Any) -> dict[str, Any]:
        """A stored registration, as an add writes one, with `changes`."""
        row = {
            "org": "acme",
            "namespace": "team",
            "source_name": "events",
            "version": max((r["version"] for r in self.rows), default=0) + 1,
            "deleted": 0,
            "source_id": "src-1",
            "engine": "clickhouse",
            "credential_mode": "service",
            "host": "db.example.com",
            "port": 8443,
            "secure": True,
            "database": "default",
            "login": "reader",
            "credential_enc": seal(PURPOSE, "stored-secret"),
            "generation": 3,
            "replica_hosts": [],
            "objects": ["db.events"],
            "objects_json": "[]",
            "attested_objects": [],
            "value_columns": [],
            "ad_hoc_sql": 0,
            "ad_hoc_sql_by": "",
            "cluster_reads": False,
            "required_filters_json": "{}",
            "limits_json": "{}",
            "engine_json": "{}",
            "active_spec": "",
            "pending_spec": "",
            "check_state": "pending",
            "checked_at": _T,
            "check_ok_at": _T,
            "check_items": "[]",
            "server_version": "25.8",
            "agent": "-",
            "user_id": "-",
            "session_id": "-",
            "actor": "explicit",
            "source_class": "asserted",
            "created_at": _T,
            "updated_at": _T,
        } | changes
        self.rows.append(row)
        registrations.invalidate(row["org"], row["namespace"], row["source_name"])
        return row


_T = datetime(2026, 1, 2, 3, 4, 5)
# The items a passing add runs: every one before the golden check.
_READ_ONLY_ITEMS: tuple[checks.CheckCode, ...] = (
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
_GOLDEN = json.dumps(
    checks.items_of(
        [
            checks.result("host", True),
            checks.result("tls", True),
            checks.result("login", True),
            checks.result("golden", True),
        ],
        login="reader",
    )
)


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> Iterator[Store]:
    s = Store()

    async def head(org: str, ns: str, name: str, *, ch: Any = None) -> dict[str, Any] | None:
        found = s.newest(org, ns, name)
        if s.race is not None:
            race, s.race = s.race, None
            race()
        return found

    async def next_version(org: str, ns: str, name: str, *, ch: Any = None) -> int:
        return max((r["version"] for r in s.rows), default=0) + 1

    async def insert(row: dict[str, Any], *, ch: Any = None) -> None:
        s.rows.append({c: row[c] for c in sources.COLUMNS})

    async def insert_specs(rows: Any, *, ch: Any = None) -> None:
        s.specs.extend(rows)

    async def count_namespace(org: str, ns: str, *, ch: Any = None) -> int:
        return len(s.heads(org, ns))

    async def count_operations(org: str, ns: str, name: str, digest: str, *, ch: Any = None) -> int:
        return s.operations.get((org, ns, name, digest), 0) if digest else 0

    async def list_namespace(
        org: str, ns: str, limit: int, *, ch: Any = None
    ) -> list[dict[str, Any]]:
        return [{k: v for k, v in r.items() if k != "credential_enc"} for r in s.heads(org, ns)][
            :limit
        ]

    async def due_for_check(
        recheck_s: int, *, refused: Any, limit: int, ch: Any = None
    ) -> list[dict[str, Any]]:
        cutoff = naive_utc_now_ms() - timedelta(seconds=recheck_s)
        heads = [h for org, ns in s.namespaces() for h in s.heads(org, ns)]
        due = sorted((h for h in heads if h["checked_at"] < cutoff), key=lambda h: h["checked_at"])
        return due[:limit]

    async def unsafe_counts(max_age_s: int, *, ch: Any = None) -> tuple[int, int]:
        cutoff = naive_utc_now_ms() - timedelta(seconds=max_age_s)
        heads = [h for org, ns in s.namespaces() for h in s.heads(org, ns)]
        refused = sum(h["check_state"] == "refused" for h in heads)
        stale = sum(h["check_state"] == "ready" and h["check_ok_at"] < cutoff for h in heads)
        return refused, stale

    async def fleet_at(ch: Any, migration: int) -> bool:
        return s.fleet

    @asynccontextmanager
    async def holding(
        name: str, *, ttl_s: float, wait_s: float = 0.0, **_: Any
    ) -> AsyncIterator[bool]:
        waited = 0.0
        while name in s.held and waited < wait_s:
            await asyncio.sleep(0.02)
            waited += 0.02
        if name in s.held:
            yield False
            return
        s.held.add(name)
        try:
            yield True
        finally:
            s.held.discard(name)

    @asynccontextmanager
    async def fenced(name: str, *, ch: Any = None) -> AsyncIterator[Callable[[bool], None]]:
        yield lambda _: None

    async def erasure_since(org: str, ns: str, started: int, people: set[str]) -> bool:
        return s.erasing

    async def vet(org: str, host: str) -> tuple[str, str]:
        s.vetted.append((org, host))
        return "", s.addresses.get(host, PUBLIC)

    @asynccontextmanager
    async def connection(
        target: Any, *, password: str, address: str, **_: Any
    ) -> AsyncIterator[Any]:
        s.connects.append({**target, "password": password, "address": address})
        if s.login_error is not None:
            raise s.login_error
        yield object()

    async def row_reach(org: str, ns: str, role: Any = None) -> bool | None:
        return True

    async def retire_registration(row: SourceRow) -> int:
        s.retired.append(row.source_name)
        return s.cards_kept

    class NoSpecs:
        """The spec store's reads: no spec rows."""

        async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
            return []

    for name, fake in {
        "head": head,
        "next_version": next_version,
        "insert": insert,
        "insert_specs": insert_specs,
        "count_namespace": count_namespace,
        "count_operations": count_operations,
        "list_namespace": list_namespace,
        "due_for_check": due_for_check,
        "unsafe_counts": unsafe_counts,
    }.items():
        monkeypatch.setattr(sources, name, fake)
    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    monkeypatch.setattr(registrations, "get_client", lambda: object())
    monkeypatch.setattr(leases, "holding", holding)
    monkeypatch.setattr(lease_writes, "fenced", fenced)
    monkeypatch.setattr(gaps, "erasure_since", erasure_since)
    monkeypatch.setattr(registrations, "vet", vet)
    monkeypatch.setattr(remote_clickhouse, "connection", connection)
    monkeypatch.setattr(remote_clickhouse, "query", s.target.query)
    monkeypatch.setattr(authz, "row_reach", row_reach)
    monkeypatch.setattr(spec_store, "_default_client", NoSpecs)
    monkeypatch.setattr(cards, "schedule_refresh", lambda *key: s.refreshes.append(key))
    monkeypatch.setattr(cards, "retire_registration", retire_registration)
    monkeypatch.setattr(cards, "publish", lambda *where: s.published.append(where))
    yield s


def _add(**fields: Any) -> LiveSourceAddInput:
    return LiveSourceAddInput(**{"org": "acme", "namespace": "team", "name": "events"} | fields)


def _first(**fields: Any) -> LiveSourceAddInput:
    return _add(
        **{
            "host": "db.example.com",
            "login": "reader",
            "objects": ["db.events"],
            "credential": "s3cret",
        }
        | fields
    )


def _rotate(**fields: Any) -> LiveSourceRotateInput:
    return LiveSourceRotateInput(**{"org": "acme", "namespace": "team", "name": "events"} | fields)


def _remove(apply: bool) -> LiveSourceRemoveInput:
    return LiveSourceRemoveInput(org="acme", namespace="team", name="events", apply=apply)


async def _refusal(call: Any) -> LoomServerError:
    with pytest.raises(LoomServerError) as e:
        await call
    return e.value


def _adapter(**changes: Any) -> engines.EngineAdapter:
    return replace(engines.ENGINES["clickhouse"], **changes)


async def test_reserved_name_refused(store: Store) -> None:
    e = await _refusal(handlers.handle_add(_first(name="composite")))
    assert isinstance(e, ValidationError) and "reserved" in e.message
    assert store.rows == [] and store.connects == []


def test_name_pattern() -> None:
    with pytest.raises(pydantic.ValidationError):
        _first(name="Bad Name")


async def test_first_add_needs_credential(store: Store) -> None:
    e = await _refusal(handlers.handle_add(_first(credential=None)))
    assert e.message == "credential: required on a first add"
    assert e.extra["reason"] == handlers.CREDENTIAL_REQUIRED
    assert store.rows == [] and store.connects == []


async def test_first_add_stores_every_field(store: Store) -> None:
    out = await handlers.handle_add(_first(replica_hosts=["db2.example.com"]))
    [row] = store.rows
    assert unseal(PURPOSE, row["credential_enc"]) == "s3cret"
    assert {
        k: v
        for k, v in row.items()
        if k
        not in (
            "credential_enc",
            "source_id",
            "checked_at",
            "check_ok_at",
            "created_at",
            "updated_at",
        )
    } == {
        "org": "acme",
        "namespace": "team",
        "source_name": "events",
        "version": 1,
        "deleted": 0,
        "engine": "clickhouse",
        "credential_mode": "service",
        "host": "db.example.com",
        "port": 8443,
        "secure": True,
        "database": "default",
        "login": "reader",
        "generation": 0,
        "replica_hosts": ["db2.example.com"],
        "objects": ["db.events"],
        "objects_json": json.dumps(
            [
                {
                    "object": "db.events",
                    "engine": "MergeTree",
                    "comment": "",
                    "sorting_key": "id",
                    "primary_key": "id",
                    "partition_key": "",
                    "total_rows": None,
                    "columns": [{"name": "id", "type": "UInt64", "comment": "", "key": "primary"}],
                    "columns_capped": False,
                }
            ]
        ),
        "attested_objects": [],
        "value_columns": [],
        "ad_hoc_sql": 0,
        "ad_hoc_sql_by": "",
        "cluster_reads": False,
        "required_filters_json": "{}",
        "limits_json": json.dumps(
            {
                "estimate_max_rows": 1_000_000_000,
                "max_execution_s": 60.0,
                "max_in_flight": 4,
                "max_points_per_series": 11_000,
                "max_range_s": 604_800.0,
                "max_series": 500,
                "min_step_s": 15.0,
                "permission_lag_s": 60.0,
            },
            sort_keys=True,
        ),
        "engine_json": "{}",
        "active_spec": "",
        "pending_spec": "",
        "check_state": "pending",
        "check_items": json.dumps(
            checks.items_of([checks.result(c, True) for c in _READ_ONLY_ITEMS], login="reader")
        ),
        "server_version": "25.8.1",
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "actor": "explicit",
        "source_class": "asserted",
    }
    uuid.UUID(row["source_id"])
    assert row["created_at"] == row["updated_at"] == row["checked_at"] == row["check_ok_at"]
    assert out.check_state == "pending" and out.host == "db.example.com"
    assert [c.item for c in out.checks or []] == list(range(1, 11))
    # The login and the read-only items share one connection, to the vetted address.
    assert store.connects == [
        {
            "host": "db.example.com",
            "port": 8443,
            "secure": True,
            "database": "default",
            "login": "reader",
            "password": "s3cret",
            "address": PUBLIC,
        }
    ]


async def test_failed_login_stores_nothing(store: Store) -> None:
    store.login_error = DatabaseError("Code: 516. bad password for reader at 10.0.0.1", code=516)
    e = await _refusal(handlers.handle_add(_first()))
    assert e.message == "The target refused the login."
    assert e.extra["reason"] == "checklist"
    assert e.extra["checks"][-1]["item"] == 3 and e.extra["checks"][-1]["ok"] is False
    assert [c["item"] for c in e.extra["checks"]] == [1, 2, 3]
    assert store.rows == []


@pytest.mark.parametrize(
    ("error", "sentence"),
    [
        (TimeoutError(), checks.LOGIN_UNREACHABLE),
        (DatabaseError("Code: 999. boom", code=999), checks.LOGIN_FAILED),
    ],
)
async def test_login_failures_read_fixed_sentences(
    store: Store, error: BaseException, sentence: str
) -> None:
    store.login_error = error
    e = await _refusal(handlers.handle_add(_first()))
    assert e.message == sentence and store.rows == []


async def test_a_transport_failure_reads_unreachable(store: Store) -> None:
    error = OperationalError("connection to 10.0.0.1 refused")
    error.__cause__ = aiohttp.ClientConnectionError("refused")
    store.login_error = error
    e = await _refusal(handlers.handle_add(_first()))
    assert e.message == checks.LOGIN_UNREACHABLE


async def test_another_login_error_reads_the_fixed_sentence(store: Store) -> None:
    store.login_error = RuntimeError("reader:s3cret@10.0.0.1")
    e = await _refusal(handlers.handle_add(_first()))
    assert isinstance(e, ValidationError) and e.message == checks.LOGIN_FAILED
    assert e.__cause__ is None and e.__suppress_context__
    assert store.rows == []


async def test_a_target_lost_after_the_login_fails_its_items_in_fixed_words(
    store: Store, caplog: pytest.LogCaptureFixture
) -> None:
    lost = OperationalError("connection to reader@10.0.0.1 reset")
    lost.__cause__ = aiohttp.ClientConnectionError("reset")
    store.target.lost = lost
    with caplog.at_level(logging.INFO):
        e = await _refusal(handlers.handle_add(_first()))
    assert e.extra["reason"] == "checklist" and store.rows == []
    failing = [c["code"] for c in e.extra["checks"] if not c["ok"]]
    assert failing == list(_READ_ONLY_ITEMS[3:])
    assert len(store.connects) == 1
    assert "10.0.0.1" not in e.message and "10.0.0.1" not in caplog.text


async def test_plain_http_only_to_loopback(store: Store) -> None:
    e = await _refusal(handlers.handle_add(_first(secure=False)))
    assert e.message.startswith("The connection must use TLS")
    assert [c["ok"] for c in e.extra["checks"]] == [True, False]
    assert store.connects == [] and store.rows == []
    store.addresses["db.example.com"] = "127.0.0.1"
    out = await handlers.handle_add(_first(secure=False))
    assert out.secure is False and store.connects[-1]["address"] == "127.0.0.1"


async def test_a_refused_host_names_no_address(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def vet(org: str, host: str) -> tuple[str, str]:
        return f"{host} resolves to a private or local address; loom reaches only public hosts", ""

    monkeypatch.setattr(registrations, "vet", vet)
    e = await _refusal(handlers.handle_add(_first()))
    assert e.message == (
        "The host is refused: db.example.com resolves to a private or local address; loom "
        "reaches only public hosts."
    )
    assert [c["item"] for c in e.extra["checks"]] == [1]
    assert store.connects == [] and store.rows == []


async def test_readd_without_credential_same_target_bumps_generation(store: Store) -> None:
    store.seed()
    out = await handlers.handle_add(
        _add(objects=["db.events", "db.users"], limits={"max_series": 9})
    )
    new = store.rows[-1]
    assert new["generation"] == 4 and out.generation == 4
    assert new["objects"] == ["db.events", "db.users"]
    assert json.loads(new["limits_json"])["max_series"] == 9
    assert store.connects[-1]["password"] == "stored-secret"
    assert new["credential_enc"] == store.rows[0]["credential_enc"]
    assert new["source_id"] == "src-1"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("host", "db2.example.com"),
        ("port", 9440),
        ("secure", False),
        ("login", "other"),
        ("replica_hosts", ["db2.example.com"]),
    ],
)
async def test_readd_without_credential_to_other_target_refused(
    store: Store, field: str, value: Any
) -> None:
    store.seed()
    e = await _refusal(handlers.handle_add(_add(**{field: value})))
    assert isinstance(e, ValidationError) and e.status_code == 422
    assert e.message == (
        "send the credential again to change where or as whom this source connects"
    )
    assert e.extra["reason"] == handlers.CREDENTIAL_REQUIRED
    assert store.connects == [] and store.vetted == [] and len(store.rows) == 1


async def test_hosts_are_stored_as_a_host_list_spells_them(store: Store) -> None:
    await handlers.handle_add(
        _first(host="DB.Example.com.", replica_hosts=["Replica.EXAMPLE.com."])
    )
    row = store.rows[-1]
    assert (row["host"], row["replica_hosts"]) == ("db.example.com", ["replica.example.com"])
    assert store.vetted == [("acme", "db.example.com"), ("acme", "replica.example.com")]
    # A change of case or a trailing dot names the same target: no credential is needed.
    await handlers.handle_add(_add(host="DB.EXAMPLE.COM."))
    assert (store.rows[-1]["host"], store.rows[-1]["generation"]) == ("db.example.com", 1)
    for host in ("\u2603.example.com", " "):
        with pytest.raises(pydantic.ValidationError, match="is not a host name"):
            _first(host=host)
        with pytest.raises(pydantic.ValidationError, match="is not a host name"):
            _first(replica_hosts=[host])


async def test_readd_raced_by_change_refused(store: Store) -> None:
    store.seed()
    for fields in ({}, {"credential": "s3cret"}):
        store.race = lambda: store.seed(generation=9)
        before = len(store.rows)
        e = await _refusal(handlers.handle_add(_add(objects=["db.users"], **fields)))
        assert e.message == handlers._CHANGED
        # Only the racing write's row was stored.
        assert len(store.rows) == before + 1
    store.rows.clear()
    store.race = lambda: store.seed(source_name="events")
    e = await _refusal(handlers.handle_add(_first()))
    assert e.message == handlers._CHANGED and len(store.rows) == 1


async def test_readd_keeps_unsent_fields(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    store.seed(
        port=9440,
        database="analytics",
        objects=["db.events", "db.users"],
        attested_objects=["db.events"],
        value_columns=["db.events.service"],
        required_filters_json='{"db.events": "day"}',
    )
    await handlers.handle_add(_add(limits={"max_series": 7}))
    kept, new = store.rows[0], store.rows[-1]
    for column in (
        "host",
        "port",
        "database",
        "login",
        "objects",
        "attested_objects",
        "value_columns",
        "required_filters_json",
        "credential_enc",
        "secure",
    ):
        assert new[column] == kept[column], column
    assert json.loads(new["limits_json"])["max_series"] == 7
    e = await _refusal(handlers.handle_add(_add(login="other")))
    assert "send the credential again" in e.message
    assert e.extra["reason"] == handlers.CREDENTIAL_REQUIRED
    # A head of another engine runs through that engine's adapter.
    store.seed(source_name="metrics", engine="promql", engine_json='{"auth": "none"}')
    monkeypatch.setitem(
        engines.ENGINES,
        "promql",
        _adapter(
            engine="promql",
            options=lambda i: '{"auth": "none"}',
            defaults=MappingProxyType({"port": 443}),
        ),
    )
    await handlers.handle_add(_add(name="metrics", limits={"max_series": 3}))
    assert store.rows[-1]["engine"] == "promql"
    assert store.rows[-1]["engine_json"] == '{"auth": "none"}'


async def test_mode_follows_options(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    # A fake engine whose mode follows an option: cluster reads read as the service.
    monkeypatch.setitem(
        engines.ENGINES,
        "clickhouse",
        _adapter(
            modes=frozenset({"none", "service"}),
            mode_of=lambda i: "service" if i.cluster_reads else "none",
            needs_secret=lambda c: False,
        ),
    )
    await handlers.handle_add(_first(credential=None))
    assert store.rows[-1]["credential_mode"] == "none"
    assert store.rows[-1]["credential_enc"] == ""
    # A re-add that changes the option and leaves the mode out stores the derived mode,
    # though the head's mode is merged in.
    await handlers.handle_add(_add(cluster_reads=True))
    assert store.rows[-1]["credential_mode"] == "service"
    connects = len(store.connects)
    e = await _refusal(handlers.handle_add(_first(name="other", credential_mode="service")))
    assert "does not match" in e.message and len(store.connects) == connects


async def test_readd_after_remove_starts_blank(store: Store) -> None:
    await handlers.handle_add(_first())
    first = store.rows[-1]
    await handlers.handle_remove(_remove(apply=True))
    e = await _refusal(handlers.handle_add(_first(credential=None)))
    assert e.message == "credential: required on a first add"
    assert e.extra["reason"] == handlers.CREDENTIAL_REQUIRED
    await handlers.handle_add(_first())
    new = store.rows[-1]
    assert new["source_id"] != first["source_id"]
    assert new["generation"] == 0 and new["active_spec"] == "" and new["deleted"] == 0


async def test_limit_per_namespace(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "live_sources_max_per_namespace", 2)
    store.seed(source_name="alpha")
    store.seed(source_name="beta")
    e = await _refusal(handlers.handle_add(_first()))
    assert e.message == "the namespace has reached live_sources_max_per_namespace"
    await handlers.handle_add(_first(name="alpha"))
    assert store.rows[-1]["source_name"] == "alpha"


async def test_writes_wait_for_the_rollout(store: Store) -> None:
    store.fleet = False
    store.seed()
    for call in (
        handlers.handle_add(_first(name="other")),
        handlers.handle_rotate(_rotate(credential="new")),
        handlers.handle_remove(_remove(apply=True)),
    ):
        e = await _refusal(call)
        assert isinstance(e, OverloadedError)
        assert e.message == machines.ROLLOUT_INCOMPLETE
        assert e.extra["retry_after_s"] == 30 and e.extra["reason"] == "rollout_incomplete"
    assert len(store.rows) == 1 and store.connects == []


async def test_erasure_race(store: Store) -> None:
    store.erasing = True
    e = await _refusal(handlers.handle_add(_first()))
    assert isinstance(e, ErasureRunningError) and e.status_code == 409
    assert store.rows == []


async def test_writing_waits_only_when_asked(store: Store) -> None:
    store.held.add("live.sources/acme/team")

    async def release() -> None:
        await asyncio.sleep(0.2)
        store.held.discard("live.sources/acme/team")

    with pytest.raises(OverloadedError):
        async with registrations.writing("acme", "team"):
            pass
    task = asyncio.create_task(release())
    async with registrations.writing("acme", "team", wait_s=registrations.WRITE_WAIT_S):
        assert "live.sources/acme/team" in store.held
    await task


async def test_readd_cannot_change_engine(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    store.seed(engine="promql", active_spec="d1", check_items=_GOLDEN, check_state="ready")
    monkeypatch.setitem(engines.ENGINES, "promql", _adapter(engine="promql"))
    e = await _refusal(handlers.handle_add(_first(engine="clickhouse")))
    assert e.message == handlers._OTHER_ENGINE
    assert store.connects == [] and len(store.rows) == 1
    await handlers.handle_remove(_remove(apply=True))
    await handlers.handle_add(_first())
    assert store.rows[-1]["engine"] == "clickhouse"
    assert store.rows[-1]["active_spec"] == ""


async def test_remove_dry_run_then_apply(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    store.seed(active_spec="d2")
    store.operations[("acme", "team", "events", "d2")] = 2
    dry = await handlers.handle_remove(_remove(apply=False))
    assert (dry.removed, dry.dry_run, dry.operations, dry.cards_kept) == (True, True, 2, 0)
    assert dry.summary == (
        "Removes events, its stored credential and its 2 operations. "
        "Its cards are retired from search."
    )
    assert len(store.rows) == 1 and store.retired == [] and store.published == []
    done = await handlers.handle_remove(_remove(apply=True))
    assert (done.removed, done.dry_run, done.cards_kept) == (True, False, 0)
    assert done.summary == (
        "Removed events, its stored credential and its 2 operations. "
        "Its cards were retired from search."
    )
    # The cards go before the tombstone, under the registration's cards claim, and the
    # namespace's catalogue index is refreshed after it.
    assert store.retired == ["events"] and store.published == [("acme", "team")]
    gone = store.rows[-1]
    assert (gone["deleted"], gone["credential_enc"], gone["check_state"]) == (1, "", "refused")
    assert {
        k: v
        for k, v in gone.items()
        if k not in ("deleted", "credential_enc", "check_state", "version", "updated_at")
    } == {
        k: v
        for k, v in store.rows[0].items()
        if k not in ("deleted", "credential_enc", "check_state", "version", "updated_at")
    }
    missing = await handlers.handle_remove(_remove(apply=True))
    assert (missing.removed, missing.operations) == (False, 0)
    assert missing.summary == "No live source named events in team; nothing was removed."
    store.seed(source_name="events", version=90, active_spec="d1")
    store.operations[("acme", "team", "events", "d1")] = 1
    one = await handlers.handle_remove(_remove(apply=False))
    cards_said = " Its cards are retired from search."
    assert one.summary == "Removes events, its stored credential and its operation." + cards_said
    store.seed(source_name="events", version=91)
    assert (await handlers.handle_remove(_remove(apply=False))).summary == (
        "Removes events and its stored credential." + cards_said
    )
    store.seed(source_name="events", version=92, credential_enc="", active_spec="d1")
    assert (await handlers.handle_remove(_remove(apply=False))).summary == (
        "Removes events and its operation." + cards_said
    )
    store.seed(source_name="events", version=93, credential_enc="")
    assert (await handlers.handle_remove(_remove(apply=False))).summary == (
        "Removes events." + cards_said
    )


async def test_an_applied_remove_names_the_cards_a_hold_keeps(store: Store) -> None:
    store.seed(credential_enc="")
    store.cards_kept = 2
    done = await handlers.handle_remove(_remove(apply=True))
    assert done.cards_kept == 2
    assert done.summary == (
        "Removed events. Its cards were retired from search, except 2 kept under a legal hold."
    )


async def test_a_remove_waits_for_no_cards_step_past_its_bound(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cards step that keeps the claim refuses the remove before anything is retired
    or written; the remove may be sent again."""
    monkeypatch.setattr(cards, "RETIRE_WAIT_S", 0.05)
    store.seed()
    store.held.add("live.cards/acme/team/events")
    e = await _refusal(handlers.handle_remove(_remove(apply=True)))
    assert e.code == "OVERLOADED"
    assert store.retired == [] and len(store.rows) == 1


async def test_add_and_rotate_schedule_a_cards_run(store: Store) -> None:
    await handlers.handle_add(_first())
    assert store.refreshes == [("acme", "team", "events")]
    await handlers.handle_rotate(_rotate(credential="n3w"))
    assert store.refreshes == [("acme", "team", "events")] * 2


async def test_first_add_takes_the_engine_default_port(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    await handlers.handle_add(_first())
    assert (store.rows[-1]["port"], store.rows[-1]["database"]) == (8443, "default")
    store.seed(source_name="wide", port=9440, version=10)
    await handlers.handle_add(_add(name="wide", limits={"max_series": 2}))
    assert store.rows[-1]["port"] == 9440
    await handlers.handle_add(_first(name="sent", port=9000))
    assert store.rows[-1]["port"] == 9000
    store.seed(source_name="nulls", version=20)
    await handlers.handle_add(_add(name="nulls", port=None, database=None))
    assert (store.rows[-1]["port"], store.rows[-1]["database"]) == (8443, "default")
    monkeypatch.setitem(
        engines.ENGINES,
        "clickhouse",
        _adapter(
            defaults=MappingProxyType({"port": 5432}),
            required=frozenset({"host", "login", "database"}),
        ),
    )
    connects = len(store.connects)
    e = await _refusal(handlers.handle_add(_first(name="pg")))
    assert e.message == "`database` is required for a clickhouse source"
    assert len(store.connects) == connects
    await handlers.handle_add(_first(name="pg", database="app"))
    assert store.rows[-1]["port"] == 5432


async def test_attestation_and_filters_kept_on_readd(store: Store) -> None:
    await handlers.handle_add(
        _first(
            attested_objects=["db.events"],
            value_columns=["db.events.service"],
            required_filters={"db.events": "day"},
        )
    )
    assert store.rows[-1]["required_filters_json"] == '{"db.events": "day"}'
    await handlers.handle_add(_add(limits={"max_series": 5}))
    new = store.rows[-1]
    assert (new["attested_objects"], new["value_columns"], new["required_filters_json"]) == (
        ["db.events"],
        ["db.events.service"],
        '{"db.events": "day"}',
    )
    await handlers.handle_add(_add(attested_objects=[]))
    assert store.rows[-1]["attested_objects"] == []
    e = await _refusal(handlers.handle_add(_add(objects=["db.users"])))
    assert "value column db.events.service" in e.message
    await handlers.handle_add(_add(objects=["db.users"], value_columns=[], required_filters={}))
    assert store.rows[-1]["objects"] == ["db.users"]


async def test_value_column_or_filter_outside_objects_refused(store: Store) -> None:
    e = await _refusal(handlers.handle_add(_first(value_columns=["db.users.kind"])))
    assert "value column db.users.kind" in e.message
    e = await _refusal(handlers.handle_add(_first(required_filters={"db.users": "day"})))
    assert "required filter on db.users" in e.message
    assert store.connects == []
    await handlers.handle_add(_first(attested_objects=["db.events_local"]))
    assert store.rows[-1]["attested_objects"] == ["db.events_local"]


def test_required_filter_keys_are_tables() -> None:
    with pytest.raises(pydantic.ValidationError):
        _first(required_filters={"not a table": "day"})


async def test_admin_row_carries_edit_fields(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    class Row(LiveSourceRow):
        probe_option: int | None = None

    monkeypatch.setattr(handlers, "LiveSourceRow", Row)
    monkeypatch.setitem(
        engines.ENGINES, "clickhouse", _adapter(option_fields_of=lambda j: {"probe_option": 1})
    )
    store.seed(
        attested_objects=["db.events"],
        value_columns=["db.events.service"],
        required_filters_json='{"db.events": "day"}',
        replica_hosts=["db2.example.com"],
    )
    [admin] = (
        await handlers.handle_list(LiveSourceListInput(org="acme", namespace="team"))
    ).sources
    dumped = admin.model_dump()
    assert dumped["secure"] is True and dumped["database"] == "default"
    assert dumped["replica_hosts"] == ["db2.example.com"]
    assert dumped["limits"]["max_series"] == 500
    assert dumped["attested_objects"] == ["db.events"]
    assert dumped["value_columns"] == ["db.events.service"]
    assert dumped["required_filters"] == {"db.events": "day"}
    assert dumped["probe_option"] == 1

    async def viewer(org: str, ns: str, role: Any = None) -> bool | None:
        return False

    monkeypatch.setattr(authz, "row_reach", viewer)
    [row] = (await handlers.handle_list(LiveSourceListInput(org="acme", namespace="team"))).sources
    assert {k for k, v in row.model_dump().items() if v is not None} == {
        "name",
        "source_id",
        "engine",
        "credential_mode",
        "generation",
        "check_state",
        "serving",
        "checked_at",
        "check_ok_at",
        "check_expires_at",
        "objects",
        "cluster_reads",
        "active_spec",
        "pending_spec",
        "operations",
        "ad_hoc_sql",
    }


@pytest.mark.parametrize("verdict", [False, None])
async def test_list_hides_host_for_viewer(
    store: Store, monkeypatch: pytest.MonkeyPatch, verdict: bool | None
) -> None:
    store.seed()

    async def reach(org: str, ns: str, role: Any = None) -> bool | None:
        return verdict

    monkeypatch.setattr(authz, "row_reach", reach)
    request_work.begin()
    out = await handlers.handle_list(LiveSourceListInput(org="acme", namespace="team"))
    body = out.model_dump_json()
    assert "db.example.com" not in body and "reader" not in body
    assert out.sources[0].host is None and out.sources[0].checks is None
    # A verdict the grants could not decide is the server's failure, not the caller's.
    assert fail_closed.answered_unverified() is (verdict is None)
    projected = await handlers.handle_list(
        LiveSourceListInput(org="acme", namespace="team", fields=["check_state"])
    )
    assert projected.model_dump()["sources"] == [
        {"name": "events", "source_id": "src-1", "check_state": "pending"}
    ]


async def test_engine_without_adapter_refused(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delitem(engines.ENGINES, "clickhouse")
    e = await _refusal(handlers.handle_add(_first()))
    assert e.extra["reason"] == "engine_unavailable"
    assert store.connects == [] and store.rows == []


async def test_adapter_fields_and_modes(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(
        engines.ENGINES,
        "clickhouse",
        _adapter(
            modes=frozenset({"none"}),
            required=frozenset({"host"}),
            refused=frozenset({"objects"}),
            needs_secret=lambda c: False,
            options=lambda i: '{"probe": true}',
        ),
    )
    e = await _refusal(handlers.handle_add(_add(host="db.example.com")))
    assert "credential_mode service is not a mode" in e.message
    e = await _refusal(
        handlers.handle_add(_add(host="h", credential_mode="none", objects=["db.a"]))
    )
    assert e.message == "`objects` is not an option of a clickhouse source"
    e = await _refusal(handlers.handle_add(_add(credential_mode="none")))
    assert e.message == "`host` is required for a clickhouse source"
    await handlers.handle_add(_add(host="db.example.com", credential_mode="none"))
    assert (
        store.rows[-1]["credential_enc"] == ""
        and store.rows[-1]["engine_json"] == '{"probe": true}'
    )


async def test_readd_keeps_golden_item(store: Store) -> None:
    store.seed(active_spec="d1", check_items=_GOLDEN, check_state="ready")
    out = await handlers.handle_add(_add(limits={"max_series": 4}))
    assert out.check_state == "ready"
    assert [c["code"] for c in json.loads(store.rows[-1]["check_items"])] == [
        *_READ_ONLY_ITEMS,
        "golden",
    ]
    await handlers.handle_remove(_remove(apply=True))
    out = await handlers.handle_add(_first())
    assert out.check_state == "pending"
    assert "golden" not in store.rows[-1]["check_items"]


async def test_a_leg_takes_its_limits_from_the_stored_row(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The limits an add stores bound the legs of the registration its row rebuilds
    (`SourceRow.registration`): its `max_in_flight` caps the legs one process runs at once,
    and its `permission_lag_s` the age of a cached answer."""
    store.seed(active_spec="d1", check_items=_GOLDEN, check_state="ready")
    await handlers.handle_add(_add(limits={"max_in_flight": 1, "permission_lag_s": 5}))
    reg = await registrations.head("acme", "team", "events")
    assert reg is not None and reg.state == "ready"
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(broker, "_cache_clock", clock.monotonic)
    engine = ScriptedEngine()
    recent = leg(reg, engine, leg_id="recent", op=operation(cache_ttl_s=60))
    # Read at once, 4 s after the first read (within the stored lag), then 6 s after it.
    served_from_cache: list[bool] = []
    for at in (0, 4, 6):
        clock.t = 1000.0 + at
        [result] = await broker.run([recent], time.monotonic() + 2, reach())
        served_from_cache.append(result.from_cache)
    assert served_from_cache == [False, True, False]
    assert engine.calls["recent"] == 2
    hung = [leg(reg, engine, leg_id=f"search-{n}") for n in (1, 2)]
    for one in hung:
        engine.script(one.id, Hang())
    results = await broker.run(hung, time.monotonic() + 0.5, reach())
    assert [(r.state, r.reason) for r in results] == [
        ("cut_off", "deadline"),
        ("skipped", "budget"),
    ]
    assert engine.calls["search-2"] == 0


@pytest.mark.parametrize(
    "change",
    [{"host": "db9.example.com"}, {"login": "other"}, {"replica_hosts": ["r.example.com"]}],
)
async def test_readd_to_other_target_drops_golden_item(
    store: Store, change: dict[str, Any]
) -> None:
    store.seed(active_spec="d1", check_items=_GOLDEN, check_state="ready")
    before = await registrations.head("acme", "team", "events")
    assert before is not None and before.state == "ready"
    await handlers.handle_add(_add(credential="s3cret", **change))
    new = store.rows[-1]
    assert "golden" not in new["check_items"]
    assert (new["check_state"], new["active_spec"], new["pending_spec"]) == ("pending", "d1", "d1")
    after = await registrations.head("acme", "team", "events")
    assert after is not None and after.state == "pending"
    with pytest.raises(LegFailure) as e:
        await registrations.leg_row(before)
    assert (e.value.state, e.value.reason) == ("unavailable", "registration_refused")
    store.seed(
        active_spec="d1", pending_spec="d3", check_items=_GOLDEN, check_state="ready", version=100
    )
    await handlers.handle_add(_add(credential="s3cret", **change))
    assert store.rows[-1]["pending_spec"] == "d3"


async def test_rotate_keeps_or_drops_the_golden_item(store: Store) -> None:
    store.seed(active_spec="d1", check_items=_GOLDEN, check_state="ready")
    out = await handlers.handle_rotate(_rotate(credential="fresh"))
    new = store.rows[-1]
    assert out.check_state == "ready" and "golden" in new["check_items"]
    assert unseal(PURPOSE, new["credential_enc"]) == "fresh" and new["generation"] == 4
    out = await handlers.handle_rotate(_rotate(credential="fresh", login="other"))
    assert out.check_state == "pending" and store.rows[-1]["pending_spec"] == "d1"
    assert store.rows[-1]["login"] == "other"


async def test_rotate_refusals(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    e = await _refusal(handlers.handle_rotate(_rotate(credential="x")))
    assert isinstance(e, NotFoundError)
    store.seed()
    store.login_error = DatabaseError("Code: 516.", code=516)
    e = await _refusal(handlers.handle_rotate(_rotate(credential="wrong")))
    assert e.message == checks.LOGIN_REFUSED and len(store.rows) == 1
    monkeypatch.setitem(engines.ENGINES, "clickhouse", _adapter(needs_secret=lambda c: False))
    e = await _refusal(handlers.handle_rotate(_rotate(credential="x")))
    assert e.message == "this source holds no credential"


async def test_an_unknown_source_is_refused_with_its_name_and_scope_quoted(store: Store) -> None:
    # The name pattern admits no quote mark; a namespace may hold one, written escaped.
    ns = "o'team"
    e = await _refusal(handlers.handle_rotate(_rotate(namespace=ns, credential="x")))
    assert isinstance(e, NotFoundError)
    assert e.message == (
        f"no live source named {quoted_name('events')} in {quoted_scope('acme', ns)}"
    )
    assert ns not in e.message


async def test_registration_hosts_vet_through_one_function(store: Store) -> None:
    await handlers.handle_add(_first(replica_hosts=["db2.example.com"]))
    assert store.vetted == [("acme", "db.example.com"), ("acme", "db2.example.com")]
    row = SourceRow.of(store.rows[-1])
    pinned = await registrations.pin(row)
    assert (pinned.host, pinned.address, pinned.refusal) == ("db.example.com", PUBLIC, "")
    await registrations.pin(row)
    assert store.vetted[-1] == ("acme", "db.example.com") and len(store.vetted) == 3
    callers = [
        p.relative_to(ROOT).as_posix()
        for p in (ROOT / "server" / "live").rglob("*.py")
        if "vet_host(" in p.read_text()
    ]
    assert callers == ["server/live/app/registrations.py"]
    assert (ROOT / "server/live/app/registrations.py").read_text().count("vet_host(") == 1


async def test_hosts_are_vetted_at_once(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    hosts = ["db.example.com", "db2.example.com", "db3.example.com"]
    started: list[str] = []
    every = asyncio.Event()

    async def vet(org: str, host: str) -> tuple[str, str]:
        # Each lookup waits for every other to start: one at a time, the first never ends.
        started.append(host)
        if len(started) == len(hosts):
            every.set()
        await asyncio.wait_for(every.wait(), 1)
        return ("" if host == hosts[0] else f"{host} is refused"), PUBLIC

    monkeypatch.setattr(registrations, "vet", vet)
    e = await _refusal(handlers.handle_add(_first(replica_hosts=hosts[1:])))
    assert started == hosts
    # The first refusal in host order fails item 1.
    assert e.message == "The host is refused: db2.example.com is refused."
    assert store.connects == [] and store.rows == []


async def test_add_and_rotate_checklist_bounded(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def slow(*args: Any, **kwargs: Any) -> Any:
        await asyncio.sleep(1)

    monkeypatch.setattr(handlers, "CHECKLIST_S", 0.2)
    monkeypatch.setitem(engines.ENGINES, "clickhouse", _adapter(checklist=slow))
    store.seed(source_name="kept")
    loop = asyncio.get_running_loop()
    for call in (
        handlers.handle_add(_first()),
        handlers.handle_rotate(_rotate(name="kept", credential="n")),
    ):
        started = loop.time()
        e = await _refusal(call)
        assert e.extra["reason"] == "check_timeout" and loop.time() - started < 0.5
    assert len(store.rows) == 1
    assert unseal(PURPOSE, store.rows[0]["credential_enc"]) == "stored-secret"


async def test_no_password_anywhere(store: Store, caplog: pytest.LogCaptureFixture) -> None:
    canary = f"canary-{uuid.uuid4()}"
    caplog.set_level(logging.DEBUG)
    texts: list[str] = []
    added = await handlers.handle_add(_first(credential=canary))
    texts.append(added.model_dump_json())
    rotated = await handlers.handle_rotate(_rotate(credential=canary))
    texts.append(rotated.model_dump_json())
    store.login_error = DatabaseError(f"Code: 516. password {canary}", code=516)
    e = await _refusal(handlers.handle_rotate(_rotate(credential=canary)))
    texts += [str(e), json.dumps(e.to_detail(), default=str)]
    for request, response in (
        (_first(credential=canary), added),
        (_rotate(credential=canary), rotated),
    ):
        subject = handlers.audit_subject(request, response.model_dump(mode="json"))
        assert subject["generation"] == response.generation
        texts.append(json.dumps(subject, default=str))
        texts.append(repr(request))
    texts += [repr(SourceRow.of(store.rows[-1]))]
    for record in caplog.records:
        texts += [record.getMessage(), str(record.args), record.exc_text or ""]
    assert not [t for t in texts if canary in t]
    assert unseal(PURPOSE, store.rows[-1]["credential_enc"]) == canary


async def test_reseal_registry_reseals_under_the_claim(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.seed(credential_enc=seal(PURPOSE, "kept"))
    store.seed(source_name="gone", deleted=1, credential_enc="")

    async def sealed_keys(*, ch: Any = None) -> list[dict[str, Any]]:
        return [{"org": "acme", "namespace": "team", "source_name": "events"}]

    monkeypatch.setattr(sources, "sealed_keys", sealed_keys)
    monkeypatch.setattr(settings, "jwt_secret_previous", settings.jwt_secret)
    monkeypatch.setattr(settings, "jwt_secret", "another-root-secret-of-enough-length-000")
    assert await handlers.reseal_registry(dry_run=True, ch=None) == (1, [])
    assert len(store.rows) == 2
    assert await handlers.reseal_registry(dry_run=False, ch=None) == (1, [])
    new = store.rows[-1]
    assert unseal(PURPOSE, new["credential_enc"]) == "kept"
    assert (new["actor"], new["updated_at"], new["generation"]) == ("explicit", _T, 3)


def test_check_items_round_trip_through_the_row_model() -> None:
    items = checks.items_of(
        [checks.result("host", True), checks.result("login", False, detail=checks.LOGIN_FAILED)]
    )
    row = LiveSourceRow.model_validate(
        {
            "name": "n",
            "source_id": "s",
            "engine": "clickhouse",
            "credential_mode": "service",
            "generation": 0,
            "check_state": "refused",
            "serving": "refused",
            "checks": items,
        }
    )
    assert [c.model_dump() for c in row.checks or []] == items


def test_the_checklist_target_is_where_and_as_whom() -> None:
    a = checklist.Candidate(
        org="acme",
        engine="clickhouse",
        credential_mode="service",
        engine_json="{}",
        host="h",
        port=1,
        secure=True,
        database="d",
        login="l",
        replica_hosts=("b", "a"),
        objects=(),
        cluster_reads=False,
        limits=Limits(),
    )
    assert checklist.target(a) == ("clickhouse", "h", 1, True, "l", ("a", "b"))
    assert checklist.target(replace(a, objects=("db.x",), database="other")) == checklist.target(a)
