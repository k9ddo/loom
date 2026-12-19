"""`instance.absorb`: the handler that queues an absorb with its credentials sealed, and the
`instance_transfers` worker that runs `loom instance absorb`'s engine for it, over the
in-memory ledger of `test_instance_transfers`."""

from __future__ import annotations

import asyncio
import json
import re
import threading
import time
import uuid
from typing import Any

import pytest

from server.cli import consolidate_ch as cc
from server.cli import instance_absorb as ia
from server.cli import instance_jobs, move_ch
from server.core.errors import AuthInsufficientError, OverloadedError, ValidationError
from server.core.paths import MIGRATIONS_DIR
from server.core.secrets_at_rest import unseal
from server.identity.api.models_instance import (
    AbsorbSource,
    InstanceAbsorbInput,
    TransferGetInput,
    TransferListInput,
)
from server.identity.app import instance_transfers as h
from server.identity.domain import absorb_source
from server.identity.store import pg_transfers
from server.operations.base import Role
from server.settings import settings
from tests.unit.principals import acting_as, principal
from tests.unit.test_instance_transfers import _pass, _Store, ledger  # noqa: F401 — the fixture

URL = "https://loom@ch.team-a:8443/loom"


@pytest.fixture
def fleet(ledger: _Store) -> _Store:  # noqa: F811 — the fixture imported above
    """Every replica runs the absorb's columns."""
    ledger.fleet = h.ABSORB_MIGRATION
    return ledger


def test_the_absorb_migration_is_the_one_that_adds_its_columns() -> None:
    (path,) = MIGRATIONS_DIR.glob(f"{h.ABSORB_MIGRATION:03d}_*.sql")
    text = path.read_text()
    for column in ("source", "sealed"):
        assert re.search(rf"instance_transfers ADD COLUMN IF NOT EXISTS {column} String", text)


@pytest.mark.parametrize(
    ("given", "kept", "password"),
    [
        ("https://loom:s3cret@ch.team-a:8443/loom", URL, "s3cret"),
        ("http://ch.local", "http://ch.local", ""),
        ("https://us%40er:p%2Fw@h/db", "https://us%40er@h/db", "p/w"),
        ("https://[::1]:8443/loom", "https://[::1]:8443/loom", ""),
    ],
)
def test_a_clickhouse_address_keeps_no_password(given: str, kept: str, password: str) -> None:
    assert absorb_source.clickhouse(given) == (kept, password)


def test_a_postgres_address_keeps_no_password() -> None:
    assert absorb_source.postgres("postgresql://loom:pw@pg.team-a:5432/loom") == (
        "postgresql://loom@pg.team-a:5432/loom",
        "pw",
    )


@pytest.mark.parametrize(
    "given",
    [
        "ftp://h",
        "ch.team-a:8443",
        "https://h/loom?password=x",
        "https://h:port/loom",
        "https://[::1:8443/loom",
    ],
)
def test_a_clickhouse_address_of_another_shape_is_refused(given: str) -> None:
    with pytest.raises(absorb_source.BadAddress, match="ClickHouse URL reads"):
        absorb_source.clickhouse(given)


async def test_an_absorb_is_queued_with_its_credentials_sealed_and_never_shown(
    fleet: _Store,
) -> None:
    t = await h.handle_absorb(
        InstanceAbsorbInput(
            from_clickhouse="https://loom:pw-in-url@ch.team-a:8443/loom",
            clickhouse_password="ignored-for-the-url's",
            orgs=["globex", "globex"],
            source_secret="team-root",
            live=True,
        )
    )
    assert (t.kind, t.status, t.orgs, t.apply) == ("absorb", "queued", ["globex"], False)
    assert t.source == AbsorbSource(clickhouse=URL, postgres="", live=True)
    row = fleet.rows[t.id]
    for shown in (json.dumps(t.model_dump(mode="json")), row["source"]):
        assert "pw-in-url" not in shown and "team-root" not in shown
    assert json.loads(unseal(absorb_source.SEALED_PURPOSE, row["sealed"])) == {
        "clickhouse": "pw-in-url",
        "postgres": "",
        "source_root": "team-root",
    }
    # An erasure of the org finds the absorb, and ends it, by the org index.
    assert ("globex", t.id) in fleet.orgs
    listed = await h.handle_list(TransferListInput())
    assert [x.id for x in listed.transfers] == [t.id]
    assert "sealed" not in listed.transfers[0].model_dump()


async def test_an_absorb_is_a_platform_admins_alone(fleet: _Store) -> None:
    with (
        acting_as(principal(Role.ORG_ADMIN, org="ops", namespaces=())),
        pytest.raises(AuthInsufficientError, match="wields platform_admin"),
    ):
        await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL))
    assert fleet.rows == {}


async def test_no_absorb_is_queued_while_a_replica_predates_its_columns(ledger: _Store) -> None:  # noqa: F811
    with pytest.raises(OverloadedError, match="rollout"):
        await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL))
    assert ledger.rows == {}


async def test_an_absorb_names_the_store_each_authority_reads_its_live_memory_from(
    fleet: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: True)
    with pytest.raises(ValidationError, match="name the source's Postgres"):
        await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL))
    monkeypatch.setattr(pg, "enabled", lambda: False)
    with pytest.raises(ValidationError, match="from_postgres: the source runs on ClickHouse and"):
        await h.handle_absorb(
            InstanceAbsorbInput(from_clickhouse=URL, from_postgres="postgres://pg/loom")
        )
    with pytest.raises(ValidationError, match="ClickHouse URL reads"):
        await h.handle_absorb(InstanceAbsorbInput(from_clickhouse="ftp://h"))
    monkeypatch.setattr(settings, "storage", "chdb")
    with pytest.raises(ValidationError, match="loom lite --move"):
        await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL))
    assert fleet.rows == {}


async def test_the_worker_runs_the_engine_as_asked_and_keeps_no_credentials_once_done(
    fleet: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: dict[str, Any] = {}
    announced: list[list[str]] = []

    def absorb(request: ia.Request, say: Any, stop: Any) -> ia.Outcome:
        seen["request"] = request
        say("absorb globex from ClickHouse https://loom@ch.team-a:8443/loom")
        say("✓ copied 12 rows of globex")
        assert not stop()
        return ia.Outcome(["globex"], rows=12, landed=True)

    async def announce(orgs: list[str]) -> None:
        announced.append(orgs)

    monkeypatch.setattr(ia, "absorb", absorb)
    monkeypatch.setattr(ia, "announce", announce)
    t = await h.handle_absorb(
        InstanceAbsorbInput(
            from_clickhouse=URL, clickhouse_password="pw", orgs=["globex"], apply=True
        )
    )
    assert await _pass() == 1
    assert seen["request"] == ia.Request(
        clickhouse=URL,
        clickhouse_password="pw",
        postgres=None,
        postgres_password=None,
        orgs=("globex",),
        source_root=None,
        live=False,
        dry_run=False,
        actor=t.requested_by,
    )
    done = await h.handle_get(TransferGetInput(transfer_id=t.id))
    assert (done.status, done.attempts, done.error) == ("done", 1, "")
    assert done.result == {
        "lines": [
            "absorb globex from ClickHouse https://loom@ch.team-a:8443/loom",
            "✓ copied 12 rows of globex",
        ],
        "rows": 12,
        "landed": True,
        "owed": {},
    }
    row = fleet.rows[t.id]
    # No credentials stay, in this version or an older one; the orgs' caches were told.
    assert row["sealed"] == "" and fleet.pruned[t.id] == row["version"]
    assert announced == [["globex"]]
    assert await _pass() == 0


async def test_every_org_of_the_source_is_named_before_a_row_of_it_lands(
    fleet: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    named: list[set[tuple[str, str]]] = []
    asked: list[tuple[str, ...]] = []

    def absorb(request: ia.Request, say: Any, stop: Any) -> ia.Outcome:
        named.append(set(fleet.orgs))
        asked.append(request.orgs)
        # The engine reads the source's orgs again: one took on since is brought too.
        return ia.Outcome(["acme", "globex", "hooli"], rows=1)

    monkeypatch.setattr(ia, "source_orgs", lambda request: ["acme", "globex"])
    monkeypatch.setattr(ia, "absorb", absorb)
    t = await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL, live=True, apply=True))
    assert fleet.orgs == set()
    await _pass()
    assert named == [{("acme", t.id), ("globex", t.id)}]
    # Every org the source holds stays one absorb across its passes: the request names none.
    assert asked == [()]
    assert fleet.orgs == {("acme", t.id), ("globex", t.id), ("hooli", t.id)}
    assert fleet.rows[t.id]["orgs"] == ["acme", "globex", "hooli"]


async def test_a_refused_absorb_fails_with_its_report_and_keeps_no_credentials(
    fleet: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    def absorb(request: ia.Request, say: Any, stop: Any) -> ia.Outcome:
        say("absorb globex from ClickHouse https://loom@ch.team-a:8443/loom")
        raise ia.AbsorbRefused("the source still serves (h1 (blue)): stop every process of it")

    monkeypatch.setattr(ia, "absorb", absorb)
    t = await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL, orgs=["globex"]))
    await _pass()
    row = fleet.rows[t.id]
    assert row["status"] == "failed" and row["sealed"] == ""
    assert row["error"] == "the source still serves (h1 (blue)): stop every process of it"
    assert json.loads(row["result"])["lines"] == [
        "absorb globex from ClickHouse https://loom@ch.team-a:8443/loom"
    ]


async def test_credentials_the_root_secret_no_longer_opens_fail_the_absorb(
    fleet: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    t = await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL, orgs=["globex"]))
    monkeypatch.setattr(settings, "jwt_secret", "another-root-secret-0123456789abcdef")
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    monkeypatch.setattr(ia, "absorb", lambda *a: pytest.fail("the engine ran"))
    await _pass()
    row = fleet.rows[t.id]
    assert row["status"] == "failed" and "do not open" in row["error"]
    assert row["sealed"] == ""


async def test_a_running_absorb_saves_its_report_as_it_goes(
    fleet: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(instance_jobs, "_PROGRESS_S", 0.01)
    saved: list[str] = []

    def absorb(request: ia.Request, say: Any, stop: Any) -> ia.Outcome:
        say("  ✓ memory: 3 rows, 1 partition(s) copied")
        (tid,) = fleet.rows
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            row = fleet.rows[tid]
            if row["status"] == "running" and "memory: 3 rows" in row["result"]:
                saved.append(row["result"])
                break
            time.sleep(0.01)
        return ia.Outcome(["globex"], rows=3)

    monkeypatch.setattr(ia, "absorb", absorb)
    await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL, orgs=["globex"], apply=True))
    await _pass()
    assert [json.loads(s) for s in saved] == [
        {"lines": ["  ✓ memory: 3 rows, 1 partition(s) copied"]}
    ]


async def test_a_pass_cut_off_stops_the_copy_and_waits_for_its_thread() -> None:
    started, ended = threading.Event(), threading.Event()

    class Run:
        async def progress(self, row: dict[str, Any], changes: dict[str, Any]) -> None:
            pass

    def work(stop: Any) -> str:
        started.set()
        while not stop():
            time.sleep(0.01)
        ended.set()
        return "stopped"

    task = asyncio.ensure_future(instance_jobs._saving({"id": "t"}, Run(), [], work))  # type: ignore[arg-type]
    await asyncio.to_thread(started.wait, 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    # The claim is let go only once the thread stopped copying.
    assert ended.is_set()


def test_the_copy_stops_between_tables_once_asked(monkeypatch: pytest.MonkeyPatch) -> None:
    copied: list[str] = []
    tables = {n: object() for n in ("memory", "tasks", "namespaces")}
    monkeypatch.setattr(move_ch, "connect", lambda endpoint: object())
    monkeypatch.setattr(cc, "org_tables", lambda client, db: tables)
    monkeypatch.setattr(move_ch, "check_columns", lambda source, target, alias: [])
    monkeypatch.setattr(cc, "recorded", lambda client, db, absorb_id: {})
    monkeypatch.setattr(cc, "sealed_columns", dict)

    class Unit:
        def __init__(self, a: Any, src: Any, dst: Any, st: Any, t: Any, sealed: Any) -> None:
            self.name = next(n for n, v in tables.items() if v is t)

        def absorb(self, done: Any, tr: Any) -> None:
            copied.append(self.name)

    monkeypatch.setattr(cc, "_Unit", Unit)
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    a = cc.Absorb(endpoint, endpoint, ["globex"], "r", "absorb:d:globex", None)
    a.progress = lambda line: None
    a.stop = lambda: copied == ["memory"]
    with pytest.raises(cc.Stopped):
        cc.absorb_all(a)
    assert copied == ["memory"]


def test_a_job_written_before_the_absorb_columns_reads_them_empty() -> None:
    """A build N-1 serving beside this one queues jobs whose payload has no absorb fields."""
    row = {f: "" for f in pg_transfers.FIELDS if f not in ("source", "sealed")}
    for f in ("created_at", "updated_at", "expires_at"):
        row[f] = "2026-01-02T03:04:05+00:00"
    got = pg_transfers._row(uuid.uuid4(), row)
    assert (got["source"], got["sealed"]) == ("", "")
