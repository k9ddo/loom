"""`instance.absorb`: the handler that queues an absorb with its credentials sealed, and the
`instance_transfers` worker that runs `loom instance absorb`'s engine for it, over the
in-memory ledger of `test_instance_transfers`."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
import threading
import time
import uuid
from typing import Any, get_args

import pytest

from server.cli import consolidate_ch as cc
from server.cli import instance_absorb as ia
from server.cli import instance_jobs, move_ch
from server.core.errors import AuthInsufficientError, OverloadedError, ValidationError
from server.core.paths import MIGRATIONS_DIR, REPO_ROOT
from server.core.secrets_at_rest import unseal
from server.identity.api.models_instance import (
    AbsorbSource,
    InstanceAbsorbInput,
    TransferGetInput,
    TransferKind,
    TransferListInput,
)
from server.identity.app import instance_transfers as h
from server.identity.domain import absorb_source, transfer_jobs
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


def test_retention_of_their_own_is_read_from_the_source_s_authority() -> None:
    """Under the Postgres authority the check reads the source's Postgres, which keeps an
    org's retention past the upgrade's copy and its namespaces ahead of their mirror; under
    the ClickHouse authority it reads its ClickHouse."""

    class Rows:
        def __init__(self, rows: list[tuple[str, str]] | None) -> None:
            self.rows = rows

        def query(self, sql: str, parameters: Any) -> Any:
            assert self.rows is not None, "read the source's ClickHouse"
            return type("Result", (), {"result_rows": self.rows})

    class Side:
        def own_retention(self, orgs: list[str]) -> list[str]:
            return ["acme/team"]

    unread = Rows(None)
    with pytest.raises(ia.AbsorbRefused, match="retention of their own: acme/team\\."):
        ia._refuse_custom_retention(unread, "loom", ["acme"], Side())  # type: ignore[arg-type]
    held = Rows([("acme", ""), ("acme", "team")])
    with pytest.raises(ia.AbsorbRefused, match="retention of their own: acme, acme/team\\."):
        ia._refuse_custom_retention(held, "loom", ["acme"], None)
    ia._refuse_custom_retention(Rows([]), "loom", ["acme"], None)


def _checked(side: Any = None, held: tuple[str, ...] = ("acme",)) -> Any:
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    return ia._Checked(
        (object(), endpoint), (object(), endpoint), side, "d", list(held), ia._Telemetry("", "")
    )


def test_a_named_absorb_whose_source_holds_only_its_orgs_finds_its_landing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`absorb` keys a pass by `_absorb_key`: a pass of acme, whose source let its other
    orgs go since acme's absorb landed, finds that landing, not a record of the whole
    source whose first pass would refuse the rows acme's absorb copied."""
    named = "absorb:d:acme"
    monkeypatch.setattr(ia, "_checked", lambda request, say: _checked())
    monkeypatch.setattr(
        cc,
        "recorded",
        lambda client, db, key: (
            {cc.ORGS_RECORD: cc.Done(json.dumps(["acme"]), 1, 0)} if key == named else {}
        ),
    )
    monkeypatch.setattr(
        ia, "_move_row", lambda client, db, key, role: {"state": "moved"} if key == named else None
    )
    lines: list[str] = []
    request = ia.Request(clickhouse="http://source:8123", orgs=["acme"], dry_run=True)
    assert ia.absorb(request, say=lines.append).orgs == ["acme"]
    assert lines[-1] == "✓ acme were absorbed here already"


def _departed(
    monkeypatch: pytest.MonkeyPatch, records: dict[str, dict[Any, Any]], held: list[str]
) -> tuple[list[str], list[tuple[str, list[str], list[str]]], Any]:
    """`absorb` over `records` from a source holding `held`; each pass's plan lines, and for
    a pass that runs, its key, orgs and the orgs it deletes the copies of."""
    states: dict[str, str] = {}
    monkeypatch.setattr(ia, "_checked", lambda request, say: _checked(None, tuple(held)))
    monkeypatch.setattr(cc, "recorded", lambda client, db, key: records.get(key, {}))
    monkeypatch.setattr(
        cc,
        "begun_absorbs",
        lambda client, db, prefix: {k: cc.recorded_orgs(v) for k, v in records.items()},
    )
    monkeypatch.setattr(
        ia,
        "_move_row",
        lambda client, db, key, role: {"state": states[key]} if key in states else None,
    )
    monkeypatch.setattr(ia, "_preflight", lambda *args: {})
    lines: list[str] = []
    runs: list[tuple[str, list[str], list[str]]] = []

    def run(self: Any, request: Any, done: Any, *args: Any, committed: bool = False) -> Any:
        runs.append((self.absorb_id, self.orgs, self.orgs_left(done, committed)))
        return ia.Outcome(self.orgs)

    monkeypatch.setattr(ia._Landing, "run", run)
    fence: list[list[str]] = []
    monkeypatch.setattr(ia._Fence, "write", lambda self, landed, orgs: fence.append(orgs))

    def absorb(*orgs: str, apply: bool = False) -> list[str]:
        lines.clear()
        request = ia.Request(clickhouse="http://source:8123", orgs=orgs, dry_run=not apply)
        return ia.absorb(request, say=lines.append).orgs

    return lines, runs, (absorb, states, fence)


LEFT = (
    "  globex left the source since an earlier pass: the run deletes what was copied of them here"
)


def test_a_named_absorb_whose_source_let_one_of_its_orgs_go_deletes_its_copies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pass of acme and globex, resumed once the source let globex go, keeps their record
    and leaves globex out of the pass, which deletes what earlier passes copied of it here
    (`_Landing._track_orgs`). So does a pass of acme alone, the one a pass beside the
    absorb is sent to. The record then holds acme, and either pass resumes it. Once it
    landed, a run whose orgs the source deleted since says so instead of refusing, and a
    run naming globex, which the source let go before it landed, answers for acme."""
    named = "absorb:d:acme,globex"
    records = {
        named: {
            cc.ORGS_RECORD: cc.Done(json.dumps(["acme", "globex"]), 2, 0),
            ("memory", "all"): cc.Done("p1", 3, 7),
        }
    }
    held = ["acme", "zeta"]
    lines, runs, (absorb, states, fence) = _departed(monkeypatch, records, held)
    for orgs in (("acme", "globex"), ("acme",)):
        assert (absorb(*orgs), lines) == (["acme"], [LEFT])
        assert absorb(*orgs, apply=True) == ["acme"]
    assert runs == [(named, ["acme"], ["globex"])] * 2
    records[named][cc.ORGS_RECORD] = cc.Done(json.dumps(["acme"]), 1, 0)
    for orgs in (("acme", "globex"), ("acme",)):
        assert (absorb(*orgs), lines) == (["acme"], [])
    # A source that holds neither refuses, as an absorb of every org does once it holds none.
    held[:] = ["zeta"]
    with pytest.raises(ia.AbsorbRefused, match="^x holds none of acme, globex now$"):
        absorb("acme", "globex", "acme")
    states[named] = "moved"
    records[named][cc.ORGS_RECORD] = cc.Done(json.dumps(["acme", "globex"]), 2, 0)
    assert absorb("acme", "globex", apply=True) == ["acme", "globex"]
    assert (lines, fence) == (["✓ acme, globex were absorbed here already"], [["acme", "globex"]])
    held[:] = ["acme", "zeta"]
    records[named][cc.ORGS_RECORD] = cc.Done(json.dumps(["acme"]), 1, 0)
    fence.clear()
    assert absorb("acme", "globex", apply=True) == ["acme"]
    assert (lines, fence) == (["✓ acme were absorbed here already"], [["acme"]])


def test_a_pass_naming_every_org_resumes_the_whole_absorb_once_the_source_let_one_go(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pass naming acme and globex, every org the source held, keyed the `*` record. Once
    the source let globex go, the same pass, which no longer names exactly what the source
    holds, resumes `*` and deletes globex's copies; a name no pass copied is refused."""
    whole = "absorb:d:*"
    records = {
        whole: {
            cc.ORGS_RECORD: cc.Done(json.dumps(["acme", "globex"]), 2, 0),
            ("memory", "all"): cc.Done("p1", 3, 7),
        }
    }
    held = ["acme"]
    lines, runs, (absorb, _, _) = _departed(monkeypatch, records, held)
    assert (absorb("acme", "globex"), lines) == (["acme"], [LEFT])
    assert absorb("acme", "globex", apply=True) == ["acme"]
    assert runs == [(whole, ["acme"], ["globex"])]
    with pytest.raises(ia.AbsorbRefused, match="--org acmee: x holds no such org"):
        absorb("acme", "acmee")
    # With an org the source took on since, a pass of some orgs is no pass of every org.
    held[:] = ["acme", "initech"]
    with pytest.raises(ia.AbsorbRefused, match="run it again with no --org"):
        absorb("acme")


class _Planned(Exception):
    pass


@pytest.mark.parametrize("postgres", [False, True])
def test_an_org_a_released_source_took_on_comes_once_it_holds_none_of_those_it_gave(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """An absorb of every org the source held landed acme here; the source, released, took
    on globex and let acme go. Under the ClickHouse authority a pass of globex, which brings
    every org the source holds, keys the record of globex and goes on to its plan, where
    the landed record would refuse globex as taken on. Under the Postgres authority, where
    an absorb takes the whole source once, the landed record refuses it toward a merge."""
    whole = "absorb:d:*"
    monkeypatch.setattr(
        ia, "_checked", lambda request, say: _checked(postgres or None, ("globex",))
    )
    monkeypatch.setattr(
        cc,
        "recorded",
        lambda client, db, key: (
            {cc.ORGS_RECORD: cc.Done(json.dumps(["acme"]), 1, 0)} if key == whole else {}
        ),
    )
    monkeypatch.setattr(
        ia, "_move_row", lambda client, db, key, role: {"state": "moved"} if key == whole else None
    )
    # The landed absorb's record is the one begun here: it brought none of these orgs.
    monkeypatch.setattr(cc, "begun_absorbs", lambda client, db, prefix: {whole: ["acme"]})
    monkeypatch.setattr(ia, "_preflight", lambda *args: {})
    keys: list[str] = []

    def landing(here: Any, there: Any, orgs: list[str], absorb_id: str, *args: Any) -> None:
        keys.append(absorb_id)
        raise _Planned

    monkeypatch.setattr(ia, "_Landing", landing)
    request = ia.Request(clickhouse="http://source:8123", orgs=["globex"], dry_run=True)
    if postgres:
        with pytest.raises(ia.AbsorbRefused, match="holds globex since: merge it with"):
            ia.absorb(request, say=lambda line: None)
        return
    with pytest.raises(_Planned):
        ia.absorb(request, say=lambda line: None)
    assert keys == ["absorb:d:globex"]
    # Without --org too: the pass names every org the source holds.
    with pytest.raises(_Planned):
        ia.absorb(dataclasses.replace(request, orgs=()), say=lambda line: None)
    assert keys == ["absorb:d:globex", "absorb:d:globex"]


def test_a_released_source_s_next_org_names_the_absorb_its_earlier_one_began(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An absorb of every org the source held landed acme; the source, released, let acme
    go and took on globex, whose pass began the record of globex; then it took on beta. A
    first pass of beta and globex, keyed apart from the landed record as globex's was, names
    globex's absorb to finish and beta's --org, where its first pass would refuse globex's
    copied rows as held here toward a merge into rows that absorb still owns."""
    whole, globex = "absorb:d:*", "absorb:d:globex"
    records = {
        whole: {cc.ORGS_RECORD: cc.Done(json.dumps(["acme"]), 1, 0)},
        globex: {cc.ORGS_RECORD: cc.Done(json.dumps(["globex"]), 1, 0)},
    }
    monkeypatch.setattr(ia, "_checked", lambda request, say: _checked(None, ("beta", "globex")))
    monkeypatch.setattr(cc, "recorded", lambda client, db, key: records.get(key, {}))
    monkeypatch.setattr(
        cc,
        "begun_absorbs",
        lambda client, db, prefix: {k: cc.recorded_orgs(v) for k, v in records.items()},
    )
    monkeypatch.setattr(
        ia, "_move_row", lambda client, db, key, role: {"state": "moved"} if key == whole else None
    )
    monkeypatch.setattr(ia, "_target_checks", lambda *args: pytest.fail("ran the first pass"))
    with pytest.raises(ia.AbsorbRefused) as refused:
        ia.absorb(ia.Request(clickhouse="http://source:8123", dry_run=True), say=lambda line: None)
    assert str(refused.value) == (
        "an absorb of globex from x was begun here, which this pass would copy again: run "
        "--org globex until it lands, then bring the others with --org beta"
    )


@pytest.mark.parametrize(
    ("held", "landed", "which", "then"),
    [
        (
            ("acme", "globex"),
            (),
            "an absorb of acme from x was",
            "run --org acme until it lands, then bring the others with --org globex",
        ),
        (
            ("acme", "globex"),
            ("absorb:d:acme",),
            "an absorb of acme from x was",
            "bring the others with --org globex",
        ),
        (
            ("acme", "beta"),
            ("absorb:d:acme", "absorb:d:beta"),
            "absorbs of acme and of beta from x were",
            "each landed here already",
        ),
        (
            ("acme", "beta", "globex"),
            ("absorb:d:beta",),
            "absorbs of acme and of beta from x were",
            "run --org acme until it lands, then bring the others with --org globex",
        ),
    ],
)
def test_a_pass_of_every_org_names_the_absorbs_of_some_begun_here(
    monkeypatch: pytest.MonkeyPatch,
    held: tuple[str, ...],
    landed: tuple[str, ...],
    which: str,
    then: str,
) -> None:
    """A first pass of every org the source holds, once an absorb of some of them was begun
    here, would copy them again, and its first pass would refuse their copied rows as held
    here toward a merge: it names each such absorb, to finish with its own --org, and the
    orgs that come by theirs."""
    monkeypatch.setattr(ia, "_checked", lambda request, say: _checked(None, held))
    monkeypatch.setattr(cc, "recorded", lambda client, db, key: {})
    prefixes: list[str] = []

    def begun(client: Any, db: str, prefix: str) -> dict[str, list[str]]:
        prefixes.append(prefix)
        return {"absorb:d:acme": ["acme"], "absorb:d:beta": ["beta"], "absorb:d:zeta": ["zeta"]}

    monkeypatch.setattr(cc, "begun_absorbs", begun)
    monkeypatch.setattr(
        ia,
        "_move_row",
        lambda client, db, key, role: {"state": "moved"} if key in landed else None,
    )
    monkeypatch.setattr(ia, "_target_checks", lambda *args: pytest.fail("ran the first pass"))
    request = ia.Request(clickhouse="http://source:8123", dry_run=True)
    with pytest.raises(ia.AbsorbRefused) as refused:
        ia.absorb(request, say=lambda line: None)
    assert str(refused.value) == f"{which} begun here, which this pass would copy again: {then}"
    assert prefixes == ["absorb:d:", "absorb:d:"]


@pytest.mark.parametrize(
    ("named", "then"),
    [
        (["acme"], "run --org acme --org globex until it lands"),
        (
            ["acme", "beta"],
            "run --org acme --org globex until it lands, then bring the others with --org beta",
        ),
    ],
)
def test_a_pass_of_some_orgs_names_an_absorb_of_some_of_them_begun_under_another_record(
    monkeypatch: pytest.MonkeyPatch, named: list[str], then: str
) -> None:
    """Under the ClickHouse authority a pass of acme, once a pass of acme and globex began
    their record, would copy acme again, and its first pass would refuse acme's copied rows
    as held here toward a merge, whose rows the begun absorb's next pass deletes: it names
    that absorb to finish, and the orgs that come by their own --org."""
    begun = {
        "absorb:d:acme,globex": {cc.ORGS_RECORD: cc.Done(json.dumps(["acme", "globex"]), 2, 0)}
    }
    held = ("acme", "beta", "globex", "zeta")
    monkeypatch.setattr(ia, "_checked", lambda request, say: _checked(None, held))
    monkeypatch.setattr(cc, "recorded", lambda client, db, key: begun.get(key, {}))
    monkeypatch.setattr(
        cc,
        "begun_absorbs",
        lambda client, db, prefix: {k: cc.recorded_orgs(v) for k, v in begun.items()},
    )
    monkeypatch.setattr(ia, "_move_row", lambda client, db, key, role: None)
    monkeypatch.setattr(ia, "_target_checks", lambda *args: pytest.fail("ran the first pass"))
    request = ia.Request(clickhouse="http://source:8123", orgs=named, dry_run=True)
    with pytest.raises(ia.AbsorbRefused) as refused:
        ia.absorb(request, say=lambda line: None)
    assert str(refused.value) == (
        f"an absorb of acme, globex from x was begun here, which this pass would copy again: {then}"
    )


def test_an_org_the_source_does_not_hold_refuses_before_the_landed_record_is_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typo would key a record no absorb of every org finds: `absorb` refuses it before it
    reads this deployment's record of an earlier landing."""

    def unheld(*args: Any) -> None:
        raise ia.AbsorbRefused("unheld")

    monkeypatch.setattr(ia, "_checked", lambda request, say: _checked())
    monkeypatch.setattr(cc, "recorded", lambda client, db, absorb_id: {})
    monkeypatch.setattr(cc, "begun_absorbs", lambda client, db, prefix: {})
    monkeypatch.setattr(ia, "_refuse_unheld", unheld)
    monkeypatch.setattr(ia, "_move_row", lambda *args: pytest.fail("read the landed record"))
    request = ia.Request(clickhouse="http://source:8123", orgs=["acmee"], dry_run=True)
    with pytest.raises(ia.AbsorbRefused, match="unheld"):
        ia.absorb(request, say=lambda line: None)


@pytest.mark.parametrize("postgres", [False, True])
def test_every_pass_refuses_a_person_the_source_revoked_outright(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """Each side's revocations are read from its authority: the two Postgres under the
    Postgres authority, the two ClickHouse with ClickHouse alone."""
    from server.cli import absorb_revocations

    class Side:
        def revocation_refusal(self, orgs: list[str]) -> str:
            return "revoked on the source's Postgres"

    def ch_refusal(*args: Any) -> str:
        assert not postgres, "read the two Postgres"
        return "revoked on the source's ClickHouse"

    monkeypatch.setattr(ia, "_target_checks", lambda *args: None)
    monkeypatch.setattr(ia, "_refuse_custom_retention", lambda *args: None)
    monkeypatch.setattr(absorb_revocations, "ch_refusal", ch_refusal)
    request = ia.Request(clickhouse="http://source:8123", dry_run=True)
    checked = _checked(Side() if postgres else None)
    store = "Postgres" if postgres else "ClickHouse"
    with pytest.raises(ia.AbsorbRefused, match=f"revoked on the source's {store}"):
        ia._preflight(request, checked, ["acme"], {}, False, lambda line: None)


def test_a_rollback_deletes_the_absorbs_records_as_each_authority_stores_them() -> None:
    """The statements a rollback runs name the ledger's kind column and, under the Postgres
    authority, the job a transfer is, whose payload holds that column."""
    ch = "DELETE FROM loom.instance_transfers WHERE kind = 'absorb'"
    pg = (
        f"DELETE FROM loom.jobs WHERE kind = '{transfer_jobs.KIND}' AND payload->>'kind' = 'absorb'"
    )
    for page in ("operations/upgrades.md", "architecture/rolling-upgrades.md"):
        text = (REPO_ROOT / "docs" / page).read_text()
        assert ch in text and pg in text, page
    assert "kind" in pg_transfers.FIELDS and "absorb" in get_args(TransferKind)


@pytest.mark.parametrize(
    ("given", "kept", "password"),
    [
        ("https://loom:s3cret@ch.team-a:8443/loom", URL, "s3cret"),
        ("http://ch.local", "http://ch.local", ""),
        ("https://us%40er:p%2Fw@h/db", "https://us%40er@h/db", "p/w"),
        # `urlsplit` leaves the password encoded: one decode, so a `%41` in it stays.
        ("https://loom:p%2541@h", "https://loom@h", "p%41"),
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


def test_a_postgres_address_keeps_the_tls_parameters_a_managed_postgres_asks_for() -> None:
    dsn = "postgres://loom:pw@pg.cloud:5432/loom?sslmode=verify-full&sslrootcert=/etc/ca.pem"
    assert absorb_source.postgres(dsn) == (
        "postgres://loom@pg.cloud:5432/loom?sslmode=verify-full&sslrootcert=/etc/ca.pem",
        "pw",
    )


@pytest.mark.parametrize(
    ("given", "why"),
    [
        ("postgres://loom@h/loom?password=pw", "holds only sslmode and sslrootcert, not password"),
        ("postgres://loom@h/loom?sslmode=require&sslkey=/k", "not sslkey"),
        ("postgres://loom@h/loom?sslmode=strict", "sslmode one of"),
        ("postgres://loom@h/loom?sslmode=require&sslmode=disable", "each parameter once"),
        ("postgres://loom@h/loom#frag", "with no fragment"),
    ],
)
def test_a_postgres_address_with_any_other_parameter_is_refused(given: str, why: str) -> None:
    with pytest.raises(absorb_source.BadAddress, match=re.escape(why)):
        absorb_source.postgres(given)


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
    # A directory other than the default is named, so the move runs on the one serving.
    monkeypatch.setattr(settings, "chdb_path", "/data/team-lite")
    with pytest.raises(
        ValidationError,
        match=r"\(`clickhouse-loom-lite --move --path /data/team-lite --to-clickhouse URL`",
    ):
        await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL))
    # An absorb of a source's Postgres lands under the Postgres authority, so Lite names
    # the move to it.
    with pytest.raises(
        ValidationError, match=r"--path /data/team-lite --to-clickhouse URL --to-postgres DSN`"
    ):
        await h.handle_absorb(
            InstanceAbsorbInput(from_clickhouse=URL, from_postgres="postgres://pg/loom")
        )
    for postgres, to in ((None, "URL`"), ("postgres://pg/loom", "URL --to-postgres DSN`")):
        with pytest.raises(ia.AbsorbRefused, match=f"--path /data/team-lite --to-clickhouse {to}"):
            ia._refuse_this_deployment(ia.Request(clickhouse=URL, postgres=postgres))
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


async def test_the_source_s_hosts_pass_the_outbound_host_gate(
    fleet: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In enforce mode the handler refuses a source host the allowlist does not admit, and
    the worker checks again before it connects, for an allowlist changed since the absorb
    was queued. In report mode the worker alone tells the host, once."""
    from server.core import hosts

    told: list[tuple[str, str]] = []
    monkeypatch.setattr(hosts, "_observers", [lambda host, who, mode: told.append((host, mode))])
    hosts._allow_cache.clear()
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "")
    with pytest.raises(ValidationError, match="^from_clickhouse: ch.team-a is not on the outbound"):
        await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL, orgs=["globex"]))
    assert fleet.rows == {}
    pg_dsn = "postgres://loom@pg.team-a:5432/loom"
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "ch.team-a")
    assert h.absorb_egress_refusal(URL, pg_dsn).startswith("from_postgres: pg.team-a is not on")
    assert h.absorb_egress_refusal(URL, None) == ""
    t = await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL, orgs=["globex"]))
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "")
    monkeypatch.setattr(ia, "absorb", lambda *a: pytest.fail("the engine ran"))
    await _pass()
    row = fleet.rows[t.id]
    assert row["status"] == "failed" and row["sealed"] == ""
    assert row["error"].startswith("from_clickhouse: ch.team-a is not on the outbound")
    told.clear()
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    monkeypatch.setattr(ia, "absorb", lambda request, say, stop: ia.Outcome(["globex"]))
    t = await h.handle_absorb(InstanceAbsorbInput(from_clickhouse=URL, orgs=["globex"]))
    assert told == []
    await _pass()
    assert fleet.rows[t.id]["status"] == "done"
    assert told == [("ch.team-a", "report")]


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
    monkeypatch.setattr(move_ch, "appended_tables", lambda client, db: frozenset())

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


def test_a_live_pass_holds_back_the_bots_with_the_accounts_and_grants(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bot mints a token from its own row, whose `ns_roles` reach the orgs' namespaces,
    with no org directory entry: copied early, it would reach content still landing. A
    person's verified alias admits them where a list names it, and an org admin row makes
    a sign-in an org admin, so both wait with the accounts too."""
    copied: list[str] = []
    names = (
        "memory",
        cc.BOTS,
        "namespace_grants",
        "org_admins",
        "person_aliases",
        "org_directory",
    )
    tables = {n: object() for n in names}
    monkeypatch.setattr(move_ch, "connect", lambda endpoint: object())
    monkeypatch.setattr(cc, "org_tables", lambda client, db: tables)
    monkeypatch.setattr(move_ch, "check_columns", lambda source, target, alias: [])
    monkeypatch.setattr(cc, "recorded", lambda client, db, absorb_id: {})
    monkeypatch.setattr(cc, "sealed_columns", dict)
    monkeypatch.setattr(move_ch, "appended_tables", lambda client, db: frozenset())
    monkeypatch.setattr(cc, "held_bots", lambda *args: [])
    monkeypatch.setattr(cc, "bot_filter", lambda *args: cc.NO_FILTER)

    class Unit:
        def __init__(self, a: Any, src: Any, dst: Any, st: Any, t: Any, sealed: Any) -> None:
            self.name = next(n for n, v in tables.items() if v is t)

        def absorb(self, done: Any, tr: Any) -> None:
            copied.append(self.name)

    monkeypatch.setattr(cc, "_Unit", Unit)
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    a = cc.Absorb(endpoint, endpoint, ["globex"], "r", "absorb:d:globex", None, final=False)
    a.progress = lambda line: None
    cc.absorb_all(a)
    assert copied == ["memory"]
    copied.clear()
    cc.absorb_all(dataclasses.replace(a, final=True))
    assert copied == list(names)


def test_the_last_pass_reads_the_names_other_orgs_bots_hold_once_for_bots_and_revocations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With ClickHouse alone, the revocation copy (`commit`) and the bot copy leave out the
    bots of one read of the names other orgs' bots hold here, taken right before both: a
    name another org's bot took between two reads would land its source bot's revocations
    and not the bot, or the other way round."""
    steps: list[Any] = []
    tables = {n: object() for n in ("memory", "service_accounts", cc.BOTS, "namespaces")}
    monkeypatch.setattr(move_ch, "connect", lambda endpoint: object())
    monkeypatch.setattr(cc, "org_tables", lambda client, db: tables)
    monkeypatch.setattr(move_ch, "check_columns", lambda source, target, alias: [])
    monkeypatch.setattr(cc, "recorded", lambda client, db, absorb_id: {})
    monkeypatch.setattr(cc, "sealed_columns", dict)
    monkeypatch.setattr(move_ch, "appended_tables", lambda client, db: frozenset())
    reads = iter([["deployer"], ["taken-since"]])

    def held_bots(client: Any, database: str, orgs: Any) -> list[str]:
        names = next(reads)
        steps.append(("read", names))
        return names

    monkeypatch.setattr(cc, "held_bots", held_bots)

    class Unit:
        def __init__(self, a: Any, src: Any, dst: Any, st: Any, t: Any, sealed: Any) -> None:
            self.a, self.name = a, next(n for n, v in tables.items() if v is t)

        def absorb(self, done: Any, tr: Any) -> None:
            steps.append((self.name, dict(self.a.filters.get(self.name, cc.NO_FILTER)[1])))

    monkeypatch.setattr(cc, "_Unit", Unit)
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    a = cc.Absorb(endpoint, endpoint, ["globex"], "r", "absorb:d:globex", None, final=True)
    a.commit = lambda: steps.append(("revocations", list(a.held)))
    a.progress = lambda line: None
    cc.absorb_all(a)
    assert steps == [
        ("memory", {}),
        ("read", ["deployer"]),
        ("revocations", ["deployer"]),
        (cc.BOTS, {"held_bots": ["deployer"]}),
        ("service_accounts", {}),
        ("namespaces", {}),
    ]


def test_a_job_written_before_the_absorb_columns_reads_them_empty() -> None:
    """A build N-1 serving beside this one queues jobs whose payload has no absorb fields."""
    row = {f: "" for f in pg_transfers.FIELDS if f not in ("source", "sealed")}
    for f in ("created_at", "updated_at", "expires_at"):
        row[f] = "2026-01-02T03:04:05+00:00"
    got = pg_transfers._row(uuid.uuid4(), row)
    assert (got["source"], got["sealed"]) == ("", "")


async def test_an_absorb_naming_an_org_suspended_here_runs_to_its_own_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import org_registry

    async def refused() -> list[str]:
        return ["globex"]  # a leftover of the name, suspended here

    monkeypatch.setattr(org_registry, "work_refused", refused)
    row = {"kind": "absorb", "orgs": ["globex"]}
    # Not held back: the pass runs and its check refuses the org this deployment holds.
    assert await instance_jobs._checked_orgs(row) == (None, [])
    with pytest.raises(instance_jobs._OrgWaits):
        await instance_jobs._checked_orgs({"kind": "export", "orgs": ["globex"]})


async def test_an_absorb_waits_while_the_cell_gate_is_shut(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import org_registry

    async def shut() -> None:
        return None

    monkeypatch.setattr(org_registry, "work_refused", shut)
    with pytest.raises(instance_jobs._OrgWaits):
        await instance_jobs._checked_orgs({"kind": "absorb", "orgs": ["globex"]})


def test_a_pass_refuses_while_a_process_of_the_source_beats_in_its_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the source's processes beat in its Postgres: a pass
    that is not `--live` refuses while one does, though its ClickHouse names none."""

    class Side:
        def revocation_refusal(self, orgs: list[str]) -> str:
            return ""

        def check(self, orgs: list[str], resuming: bool) -> dict[str, int]:
            return {}

        def serving(self) -> list[str]:
            return ["h1 (blue)"]

    for name in ("_target_checks", "_refuse_custom_retention", "_check_bucket_objects"):
        monkeypatch.setattr(ia, name, lambda *args: None)
    monkeypatch.setattr(ia, "_bucket_objects", lambda *args: {})
    monkeypatch.setattr(ia, "_serving", lambda src, database: [])
    request = ia.Request(clickhouse="http://source:8123", dry_run=True)
    with pytest.raises(ia.AbsorbRefused, match=r"the source still serves \(h1 \(blue\)\)"):
        ia._preflight(request, _checked(Side()), ["acme"], {}, False, lambda line: None)
