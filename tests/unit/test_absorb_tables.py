"""`loom instance absorb` appends an org's rows to tables that serve other orgs: a table
keyed across orgs would let a copied row replace another org's, so each one is named."""

from __future__ import annotations

import argparse
import dataclasses
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from server.cli import absorb_objects, instance_absorb, move_ch
from server.cli import consolidate_ch as cc
from server.cli import consolidate_pg as cp
from server.cli.secrets import SEALED
from server.identity.store.deployment_moves import MOVE_COLUMNS

SCHEMA = Path(__file__).resolve().parents[2] / "schemas" / "schema.sql"
# Org tables keyed across orgs whose rows an absorb may still append: why each is safe.
APPENDED_ACROSS_ORGS = {
    "memory_code_link_queue": "a plain MergeTree queue: rows never replace one another",
    "memory_usage_totals": "summed per key with the org's own rows; another org's sum is kept",
    "sso_links": "keyed by email, org and namespace: another org's link is another key",
    "erasure_requests": "keyed by a random id, so a copied request replaces no other org's",
}


def _org_tables() -> dict[str, tuple[str, str]]:
    """Each table of the schema with an `org` column: its engine and sort key."""
    out = {}
    for stmt in re.split(r";\s*\n", SCHEMA.read_text()):
        m = re.search(
            r"CREATE TABLE (?:IF NOT EXISTS )?loom\.`?(\w+)`?\s*\((.*)\)\s*ENGINE\s*=\s*(\w+)",
            stmt,
            re.S,
        )
        if not m or not re.search(r"^\s*`?org`?\s", m.group(2), re.M):
            continue
        # The table's own key, after its ENGINE: a projection's ORDER BY comes before it.
        key = re.search(r"(?:ORDER BY|PRIMARY KEY)\s*\(?\s*([^\n]*)", stmt[m.end() :])
        out[m.group(1)] = (m.group(3), key.group(1) if key else "")
    return out


def test_every_org_table_keyed_across_orgs_is_left_behind_or_named() -> None:
    tables = _org_tables()
    assert len(tables) > 100  # the schema parsed
    across = {
        name
        for name, (engine, key) in tables.items()
        if engine != "KeeperMap"
        and re.split(r"[,\s)]", key.strip().lstrip("("))[0].strip("`") != "org"
    }
    unnamed = across - set(cc.NOT_CARRIED) - {cc.BOTS} - set(APPENDED_ACROSS_ORGS)
    assert not unnamed, (
        "these org tables are keyed across orgs: an absorb's copy could replace another "
        f"org's rows. Leave each behind in NOT_CARRIED or name why appending is safe: {unnamed}"
    )


def test_the_tables_left_behind_and_named_exist() -> None:
    tables = _org_tables()
    named = set(APPENDED_ACROSS_ORGS) | {cc.BOTS} | set(cc.IDENTITY_LAST)
    assert named <= set(tables), named - set(tables)
    own = {"agent_run_claims", "graph_projections", "task_leases", "oauth_state"}
    assert own <= set(cc.NOT_CARRIED)


def test_every_sealed_org_table_is_sealed_again_or_left_behind() -> None:
    org = set(_org_tables())
    sealed = cc.sealed_columns()
    for table, column, path, purpose, _ in SEALED:
        name = table.removeprefix("loom.")
        if name not in org or name in cc.NOT_CARRIED:
            continue
        assert sealed[name].columns.get(column) == purpose, (name, column)
        assert not path
    assert ("knowledge_sources", "approval_enc") in cc.CLEARED


def test_identity_lands_after_the_content_and_the_originals_after_it_in_order() -> None:
    names = ["namespaces", "memory", "namespace_grants", "agent_runs", "sso_links"]
    got = cc.ordered([*names, "document_blobs", "blob_uploads"], absorb_objects.CH_TABLES)
    assert got == [
        "agent_runs",
        "memory",
        "namespace_grants",
        "sso_links",
        "namespaces",
        "blob_uploads",
        "document_blobs",
    ]
    # Under the ClickHouse authority the originals are content.
    assert cc.ordered([*names, "document_blobs"])[:3] == ["agent_runs", "document_blobs", "memory"]


def _watermarks_across_orgs() -> set[tuple[str, str]]:
    """(table, column) of each refreshable view that appends to a table with an `org`
    column and reads its watermark as `max(column)` of that table with no condition."""
    out = set()
    for stmt in re.split(r";\s*\n", SCHEMA.read_text()):
        target = re.search(r"REFRESH [^\n]* APPEND TO loom\.(\w+)", stmt)
        if not target or target.group(1) not in _org_tables():
            continue
        t = target.group(1)
        for col in re.findall(rf"SELECT max\((\w+)\)\s+FROM loom\.{t}\s*\)", stmt):
            out.add((t, col))
    return out


def _appending_views() -> dict[str, str]:
    """Each refreshable view that appends to a table, of the schema or of the SLI roll-up's
    database, by name: its statement."""
    out = {}
    for stmt in re.split(r";\s*\n", SCHEMA.read_text()):
        m = re.search(
            r"CREATE MATERIALIZED VIEW (?:IF NOT EXISTS )?(loom(?:_telemetry)?\.\w+)\s+"
            r"REFRESH [^\n]* APPEND TO",
            stmt,
        )
        if m:
            out[m.group(1)] = stmt
    return out


def _columns(table: str) -> set[str]:
    m = re.search(
        rf"CREATE TABLE (?:IF NOT EXISTS )?loom\.{table}\s*\((.*?)\n\)\s*\nENGINE",
        SCHEMA.read_text(),
        re.S,
    )
    assert m, table
    return set(re.findall(r"^\s*`(\w+)`", m.group(1), re.M))


def _ledgers_folded_past_intake() -> set[tuple[str, str]]:
    """(table, `ingested_at`) of each table with an `org` column a view folds past a mark
    of when this deployment took its rows."""
    out = set()
    for stmt in _appending_views().values():
        if "ingested_at > " in stmt:
            for t in set(re.findall(r"FROM loom\.(\w+)", stmt)) & set(_org_tables()):
                if "ingested_at" in _columns(t):
                    out.add((t, "ingested_at"))
    return out


def test_a_watermark_read_across_orgs_is_reset_on_every_row_an_absorb_copies() -> None:
    # memory_doc_stats and the other roll-ups keep theirs in a sentinel row of org '',
    # which no absorb copies.
    assert _watermarks_across_orgs() | _ledgers_folded_past_intake() == set(cc.RESET)
    assert ("memory_exposure_breadth_hourly", "ts_hwm") in cc.RESET


def test_a_last_pass_waits_on_the_mark_of_each_roll_up_that_sums_the_ledger() -> None:
    """`move_ch.settle_ledger` reads a mark for each view that folds the ledger past one,
    in the table the view appends to, under the floor its view folds past."""
    views = {
        name.split(".")[1]: stmt
        for name, stmt in _appending_views().items()
        if "ingested_at > " in stmt
    }
    marks = move_ch.ledger_marks("loom", "loom_telemetry")
    assert set(views) == set(marks)
    for name, stmt in views.items():
        target = re.search(r"APPEND TO (\w+)\.(\w+)", stmt)
        assert target, name
        mark, floor = marks[name]
        assert f"FROM `{target[1]}`.{target[2]} WHERE " in mark, name
        assert floor in stmt or floor == "toDateTime64(0, 3)", (name, floor)


def test_a_ledger_a_roll_up_sums_past_its_intake_is_taken_at_the_epoch_when_copied() -> None:
    """The cost, spend and SLI roll-ups sum the ledger rows taken since their mark. A
    copied row taken as the source took it is above this deployment's mark when the source
    took it last, and folded here beside the source's roll-up of it, which the absorb
    copies too: taken at the epoch, it is below every mark."""
    folded = _ledgers_folded_past_intake()
    assert folded == {("agent_events", "ingested_at"), ("agent_events_private", "ingested_at")}
    assert {cc.RESET[k] for k in folded} == {"toDateTime64(0, 3)"}
    views = {v for v, stmt in _appending_views().items() if "ingested_at > " in stmt}
    assert views == {
        "loom.agent_cost_rollup_refresh",
        "loom.agent_spend_hourly_refresh",
        "loom_telemetry.sli_minute_refresh",
    }


def test_a_roll_up_folding_past_a_mark_the_source_sets_counts_a_row_folded_twice_once() -> None:
    """A view that folds by a value the source wrote (a memory's version, an exposure's
    time) can fold a copied row here beside the roll-up of it copied from the source. Each
    keeps distinct sets, maxima or a row's latest version, which a second fold leaves as
    they were; a sum or a count would count the row twice, so a summing view folds past
    `ingested_at`, which a copy resets."""
    others = {v: s for v, s in _appending_views().items() if "ingested_at > " not in s}
    assert len(others) >= 5
    for view, stmt in others.items():
        body = stmt.replace("HAVING count() > 0", "")  # a guard against an empty fold
        assert not re.findall(r"\b(?:sum|count|avg|quantile)\w*\(", body), view


def test_a_reset_column_is_set_in_the_copy_and_left_out_of_its_tallies() -> None:
    table = move_ch.Table(
        "memory_exposure_breadth_hourly",
        "AggregatingMergeTree",
        tuple(
            move_ch.Column(n, t, "")
            for n, t in (("hour", "DateTime"), ("org", "String"), ("ts_hwm", "DateTime"))
        ),
        "toYYYYMM(hour)",
    )
    read: list[str] = []

    class Src:
        def query(self, sql: str, **kw: Any) -> Any:
            assert "FROM system.parts" in sql  # the parts a collapsing table is read by
            return argparse.Namespace(result_rows=[("202612_1_1_0",)])

        def raw_stream(self, sql: str, **kw: Any) -> Any:
            read.append(sql)
            assert kw["parameters"]["_part"] == "202612_1_1_0"
            assert kw["settings"]["max_threads"] == 1
            return argparse.Namespace(read=lambda n: b"", close=lambda: None)

    class Dst:
        def raw_insert(self, *, insert_block: Any, **kw: Any) -> Any:
            list(insert_block)
            return argparse.Namespace(written_rows=0)

    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    a = cc.Absorb(endpoint, endpoint, ["globex"], "r", "absorb:d:*", None)
    unit = cc._Unit(a, Src(), Dst(), table, table, None)
    assert unit.rewritten == {"ts_hwm"}
    assert unit._stage("202612", "staging") == 0
    [sql] = read
    assert sql.startswith(
        "SELECT `hour`, `org`, toDateTime(0) AS `ts_hwm` FROM `loom`.`memory_exposure_breadth"
    )
    assert sql.endswith(" AND _part = {_part:String}")


def test_a_filter_joins_the_org_condition() -> None:
    where, params = cc._where(["a", "b"], "202612", ("platform_admin = 0", {"x": 1}))
    assert where == (
        "org IN {orgs:Array(String)} AND platform_admin = 0 AND _partition_id = {p:String}"
    )
    assert params == {"orgs": ["a", "b"], "x": 1, "p": "202612"}


def test_a_value_sealed_under_the_source_root_is_sealed_again_under_this_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import secrets_at_rest as sar
    from server.settings import settings

    monkeypatch.setattr(settings, "jwt_secret", "source-root-0123456789abcdef")
    enc = sar._fernet("code_repos.token", "source-root-0123456789abcdef").encrypt(b"ghp_x")
    monkeypatch.setattr(settings, "jwt_secret", "central-root-0123456789abcdef")
    again = sar.sealed_from("code_repos.token", enc.decode(), "source-root-0123456789abcdef")
    assert again is not None and again != enc.decode()
    assert (
        sar._fernet("code_repos.token", "central-root-0123456789abcdef").decrypt(again.encode())
        == b"ghp_x"
    )
    assert sar.sealed_from("code_repos.token", enc.decode(), "another-root-0123456789") is None
    # One purpose's value never opens as another's.
    assert (
        sar.sealed_from("qa_sources.password", enc.decode(), "source-root-0123456789abcdef") is None
    )


def instance_absorb_pg() -> object:
    from server.core import pg

    return pg


def test_the_absorb_refuses_a_deployment_it_cannot_write(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    args = argparse.Namespace(
        from_clickhouse="https://h",
        from_postgres=None,
        orgs=[],
        source_secret_file=None,
        live=False,
        dry_run=True,
    )
    monkeypatch.setattr(settings, "storage", "chdb")
    with pytest.raises(instance_absorb.AbsorbRefused, match="ClickHouse server"):
        instance_absorb.run_absorb(args)
    monkeypatch.setattr(settings, "storage", "clickhouse")
    # Each side's live memory is read where its authority keeps it.
    monkeypatch.setattr(instance_absorb_pg(), "enabled", lambda: True)
    with pytest.raises(
        instance_absorb.AbsorbRefused,
        match="--from-postgres: this deployment runs on ClickHouse and Postgres",
    ):
        instance_absorb.run_absorb(args)
    monkeypatch.setattr(instance_absorb_pg(), "enabled", lambda: False)
    args.from_postgres = "postgres://team-a/loom"
    with pytest.raises(
        instance_absorb.AbsorbRefused,
        match="--from-postgres: the source runs on ClickHouse and Postgres and this",
    ):
        instance_absorb.run_absorb(args)


@pytest.mark.parametrize(
    ("authority", "here_pg", "refused"),
    [
        ("clickhouse", False, ""),
        ("postgres", True, ""),
        ("clickhouse", True, "Move the source to ClickHouse and Postgres first"),
        ("postgres", False, "move this deployment to ClickHouse and Postgres first"),
        # A switch begun and not finished: its Postgres holds the precopied heads alone.
        ("migrating", True, "finish it there with `loom authority switch --apply`"),
        ("migrating", False, "finish it there with `loom authority switch --apply`"),
        ("something-else", True, "the memory authority 'something-else'"),
    ],
)
def test_an_absorb_joins_two_deployments_of_one_authority(
    authority: str, here_pg: bool, refused: str
) -> None:
    class Src:
        def query(self, sql: str, parameters: object = None) -> object:
            return argparse.Namespace(result_rows=[(authority, "d1")])

    if not refused:
        assert instance_absorb._source_checks(Src(), "loom", here_pg) == "d1"
        return
    with pytest.raises(instance_absorb.AbsorbRefused, match=refused):
        instance_absorb._source_checks(Src(), "loom", here_pg)


class _Source:
    """A source ClickHouse: its deployment_moves rows, its org directory and its orgs,
    answering the reads the fence makes and keeping what it inserts."""

    def __init__(self, orgs: list[str], directory: dict[str, str], moved: bool = False) -> None:
        from server.auth.local_orgs import COLUMNS

        self.orgs = orgs
        self.moved = moved
        self.rows = {
            o: {c: None for c in COLUMNS}
            | {"org": o, "state": state, "version": 3, "origin": "admin", "display_name": o}
            for o, state in directory.items()
        }
        self.inserts: dict[str, list[dict[str, object]]] = {}

    def query(self, sql: str, parameters: dict[str, object] | None = None) -> object:
        from server.auth.local_orgs import COLUMNS

        if "deployment_moves" in sql:
            found = [tuple(_LANDED[c] for c in MOVE_COLUMNS)] if self.moved else []
        elif "org_directory" in sql:
            found = [tuple(r[c] for c in COLUMNS) for r in self.rows.values()]
        else:
            found = [(o,) for o in self.orgs]
        return argparse.Namespace(result_rows=found)

    def insert(
        self, table: str, rows: list[list[object]], column_names: list[str], **_: object
    ) -> None:
        name = table.rsplit(".", 1)[-1]
        self.inserts.setdefault(name, []).extend(
            dict(zip(column_names, r, strict=True)) for r in rows
        )


_LANDED = {
    "move_id": "absorb:d1:initech",
    "role": "target",
    "state": "moved",
    "source": "s",
    "target": "t",
    "from_shape": "clickhouse",
    "to_shape": "clickhouse",
    "started_at": None,
    "updated_at": None,
    "actor": instance_absorb.ACTOR,
}


class _Here:
    """This deployment's ClickHouse, holding namespaces of `orgs`."""

    def __init__(self, orgs: list[str]) -> None:
        self.orgs = orgs

    def query(self, sql: str, parameters: dict[str, object] | None = None) -> object:
        asked = (parameters or {}).get("orgs") or []
        held = [(o, 1) for o in self.orgs if o in asked] if "namespaces" in sql else []
        return argparse.Namespace(result_rows=held)


def _fence(src: _Source, orgs: list[str], here: tuple[str, ...] = ()) -> None:
    fence = instance_absorb._Fence((src, "loom"), (_Here(list(here)), "loom"), src.orgs)
    fence.write(_LANDED, orgs)


def test_a_source_with_no_active_org_left_is_fenced_whole() -> None:
    # hooli was given here by an earlier absorb: suspended there, held here.
    src = _Source(["initech", "hooli"], {"hooli": "suspended"})
    _fence(src, ["initech"], here=("hooli",))
    (moved,) = src.inserts["deployment_moves"]
    assert (moved["role"], moved["state"], moved["move_id"]) == (
        "source",
        "moved",
        _LANDED["move_id"],
    )
    assert "org_directory" not in src.inserts


def test_a_source_that_keeps_an_org_suspends_only_the_orgs_it_gave_away() -> None:
    src = _Source(["initech", "acme", "hooli"], {"acme": "active", "hooli": "active"})
    _fence(src, ["initech", "acme"])
    (record,) = src.inserts["deployment_moves"]
    assert (record["role"], record["state"]) == ("source", "copied")
    written = {r["org"]: r for r in src.inserts["org_directory"]}
    assert set(written) == {"initech", "acme"}
    # The next version of a row the directory holds, a first row for an org it does not.
    assert (written["acme"]["version"], written["acme"]["origin"]) == (4, "admin")
    assert (written["initech"]["version"], written["initech"]["origin"]) == (1, "backfill")
    for row in written.values():
        assert row["state"] == "suspended" and row["suspended_at"] is not None


def test_a_source_fenced_or_released_once_is_not_fenced_again() -> None:
    src = _Source(["initech"], {}, moved=True)
    assert instance_absorb._move_row(src, "loom", _LANDED["move_id"], "source") == _LANDED
    _fence(src, ["initech"])
    assert src.inserts == {}


def test_an_org_suspended_for_another_reason_keeps_the_source_serving_its_rows() -> None:
    # hooli is suspended on the source and was never absorbed here: fencing the source whole
    # would leave its rows where nothing serves them.
    src = _Source(["initech", "hooli"], {"hooli": "suspended"})
    _fence(src, ["initech"])
    (record,) = src.inserts["deployment_moves"]
    assert (record["role"], record["state"]) == ("source", "copied")
    assert {r["org"] for r in src.inserts["org_directory"]} == {"initech"}


def test_every_org_the_source_holds_is_one_absorb_across_its_passes() -> None:
    key = instance_absorb.record_key
    # An org the source took on between passes leaves the record where it was, and a pass
    # that names every org the source holds, a live one did not, finds that record.
    assert key("d1", ["acme"], ["acme"]) == "absorb:d1:*"
    assert key("d1", ["acme", "globex"], ["globex", "acme"]) == "absorb:d1:*"
    assert key("d1", ["acme"], ["acme", "globex"]) == "absorb:d1:acme"


def test_a_named_absorb_resumes_its_record_once_the_source_holds_only_its_orgs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pass of acme, whose source let globex go since an earlier pass of acme alone, brings
    every org the source holds: it resumes the record of acme, landed or not, rather than
    open one whose first pass would refuse the rows acme's passes copied. An absorb of the
    whole source begun here keeps its own record."""
    begun: dict[str, dict[tuple[str, str], cc.Done]] = {}
    states: dict[str, str] = {}
    monkeypatch.setattr(cc, "recorded", lambda client, database, key: begun.get(key, {}))
    monkeypatch.setattr(
        cc,
        "begun_absorbs",
        lambda client, db, prefix: {k: cc.recorded_orgs(v) for k, v in begun.items()},
    )
    monkeypatch.setattr(
        instance_absorb,
        "_move_row",
        lambda client, db, key, role: {"state": states[key]} if key in states else None,
    )
    here = argparse.Namespace(database="loom")
    checked = instance_absorb._Checked(
        (None, None), (None, here), None, "d1", ["acme"], instance_absorb._Telemetry(None, None)
    )
    key = instance_absorb._absorb_key
    assert key(checked, ["acme"]) == "absorb:d1:*"
    begun["absorb:d1:acme"] = {("memory", "all"): cc.Done("p1", 3, 7)}
    assert key(checked, ["acme"]) == "absorb:d1:acme"
    begun.clear()
    states["absorb:d1:acme"] = "moved"
    assert key(checked, ["acme"]) == "absorb:d1:acme"
    begun["absorb:d1:*"] = {("memory", "all"): cc.Done("p1", 3, 7)}
    assert key(checked, ["acme"]) == "absorb:d1:*"
    # A pass of some of the orgs keys its own record.
    some = instance_absorb._Checked(
        (None, None),
        (None, here),
        None,
        "d1",
        ["acme", "globex"],
        instance_absorb._Telemetry(None, None),
    )
    assert key(some, ["acme"]) == "absorb:d1:acme"


def test_a_landed_absorb_of_the_whole_source_that_brought_none_of_the_orgs_keeps_no_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pass of globex, whose released source took globex on and let acme go since an
    absorb of every org it held landed acme here, keys the record of globex under the
    ClickHouse authority. A landed absorb that brought one of the orgs, or one not landed,
    keeps the key, as under the Postgres authority, where an absorb takes the whole source
    once and the orgs it did not bring come by a merge."""
    whole = "absorb:d1:*"
    begun = {whole: {cc.ORGS_RECORD: cc.Done(json.dumps(["acme"]), 1, 0)}}
    states = {whole: "moved"}
    monkeypatch.setattr(cc, "recorded", lambda client, database, key: begun.get(key, {}))
    monkeypatch.setattr(
        cc,
        "begun_absorbs",
        lambda client, db, prefix: {k: cc.recorded_orgs(v) for k, v in begun.items()},
    )
    monkeypatch.setattr(
        instance_absorb,
        "_move_row",
        lambda client, db, key, role: {"state": states[key]} if key in states else None,
    )
    here = argparse.Namespace(database="loom")

    def checked(held: list[str], side: Any = None) -> Any:
        return instance_absorb._Checked(
            (None, None), (None, here), side, "d1", held, instance_absorb._Telemetry(None, None)
        )

    key = instance_absorb._absorb_key
    assert key(checked(["globex"]), ["globex"]) == "absorb:d1:globex"
    assert key(checked(["acme", "globex"]), ["acme", "globex"]) == whole
    assert key(checked(["globex"], side=object()), ["globex"]) == whole
    states[whole] = "copying"
    assert key(checked(["globex"]), ["globex"]) == whole


def test_a_pass_of_some_orgs_refuses_once_an_absorb_of_all_was_begun(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    begun: dict[str, dict[tuple[str, str], cc.Done]] = {}
    states: dict[str, str] = {}
    monkeypatch.setattr(cc, "recorded", lambda client, database, key: begun.get(key, {}))
    monkeypatch.setattr(
        instance_absorb,
        "_move_row",
        lambda client, db, key, role: {"state": states[key]} if key in states else None,
    )
    source = argparse.Namespace(describe="the ClickHouse at team-a")
    checked = instance_absorb._Checked(
        (None, source),
        (None, argparse.Namespace(database="loom")),
        None,
        "d1",
        ["acme", "globex"],
        instance_absorb._Telemetry(None, None),
    )
    instance_absorb._refuse_beside_whole(checked)
    begun["absorb:d1:*"] = {("memory", "all"): cc.Done("p1", 3, 7)}
    states["absorb:d1:*"] = "copying"
    with pytest.raises(
        instance_absorb.AbsorbRefused,
        match="an absorb of every org the ClickHouse at team-a holds was begun here: run it "
        "again with no --org",
    ):
        instance_absorb._refuse_beside_whole(checked)
    # Once it landed, an org the source took on since comes by its own absorb.
    states["absorb:d1:*"] = "moved"
    instance_absorb._refuse_beside_whole(checked)


@pytest.mark.parametrize(
    ("postgres", "how"),
    [
        (False, "bring them with --org initech --org umbrella"),
        # An absorb under the Postgres authority brings every org the source holds.
        (True, "merge them with `loom instance merge`"),
    ],
)
def test_a_landed_absorb_of_every_org_names_the_orgs_the_source_took_on_since(
    postgres: bool, how: str
) -> None:
    refuse = instance_absorb._refuse_taken_on
    refuse(["acme", "globex"], ["acme", "globex"], postgres=postgres)
    refuse(["acme", "globex"], ["acme"], postgres=postgres)
    with pytest.raises(
        instance_absorb.AbsorbRefused,
        match=re.escape(f"landed acme, globex here; it holds initech, umbrella since: {how}"),
    ):
        refuse(["acme", "globex"], ["acme", "initech", "umbrella"], postgres=postgres)


class _Recorder:
    """This deployment's ClickHouse as an absorb's org record and deletes see it."""

    def __init__(self, done: dict[tuple[str, str], cc.Done]) -> None:
        self.done = done
        self.records: list[list[str]] = []

    def insert(self, table: str, rows: list[list[Any]], **kw: Any) -> None:
        assert table == "loom.move_partitions" and rows[0][1:3] == ["", "orgs"]
        self.records.append(json.loads(rows[0][3]))


@pytest.mark.parametrize("committed", [False, True])
def test_an_org_that_left_the_source_between_passes_takes_what_was_copied_of_it(
    monkeypatch: pytest.MonkeyPatch, committed: bool
) -> None:
    from server.core import object_store

    done = {cc.ORGS_RECORD: cc.Done(json.dumps(["acme", "globex"]), 2, 0)}
    dst = _Recorder(done)
    deleted: list[Any] = []
    monkeypatch.setattr(
        cc,
        "drop_orgs",
        lambda client, db, orgs: deleted.append(("rows", db, orgs)) or {"memory": 4},
    )
    monkeypatch.setattr(
        cc,
        "copied_objects",
        lambda client, db, orgs, root: (deleted.append(("named", orgs, root)), ["s3://c/o"])[1],
    )

    async def delete_locations(locations: list[str]) -> None:
        deleted.append(("objects", locations))

    monkeypatch.setattr(object_store, "delete_locations", delete_locations)
    monkeypatch.setattr(
        absorb_objects, "here", lambda: absorb_objects.Relocation("s3://central/loom")
    )

    class Side:
        def drop_worker_state(self, orgs: list[str]) -> int:
            deleted.append(("state", orgs))
            return 1

    landing = instance_absorb._Landing(
        there=(None, None),
        here=(dst, argparse.Namespace(database="loom")),
        orgs=["acme", "initech"],
        absorb_id="absorb:d1:*",
        landed=None,
        side=Side(),  # type: ignore[arg-type]
        fence=None,  # type: ignore[arg-type]
        telemetry=instance_absorb._Telemetry(None, "loom_telemetry"),
    )
    lines: list[str] = []
    if committed:
        with pytest.raises(
            instance_absorb.AbsorbRefused,
            match="copy brought acme, globex, and the source holds acme, initech now",
        ):
            landing._track_orgs(done, True, lines.append)
        assert (dst.records, deleted) == ([], [])
        # The same orgs as the copy's pass a rerun through.
        landing.orgs = ["acme", "globex"]
        landing._track_orgs(done, True, lines.append)
        assert (dst.records, deleted, lines) == ([], [], [])
        return
    landing._track_orgs(done, False, lines.append)
    # The new org is recorded before a row of it lands, the one that left after its rows go.
    assert dst.records == [["acme", "globex", "initech"], ["acme", "initech"]]
    assert deleted == [
        ("named", ["globex"], "s3://central/loom"),
        ("objects", ["s3://c/o"]),
        ("rows", "loom", ["globex"]),
        ("rows", "loom_telemetry", ["globex"]),
        ("state", ["globex"]),
    ]
    assert lines == [
        "  globex left the source since an earlier pass; deleted what was copied of them "
        "here: 8 rows, 1 objects in this deployment's bucket, 1 vector state rows"
    ]
    # A later pass with the same orgs writes nothing.
    dst.records.clear()
    landing._track_orgs(
        {cc.ORGS_RECORD: cc.Done(json.dumps(["acme", "initech"]), 2, 0)}, False, lines.append
    )
    assert dst.records == []


def test_the_orgs_a_source_holds_are_read_once_its_version_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The worker names an absorb's orgs before its pass: a source of another version
    refuses first, as the pass would, since it may hold none of the tables they are read
    from."""
    from server.cli import move_ch

    def older(*args: object) -> None:
        raise instance_absorb.AbsorbRefused("the source is on an older Loom version")

    def unread(*args: object) -> list[str]:
        raise AssertionError("the orgs were read before the version was checked")

    monkeypatch.setattr(instance_absorb_pg(), "enabled", lambda: False)
    monkeypatch.setattr(move_ch, "connect", lambda endpoint: object())
    monkeypatch.setattr(move_ch, "refuse_rebuilding", lambda client, database: None)
    monkeypatch.setattr(instance_absorb, "_source_checks", lambda client, database, pg: "d1")
    monkeypatch.setattr(instance_absorb, "_check_versions", older)
    monkeypatch.setattr(instance_absorb, "_held_there", unread)
    every = instance_absorb.Request(clickhouse="https://team-a:8443/loom")
    with pytest.raises(instance_absorb.AbsorbRefused, match="older Loom version"):
        instance_absorb.source_orgs(every)
    named = instance_absorb.Request(clickhouse="https://team-a:8443/loom", orgs=("b", "a", "b"))
    assert instance_absorb.source_orgs(named) == ["a", "b"]


def test_a_unit_recorded_for_other_orgs_is_judged_by_its_tally() -> None:
    def org_set(orgs: list[str]) -> str:
        return cc.Absorb(None, None, orgs, "r", "a", None).org_set  # type: ignore[arg-type]

    assert org_set(["acme", "globex"]) == org_set(["globex", "acme"])
    assert org_set(["acme"]) != org_set(["acme", "globex"])


def test_a_pass_while_the_source_serves_refuses_once_its_postgres_was_copied() -> None:
    live = instance_absorb.Request(clickhouse="https://h", live=True)
    last = instance_absorb.Request(clickhouse="https://h")
    with pytest.raises(instance_absorb.AbsorbRefused, match="finish with the last pass"):
        instance_absorb._check_pass(live, True)
    instance_absorb._check_pass(last, True)
    instance_absorb._check_pass(live, False)


@pytest.mark.parametrize("org", ["*", "-", ""])
def test_an_org_named_on_the_command_line_must_name_a_tenant(org: str) -> None:
    request = instance_absorb.Request(clickhouse="https://h", orgs=(org,))
    source = argparse.Namespace(describe="s")
    with pytest.raises(instance_absorb.AbsorbRefused, match="--org"):
        instance_absorb._absorbed_orgs(request, ["acme"], source)


def test_an_org_named_that_the_source_does_not_hold_is_refused() -> None:
    source = argparse.Namespace(describe="the ClickHouse at team-a")
    with pytest.raises(
        instance_absorb.AbsorbRefused,
        match=r"--org acmee: the ClickHouse at team-a holds no such org \(it holds acme, globex\)",
    ):
        instance_absorb._refuse_unheld(["acmee"], ["acme", "globex"], False, source)
    # Once the record was begun, its first pass found each org it names on the source: one
    # the source let go since is still named, and the pass deletes what was copied of it.
    instance_absorb._refuse_unheld(["initech"], ["acme"], True, source)
    instance_absorb._refuse_unheld(["acme"], ["acme"], False, source)


def test_the_tables_whose_rows_name_a_bucket_object_are_the_ones_that_can() -> None:
    named = {
        m.group(1)
        for m in re.finditer(
            r"CREATE TABLE (?:IF NOT EXISTS )?loom\.`?(\w+)`?\s*\(([^;]*?)\)\s*ENGINE",
            SCHEMA.read_text(),
            re.S,
        )
        if re.search(r"^\s*`location`\s", m.group(2), re.M)
    }
    assert named == set(absorb_objects.CH_TABLES)


class _Located:
    """A source whose `document_blobs` names objects under one root, of which `sample`
    is one."""

    def __init__(self, n: int, root: str = "s3://team/loom/originals") -> None:
        self.n, self.root = n, root
        self.sql: list[str] = []

    def query(self, sql: str, parameters: object = None) -> object:
        self.sql.append(sql)
        rows = [(self.root, self.n, f"{self.root}/globex/team/{'a' * 64}/w1")]
        return argparse.Namespace(result_rows=rows if self.n and "document_blobs" in sql else [])


def _found(src: _Located) -> dict[str, tuple[int, dict[str, str]]]:
    return {"ClickHouse": instance_absorb._bucket_objects(src, "loom", ["globex"])}


def test_originals_in_the_source_s_bucket_refuse_a_deployment_with_none_to_copy_them_into(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(absorb_objects, "here", lambda: None)
    with pytest.raises(instance_absorb.AbsorbRefused, match="2 rows of these orgs name objects"):
        instance_absorb._check_bucket_objects(_found(_Located(2)), print)
    # A source with no original in a bucket needs none here.
    instance_absorb._check_bucket_objects(_found(_Located(0)), print)


def test_originals_under_this_deployment_s_own_prefix_or_one_nested_with_it_refuse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(absorb_objects, "here", lambda: absorb_objects.Relocation("s3://team/loom"))
    for root in ("s3://team/loom", "s3://team/loom/originals", "s3://team"):
        with pytest.raises(instance_absorb.AbsorbRefused, match="shares keys"):
            instance_absorb._check_bucket_objects(_found(_Located(1, root)), print)


def test_originals_this_deployment_reads_are_planned_into_its_bucket_and_others_refuse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import object_store

    monkeypatch.setattr(
        absorb_objects, "here", lambda: absorb_objects.Relocation("s3://central/loom/originals")
    )
    probed: list[str] = []
    monkeypatch.setattr(object_store, "readable", lambda loc: probed.append(loc.uri()) or True)
    said: list[str] = []
    instance_absorb._check_bucket_objects(_found(_Located(3)), said.append)
    assert probed == [f"s3://team/loom/originals/globex/team/{'a' * 64}/w1"]
    assert said == [
        "  3 rows name objects under s3://team/loom/originals: each object is copied into "
        "this deployment's bucket (s3://central/loom/originals) before its row lands"
    ]
    monkeypatch.setattr(object_store, "readable", lambda loc: False)
    with pytest.raises(instance_absorb.AbsorbRefused, match="credentials do not read"):
        instance_absorb._check_bucket_objects(_found(_Located(3)), print)


def test_originals_both_stores_name_are_planned_once_and_each_root_is_probed_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the source's ClickHouse and Postgres rows name the same
    originals: one plan line, the larger count, a probe per root."""
    from server.core import object_store

    monkeypatch.setattr(
        absorb_objects, "here", lambda: absorb_objects.Relocation("s3://central/loom/originals")
    )
    probed: list[str] = []
    monkeypatch.setattr(object_store, "readable", lambda loc: probed.append(loc.uri()) or True)
    said: list[str] = []
    found = _found(_Located(3))
    found["Postgres"] = (4, {"s3://team/loom/originals": "s3://team/loom/originals/globex/x/w2"})
    instance_absorb._check_bucket_objects(found, said.append)
    assert probed == ["s3://team/loom/originals/globex/x/w2"]
    assert said == [
        "  4 rows name objects under s3://team/loom/originals: each object is copied into "
        "this deployment's bucket (s3://central/loom/originals) before its row lands"
    ]


@dataclass
class _U:
    """One unit of a table's absorb, as the source and this deployment hold it."""

    source: tuple[int, int]  # the source's tally of the orgs' rows now
    final: tuple[int, int] | None = None  # the same read with FINAL, when merges changed it
    parts: str = "p"  # the source's part set now
    mark: int = 5  # the highest block number or mutation version of its parts now
    record: str | None = None  # None, "same" (its parts now), "was" (others), "fewer" (orgs)
    unsealed: bool = False  # the record's pass left its sealed values out
    was_mark: int = 5  # the mark the record holds
    was_tally: tuple[int, int] = (0, 0)  # the tally the record holds
    held: bool = True  # the source holds rows of the orgs there
    exists: bool = True  # the source holds the partition
    here_all: bool = False  # every row of it is here already


def _absorb_units(
    monkeypatch: pytest.MonkeyPatch,
    committed: bool,
    units: dict[str, _U],
    orgs: tuple[str, ...] = ("globex",),
    table_name: str = "memory",
    sealed: cc.Sealed | None = None,
    reseal: Any = None,
    appended: frozenset[str] = frozenset(),
) -> dict[str, list[str]]:
    """Drive one table's absorb over `units`, by partition id: what it copied from the
    source, attached here, recorded and deleted here; `sealed`, the table's sealed columns,
    which a pass converts with `reseal` (None: without the source's root secret)."""
    src = object()
    out: dict[str, list[str]] = {"copied": [], "attached": [], "recorded": [], "dropped": []}
    if sealed is not None:
        out["unsealed"] = []  # the units recorded as copied without the secret

    def command(sql: str, parameters: Any = None, **kw: Any) -> None:
        if "ATTACH PARTITION" in sql:
            out["attached"].append(parameters["p"])

    dst = argparse.Namespace(command=command)
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    a = cc.Absorb(endpoint, endpoint, list(orgs), "r", "absorb:d:*", reseal)
    a.after_copy = frozenset(absorb_objects.CH_TABLES)
    fewer = cc.Absorb(endpoint, endpoint, list(orgs[:1]), "r", "absorb:d:*", None).org_set
    a.committed = committed
    a.appended = appended
    table = move_ch.Table(table_name, "ReplacingMergeTree", (), "toYYYYMM(created_at)")

    def now(pid: str) -> move_ch.Partition:
        return move_ch.Partition(pid, units[pid].parts, 1, 1, False, units[pid].mark)

    def was(pid: str) -> str:
        u = units[pid]
        mark = cc.UNSEALED if u.unsealed else ""
        if u.record == "same":
            return cc.unit_parts(a.org_set + mark, {pid: now(pid)})
        if u.record == "fewer":
            return cc.unit_parts(fewer + mark, {pid: now(pid)})
        then = move_ch.Partition(pid, "older", 1, 1, False, u.was_mark)
        return cc.unit_parts(a.org_set + mark, {pid: then})

    staged: list[str] = []

    def stage_checked(self: Any, pid: str, staging: str) -> tuple[int, tuple[int, int]]:
        out["copied"].append(pid)
        staged.append(pid)
        return units[pid].source[0], units[pid].final or units[pid].source

    def org_tally(client: Any, db: str, t: Any, orgs: Any, part: str, **kw: Any) -> tuple[int, int]:
        u = units[part]
        return (u.final or u.source) if kw.get("final") else u.source

    monkeypatch.setattr(
        move_ch, "partitions", lambda c, db, t: {p: now(p) for p, u in units.items() if u.exists}
    )
    monkeypatch.setattr(
        cc,
        "_org_partitions",
        lambda c, db, t, orgs, extra: {p: 1 for p, u in units.items() if u.held},
    )
    monkeypatch.setattr(cc, "org_tally", org_tally)

    def record(d: Any, a: Any, t: Any, pid: str, sets: str, tally: Any) -> None:
        out["recorded"].append(pid)
        if cc.UNSEALED in sets:
            out["unsealed"].append(pid)

    monkeypatch.setattr(cc, "record", record)
    monkeypatch.setattr(move_ch, "create_staging", lambda *a: "staging")
    monkeypatch.setattr(cc._Unit, "_stage_checked", stage_checked)
    monkeypatch.setattr(cc, "_staged_partitions", lambda *a: [staged[-1]])
    monkeypatch.setattr(cc._Unit, "_landed", lambda self, staging, part: units[part].here_all)
    monkeypatch.setattr(cc._Unit, "_drop_ours", lambda self, pid: out["dropped"].append(pid))
    done = {p: cc.Done(was(p), *u.was_tally) for p, u in units.items() if u.record}
    unit = cc._Unit(a, src, dst, table, table, sealed)
    unit.absorb(done, cc.TableReport(table_name))
    return {k: sorted(v) for k, v in out.items()}


_TOKENS = cc.Sealed({"github_token_enc": "code-repo-token"})


def test_a_pass_with_the_source_s_secret_copies_again_the_units_one_without_it_left_unsealed(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A pass without the source's root secret writes a sealed column empty; the tally
    leaves rewritten columns out, so a later pass with the secret finds the unit unchanged
    and would keep it, with the tokens never landing."""
    units = {
        "unsealed": _U((3, 7), record="same", was_tally=(3, 7), unsealed=True),
        "sealed": _U((3, 7), record="same", was_tally=(3, 7)),
    }
    secret = lambda purpose, value: value  # noqa: E731 — a resealer that opens every value
    got = _absorb_units(
        monkeypatch, False, units, table_name="code_repos", sealed=_TOKENS, reseal=secret
    )
    assert got["copied"] == got["dropped"] == got["recorded"] == ["unsealed"]
    assert got["unsealed"] == []
    # Without the secret the record keeps saying so; a unit copied with it stands as it is.
    got = _absorb_units(monkeypatch, False, units, table_name="code_repos", sealed=_TOKENS)
    assert got["copied"] == []
    assert got["unsealed"] == []  # nothing recorded again: both read as their records
    # Once the Postgres copy committed, the orgs are served here and no unit is copied
    # over: the unit keeps how it was copied, and the pass goes on, naming the table, so a
    # rerun with the secret after a later failure resumes too.
    capsys.readouterr()
    got = _absorb_units(
        monkeypatch, True, units, table_name="code_repos", sealed=_TOKENS, reseal=secret
    )
    assert got["copied"] == got["dropped"] == got["recorded"] == []
    said = capsys.readouterr().out
    assert "code_repos: an earlier pass copied unsealed without the source's root secret" in said
    assert "set those credentials again here" in said


def test_a_unit_kept_by_a_pass_without_the_secret_keeps_the_mark_of_its_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A merge moved the part set; the orgs' rows read as recorded, so only the record moves on.
    units = {
        "sealed": _U((3, 7), record="was", was_tally=(3, 7)),
        "unsealed": _U((3, 7), record="was", was_tally=(3, 7), unsealed=True),
    }
    got = _absorb_units(monkeypatch, False, units, table_name="code_repos", sealed=_TOKENS)
    assert got["copied"] == []
    assert got["recorded"] == ["sealed", "unsealed"]
    assert got["unsealed"] == ["unsealed"]


def test_a_unit_whose_source_only_merged_or_expired_rows_stands_after_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A merge collapses a ReplacingMergeTree's versions, which a read with FINAL does not
    see, and a TTL deletes rows: the source's tally changes with no write, and no part
    takes a number above the mark."""
    units = {
        "unchanged": _U((3, 7), record="same", was_tally=(3, 7)),
        "renamed": _U((3, 7), record="was", was_tally=(3, 7)),
        "merged": _U((2, 5), final=(3, 7), record="was", was_tally=(3, 7)),
        "expired": _U((1, 2), mark=4, record="was", was_tally=(3, 7)),
        "dropped-by-ttl": _U((0, 0), record="was", was_tally=(3, 7), held=False, exists=False),
    }
    got = _absorb_units(monkeypatch, True, units)
    assert got == {
        "copied": [],
        "attached": [],
        "recorded": ["dropped-by-ttl", "expired", "merged", "renamed"],
        "dropped": [],
    }
    # Before the commit the units whose rows changed are copied over what was attached; a
    # merged one reads as recorded and stands.
    got = _absorb_units(monkeypatch, False, units)
    assert got["copied"] == got["dropped"] == ["dropped-by-ttl", "expired"]


def test_an_appended_unit_whose_orgs_rows_all_expired_stands_after_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A TTL that drops whole parts takes the orgs' rows of a day while the stopped source's
    views still append their org '' marks there: the orgs hold no rows of the partition, its
    mark rose, and the unit stands as one with a row left does."""
    units = {"20261201": _U((0, 0), mark=9, record="was", was_mark=5, was_tally=(3, 7), held=False)}
    got = _absorb_units(
        monkeypatch,
        True,
        units,
        table_name="agent_spend_hourly",
        appended=frozenset({"agent_spend_hourly"}),
    )
    assert got == {"copied": [], "attached": [], "recorded": ["20261201"], "dropped": []}
    # In a table no view appends to, a mark past the record is a write of the source's.
    with pytest.raises(cc.Diverged, match="20261201"):
        _absorb_units(monkeypatch, True, units, table_name="agent_spend_hourly")


def test_a_unit_whose_source_took_other_orgs_rows_and_merged_stands_after_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stopped source's refreshable views still append their org '' marks each minute,
    which raise the partition's mark, and its merges collapse the orgs' rows: read with
    FINAL they are as recorded, so the unit stands and is recorded again."""
    units = {"202612": _U((2, 5), final=(1, 3), mark=9, record="was", was_mark=5, was_tally=(1, 3))}
    got = _absorb_units(monkeypatch, True, units, table_name="agent_cost_rollup_daily")
    assert got == {"copied": [], "attached": [], "recorded": ["202612"], "dropped": []}


def test_a_roll_up_unit_whose_rows_expired_while_its_views_appended_stands_after_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stopped source's views append their org '' marks each minute, which raise the
    partition's mark, while a TTL deletes some of the orgs' rows: the tally moved and so
    did the mark, though the source wrote none of the orgs' rows."""
    units = {"202612": _U((1, 2), mark=9, record="was", was_mark=5, was_tally=(3, 7))}
    roll_up = "agent_cost_rollup_daily"
    got = _absorb_units(monkeypatch, True, units, table_name=roll_up, appended=frozenset({roll_up}))
    assert got == {"copied": [], "attached": [], "recorded": ["202612"], "dropped": []}
    # A table no view appends to is written by the source's own processes alone.
    with pytest.raises(cc.Diverged):
        _absorb_units(monkeypatch, True, units, table_name=roll_up)


@pytest.mark.parametrize(
    "tally", [(4, 9), (3, 8)], ids=["a row of the orgs more", "a row of theirs changed"]
)
def test_a_roll_up_unit_written_with_the_orgs_rows_after_the_commit_refuses(
    monkeypatch: pytest.MonkeyPatch, tally: tuple[int, int]
) -> None:
    """The views' marks hide no write of the orgs' rows: a fold or an insert of theirs
    leaves as many rows or more."""
    units = {"202612": _U(tally, mark=9, record="was", was_mark=5, was_tally=(3, 7))}
    roll_up = "agent_cost_rollup_daily"
    with pytest.raises(cc.Diverged, match=f"{roll_up}: .* in 202612 changed since"):
        _absorb_units(monkeypatch, True, units, table_name=roll_up, appended=frozenset({roll_up}))


def test_the_tables_a_refreshable_view_appends_to_are_read_from_each_view() -> None:
    views = re.findall(r"CREATE MATERIALIZED VIEW .*?;", SCHEMA.read_text(), re.S)
    targets = {m.groups() for v in views if (m := re.search(r"\bAPPEND TO (\w+)\.(\w+)", v))}
    rows = [("loom", v) for v in views if " APPEND TO " in v]
    client = argparse.Namespace(query=lambda sql: argparse.Namespace(result_rows=rows))
    for database in ("loom", "loom_telemetry"):
        want = {t for db, t in targets if db == database}
        assert want and move_ch.appended_tables(client, database) == want, database


@pytest.mark.parametrize(
    "unit",
    [
        _U((4, 9), mark=6, record="was", was_tally=(3, 7)),  # an insert since the copy
        _U((2, 5), mark=9, record="was", was_tally=(3, 7)),  # a mutation (a delete) since
        _U((0, 0), mark=9, record="was", was_tally=(3, 7), held=False),  # every row deleted
        _U((2, 5)),  # a content unit the run that committed did not copy: written since
    ],
    ids=["insert", "mutation", "deleted", "unrecorded"],
)
def test_a_unit_the_source_wrote_to_after_the_commit_refuses_and_copies_nothing(
    monkeypatch: pytest.MonkeyPatch, unit: _U
) -> None:
    units = {"new": _U((2, 5), record="same", was_tally=(1, 1)), "diverged": unit}
    with pytest.raises(cc.Diverged, match="memory: .* in diverged changed since the Postgres"):
        _absorb_units(monkeypatch, True, units)
    got = _absorb_units(monkeypatch, False, units)
    assert "diverged" in got["copied"] or not unit.held


def test_a_late_unit_lands_beside_what_this_deployment_wrote_since_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A sign-in here between the Postgres commit and the sign-in links' unit writes a link
    of the orgs: the source's rows join it, and nothing here is deleted. A staged partition
    whose every row is here already (a run stopped between its attach and its record) is
    recorded and not attached again."""
    units = {"202611": _U((2, 5)), "202612": _U((3, 7), here_all=True)}
    got = _absorb_units(monkeypatch, True, units, table_name="sso_links")
    assert got == {
        "copied": ["202611", "202612"],
        "attached": ["202611"],
        "recorded": ["202611", "202612"],
        "dropped": [],
    }
    # Before the commit, a late unit replaces what an earlier pass attached of the orgs.
    got = _absorb_units(monkeypatch, False, units, table_name="sso_links")
    assert got["attached"] == got["dropped"] == ["202611", "202612"]


def test_a_unit_recorded_for_other_orgs_diverges_after_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    units = {"p1": _U((5, 9), record="fewer", was_tally=(3, 7))}
    with pytest.raises(cc.Diverged):
        _absorb_units(monkeypatch, True, units, ("acme", "globex"))


def test_a_write_raises_a_partition_s_mark_and_a_merge_or_ttl_does_not() -> None:
    def p(pid: str, mark: int) -> move_ch.Partition:
        return move_ch.Partition(pid, "x", 1, 1, False, mark)

    rec = cc.unit_parts("o", {"1": p("1", 5), "2": p("2", 8)})
    assert rec.split("/")[0] == "o" and rec.endswith("/1:5,2:8")
    whole = move_ch.WHOLE
    assert not cc.wrote_since(rec, {"1": p("1", 5), "2": p("2", 8)}, whole)
    assert not cc.wrote_since(rec, {"1": p("1", 3)}, whole)  # a partition expired whole
    assert cc.wrote_since(rec, {"1": p("1", 6), "2": p("2", 8)}, whole)
    # A partition the record lacks counts once it holds the orgs' rows, not before: until
    # then it holds only other orgs' rows.
    now = {"1": p("1", 5), "2": p("2", 8), "3": p("3", 1)}
    assert cc.wrote_since(rec, now, whole, {"3"})
    assert not cc.wrote_since(rec, now, whole, {"1"})
    # One the record names counts after its rows of the orgs are gone (a delete).
    assert cc.wrote_since(rec, {"1": p("1", 5), "2": p("2", 9)}, whole, {"1"})
    one = cc.unit_parts("o", {"2": p("2", 8)})
    assert not cc.wrote_since(one, {"1": p("1", 99), "2": p("2", 8)}, "2")
    assert cc.wrote_since(one, {"2": p("2", 9)}, "2")
    assert not cc.wrote_since(one, {}, "2")


def test_a_unit_copied_whole_spans_the_source_partitions_that_hold_the_orgs_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A table partitioned on the source and not here (a deployment moved to Postgres
    beside one created under it) is one unit. Another org's write to a partition without
    the orgs' rows changes neither the part set its read is checked by nor, once the
    Postgres copy committed, its record; a TTL in one with them leaves the copy standing,
    and a write there refuses."""
    parts = {"acme": ("a", 5), "initech": ("i", 5)}  # part set, mark

    def partitions(*a: Any) -> dict[str, move_ch.Partition]:
        return {p: move_ch.Partition(p, s, 1, 1, False, m) for p, (s, m) in parts.items()}

    monkeypatch.setattr(move_ch, "partitions", partitions)
    monkeypatch.setattr(cc, "_org_partitions", lambda c, db, t, orgs, extra: {"acme": 3})
    monkeypatch.setattr(
        cc, "org_tally", lambda *a, **kw: (3, 7) if parts["acme"][0] == "a" else (2, 5)
    )
    recorded: list[tuple[str, str]] = []
    monkeypatch.setattr(
        cc, "record", lambda d, a, t, pid, sets, tally: recorded.append((pid, sets))
    )
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    a = cc.Absorb(endpoint, endpoint, ["acme"], "r", "absorb:d:*", None)
    a.committed = True
    there = move_ch.Table("namespaces", "ReplacingMergeTree", (), "org")
    unit = cc._Unit(
        a, object(), object(), there, dataclasses.replace(there, partition_key=""), None
    )
    assert not unit.by_partition
    read = unit._source_parts(None)
    done = {move_ch.WHOLE: cc.Done(cc.unit_parts(a.org_set, {"acme": partitions()["acme"]}), 3, 7)}

    parts["initech"] = ("i2", 9)
    assert unit._source_parts(None) == read
    unit.absorb(done, cc.TableReport("namespaces"))
    assert recorded == []

    parts["acme"] = ("a2", 5)  # a TTL merge: new parts, no higher mark
    assert unit._source_parts(None) != read
    unit.absorb(done, cc.TableReport("namespaces"))
    ((pid, sets),) = recorded
    assert pid == move_ch.WHOLE and sets.endswith("/acme:5")

    parts["acme"] = ("a3", 6)
    with pytest.raises(cc.Diverged, match=r"namespaces: .* in \* changed since"):
        unit.absorb(done, cc.TableReport("namespaces"))


def test_a_unit_copied_before_an_org_appeared_is_copied_again_when_it_holds_that_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The source took on globex between passes of an absorb of every org it holds. Each
    unit's record names the orgs of the pass that copied it, so the same parts are judged
    by their tally over this run's orgs: one holding globex's rows is copied again, one
    without them is recorded for this run's orgs and left as it is."""
    units = {
        "holds-globex": _U((5, 9), record="fewer", was_tally=(3, 7)),
        "acme-alone": _U((3, 7), record="fewer", was_tally=(3, 7)),
    }
    got = _absorb_units(monkeypatch, False, units, ("acme", "globex"))
    assert got["copied"] == got["dropped"] == ["holds-globex"]
    assert got["recorded"] == ["acme-alone", "holds-globex"]


def test_an_absorb_leaves_the_grants_to_sql_users_behind() -> None:
    """A grant names a ClickHouse user, which this deployment's ClickHouse may hold under the
    same name for someone else: neither copy carries the grants."""
    assert "sql_access" in cc.NOT_CARRIED
    assert "sql_access" in cp.LEFT_BEHIND
