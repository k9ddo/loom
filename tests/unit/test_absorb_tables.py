"""`loom instance absorb` appends an org's rows to tables that serve other orgs: a table
keyed across orgs would let a copied row replace another org's, so each one is named."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any

import pytest

from server.cli import absorb_objects, instance_absorb, move_ch
from server.cli import consolidate_ch as cc
from server.cli.secrets import SEALED
from server.identity.store.deployment_moves import MOVE_COLUMNS

SCHEMA = Path(__file__).resolve().parents[2] / "schemas" / "schema.sql"
# Org tables keyed across orgs whose rows an absorb may still append: why each is safe.
APPENDED_ACROSS_ORGS = {
    "memory_code_link_queue": "a plain MergeTree queue: rows never replace one another",
    "memory_usage_totals": "summed per key with the org's own rows; another org's sum is kept",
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
        key = re.search(r"(?:ORDER BY|PRIMARY KEY)\s*\(?\s*([^\n]*)", stmt)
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


def test_identity_lands_last_in_its_order() -> None:
    got = cc.ordered(["namespaces", "memory", "namespace_grants", "agent_runs", "sso_links"])
    assert got == ["agent_runs", "memory", "namespace_grants", "sso_links", "namespaces"]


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
    checked = instance_absorb._Checked((None, None), (None, None), None, "d1", ["acme", "globex"])
    source = argparse.Namespace(describe="the ClickHouse at team-a")
    instance_absorb._refuse_beside_whole(None, "loom", checked, source)
    begun["absorb:d1:*"] = {("memory", "all"): cc.Done("p1", 3, 7)}
    states["absorb:d1:*"] = "copying"
    with pytest.raises(
        instance_absorb.AbsorbRefused,
        match="an absorb of every org the ClickHouse at team-a holds was begun here: run it "
        "again with no --org",
    ):
        instance_absorb._refuse_beside_whole(None, "loom", checked, source)
    # Once it landed, an org the source took on since comes by its own absorb.
    states["absorb:d1:*"] = "moved"
    instance_absorb._refuse_beside_whole(None, "loom", checked, source)


def test_a_landed_absorb_of_every_org_names_the_orgs_the_source_took_on_since() -> None:
    instance_absorb._refuse_taken_on(["acme", "globex"], ["acme", "globex"])
    instance_absorb._refuse_taken_on(["acme", "globex"], ["acme"])
    with pytest.raises(
        instance_absorb.AbsorbRefused,
        match="landed acme, globex here; it holds initech, umbrella since: bring them with "
        "--org initech --org umbrella",
    ):
        instance_absorb._refuse_taken_on(["acme", "globex"], ["acme", "initech", "umbrella"])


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
        cc, "drop_orgs", lambda client, db, orgs: deleted.append(("rows", orgs)) or {"memory": 4}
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
        ("rows", ["globex"]),
        ("state", ["globex"]),
    ]
    assert lines == [
        "  globex left the source since an earlier pass; deleted what was copied of them "
        "here: 4 rows, 1 objects in this deployment's bucket, 1 vector state rows"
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


def _units_after_copy(
    monkeypatch: pytest.MonkeyPatch,
    committed: bool,
    units: dict[str, tuple[Any, ...]],
    orgs: tuple[str, ...] = ("globex",),
) -> tuple[list[str], list[str], list[str]]:
    """Drive one table's absorb over `units`: partition id -> (the record an earlier pass
    left: "same" parts, "old" ones, "fewer" (the same parts, copied by a pass of the first
    org alone) or None; the source's parts; the source's tally; this deployment's tally,
    which a record holds). The partitions copied, the records written,
    and the partitions this deployment deleted from."""
    src, dst = object(), argparse.Namespace(command=lambda *a, **k: None)
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    a = cc.Absorb(endpoint, endpoint, list(orgs), "r", "absorb:d:*", None)
    fewer = cc.Absorb(endpoint, endpoint, list(orgs[:1]), "r", "absorb:d:*", None).org_set
    a.committed = committed
    table = move_ch.Table("memory", "MergeTree", (), "toYYYYMM(created_at)")
    parts = {p: move_ch.Partition(p, f"{a.org_set}/{u[1]}", 1, 1) for p, u in units.items()}
    copied: list[str] = []
    recorded: list[str] = []
    dropped: list[str] = []

    def tally(client: Any, db: str, t: Any, orgs: Any, part: Any, **kw: Any) -> tuple[int, int]:
        return units[part][2] if client is src else units[part][3]

    monkeypatch.setattr(
        move_ch,
        "partitions",
        lambda c, db, t: {p: move_ch.Partition(p, u[1], 1, 1) for p, u in units.items()},
    )
    monkeypatch.setattr(
        cc, "_org_partitions", lambda c, db, t, orgs, extra: dict.fromkeys(units, 1)
    )
    monkeypatch.setattr(cc, "org_tally", tally)
    monkeypatch.setattr(cc, "record", lambda d, a, t, pid, sets, tally: recorded.append(pid))
    monkeypatch.setattr(move_ch, "create_staging", lambda *a: "staging")
    monkeypatch.setattr(cc._Unit, "_stage", lambda self, pid, staging: None)
    monkeypatch.setattr(cc, "_staged_partitions", lambda *a: [])
    monkeypatch.setattr(cc._Unit, "_drop_ours", lambda self, pid: dropped.append(pid))
    monkeypatch.setattr(cc._Unit, "_verify", lambda self, pid: (copied.append(pid), (1, 1))[1])
    marks = {"same": lambda p: parts[p].parts, "old": lambda p: "old"}
    marks["fewer"] = lambda p: f"{fewer}/{units[p][1]}"
    done = {p: cc.Done(marks[u[0]](p), *u[3]) for p, u in units.items() if u[0]}
    unit = cc._Unit(a, src, dst, table, table, None)
    unit.absorb(done, cc.TableReport("memory"))
    return copied, recorded, dropped


def test_once_the_postgres_copy_committed_no_unit_deletes_a_row_of_the_orgs_here(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing = {
        "unchanged": ("same", "p1", (3, 7), (3, 7)),
        "merged": ("old", "p2", (3, 7), (3, 7)),
        "new": (None, "p3", (2, 5), (0, 0)),
        "attached": (None, "p4", (2, 5), (2, 5)),
    }
    copied, recorded, dropped = _units_after_copy(monkeypatch, True, landing)
    assert (copied, sorted(recorded), dropped) == (["new"], ["attached", "merged", "new"], [])
    # Before the commit, the same units are copied over what an earlier pass attached.
    copied, recorded, dropped = _units_after_copy(monkeypatch, False, landing)
    assert (sorted(copied), sorted(dropped)) == (["attached", "new"], ["attached", "new"])


@pytest.mark.parametrize(
    "unit",
    [
        ("old", "p2", (4, 9), (3, 7)),  # the source wrote since the copy
        (None, "p3", (2, 5), (1, 4)),  # this deployment wrote rows of the orgs there
    ],
    ids=["source", "here"],
)
def test_a_unit_that_diverged_after_the_postgres_copy_refuses_and_copies_nothing(
    monkeypatch: pytest.MonkeyPatch, unit: tuple[Any, ...]
) -> None:
    units = {"new": (None, "p1", (2, 5), (0, 0)), "diverged": unit}
    with pytest.raises(cc.Diverged, match="memory: .* in diverged changed since the Postgres"):
        _units_after_copy(monkeypatch, True, units)
    copied, _, dropped = _units_after_copy(monkeypatch, False, units)
    assert sorted(copied) == ["diverged", "new"]


def test_a_unit_copied_before_an_org_appeared_is_copied_again_when_it_holds_that_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The source took on globex between passes of an absorb of every org it holds. Each
    unit's record names the orgs of the pass that copied it, so the same parts are judged
    by their tally over this run's orgs: one holding globex's rows is copied again, one
    without them is recorded for this run's orgs and left as it is."""
    units = {
        "holds-globex": ("fewer", "p1", (5, 9), (3, 7)),
        "acme-alone": ("fewer", "p2", (3, 7), (3, 7)),
    }
    copied, recorded, dropped = _units_after_copy(monkeypatch, False, units, ("acme", "globex"))
    assert (copied, dropped) == (["holds-globex"], ["holds-globex"])
    assert sorted(recorded) == ["acme-alone", "holds-globex"]
