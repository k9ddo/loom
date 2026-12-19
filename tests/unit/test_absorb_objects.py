"""An absorb copies each original the source keeps in its bucket into this deployment's
bucket, under this deployment's prefix, and names the copy in its row
(server/cli/absorb_objects.py)."""

from __future__ import annotations

import argparse
from typing import Any

import pytest

from server.cli import absorb_objects as ao
from server.cli import consolidate_ch as cc
from server.cli import move_ch
from server.core import object_store
from server.settings import settings
from tests.unit.clickhouse_local import CLICKHOUSE, run

SHA = "a" * 64
SOURCES = [
    f"s3://team/loom/originals/acme/docs/{SHA}/w1",  # a nested prefix
    f"s3://team//acme/docs/{SHA}/w2",  # an empty prefix
    f"s3://team/p/a%2Fb/n%20s/{SHA}/w3",  # quoted org and namespace
]


def test_a_copy_keeps_the_original_s_key_below_this_deployment_s_root() -> None:
    r = ao.Relocation("s3://central/loom")
    assert [r.target(u) for u in SOURCES] == [
        f"s3://central/loom/acme/docs/{SHA}/w1",
        f"s3://central/loom/acme/docs/{SHA}/w2",
        f"s3://central/loom/a%2Fb/n%20s/{SHA}/w3",
    ]
    assert [ao.root_of(u) for u in SOURCES] == [
        "s3://team/loom/originals",
        "s3://team/",
        "s3://team/p",
    ]


def test_this_deployment_s_root_is_its_bucket_and_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "document_s3_bucket", "")
    assert ao.here() is None
    monkeypatch.setattr(settings, "document_s3_bucket", "central")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals")
    here = ao.here()
    assert here is not None and here.root == "s3://central/loom/originals"
    # The key a write here makes sits under that root (`object_store.new_location`).
    assert object_store.new_location("acme", "docs", SHA).uri().startswith(here.root + "/")


@pytest.mark.parametrize(
    ("roots", "refused"),
    [
        (["s3://team/loom"], None),
        (["s3://central/other"], None),
        (["s3://central/loom/originals"], "shares keys"),
        (["s3://central/loom"], "shares keys"),  # holds every key of this deployment's
        (["s3://central/loom/originals/team"], "shares keys"),  # sits under it
        (["s3://central/loom/orig"], None),  # a prefix of the name, not of the path
        # Each deployment's offloads sit beside its originals, under `<prefix>-offloads`.
        (["s3://central/loom/originals-offloads"], "shares keys"),  # this one's offloads
        (["s3://central/loom/originals-offloads/team"], "shares keys"),
        (["s3://central/loom"], "shares keys"),
        (["s3://central/loom/originals-off"], None),
    ],
)
def test_a_source_root_that_shares_keys_with_this_deployment_s_refuses(
    roots: list[str], refused: str | None
) -> None:
    got = ao.refusal(1, roots, ao.Relocation("s3://central/loom/originals"))
    assert (got is None) if refused is None else (got is not None and refused in got)
    assert ao.refusal(0, roots, None) is None
    assert "has none to copy them into" in str(ao.refusal(2, roots, None))


def test_a_source_whose_offloads_root_is_this_deployment_s_originals_root_refuses() -> None:
    # The source's prefix `loom/team` keeps offloads under `loom/team-offloads`, the root of
    # this deployment's originals: an erasure of an org here would delete the source's.
    here = ao.Relocation("s3://central/loom/team-offloads")
    assert "shares keys" in str(ao.refusal(1, ["s3://central/loom/team"], here))
    assert "shares keys" in str(ao.refusal(1, ["s3://central/loom/team-offloads"], here))
    assert ao.refusal(1, ["s3://central/loom/other"], here) is None


def test_each_original_is_copied_once_a_run_and_again_if_its_copy_aged_before_its_row_landed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    copies: list[tuple[str, str]] = []
    monkeypatch.setattr(
        object_store, "copy_between", lambda src, dst: copies.append((src.uri(), dst.uri()))
    )
    clock = [1000.0]
    monkeypatch.setattr(ao.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(settings, "document_blob_min_age_seconds", 3600)
    r = ao.Relocation("s3://central/loom")
    r.copy(SOURCES[0])
    r.copy(SOURCES[0])
    clock[0] += 1799
    r.copy(SOURCES[1])
    assert len(copies) == 2
    # Their rows land: the first copy is past half the GC's minimum age, the second not.
    clock[0] += 2
    assert r.landed() == 1
    assert copies[-1] == (SOURCES[0], f"s3://central/loom/acme/docs/{SHA}/w1")
    assert r.landed() == 0  # nothing waits on a row any more
    r.copy(SOURCES[0])
    assert len(copies) == 3


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
def test_the_clickhouse_expressions_map_a_location_as_the_relocation_does() -> None:
    setup = [
        "CREATE TABLE loom.b (org String, location String) ENGINE = MergeTree ORDER BY org",
        "INSERT INTO loom.b VALUES " + ", ".join(f"('acme', '{u}')" for u in ["", *SOURCES]),
    ]
    got = run(
        setup,
        f"SELECT {ao.CH_TARGET} AS location, {ao.CH_ROOT.replace('location', 't.location')} "
        "AS root, t.location AS was FROM loom.b AS t ORDER BY was",
        {"root": "s3://central/loom"},
    )
    r = ao.Relocation("s3://central/loom")
    assert [(g["location"], g["root"]) for g in got] == [("", "")] + [
        (r.target(u), ao.root_of(u)) for u in sorted(SOURCES)
    ]


def test_a_partition_s_originals_are_copied_before_its_rows_and_its_rows_name_the_copies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order: list[str] = []
    table = move_ch.Table(
        "document_blobs",
        "ReplacingMergeTree",
        (move_ch.Column("org", "String", ""), move_ch.Column("location", "String", "")),
    )

    class Src:
        def query(self, sql: str, parameters: Any = None) -> Any:
            if "FROM system.parts" in sql:  # the one part the collapsing table is read by
                return argparse.Namespace(result_rows=[("p1_1_1_0",)])
            assert "DISTINCT location" in sql and "location != ''" in sql
            order.append("listed")
            return argparse.Namespace(result_rows=[(SOURCES[0],), (SOURCES[1],)])

    class Dst:
        def raw_insert(self, *, table: str, column_names: list[str], insert_block: Any, **_: Any):
            order.append("inserted")
            return argparse.Namespace(written_rows=2)

    selects: list[tuple[str, dict[str, Any]]] = []

    def stream(client: Any, sql: str, params: dict[str, Any], settings: Any = None) -> Any:
        selects.append((sql, dict(params)))
        return iter(())

    monkeypatch.setattr(move_ch, "stream", stream)
    monkeypatch.setattr(cc, "org_tally", lambda *a, **k: (2, 0))
    reloc = ao.Relocation("s3://central/loom")
    monkeypatch.setattr(reloc, "copy", lambda uri: order.append(f"copied {uri}"))
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    a = cc.Absorb(endpoint, endpoint, ["acme"], "r", "absorb:d:acme", None, relocation=reloc)
    unit = cc._Unit(a, Src(), Dst(), table, table, None)
    assert unit.relocated == {"location"} and "location" in unit.rewritten
    unit._stage("p1", "staging")
    assert order == ["listed", f"copied {SOURCES[0]}", f"copied {SOURCES[1]}", "inserted"]
    (sql, params), *_ = selects
    assert f"{ao.CH_TARGET} AS `location`" in sql and "AS t WHERE" in sql
    assert params["root"] == "s3://central/loom"
    # Without a bucket here nothing is relocated: the absorb refused such originals first.
    bare = cc._Unit(
        cc.Absorb(endpoint, endpoint, ["acme"], "r", "absorb:d:acme", None),
        Src(),
        Dst(),
        table,
        table,
        None,
    )
    assert bare.relocated == set()


def test_the_postgres_copy_names_each_copy_in_place_of_the_source_s_object() -> None:
    expr = ao.pg_target("$2")
    assert expr.startswith(f"CASE WHEN {ao.OBJECT} THEN $2 || '/' || ")
    assert "array_length(string_to_array(location, '/'), 1) - 3:" in expr
    # An empty location, or an offload's ClickHouse row (`ch:<key>`), names no object.
    assert expr.endswith(" ELSE location END") and ao.OBJECT == "location LIKE 's3://%'"


OFFLOAD = "s3://team/loom/originals-offloads/acme/docs/alice/" + "0" * 32


def test_an_offload_s_copy_keeps_its_key_below_this_deployment_s_offloads_root(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert ao.root_of(OFFLOAD).removesuffix(ao.OFFLOADS) == "s3://team/loom/originals"
    monkeypatch.setattr(settings, "document_s3_bucket", "central")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom")
    here = ao.here()
    assert here is not None
    # The key a write here makes for that offload (`object_store.offload_location`).
    made = object_store.offload_location("acme", "docs", "alice", "0" * 32).uri()
    assert (
        here.target(OFFLOAD, ao.OFFLOADS)
        == made
        == "s3://central/loom-offloads/acme/docs/alice/" + "0" * 32
    )


def test_an_offload_copied_again_once_its_row_landed_goes_beside_the_originals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    copies: list[str] = []
    monkeypatch.setattr(object_store, "copy_between", lambda src, dst: copies.append(dst.uri()))
    clock = [0.0]
    monkeypatch.setattr(ao.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(settings, "document_blob_min_age_seconds", 10)
    r = ao.Relocation("s3://central/loom")
    r.copy(OFFLOAD, ao.OFFLOADS)
    clock[0] += 6
    assert r.landed() == 1
    assert copies == ["s3://central/loom-offloads/acme/docs/alice/" + "0" * 32] * 2
