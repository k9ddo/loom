"""Each author's row of an operator edge, as real SQL on clickhouse-local: the rows of two
authors survive a merge side by side, every read answers an edge once, live while any
author's row is, and `other_authors` counts the live rows of the caller's namespace only.
A listing of one author's own edges answers the edges that author's row holds live, with
that row's fields, and the export answers it for the calling token's subject.
The migration that adds `author` to the sort key first tombstones, on the old key, each
author's link that a removal under that key retracted, changing no read under the old key,
and a rerun writes nothing; copied as the rebuild tool copies, the new key reads live the
edges the old key read live."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from scripts.ops import table_rebuild as tool
from server.auth.context import current_auth_var
from server.auth.jwt import AuthInfo
from server.memory.api.models_evidence_transfer import MemoryExportEvidenceInput
from server.memory.app import evidence_transfer
from server.memory.domain.upstream import WATCHED
from server.memory.store import operator_edges
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl, migration

pytestmark = [
    pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed"),
    pytest.mark.upstream_edges,
]

# A link, a removal and a re-link in three months: rows a merge never replaced.
OCT, NOV, DEC = datetime(2026, 10, 1, 10), datetime(2026, 11, 1, 10), datetime(2026, 12, 1, 10)
MIGRATION = "272_operator_edges_author_key.sql"
AUTHOR_KEY = "ORDER BY (org, namespace, from_key, to_key, relation, author)"
OLD_KEY = "ORDER BY (org, namespace, from_key, to_key, relation)"


def edge(
    from_key: str,
    to_key: str,
    author: str,
    at: datetime,
    *,
    gone: bool = False,
    relation: str = "depends_on",
    **over: Any,
) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "team",
        "from_key": from_key,
        "to_key": to_key,
        "relation": relation,
        "label": "",
        "explanation": f"{author} wrote it",
        "evidence": [],
        "confidence": 1.0,
        "weight": 1.0,
        "author": author,
        "run_id": "-",
        "created_at": at,
        "tombstoned_at": at if gone else None,
        "declared_at": at,
    } | over


@pytest.fixture
def local(tmp_path: Path) -> KeptCH:
    return KeptCH(tmp_path, ddl("operator_edges"))


async def _rows(
    ch: KeptCH, table: str = "operator_edges"
) -> list[tuple[str, str, str, datetime, bool]]:
    found = await ch.query_all(
        f"SELECT from_key, to_key, author, created_at, tombstoned_at FROM loom.{table}"
    )
    return sorted(
        (r["from_key"], r["to_key"], r["author"], r["created_at"], r["tombstoned_at"] is not None)
        for r in found
    )


async def test_two_authors_rows_of_an_edge_survive_a_merge(local: KeptCH) -> None:
    await local.insert(
        "loom.operator_edges", [edge("a", "b", "ana", OCT), edge("a", "b", "bo", OCT)]
    )
    await local.execute("OPTIMIZE TABLE loom.operator_edges FINAL")
    found = await local.query_all("SELECT author FROM loom.operator_edges ORDER BY author")
    assert [r["author"] for r in found] == ["ana", "bo"]


async def test_reads_answer_an_edge_once_while_any_authors_row_is_live(local: KeptCH) -> None:
    await local.insert(
        "loom.operator_edges",
        [
            # held by two authors
            edge("a", "b", "ana", OCT),
            edge("a", "b", "bo", NOV),
            # one author removed theirs, the other's stands
            edge("a", "c", "ana", OCT),
            edge("a", "c", "bo", OCT),
            edge("a", "c", "bo", NOV, gone=True),
            # every author removed theirs
            edge("a", "d", "ana", OCT, gone=True),
            edge("a", "d", "bo", NOV, gone=True),
        ],
    )
    live = await operator_edges.list_live("o", "team", limit=10, ch=local)
    assert [(r["to_key"], r["explanation"]) for r in live] == [
        ("b", "bo wrote it"),
        ("c", "ana wrote it"),
    ]
    # The cursor is the edge: a page of one goes on with the next edge.
    (first,) = await operator_edges.list_live("o", "team", limit=1, ch=local)
    after = (first["from_key"], first["to_key"], first["relation"])
    rest = await operator_edges.list_live("o", "team", limit=10, after=after, ch=local)
    assert [r["to_key"] for r in rest] == ["c"]

    counted = await operator_edges.counted_edges("o", "team", ["a"], ch=local)
    assert sorted((e.to_key, e.author) for e in counted) == [("b", "bo"), ("c", "ana")]
    into = await operator_edges.edges_into("o", "team", ["b", "c", "d"], ch=local)
    assert sorted(e.to_key for e in into) == ["b", "c"]
    read = await operator_edges.chain_edges("o", "team", ["a"], {"none"}, {"none"}, ch=local)
    assert sorted(e.to_key for _, e in read.edges) == ["b", "c"] and not read.cut
    rows = await operator_edges.edge_rows_out("o", "team", ["a"], relations=WATCHED, ch=local)
    assert sorted((r["to_key"], r["tombstoned_at"] is None) for r in rows) == [
        ("b", True),
        ("c", True),
        ("d", False),
    ]
    found = await operator_edges.live_between(
        "o", "team", [("a", "b", "depends_on"), ("a", "c", "depends_on")], ch=local
    )
    assert sorted(r["to_key"] for r in found) == ["b", "c"]


# Held by two authors; removed by ana, held by bo; held by bo alone; written with no token.
OWNED = [
    edge("a", "b", "ana", OCT),
    edge("a", "b", "bo", NOV),
    edge("a", "c", "ana", OCT),
    edge("a", "c", "ana", NOV, gone=True),
    edge("a", "c", "bo", OCT),
    edge("a", "d", "bo", OCT),
    edge("a", "e", "", OCT),
]


async def test_an_authors_own_listing_answers_the_edges_that_authors_row_holds_live(
    local: KeptCH,
) -> None:
    await local.insert("loom.operator_edges", OWNED)

    async def own(author: str) -> list[tuple[str, str]]:
        rows = await operator_edges.list_live("o", "team", limit=10, author=author, ch=local)
        return [(r["to_key"], r["explanation"]) for r in rows]

    # An edge two authors hold is listed with the asking author's row, not the newest.
    assert await own("ana") == [("b", "ana wrote it")]
    assert await own("bo") == [("b", "bo wrote it"), ("c", "bo wrote it"), ("d", "bo wrote it")]
    # No token is an author of its own, never every author.
    assert await own("") == [("e", " wrote it")]
    assert await own("cy") == []
    # The cursor is the edge, as in the listing of every author's.
    rest = await operator_edges.list_live(
        "o", "team", limit=10, after=("a", "b", "depends_on"), author="bo", ch=local
    )
    assert [r["to_key"] for r in rest] == ["c", "d"]


async def test_the_export_lists_the_calling_subjects_own_edges_and_says_so(
    local: KeptCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    await local.insert("loom.operator_edges", OWNED)
    monkeypatch.setattr(operator_edges, "_default_client", lambda: local)

    async def export(subject: str | None, **asked: Any) -> tuple[list[tuple[str, str]], bool]:
        claims = {"org": "o", "namespaces": ("team",), "roles": (), "is_service_account": True}
        was = current_auth_var.set(AuthInfo(subject=subject, **claims) if subject else None)
        try:
            page = await evidence_transfer._export_edges(
                MemoryExportEvidenceInput(org="o", namespace="team", kind="edges", **asked)
            )
        finally:
            current_auth_var.reset(was)
        return [(e.to_key, e.explanation) for e in page.edges], page.own

    assert await export("ana", own=True) == ([("b", "ana wrote it")], True)
    listed, own = await export("bo", own=True)
    assert [to_key for to_key, _ in listed] == ["b", "c", "d"] and own is True
    # A call with no token lists the edges written with none.
    assert await export(None, own=True) == ([("e", " wrote it")], True)
    # Without `own` every live edge is listed once, and the answer does not say `own`.
    listed, own = await export("ana")
    assert [to_key for to_key, _ in listed] == ["b", "c", "d", "e"] and own is False


async def test_a_page_of_one_reads_every_authors_row(
    local: KeptCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(operator_edges, "EDGE_PAGE", 1)
    await local.insert(
        "loom.operator_edges",
        [edge("exp", "hyp", a, OCT, relation="refutes") for a in ("ana", "bo", "cy")],
    )
    rows = await operator_edges.author_rows_out(
        "o", "team", ["exp"], relations={"refutes"}, ch=local
    )
    assert [r["author"] for r in rows] == ["ana", "bo", "cy"]
    (edge_into,) = await operator_edges.evidence_into("o", "team", ["hyp"], ch=local)
    assert edge_into.author == "cy"


async def test_other_authors_counts_the_live_rows_of_the_namespace_only(local: KeptCH) -> None:
    await local.insert(
        "loom.operator_edges",
        [
            edge("a", "b", "ana", OCT),
            edge("a", "b", "bo", OCT),
            edge("a", "b", "cy", NOV, gone=True),
            edge("a", "b", "dee", OCT, namespace="other"),
        ],
    )
    count = operator_edges.other_authors
    assert await count("o", "team", "a", "b", "depends_on", "ana", ch=local) == 1
    assert await count("o", "team", "a", "b", "depends_on", "cy", ch=local) == 2
    assert await count("o", "other", "a", "b", "depends_on", "dee", ch=local) == 0


def _data_step() -> str:
    first, target = migration(MIGRATION)
    assert first.lstrip().startswith("INSERT INTO loom.operator_edges") and AUTHOR_KEY in target
    return first


EVE = NOV - timedelta(seconds=1)  # the second before the removal in NOV
PRE = "operator_edges_pre_rebuild"  # the old table, under the name the tool's swap gives it
# The old key, merges off: rows of one second stay apart, as rows not merged yet do.
OLD_DDL = (
    ddl("operator_edges").replace(AUTHOR_KEY, OLD_KEY).replace("loom.operator_edges", f"loom.{PRE}")
    + ", max_bytes_to_merge_at_max_space_in_pool = 1"
)

SEEDED = [
    # one author linked, another removed it: removed
    edge("k1", "k2", "ana", OCT),
    edge("k1", "k2", "bo", NOV, gone=True),
    # removed by another, then linked again: live on the re-link alone
    edge("k3", "k4", "ana", OCT),
    edge("k3", "k4", "bo", NOV, gone=True),
    edge("k3", "k4", "bo", DEC),
    # never removed
    edge("k5", "k6", "ana", OCT),
    # removed by its own author
    edge("k7", "k8", "ana", OCT),
    edge("k7", "k8", "ana", NOV, gone=True),
    # linked the second before another author removed it: removed
    edge("k9", "k10", "ana", EVE),
    edge("k9", "k10", "bo", NOV, gone=True),
    # removed and linked again in one second, the link inserted last: live on that link
    edge("k11", "k12", "ana", OCT),
    edge("k11", "k12", "bo", NOV, gone=True),
    edge("k11", "k12", "cy", NOV),
    # removed and linked again by its author in one second, then removed by another: removed
    edge("k13", "k14", "ana", OCT, gone=True),
    edge("k13", "k14", "ana", OCT),
    edge("k13", "k14", "bo", NOV, gone=True),
]

# The rows the data step adds: each author's link older than its edge's newest removal,
# tombstoned the second before that removal.
ADDED = [
    ("k1", "k2", "ana", EVE, True),
    ("k11", "k12", "ana", EVE, True),
    ("k13", "k14", "ana", EVE, True),
    ("k3", "k4", "ana", EVE, True),
    ("k9", "k10", "ana", EVE, True),
]
# Each edge as the old key reads it: its newest row, the later insert of a second.
_OLD_READ = (
    f"SELECT from_key, to_key, author, created_at, tombstoned_at IS NULL AS live "
    f"FROM loom.{PRE} FINAL ORDER BY from_key, to_key"
)


async def _copy(ch: KeptCH) -> None:
    """The old table's rows into the new one, part by part in the order the tool copies."""
    for part in await ch.query_all(tool.PARTS_SQL.format(t=PRE)):
        rows = await ch.query_all(
            f"SELECT * FROM loom.{PRE} WHERE _part = {{p:String}}", {"p": part["_part"]}
        )
        await ch.insert("loom.operator_edges", rows)


async def test_the_data_step_keeps_each_removal_made_under_the_old_key(tmp_path: Path) -> None:
    ch = KeptCH(tmp_path, OLD_DDL, ddl("operator_edges"))
    await ch.insert(f"loom.{PRE}", SEEDED)
    # Before the copy it runs on the live table, under the old key.
    on_old = _data_step().replace("loom.operator_edges", f"loom.{PRE}")
    before, read = await _rows(ch, PRE), await ch.query_all(_OLD_READ)
    await ch.execute(on_old)
    after = await _rows(ch, PRE)
    assert sorted(set(after) - set(before)) == ADDED and len(after) == len(before) + len(ADDED)
    assert await ch.query_all(_OLD_READ) == read
    await ch.execute(on_old)
    assert await _rows(ch, PRE) == after

    # The new key reads live the edges the old key read live, and no other.
    await _copy(ch)
    live = await operator_edges.list_live("o", "team", limit=10, ch=ch)
    edges = [(r["from_key"], r["to_key"]) for r in live]
    assert edges == [(r["from_key"], r["to_key"]) for r in read if r["live"]]
    assert edges == [("k11", "k12"), ("k3", "k4"), ("k5", "k6")]

    # A removal written under the old key in the last seconds before the swap, copied after
    # it, retracts every author's link once the step reads the old table into the new one.
    removal = edge("k5", "k6", "bo", DEC, gone=True)
    await ch.insert(f"loom.{PRE}", [removal])
    await ch.insert("loom.operator_edges", [removal])
    after_swap = tool.reading_from(_data_step(), "operator_edges", PRE)
    await ch.execute(after_swap)
    live = await operator_edges.list_live("o", "team", limit=10, ch=ch)
    assert [(r["from_key"], r["to_key"]) for r in live] == [("k11", "k12"), ("k3", "k4")]
    # A repeat writes again what it wrote, which the new key collapses.
    final = "SELECT count() AS n FROM loom.operator_edges FINAL"
    (counted,) = await ch.query_all(final)
    await ch.execute(after_swap)
    assert await ch.query_all(final) == [counted]
