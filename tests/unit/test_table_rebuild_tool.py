"""The operator rebuild tool: its pure parts (batching, the delta set, the gate,
the next step), the order it reads parts in, and its runs against a fake ClickHouse
(confirmation, the twin as the lock, postconditions, signals over the exchange), and that
the image ships it."""

from __future__ import annotations

import asyncio
import functools
import json
import os
import re
import shlex
import signal
import time
import uuid
from datetime import datetime
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import Any

import pytest

from scripts.ops import table_rebuild as tool
from server.core.ch_params import FIELD_BYTES
from server.core.paths import REPO_ROOT
from server.core.schema import table_rebuild as tr
from server.erasure.store import mutations as erasure
from server.erasure.store import org_scope
from server.erasure.store.predicates import ORG_NS
from tests.unit.clickhouse_local import CLICKHOUSE, KeptClient, ddl, run


def test_batches_cover_a_part_in_offset_ranges() -> None:
    assert tool.batches(10, 4) == [(0, 4), (4, 8), (8, 10)]
    assert tool.batches(4, 4) == [(0, 4)]
    assert tool.batches(0, 4) == [(0, 0)]


def test_the_delta_is_every_part_not_copied_yet() -> None:
    # a merge or an insert makes a new part name; a copied part that is gone is irrelevant
    now = {"all_1_1_0": 5, "all_1_3_1": 9, "all_4_4_0": 1}
    assert tool.new_parts(now, {"all_1_1_0", "all_2_2_0"}) == {"all_1_3_1": 9, "all_4_4_0": 1}


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_rollback_reads_the_keys_its_copy_holds_newer() -> None:
    """After the floor copy, a row written after the swap below the floor is in the copy
    alone, as an edge that `memory.move` carries keeps its `created_at`: the read names its
    old key, and no key the live table holds at that version or newer."""
    cols = "(k String, author String, created_at DateTime)"
    setup = [
        f"CREATE TABLE loom.e {cols} ENGINE = ReplacingMergeTree(created_at) ORDER BY k",
        f"CREATE TABLE loom.e_pre_rebuild {cols} "
        "ENGINE = ReplacingMergeTree(created_at) ORDER BY (k, author)",
        "INSERT INTO loom.e VALUES ('a', 'x', '2026-03-01 00:00:00'), "
        "('b', 'x', '2026-02-01 00:00:00')",
        # What the old table held, a second author's older row, a newer one under a key the
        # live table holds, an edge carried to a new key at an old time, and one at version 0.
        "INSERT INTO loom.e_pre_rebuild VALUES ('a', 'x', '2026-03-01 00:00:00'), "
        "('a', 'y', '2026-01-01 00:00:00'), ('b', 'x', '2026-02-01 00:00:00'), "
        "('b', 'y', '2026-02-05 00:00:00'), ('m', 'x', '2026-01-01 00:00:00'), "
        "('z', 'x', '1970-01-01 00:00:00')",
    ]
    sql = tool.newer_sql("e", "e_pre_rebuild", ["k"], "toUInt64(`created_at`)")
    assert sorted(r["k"] for r in run(setup, sql)) == ["b", "m", "z"]
    count = tool.newer_sql("e", "e_pre_rebuild", ["k"], "toUInt64(`created_at`)", count=True)
    assert [int(v) for r in run(setup, count) for v in r.values()] == [3]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_rollback_copies_back_to_a_layout_partitioned_by_namespace(tmp_path: Path) -> None:
    """Before migration 165 `code_chunks` is partitioned by org and namespace, and ClickHouse
    refuses an INSERT block that spans more than 100 partitions: the copies back of the
    floor and of the keys the copy holds newer, a UUID among them, split by the live
    table's partitions, and bring all 101 namespaces back."""
    # The new layout, the rollback's copy after the exchange; the vector codec, which takes
    # no empty vector, is not what this reads.
    new = re.sub(r" CODEC\(Quantized\([^)]*\)\)", "", ddl("code_chunks"))
    key = ["org", "namespace", "embedding_model", "path", "chunk_id"]
    order = f"ORDER BY ({', '.join(key)})"
    old = new.replace(order, f"PARTITION BY (org, namespace)\n{order}")
    copy = new.replace("loom.code_chunks\n", "loom.code_chunks_pre_rebuild\n", 1)
    assert old != new and copy != new
    cols, version = [*key, "version"], "toUInt64(`version`)"

    def rows(v: int) -> str:
        return (
            f"INSERT INTO loom.code_chunks_pre_rebuild ({', '.join(cols)}) SELECT 'o', "
            f"concat('n', toString(number)), 'm', 'p', generateUUIDv4(), {v} FROM numbers(101)"
        )

    ch, src, dst = KeptClient(tmp_path), "code_chunks_pre_rebuild", "code_chunks"
    run([old, copy, rows(10), rows(3)], "SELECT 1", path=tmp_path)
    at = f"{version} >= {{v:UInt64}}"
    with pytest.raises(AssertionError, match="TOO_MANY_PARTS"):  # as one INSERT
        ch.command(tr.copy_sql(src, dst, cols, at), {"v": 5})
    live = tr.live_layout(ch, dst)
    assert live is not None and live.partition_key == "(org, namespace)"
    assert tool.copy_back(ch, src, dst, live.partition_key, at, {"v": 5}) == 101
    newer = tool.newer_sql(dst, src, key, version)
    # The rows below the floor, under keys the live table lacks; the driver reads a UUID.
    keys = [(*k[:4], uuid.UUID(k[4])) for k in ch.query(newer).result_rows]
    assert len(keys) == 101
    types = tr.column_types(tr.columns(ch, dst), key)
    copied = [
        tool.copy_back(ch, src, dst, live.partition_key, where, params)
        for where, params in tr.keys_in(key, types, keys)
    ]
    assert sum(copied) == 101
    assert ch.query(newer).result_rows == []
    assert ch.query(f"SELECT count() FROM loom.{dst}").result_rows == [(202,)]


class _Sent(Exception):
    """The statement an erasure step sends, kept: the step stops there."""


class _Kept:
    """The client an erasure step sends its statement through; inside a saga the step
    first looks for its own pending mutation, and finds none."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        return []

    async def execute(self, statement: str, params: dict[str, Any] | None = None) -> None:
        self.sent.append((statement, params or {}))
        raise _Sent


def _erasure_step(send: Any, saga: str = "") -> tuple[str, dict[str, Any]]:
    """The statement and parameters `send(client)`, an erasure step's call, sends, its tag
    included, inside the saga `saga` (none for ""), made to wait as the step's poll does."""
    kept = _Kept()

    async def sent() -> None:
        with erasure.saga_scope(saga), erasure.step_scope("purge"):
            await send(kept)

    with pytest.raises(_Sent):
        asyncio.run(sent())
    statement, params = kept.sent[0]
    return statement.replace("_sync = 0", "_sync = 2"), params


def _gone(step: Any, table: str, **kw: Any) -> Any:
    """`step` (`run_lightweight_delete` or `run_mutation`) deleting namespace `gone` from
    `loom.<table>`, as a call `_erasure_step` sends."""
    params = {"ns": "gone"}
    return lambda ch: step(f"loom.{table}", where="ns = {ns:String}", params=params, ch=ch, **kw)


def _tagged(statement: str) -> str:
    """`statement` with its erasure tag's digest as a pattern."""
    return re.escape(statement).replace("DIGEST", "[0-9a-f]+")


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_an_erasure_during_a_rollback_stays_done_on_a_real_server(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """On clickhouse-local, an erasure step's lightweight delete of namespace `gone` lands on
    the live table, the old layout, between the rollback's two floor copies. The
    rollback finds it in `system.mutations` under the live table's name, absent from the
    copy's, and stops before the copy that would bring `gone` back. The statements its next
    step names put the delete on the copy and on the live table again, and the resume then
    finds the two agree and finishes with `gone` still gone."""
    mig, data = tmp_path / "migrations", tmp_path / "ch"
    mig.mkdir()
    cols = "(`k` String, `ns` String, `v` UInt64)"
    (mig / "001_e.sql").write_text(
        f"-- loom: rebuild-if-empty e\nCREATE TABLE loom.e\n{cols}\n"
        "ENGINE = ReplacingMergeTree(v)\nORDER BY (ns, k);\n"
    )
    old, both = "('a', 'keep', 1), ('b', 'gone', 1)", "('c', 'gone', 2), ('d', 'keep', 2)"
    run(
        [
            # The old table first: the rollback reads its deletes from the new layout's
            # creation, and one created a second later reads as altered since.
            f"CREATE TABLE loom.e_pre_rebuild {cols} ENGINE = ReplacingMergeTree(v) ORDER BY k",
            f"CREATE TABLE loom.e {cols} ENGINE = ReplacingMergeTree(v) ORDER BY (ns, k)",
            f"INSERT INTO loom.e VALUES {old}, {both}",  # c and d written since the swap
            f"INSERT INTO loom.e_pre_rebuild VALUES {old}",
        ],
        "SELECT 1",
        path=data,
    )
    ch = KeptClient(data)
    pauses: list[float] = []

    def erased_meanwhile(s: float) -> None:  # the pause between the floor copies
        pauses.append(s)
        ch.command(*_erasure_step(_gone(erasure.run_lightweight_delete, "e"), saga="s1"))

    argv = ["--table", "e", "--settle-s", "0", "--migrations-dir", str(mig), "--rollback"]
    with monkeypatch.context() as m:
        m.setattr(tool.time, "sleep", erased_meanwhile)
        assert tool.main([*argv, "--yes"], ch=ch) == tool.TOUCHED and pauses == [0]
    out = capsys.readouterr().out
    assert "1 delete(s) or update(s) ran on loom.e and not on loom.e_pre_rebuild" in out

    def keys(table: str) -> list[str]:
        rows = ch.query(f"SELECT k FROM loom.{table} FINAL ORDER BY k").result_rows
        return [str(r[0]) for r in rows]

    assert (keys("e"), keys("e_pre_rebuild")) == (["a", "d"], ["a", "b", "c", "d"])
    step = _next(out)
    statements = re.findall(r"run `([^`]+)`", step)
    assert [
        re.fullmatch(
            _tagged(
                f"ALTER TABLE loom.{t} DELETE WHERE (ns = 'gone') AND "
                "('erasure:s1:DIGEST' = 'erasure:s1:DIGEST')"
            ),
            s,
        )
        is not None
        for t, s in zip(("e_pre_rebuild", "e"), statements, strict=True)
    ] == [True, True]
    assert step.endswith("--table e --rollback --since 1 --yes` before an erasure runs")
    for statement in statements:  # done before the resume, as the step's wait asks
        ch.command(f"{statement} SETTINGS mutations_sync = 2")
    assert tool.main([*argv, "--since", "1", "--yes"], ch=ch) == tool.OK
    assert "ROLLED BACK:" in capsys.readouterr().out
    assert keys("e") == ["a", "d"]


_E = "(`k` String, `ns` String, `v` UInt64)"
_ORG_E = "(`k` String, `org` String, `namespace` String, `v` UInt64)"


def _rebuild_e(
    tmp_path: Path, cols: str = _E, key: str = "(ns, k)", settings: str = ""
) -> tuple[Path, Path]:
    """The migrations declaring `loom.e` with `cols` on `key` (and `settings`), and the
    clickhouse-local data path."""
    mig, data = tmp_path / "migrations", tmp_path / "ch"
    mig.mkdir()
    (mig / "001_e.sql").write_text(
        f"-- loom: rebuild-if-empty e\nCREATE TABLE loom.e\n{cols}\n"
        f"ENGINE = ReplacingMergeTree(v)\nORDER BY {key}{settings};\n"
    )
    return mig, data


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_table_s_own_mutation_history_limit_refuses_on_a_real_server(
    tmp_path: Path, capsys: Any
) -> None:
    """On clickhouse-local, a new layout that keeps its last finished mutation alone, as its
    target statement declares, lists the one delete both tables took, and may have dropped
    another: the rollback refuses. Raising the setting then keeps more than the table lists,
    and the delete it may have dropped stays dropped: the rollback still refuses."""
    keeps = " SETTINGS finished_mutations_to_keep = 1"
    mig, data = _rebuild_e(tmp_path, settings=f"\n{keeps.strip()}")
    cols = "(`k` String, `ns` String, `v` UInt64)"
    run(
        [
            f"CREATE TABLE loom.e_pre_rebuild {cols} ENGINE = ReplacingMergeTree(v) ORDER BY k",
            f"CREATE TABLE loom.e {cols} ENGINE = ReplacingMergeTree(v) ORDER BY (ns, k){keeps}",
            "INSERT INTO loom.e VALUES ('a', 'gone', 1)",
            "INSERT INTO loom.e_pre_rebuild VALUES ('a', 'gone', 1)",
        ],
        "SELECT 1",
        path=data,
    )
    ch = KeptClient(data)
    ch.command(*_erasure_step(_gone(erasure.run_lightweight_delete, "e"), saga="s1"))
    mutation = _gone(erasure.run_mutation, "e_pre_rebuild", mutation="DELETE")
    ch.command(*_erasure_step(mutation, saga="s1"))
    argv = ["--table", "e", "--migrations-dir", str(mig), "--rollback", "--yes"]
    assert tool.main(argv, ch=ch) == tool.REFUSED
    out = capsys.readouterr().out
    assert "loom.e lists 1 finished mutation(s) and `system.mutations` keeps its last 1" in out
    ch.command("ALTER TABLE loom.e MODIFY SETTING finished_mutations_to_keep = 1000")
    assert tool.main(argv, ch=ch) == tool.REFUSED
    assert "`finished_mutations_to_keep` changed since the rebuild" in capsys.readouterr().out


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_replicated_default_of_the_mutation_history_is_listed_on_a_real_server(
    tmp_path: Path,
) -> None:
    """`system.replicated_merge_tree_settings` lists the MergeTree settings with the
    replicated engines' defaults, `finished_mutations_to_keep` among them: a Replicated
    table without a value of its own reads its limit there (`mutations_kept`)."""
    data = tmp_path / "ch"
    run([], "SELECT 1", path=data)
    rows = (
        KeptClient(data)
        .query(
            "SELECT value FROM system.replicated_merge_tree_settings "
            "WHERE name = 'finished_mutations_to_keep'"
        )
        .result_rows
    )
    assert len(rows) == 1 and int(rows[0][0]) > 0


def _org_e(data: Path, early: bool = False) -> KeptClient:
    """`loom.e_pre_rebuild` on `k` and `loom.e` on `(namespace, k)`, each with rows of
    namespace `n` of org `o` and of namespace `keep`; with `early`, the old table took a
    delete of namespace `early` a second before the new layout was created."""
    rows = "('a', 'o', 'keep', 1), ('b', 'o', 'n', 1), ('c', 'o', 'n', 2), ('d', 'o', 'keep', 2)"
    first = [
        f"CREATE TABLE loom.e_pre_rebuild {_ORG_E} ENGINE = ReplacingMergeTree(v) ORDER BY k",
        f"INSERT INTO loom.e_pre_rebuild VALUES {rows}, ('x', 'o', 'early', 1)",
    ]
    if early:
        first.append(
            "ALTER TABLE loom.e_pre_rebuild DELETE WHERE namespace = 'early' "
            "SETTINGS mutations_sync = 2"
        )
    run(first, "SELECT 1", path=data)
    if early:
        time.sleep(1.1)  # the new layout's metadata time, in seconds, after that delete
    new = f"{_ORG_E} ENGINE = ReplacingMergeTree(v) ORDER BY (namespace, k)"
    run([f"CREATE TABLE loom.e {new}", f"INSERT INTO loom.e VALUES {rows}"], "SELECT 1", path=data)
    return KeptClient(data)


def _keys(ch: KeptClient) -> list[str]:
    return [str(r[0]) for r in ch.query("SELECT k FROM loom.e FINAL ORDER BY k").result_rows]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_one_saga_s_purge_of_both_tables_is_no_difference_on_a_real_server(
    tmp_path: Path, capsys: Any
) -> None:
    """On clickhouse-local, one erasure saga's code purge reaches both tables after the
    swap, with `ORG_NS` as its step sends it: a lightweight delete on the new layout and a
    mutation on the old one, each tag with its own digest. The rollback reads them as one
    delete and goes ahead. A delete the old table took before the new layout was created,
    which the forward copy carried, is no difference either."""
    mig, data = _rebuild_e(tmp_path, _ORG_E, "(namespace, k)")
    ch = _org_e(data, early=True)
    params = {"org": "o", "ns": "n"}
    for step, table, kw in [
        (erasure.run_lightweight_delete, "loom.e", {}),
        (erasure.run_mutation, "loom.e_pre_rebuild", {"mutation": "DELETE"}),
    ]:
        call = functools.partial(step, table, where=ORG_NS, params=params, **kw)
        ch.command(*_erasure_step(lambda c, call=call: call(ch=c), saga="saga-1"))
    argv = ["--table", "e", "--settle-s", "0", "--migrations-dir", str(mig), "--rollback"]
    assert tool.main([*argv, "--yes"], ch=ch) == tool.OK
    assert "ROLLED BACK:" in capsys.readouterr().out
    assert _keys(ch) == ["a", "d"]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_an_org_deletion_of_both_tables_is_matched_once_each_runs_the_other_s(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """On clickhouse-local, an org deletion reaches both tables after the swap outside a
    saga (`org_scope.delete_orgs`, a lightweight delete on a wide table and a mutation on
    the other), each under a tag of its own: the rollback cannot tell them for one delete
    and refuses, naming each for the other table. They delete what is already gone there,
    and once both ran the rollback goes ahead."""
    mig, data = _rebuild_e(tmp_path, _ORG_E, "(namespace, k)")
    ch = _org_e(data)
    monkeypatch.setattr(org_scope, "LIGHTWEIGHT_PURGE_TABLES", frozenset({"loom.e"}))
    for table in ("loom.e", "loom.e_pre_rebuild"):
        call = functools.partial(org_scope.delete_orgs, table, "ReplacingMergeTree", ["o"])
        ch.command(*_erasure_step(lambda c, call=call: call(wait_s=1, ch=c)))
    argv = ["--table", "e", "--settle-s", "0", "--migrations-dir", str(mig), "--rollback"]
    assert tool.main([*argv, "--yes"], ch=ch) == tool.REFUSED
    out = capsys.readouterr().out
    assert "1 delete(s) or update(s) ran on loom.e and not on loom.e_pre_rebuild" in out
    statements = re.findall(r"run `([^`]+)`", _next(out))
    assert [s.split(" DELETE WHERE ")[0] for s in statements] == [
        "ALTER TABLE loom.e_pre_rebuild",
        "ALTER TABLE loom.e",
    ]
    for statement in statements:
        ch.command(f"{statement} SETTINGS mutations_sync = 2")
    assert tool.main([*argv, "--yes"], ch=ch) == tool.OK
    assert "ROLLED BACK:" in capsys.readouterr().out
    assert _keys(ch) == []


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_parts_come_in_insert_order() -> None:
    # As text a part of block 10 sorts before one of block 2; the copy reads by block number.
    setup = [
        "CREATE TABLE loom.t (n UInt8) ENGINE = MergeTree ORDER BY n "
        "SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1",
        *(f"INSERT INTO loom.t VALUES ({n})" for n in range(12)),
    ]
    parts = [r["_part"] for r in run(setup, tool.PARTS_SQL.format(t="t"))]
    blocks = [int(p.split("_")[1]) for p in parts]
    assert len(parts) == 12 and blocks == sorted(blocks)


def test_the_sample_gate_skips_keys_written_after_the_pass() -> None:
    live = [(("a",), 5, 1), (("b",), 12, 2)]
    twin = [(("a",), 5, 1), (("b",), 7, 9)]
    assert tool.compare_sample(live, twin, in_flight_above=10) == []
    assert tool.compare_sample(live, twin, in_flight_above=12) == [("b",)]


def test_the_sample_gate_flags_missing_extra_and_changed_rows() -> None:
    live = [(("a",), 5, 1), (("b",), 6, 2)]
    assert tool.compare_sample(live, [(("a",), 5, 1)], 10) == [("b",)]
    assert tool.compare_sample(live, [*live, (("c",), 1, 1)], 10) == [("c",)]
    assert tool.compare_sample(live, [(("a",), 5, 3), (("b",), 6, 2)], 10) == [("a",)]


def test_a_key_twice_on_one_side_is_a_difference_in_what_merges() -> None:
    # the old table's partitions kept two rows of one key that the twin merged
    live = [(("a",), 5, 1), (("a",), 4, 7)]
    assert tool.compare_sample(live, [(("a",), 5, 1)], 10) == [("a",)]


def test_a_target_that_appends_key_columns_is_compared_by_the_live_key() -> None:
    # `author` joining the key splits a live row into one per author: compare by the old key
    assert tool.compared_by(["k", "to"], ["k", "to", "author"]) == ["k", "to"]
    # a key that keeps the rows a live row holds, or reorders them, is compared as it is
    assert tool.compared_by(["k", "to"], ["k", "to"]) == ["k", "to"]
    assert tool.compared_by(["org", "name"], ["org", "path", "name"]) == ["org", "path", "name"]


def test_counts_agree_only_within_the_rows_written_since_the_pass() -> None:
    assert tool.counts_agree(100, 100, 0)
    assert tool.counts_agree(103, 100, 3)
    assert not tool.counts_agree(104, 100, 3)
    assert not tool.counts_agree(99, 100, 5)  # the twin holds a key the live table does not


# -- the tool against a fake ClickHouse --------------------------------------


OLD = tr.Layout("org, namespace, name", "")
NEW = tr.Layout("org, namespace, path, facet_kind, name, ordinal", "")
COLS = [
    ("org", "String", "", "", ""),
    ("namespace", "String", "", "", ""),
    ("name", "String", "", "", ""),
    ("version", "UInt64", "", "", ""),
]


class _Result:
    def __init__(self, rows: list[Any]) -> None:
        self.result_rows = rows


# A mutation row's third item: 1 for one created before every time a read counts from (the
# new layout's creation, a run's start), or the time it was created. A row without one was
# created after the new layout's creation and before a run's start; one the fake lands during
# a run (`mutate_at`), after that start.
_BEFORE, _LISTED, _LANDED = "1999-12-31 23:59:59", "9999-12-31 23:59:57", "9999-12-31 23:59:59"
_STARTED = "9999-12-31T23:59:58Z"  # when a run starts, unless the test sets the clock


def _created(mutation: tuple[Any, ...]) -> str:
    when = mutation[2] if len(mutation) > 2 else _LISTED
    return _BEFORE if when == 1 else _plain(when)


def _plain(when: Any) -> str:
    """A time as the fake compares it: a UTC time the tool prints (`_at`) as the server's."""
    return str(when).replace("T", " ").removesuffix("Z")


def _at(second: int) -> str:
    """A time in the first minute of 2000, in UTC as the tool prints it."""
    return f"2000-01-01T00:00:{second:02d}Z"


class _CH:
    """The system-table reads and the statements the tool issues, over a dict
    of tables: name -> {layout, rows, engine, uuid}."""

    def __init__(self, cols: list[tuple[str, ...]] = COLS, **tables: dict[str, Any]) -> None:
        self.t = tables
        self.cols = cols
        self.queries: list[str] = []
        self.commands: list[str] = []
        self.parameters: list[Any] = []  # each command's
        self.inserted_by_query: list[str] = []  # the INSERTs sent through `query`
        # The old keys the rollback's read finds newer in the copy; an INSERT naming keys
        # copies them unless `newer_stays`.
        self.newer: list[tuple[Any, ...]] = []
        self.newer_stays = False
        self.partitions = 1  # of a partitioned table, that a copy back's rows reach
        self.fail_create = False
        self.mutation_count = 0
        self.patches: list[str] = []
        # After this many copies back, an erasure's delete (or, with `by_update`, a
        # lightweight update) reaches the live table.
        self.mutate_at = 0
        self.by_update = False
        self.copied_back = 0
        self.uuids = iter(f"u{i}" for i in range(100))
        self.clock: Any = iter(())  # the times `SELECT now()` answers, then the default
        # The server's `finished_mutations_to_keep`, for a MergeTree and a replicated table.
        self.keep, self.replicated_keep = 100, 100
        self.erased = _ERASED  # what `mutate_at` lands on the live table

    def query(self, sql: str, parameters: Any = None, settings: Any = None) -> _Result:
        if sql.startswith("INSERT"):  # a copy back, which binds its keys in the body
            self.inserted_by_query.append(" ".join(sql.split()))
            self.command(sql, parameters, settings)
            return _Result([])
        self.queries.append(sql)
        p = parameters or {}
        name = str(p.get("t", ""))
        if "SELECT DISTINCT toString(" in sql:
            return _Result([(f"p{i}",) for i in range(self.partitions)])
        if "in_copy" in sql:  # the keys the copy holds newer, or how many
            counted = sql.startswith("SELECT count()")
            return _Result([(len(self.newer),)] if counted else list(self.newer))
        if sql.startswith("SELECT count()") and " IN {keys:" in sql:  # two rows a key
            return _Result([(2 * len(p["keys"]),)])
        if "name = '_migrations'" in sql:
            ledger = self.t.get("_migrations")
            return _Result([(ledger["engine"],)] if ledger else [])
        if "system.disks" in sql:
            return _Result([(1e15,)])
        if "engine_full" in sql:
            t = self.t[name]
            full = t.get("engine_full", t["engine"])
            return _Result([(t["engine"], full, self.keep, self.replicated_keep)])
        if "min(mutation_id)" in sql:  # a Replicated table's ids count from 0000000000
            t = self.t[name]
            return _Result([(t.get("first_mutation", "0000000000"), len(t.get("mutations", [])))])
        if "countIf(is_done)" in sql:  # the finished ones kept, and those from before a time
            done = [m for m in self.t[name].get("mutations", []) if m[1]]
            older = sum(1 for m in done if _created(m) < _plain(p["s"])) if "<" in sql else 0
            return _Result([(len(done), older)])
        if "FROM system.tables" in sql:
            row = self.t.get(name)
            if row is None:
                return _Result([])
            if "engine" in sql:
                return _Result(
                    [(row["engine"], row["uuid"], row.get("meta", "2000-01-01 00:00:00"))]
                )
            return _Result([(row["layout"].sorting_key, row["layout"].partition_key)])
        if "system.columns" in sql:
            return _Result(self.t.get(name, {}).get("cols", self.cols))
        if "hostName()" in sql:
            return _Result([("26.8", "ch-0")])
        if "startsWith(name, 'patch')" in sql:
            return _Result([(p,) for p in self.patches])
        if "system.replicas" in sql:
            return _Result([])
        if sql.startswith("SELECT command, is_done FROM system.mutations"):
            # A table's (command, done[, created]) rows (`_created`), oldest first; a read
            # from a time leaves out those created before it.
            rows = self.t.get(name, {}).get("mutations", [])
            since = _plain(p["s"]) if "create_time >=" in sql else _BEFORE
            return _Result([m[:2] for m in rows if _created(m) >= since])
        if "system.parts" in sql:
            return _Result([(1024,)])
        if "system.mutations" in sql:
            return _Result([(self.mutation_count,)])
        if "WHERE toUInt64(`" in sql and ">=" not in sql:  # the rows written since a pass
            return _Result([(0,)])
        if sql == "SELECT now()":
            return _Result([(next(self.clock, "2000-01-01 00:00:00"),)])
        if sql.startswith("SELECT formatDateTime(now(), "):  # in UTC, as `_at` prints it
            return _Result([(next(self.clock, _STARTED),)])
        table = sql.split("FROM loom.", 1)[1].split()[0].rstrip(")")
        rows = self.t[table]["rows"]
        if "GROUP BY _part" in sql:  # a part, and one more for each step run on the table
            steps = [(f"{table}_step{i}", 1) for i in range(self.t[table].get("steps", 0))]
            return _Result([(f"{table}_part", rows), *steps] if rows else [])
        if "SELECT max(toUInt64(`" in sql:
            return _Result([(rows,)])
        if "cityHash64(" in sql:  # the sample
            return _Result([])
        return _Result([(rows,)])

    def command(self, stmt: str, parameters: Any = None, settings: Any = None) -> None:
        s = " ".join(stmt.split())
        self.commands.append(s)
        self.parameters.append(parameters)
        words = s.replace("loom.", "").split()
        if s.startswith("CREATE TABLE"):
            if self.fail_create:
                raise RuntimeError("Code: 57. Table already exists")
            self.t[words[2]] = {
                "layout": tr.layout_of(stmt),
                "rows": 0,
                "engine": "ReplacingMergeTree",
                "uuid": next(self.uuids),
            }
        elif s.startswith("DROP TABLE"):
            self.t.pop(words[2])
        elif s.startswith("EXCHANGE TABLES"):
            a, b = words[2], words[4]
            self.t[a], self.t[b] = self.t[b], self.t[a]
        elif s.startswith("RENAME TABLE"):
            self.t[words[4]] = self.t.pop(words[2])
        elif s.startswith("INSERT INTO"):
            if " IN {keys:" in s and not self.newer_stays:
                self.newer = []
            if words[2] == "code_test_facets" and "_pre_rebuild" in s:
                self.copied_back += 1
                if self.copied_back == self.mutate_at:
                    if self.by_update:
                        self.patches.append("patch-u-all_9_9_0")
                    else:
                        self.t["code_test_facets"].setdefault("mutations", []).append(
                            (self.erased, 1, _LANDED)
                        )
            dst, src = words[2], s.split("FROM loom.", 1)[1].split()[0]
            self.t[dst]["rows"] = max(self.t[dst]["rows"], self.t[src]["rows"])
            if dst == src:
                self.t[dst]["steps"] = self.t[dst].get("steps", 0) + 1


# An erasure step's lightweight delete as `system.mutations` names it, its tag included
# (`server/erasure/store/mutations.py`); the same saga's delete as a mutation on another
# table, under that table's own digest; and a later erasure of the same rows.
_ERASED = (
    "(UPDATE _row_exists = 0 WHERE (namespace = 'n') AND "
    "('erasure:s1:aaa111' = 'erasure:s1:aaa111'))"
)
_ERASED_THERE = "(DELETE WHERE (namespace = 'n') AND ('erasure:s1:bbb222' = 'erasure:s1:bbb222'))"
_ERASED_AGAIN = (
    "(UPDATE _row_exists = 0 WHERE (namespace = 'n') AND "
    "('erasure:s2:ccc333' = 'erasure:s2:ccc333'))"
)

# `_ERASED` as the statement that runs it again, and the caveat its next step adds.
_RAN = "DELETE WHERE (namespace = 'n') AND ('erasure:s1:aaa111' = 'erasure:s1:aaa111')"
_AGAIN = " (a delete run again removes every row it matches then: run it before the application"


def _table(layout: tr.Layout, rows: int, engine: str = "ReplacingMergeTree") -> dict[str, Any]:
    return {"layout": layout, "rows": rows, "engine": engine, "uuid": "live"}


# The sort-key rebuild the baseline has folded in, kept as a declaring journal.
REBUILD_FIXTURE = str(Path(__file__).resolve().parent / "fixtures" / "rebuild_migrations")


def _run(ch: _CH, *flags: str) -> int:
    return tool.main(
        [
            "--table",
            "code_test_facets",
            "--settle-s",
            "0",
            "--migrations-dir",
            REBUILD_FIXTURE,
            *flags,
        ],
        ch=ch,
    )


def _writes(ch: _CH) -> list[str]:
    return [c for c in ch.commands if not c.startswith("SYSTEM")]


def test_without_yes_a_rebuild_prints_its_plan_and_changes_nothing(capsys: Any) -> None:
    ch = _CH(code_test_facets=_table(OLD, 5))
    assert _run(ch) == tool.UNCONFIRMED
    assert ch.commands == []
    out = capsys.readouterr().out
    assert "ClickHouse " in out and "pass --yes" in out and '"exit": 4' in out


def test_the_dry_run_prints_the_twin_ddl_and_the_next_step(capsys: Any) -> None:
    ch = _CH(code_test_facets=_table(OLD, 5))
    assert _run(ch, "--dry-run") == tool.OK and ch.commands == []
    out = capsys.readouterr().out
    assert "CREATE TABLE loom.code_test_facets_rebuild" in out and "--yes` runs it" in out


def test_replicated_twin_matches_the_preview(capsys: Any) -> None:
    ch = _CH(
        code_test_facets=_table(OLD, 5, "ReplicatedReplacingMergeTree"),
        _migrations=_table(OLD, 1, "ReplicatedReplacingMergeTree"),
    )
    assert _run(ch, "--dry-run") == tool.OK
    preview = " ".join(capsys.readouterr().out.split())
    assert _run(ch, "--yes") == tool.OK
    create = next(sql for sql in ch.commands if sql.startswith("CREATE TABLE"))
    assert "ENGINE = ReplicatedReplacingMergeTree(version)" in create
    assert create in preview


def test_a_confirmed_rebuild_copies_swaps_and_checks_the_result(capsys: Any) -> None:
    ch = _CH(code_test_facets=_table(OLD, 5))
    ch.clock = iter(f"2000-01-01 00:00:0{i}" for i in range(1, 10))
    assert _run(ch, "--yes") == tool.OK
    # The times a resume counts what it asks to check by hand from, dated, before the
    # exchange: the run's first read of the time, and its last before the exchange.
    out = capsys.readouterr().out
    last = ch.queries.count("SELECT now()")
    swap = (
        f"swap: exchange at 2000-01-01T00:00:0{last}Z, in UTC on the server's clock; checks "
        "cover from 2000-01-01T00:00:01Z\n"
    )
    assert last > 1 and swap in out
    assert out.index(swap) < out.index("EXCHANGED: loom.code_test_facets")
    assert ch.t["code_test_facets"]["layout"] == NEW and ch.t["code_test_facets"]["rows"] == 5
    assert ch.t["code_test_facets_pre_rebuild"]["layout"] == OLD
    assert "code_test_facets_rebuild" not in ch.t
    kinds = [c.split()[0] for c in _writes(ch)]
    assert kinds[0] == "CREATE" and kinds.count("EXCHANGE") == 1 and "RENAME" in kinds


class _MutatedEarly(_CH):
    """The live table takes a mutation that finishes at once, right after the run's first
    read of the server's clock or of its unfinished mutations, whichever comes first. The
    clock moves a second at each read of it and at the mutation, and a count of the
    mutations created since a time compares their `create_time`."""

    def __init__(self, **tables: dict[str, Any]) -> None:
        super().__init__(**tables)
        self.second = 0
        self.created = ""  # the mutation's create_time once it landed

    def tick(self) -> str:
        self.second += 1
        return f"2000-01-01 00:00:{self.second:02d}"

    def query(self, sql: str, parameters: Any = None, settings: Any = None) -> _Result:
        if sql == "SELECT now()":
            rows = [(self.tick(),)]
        elif sql.startswith("SELECT count() FROM system.mutations"):
            since = (parameters or {}).get("s")
            rows = [(int(bool(self.created) and since is not None and self.created >= since),)]
        else:
            return super().query(sql, parameters, settings)
        self.queries.append(sql)
        if not self.created:
            self.created = self.tick()
        return _Result(rows)


def test_a_mutation_between_the_start_time_and_the_unfinished_check_stops_the_swap(
    capsys: Any,
) -> None:
    """The run reads the time it counts mutations from before it checks that none is
    unfinished: a mutation that lands between the two reads and finishes before the second
    was created after that time, so the check after the copy finds it and the run refuses
    the swap. Read the other way round, neither read would see it."""
    ch = _MutatedEarly(code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == tool.TOUCHED
    assert "touched the table during the copy" in capsys.readouterr().out
    assert not any(c.startswith("EXCHANGE") for c in ch.commands)


def test_a_twin_left_behind_is_a_lock_until_restart(capsys: Any) -> None:
    ch = _CH(code_test_facets=_table(OLD, 5), code_test_facets_rebuild=_table(NEW, 0))
    assert _run(ch, "--yes") == tool.REFUSED and ch.commands == []
    # Its creation time in UTC, as the tool prints every time.
    assert "(created 2000-01-01T00:00:00Z, 0 rows) is another run's lock" in (
        capsys.readouterr().out
    )
    assert _run(ch, "--yes", "--restart") == tool.OK
    assert ch.commands[0] == "DROP TABLE loom.code_test_facets_rebuild SYNC"


def test_a_lost_create_race_refuses_before_any_copy() -> None:
    ch = _CH(code_test_facets=_table(OLD, 5))
    ch.fail_create = True
    assert _run(ch, "--yes") == tool.REFUSED
    assert not any(c.startswith(("INSERT", "EXCHANGE")) for c in ch.commands)


def test_a_twin_replaced_by_another_run_is_never_swapped() -> None:
    ch = _CH(code_test_facets=_table(OLD, 5))
    real = tool.Rebuild.verified

    def verified(job: tool.Rebuild) -> bool:
        ch.t["code_test_facets_rebuild"]["uuid"] = "someone-else"
        return real(job)

    tool.Rebuild.verified = verified  # type: ignore[method-assign]
    try:
        assert _run(ch, "--yes") == tool.REFUSED
    finally:
        tool.Rebuild.verified = real  # type: ignore[method-assign]
    assert not any(c.startswith("EXCHANGE") for c in ch.commands)


def test_an_alter_of_the_live_table_during_the_copy_is_never_swapped(capsys: Any) -> None:
    ch = _CH(code_test_facets=_table(OLD, 5))
    real = tool.Rebuild.verified

    def verified(job: tool.Rebuild) -> bool:
        ch.t["code_test_facets"]["meta"] = "2000-01-01 00:00:09"  # ALTER ... ADD INDEX
        return real(job)

    tool.Rebuild.verified = verified  # type: ignore[method-assign]
    try:
        assert _run(ch, "--yes") == tool.REFUSED
    finally:
        tool.Rebuild.verified = real  # type: ignore[method-assign]
    assert not any(c.startswith("EXCHANGE") for c in ch.commands)
    assert "was altered during the copy" in capsys.readouterr().out


def test_an_alter_run_as_a_mutation_during_the_copy_is_never_swapped(capsys: Any) -> None:
    ch = _CH(code_test_facets=_table(OLD, 5))
    real = tool.Rebuild.converge

    def converge(job: tool.Rebuild) -> None:
        ch.mutation_count = 1  # ALTER ... DROP COLUMN
        real(job)

    tool.Rebuild.converge = converge  # type: ignore[method-assign]
    try:
        assert _run(ch, "--yes") == tool.TOUCHED
    finally:
        tool.Rebuild.converge = real  # type: ignore[method-assign]
    assert not any(c.startswith("EXCHANGE") for c in ch.commands)
    assert "restate a schema ALTER" in capsys.readouterr().out


def test_a_mutation_during_the_steps_before_the_exchange_is_never_swapped(
    monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """The swap's own run of the steps and its last delta copy may take minutes (a
    whole-table INSERT for `operator_edges`): a mutation then is not in the twin, so the run
    checks once more just before the exchange."""
    ch = _CH(code_test_facets=_table(OLD, 5))
    real, runs = tool.Rebuild.run_steps, []

    def run_steps(job: tool.Rebuild, src: str) -> None:
        runs.append(src)
        if len(runs) == 2:  # the swap's, after the last check of the copy
            ch.mutation_count = 1
        real(job, src)

    monkeypatch.setattr(tool.Rebuild, "run_steps", run_steps)
    assert _run(ch, "--yes") == tool.TOUCHED
    assert not any(c.startswith("EXCHANGE") for c in ch.commands)
    assert "during the last steps and delta copy" in capsys.readouterr().out


class _ErasedAtExchange(_CH):
    """The mutations each table lists once the exchange ran: (command, done[, created
    before the time read]) rows, and with `patch` a lightweight update's patch part."""

    def __init__(
        self,
        on_old: list[Any],
        on_live: list[Any],
        patch: bool = False,
        live: str = "code_test_facets",
        cols: list[tuple[str, ...]] = COLS,
        **tables: Any,
    ) -> None:
        super().__init__(cols, **tables)
        self.on_old, self.on_live, self.patch, self.live = on_old, on_live, patch, live

    def command(self, stmt: str, parameters: Any = None, settings: Any = None) -> None:
        super().command(stmt, parameters, settings)
        if stmt.startswith("RENAME TABLE"):
            self.t[f"{self.live}_pre_rebuild"]["mutations"] = list(self.on_old)
            self.t[self.live]["mutations"] = list(self.on_live)
            if self.patch:
                self.patches.append("patch-u-all_9_9_0")


# An org deletion's lightweight delete, outside a saga: a tag of its own on each table.
_ORG_GONE = "(UPDATE _row_exists = 0 WHERE (org IN ['o']) AND ('erasure:{0}' = 'erasure:{0}'))"
_SWAPPED = (
    "swapped: `python -P -m scripts.ops.table_rebuild --table code_test_facets --rollback "
    "--yes` undoes it"
)


def _org_ran(tag: str) -> str:
    return f"DELETE WHERE (org IN ['o']) AND ('erasure:{tag}' = 'erasure:{tag}')"


@pytest.mark.parametrize(
    ("on_old", "on_live", "named"),
    [
        ([(_ERASED, 1)], [], [_RAN]),
        ([(_ERASED, 1)], [(_ERASED_THERE, 1, 1)], []),
        ([(_ORG_GONE.format("a1"), 1)], [(_ORG_GONE.format("b2"), 1, 1)], [_org_ran("a1")]),
        ([], [(_ERASED_THERE, 1)], [_ERASED_THERE[1:-1]]),
        (
            [(_ORG_GONE.format("a1"), 1)],
            [(_ORG_GONE.format("b2"), 1)],
            [_org_ran("a1"), _org_ran("b2")],
        ),
        ([], [], []),
    ],
    ids=[
        "old-alone",
        "one-saga-on-both-before",
        "org-deletion-on-both-before",
        "live-after",
        "org-deletion-on-both-after",
        "none",
    ],
)
def test_a_delete_around_the_exchange_that_the_live_table_lacks_stops_the_run(
    on_old: list[Any], on_live: list[Any], named: list[str], capsys: Any
) -> None:
    """A delete created between the last check and the exchange reaches the old table and
    not the twin, which is live once the exchange runs: the run stops after the swap and
    names it for the live table. One saga's delete that reached the twin too, as a code
    purge's does, is none; an org deletion runs outside a saga, with a tag of its own on
    each table, so its delete on the old table is named. A delete the live table takes
    after the exchange ran before the rows the post-swap copies bring from the old table,
    so it is named to run again. The next step goes on with what the swap leaves."""
    ch = _ErasedAtExchange(on_old, on_live, code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == (tool.TOUCHED if named else tool.OK)
    assert any(c.startswith("EXCHANGE") for c in ch.commands)
    if not named:
        return
    out = capsys.readouterr().out
    if on_old and named[0] == tool.mutation_body(on_old[0][0]):
        assert (
            "1 delete(s) or update(s) reached loom.code_test_facets_pre_rebuild after the "
            "swapping run's last check and not loom.code_test_facets"
        ) in out
    if any(not row[2:] for row in on_live):
        assert (
            "1 delete(s) or update(s) reached loom.code_test_facets before the post-swap "
            "copies or the steps brought rows from loom.code_test_facets_pre_rebuild"
        ) in out
    step = _next(out)
    assert re.findall(r"run `([^`]+)`", step) == [
        f"ALTER TABLE loom.code_test_facets {b}" for b in named
    ]
    assert _AGAIN in step and _SWAPPED in step
    assert step.endswith("take this step before one runs")


@pytest.mark.parametrize("stepped", [True, False], ids=["steps", "no-steps"])
def test_a_swap_whose_live_listing_may_be_cut_names_what_to_check_by_hand(
    stepped: bool, tmp_path: Path, capsys: Any
) -> None:
    """The swapping run reads the live table's listing after its exchange too. Once that
    may be cut, a delete the old table took that it does not name is named to run only if
    the live table took no such statement, unless the steps brought back its rows (the old
    table had not finished it); and the run again by hand of each delete the live table
    took since the exchange that the listing no longer names follows what it names."""
    old, live = [(_ERASED, 0 if stepped else 1)], [("(MATERIALIZE INDEX i)", 1)]
    if stepped:
        name = "edges"
        ch = _ErasedAtExchange(
            old, live, live=name, cols=EDGES_COLS, edges=_table(tr.Layout("k", ""), 5)
        )
        ch.keep = 1
        assert tool.main([*_stepped(tmp_path), "--yes"], ch=ch) == tool.TOUCHED
    else:
        name = "code_test_facets"
        ch = _ErasedAtExchange(old, live, code_test_facets=_table(OLD, 5))
        ch.keep = 1
        assert _run(ch, "--yes") == tool.TOUCHED
    out = capsys.readouterr().out
    assert f"loom.{name}'s listing may not name each delete or update it took since" in out
    step = _next(out)
    assert re.findall(r"run `([^`]+)`", step) == (
        [f"ALTER TABLE loom.{name} {_RAN}"] if stepped else []
    )
    asked = f"(it took one when {tool._TAKEN}): `ALTER TABLE loom.{name} {_RAN}`{tool._AGAIN}; "
    assert (asked in step) is not stepped
    late = (
        f"`system.mutations` may have dropped a delete or update loom.{name} took since "
        f"{tool._EXCHANGED_AT}, which ran before the rows the post-swap copies or the steps "
        f"brought: run again on loom.{name} each one this `next:` line does not name "
        f"({tool._QUERY_LOG}){tool._AGAIN}; "
    )
    named = f"run `ALTER TABLE loom.{name} {_RAN}`" if stepped else asked
    # Each note is in full once: what running a delete again does in the step before, and
    # the query log's in `asked` when it is there.
    assert step.count(tool._AGAIN) == 1
    late = late.replace(tool._AGAIN, "")
    if not stepped:
        late = late.replace(tool._QUERY_LOG, "the query log, as above")
    assert step.index(named) < step.index(late)


class _GainsAfterRead(_CH):
    """`gain`'s listing gains a finished mutation right after its first read that `reads`
    is in: a check for a cut made before that read misses it."""

    gain, reads, gained = "", "", False

    def query(self, sql: str, parameters: Any = None, settings: Any = None) -> _Result:
        result = super().query(sql, parameters, settings)
        listing = sql.startswith("SELECT command, is_done FROM") and self.reads in sql
        if listing and (parameters or {}).get("t") == self.gain and not self.gained:
            self.gained = True
            self.t[self.gain]["mutations"].append(("(MATERIALIZE INDEX j)", 1))
        return result


class _CutAfterRead(_GainsAfterRead, _ErasedAtExchange):
    """The live table's listing gains a finished mutation right after the swap's read of
    what it took since the exchange, its last read of that listing."""

    gain, reads = "code_test_facets", "create_time >="


def test_a_live_listing_cut_after_its_last_read_is_named_as_cut(capsys: Any) -> None:
    """A listing checked for a cut before it is read could drop a delete between the two:
    one that reaches the limit it keeps right after the swap's last read of it is named as
    cut, with the run again by hand."""
    ch = _CutAfterRead([], [(_ERASED_THERE, 1)], code_test_facets=_table(OLD, 5))
    ch.keep = 2
    assert _run(ch, "--yes") == tool.TOUCHED
    out = capsys.readouterr().out
    assert (
        "loom.code_test_facets's listing may not name each delete or update it took since the "
        "exchange: loom.code_test_facets lists 2 finished mutation(s)"
    ) in out
    assert "`system.mutations` may have dropped a delete or update loom.code_test_facets" in out


def test_a_resume_whose_old_table_listing_may_be_cut_asks_for_the_check_by_hand(
    capsys: Any,
) -> None:
    """The resume compares the old table's deletes since the new layout's creation from its
    listing, as the rollback does: once that may be cut (a restart starts its stopped
    merges again), a delete it took alone may go unnamed, so the run refuses until
    `--history-checked` and names the check by hand. One kept from before that creation
    shows none was dropped."""
    live = "code_test_facets"
    argv = ["--table", live, "--settle-s", "0", "--migrations-dir", REBUILD_FIXTURE]
    ch = _CH(**{live: _table(NEW, 5), f"{live}_pre_rebuild": _table(OLD, 5)})
    ch.t[f"{live}_pre_rebuild"]["mutations"] = [("(MATERIALIZE INDEX i)", 1)]
    ch.keep = 1
    assert tool.main([*argv, "--yes"], ch=ch) == tool.REFUSED
    out = capsys.readouterr().out
    assert f"REFUSED: loom.{live}_pre_rebuild lists 1 finished mutation(s)" in out
    assert f"--table {live} --history-checked --yes`" in _next(out)
    assert tool.main([*argv, "--yes", "--history-checked"], ch=ch) == tool.OK
    out = capsys.readouterr().out
    assert f"loom.{live}_pre_rebuild lists no delete since {_at(0)} that" in out
    assert _next(out).startswith(_old_cut(live))
    ch.t[f"{live}_pre_rebuild"]["mutations"] = [("(MATERIALIZE INDEX i)", 1, 1)]
    assert tool.main([*argv, "--yes"], ch=ch) == tool.OK
    assert f"loom.{live}_pre_rebuild took no delete since" in capsys.readouterr().out
    # Altered after the new layout's metadata time, it may have lost one a setting dropped.
    ch.t[f"{live}_pre_rebuild"]["meta"] = "2000-01-01 00:00:09"
    assert tool.main([*argv, "--yes"], ch=ch) == tool.REFUSED
    out = capsys.readouterr().out
    assert f"REFUSED: loom.{live}_pre_rebuild was altered after {_at(0)}" in out
    assert f"--table {live} --history-checked --yes`" in _next(out)


def _old_cut(live: str) -> str:
    return (
        f"loom.{live}_pre_rebuild's listing may not name each delete it took: check by hand "
        f"that each delete or update since {_CHECKS_FROM} is on both loom.{live} and "
        f"loom.{live}_pre_rebuild ({tool._QUERY_LOG}; run on one what it lacks); "
    )


@pytest.mark.parametrize("stepped", [True, False], ids=["steps", "no-steps"])
def test_an_old_table_listing_cut_after_the_first_check_stops_the_resume(
    stepped: bool, tmp_path: Path, capsys: Any
) -> None:
    """The resume checks the old table's listing for a cut at its first check and again
    after reading it, which follows the steps, if any: one that reaches the limit it keeps
    meanwhile, even right after that read (a restart starts its stopped merges), stops the
    run (exit 6), naming the check by hand of both tables, on a table with steps or without."""
    if stepped:
        live, argv = "edges", _stepped(tmp_path)
        ch = _GainsAfterRead(
            EDGES_COLS,
            edges=_table(tr.Layout("k, author", ""), 5),
            edges_pre_rebuild=_table(tr.Layout("k", ""), 5),
        )
    else:
        live = "code_test_facets"
        argv = ["--table", live, "--settle-s", "0", "--migrations-dir", REBUILD_FIXTURE]
        ch = _GainsAfterRead(**{live: _table(NEW, 5), f"{live}_pre_rebuild": _table(OLD, 5)})
    ch.gain, ch.reads, ch.keep = f"{live}_pre_rebuild", "create_time >=", 2
    ch.t[live]["mutations"] = [("(MATERIALIZE INDEX i)", 1)]  # below the limit: whole
    ch.t[f"{live}_pre_rebuild"]["mutations"] = [("(MATERIALIZE INDEX i)", 1)]
    assert tool.main([*argv, "--yes"], ch=ch) == tool.TOUCHED
    assert ch.commands == ([STEP_AFTER_SWAP] if stepped else [])
    out = capsys.readouterr().out
    assert f"STOPPED: loom.{live}_pre_rebuild lists 2 finished mutation(s)" in out
    left = "" if stepped else _rerun_live(live)
    assert _next(out).startswith(tool._notes_once(_old_cut(live) + left) + "swapped: ")


def test_a_delete_the_old_table_finishes_while_the_steps_run_is_named_to_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """The steps bring back the rows of a delete the old table had not finished when they
    began, even if it finishes as they run (its merges stop at the exchange, unless that
    stop failed): with the live listing cut, it is named to run, not only if the live
    table lacks it."""
    ch, argv = _swapped_edges(tmp_path)
    ch.t["edges_pre_rebuild"]["mutations"] = [(_ERASED, 0)]
    ch.t["edges"]["mutations"] = [("(MATERIALIZE INDEX i)", 1)]
    ch.keep = 1
    real = tool.Rebuild.run_steps

    def run_steps(job: tool.Rebuild, src: str) -> None:
        real(job, src)
        ch.t["edges_pre_rebuild"]["mutations"] = [(_ERASED, 1)]

    monkeypatch.setattr(tool.Rebuild, "run_steps", run_steps)
    assert tool.main([*argv, "--yes", "--history-checked"], ch=ch) == tool.TOUCHED
    step = _next(capsys.readouterr().out)
    assert re.findall(r"run `([^`]+)`", step) == [f"ALTER TABLE loom.edges {_RAN}"]
    assert "each of these it did not take" not in step


def test_a_lightweight_update_at_the_exchange_stops_the_run(capsys: Any) -> None:
    """A lightweight update shows only as a patch part, on the old table between the last
    check and the exchange, or on the live table before the post-swap copies: the run stops
    after the swap, and its next step says to run the update on the live table, before what
    the swap leaves."""
    ch = _ErasedAtExchange([], [], patch=True, code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == tool.TOUCHED
    out = capsys.readouterr().out
    assert (
        "a lightweight update reached loom.code_test_facets_pre_rebuild since the run's last "
        "check: run its UPDATE on loom.code_test_facets too"
    ) in out
    step = _next(out)
    lead = (
        "run on loom.code_test_facets the lightweight UPDATE loom.code_test_facets_pre_rebuild "
        f"took ({tool._QUERY_LOG}); run again the lightweight UPDATE loom.code_test_facets took "
        f"({tool._QUERY_LOG}); "
    )
    lead = tool._notes_once(lead)
    assert step.startswith(lead) and step[len(lead) :].startswith(_SWAPPED)


def test_a_swap_stop_on_a_table_with_steps_names_no_run_of_them_again(
    tmp_path: Path, capsys: Any
) -> None:
    """The run that stops after its exchange already ran the steps, reading the old table:
    its next step names the delete for the live table and not the `--yes` that would run
    them again, which would write back from the old table the rows the delete removes."""
    ch = _ErasedAtExchange(
        [(_ERASED, 1)],
        [],
        live="edges",
        cols=EDGES_COLS,
        edges=_table(tr.Layout("k", ""), 5),
    )
    assert tool.main([*_stepped(tmp_path), "--yes"], ch=ch) == tool.TOUCHED
    step = _next(capsys.readouterr().out)
    assert step.startswith(f"run `ALTER TABLE loom.edges {_RAN}`{_AGAIN}")
    assert "--table edges --yes`" not in step and "--table edges --rollback --yes`" in step


def test_a_swap_whose_names_check_fails_still_names_the_delete_it_missed(
    monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """The check of the exchange runs before the check of what the names hold, so a failed
    one still names the delete to run on the live table."""
    monkeypatch.setattr(tool.Rebuild, "check_swapped", lambda job: tool.POSTCONDITION)
    ch = _ErasedAtExchange([(_ERASED, 1)], [], code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == tool.POSTCONDITION
    assert _next(capsys.readouterr().out).startswith(
        f"run `ALTER TABLE loom.code_test_facets {_RAN}`"
    )


def test_an_alter_during_the_steps_before_the_exchange_is_never_swapped(
    monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """An ALTER that is not a mutation only moves the live table's metadata time: one during
    the swap's own steps and last delta copy is not on the twin, so the run checks for it
    once more just before the exchange."""
    ch = _CH(code_test_facets=_table(OLD, 5))
    real, runs = tool.Rebuild.run_steps, []

    def run_steps(job: tool.Rebuild, src: str) -> None:
        runs.append(src)
        if len(runs) == 2:  # the swap's, after the last check of the copy
            ch.t["code_test_facets"]["meta"] = "2000-01-01 00:00:09"
        real(job, src)

    monkeypatch.setattr(tool.Rebuild, "run_steps", run_steps)
    assert _run(ch, "--yes") == tool.REFUSED
    assert not any(c.startswith("EXCHANGE") for c in ch.commands)
    assert "altered during the last steps and delta copy" in capsys.readouterr().out


def test_an_alter_before_the_twin_is_checked_is_never_swapped() -> None:
    ch = _CH(code_test_facets=_table(OLD, 5))
    real = tr.same_columns

    def same_columns(c: Any, table: str, twin: str) -> None:
        ch.t["code_test_facets"]["meta"] = "2000-01-01 00:00:09"  # between the snapshot and here
        real(c, table, twin)

    tr.same_columns = same_columns  # type: ignore[assignment]
    try:
        assert _run(ch, "--yes") == tool.REFUSED
    finally:
        tr.same_columns = real  # type: ignore[assignment]
    assert not any(c.startswith("EXCHANGE") for c in ch.commands)


def test_a_table_no_migration_declares_is_refused_without_a_traceback(capsys: Any) -> None:
    ch = _CH(memory_chunks=_table(OLD, 5))
    argv = ["--table", "memory_chunks", "--migrations-dir", REBUILD_FIXTURE, "--dry-run"]
    assert tool.main(argv, ch=ch) == tool.REFUSED and ch.commands == []
    out = capsys.readouterr().out
    assert "no migration declares" in out and "ClickHouse " in out and '"exit": 3' in out


def test_preflight_refuses_an_engine_the_gate_cannot_check() -> None:
    ch = _CH(code_test_facets=_table(OLD, 5, engine="MergeTree"))
    assert _run(ch, "--yes") == tool.REFUSED and ch.commands == []


def test_a_table_versioned_by_its_write_time_is_ordered_by_it(tmp_path: Path) -> None:
    # A ReplacingMergeTree(created_at) table: the check and the rollback read the
    # DateTime as seconds, and the rollback copies the rows of the last second again.
    target = (
        "-- loom: rebuild-if-empty edges\n"
        "CREATE TABLE loom.edges\n(\n    `k` String,\n    `author` String,\n"
        "    `created_at` DateTime\n)\nENGINE = ReplacingMergeTree(created_at)\n"
        "ORDER BY (k, author);\n"
    )
    (tmp_path / "001_edges.sql").write_text(target)
    cols = [("k", "String", "", "", ""), ("created_at", "DateTime", "", "", "")]
    old, new = tr.Layout("k", ""), tr.Layout("k, author", "")
    ch = _CH(cols, edges=_table(old, 5))
    argv = ["--table", "edges", "--settle-s", "0", "--migrations-dir", str(tmp_path)]
    assert tool.main([*argv, "--yes"], ch=ch) == tool.OK
    assert (ch.t["edges"]["layout"], ch.t["edges_pre_rebuild"]["layout"]) == (new, old)
    # `author` joined the key, so each side is read by the live key `k`
    checks = [" ".join(q.split()) for q in ch.queries if "cityHash64(" in q or "DISTINCT" in q]
    assert "SELECT count() FROM (SELECT DISTINCT k FROM loom.edges_rebuild)" in checks
    assert any(q.endswith("GROUP BY k") and "max(toUInt64(`created_at`))" in q for q in checks)
    # A version in seconds counts the rows of the pass's own second as written since it.
    assert any(q.endswith("WHERE toUInt64(`created_at`) > 4") for q in ch.queries)
    assert tool.main([*argv, "--rollback", "--yes"], ch=ch) == tool.OK
    copied = [c for c in ch.commands if c.startswith("INSERT INTO loom.edges ")]
    assert copied and copied[-1].endswith("WHERE toUInt64(`created_at`) >= {v:UInt64}")


def test_a_version_number_counts_only_the_rows_above_the_pass() -> None:
    ch = _CH(code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == tool.OK
    assert any(q.endswith("WHERE toUInt64(`version`) > 5") for q in ch.queries)


def test_a_step_reads_the_table_it_is_given_and_inserts_into_its_own() -> None:
    stmt = (
        "INSERT INTO loom.t (k) SELECT k FROM loom.t "
        "WHERE k IN (SELECT k FROM loom.t_other) AND k NOT IN (SELECT k FROM loom.t)"
    )
    assert tool.reading_from(stmt, "t", "t_pre_rebuild") == (
        "INSERT INTO loom.t (k) SELECT k FROM loom.t_pre_rebuild "
        "WHERE k IN (SELECT k FROM loom.t_other) AND k NOT IN (SELECT k FROM loom.t_pre_rebuild)"
    )
    assert tool.reading_from(stmt, "t", "t") == stmt


STEP = "INSERT INTO loom.edges SELECT k, author, created_at FROM loom.edges WHERE 0"
STEP_AFTER_SWAP = (
    "INSERT INTO loom.edges SELECT k, author, created_at FROM loom.edges_pre_rebuild WHERE 0"
)
EDGES_COLS = [("k", "String", "", "", ""), ("created_at", "DateTime", "", "", "")]


def _stepped(tmp_path: Path) -> list[str]:
    """A declaring file with one step before its target; the tool's arguments for it."""
    (tmp_path / "001_edges.sql").write_text(
        "-- loom: rebuild-if-empty edges\n"
        f"{STEP};\n"
        "CREATE TABLE loom.edges\n(\n    `k` String,\n    `author` String,\n"
        "    `created_at` DateTime\n)\nENGINE = ReplacingMergeTree(created_at)\n"
        "ORDER BY (k, author);\n"
    )
    return ["--table", "edges", "--settle-s", "0", "--migrations-dir", str(tmp_path)]


def test_the_steps_run_before_the_copy_and_the_swap_and_read_the_old_table_after_it(
    tmp_path: Path,
) -> None:
    # The old table holds the rows written before the exchange under the old key; a row
    # written after it is on the new key, which the steps never read.
    ch = _CH(EDGES_COLS, edges=_table(tr.Layout("k", ""), 5))
    assert tool.main([*_stepped(tmp_path), "--yes"], ch=ch) == tool.OK
    writes = _writes(ch)
    heads = [" ".join(c.split()[:3]) for c in writes]
    on_live = [i for i, c in enumerate(writes) if c == STEP]
    assert len(on_live) == 2 and on_live[0] < heads.index("INSERT INTO loom.edges_rebuild")
    # what the second run on the live table writes is copied by the last pass before the
    # exchange
    exchange = heads.index("EXCHANGE TABLES loom.edges")
    assert on_live[1] < heads.index("INSERT INTO loom.edges_rebuild", on_live[1]) < exchange
    # after the swap they insert into the new table what they read in the old one
    assert writes[-1] == STEP_AFTER_SWAP
    assert heads.index("RENAME TABLE loom.edges_rebuild") < len(writes) - 1


def test_a_run_stopped_after_its_exchange_finishes_with_the_steps(
    tmp_path: Path, capsys: Any
) -> None:
    swapped = {
        "edges": _table(tr.Layout("k, author", ""), 5),
        "edges_pre_rebuild": _table(tr.Layout("k", ""), 5),
    }
    ch = _CH(EDGES_COLS, **swapped)
    argv = _stepped(tmp_path)
    assert tool.main(argv, ch=ch) == tool.UNCONFIRMED and ch.commands == []
    assert "pass --yes to run them" in capsys.readouterr().out
    assert tool.main([*argv, "--yes"], ch=ch) == tool.OK
    assert ch.commands == [STEP_AFTER_SWAP]
    # This run ran them: its next step does not name them again.
    step = _next(capsys.readouterr().out)
    assert "--table edges --yes`" not in step
    # without steps the swapped table has nothing left to do
    ch = _CH(code_test_facets=_table(NEW, 5), code_test_facets_pre_rebuild=_table(OLD, 5))
    assert _run(ch, "--yes") == tool.OK and ch.commands == []
    assert f"took no delete since {_at(0)} that the live table lacks" in (capsys.readouterr().out)


@pytest.mark.parametrize("stepped", [True, False], ids=["steps", "no-steps"])
def test_a_run_stopped_after_its_exchange_names_the_delete_the_old_table_alone_took(
    stepped: bool, tmp_path: Path, capsys: Any
) -> None:
    """A run stopped after its exchange, as during the steps' run reading the old table,
    never reached its check of the exchange: the run that finds the table swapped makes it,
    after the steps, for a delete the old table took since the new layout's creation and
    the live table did not. One from before that creation is not compared. Once it ran the
    steps, which read the old table after every delete the live table took, it names each
    of those, as `system.mutations` lists them from the new layout's creation, and not the
    `--yes` it just ran."""
    if stepped:
        live, argv = "edges", _stepped(tmp_path)
        layouts = (tr.Layout("k, author", ""), tr.Layout("k", ""))
        ch = _CH(
            EDGES_COLS,
            **{live: _table(layouts[0], 5), f"{live}_pre_rebuild": _table(layouts[1], 5)},
        )
    else:
        live = "code_test_facets"
        argv = ["--table", live, "--settle-s", "0", "--migrations-dir", REBUILD_FIXTURE]
        ch = _CH(**{live: _table(NEW, 5), f"{live}_pre_rebuild": _table(OLD, 5)})
    ch.t[f"{live}_pre_rebuild"]["mutations"] = [(_ERASED, 1), ("(DELETE WHERE org = 'x')", 1, 1)]
    # The live table's second is older than the time the check reads from, as after an ALTER
    # moved it: named too once the steps ran.
    ch.t[live]["mutations"] = [(_ERASED_AGAIN, 1), ("(DELETE WHERE org = 'y')", 1, 1)]
    assert tool.main([*argv, "--yes"], ch=ch) == tool.TOUCHED
    assert ch.commands == ([STEP_AFTER_SWAP] if stepped else [])
    out = capsys.readouterr().out
    assert f"1 delete(s) or update(s) reached loom.{live}_pre_rebuild after the" in out
    live_deletes = [tool.mutation_body(_ERASED_AGAIN), "DELETE WHERE org = 'y'"]
    named = [_RAN, *live_deletes] if stepped else [_RAN]
    step = _next(out)
    assert re.findall(r"run `([^`]+)`", step) == [f"ALTER TABLE loom.{live} {b}" for b in named]
    assert f"--table {live} --yes`" not in step


# What a run that finds `edges` swapped leaves to run by hand once the steps' run may undo
# a delete `system.mutations` no longer names.
_STEPS_BY_HAND = (
    "`system.mutations` may not name each delete or update loom.edges took since the exchange "
    "time on the swapping run's `swap:` line, which ran before the rows the steps' run with "
    "`--history-checked` brings: after it, run again on loom.edges each one the `next:` line of "
    f"that run does not name ({tool._QUERY_LOG}){tool._AGAIN}; "
)


# The time a check by hand counts from: the swapping run's start, before its last check.
_CHECKS_FROM = "the time the swapping run's `swap:` line says its checks cover from"


def _checked_by_hand(live: str) -> str:
    """The check by hand a resume asks for after an ALTER that changed one of `live`'s columns."""
    return (
        f"an ALTER since the swap moved loom.{live}'s metadata time, from which the check after "
        f"the swap reads: check by hand that each delete or update since {_CHECKS_FROM} is on "
        f"both loom.{live} and loom.{live}_pre_rebuild ({tool._QUERY_LOG}; run on one what it "
        "lacks); "
    )


def _moved(live: str, created: str = "2000-01-01 00:00:00") -> str:
    """The check by hand a resume names for an ALTER that changed no column, which moves the
    time its check of the old table reads from unseen."""
    return (
        f"if {tool.shown(created)}, loom.{live}'s metadata time, from which the check after the "
        "swap reads, "
        "is later than the exchange time on the swapping run's `swap:` line, an ALTER moved it: "
        f"check by hand that each delete or update since {_CHECKS_FROM} is on both loom.{live} "
        f"and loom.{live}_pre_rebuild ({tool._QUERY_LOG}; run on one what it lacks); "
    )


def _rerun_live(live: str) -> str:
    """The run again by hand a swapped table without steps leaves once its check is made."""
    return (
        "if the swapping run was interrupted before its check, run again on "
        f"loom.{live} each delete or update it took from the exchange time on the swapping run's "
        "`swap:` line until then, which ran before the rows the post-swap copies brought "
        f"({tool._QUERY_LOG}){tool._AGAIN}; "
    )


def _then_rerun(live: str) -> str:
    """The guidance's run again by hand after the `--yes` that makes the check, without steps."""
    return (
        f"then run again on loom.{live} each delete or update it took from the exchange time on "
        "that run's `swap:` line to the interruption, before the rows the post-swap copies brought"
    )


def _swapped_edges(tmp_path: Path) -> tuple[_CH, list[str]]:
    """`edges` swapped onto its target layout, the old table kept; the tool's arguments."""
    ch = _CH(
        EDGES_COLS,
        edges=_table(tr.Layout("k, author", ""), 5),
        edges_pre_rebuild=_table(tr.Layout("k", ""), 5),
    )
    return ch, _stepped(tmp_path)


def test_a_history_checked_resume_names_what_to_run_by_hand_when_nothing_else_is_left(
    tmp_path: Path, capsys: Any
) -> None:
    """A `--history-checked` run on a swapped table with steps whose mutation listing may
    be cut runs them, finds no delete to name and finishes; its next step still names the
    run again by hand, and a dry run with the flag names it with the `--yes` that takes the
    flag. With the listing whole, which names every delete, the flag asks for nothing more."""
    ch, argv = _swapped_edges(tmp_path)
    ch.t["edges"]["mutations"] = [("(MATERIALIZE INDEX i)", 1)]  # finished, deletes nothing
    ch.keep = 1
    assert tool.main([*argv, "--dry-run", "--history-checked"], ch=ch) == tool.OK
    step = _next(capsys.readouterr().out)
    assert step.startswith(tool._notes_once(_moved("edges") + _STEPS_BY_HAND))
    assert "--table edges --history-checked --yes`" in step
    assert tool.main([*argv, "--yes", "--history-checked"], ch=ch) == tool.OK
    assert ch.commands == [STEP_AFTER_SWAP]
    step = _next(capsys.readouterr().out)
    assert step.startswith(tool._notes_once(_moved("edges") + _STEPS_BY_HAND) + "swapped: ")
    assert "--yes`, which" not in step
    ch.keep = 100
    assert tool.main([*argv, "--yes", "--history-checked"], ch=ch) == tool.OK
    assert _next(capsys.readouterr().out).startswith(_moved("edges") + "swapped: ")


@pytest.mark.parametrize("stepped", [True, False], ids=["steps", "no-steps"])
def test_a_resume_after_an_alter_of_the_live_table_asks_for_the_check_by_hand(
    stepped: bool, tmp_path: Path, capsys: Any
) -> None:
    """An ALTER that adds a column to the live table since the swap, as a later migration
    file's, moves the metadata time the check after the swap reads from: a run that finds the
    two tables differ on a column refuses, names the check by hand from the time the swapping
    run's checks cover, and runs once `--history-checked` says it was made. With steps and a
    whole mutation listing, which names each delete of the live table, no run again by hand
    is asked. Without steps the run again by hand is named once: after the `--yes`, then on
    its own once nothing is left."""
    if stepped:
        ch, argv = _swapped_edges(tmp_path)
        live = "edges"
    else:
        live = "code_test_facets"
        argv = ["--table", live, "--settle-s", "0", "--migrations-dir", REBUILD_FIXTURE]
        ch = _CH(**{live: _table(NEW, 5), f"{live}_pre_rebuild": _table(OLD, 5)})
    ch.t[live]["cols"] = [*ch.cols, ("added", "String", "", "", "")]
    assert tool.main([*argv, "--yes"], ch=ch) == tool.REFUSED and ch.commands == []
    out = capsys.readouterr().out
    assert f"REFUSED: loom.{live} and loom.{live}_pre_rebuild differ on columns ['added']" in out
    step = _next(out)
    assert step.startswith(_checked_by_hand(live))
    assert f"--table {live} --history-checked --yes`" in step
    assert "if the swapping run was interrupted" not in step
    assert "`system.mutations` may not name" not in step
    assert step.count("then run again") == (0 if stepped else 1)
    assert stepped or _then_rerun(live) in step
    assert tool.main([*argv, "--yes", "--history-checked"], ch=ch) == tool.OK
    assert ch.commands == ([STEP_AFTER_SWAP] if stepped else [])
    step = _next(capsys.readouterr().out)
    left = "" if stepped else _rerun_live(live)
    assert step.startswith(tool._notes_once(_checked_by_hand(live) + left) + "swapped: ")
    assert "then run again" not in step and "--yes`, which" not in step


@pytest.mark.parametrize("stepped", [True, False], ids=["steps", "no-steps"])
def test_a_resume_names_the_time_its_check_reads_from_for_an_alter_it_cannot_see(
    stepped: bool, tmp_path: Path, capsys: Any
) -> None:
    """An ALTER that changes no column, as an index, moves the metadata time the check after
    the swap reads from without a refusal: the next step names that time, to set against the
    exchange time on the swapping run's `swap:` line, with the check by hand of the old table
    when it is later. With steps, a delete the live table took before that time is still
    named after them: its listing starts at the new layout's creation."""
    if stepped:
        ch, argv = _swapped_edges(tmp_path)
        live = "edges"
    else:
        live = "code_test_facets"
        argv = ["--table", live, "--settle-s", "0", "--migrations-dir", REBUILD_FIXTURE]
        ch = _CH(**{live: _table(NEW, 5), f"{live}_pre_rebuild": _table(OLD, 5)})
    altered = "2000-01-01 00:00:09"
    ch.t[live]["meta"] = altered  # ALTER ... ADD INDEX since the swap
    ch.t[live]["mutations"] = [("(DELETE WHERE org = 'y')", 1, 1)]  # between the two
    code = tool.main([*argv, "--yes"], ch=ch)
    assert code == (tool.TOUCHED if stepped else tool.OK)
    assert ch.commands == ([STEP_AFTER_SWAP] if stepped else [])
    step = _next(capsys.readouterr().out)
    if stepped:
        ran = f"run `ALTER TABLE loom.{live} DELETE WHERE org = 'y'`{tool._AGAIN}; "
        assert step.startswith(tool._notes_once(ran + _moved(live, altered)) + "swapped: ")
    else:
        assert step.startswith(
            tool._notes_once(_moved(live, altered) + _rerun_live(live)) + "swapped: "
        )


def test_a_mutation_listing_cut_while_the_steps_run_stops_the_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """The listing the resume reads after the steps is whole only while the live table lists
    fewer finished mutations than it keeps: one that reaches the limit while they run may
    have dropped a delete since the exchange, whose rows they brought back, so the run stops
    (exit 6) and names the run again by hand after what the listing still names."""
    ch, argv = _swapped_edges(tmp_path)
    ch.keep = 2
    ch.t["edges"]["mutations"] = [("(MATERIALIZE INDEX i)", 1)]  # below the limit: whole
    real = tool.Rebuild.steps_after_swap

    def steps(job: tool.Rebuild) -> int:
        code = real(job)
        ch.t["edges"]["mutations"] = [("(MATERIALIZE INDEX j)", 1), (_ERASED_AGAIN, 1)]
        return code

    monkeypatch.setattr(tool.Rebuild, "steps_after_swap", steps)
    assert tool.main([*argv, "--yes"], ch=ch) == tool.TOUCHED
    assert ch.commands == [STEP_AFTER_SWAP]
    out = capsys.readouterr().out
    assert (
        "loom.edges's listing may not name each delete or update it took since the exchange: "
        "loom.edges lists 2 finished mutation(s)"
    ) in out
    ran = f"run `ALTER TABLE loom.edges {tool.mutation_body(_ERASED_AGAIN)}`{tool._AGAIN}; "
    late = (
        "`system.mutations` may have dropped a delete or update loom.edges took since the "
        "exchange time on the swapping run's `swap:` line, which ran before the rows the "
        "post-swap copies or the steps brought: run again on loom.edges each one this `next:` "
        f"line does not name ({tool._QUERY_LOG}){tool._AGAIN}; "
    )
    assert _next(out).startswith(tool._notes_once(ran + late + _moved("edges")) + "swapped: ")


@pytest.mark.parametrize("stepped", [True, False], ids=["steps", "no-steps"])
def test_a_cut_live_listing_names_an_old_table_s_delete_only_if_the_live_table_lacks_it(
    stepped: bool, tmp_path: Path, capsys: Any
) -> None:
    """A live table whose listing may be cut may have taken a delete of the old table's it no
    longer names, as a purge both took after the swap: the run names it to run only if the
    query log says the live table did not take it, since running an old purge again removes
    the rows written since. One the old table had not finished, whose rows the steps just
    brought back from it, is named to run as before, and so is each one while the listing is
    whole."""
    if stepped:
        ch, argv = _swapped_edges(tmp_path)
        live, flags = "edges", ["--yes", "--history-checked"]
    else:
        live = "code_test_facets"
        argv = ["--table", live, "--settle-s", "0", "--migrations-dir", REBUILD_FIXTURE]
        ch = _CH(**{live: _table(NEW, 5), f"{live}_pre_rebuild": _table(OLD, 5)})
        # The old table keeps more than it lists, so its own listing is whole, and without
        # steps the live table's cut asks for no flag.
        ch.t[f"{live}_pre_rebuild"]["engine_full"] = f"{_KEEPS}100"
        flags = ["--yes"]
    finished = "(DELETE WHERE org = 'x')"
    # The old table's merges stop at the exchange: the purge stays unfinished there.
    ch.t[f"{live}_pre_rebuild"]["mutations"] = [(_ERASED, 0), (finished, 1)]
    ch.t[live]["mutations"] = [("(MATERIALIZE INDEX i)", 1)]
    ch.keep = 1
    assert tool.main([*argv, *flags], ch=ch) == tool.TOUCHED
    out = capsys.readouterr().out
    unsure = [_RAN, "DELETE WHERE org = 'x'"]
    if stepped:  # the steps brought back the unfinished purge's rows
        assert f"1 delete(s) or update(s) reached loom.{live}_pre_rebuild after the" in out
        unsure = unsure[1:]
    assert (
        f"{len(unsure)} delete(s) or update(s) reached loom.{live}_pre_rebuild after the "
        f"swapping run's last check, and loom.{live}'s listing, which may be cut, does not name"
    ) in out
    step = _next(out)
    named = re.findall(r"run `([^`]+)`", step)
    assert named == ([f"ALTER TABLE loom.{live} {_RAN}"] if stepped else [])
    asked = (
        f"run on loom.{live} each of these it did not take, which its listing may no longer "
        f"name (it took one when {tool._TAKEN}): "
        + ", ".join(f"`ALTER TABLE loom.{live} {b}`" for b in unsure)
        + f"{tool._AGAIN}; "
    )
    if stepped:  # the run it names says what running a delete again does
        asked = asked.replace(tool._AGAIN, "")
    assert asked in step
    ch.keep = 100  # whole: the listing names each delete the live table took
    assert tool.main([*argv, *flags], ch=ch) == tool.TOUCHED
    step = _next(capsys.readouterr().out)
    assert re.findall(r"run `([^`]+)`", step) == [
        f"ALTER TABLE loom.{live} {b}" for b in (_RAN, "DELETE WHERE org = 'x'")
    ]
    assert "each of these it did not take" not in step


def test_an_altered_swapped_table_s_steps_name_the_deletes_they_undid_then_the_checks_by_hand(
    tmp_path: Path, capsys: Any
) -> None:
    """A `--history-checked` resume after an ALTER of the live table whose steps undo a
    delete names that delete to run again first, then the checks by hand it still leaves."""
    ch, argv = _swapped_edges(tmp_path)
    ch.t["edges"]["cols"] = [*ch.cols, ("added", "String", "", "", "")]
    ch.t["edges"]["mutations"] = [(_ERASED_AGAIN, 1)]
    ch.keep = 1
    assert tool.main([*argv, "--yes"], ch=ch) == tool.REFUSED and ch.commands == []
    capsys.readouterr()
    assert tool.main([*argv, "--yes", "--history-checked"], ch=ch) == tool.TOUCHED
    assert ch.commands == [STEP_AFTER_SWAP]
    step = _next(capsys.readouterr().out)
    ran = f"run `ALTER TABLE loom.edges {tool.mutation_body(_ERASED_AGAIN)}`{tool._AGAIN}; "
    assert step.startswith(
        tool._notes_once(ran + _checked_by_hand("edges") + _STEPS_BY_HAND) + "swapped: "
    )
    assert "--yes`, which" not in step


def test_a_swapped_table_s_steps_wait_while_its_mutation_history_may_be_cut(
    tmp_path: Path, capsys: Any
) -> None:
    """The steps after a swap read the old table and bring back into the live one the rows
    each delete it took since removed, and only `system.mutations` names those: once it may
    have dropped one, the run refuses before the steps, and `--history-checked`, with each
    such delete run again by hand after it, lets them run."""
    swapped = {
        "edges": _table(tr.Layout("k, author", ""), 5),
        "edges_pre_rebuild": _table(tr.Layout("k", ""), 5),
    }
    swapped["edges"]["mutations"] = [(_ERASED_AGAIN, 1)]
    ch = _CH(EDGES_COLS, **swapped)
    ch.keep = 1
    argv = [*_stepped(tmp_path), "--yes"]
    assert tool.main(argv, ch=ch) == tool.REFUSED and ch.commands == []
    out = capsys.readouterr().out
    assert "REFUSED: loom.edges lists 1 finished mutation(s)" in out
    by_hand = tool._notes_once(_moved("edges") + _STEPS_BY_HAND)
    step = _next(out)
    # What the swap leaves follows, its `--yes` with the flag; no rollback takes it.
    assert step.startswith(by_hand + "swapped: ")
    assert "`python -P -m scripts.ops.table_rebuild --table edges --history-checked --yes`" in step
    assert "--rollback --yes` undoes it" in step and "--rollback --history-checked" not in step
    assert step.endswith("take this step before one runs")
    assert tool.main([*argv, "--history-checked"], ch=ch) == tool.TOUCHED
    assert ch.commands == [STEP_AFTER_SWAP]
    step = _next(capsys.readouterr().out)
    assert re.findall(r"run `([^`]+)`", step) == [
        f"ALTER TABLE loom.edges {tool.mutation_body(_ERASED_AGAIN)}"
    ]
    # The run that ran the steps names what to run by hand, and no `--yes` again; the run
    # it names first says what running a delete again does.
    assert by_hand.replace(tool._AGAIN, "") in step and "--yes`, which" not in step
    assert "--rollback --history-checked" not in step


@pytest.mark.parametrize("stepped", [True, False], ids=["steps", "no-steps"])
def test_a_run_interrupted_in_its_check_after_the_exchange_names_the_run_that_makes_it(
    stepped: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """A run interrupted after its exchange and before its check returned has not compared
    the two tables: its next step names the `--yes` that makes the check, after the steps
    again on a table that has them."""
    if stepped:
        live, argv = "edges", _stepped(tmp_path)
        ch = _CH(EDGES_COLS, edges=_table(tr.Layout("k", ""), 5))
    else:
        live = "code_test_facets"
        argv = ["--table", live, "--settle-s", "0", "--migrations-dir", REBUILD_FIXTURE]
        ch = _CH(**{live: _table(OLD, 5)})
    real = tool.Rebuild.data_mutations

    def data_mutations(job: tool.Rebuild, name: str, since: Any = None) -> Any:
        if any(c.startswith("EXCHANGE") for c in ch.commands):
            raise tr.Interrupted("SIGTERM")
        return real(job, name, since)

    monkeypatch.setattr(tool.Rebuild, "data_mutations", data_mutations)
    assert tool.main([*argv, "--yes"], ch=ch) == tr.INTERRUPTED
    step = _next(capsys.readouterr().out)
    again = (
        f"runs the steps on the old layout again, reading loom.{live}_pre_rebuild, and "
        if stepped
        else ""
    )
    assert (
        f"a run interrupted after its exchange, before its check, is finished first by "
        f"`python -P -m scripts.ops.table_rebuild --table {live} --yes`, which {again}checks "
        f"for a delete loom.{live}_pre_rebuild took that loom.{live} lacks"
    ) in step
    # Without steps the run again by hand follows, from the run's `swap:` line, once.
    assert step.count("run again on") == (0 if stepped else 1)
    assert stepped or f"lacks; {_then_rerun(live)}" in step


def test_a_rollback_interrupted_before_its_exchange_keeps_its_history_flag(
    monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """A `--history-checked` rollback stopped before its exchange names itself again with
    the flag and the time its check by hand covers to, this run's start: without it the
    rerun refuses on the same cut history."""
    ch = _CH(**_rolled_back_tables())

    def stop(*_: Any) -> None:
        raise tr.Interrupted("SIGTERM")

    monkeypatch.setattr(tr, "flush_before_exchange", stop)
    assert _run(ch, "--rollback", "--history-checked", "--yes") == tr.INTERRUPTED
    assert f"swapped: {_ROLLBACK} --history-checked {_STARTED} --yes` undoes it" in _next(
        capsys.readouterr().out
    )


class _StopAtStart(_CH):
    """A signal at the run's first read of the server's clock."""

    def query(self, sql: str, parameters: Any = None, settings: Any = None) -> _Result:
        if sql.startswith("SELECT formatDateTime(now(), "):
            raise tr.Interrupted("signal 15")
        return super().query(sql, parameters, settings)


def test_a_rollback_stopped_before_it_read_its_start_names_no_flag(capsys: Any) -> None:
    """A rollback given `--history-checked` bare that a signal stops before it reads its
    start knows no time the check by hand covers to: it names itself again without the flag,
    whose bare form would vouch for a check until the next run's start."""
    ch = _StopAtStart(**_rolled_back_tables())
    assert _run(ch, "--rollback", "--history-checked", "--yes") == tr.INTERRUPTED
    step = _next(capsys.readouterr().out)
    assert f"swapped: {_ROLLBACK} --yes` undoes it" in step and "--history-checked" not in step


def test_a_rollback_given_a_time_stopped_before_it_read_its_start_keeps_the_time(
    capsys: Any,
) -> None:
    """A rollback given `--history-checked <TIME>` that a signal stops before it reads its
    start names itself again with that time, to which the check by hand covers."""
    ch = _StopAtStart(**_rolled_back_tables())
    flag = "2000-01-31T23:59:59Z"
    assert _run(ch, "--rollback", "--history-checked", flag, "--yes") == tr.INTERRUPTED
    step = _next(capsys.readouterr().out)
    assert f"swapped: {_ROLLBACK} --history-checked {flag} --yes` undoes it" in step


@pytest.mark.parametrize("stepped", [True, False], ids=["steps", "no-steps"])
def test_a_dry_run_on_a_swapped_table_names_the_yes_only_for_steps_left_to_run(
    stepped: bool, tmp_path: Path, capsys: Any
) -> None:
    """A dry run makes the check after a swap, which reads only, and runs no step: with
    steps its next step names the `--yes` that runs them, without them nothing is left."""
    if stepped:
        live, argv = "edges", _stepped(tmp_path)
        ch = _CH(
            EDGES_COLS,
            edges=_table(tr.Layout("k, author", ""), 5),
            edges_pre_rebuild=_table(tr.Layout("k", ""), 5),
        )
    else:
        live = "code_test_facets"
        argv = ["--table", live, "--settle-s", "0", "--migrations-dir", REBUILD_FIXTURE]
        ch = _CH(**{live: _table(NEW, 5), f"{live}_pre_rebuild": _table(OLD, 5)})
    assert tool.main([*argv, "--dry-run"], ch=ch) == tool.OK and ch.commands == []
    step = _next(capsys.readouterr().out)
    assert (f"--table {live} --yes`, which runs the steps" in step) == stepped
    if not stepped:
        # Nothing is left to `--yes`; a run interrupted before its check leaves its rerun.
        assert "--yes`, which" not in step
        assert step.startswith(tool._notes_once(_moved(live) + _rerun_live(live)) + "swapped: ")
        # The query log's note is in full once; each later mention refers to it.
        assert step.count(tool._QUERY_LOG) == 1
        assert "(the query log, as above)" in step


@pytest.mark.parametrize("done", [1, 0], ids=["finished", "running"])
def test_a_dry_run_names_no_delete_on_the_live_table_before_the_steps_run(
    done: int, tmp_path: Path, capsys: Any
) -> None:
    """A dry run on a swapped table with steps runs none, so it makes no check: a delete the
    old table took and the live table lacks, named now, would run on the live table before
    the steps of the `--yes` its next step names bring rows from the old table back, and
    that run's check would name it again after them. The `--yes` runs the steps, then names
    it."""
    ch = _CH(
        EDGES_COLS,
        edges=_table(tr.Layout("k, author", ""), 5),
        edges_pre_rebuild=_table(tr.Layout("k", ""), 5),
    )
    ch.t["edges_pre_rebuild"]["mutations"] = [(_ERASED, done)]
    assert tool.main([*_stepped(tmp_path), "--dry-run"], ch=ch) == tool.OK and ch.commands == []
    step = _next(capsys.readouterr().out)
    assert "ALTER TABLE loom.edges " not in step
    assert "--table edges --yes`, which runs the steps" in step
    assert tool.main([*_stepped(tmp_path), "--yes"], ch=ch) == tool.TOUCHED
    assert any(c.startswith("INSERT INTO loom.edges ") for c in ch.commands)  # the steps
    assert _next(capsys.readouterr().out).startswith(f"run `ALTER TABLE loom.edges {_RAN}`")


def test_a_rollback_of_a_table_with_steps_names_no_forward_run(tmp_path: Path, capsys: Any) -> None:
    """A rollback that refuses before its exchange names what the swap leaves, and not the
    `--yes` that would run the steps of the forward run again."""
    ch = _CH(
        EDGES_COLS,
        edges=_table(tr.Layout("k, author", ""), 5),
        edges_pre_rebuild=_table(tr.Layout("k", ""), 5),
    )
    argv = [*_stepped(tmp_path), "--rollback", "--since", "3", "--yes"]
    assert tool.main(argv, ch=ch) == tool.REFUSED and ch.commands == []
    step = _next(capsys.readouterr().out)
    assert "--table edges --rollback --yes` undoes it" in step
    assert "--table edges --yes`" not in step


def test_a_table_with_no_version_column_is_refused(tmp_path: Path) -> None:
    (tmp_path / "001_t.sql").write_text(
        "-- loom: rebuild-if-empty t\nCREATE TABLE loom.t\n(\n    `k` String\n)\n"
        "ENGINE = ReplacingMergeTree\nORDER BY (k);\n"
    )
    ch = _CH([("k", "String", "", "", "")], t=_table(tr.Layout("tuple()", ""), 5))
    argv = ["--table", "t", "--migrations-dir", str(tmp_path), "--yes"]
    assert tool.main(argv, ch=ch) == tool.REFUSED and ch.commands == []


def test_rollback_and_drop_need_yes_and_check_their_result() -> None:
    ch = _CH(code_test_facets=_table(NEW, 5), code_test_facets_pre_rebuild=_table(OLD, 5))
    assert _run(ch, "--rollback") == tool.UNCONFIRMED and ch.commands == []
    assert _run(ch, "--rollback", "--yes") == tool.OK
    assert ch.t["code_test_facets"]["layout"] == OLD
    assert _run(ch, "--drop-pre-rebuild") == tool.UNCONFIRMED
    assert _run(ch, "--drop-pre-rebuild", "--yes") == tool.OK
    assert "code_test_facets_pre_rebuild" not in ch.t


def _next(out: str) -> str:
    return str(json.loads(out.rsplit("summary ", 1)[1])["next"])


def test_a_successful_rebuild_names_its_next_step_and_a_rollback_names_none(
    capsys: Any,
) -> None:
    """The swap leaves the rollback copy to keep or drop, so a successful rebuild names
    both; a table already on the target layout says so; a successful rollback or drop
    leaves nothing to do."""
    ch = _CH(code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == tool.OK
    step = _next(capsys.readouterr().out)
    assert "--rollback --yes" in step and "--drop-pre-rebuild --yes" in step
    # The run that swapped ran both deltas: the drop is not held to a condition.
    assert "before its post-swap delta copies" not in step and "once the run that" not in step
    assert _run(ch, "--rollback", "--yes") == tool.OK
    assert _next(capsys.readouterr().out) == ""
    assert _run(ch, "--drop-pre-rebuild", "--yes") == tool.OK
    assert _next(capsys.readouterr().out) == ""
    ch = _CH(code_test_facets=_table(NEW, 5))
    assert _run(ch, "--yes") == tool.OK
    assert "nothing to do" in _next(capsys.readouterr().out)


def test_a_run_stopped_before_its_post_swap_deltas_names_the_rollback_first(
    capsys: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rows written in the seconds around the exchange may be in the old table alone until
    the post-swap delta copies ran, and which parts those copied is the swapping run's to
    know: a run stopped between the exchange and them names the rollback before the drop,
    and a later run's report keeps the drop to a run that logged both deltas."""
    copies = tool.Rebuild.copy_new

    def stopped(self: Any, src: str, dst: str) -> int:
        if src.endswith(tr.PRE_SUFFIX):
            raise tr.Interrupted("SIGTERM")
        return copies(self, src, dst)

    monkeypatch.setattr(tool.Rebuild, "copy_new", stopped)
    ch = _CH(code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == tr.INTERRUPTED
    _rollback_first(_next(capsys.readouterr().out))
    later = tool.Rebuild(
        ch, tool.parse(["--table", "code_test_facets", "--migrations-dir", REBUILD_FIXTURE])
    ).report_state()
    assert "--drop-pre-rebuild --yes" in later
    assert "once the run that swapped logged both `post-swap delta rows:` lines" in later


def _rollback_first(step: str) -> None:
    """The next step of a run stopped before its post-swap deltas: the rollback, then the
    drop of the new-layout copy, then a new run."""
    assert "before its post-swap delta copies" in step
    order = [step.index(f"{flags}`") for flags in ("--rollback --yes", "--drop-pre-rebuild --yes")]
    assert order == sorted(order) and " --yes` copies again. An erasure does not clear" in step


def test_a_signal_held_over_the_exchange_names_the_rollback_first(capsys: Any) -> None:
    """A signal during the exchange is raised once the pair is done, before the run's first
    post-swap delta copy."""

    class _Signalled(_CH):
        def command(self, stmt: str, parameters: Any = None, settings: Any = None) -> None:
            super().command(stmt, parameters, settings)
            if stmt.startswith("EXCHANGE TABLES"):
                os.kill(os.getpid(), signal.SIGTERM)

    assert _run(_Signalled(code_test_facets=_table(OLD, 5)), "--yes") == tr.INTERRUPTED
    _rollback_first(_next(capsys.readouterr().out))


def _copies_back(ch: _CH) -> list[str]:
    return [c for c in ch.commands if c.startswith("INSERT INTO loom.code_test_facets ")]


class _Stopped(_CH):
    """A signal at the `at`-th statement that starts with `stmt`, while `stop` holds."""

    def __init__(self, stmt: str, at: int = 1, **tables: dict[str, Any]) -> None:
        super().__init__(**tables)
        self.stmt, self.at, self.stop = stmt, at, True

    def command(self, stmt: str, parameters: Any = None, settings: Any = None) -> None:
        if self.stop and stmt.startswith(self.stmt):
            self.at -= 1
            if not self.at:
                raise tr.Interrupted("signal 15")
        super().command(stmt, parameters, settings)


class _MergesFail(_CH):
    """`SYSTEM START MERGES` fails, not by a signal, while `fail` holds."""

    def __init__(self, **tables: dict[str, Any]) -> None:
        super().__init__(**tables)
        self.fail = True

    def command(self, stmt: str, parameters: Any = None, settings: Any = None) -> None:
        if self.fail and stmt.startswith("SYSTEM START MERGES"):
            raise RuntimeError("Code: 999. Keeper unavailable")
        super().command(stmt, parameters, settings)


def _rolled_back_tables() -> dict[str, dict[str, Any]]:
    return {
        "code_test_facets": _table(NEW, 5),
        "code_test_facets_pre_rebuild": _table(OLD, 3),
    }


@pytest.mark.parametrize(
    ("stmt", "at"),
    [
        ("SYSTEM START MERGES", 1),
        ("INSERT INTO loom.code_test_facets ", 1),
        ("INSERT INTO loom.code_test_facets ", 2),
    ],
)
def test_a_rollback_stopped_before_it_finished_names_its_resume(
    stmt: str, at: int, capsys: Any
) -> None:
    """The copies back bring the rows written to the new layout since the swap: a rollback
    stopped anywhere between its exchange and `ROLLED BACK:` names `--since` with the
    version it read before the exchange, before the drop."""
    ch = _Stopped(stmt, at, **_rolled_back_tables())
    assert _run(ch, "--rollback", "--yes") == tr.INTERRUPTED
    step = _next(capsys.readouterr().out)
    assert "stopped before `ROLLED BACK:`" in step and "before an erasure runs" in step
    order = [step.index(f) for f in ("--rollback --since 3 --yes`", "--drop-pre-rebuild --yes`")]
    assert order == sorted(order)
    assert ch.t["code_test_facets"]["layout"] == OLD


def test_a_rollback_stopped_after_its_exchange_is_finished_from_its_version(
    capsys: Any,
) -> None:
    """Only the rollback's log shows whether it finished: `--rollback` again refuses a second
    exchange, a later report holds the drop to a logged `ROLLED BACK:`, and `--since`
    starts the merges and copies back once from that version, without exchanging."""
    ch = _Stopped("INSERT INTO loom.code_test_facets ", 1, **_rolled_back_tables())
    assert _run(ch, "--rollback", "--yes") == tr.INTERRUPTED
    capsys.readouterr()
    ch.stop, ch.commands, ch.parameters = False, [], []
    assert _run(ch, "--rollback", "--yes") == tool.REFUSED and ch.commands == []
    later = _next(capsys.readouterr().out)
    assert "once the rollback logged `ROLLED BACK:`" in later
    assert "--rollback --since <v> --yes`" in later
    assert "<v> from its `rollback:` line" in later
    assert _run(ch, "--rollback", "--since", "3") == tool.UNCONFIRMED and ch.commands == []
    assert _run(ch, "--rollback", "--since", "3", "--yes") == tool.OK
    out = capsys.readouterr().out
    assert "rows copied back: 5" in out and "ROLLED BACK:" in out
    assert not any(c.startswith(("EXCHANGE", "SYSTEM FLUSH")) for c in ch.commands)
    assert ch.commands[0] == "SYSTEM START MERGES loom.code_test_facets"
    copies = _copies_back(ch)
    assert len(copies) == 1 and ch.parameters[ch.commands.index(copies[0])] == {"v": 3}
    assert ch.t["code_test_facets"]["layout"] == OLD


def test_the_copy_back_takes_the_rows_from_the_old_tables_version_at_the_exchange(
    capsys: Any,
) -> None:
    """The version is read before the exchange, the async queue is flushed just before it,
    and the merges start right after it, ahead of the two copies back."""
    ch = _CH(**_rolled_back_tables())
    assert _run(ch, "--rollback", "--yes") == tool.OK
    assert "rows at version 3 or later" in capsys.readouterr().out
    first = ch.commands.index(
        "EXCHANGE TABLES loom.code_test_facets AND loom.code_test_facets_pre_rebuild"
    )
    assert ch.commands[first - 1].startswith("SYSTEM FLUSH ASYNC INSERT QUEUE")
    assert ch.commands[first + 1] == "SYSTEM START MERGES loom.code_test_facets"
    copies = _copies_back(ch)
    assert ch.commands[first + 2 :] == copies and len(copies) == 2
    for c in copies:
        assert "FROM loom.code_test_facets_pre_rebuild WHERE toUInt64(`version`) >= {v:UInt64}" in c
        assert ch.parameters[ch.commands.index(c)] == {"v": 3}


def test_a_rollback_copies_back_the_keys_its_copy_holds_newer(capsys: Any) -> None:
    """A key the copy holds newer than the live table comes back after the floor copies,
    bound by its columns' types in as many INSERTs as one form field each carries; the
    rollback reads again and logs `ROLLED BACK:` once none is left."""
    ch = _CH(**_rolled_back_tables())
    wide = "x" * (FIELD_BYTES // 2)
    newer = [("o", "n", wide), ("o", "n", wide + "y"), ("o", "n", "it's")]
    ch.newer = list(newer)
    assert _run(ch, "--rollback", "--yes") == tool.OK
    out = capsys.readouterr().out
    assert "keys the copy held newer, copied back: 3 (6 rows)" in out
    assert "ROLLED BACK:" in out
    # Two floor copies of the copy's 5 rows, and the 6 rows of the keys.
    assert json.loads(out.rsplit("summary ", 1)[1])["rows_copied"] == 16
    floor, *by_key = _copies_back(ch)[1:]
    assert ">= {v:UInt64}" in floor and len(by_key) == 2
    bound = (
        "FROM loom.code_test_facets_pre_rebuild WHERE "
        "tuple(org, namespace, name) IN {keys:Array(Tuple(String, String, String))}"
    )
    assert all(c.endswith(bound) for c in by_key)
    assert [c for c in ch.inserted_by_query if c in by_key] == by_key
    sent = [ch.parameters[i] for i, c in enumerate(ch.commands) if c in by_key]
    assert sent == [{"keys": newer[:1]}, {"keys": newer[1:]}]


def test_a_rollback_names_at_most_a_hundred_partitions_to_an_insert(capsys: Any) -> None:
    """The old layout partitioned: each copy back reads the partitions its rows reach under
    the old layout's key and names at most 100 of them to an INSERT."""
    old = tr.Layout(OLD.sorting_key, "(org, namespace)")
    ch = _CH(code_test_facets=_table(NEW, 5), code_test_facets_pre_rebuild=_table(old, 3))
    ch.partitions, ch.newer = 150, [("o", "n", "k")]
    assert _run(ch, "--rollback", "--yes") == tool.OK
    assert "ROLLED BACK: loom" in capsys.readouterr().out
    _assert_split(ch, reads=3)  # two floor passes and the key's copy


def _assert_split(ch: _CH, reads: int) -> None:
    """Each copy back read the partitions under the old layout's key, `(org, namespace)`,
    and bound 100, then 50, of the 150 to its INSERTs."""
    part = "toString((org, namespace))"
    assert len([q for q in ch.queries if q.startswith(f"SELECT DISTINCT {part} FROM")]) == reads
    at = [i for i, c in enumerate(ch.commands) if c in _copies_back(ch)]
    assert len(at) == 2 * reads
    assert all(f"AND has({{parts:Array(String)}}, {part})" in ch.commands[i] for i in at)
    assert [len(ch.parameters[i]["parts"]) for i in at] == [100, 50] * reads


def test_a_resumed_rollback_names_at_most_a_hundred_partitions_to_an_insert(
    capsys: Any,
) -> None:
    """On a `--since` resume the old layout is the live table: its key splits the copy."""
    old = tr.Layout(OLD.sorting_key, "(org, namespace)")
    ch = _CH(code_test_facets=_table(old, 5), code_test_facets_pre_rebuild=_table(NEW, 3))
    ch.partitions, ch.newer = 150, [("o", "n", "k")]
    assert _run(ch, "--rollback", "--since", "3", "--yes") == tool.OK
    assert "ROLLED BACK: loom" in capsys.readouterr().out
    _assert_split(ch, reads=2)  # one floor pass and the key's copy


def test_a_rollback_whose_copy_still_holds_a_newer_key_keeps_it(capsys: Any) -> None:
    ch = _CH(**_rolled_back_tables())
    ch.newer, ch.newer_stays = [("o", "n", "x")], True
    assert _run(ch, "--rollback", "--yes") == tool.POSTCONDITION
    out = capsys.readouterr().out
    assert "still holds 1 key(s) at a newer version" in out and "ROLLED BACK: loom" not in out
    assert "stopped before `ROLLED BACK:`" in _next(out)
    # The keys left are counted on the server, not read back.
    assert [q for q in ch.queries if "in_copy" in q][-1].startswith("SELECT count()")
    # Its resume keeps the override this run was given, after the merges start it lacks.
    ch = _MergesFail(**_rolled_back_tables())
    ch.newer, ch.newer_stays = [("o", "n", "x")], True
    assert _run(ch, "--rollback", "--history-checked", "--yes") == tool.POSTCONDITION
    step = _next(capsys.readouterr().out)
    assert step.startswith("run `SYSTEM START MERGES loom.code_test_facets`; the rollback stopped")
    assert (
        f"{_ROLLBACK} --since 3 --history-checked {_STARTED} --yes`, before an erasure runs" in step
    )


@pytest.mark.parametrize("flags", [[], ["--since", "3"]])
def test_a_rollback_refuses_while_the_two_tables_differ_on_a_column(
    flags: list[str], capsys: Any
) -> None:
    """An ALTER after the swap reaches the live table alone, and the application writes
    what it added: the rollback refuses before its exchange or its resumed copy."""
    tables = _rolled_back_tables()
    if flags:  # exchanged: the old layout live
        tables = {
            "code_test_facets": tables["code_test_facets_pre_rebuild"],
            "code_test_facets_pre_rebuild": tables["code_test_facets"],
        }
    tables["code_test_facets"]["cols"] = [*COLS, ("added", "String", "", "", "")]
    ch = _CH(**tables)
    assert _run(ch, "--rollback", *flags, "--yes") == tool.REFUSED and ch.commands == []
    out = capsys.readouterr().out
    assert "differ on columns ['added']: an ALTER" in out
    # The release's own file is undone from a backup; an operator's ALTER is run again. The
    # next step says the same, not the rollback that refused, and only it does.
    step = _next(out)
    assert "restore a backup taken before the upgrade" in step
    (refused,) = [line for line in out.splitlines() if "REFUSED:" in line]
    assert "restore a backup" not in refused
    again = " --since 3" if flags else ""
    # Whichever table took the ALTER, the one the comparison starts from may have: the step
    # asks for the check by hand and the rollback with `--history-checked`.
    assert step.endswith(
        "run it on the other first. An ALTER moves a table's metadata time, from which the "
        "rollback compares the old table's deletes, so then check by hand that each delete or "
        f"update since {_CHECKS_FROM} is on both loom.code_test_facets and "
        f"loom.code_test_facets_pre_rebuild ({tool._QUERY_LOG}; run on one what it lacks), and "
        f"run {_ROLLBACK}{again} "
        "--history-checked --yes` before an erasure runs"
    )
    assert _run(ch, "--rollback", *flags, "--history-checked", "--yes") == tool.REFUSED
    assert "--history-checked --yes` before an erasure runs" in _next(capsys.readouterr().out)
    # The ALTER run on the other table: before the exchange that is the old layout, whose
    # moved metadata time the rerun refuses on; the step's `--history-checked` rolls back.
    other = "code_test_facets_pre_rebuild"
    ch.t[other]["cols"] = list(ch.t["code_test_facets"]["cols"])
    ch.t[other]["meta"] = "2000-01-01 00:00:09"
    if not flags:
        assert _run(ch, "--rollback", "--yes") == tool.REFUSED and ch.commands == []
        out = capsys.readouterr().out
        assert f"loom.{other} was altered after {_at(0)}" in out
    assert _run(ch, "--rollback", *flags, "--history-checked", "--yes") == tool.OK


_ROLLBACK = "`python -P -m scripts.ops.table_rebuild --table code_test_facets --rollback"


def _exchanged(tables: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The two tables as a rollback's exchange leaves them: the old layout live."""
    return {
        "code_test_facets": tables["code_test_facets_pre_rebuild"],
        "code_test_facets_pre_rebuild": tables["code_test_facets"],
    }


# `_ERASED` as a statement runs it, its tag kept.
@pytest.mark.parametrize(
    ("flags", "at", "by_update"),
    [([], 1, False), ([], 2, False), ([], 3, False), ([], 2, True), (["--since", "3"], 1, False)],
    ids=["floor", "keys", "end", "update", "resumed"],
)
def test_a_delete_after_the_rollback_s_exchange_stops_it_before_its_next_copy(
    flags: list[str], at: int, by_update: bool, capsys: Any
) -> None:
    """An erasure's delete or an update reaches the live table, the old layout after the
    exchange, and not the copy the copies back read: once one shows, after a floor copy,
    after the keys' copy, or with keys left after it, the rollback copies nothing more and
    names the statements that put the delete on the copy and on the live table again."""
    tables = _rolled_back_tables()
    ch = _CH(**(_exchanged(tables) if flags else tables))
    # A key the copy alone holds after the last copy: what an erasure there leaves.
    ch.newer, ch.newer_stays = [("o", "n", "x")], at == 3
    ch.mutate_at, ch.by_update = at, by_update
    assert _run(ch, "--rollback", *flags, "--yes") == tool.TOUCHED
    out = capsys.readouterr().out
    assert len(_copies_back(ch)) == at and "ROLLED BACK:" not in out
    assert "POSTCONDITION" not in out
    step = _next(out)
    if by_update:
        assert "a lightweight update reached loom.code_test_facets since the exchange" in out
        assert step.startswith(
            "run on loom.code_test_facets_pre_rebuild the lightweight UPDATE "
            f"loom.code_test_facets took ({tool._QUERY_LOG}); wait until"
        )
    else:
        assert (
            "STOPPED: 1 delete(s) or update(s) ran on loom.code_test_facets and not on "
            "loom.code_test_facets_pre_rebuild"
        ) in out
        assert step.startswith(
            f"run `ALTER TABLE loom.code_test_facets_pre_rebuild {_RAN}`; "
            f"run `ALTER TABLE loom.code_test_facets {_RAN}`{_AGAIN}"
        )
    assert "table = 'code_test_facets_pre_rebuild' AND NOT is_done" in step
    assert step.endswith(f"{_ROLLBACK} --since 3 --yes` before an erasure runs")


def test_the_statements_a_next_step_names_name_the_configured_database(
    monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """The tool's own statements say `loom.`, which its client maps to the configured
    database; a statement it names for the operator to run names that database itself, so
    on a service that holds a second schema it reaches this deployment's table."""
    from server.settings import settings

    monkeypatch.setattr(settings, "ch_database", "loom_b")
    tables = _rolled_back_tables()
    tables["code_test_facets"]["mutations"] = [(_ERASED, 1)]
    ch = _CH(**tables)
    assert _run(ch, "--rollback", "--yes") == tool.REFUSED and _writes(ch) == []
    step = _next(capsys.readouterr().out)
    assert step.startswith(f"run `ALTER TABLE loom_b.code_test_facets_pre_rebuild {_RAN}`")
    assert "WHERE database = 'loom_b' AND table = 'code_test_facets' AND NOT is_done" in step
    assert "`ALTER TABLE loom." not in step
    # A rollback whose merges did not start names the start.
    ch = _MergesFail(**_rolled_back_tables())
    assert _run(ch, "--rollback", "--yes") == tool.POSTCONDITION
    assert _next(capsys.readouterr().out).startswith(
        "run `SYSTEM START MERGES loom_b.code_test_facets`; then "
    )
    # An instruction to run a statement on a table names the database the statement does,
    # in the next step and in the reason before it.
    ch = _CH(**_rolled_back_tables())
    ch.mutate_at, ch.by_update = 1, True
    assert _run(ch, "--rollback", "--yes") == tool.TOUCHED
    out = capsys.readouterr().out
    assert "run its UPDATE on loom_b.code_test_facets_pre_rebuild too" in out
    assert _next(out).startswith(
        "run on loom_b.code_test_facets_pre_rebuild the lightweight UPDATE "
        "loom_b.code_test_facets took"
    )
    ch = _ErasedAtExchange([], [], patch=True, code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == tool.TOUCHED
    out = capsys.readouterr().out
    assert "run its UPDATE on loom_b.code_test_facets too" in out
    assert "run its UPDATE on loom_b.code_test_facets again" in out
    # A swap that missed a delete the old table took names it for the live table.
    ch = _ErasedAtExchange([(_ERASED, 1)], [], code_test_facets=_table(OLD, 5))
    with monkeypatch.context() as m:
        m.setattr(tool.Rebuild, "check_swapped", lambda job: tool.POSTCONDITION)
        assert _run(ch, "--yes") == tool.POSTCONDITION
    assert _next(capsys.readouterr().out).startswith(
        f"run `ALTER TABLE loom_b.code_test_facets {_RAN}`"
    )
    # A resume whose live listing may be cut asks for each delete the live table may lack.
    ch = _CH(code_test_facets=_table(NEW, 5), code_test_facets_pre_rebuild=_table(OLD, 5))
    ch.t["code_test_facets_pre_rebuild"]["engine_full"] = f"{_KEEPS}100"
    ch.t["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED, 0)]
    ch.t["code_test_facets"]["mutations"] = [("(MATERIALIZE INDEX i)", 1)]
    ch.keep = 1
    assert _run(ch, "--yes") == tool.TOUCHED
    step = _next(capsys.readouterr().out)
    assert f"`ALTER TABLE loom_b.code_test_facets {_RAN}`" in step
    assert "run on loom_b.code_test_facets each of these it did not take" in step
    assert "on both loom_b.code_test_facets and loom_b.code_test_facets_pre_rebuild (" in step
    assert "run again on loom_b.code_test_facets each delete or update it took from" in step
    # The guidance after an exchange whose rename did not run names the rename.
    ch = _CH(code_test_facets=_table(NEW, 5), code_test_facets_rebuild=_table(OLD, 5))
    assert _run(ch, "--dry-run") == tool.OK
    assert (
        "`RENAME TABLE loom_b.code_test_facets_rebuild TO loom_b.code_test_facets_pre_rebuild`"
        in capsys.readouterr().out
    )


def test_a_database_name_that_is_not_plain_is_double_quoted_inside_the_printed_backticks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A next: line wraps each statement in backticks, so a name such as `loom-prod` goes in
    double quotes, which ClickHouse reads as an identifier too."""
    from server.settings import settings

    monkeypatch.setattr(settings, "ch_database", "loom-prod")
    assert tr.statement_db() == '"loom-prod"'
    monkeypatch.setattr(settings, "ch_database", "loom_b")
    assert tr.statement_db() == "loom_b"


def test_a_rollback_refuses_a_delete_the_new_layout_took_and_the_old_one_did_not(
    capsys: Any,
) -> None:
    """An erasure after the swap reaches the new layout alone, and the exchange would bring
    its rows back with the old table: the rollback refuses before it, naming the statement
    for the old table, and goes ahead once that table took it too (accepted while its merges
    are stopped, run once they start). A delete the old table took before the new layout
    was created is no difference, and neither is an erasure that reached both tables, each
    under its own tag."""
    tables = _rolled_back_tables()
    tables["code_test_facets"]["mutations"] = [(_ERASED, 1)]
    tables["code_test_facets_pre_rebuild"]["mutations"] = [("(DELETE WHERE org = 'gone')", 1, 1)]
    ch = _CH(**tables)
    assert _run(ch, "--rollback", "--yes") == tool.REFUSED and _writes(ch) == []
    out = capsys.readouterr().out
    assert "1 delete(s) or update(s) ran on loom.code_test_facets and not on" in out
    step = _next(out)
    assert step.startswith(f"run `ALTER TABLE loom.code_test_facets_pre_rebuild {_RAN}`{_AGAIN}")
    assert step.endswith(f"{_ROLLBACK} --yes` before an erasure runs")
    tables["code_test_facets_pre_rebuild"]["mutations"].append((f"({_RAN})", 0))
    assert _run(ch, "--rollback", "--yes") == tool.OK
    assert "ROLLED BACK:" in capsys.readouterr().out
    tables = _rolled_back_tables()
    tables["code_test_facets"]["mutations"] = [(_ERASED, 1)]
    tables["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED_THERE, 0)]
    assert _run(_CH(**tables), "--rollback", "--yes") == tool.OK


def test_a_rollback_whose_merges_did_not_start_fails_and_names_the_start(capsys: Any) -> None:
    """A delete the old table took while its merges were stopped runs once they start: a
    rollback that could not start them copies back, then fails with the start and its
    resume as the next step, not `ROLLED BACK:`."""
    ch = _MergesFail(**_rolled_back_tables())
    assert _run(ch, "--rollback", "--yes") == tool.POSTCONDITION
    out = capsys.readouterr().out
    assert "ROLLED BACK:" not in out
    assert "the merges of loom.code_test_facets did not start (Code: 999." in out
    start = "run `SYSTEM START MERGES loom.code_test_facets`; then "
    assert _next(out) == f"{start}{_ROLLBACK} --since 3 --yes`"
    ch.fail = False
    assert _run(ch, "--rollback", "--since", "3", "--yes") == tool.OK
    assert "ROLLED BACK:" in capsys.readouterr().out


def test_a_delete_stop_keeps_the_override_and_the_merges_start_the_run_knows(
    capsys: Any,
) -> None:
    """A rollback given `--history-checked` that stops for a delete names its resume with
    the flag, which would refuse again without it; one whose merges did not start names
    their start first, which the delete on the old table waits for."""
    ch = _MergesFail(**_rolled_back_tables())
    # Both tables list one saga's delete, more than the server keeps: a cut history.
    ch.keep, ch.mutate_at, ch.erased = 1, 1, _ERASED_AGAIN
    ch.t["code_test_facets"]["mutations"] = [(_ERASED, 1)]
    ch.t["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED_THERE, 1)]
    assert _run(ch, "--rollback", "--history-checked", "--yes") == tool.TOUCHED
    step = _next(capsys.readouterr().out)
    body = tool.mutation_body(_ERASED_AGAIN)
    assert step.startswith(
        "run `SYSTEM START MERGES loom.code_test_facets`; run each of these "
        "loom.code_test_facets_pre_rebuild did not take, which its listing may no longer name "
        f"(it took one when {tool._TAKEN}): `ALTER TABLE loom.code_test_facets_pre_rebuild "
        f"{body}` then `ALTER TABLE loom.code_test_facets {body}`{tool._AGAIN}; wait"
    )
    checked = f"--history-checked {_STARTED}"
    assert step.endswith(f"{_ROLLBACK} --since 3 {checked} --yes` before an erasure runs")
    assert "MERGES loom.code_test_facets` (a delete" not in step


@pytest.mark.parametrize(("again", "code"), [(_ERASED_AGAIN, tool.TOUCHED), (_ERASED, tool.OK)])
def test_a_later_erasure_of_the_same_rows_is_not_the_one_both_tables_took(
    again: str, code: int, capsys: Any
) -> None:
    """Both tables took one saga's delete of namespace `n`, and the application writes `n`
    again. After the first copy back, a second erasure of `n` reaches the live table alone:
    its saga tells it from the first, so the rollback stops before the copy that would bring
    those rows back. The first saga's step run again is the same delete."""
    tables = _rolled_back_tables()
    tables["code_test_facets"]["mutations"] = [(_ERASED, 1)]
    tables["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED_THERE, 1)]
    ch = _CH(**tables)
    ch.mutate_at, ch.erased = 1, again
    assert _run(ch, "--rollback", "--yes") == code
    if code == tool.TOUCHED:
        assert len(_copies_back(ch)) == 1
        statement = "ALTER TABLE loom.code_test_facets_pre_rebuild DELETE WHERE (namespace = 'n')"
        assert f"run `{statement} AND ('erasure:s2:ccc333'" in _next(capsys.readouterr().out)


@pytest.mark.parametrize("flags", [[], ["--since", "3"]], ids=["fresh", "resumed"])
def test_a_delete_on_the_old_table_alone_runs_on_the_new_layout_and_after_an_exchange_again(
    flags: list[str], capsys: Any
) -> None:
    """A delete the old table took after the new layout's creation and the new layout did
    not: before the exchange, as the forward run's last seconds leave one, it is run on the
    new layout. A resume finds one on the live table, the old layout, that landed while a
    stopped copy back was still writing: it is run on the copy and on the live table again,
    for the rows that copy wrote after it."""
    tables = _rolled_back_tables()
    tables["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED, 1)]
    ch = _CH(**(_exchanged(tables) if flags else tables))
    assert _run(ch, "--rollback", *flags, "--yes") == tool.REFUSED and _writes(ch) == []
    out = capsys.readouterr().out
    old, new = ("code_test_facets", "code_test_facets_pre_rebuild")[:: 1 if flags else -1]
    assert f"1 delete(s) or update(s) ran on loom.{old} and not on loom.{new}" in out
    assert "nothing is copied" in out
    run = [f"run `ALTER TABLE loom.{new} {_RAN}`"]
    if flags:
        run.append(f"run `ALTER TABLE loom.{old} {_RAN}`")
    step = _next(out)
    assert step.startswith("; ".join(run) + _AGAIN)
    assert f"table = '{new}' AND NOT is_done" in step
    assert step.endswith(
        f"{_ROLLBACK}{' --since 3' if flags else ''} --yes` before an erasure runs"
    )


_DROP = "`python -P -m scripts.ops.table_rebuild --table code_test_facets --drop-pre-rebuild"


def _unfinished(flags: str = "") -> str:
    """How a drop's next step starts after a rollback's exchange: the rollback's resume, for
    a rollback that did not log `ROLLED BACK:`."""
    return (
        "if the rollback did not log `ROLLED BACK:`, finish it before an erasure runs with "
        f"{_ROLLBACK} --since <v>{flags} --yes` (<v> from its `rollback:` line), run the "
        f"statements its `next:` line names if it refuses or stops, then {_DROP}{flags} --yes`; "
        "if it did"
    )


def _dropped(ch: _CH) -> bool:
    return any(c.startswith("DROP") for c in ch.commands)


def test_a_drop_after_a_rollback_keeps_the_copy_while_it_holds_a_key_the_live_table_lacks(
    capsys: Any,
) -> None:
    """A rollback stopped between its exchange and `ROLLED BACK:` leaves the rows written
    since the swap in the new-layout copy alone: the drop counts the old keys the copy
    holds newer, or the live table lacks, and keeps the copy while there is one. Its next
    step names the rollback's resume for a rollback that did not log `ROLLED BACK:`; after
    one that did, the live table lost those keys since, which the resume would bring back,
    so it names the check by hand and the drop by hand instead. Once none is left, the drop
    goes ahead."""
    ch = _CH(**_exchanged(_rolled_back_tables()))
    ch.newer = [("o", "n", "x")]
    assert _run(ch, "--drop-pre-rebuild", "--yes") == tool.REFUSED
    out = capsys.readouterr().out
    assert not _dropped(ch) and "code_test_facets_pre_rebuild" in ch.t
    assert (
        "REFUSED: loom.code_test_facets_pre_rebuild holds 1 key(s) at a newer version than "
        "loom.code_test_facets, or that it lacks: a rollback that did not log `ROLLED BACK:` "
        "has not copied them back, and after one that did the live table lost them since"
    ) in out
    step = _next(out)
    assert step.startswith(f"{_unfinished()}, the live table lost those keys since")
    assert "finishing the rollback would bring them back: check by hand" in step
    assert step.endswith("`DROP TABLE loom.code_test_facets_pre_rebuild SYNC`")
    ch.newer = []
    assert _run(ch, "--drop-pre-rebuild", "--yes") == tool.OK
    assert _dropped(ch) and "code_test_facets_pre_rebuild" not in ch.t


def test_a_drop_after_a_rollback_keeps_the_copy_while_one_table_alone_took_a_delete(
    capsys: Any,
) -> None:
    """An erasure after the rollback's exchange reaches the live table, the old layout,
    alone, and the copy's listing would be the only record that it lacks that delete: the
    drop keeps the copy, says so, and names the statement for it. After `ROLLED BACK:` no
    copy back wrote rows after that delete, so the live table is not named to take it
    again; a rollback that did not log it is finished first. Once the copy took it, the
    drop goes ahead. A listing that may be cut keeps the copy until `--history-checked`: the
    next step names the check by hand first, then both commands with the flag, which a
    resume without it would refuse for the same cut."""
    ch = _CH(**_exchanged(_rolled_back_tables()))
    ch.t["code_test_facets"]["mutations"] = [(_ERASED, 1)]
    assert _run(ch, "--drop-pre-rebuild", "--yes") == tool.REFUSED
    out = capsys.readouterr().out
    assert not _dropped(ch)
    assert (
        "1 delete(s) or update(s) ran on loom.code_test_facets and not on "
        "loom.code_test_facets_pre_rebuild: the copy's listing is the record of a delete one "
        "table lacks, which the drop would lose"
    ) in out
    assert "a copy back would bring back" not in out
    step = _next(out)
    assert step.startswith(
        f"{_unfinished()}: run `ALTER TABLE loom.code_test_facets_pre_rebuild {_RAN}`{_AGAIN}"
    )
    assert f"ALTER TABLE loom.code_test_facets {_RAN}" not in step
    assert step.endswith(f"and run it again), then {_DROP} --yes`")
    ch.t["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED_THERE, 1)]
    assert _run(ch, "--drop-pre-rebuild", "--yes") == tool.OK and _dropped(ch)
    # The server keeps one finished mutation of each: either listing may be cut.
    ch = _CH(**_exchanged(_rolled_back_tables()))
    ch.t["code_test_facets"]["mutations"] = [(_ERASED, 1)]
    ch.t["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED_THERE, 1)]
    ch.keep = 1
    assert _run(ch, "--drop-pre-rebuild", "--yes") == tool.REFUSED and not _dropped(ch)
    step = _next(capsys.readouterr().out)
    assert step.startswith(_CHECK)
    flag = " --history-checked"
    assert step.endswith(f"; then {_unfinished(flag)}, {_DROP}{flag} --yes`")
    assert _run(ch, "--drop-pre-rebuild", "--history-checked", "--yes") == tool.OK
    assert _dropped(ch)


def test_a_flagged_rollback_or_drop_names_the_drop_with_the_time_its_check_covered_to(
    capsys: Any,
) -> None:
    """A rollback given `--history-checked` that finishes names the drop with the time its
    check by hand covered to, the time given where it is earlier than the run's start, which
    the drop needs on the same cut listings; a drop given it that a signal stops names itself
    again with that time, not its own start."""
    tables = _rolled_back_tables()
    # Both tables list one saga's delete, more than the server keeps: a cut history.
    tables["code_test_facets"]["mutations"] = [(_ERASED, 1, _at(5))]
    tables["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED_THERE, 1, _at(5))]
    ch = _Stopped("DROP TABLE", **tables)
    ch.keep, ch.clock = 1, iter([_at(20)])
    assert _run(ch, "--rollback", "--history-checked", _at(10), "--yes") == tool.OK
    flag = f" --history-checked {_at(10)}"
    assert f"holds the new one: {_DROP}{flag} --yes` drops it when done" in (
        capsys.readouterr().out
    )
    assert _run(ch, "--drop-pre-rebuild", "--yes") == tool.REFUSED and not _dropped(ch)
    capsys.readouterr()
    ch.clock = iter([_at(30)])
    assert _run(ch, "--drop-pre-rebuild", "--history-checked", _at(10), "--yes") == tr.INTERRUPTED
    assert f"{_DROP}{flag} --yes`" in _next(capsys.readouterr().out)
    ch.stop = False
    assert _run(ch, "--drop-pre-rebuild", "--history-checked", _at(10), "--yes") == tool.OK
    assert _dropped(ch)


def test_a_flagged_drop_of_a_kept_swap_names_the_rollback_without_the_flag(
    capsys: Any,
) -> None:
    """With the new layout live, a drop compares no listing, so a `--history-checked` given
    to it vouches for no check by hand: a signal that stops it names the rollback without
    the flag, whose own check then asks for one where a listing may be cut."""
    ch = _Stopped(
        "DROP TABLE",
        code_test_facets=_table(NEW, 5),
        code_test_facets_pre_rebuild=_table(OLD, 5),
    )
    assert _run(ch, "--drop-pre-rebuild", "--history-checked", "--yes") == tr.INTERRUPTED
    step = _next(capsys.readouterr().out)
    assert f"{_ROLLBACK} --yes` undoes it" in step and "--history-checked" not in step


def test_a_drop_given_a_time_stopped_before_it_read_its_start_keeps_the_time(
    capsys: Any,
) -> None:
    """After a rollback's exchange, a drop given `--history-checked <TIME>` that a signal
    stops before it reads its start names the drop again with that time, to which the check
    by hand covers."""
    ch = _StopAtStart(**_exchanged(_rolled_back_tables()))
    assert _run(ch, "--drop-pre-rebuild", "--history-checked", _at(10), "--yes") == tr.INTERRUPTED
    assert f"{_DROP} --history-checked {_at(10)} --yes`" in _next(capsys.readouterr().out)


def test_a_forward_run_s_flag_reaches_no_rollback_it_names(capsys: Any) -> None:
    """A forward run's `--history-checked` vouches for no check the rollback compares: on a
    table a rollback exchanged, its refusal names the rollback's resume without the flag,
    whose own check then asks for one where a listing may be cut."""
    ch = _CH(**_exchanged(_rolled_back_tables()))
    assert _run(ch, "--history-checked", "--yes") == tool.REFUSED and ch.commands == []
    step = _next(capsys.readouterr().out)
    assert f"{_ROLLBACK} --since <v> --yes`" in step and "--history-checked" not in step


def _cut(on_live: list[tuple[Any, ...]], on_copy: list[tuple[Any, ...]]) -> _CH:
    """After a rollback's exchange, the live table (the old layout) and the copy took
    `on_live` and `on_copy`, and the server keeps one finished mutation: both listings may
    be cut. The run starts at second 30."""
    ch = _CH(**_exchanged(_rolled_back_tables()))
    ch.t["code_test_facets"]["mutations"] = on_live
    ch.t["code_test_facets_pre_rebuild"]["mutations"] = on_copy
    ch.keep, ch.clock = 1, iter([_at(30)])
    return ch


@pytest.mark.parametrize(
    "flags",
    [["--drop-pre-rebuild"], ["--rollback", "--since", "3"]],
    ids=["drop", "rollback"],
)
def test_a_cut_listing_past_the_check_by_hand_names_a_delete_only_since_the_run_started(
    flags: list[str], capsys: Any
) -> None:
    """One saga's purge reached the live table, the old layout, at second 5 and the copy at
    second 8; the live table then took a later mutation at second 7 and its listing, cut,
    dropped the purge. The copy's step is newer than every mutation that listing still
    names, but its match is older: no time on that listing tells whether the live table
    took it. Past `--history-checked`, given bare, whose check by hand covers each delete
    until the run starts, the copy's purge is that check's: run again on the live table it
    would remove the rows written since. A delete since the run started is named to run
    where the query log shows the table lacks it, and the next step names the command with
    the time the run read the listings, which then passes. Likewise the other way round,
    where a copy back may have written rows back after the delete on the live table, which
    runs there again too."""
    purge, kept = (_ERASED, 1, _at(5)), ("(MATERIALIZE INDEX i)", 1, _at(7))
    there = (_ERASED_THERE, 1, _at(8))
    ch = _cut([kept], [there])
    assert _run(ch, *flags, "--yes") == tool.REFUSED  # the cut, without the check by hand
    capsys.readouterr()
    ch.clock = iter([_at(30)])
    assert _run(ch, *flags, "--history-checked", "--yes") == tool.OK
    out = capsys.readouterr().out
    assert (
        "left to the check by hand: 1 delete(s) or update(s) loom.code_test_facets_pre_rebuild "
        f"took before {_at(30)}, that the other table's listing, possibly cut, does not name"
    ) in out
    assert _dropped(ch) if flags[0] == "--drop-pre-rebuild" else "ROLLED BACK:" in out
    # A delete the copy took since the run started, which the live table's listing lacks;
    # the run reads the listings at second 38.
    body = tool.mutation_body(_ERASED_AGAIN)
    ch = _cut([kept], [there, (_ERASED_AGAIN, 1, _at(35))])
    ch.clock = iter([_at(30), _at(38)])
    assert _run(ch, *flags, "--history-checked", "--yes") == tool.REFUSED and not _dropped(ch)
    out = capsys.readouterr().out
    assert (
        f"1 delete(s) or update(s) reached loom.code_test_facets_pre_rebuild since {_at(30)}, "
        "which the check by hand covers to, and loom.code_test_facets's listing, possibly cut, "
        "does not name them"
    ) in out
    step = _next(out)
    assert "run `" not in step  # no statement to run whatever the query log shows
    assert (
        "run each of these loom.code_test_facets did not take, which its listing may no "
        f"longer name (it took one when {tool._TAKEN}): `ALTER TABLE loom.code_test_facets "
        f"{body}`{tool._AGAIN}; wait"
    ) in step
    again = _named_run(step, flags[0])
    assert again[-3:] == ["--history-checked", _at(38), "--yes"]
    ch.clock = iter([_at(50), _at(51)])  # once checked, the command named passes
    assert _run(ch, *again) == tool.OK
    # The other way round: the copy's listing is cut.
    ch = _cut([purge], [kept])
    assert _run(ch, *flags, "--history-checked", "--yes") == tool.OK
    ch = _cut([purge, (_ERASED_AGAIN, 1, _at(35))], [kept])
    assert _run(ch, *flags, "--history-checked", "--yes") == tool.REFUSED and not _dropped(ch)
    step = _next(capsys.readouterr().out)
    statements = [f"`ALTER TABLE loom.code_test_facets_pre_rebuild {body}`"]
    if flags[0] == "--rollback":  # exchanged: a copy back may have written rows back since
        statements.append(f"`ALTER TABLE loom.code_test_facets {body}`")
    assert (
        "run each of these loom.code_test_facets_pre_rebuild did not take, which its listing "
        f"may no longer name (it took one when {tool._TAKEN}): {' then '.join(statements)}"
        f"{tool._AGAIN}; wait"
    ) in step


# A table's own `finished_mutations_to_keep`, more than any fake listing holds.
_KEEPS_ALL = "ReplacingMergeTree(version) SETTINGS finished_mutations_to_keep = 100000"


def _named_run(step: str, action: str) -> list[str]:
    """The flags of the last command of the tool with `action` a next step names, as a shell
    splits them."""
    tool_line = r"`python -P -m scripts\.ops\.table_rebuild --table code_test_facets ([^`]+)`"
    lines = [line for line in re.findall(tool_line, step) if action in line]
    return shlex.split(lines[-1])


def test_a_resume_the_next_step_names_compares_each_delete_since_the_check_by_hand(
    capsys: Any,
) -> None:
    """A `--history-checked` rollback, with the new layout's listing possibly cut, stops after
    its exchange; an erasure then reaches the live table, the old layout, alone. The check by
    hand covered until the rollback started, so the resume its `next:` line names carries that
    time: run as named, it compares each delete since, names the erasure and copies nothing
    back. Likewise the command a drop's next step names, with the time it read the listings
    after naming a delete to check: a later erasure is named, not dropped with the copy."""
    tables = _rolled_back_tables()
    tables["code_test_facets"]["mutations"] = [("(MATERIALIZE INDEX i)", 1, _at(1))]
    tables["code_test_facets_pre_rebuild"]["engine_full"] = _KEEPS_ALL  # the old layout's
    ch = _CH(**tables)
    ch.keep, ch.clock = 1, iter([_at(30)])
    ch.newer, ch.newer_stays = [("o", "n", "x")], True  # its postcondition fails
    assert _run(ch, "--rollback", "--history-checked", "--yes") == tool.POSTCONDITION
    resume = _named_run(_next(capsys.readouterr().out), "--rollback")
    ch.t["code_test_facets"]["mutations"] = [(_ERASED_AGAIN, 1, _at(40))]
    ch.newer_stays, ch.clock = False, iter([_at(50), _at(51)])
    copies = len(_copies_back(ch))
    assert _run(ch, *resume) == tool.REFUSED
    out = capsys.readouterr().out
    assert len(_copies_back(ch)) == copies and "ROLLED BACK: loom" not in out
    body = tool.mutation_body(_ERASED_AGAIN)
    assert (
        f"`ALTER TABLE loom.code_test_facets_pre_rebuild {body}` then "
        f"`ALTER TABLE loom.code_test_facets {body}`"
    ) in _next(out)
    assert resume == ["--rollback", "--since", "3", "--history-checked", _at(30), "--yes"]
    # The drop: the live table took a delete since the run started, which the query log shows
    # the copy took too; a second erasure then reaches the live table alone.
    kept = ("(MATERIALIZE INDEX i)", 1, _at(7))
    ch = _cut([(_ERASED_AGAIN, 1, _at(35))], [kept])
    ch.t["code_test_facets"]["engine_full"] = _KEEPS_ALL
    ch.clock = iter([_at(30), _at(38)])
    assert _run(ch, "--drop-pre-rebuild", "--history-checked", "--yes") == tool.REFUSED
    drop = _named_run(_next(capsys.readouterr().out), "--drop-pre-rebuild")
    later = "(DELETE WHERE (namespace = 'm') AND ('erasure:s3:ddd444' = 'erasure:s3:ddd444'))"
    ch.t["code_test_facets"]["mutations"].append((later, 1, _at(40)))
    ch.clock = iter([_at(50), _at(51)])
    assert _run(ch, *drop) == tool.REFUSED and not _dropped(ch)
    step = _next(capsys.readouterr().out)
    assert f"`ALTER TABLE loom.code_test_facets_pre_rebuild {tool.mutation_body(later)}`" in step
    assert body not in step  # the one checked, before the time the command names
    assert drop == ["--drop-pre-rebuild", "--history-checked", _at(38), "--yes"]


def test_a_printed_time_is_in_utc_whatever_the_host_s_zone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tool's client reads a `DateTime` in UTC: a time without a zone prints as it is,
    and one with a zone in UTC, on a host in a zone with daylight saving too."""
    try:
        with monkeypatch.context() as m:
            m.setenv("TZ", "America/New_York")
            time.tzset()
            assert tool.shown(datetime(2000, 7, 1, 12, 0, 0)) == "2000-07-01T12:00:00Z"
            assert tool.shown("2000-07-01 12:00:00") == "2000-07-01T12:00:00Z"
            aware = datetime.fromisoformat("2000-07-01T08:00:00-04:00")
            assert tool.shown(aware) == "2000-07-01T12:00:00Z"
    finally:
        time.tzset()


def test_the_check_by_hand_takes_a_time_in_utc() -> None:
    """`--history-checked` given bare covers until the run starts; given a time in UTC, until
    the earlier of that time and the start. A time without its zone names two instants once
    a year in a zone with daylight saving, and a forward run has no use for one: both
    refuse."""
    argv = ["--table", "code_test_facets", "--rollback", "--yes"]
    assert tool.parse([*argv, "--history-checked"]).history_checked is True
    assert tool.parse([*argv, "--history-checked", _at(30)]).history_checked == _at(30)
    assert tool.parse([*argv]).history_checked is None
    for wrong in ("yesterday", "2000-01-01 00:00:30", "2000-01-01T00:00:30"):
        with pytest.raises(SystemExit):
            tool.parse([*argv, "--history-checked", wrong])
    forward = ["--table", "code_test_facets", "--yes", "--history-checked"]
    assert tool.parse(forward).history_checked is True
    with pytest.raises(SystemExit):
        tool.parse([*forward, _at(30)])


def test_the_time_a_next_step_names_is_one_word_a_job_passes_as_it_is(capsys: Any) -> None:
    """The Helm `new_job` splits its command on single spaces and runs it with no shell: the
    command a `next:` line names, split that way, gives the tool the time it printed."""
    ch = _CH(**_rolled_back_tables())
    ch.clock = iter([_at(30)])
    ch.newer, ch.newer_stays = [("o", "n", "x")], True  # its postcondition fails
    assert _run(ch, "--rollback", "--history-checked", "--yes") == tool.POSTCONDITION
    head = "python -P -m scripts.ops.table_rebuild "
    lines = re.findall(
        f"`({re.escape(head)}[^`]*--history-checked [^`]*)`", _next(capsys.readouterr().out)
    )
    assert lines
    for line in lines:
        words = line.split(" ")[4:]  # what the Job runs after `python -P -m <module>`
        assert tool.parse(words).history_checked == _at(30)


def test_a_listing_that_may_have_dropped_a_delete_since_the_time_checked_refuses(
    capsys: Any,
) -> None:
    """A `--history-checked` rollback stops after its exchange; an erasure then reaches the
    live table, the old layout, alone, and 100 more mutations finish there, so its listing
    drops the erasure. The resume its `next:` line names finds that delete in neither
    listing: past the time the check by hand covers to, a listing that may have dropped one
    refuses, naming a new check by hand and the command with the flag bare, before any copy
    back."""
    ch = _CH(**_rolled_back_tables())
    ch.clock = iter([_at(30)])
    ch.newer, ch.newer_stays = [("o", "n", "x")], True  # its postcondition fails
    assert _run(ch, "--rollback", "--history-checked", "--yes") == tool.POSTCONDITION
    resume = _named_run(_next(capsys.readouterr().out), "--rollback")
    assert resume[-3:] == ["--history-checked", _at(30), "--yes"]
    # The erasure at second 40, then 100 more: the server keeps the last 100.
    ch.t["code_test_facets"]["mutations"] = [("(MATERIALIZE INDEX i)", 1, _at(45))] * 100
    ch.newer_stays, ch.clock = False, iter([_at(50), _at(51)])
    copies = len(_copies_back(ch))
    assert _run(ch, *resume) == tool.REFUSED
    out = capsys.readouterr().out
    assert len(_copies_back(ch)) == copies and "ROLLED BACK: loom" not in out
    assert (
        "loom.code_test_facets lists 100 finished mutation(s) and `system.mutations` keeps its "
        f"last 100 (`finished_mutations_to_keep`): a delete it took since {_at(30)}, which the "
        "check by hand does not cover, may no longer show, and raising the setting does not "
        "bring back one it dropped"
    ) in out
    step = _next(out)
    assert step.startswith(
        "loom.code_test_facets_pre_rebuild alone holds the rows written since the swap: keep "
        f"it. {_CHECK}"
    )
    assert f"then {_ROLLBACK} --since 3 --history-checked --yes`; or restore" in step


@pytest.mark.parametrize("since", ["listing", "altered"])
def test_a_drop_past_the_time_checked_refuses_while_a_listing_may_have_dropped_one(
    since: str, capsys: Any
) -> None:
    """The drop after a rollback, given the time its check by hand covers to, refuses while
    the live table's listing may have dropped a mutation created since: one full of ones
    since, or a table altered since, which a `finished_mutations_to_keep` lowered and raised
    again leaves with a listing that looks whole. Its next step names a new check by hand
    and both commands with the flag bare. Without either, it drops the copy."""
    ch = _CH(**_exchanged(_rolled_back_tables()))
    if since == "listing":
        ch.t["code_test_facets"]["mutations"] = [("(MATERIALIZE INDEX i)", 1, _at(45))] * 100
        why = f"a delete it took since {_at(30)}, which the check by hand does not cover, may"
    else:
        ch.t["code_test_facets"]["meta"] = "2000-01-01 00:00:40"
        why = f"loom.code_test_facets was altered after {_at(30)}, which the check by hand"
    ch.clock = iter([_at(50), _at(51)])
    drop = ["--drop-pre-rebuild", "--history-checked", _at(30), "--yes"]
    assert _run(ch, *drop) == tool.REFUSED and not _dropped(ch)
    out = capsys.readouterr().out
    assert why in out
    step = _next(out)
    assert step.startswith(_CHECK)
    assert step.endswith(
        f"; then {_unfinished(' --history-checked')}, {_DROP} --history-checked --yes`"
    )
    ch.t["code_test_facets"]["mutations"], ch.t["code_test_facets"]["meta"] = [], _plain(_at(1))
    ch.clock = iter([_at(50), _at(51)])
    assert _run(ch, *drop) == tool.OK and _dropped(ch)


def test_the_swap_line_prints_its_times_as_the_check_by_hand_takes_them(capsys: Any) -> None:
    """The `swap:` line's times start the window a check by hand covers, which the time
    `--history-checked` takes ends: both print in UTC, in the one form the flag parses."""
    ch = _CH(code_test_facets=_table(OLD, 5))
    ch.clock = iter(f"2000-01-01 00:00:0{i}" for i in range(1, 10))
    assert _run(ch, "--yes") == tool.OK
    line = re.search(
        r"swap: exchange at (\S+), in UTC on the server's clock; checks cover from (\S+)\n",
        capsys.readouterr().out,
    )
    assert line
    for printed in line.groups():
        assert tool.checked_time(printed) == printed
    # A rollback's next step prints the time it took the flag to, in the same form.
    ch = _CH(**_rolled_back_tables())
    ch.clock = iter(["2000-01-01T00:00:30Z"])
    ch.newer, ch.newer_stays = [("o", "n", "x")], True  # its postcondition fails
    assert _run(ch, "--rollback", "--history-checked", "--yes") == tool.POSTCONDITION
    flag = re.search(r"--history-checked (\S+) --yes", _next(capsys.readouterr().out))
    assert flag and tool.checked_time(flag.group(1)) == flag.group(1)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_swap_line_and_the_flag_read_one_clock_on_a_real_server(tmp_path: Path) -> None:
    """On clickhouse-local, through a client that pins its session to UTC as the tool's
    does, the time the `swap:` line prints from `now()` and the time a `next:` line prints
    for `--history-checked` are the same instant, apart by the seconds the reads take."""
    mig, data = _rebuild_e(tmp_path)
    run(
        [f"CREATE TABLE loom.e {_E} ENGINE = ReplacingMergeTree(v) ORDER BY (ns, k)"],
        "SELECT 1",
        path=data,
    )
    ch = KeptClient(data)
    job = tool.Rebuild(ch, tool.parse(["--table", "e", "--migrations-dir", str(mig), "--rollback"]))
    swap = tool.shown(ch.query("SELECT now()").result_rows[0][0])
    flag = job.server_now()
    gap = datetime.strptime(flag, tool._UTC) - datetime.strptime(swap, tool._UTC)
    # Each read starts clickhouse-local again, which takes seconds; a zone apart, an hour.
    assert 0 <= gap.total_seconds() <= 60


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_time_the_tool_prints_splits_the_real_mutation_times_on_a_real_server(
    tmp_path: Path,
) -> None:
    """On clickhouse-local, the time the tool prints (`server_now`), taken back as
    `--history-checked` takes it, falls between the `create_time` of a delete a second
    before and one a second after: the listing read from it names the later alone, and the
    count of those kept from before it finds the earlier. In a session zone with daylight
    saving too, since the time is printed and read in UTC."""
    mig, data = _rebuild_e(tmp_path)
    run(
        [f"CREATE TABLE loom.e {_E} ENGINE = ReplacingMergeTree(v) ORDER BY (ns, k)"],
        "SELECT 1",
        path=data,
    )
    argv = ["--table", "e", "--migrations-dir", str(mig), "--rollback"]
    utc, zoned = KeptClient(data), _Zoned(data)
    delete = "ALTER TABLE loom.e DELETE WHERE ns = '{}' SETTINGS mutations_sync = 2"
    utc.command(delete.format("before"))
    time.sleep(1.2)
    printed = [tool.Rebuild(ch, tool.parse(argv)).server_now() for ch in (utc, zoned)]
    time.sleep(1.2)
    utc.command(delete.format("after"))
    for ch, when in zip((utc, zoned), printed, strict=True):
        job = tool.Rebuild(ch, tool.parse([*argv, "--history-checked", when]))
        to = job.a.history_checked
        assert [b for b, _, _ in job.data_mutations("e", to)] == ["DELETE WHERE ns = 'after'"]
        assert job.listing_full("e", 2, to) == ""  # the earlier one, kept from before it
        assert job.listing_full("e", 1, tool.checked_time(_at(0)))  # neither is from before


class _Zoned(KeptClient):
    """A `KeptClient` whose session reads and prints `DateTime` in a zone with daylight
    saving, as a server's `<timezone>` without the client's pin would."""

    def query(self, sql: str, parameters: Any = None, settings: Any = None) -> SimpleNamespace:
        zone = "SET session_timezone = 'America/New_York'"
        found = run(["USE loom", zone], sql, parameters, path=self.path)
        return SimpleNamespace(result_rows=[tuple(r.values()) for r in found])


@pytest.mark.parametrize("whole", ["old", "new"])
def test_a_delete_a_whole_listing_lacks_is_named_outright_past_the_check_by_hand(
    whole: str, capsys: Any
) -> None:
    """Past `--history-checked`, only a delete the other table's possibly cut listing does
    not name is the check by hand's: one listing whole, the other cut, a delete from before
    the run started that the table with the whole listing lacks is named to run outright.
    The old table here is the live one after the rollback's exchange, whose own
    `finished_mutations_to_keep` keeps more than it lists."""
    delete = (_ERASED_AGAIN, 1, _at(8))
    kept = ("(MATERIALIZE INDEX i)", 1, _at(7))
    if whole == "old":
        ch = _cut([kept], [delete])
        full = "ReplacingMergeTree(version) SETTINGS finished_mutations_to_keep = 100"
        ch.t["code_test_facets"]["engine_full"] = full
        lacking = "code_test_facets"
    else:
        ch, lacking = _cut([delete], []), "code_test_facets_pre_rebuild"
    assert _run(ch, "--drop-pre-rebuild", "--history-checked", "--yes") == tool.REFUSED
    out = capsys.readouterr().out
    assert not _dropped(ch) and "left to the check by hand" not in out
    statement = f"ALTER TABLE loom.{lacking} {tool.mutation_body(_ERASED_AGAIN)}"
    assert f"run `{statement}`" in _next(out)


def test_a_drop_without_the_live_table_keeps_the_copy(capsys: Any) -> None:
    """With no live table, the rollback copy may be the only copy left: the drop refuses."""
    ch = _CH(code_test_facets_pre_rebuild=_table(NEW, 3))
    assert _run(ch, "--drop-pre-rebuild", "--yes") == tool.REFUSED
    assert not _dropped(ch) and "code_test_facets_pre_rebuild" in ch.t
    assert "may be the only copy" in capsys.readouterr().out


_CHECK = (
    f"Check by hand that each delete or update since {_CHECKS_FROM} is on both "
    "loom.code_test_facets and "
)


_KEEPS = "ReplacingMergeTree SETTINGS finished_mutations_to_keep = "
_REPLICATED = "ReplicatedReplacingMergeTree"


@pytest.mark.parametrize(
    ("keep", "on_old", "new", "old", "cut"),
    [
        ((1, 100), [], {}, {}, "code_test_facets lists 1 finished mutation(s)"),
        (
            (2, 100),
            [("(DELETE WHERE org = 'x')", 1)],
            {},
            {},
            "code_test_facets_pre_rebuild lists 2",
        ),
        ((2, 100), [("(DELETE WHERE org = 'x')", 1, 1)], {}, {}, ""),
        (
            (100, 100),
            [],
            {},
            {"engine_full": f"{_KEEPS}1"},
            "code_test_facets_pre_rebuild lists 1 finished mutation(s) and `system.mutations` "
            "keeps its last 1",
        ),
        ((100, 1), [], {"engine": _REPLICATED}, {}, "keeps its last 1"),
        ((0, 0), [], {}, {}, ""),
        (
            (100, 100),
            [],
            {"engine_full": f"{_KEEPS}1000"},
            {},
            "loom.code_test_facets's `finished_mutations_to_keep` changed since the rebuild "
            "created it",
        ),
        ((0, 0), [], {"engine_full": f"{_KEEPS}0"}, {}, "changed since the rebuild created it"),
        (
            (100, 100),
            [],
            {"engine": _REPLICATED, "first_mutation": "0000000003"},
            {},
            "loom.code_test_facets's oldest listed mutation is 0000000003, not 0000000000",
        ),
        ((100, 100), [], {"engine": _REPLICATED}, {}, ""),
        (
            (100, 100),
            [],
            {},
            {"meta": "2000-01-01 00:00:09"},
            f"loom.code_test_facets_pre_rebuild was altered after {_at(0)}",
        ),
    ],
    ids=[
        "new",
        "old",
        "old-kept-from-before",
        "table-setting",
        "replicated",
        "keeps-all",
        "raised-since",
        "zeroed-since",
        "replicated-start-dropped",
        "replicated-whole",
        "old-altered-since",
    ],
)
def test_a_rollback_refuses_when_the_mutation_history_may_have_dropped_one(
    keep: tuple[int, int],
    on_old: list[tuple[Any, ...]],
    new: dict[str, str],
    old: dict[str, str],
    cut: str,
    capsys: Any,
) -> None:
    """`system.mutations` keeps a table's last `finished_mutations_to_keep` finished
    mutations, the oldest dropped first: a table listing that many may have dropped a delete
    the comparison needs, on the new layout any, on the old table one since the new layout's
    creation, which a kept one from before it shows none was. The table's own setting
    counts over the server's, a replicated table takes the replicated default, and 0 keeps
    every one. On the new layout, which the rebuild created from its target statement, a
    setting of its own that the statement does not declare was set since, and a value
    raised, or 0, does not bring back a mutation a lower one dropped; a Replicated one whose
    oldest listed mutation id is not 0000000000 lost the ones before it. Once checked by
    hand, `--history-checked` skips this check, and the comparison of what the list holds
    still runs."""
    tables = _rolled_back_tables()
    tables["code_test_facets"] |= {"mutations": [(_ERASED, 1)], **new}
    tables["code_test_facets_pre_rebuild"] |= {
        "mutations": [(_ERASED_THERE, 1), *on_old],
        **old,
    }
    ch = _CH(**tables)
    ch.keep, ch.replicated_keep = keep
    if not cut:
        assert _run(ch, "--rollback", "--yes") == tool.OK
        return
    assert _run(ch, "--rollback", "--yes") == tool.REFUSED and _writes(ch) == []
    out = capsys.readouterr().out
    assert cut in out
    step = _next(out)
    assert step.startswith(_CHECK) and "keep it" not in step
    assert step.endswith(
        f"{_ROLLBACK} --history-checked --yes`; or restore a backup taken before the upgrade"
    )
    listed = on_old and not on_old[0][2:]  # a delete on the old table alone, since the bound
    code = tool.REFUSED if listed else tool.OK
    assert _run(ch, "--rollback", "--history-checked", "--yes") == code


def test_a_rollback_checks_the_listings_for_a_cut_after_reading_them(capsys: Any) -> None:
    """A listing checked for a cut before it is read could drop a delete between the two:
    a new layout that reaches the limit it keeps right after the rollback's first read of
    it refuses at that first check, before any change."""
    tables = _rolled_back_tables()
    tables["code_test_facets"]["mutations"] = [(_ERASED, 1)]
    tables["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED_THERE, 1)]
    ch = _GainsAfterRead(**tables)
    ch.gain, ch.keep = "code_test_facets", 2
    assert _run(ch, "--rollback", "--yes") == tool.REFUSED and _writes(ch) == []
    assert "loom.code_test_facets lists 2 finished mutation(s)" in capsys.readouterr().out


@pytest.mark.parametrize("at", [0, 1], ids=["resumed", "after-a-copy"])
def test_a_history_cut_after_the_exchange_keeps_the_copy_and_names_the_override(
    at: int, capsys: Any
) -> None:
    """After the exchange the copy alone holds the rows written since the swap: a history
    that may be cut, at a resume's first check or once more erasures land after a copy back,
    names keeping the copy and the resume with `--history-checked`, after the merges start a
    rollback could not make."""
    tables = _rolled_back_tables()
    tables["code_test_facets"]["mutations"] = [(_ERASED, 1)]
    tables["code_test_facets_pre_rebuild"]["mutations"] = [(_ERASED_THERE, 1)]
    ch = (_MergesFail if at else _CH)(**tables)
    ch.keep = 1 if at == 0 else 2
    ch.mutate_at = at
    flags = ["--since", "3"] if at == 0 else []
    if at == 0:
        ch.t = _exchanged(ch.t)
    code = tool.REFUSED if at == 0 else tool.TOUCHED
    assert _run(ch, "--rollback", *flags, "--yes") == code
    step = _next(capsys.readouterr().out)
    start = "run `SYSTEM START MERGES loom.code_test_facets`; " if at else ""
    assert step.startswith(
        f"{start}loom.code_test_facets_pre_rebuild alone holds the rows written since the swap: keep "
        f"it. Check by hand that each delete or update since {_CHECKS_FROM} is on both "
        "loom.code_test_facets and loom.code_test_facets_pre_rebuild"
    )
    assert f"{_ROLLBACK} --since 3 --history-checked --yes`" in step


@pytest.mark.parametrize("flags", [[], ["--since", "3"]], ids=["fresh", "resumed"])
def test_a_rollback_waits_for_a_delete_still_running_on_the_new_layout(
    flags: list[str], capsys: Any
) -> None:
    """A delete that has not finished leaves its rows readable, so a copy back from the
    new layout would take them: the rollback refuses before it changes anything and names
    the wait."""
    tables = _rolled_back_tables()
    tables["code_test_facets"]["mutations"] = [(_ERASED, 0)]
    tables["code_test_facets_pre_rebuild"]["mutations"] = [(f"({_RAN})", 0)]
    ch = _CH(**(_exchanged(tables) if flags else tables))
    assert _run(ch, "--rollback", *flags, "--yes") == tool.REFUSED and _writes(ch) == []
    out = capsys.readouterr().out
    new = "code_test_facets_pre_rebuild" if flags else "code_test_facets"
    assert f"1 delete(s) or update(s) on loom.{new} are not done yet" in out
    step = _next(out)
    assert step.startswith(
        "wait until `SELECT mutation_id, command, latest_fail_reason FROM system.mutations "
    )
    # Run by hand in a session whose default database may be another.
    assert f"WHERE database = 'loom' AND table = '{new}' AND NOT is_done` returns no row" in step
    assert step.endswith(
        f"{_ROLLBACK}{' --since 3' if flags else ''} --yes` before an erasure runs"
    )


def test_a_mutation_is_named_by_the_statement_that_runs_it_again() -> None:
    """`system.mutations` writes a lightweight delete as an update of `_row_exists`: given
    as `ALTER ... DELETE`, which a table takes while its merges are stopped and runs once
    they start. A mutation that neither deletes nor updates rows is not one to match. An
    erasure saga's delete keeps its tag, and is compared without the digest the tag takes on
    each table: the same saga reads the same on two tables, and another saga or a tag
    outside a saga does not."""
    lightweight = (
        "(UPDATE _row_exists = 0 WHERE (org = 'a') AND (ns IN _CAST(['x'], 'Array(String)')))"
    )
    assert tool.mutation_body(lightweight) == (
        "DELETE WHERE (org = 'a') AND (ns IN _CAST(['x'], 'Array(String)'))"
    )
    assert tool.mutation_body("(DELETE WHERE org = 'a')") == "DELETE WHERE org = 'a'"
    assert tool.mutation_body("(UPDATE v = 'x' WHERE k = 1)") == "UPDATE v = 'x' WHERE k = 1"
    assert tool.mutation_body("(MATERIALIZE INDEX idx)") == ""
    assert tool.mutation_body(_ERASED) == _RAN
    key = tool.mutation_key(_RAN)
    assert key == "DELETE WHERE (namespace = 'n') AND ('erasure:s1' = 'erasure:s1')"
    assert tool.mutation_key(tool.mutation_body(_ERASED_THERE)) == key
    assert tool.mutation_key(tool.mutation_body(_ERASED_AGAIN)) != key
    sagaless = "DELETE WHERE (org = 'a') AND ('erasure:9f2c' = 'erasure:9f2c')"
    assert tool.mutation_key(sagaless) == sagaless


@pytest.mark.parametrize("stmt", ["SYSTEM FLUSH ASYNC INSERT QUEUE", "SYSTEM STOP MERGES"])
def test_a_signal_beside_the_exchange_stops_the_run_there(stmt: str, capsys: Any) -> None:
    """A failed flush before the exchange or merge stop after it is logged and the run goes
    on; a signal there stops it, rather than leaving the next one to land in the post-swap
    deltas with no next step."""

    class _Taken(_CH):
        def command(self, s: str, parameters: Any = None, settings: Any = None) -> None:
            if s.startswith(stmt):
                raise tr.Interrupted("signal 15")
            super().command(s, parameters, settings)

    ch = _Taken(code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == tr.INTERRUPTED
    assert not any("FROM loom.code_test_facets_pre_rebuild" in c for c in ch.commands)
    exchanged = any(c.startswith("EXCHANGE") for c in ch.commands)
    assert exchanged == (stmt == "SYSTEM STOP MERGES")
    step = _next(capsys.readouterr().out)
    if exchanged:
        _rollback_first(step)
    else:
        assert step.startswith("not swapped") and "--restart --yes" in step


def test_a_rollback_with_neither_table_on_the_target_copies_nothing(capsys: Any) -> None:
    ch = _CH(code_test_facets=_table(OLD, 5), code_test_facets_pre_rebuild=_table(OLD, 3))
    for flags in (["--yes"], ["--since", "3", "--yes"]):
        assert _run(ch, "--rollback", *flags) == tool.REFUSED and ch.commands == []
        assert "neither loom.code_test_facets nor" in capsys.readouterr().out


def test_a_rollback_without_the_live_table_names_it(capsys: Any) -> None:
    ch = _CH(code_test_facets_pre_rebuild=_table(OLD, 3))
    assert _run(ch, "--rollback", "--yes") == tool.REFUSED and ch.commands == []
    assert "REFUSED: no loom.code_test_facets;" in capsys.readouterr().out


def test_since_finishes_only_a_rollback_that_ran_its_exchange(capsys: Any) -> None:
    ch = _CH(**_rolled_back_tables())
    assert _run(ch, "--rollback", "--since", "3", "--yes") == tool.REFUSED
    assert ch.commands == [] and "--since finishes a rollback" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        _run(ch, "--since", "3", "--yes")


def test_a_signal_is_no_failed_statement_to_the_tool(capsys: Any) -> None:
    """A failed CREATE of the twin is a refusal; a signal during it stops the run."""

    class _Signalled(_CH):
        def command(self, stmt: str, parameters: Any = None, settings: Any = None) -> None:
            if stmt.startswith("CREATE TABLE"):
                raise tr.Interrupted("signal 15")
            super().command(stmt, parameters, settings)

    assert _run(_Signalled(code_test_facets=_table(OLD, 5)), "--yes") == tr.INTERRUPTED
    assert "INTERRUPTED: signal 15" in capsys.readouterr().out


def test_an_abort_file_after_the_exchange_leaves_the_delta_copies_to_finish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The file means no swap: once the run exchanged, stopping its post-swap delta copies
    would leave rows of the old table behind."""
    swap_in = tr.swap_in

    def then_abort(ch: Any, table: str) -> None:
        swap_in(ch, table)
        (tmp_path / "ABORT_REBUILD").touch()

    monkeypatch.setenv("LOOM_REBUILD_DIR", str(tmp_path))
    monkeypatch.setattr(tr, "swap_in", then_abort)
    ch = _CH(code_test_facets=_table(OLD, 5))
    assert _run(ch, "--yes") == tool.OK
    assert any("FROM loom.code_test_facets_pre_rebuild" in c for c in ch.commands)


def test_the_next_step_follows_what_the_three_names_hold() -> None:
    guide = functools.partial(tr.guidance, "t", "run", db="loom")
    g = lambda live, twin, pre: guide(live, twin, pre)  # noqa: E731
    assert "RENAME TABLE loom.t_rebuild TO loom.t_pre_rebuild" in g(True, False, None)
    # The statements name the database they are given, and so does an instruction to run
    # one on a table; the other prose keeps the tool's names.
    other = tr.guidance("t", "run", True, False, None, db="loom_b")
    assert other == (
        "the exchange ran but the rename did not: loom.t_rebuild is the old table; run "
        "`RENAME TABLE loom_b.t_rebuild TO loom_b.t_pre_rebuild`, then "
        "`SYSTEM STOP MERGES loom_b.t_pre_rebuild`"
    )
    rerun = tr.guidance("t", "run", True, None, False, db="loom_b", unchecked=True)
    assert (
        "a delete loom.t_pre_rebuild took that loom.t lacks; then run again on loom_b.t " in rerun
    )
    both = g(True, True, None)
    assert "compare" in both and "RENAME" not in both and "--restart" not in both
    assert "`run --rollback --yes`" in g(True, None, False)
    assert "nothing to do" in g(True, None, None)
    assert "`run --drop-pre-rebuild --yes`" in g(False, None, True)
    assert "--since" not in g(False, None, True)
    # An erasure of the live table does not reach the old one, which a rollback brings back.
    for settled in (True, False, None):
        swapped = guide(True, None, False, settled=settled)
        assert swapped.endswith(
            "An erasure does not clear loom.t_pre_rebuild: take this step before one runs"
        )
    assert "`run --restart --yes`" in g(False, True, None)
    assert "`run --restart --yes`" in g(False, False, None)
    assert "by hand" in g(None, True, False)
    assert "blocks a new run" in g(False, None, False)
    # Steps on the old layout run after a swap reading the rollback copy: a run stopped
    # after its exchange finishes with them, before the copy is dropped.
    swapped = guide(True, None, False, steps=True)
    assert "`run --rollback --yes`" in swapped and "`run --yes`" in swapped
    assert "`run --yes`" not in g(True, None, False)
    # The run that swapped knows whether its post-swap deltas ran; another names the drop
    # with that condition, and with steps finishes a run stopped after them.
    _rollback_first(guide(True, None, False, steps=True, settled=False))
    later = guide(True, None, False, steps=True, settled=None)
    assert "keeps it once the run that swapped logged both" in later
    assert (
        "a run interrupted after them, before its check, is finished first by `run --yes`, "
        "which runs the steps on the old layout again, reading loom.t_pre_rebuild, and checks"
    ) in later
    # Without steps, the check alone; with neither, no `--yes`; the rollback's flag kept.
    alone = guide(True, None, False, unchecked=True)
    assert (
        "`run --yes`, which checks for a delete loom.t_pre_rebuild took that loom.t lacks; "
        + _then_rerun("t")
    ) in alone
    flag = " --history-checked"
    forward = guide(True, None, False, steps=True, forward_flags=flag)
    assert "`run --history-checked --yes`, which runs the steps" in forward
    assert "then run again" not in forward and "--rollback --history-checked" not in forward
    flagged = guide(True, None, False, rollback_flags=" --history-checked")
    assert "`run --rollback --history-checked --yes` undoes it" in flagged
    assert "`run --yes`" not in flagged
    # Likewise the rollback that exchanged knows whether its copies back ran.
    back = guide(False, None, True, rolled_back=False, since=7)
    assert "`run --rollback --since 7 --yes`, before an erasure runs" in back
    assert back.index("--since") < back.index("`run --drop-pre-rebuild --yes`")
    later = guide(False, None, True, rolled_back=None)
    assert later.startswith("rolled back: `run --drop-pre-rebuild --yes`")
    # A flagged rollback's resume and the drop after it keep its flag, whose time a drop
    # without it would refuse past on the same cut listing.
    flags = f" --history-checked {_at(30)}"
    resumed = guide(False, None, True, rolled_back=False, since=7, rollback_flags=flags)
    assert f"`run --rollback --since 7{flags} --yes`, before an erasure runs" in resumed
    assert f"then `run --drop-pre-rebuild{flags} --yes` drops" in resumed
    unknown = guide(False, None, True, rolled_back=None, rollback_flags=flags)
    assert unknown.startswith(f"rolled back: `run --drop-pre-rebuild{flags} --yes`")
    assert "once the rollback logged `ROLLED BACK:`" in later
    assert "`run --rollback --since <v> --yes`" in later and "<v> from its `rollback:`" in later


def test_the_tool_reports_the_layouts_as_on_or_off_target(capsys: Any) -> None:
    ch = _CH(code_test_facets=_table(NEW, 5), code_test_facets_pre_rebuild=_table(OLD, 5))
    job = tool.Rebuild(
        ch, tool.parse(["--table", "code_test_facets", "--migrations-dir", REBUILD_FIXTURE])
    )
    assert "--rollback --yes" in job.report_state()


def test_the_disk_check_wants_room_for_a_second_copy() -> None:
    assert tool.disk_refusal(100, None) == "" and tool.disk_refusal(100, 111) == ""
    assert "needs 1.1x" in tool.disk_refusal(2**30, 2**30)


def test_a_sort_key_with_a_function_splits_at_the_top_level_only() -> None:
    assert tr.key_columns("org, cityHash64(a, b)") == ["org", "cityHash64(a, b)"]


def test_a_signal_during_the_exchange_waits_for_the_pair() -> None:
    done = []
    with pytest.raises(tr.Interrupted):
        with tr.signals_deferred():
            os.kill(os.getpid(), signal.SIGTERM)
            done.append("rename")
    assert done == ["rename"]


def test_a_copy_never_names_a_computed_column() -> None:
    class _Cols:
        def query(self, sql: str, parameters: Any = None, settings: Any = None) -> Any:
            rows = [
                ("k", "String", "", "", ""),
                ("lc", "String", "MATERIALIZED", "lower(k)", ""),
                ("a", "String", "ALIAS", "k", ""),
                ("d", "UInt8", "DEFAULT", "0", ""),
            ]
            return type("R", (), {"result_rows": rows})()

    assert tr.insertable_columns(_Cols(), "t") == ["k", "d"]


@functools.cache
def _final_stage() -> str:
    """The Dockerfile's last stage, the image's."""
    return (REPO_ROOT / "Dockerfile").read_text().rsplit("\nFROM ", 1)[1]


def _in_image(path: PurePosixPath) -> list[PurePosixPath]:
    """Where the final stage of the Dockerfile puts a build-context path, relative to its
    WORKDIR, /app: a destination ending in / takes a copied file's name, and a copied
    directory's contents land under its destination."""
    landed: list[PurePosixPath] = []
    for line in _final_stage().splitlines():
        words = line.split()
        if words[:1] != ["COPY"] or any(w.startswith("--from=") for w in words):
            continue
        *sources, dest = [w for w in words[1:] if not w.startswith("--")]
        into = PurePosixPath(dest)
        if into.is_absolute() and not into.is_relative_to("/app"):
            continue  # outside the WORKDIR, off PYTHONPATH
        into = into.relative_to("/app") if into.is_absolute() else into
        for src in map(PurePosixPath, sources):
            if src == path:
                landed.append(into / path.name if dest.endswith("/") else into)
            elif src in path.parents:
                landed.append(into / path.relative_to(src))
    return landed


def test_the_image_ships_the_tool_the_boot_refusal_names() -> None:
    # the boot refusal names TOOL; the image runs python -P -m on PYTHONPATH=/app, its WORKDIR
    final = _final_stage()
    assert "\nWORKDIR /app\n" in final and "PYTHONPATH=/app" in final
    module = PurePosixPath(tr.TOOL)
    for path in [module, *(package / "__init__.py" for package in module.parents[:-1])]:
        assert path in _in_image(path), path
