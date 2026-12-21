"""A finished walk of the integrity census equals the per-invariant statements.

The census walks each org's memory keys a slice at a time, and counts each namespace in
the slice that holds its last key (`server/observability/integrity_census.py`). The CLIs
(`integrity-repair`, `erasure-re-verify`, the namespace census) run one statement per
invariant over every org. This test seeds copies of the tables with multi-version keys,
tombstones, versions in different partitions, vectors without memories, memories without
vectors, memories that never get a vector (episodic, profile, `high`), reordered and
diverging entities, graph-only and chunk-only namespaces, an org with entity edges and no
memory and an org holding only vectors, then walks the copies to the end and asserts
every total equals its statement (and is non-zero, so no count passes by reading 0 on
both sides). Merges are stopped on the copies so the versions stay unmerged (best-effort:
a role without the grant still compares, on merged parts).
"""

from __future__ import annotations

import datetime as dt
import random
import re
import sys
import uuid
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from server.core.schema.vector_codec_ddl import CODED_TABLES  # noqa: E402
from server.settings import settings  # noqa: E402
from tests.integration._resources import vector_copy_settings  # noqa: E402

TABLES = (
    "memory",
    "memory_embeddings",
    "entity_edges",
    "chunks",
    "chunk_supersessions",
    "namespaces",
    "worker_status",
)
COUNTS = (
    "embed_pending",
    "divergent_entities",
    "orphan_vectors",
    "orphan_graph_namespaces",
    "live_ns_unregistered",
    "live_rows_unregistered",
    "dim0_with_vector",
    "tombstone_status_drift",
    "active_past_valid_to",
    "high_with_embedding",
)


def _reference_sql() -> str:
    """One statement per invariant: the shared CLI statements plus the three
    memory <-> vector joins spelled inline. `{unembedded:Array(String)}` is the
    memory types that never get a vector."""
    from server.erasure.store.health import ORPHAN_GRAPH_NAMESPACES_SQL
    from server.identity.store.namespace_census import UNREGISTERED_LIVE_SQL
    from server.memory.store.integrity import (
        ACTIVE_PAST_VALID_TO_SQL,
        DIM0_WITH_VECTOR_SQL,
        HIGH_WITH_EMBEDDING_SQL,
        TOMBSTONE_STATUS_DRIFT_SQL,
    )

    ident = ("org", "namespace", "agent", "user_id", "session_id", "memory_key")
    on = " AND ".join(f"m.{c} = e.{c}" for c in ident)
    cols = ", ".join(ident)
    return f"""
        SELECT
            (SELECT count() FROM (
                SELECT m.memory_key
                FROM (SELECT {cols} FROM loom.memory FINAL
                      WHERE tombstoned_at IS NULL AND sensitivity != 'high'
                        AND memory_type NOT IN {{unembedded:Array(String)}}) AS m
                LEFT ANTI JOIN (SELECT {cols} FROM loom.memory_embeddings FINAL
                                WHERE tombstoned_at IS NULL AND embedding_dim > 0) AS e
                ON {on})) AS embed_pending,
            (SELECT count() FROM (
                SELECT m.ents AS me, e.ents AS ee
                FROM (SELECT {cols}, arraySort(entities) AS ents
                      FROM loom.memory FINAL WHERE tombstoned_at IS NULL) AS m
                INNER JOIN (SELECT {cols}, arraySort(entities) AS ents
                            FROM loom.memory_embeddings FINAL
                            WHERE tombstoned_at IS NULL) AS e ON {on}
                WHERE m.ents != e.ents)) AS divergent_entities,
            (SELECT count() FROM (
                SELECT e.memory_key
                FROM (SELECT {cols} FROM loom.memory_embeddings FINAL
                      WHERE tombstoned_at IS NULL AND embedding_dim > 0) AS e
                LEFT ANTI JOIN (SELECT {cols} FROM loom.memory FINAL
                                WHERE tombstoned_at IS NULL) AS m ON {on})) AS orphan_vectors,
            (SELECT count() FROM ({ORPHAN_GRAPH_NAMESPACES_SQL})) AS orphan_graph_namespaces,
            (SELECT count() FROM ({UNREGISTERED_LIVE_SQL})) AS live_ns_unregistered,
            (SELECT ifNull(sum(live_rows), 0) FROM ({UNREGISTERED_LIVE_SQL}))
                AS live_rows_unregistered,
            (SELECT count() FROM ({DIM0_WITH_VECTOR_SQL})) AS dim0_with_vector,
            (SELECT count() FROM ({TOMBSTONE_STATUS_DRIFT_SQL})) AS tombstone_status_drift,
            (SELECT count() FROM ({ACTIVE_PAST_VALID_TO_SQL})) AS active_past_valid_to,
            (SELECT count() FROM ({HIGH_WITH_EMBEDDING_SQL})) AS high_with_embedding
    """


def _retarget(sql: str, prefix: str) -> str:
    pattern = r"\bloom\.(" + "|".join(TABLES) + r")\b"
    return re.sub(pattern, lambda m: f"loom.{prefix}{m.group(1)}", sql)


def _seed(ch: Any, prefix: str, rnd: random.Random) -> None:
    now = dt.datetime.now().replace(microsecond=0)
    months = [now - dt.timedelta(days=40), now - dt.timedelta(days=5), now]
    ents = ["alpha", "beta", "gamma", "delta"]
    # Chosen by key index, not drawn, so each seed keeps its other draws.
    types = ["semantic", "episodic", "semantic", "profile", "decision", "semantic"]
    width = settings.embedding_dim  # a coded column takes this length only
    mem: list[list[Any]] = []
    emb: list[list[Any]] = []
    for org in ("o1", "o2"):
        for ns in ("ns0", "ns1", "ns2", "ns3"):
            for agent in ("a1", "a2"):
                for user in ("u1", ""):
                    for sess in ("", "s1"):
                        for k in range(6):
                            key = [org, ns, agent, user, sess, f"k{k}"]
                            last: list[str] = rnd.sample(ents, rnd.randint(0, 3))
                            if rnd.random() > 0.08:
                                for v in range(rnd.randint(1, 3)):
                                    tomb = now if rnd.random() < 0.25 else None
                                    status = (
                                        "tombstoned"
                                        if tomb and rnd.random() < 0.5
                                        else (rnd.choice(["active", "active", "superseded"]))
                                    )
                                    valid_to = None
                                    if rnd.random() < 0.2:
                                        valid_to = now + dt.timedelta(days=rnd.choice([-1, 9]))
                                    last = rnd.sample(ents, rnd.randint(0, 3))
                                    mem.append(
                                        key
                                        + [
                                            "v",
                                            100 + v * 10 + rnd.randint(0, 3),
                                            tomb,
                                            rnd.choice(months),
                                            status,
                                            valid_to,
                                            "high" if rnd.random() < 0.1 else "",
                                            last,
                                            types[k],
                                        ]
                                    )
                            for model in ("m1", "m2")[: rnd.randint(1, 2)]:
                                if rnd.random() < 0.12:
                                    continue
                                for v in range(rnd.randint(1, 2)):
                                    dim = 0 if rnd.random() < 0.2 else width
                                    vec = [0.5 if dim or rnd.random() < 0.4 else 0.0] * width
                                    r = rnd.random()
                                    e = (
                                        rnd.sample(ents, 2)
                                        if r < 0.15
                                        else (list(reversed(last)) if r < 0.3 else list(last))
                                    )
                                    emb.append(
                                        key
                                        + [
                                            "private",
                                            "x",
                                            model,
                                            dim,
                                            vec,
                                            [0.0] * width,
                                            now if rnd.random() < 0.2 else None,
                                            rnd.choice(months),
                                            100 + v * 10 + rnd.randint(0, 3),
                                            e,
                                        ]
                                    )
    # An org holding only vectors: its memory is gone, an orphan for each live vector.
    for k in range(3):
        emb.append(
            ["o4", "ns0", "a1", "u1", "", f"k{k}", "private", "x", "m1", width, [0.5] * width]
            + [[0.0] * width, None, now, 100, []]
        )
    mem_cols = [
        "org", "namespace", "agent", "user_id", "session_id", "memory_key", "value", "version",
        "tombstoned_at", "created_at", "status", "valid_to", "sensitivity", "entities",
        "memory_type",
    ]  # fmt: skip
    emb_cols = [
        "org", "namespace", "agent", "user_id", "session_id", "memory_key", "scope",
        "content_excerpt", "embedding_model", "embedding_dim", "embedding",
        "memory_key_embedding", "tombstoned_at",
        "created_at", "version", "entities",
    ]  # fmt: skip
    # Several inserts per table: several parts, versions of one key split across them.
    for rows, table, cols in ((mem, "memory", mem_cols), (emb, "memory_embeddings", emb_cols)):
        rnd.shuffle(rows)
        for i in range(0, len(rows), 150):
            ch.insert(f"loom.{prefix}{table}", rows[i : i + 150], column_names=cols)
    edges = [
        [org, ns, "alpha", "beta", 1, now]
        for org in ("o1", "o2", "o3")
        for ns in ("ns0", "ns1", "graph_only", "chunks_only", "superseded_only")
    ]
    ch.insert(
        f"loom.{prefix}entity_edges",
        edges,
        column_names=["org", "namespace", "entity_a", "entity_b", "co_occur", "last_seen"],
    )
    ch.insert(
        f"loom.{prefix}chunks",
        [
            ["o1", "chunks_only", "u://1", 0, "c", "m1", 1, None, now, [0.0] * width],
            ["o3", "chunks_only", "u://1", 0, "c", "m1", 1, None, now, [0.0] * width],
            ["o1", "superseded_only", "u://2", 0, "c", "m1", 1, None, now, [0.0] * width],
            ["o2", "superseded_only", "u://3", 0, "c", "m1", 1, now, now, [0.0] * width],
        ],
        column_names=[
            "org",
            "namespace",
            "source_uri",
            "chunk_idx",
            "content",
            "embedding_model",
            "doc_version",
            "doc_superseded_at",
            "created_at",
            "embedding",
        ],  # fmt: skip
    )
    ch.insert(
        f"loom.{prefix}chunk_supersessions",
        [["o1", "superseded_only", "m1", "u://2", 1, now]],
        column_names=[
            "org",
            "namespace",
            "embedding_model",
            "source_uri",
            "doc_version",
            "superseded_at",
        ],  # fmt: skip
    )
    ch.insert(
        f"loom.{prefix}namespaces",
        [["o1", "ns0", now], ["o1", "ns0", now], ["o2", "ns0", now], ["o2", "ns1", now]],
        column_names=["org", "namespace", "updated_at"],
    )


def _row(ch: Any, sql: str, params: dict[str, Any] | None = None) -> dict[str, int]:
    res = ch.query(sql, parameters=params)
    return {k: int(v or 0) for k, v in zip(res.column_names, res.result_rows[0], strict=True)}


class _Copies:
    """The probe client's shape, reading and writing the seeded copies of the census
    tables, and keeping each statement it sends, tagged with the prefix in the query log."""

    def __init__(self, ch: Any, prefix: str) -> None:
        self.ch = ch
        self.prefix = prefix
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def _send(self, method: str, sql: str, parameters: dict[str, Any]) -> Any:
        from server.observability.otel_probe_client import database_parameters

        params = {**database_parameters(), **parameters}
        sql = _retarget(sql, self.prefix)
        self.sent.append((sql, params))
        # Blocks of a granule: a read in key order stops within a granule of its limit.
        tag = {"log_comment": self.prefix, "max_block_size": 16}
        return getattr(self.ch, method)(sql, parameters=params, settings=tag)

    def query(self, sql: str, parameters: dict[str, Any]) -> Any:
        return self._send("query", sql, parameters)

    def command(self, sql: str, parameters: dict[str, Any]) -> Any:
        return self._send("command", sql, parameters)


def _assert_pruned_by_org(ch: Any, sql: str, params: dict[str, Any]) -> None:
    """Under EXPLAIN indexes = 1, every table the statement reads is pruned by its
    primary key on the org. A scalar subquery runs before the plan is built, so the edge
    statement's candidates are checked on their own; with none, the chunk read reads no
    part and has no index to show."""
    scalar = re.search(r"WITH \((.*)\) AS candidates", sql, re.S)
    if scalar:
        _assert_pruned_by_org(ch, scalar.group(1), params)
    plan = [
        str(r[0]) for r in ch.query(f"EXPLAIN indexes = 1 {sql}", parameters=params).result_rows
    ]
    keys = [i for i, line in enumerate(plan) if line.strip() == "PrimaryKey"]
    assert keys or (scalar and not any("Parts:" in line for line in plan)), sql
    for i in keys:
        condition = next(line for line in plan[i:] if "Condition:" in line)
        assert "(org in " in condition, (condition, sql)


def _walk(copies: _Copies) -> dict[str, int]:
    """Step a new walk until it ends; its totals."""
    from server.observability import integrity_census

    integrity_census.forget()
    for _ in range(500):
        walk = integrity_census.step(copies)
        assert walk is not None
        if walk.org is None and walk.last is not None:
            return walk.last
    raise AssertionError("the walk did not end")


def _create_copies(ch: Any, prefix: str) -> None:
    """Empty copies of the census tables, with granules of 16 rows so the query log's
    read_rows follows what a statement's range holds."""
    codec = vector_copy_settings(ch)
    for t in TABLES:
        ch.command(
            f"CREATE TABLE loom.{prefix}{t} AS loom.{t} SETTINGS index_granularity = 16",
            settings=codec if t in CODED_TABLES else {},
        )
        if t == "worker_status":
            continue  # the walk's own rows: one part a step
        try:
            ch.command(f"SYSTEM STOP MERGES loom.{prefix}{t}")
        except Exception:  # noqa: BLE001 — no grant: compare on merged parts
            pass


def _expected(ch: Any, prefix: str) -> dict[str, int]:
    from server.memory.domain.memory_types import NON_SEARCHABLE_TYPES

    sql = _retarget(_reference_sql(), prefix)
    return _row(ch, sql, {"unembedded": sorted(NON_SEARCHABLE_TYPES)})


# A slice of one key, of seven, and one larger than any org.
@pytest.mark.parametrize(("seed", "slice_rows"), [(3, 1), (17, 7), (17, 100_000)])
def test_a_finished_census_walk_equals_the_per_invariant_statements(
    ch_client, monkeypatch, seed: int, slice_rows: int
) -> None:
    prefix = f"census_eq_{uuid.uuid4().hex[:8]}_"
    try:
        _create_copies(ch_client, prefix)
        _seed(ch_client, prefix, random.Random(seed))
        expected = _expected(ch_client, prefix)
        copies = _Copies(ch_client, prefix)
        monkeypatch.setattr(settings, "repair_slice_rows", slice_rows)
        got = _walk(copies)
        assert {k: got[k] for k in COUNTS} == expected
        assert all(expected[k] != 0 for k in COUNTS), expected
        # Every read of the three tables names the org, and the primary key prunes it.
        reads = {
            sql: params
            for sql, params in copies.sent
            if re.search(rf"FROM loom\.{prefix}(memory|memory_embeddings|entity_edges)\b", sql)
        }
        for sql, params in reads.items():
            assert re.search(r"\borg (=|>) \{", sql), sql
            if slice_rows == 7:
                _assert_pruned_by_org(ch_client, sql, params)
        if slice_rows != 7:
            return
        # A walk resumed from its stored row by another process ends with the same totals.
        from server.observability import integrity_census

        monkeypatch.setattr(settings, "otel_invariants_probe_s", 0)
        integrity_census.forget()
        walk = integrity_census.step(copies)
        for i in range(500):
            if walk is not None and walk.org is None:
                break
            if i % 3 == 0:
                integrity_census.forget()  # a restart: the row is all it has
            walk = integrity_census.step(copies)
        assert walk is not None and walk.last == got
    finally:
        for t in TABLES:
            ch_client.command(f"DROP TABLE IF EXISTS loom.{prefix}{t}")


def test_a_step_reads_its_slice_not_the_namespace(ch_client, monkeypatch) -> None:
    """One namespace of 3,000 memory rows and 3,000 entity edges, read 100 keys a step: no
    statement of any step reads more than three slices' rows, while the walk still counts
    the namespace once, with all its live rows."""
    now = dt.datetime.now().replace(microsecond=0)
    prefix = f"census_rows_{uuid.uuid4().hex[:8]}_"
    try:
        _create_copies(ch_client, prefix)
        rows = [["o", "big", "a", "-", "-", f"k{i:05}", "v", 1, now, []] for i in range(3000)]
        rows += [["o", "gone", "a", "-", "-", "k", "v", 1, now, []]]
        ch_client.insert(
            f"loom.{prefix}memory",
            rows,
            column_names=[
                "org", "namespace", "agent", "user_id", "session_id", "memory_key", "value",
                "version", "created_at", "entities",
            ],
        )  # fmt: skip
        ch_client.command(
            f"INSERT INTO loom.{prefix}memory (org, namespace, agent, user_id, session_id, "
            "memory_key, value, version, created_at, tombstoned_at) "
            "VALUES ('o', 'gone', 'a', '-', '-', 'k', 'v', 2, now(), now())"
        )
        edges = [["o", "big", f"e{i}", "x", 1, now] for i in range(3000)]
        edges += [["o", ns, f"e{i}", "x", 1, now] for ns in ("edge", "gone") for i in range(10)]
        ch_client.insert(
            f"loom.{prefix}entity_edges",
            edges,
            column_names=["org", "namespace", "entity_a", "entity_b", "co_occur", "last_seen"],
        )
        expected = _expected(ch_client, prefix)
        assert expected["live_rows_unregistered"] == 3000
        assert expected["orphan_graph_namespaces"] == 2  # edge, and gone's tombstoned row
        copies = _Copies(ch_client, prefix)
        monkeypatch.setattr(settings, "repair_slice_rows", 100)
        got = _walk(copies)
        assert {k: got[k] for k in COUNTS} == expected
        ch_client.command("SYSTEM FLUSH LOGS query_log")
        read = ch_client.query(
            "SELECT max(read_rows), count() FROM system.query_log "
            "WHERE log_comment = {tag:String} AND type = 'QueryFinish' "
            "AND query_kind = 'Select' AND event_date >= yesterday()",
            parameters={"tag": prefix},
        ).result_rows[0]
        assert read[1] > 30 and read[0] <= 300, read
    finally:
        for t in TABLES:
            ch_client.command(f"DROP TABLE IF EXISTS loom.{prefix}{t}")


def test_a_step_reads_no_edge_or_chunk_where_memory_lives(ch_client, monkeypatch) -> None:
    """A small namespace with live memory, 2,000 entity edges and 2,000 chunks lies inside
    one slice, between two namespaces of 250 memory rows each, read 100 keys a step: no
    statement reads more than three slices' rows, so its edges and chunks are not read,
    while an edge-only namespace in the same gap is still counted."""
    now = dt.datetime.now().replace(microsecond=0)
    prefix = f"census_gap_{uuid.uuid4().hex[:8]}_"
    try:
        _create_copies(ch_client, prefix)
        rows = [
            ["o", ns, "a", "-", "-", f"k{i:05}", "v", 1, now, []]
            for ns, n in (("a_big", 250), ("m_small", 5), ("z_big", 250))
            for i in range(n)
        ]
        ch_client.insert(
            f"loom.{prefix}memory",
            rows,
            column_names=[
                "org", "namespace", "agent", "user_id", "session_id", "memory_key", "value",
                "version", "created_at", "entities",
            ],
        )  # fmt: skip
        edges = [["o", "m_small", f"e{i}", "x", 1, now] for i in range(2000)]
        edges += [["o", "n_edge", f"e{i}", "x", 1, now] for i in range(10)]
        ch_client.insert(
            f"loom.{prefix}entity_edges",
            edges,
            column_names=["org", "namespace", "entity_a", "entity_b", "co_occur", "last_seen"],
        )
        ch_client.command(
            f"INSERT INTO loom.{prefix}chunks (org, namespace, source_uri, chunk_idx, content, "
            "embedding_model, doc_version, created_at, embedding) "
            "SELECT 'o', 'm_small', concat('u://', toString(number)), 0, 'c', 'm1', 1, now(), "
            f"arrayWithConstant({settings.embedding_dim}, toBFloat16(0)) FROM numbers(2000)"
        )
        expected = _expected(ch_client, prefix)
        assert expected["orphan_graph_namespaces"] == 1  # n_edge
        copies = _Copies(ch_client, prefix)
        monkeypatch.setattr(settings, "repair_slice_rows", 100)
        got = _walk(copies)
        assert {k: got[k] for k in COUNTS} == expected
        # The step whose gap holds m_small and n_edge read the edges.
        graph = [p for sql, p in copies.sent if "entity_edges" in sql]
        assert any(p.get("ns_lo") == "a_big" and p.get("ns_hi") == "z_big" for p in graph)
        ch_client.command("SYSTEM FLUSH LOGS query_log")
        read = ch_client.query(
            "SELECT max(read_rows), count() FROM system.query_log "
            "WHERE log_comment = {tag:String} AND type = 'QueryFinish' "
            "AND query_kind = 'Select' AND event_date >= yesterday()",
            parameters={"tag": prefix},
        ).result_rows[0]
        assert read[1] > 10 and read[0] <= 300, read
    finally:
        for t in TABLES:
            ch_client.command(f"DROP TABLE IF EXISTS loom.{prefix}{t}")


def test_the_edge_statement_reads_a_collection_once(ch_client) -> None:
    """A knowledge collection of 1,000 entity edges and 100 chunks, with no memory, beside
    an edge-only namespace: the statement that counts orphaned graphs reads each edge once
    and only the collection's chunks, and counts the edge-only namespace alone."""
    now = dt.datetime.now().replace(microsecond=0)
    prefix = f"census_kb_{uuid.uuid4().hex[:8]}_"
    try:
        _create_copies(ch_client, prefix)
        ch_client.insert(
            f"loom.{prefix}memory",
            [["o", ns, "a", "-", "-", "k", "v", 1, now, []] for ns in ("a", "z")],
            column_names=[
                "org", "namespace", "agent", "user_id", "session_id", "memory_key", "value",
                "version", "created_at", "entities",
            ],
        )  # fmt: skip
        edges = [["o", "kb", f"e{i}", "x", 1, now] for i in range(1000)]
        edges += [["o", "orphan", f"e{i}", "x", 1, now] for i in range(10)]
        ch_client.insert(
            f"loom.{prefix}entity_edges",
            edges,
            column_names=["org", "namespace", "entity_a", "entity_b", "co_occur", "last_seen"],
        )
        for ns, n in (("kb", 100), ("other", 2000)):
            ch_client.command(
                f"INSERT INTO loom.{prefix}chunks (org, namespace, source_uri, chunk_idx, "
                "content, embedding_model, doc_version, created_at, embedding) "
                f"SELECT 'o', '{ns}', concat('u://', toString(number)), 0, 'c', 'm1', 1, "
                f"now(), arrayWithConstant({settings.embedding_dim}, toBFloat16(0)) "
                f"FROM numbers({n})"
            )
        expected = _expected(ch_client, prefix)
        assert expected["orphan_graph_namespaces"] == 1  # orphan
        copies = _Copies(ch_client, prefix)
        got = _walk(copies)
        assert {k: got[k] for k in COUNTS} == expected
        ch_client.command("SYSTEM FLUSH LOGS query_log")
        read = ch_client.query(
            "SELECT read_rows FROM system.query_log "
            "WHERE log_comment = {tag:String} AND type = 'QueryFinish' "
            "AND query LIKE '%entity_edges%' AND query LIKE '%chunks%' "
            "AND event_date >= yesterday()",
            parameters={"tag": prefix},
        ).result_rows
        # 1,010 edges, two memory rows and 100 chunks, in granules of 16
        assert read and all(r[0] < 1_400 for r in read), read
    finally:
        for t in TABLES:
            ch_client.command(f"DROP TABLE IF EXISTS loom.{prefix}{t}")


def test_the_fast_probe_reads_no_vector_row(ch_client, monkeypatch) -> None:
    """loom.vectors.stored_rows comes from the parts' metadata: the fast statement reads
    no row of loom.memory_embeddings, and counts what system.parts holds."""
    from server.observability import otel_probes

    tag = f"fast_probe_{uuid.uuid4().hex[:8]}"

    class _Tagged:
        def query(self, sql: str, **kwargs: Any) -> Any:
            from server.observability.otel_probe_client import database_parameters

            return ch_client.query(
                sql, parameters=database_parameters(), settings={"log_comment": tag}
            )

    monkeypatch.setattr(otel_probes, "_probe_client", lambda: _Tagged())
    monkeypatch.setattr(otel_probes, "_probe_invariants_cached", dict)
    out = otel_probes._probe_state()
    parts = ch_client.query(
        "SELECT sum(rows) FROM system.parts WHERE database = 'loom' "
        "AND table = 'memory_embeddings' AND active AND NOT startsWith(name, 'patch')"
    ).result_rows[0][0]
    assert out["vectors_stored_rows"] == int(parts or 0)
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    tables = ch_client.query(
        "SELECT tables FROM system.query_log WHERE log_comment = {tag:String} "
        "AND type = 'QueryFinish'",
        parameters={"tag": tag},
    ).result_rows
    assert tables and not any("loom.memory_embeddings" in t for (ts,) in tables for t in ts)
