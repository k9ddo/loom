"""memory.consolidate must not corrupt or hide data.

(a) the canonical merged row carries the UNION of the sources' facets and
    the earliest validity anchors, and every persisted column;
(b) merged-from rows are tombstoned with a FULL version row (RMT FINAL
    would otherwise zero memory_id/tags/entities/created_at/... and leave
    memory.restore nothing to restore);
(c) a cluster whose merge LLM call fails is logged and recorded in
    loom.consolidation_runs with status='failed';
(d) a failing consolidation_runs insert is logged, not swallowed.

CH-free: stub client / LLM / embedder / repo lookups.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from server.core import org_quota, pg
from server.core.errors import ValidationError
from server.memory.api.models_admin import MemoryConsolidateInput
from server.memory.app import consolidate
from server.memory.app.consolidate import (
    _consolidation_canonical_row,
    _summary_sensitivity,
    handle_memory_consolidate,
)
from server.memory.store import (
    EMBEDDING_PERSISTED_COLS,
    MEMORY_PERSISTED_COLS,
    MemoryRow,
    pg_held,
    pg_memory,
)
from server.observability import degradations
from tests.unit.ch_fake import namespace_identity
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl
from tests.unit.memory_store import heads_from

pytestmark = pytest.mark.usefixtures("no_blacklisted_values")

_T0 = datetime(2024, 1, 1, 12, 0, 0)
# the rows of `_two_row_cluster`
_FOOD_ID = "22222222-2222-2222-2222-222222222222"
_NAME_ID = "11111111-1111-1111-1111-111111111111"


def _cand(key: str, mid: str, *, age_days: int, emb: list[float], **over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "memory_id": mid,
        "memory_key": key,
        "memory_type": "semantic",
        "value": f"value of {key}",
        "created_at": _T0 - timedelta(days=age_days),
        "tags": [],
        "files": [],
        "concepts": [],
        "valid_at": None,
        "temporal_anchor": None,
        "embedding": emb,
        "entities": ["bowie"],
        "content_sha256": "a" * 64,  # what `_existing` holds, so the merge retires it
        "version": 5,
        "session_id": "-",  # the canonical row's session, so a same-key merge writes over it
    }
    row.update(over)
    return row


def _input(**over: Any) -> MemoryConsolidateInput:
    base: dict[str, Any] = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "min_age_seconds": 0,
        "similarity_threshold": 0.8,
    }
    base.update(over)
    return MemoryConsolidateInput(**base)


# ----------------------------------------------------------------------
# (a) canonical row
# ----------------------------------------------------------------------


def test_canonical_row_unions_facets_and_takes_earliest_anchors() -> None:
    cluster = [
        _cand(
            "dog_name",
            "11111111-1111-1111-1111-111111111111",
            age_days=10,
            emb=[1, 0, 0, 0],
            tags=["pet"],
            files=["a.py"],
            concepts=["dog"],
            valid_at=datetime(2023, 5, 1),
            temporal_anchor=datetime(2023, 5, 2),
            entities=["bowie"],
        ),
        _cand(
            "dog_food",
            "22222222-2222-2222-2222-222222222222",
            age_days=1,
            emb=[1, 0, 0, 0],
            tags=["pet", "food"],
            files=["b.py"],
            concepts=["kibble"],
            valid_at=datetime(2023, 6, 1),
            temporal_anchor=None,
            entities=["bowie", "acana"],
        ),
    ]
    row = _consolidation_canonical_row(
        _input(),
        cluster,
        canonical_key="dog",
        canonical_value="Bowie eats Acana.",
        content_sha256="0" * 64,
        version=1,
        now=_T0,
        sensitivity=_summary_sensitivity(cluster, "Bowie eats Acana."),
    )
    assert row["tags"] == ["pet", "food"]
    assert row["entities"] == ["bowie", "acana"]
    assert row["files"] == ["a.py", "b.py"]
    assert row["concepts"] == ["dog", "kibble"]
    assert row["valid_at"] == datetime(2023, 5, 1)
    assert row["temporal_anchor"] == datetime(2023, 5, 2)
    assert row["pinned"] == 0
    assert row["memory_type"] == "semantic"
    assert row["capture_origin"] == ""
    missing = [c for c in MEMORY_PERSISTED_COLS if c not in row]
    assert not missing, f"canonical row missing {missing}"
    # New canonical key -> fresh id, created now.
    assert row["memory_id"] not in {c["memory_id"] for c in cluster}
    assert row["created_at"] == _T0


def test_canonical_row_overwriting_a_merged_key_keeps_its_identity() -> None:
    cluster = [
        _cand("dog_name", "11111111-1111-1111-1111-111111111111", age_days=10, emb=[1, 0]),
        _cand("dog_food", "22222222-2222-2222-2222-222222222222", age_days=1, emb=[1, 0]),
    ]
    row = _consolidation_canonical_row(
        _input(),
        cluster,
        canonical_key="dog_food",
        canonical_value="v",
        content_sha256="0" * 64,
        version=1,
        now=_T0,
        sensitivity=_summary_sensitivity(cluster, "v"),
    )
    assert row["memory_id"] == "22222222-2222-2222-2222-222222222222"
    assert row["created_at"] == cluster[1]["created_at"]


# ----------------------------------------------------------------------
# Fakes for the full handler
# ----------------------------------------------------------------------


class _CH:
    def __init__(self, rows: list[dict[str, Any]], *, fail_runs_insert: bool = False) -> None:
        self.rows = rows
        self.inserts: list[tuple[str, list[dict[str, Any]]]] = []
        self.executes: list[str] = []
        self.fail_runs_insert = fail_runs_insert
        self.reads: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql, params=None):
        self.reads.append((sql, dict(params or {})))
        if "FROM loom.memory FINAL" in sql and "PREWHERE (org, namespace" in sql:
            from server.memory.store import build_memory_version_row, identity_key

            heads = {
                identity_key(r): r
                for r in [
                    build_memory_version_row(_existing(str(r["memory_id"]), str(r["memory_key"])))
                    for r in self.rows
                ]
            }
            for table, rows in self.inserts:
                if table == "loom.memory":
                    for row in rows:
                        key = identity_key(row)
                        if key not in heads or int(row["version"]) >= int(heads[key]["version"]):
                            heads[key] = row
            return [heads[key] for key in (params or {})["keys"] if key in heads]
        return list(self.rows)

    async def execute(self, sql, params=None):
        self.executes.append(sql)

    async def insert(self, table, rows, settings=None):
        if table == "loom.consolidation_runs" and self.fail_runs_insert:
            raise RuntimeError("CH down")
        self.inserts.append((table, rows))


class _LLM:
    provider = "fake"
    model = "fake-merge"

    def __init__(self, text: str) -> None:
        self.text = text

    async def complete(self, system, user, max_tokens=256):
        class _R:
            text = self.text
            tokens_in = 11
            tokens_out = 7

        return _R()


class _Emb:
    model_name = "fake-emb"
    dim = 4

    async def embed(self, text):
        return [1.0, 0.0, 0.0, 0.0]

    async def embed_many(self, texts):
        return [await self.embed(text) for text in texts]


def test_rows_naming_one_entity_under_two_names_share_it_and_a_hidden_name_none() -> None:
    """Below the similarity that merges on its own, two rows merge only on a shared
    entity, read through the namespace's identity: `bowie` and `david bowie` joined are
    one entity, and a name a person hides is shared by nobody. Fails when overlap is read
    from the names as written."""
    a = _cand("a", "a", age_days=2, emb=[1.0, 0.0], entities=["bowie"])
    b = _cand("b", "b", age_days=1, emb=[0.88, 0.475], entities=["david bowie"])
    names = namespace_identity({"bowie": "david bowie"}, hidden=["todo"])
    assert len(consolidate._cluster_rows([a, b], 0.85)) == 2
    assert len(consolidate._cluster_rows([a, b], 0.85, names)) == 1
    hidden = [{**r, "entities": ["todo"]} for r in (a, b)]
    assert len(consolidate._cluster_rows(hidden, 0.85)) == 1
    assert len(consolidate._cluster_rows(hidden, 0.85, names)) == 2


@pytest.mark.asyncio
async def test_the_handler_reads_entity_overlap_through_the_namespace_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two rows below the similarity that merges on its own, naming `bowie` and `david
    bowie`, are one cluster when the namespace's identity joins the two names. When that
    read fails they stay apart, compared as written, and `identity_unavailable` is noted.
    Fails when the handler stops reading the identity or stops noting its fallback."""
    rows = [
        _cand("a", _NAME_ID, age_days=2, emb=[1.0, 0.0, 0.0, 0.0], entities=["bowie"]),
        _cand("b", _FOOD_ID, age_days=1, emb=[0.88, 0.475, 0.0, 0.0], entities=["david bowie"]),
    ]

    async def joined(org: str, namespace: str, *, ch: Any = None) -> Any:
        assert (org, namespace) == ("o", "n")
        return namespace_identity({"bowie": "david bowie"})

    async def down(org: str, namespace: str, *, ch: Any = None) -> Any:
        raise RuntimeError("down")

    _wire(monkeypatch, _CH(rows), _LLM("Sorry, I cannot merge these."))
    monkeypatch.setattr(consolidate.identity, "namespace_mapping", joined)
    degradations.begin()
    assert (await handle_memory_consolidate(_input(similarity_threshold=0.85))).clusters_found == 1
    assert degradations.current() == []

    monkeypatch.setattr(consolidate.identity, "namespace_mapping", down)
    out = await handle_memory_consolidate(_input(similarity_threshold=0.85))
    assert out.clusters_found == 0
    assert degradations.current() == ["memory.consolidate: identity_unavailable (RuntimeError)"]


def _existing(mid: str, key: str) -> MemoryRow:
    return MemoryRow(
        memory_id=mid,
        org="o",
        namespace="n",
        agent="a",
        user_id="u",
        session_id="-",
        memory_key=key,
        memory_type="semantic",
        value=f"value of {key}",
        confidence=0.9,
        version=5,
        pinned=False,
        created_at=_T0 - timedelta(days=10),
        expires_at=None,
        tags=["pet"],
        entities=["bowie"],
        content_sha256="a" * 64,
        run_id="r1",
    )


def _wire(monkeypatch: pytest.MonkeyPatch, ch: _CH, llm: _LLM, *, guard: bool = False) -> None:
    import server.core.ch as chmod
    import server.embedding as embmod
    import server.llm.client as llmmod
    from server.memory.store import lifecycle

    monkeypatch.setattr(chmod, "get_client", lambda: ch)
    monkeypatch.setattr(embmod, "get_embedder", lambda: _Emb())
    monkeypatch.setattr(llmmod, "get_llm_client", lambda: llm)
    # These fixtures' values are "value of <key>" placeholders and the fake
    # merges are unrelated sentences; the merge guard would
    # refuse every one of them. It has its own test below.
    from server.memory.domain import merge_guard

    if not guard:
        monkeypatch.setattr(
            merge_guard,
            "merge_preserves",
            lambda sources, merged: merge_guard.MergeVerdict(ok=True),
        )

    async def _get_by_id(mid, *, org=None, ch=None, **kw):
        key = {r["memory_id"]: r["memory_key"] for r in ch_rows_by_id}.get(mid, "k")
        return _existing(mid, key)

    async def _get_by_key(identity, *, memory_key, **kw):
        # the canonical key's head: the merged row there, if the cluster read one
        mid = next((r["memory_id"] for r in ch_rows_by_id if r["memory_key"] == memory_key), None)
        return _existing(mid, memory_key) if mid is not None else None

    ch_rows_by_id = ch.rows
    monkeypatch.setattr(lifecycle, "heads_by_ids", heads_from(_get_by_id))
    monkeypatch.setattr("server.memory.store.get_by_key", _get_by_key)


def _two_row_cluster() -> list[dict[str, Any]]:
    return [
        _cand(
            "dog_food",
            "22222222-2222-2222-2222-222222222222",
            age_days=1,
            emb=[1.0, 0.0, 0.0, 0.0],
            tags=["food"],
        ),
        _cand(
            "dog_name",
            "11111111-1111-1111-1111-111111111111",
            age_days=10,
            emb=[0.99, 0.01, 0.0, 0.0],
            tags=["pet"],
        ),
    ]


@pytest.mark.asyncio
async def test_the_candidate_read_binds_the_types_judged_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A row judged alone under another key is another row: the read leaves every one out.
    from server.memory.domain.memory_types import JUDGED_ALONE_TYPES

    ch = _CH([])
    _wire(monkeypatch, ch, _LLM("{}"))
    await handle_memory_consolidate(_input())
    sql, params = ch.reads[0]
    assert "m.memory_type NOT IN {unmerged:Array(String)}" in sql
    assert params["unmerged"] == sorted(JUDGED_ALONE_TYPES)
    # every parameter the statement names is bound: ClickHouse refuses the read otherwise
    assert set(re.findall(r"\{(\w+):", sql)) == set(params)
    assert params["sent"] == ["_none_", "_parse_failed_"]  # the entity extractor's marks


# ----------------------------------------------------------------------
# (b) tombstone mirrors every column
# ----------------------------------------------------------------------


@pytest.mark.asyncio
async def test_merged_from_rows_get_full_tombstone_version_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _CH(_two_row_cluster())
    _wire(
        monkeypatch,
        ch,
        _LLM(json.dumps({"canonical_key": "dog", "canonical_value": "Bowie eats Acana kibble."})),
    )
    # The embeddings mirror is exercised by its own tests below; the stub CH
    # answers every query with the cluster rows, so keep it out of this one.
    from server.memory import store as _mr

    async def _no_emb_tomb(*a, **k):
        return 0

    monkeypatch.setattr(_mr, "tombstone_embeddings_for_key", _no_emb_tomb)
    out = await handle_memory_consolidate(_input())
    assert out.clusters_found == 1 and len(out.consolidated) == 1
    assert out.clusters_failed == 0
    # No partial-column INSERT..SELECT tombstone.
    assert ch.executes == []

    mem_rows = [r for t, rows in ch.inserts if t == "loom.memory" for r in rows]
    tombstones = [r for r in mem_rows if r.get("tombstoned_at") is not None]
    assert {r["memory_key"] for r in tombstones} == {"dog_name", "dog_food"}
    for row in tombstones:
        missing = [c for c in MEMORY_PERSISTED_COLS if c not in row]
        assert not missing, f"tombstone for {row['memory_key']} missing {missing}"
        # The columns a partial INSERT..SELECT would zero are carried forward.
        assert row["memory_id"] in {
            "11111111-1111-1111-1111-111111111111",
            "22222222-2222-2222-2222-222222222222",
        }
        assert row["tags"] == ["pet"] and row["entities"] == ["bowie"]
        assert row["created_at"] == _T0 - timedelta(days=10)
        assert row["content_sha256"] == "a" * 64
        assert row["run_id"] == "r1"
        assert row["version"] > 5

    canonical = [r for r in mem_rows if r.get("tombstoned_at") is None]
    assert len(canonical) == 1
    assert canonical[0]["memory_key"] == "dog"
    assert canonical[0]["tags"] == ["pet", "food"]  # oldest-first union
    assert canonical[0]["entities"] == ["bowie"]
    emb_rows = [r for t, rows in ch.inserts if t == "loom.memory_embeddings" for r in rows]
    assert len(emb_rows) == 1
    assert emb_rows[0]["tags"] == ["pet", "food"]
    assert not [c for c in EMBEDDING_PERSISTED_COLS if c not in emb_rows[0]]

    runs = [r for t, rows in ch.inserts if t == "loom.consolidation_runs" for r in rows]
    assert len(runs) == 1 and runs[0]["status"] == "written"


@pytest.mark.asyncio
async def test_merged_from_rows_are_tombstoned_on_the_embeddings_table_too(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Search reads memory_embeddings: a merged-from row tombstoned only in
    loom.memory must not surface beside the canonical."""
    from server.memory import store as memory_repo

    ch = _CH(_two_row_cluster())
    _wire(
        monkeypatch,
        ch,
        _LLM(json.dumps({"canonical_key": "dog", "canonical_value": "Bowie eats Acana kibble."})),
    )
    calls: list[tuple[str, str, datetime]] = []
    versions: list[int] = []

    async def _tomb(org, ns, agent, user_id, session_id, key, *, ts, version, ch=None):
        calls.append((session_id, key, ts))
        versions.append(version)
        return 1

    monkeypatch.setattr(memory_repo, "tombstone_embeddings_for_key", _tomb)
    out = await handle_memory_consolidate(_input())
    assert len(out.consolidated) == 1
    assert sorted(k for _, k, _ in calls) == ["dog_food", "dog_name"], (
        "every merged-from key, not the canonical"
    )
    assert all(isinstance(ts, datetime) for _, _, ts in calls)
    # Each vector retire carries the memory tombstone's version.
    mem_rows = [r for t, rows in ch.inserts if t == "loom.memory" for r in rows]
    assert set(versions) == {r["version"] for r in mem_rows if r.get("tombstoned_at") is not None}


@pytest.mark.asyncio
@pytest.mark.parametrize("canonical", ["dog_food", "dog_name"])
async def test_a_canonical_named_like_a_source_still_tombstones_the_rest(
    monkeypatch: pytest.MonkeyPatch, canonical: str
) -> None:
    """The model may keep one of the merged keys as the canonical (the documented
    overwrite path): every other source is still tombstoned on the embeddings
    table, and the run is still recorded as written."""
    from server.memory import store as memory_repo

    ch = _CH(_two_row_cluster())
    _wire(
        monkeypatch,
        ch,
        _LLM(json.dumps({"canonical_key": canonical, "canonical_value": "Bowie eats Acana."})),
    )
    calls: list[str] = []

    async def _tomb(org, ns, agent, user_id, session_id, key, *, ts, version, ch=None):
        calls.append(key)
        return 1

    monkeypatch.setattr(memory_repo, "tombstone_embeddings_for_key", _tomb)
    out = await handle_memory_consolidate(_input())
    assert len(out.consolidated) == 1
    assert calls == [k for k in ("dog_food", "dog_name") if k != canonical]
    runs = [r for t, rows in ch.inserts if t == "loom.consolidation_runs" for r in rows]
    assert [r["status"] for r in runs] == ["written"]


def test_tombstone_embeddings_for_key_mirrors_every_column_and_sets_the_stamp() -> None:
    import asyncio
    from unittest.mock import AsyncMock, patch

    from server.memory import store as mr
    from server.memory.store import embeddings

    ch = AsyncMock()
    ch.query_all.return_value = [
        {
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "user_id": "-",
            "session_id": "s1",
            "memory_key": "dog_name",
            "status": "active",
            "embedding": [0.1, 0.2],
            "embedding_dim": 2,
            "embedding_model": "m",
            "content_excerpt": "x",
            "tombstoned_at": None,
            "tags": ["pet"],
        }
    ]
    inserted: list[dict[str, Any]] = []

    async def fake_insert(rows, *, ch=None):
        inserted.extend(rows)
        return list(rows)

    ts = datetime(2026, 9, 11, 12, 0, 0)
    with patch.object(embeddings, "insert_embedding_rows", new=fake_insert):
        n = asyncio.run(
            mr.tombstone_embeddings_for_key(
                "o", "n", "a", "-", "s1", "dog_name", ts=ts, version=7, ch=ch
            )
        )
    assert n == 1 and inserted[0]["tombstoned_at"] == ts
    assert inserted[0]["embedding"] == [0.1, 0.2] and inserted[0]["tags"] == ["pet"], (
        "vector + facets carried"
    )
    assert not [c for c in EMBEDDING_PERSISTED_COLS if c not in inserted[0]]


# ----------------------------------------------------------------------
# (c) failed merge is recorded, (d) failing run insert is logged
# ----------------------------------------------------------------------


@pytest.mark.asyncio
async def test_failed_merge_writes_failed_run_row_and_warns(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ch = _CH(_two_row_cluster())
    _wire(monkeypatch, ch, _LLM("Sorry, I cannot merge these."))
    with caplog.at_level(logging.WARNING, logger="server.memory.app.consolidate"):
        out = await handle_memory_consolidate(_input())
    assert out.clusters_found == 1
    assert out.consolidated == []
    assert out.clusters_failed == 1
    # Nothing was written to the memory tables.
    assert not [t for t, _ in ch.inserts if t in ("loom.memory", "loom.memory_embeddings")]
    runs = [r for t, rows in ch.inserts if t == "loom.consolidation_runs" for r in rows]
    assert len(runs) == 1
    assert runs[0]["status"] == "failed"
    assert "no JSON object" in runs[0]["failure_reason"]
    assert runs[0]["source_memory_keys"] == ["dog_name", "dog_food"]
    assert any("merge failed" in rec.getMessage() for rec in caplog.records)


@pytest.mark.asyncio
async def test_consolidation_runs_insert_failure_is_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ch = _CH(_two_row_cluster(), fail_runs_insert=True)
    _wire(
        monkeypatch,
        ch,
        _LLM(json.dumps({"canonical_key": "dog", "canonical_value": "Bowie eats Acana kibble."})),
    )
    with caplog.at_level(logging.WARNING, logger="server.memory.app.consolidate"):
        out = await handle_memory_consolidate(_input())
    assert len(out.consolidated) == 1  # the merge itself succeeded
    assert any("consolidation_runs insert failed" in rec.getMessage() for rec in caplog.records)


# --- merges run concurrently, results keep cluster order ------


@pytest.mark.asyncio
async def test_consolidate_results_follow_cluster_order_not_completion_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three clusters whose merge calls complete in reverse order are still reported in
    the order their merges started, the cluster order."""
    import asyncio

    from server.settings import settings

    assert "Later entries update earlier ones, never the reverse" in consolidate._MERGE_SYSTEM
    monkeypatch.setattr(settings, "consolidation_merge_concurrency", 3)
    rows = [
        _cand(f"{topic}{i}", f"{n}{i}" * 8, age_days=i, emb=emb, entities=[topic])
        for n, (topic, emb) in enumerate(
            [("a", [1.0, 0, 0, 0]), ("b", [0, 1.0, 0, 0]), ("c", [0, 0, 1.0, 0])]
        )
        for i in (1, 2)
    ]
    started: list[str] = []
    finished: list[str] = []
    gates = {t: asyncio.Event() for t in "abc"}

    class _Gated(_LLM):
        async def complete(self, system, user, max_tokens=256):
            topic = next(t for t in "abc" if f"{t}1" in user)
            started.append(topic)
            if len(started) == 3:  # all three are in flight: release them newest first
                gates[topic].set()
            await gates[topic].wait()
            finished.append(topic)
            if len(started) > len(finished):
                gates[started[-1 - len(finished)]].set()
            self.text = json.dumps({"canonical_key": topic, "canonical_value": f"{topic} merged"})
            return await super().complete(system, user, max_tokens)

    _wire(monkeypatch, _CH(rows), _Gated(""))
    out = await handle_memory_consolidate(_input(dry_run=True))
    assert len(started) == 3 and finished == started[::-1]
    assert [r.canonical_key for r in out.consolidated] == started


# --- a preview costs the model calls of a merge and leaves no run ------


@pytest.mark.asyncio
async def test_a_dry_run_asks_the_model_per_cluster_and_records_no_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """What the op's description and its `dry_run` field say. A preview that skips the
    model call, writes a memory row or records a consolidation run fails here, and so
    does either text when it stops saying what a preview costs and leaves."""
    from server.memory import store as _mr
    from server.transport.mcp_descriptions import TOOL_DESCRIPTIONS

    def _rows() -> list[dict[str, Any]]:
        cat = {"entities": ["mog"]}
        food, name = "44444444-4444-4444-4444-444444444444", "33333333-3333-3333-3333-333333333333"
        return [
            *_two_row_cluster(),
            _cand("cat_food", food, age_days=2, emb=[0, 1.0, 0, 0], **cat),
            _cand("cat_name", name, age_days=9, emb=[0, 0.99, 0.01, 0], **cat),
        ]

    class _Asked(_LLM):
        """Merges the dog cluster and answers the cat cluster with no JSON object."""

        def __init__(self) -> None:
            super().__init__("")
            self.asked: list[str] = []

        async def complete(self, system, user, max_tokens=256):
            dog = "dog_name" in user
            self.asked.append("dog" if dog else "cat")
            merged = {"canonical_key": "dog", "canonical_value": "Bowie eats Acana kibble."}
            self.text = json.dumps(merged) if dog else "Sorry, I cannot merge these."
            return await super().complete(system, user, max_tokens)

    async def _no_emb_tomb(*a, **k):  # the stub answers every read with the cluster rows
        return 0

    monkeypatch.setattr(_mr, "tombstone_embeddings_for_key", _no_emb_tomb)

    # A merging call first: the stub records the rows and the runs a preview must not leave.
    llm = _Asked()
    merging = _CH(_rows())
    _wire(monkeypatch, merging, llm)
    written = await handle_memory_consolidate(_input())
    assert sorted(llm.asked) == ["cat", "dog"]
    assert len(written.consolidated) == 1 and written.clusters_failed == 1
    assert {"loom.memory", "loom.consolidation_runs"} <= {table for table, _ in merging.inserts}
    runs = [r for t, rows in merging.inserts if t == "loom.consolidation_runs" for r in rows]
    assert sorted(r["status"] for r in runs) == ["failed", "written"]

    llm = _Asked()
    preview = _CH(_rows())
    _wire(monkeypatch, preview, llm)
    out = await handle_memory_consolidate(_input(dry_run=True))
    # one model call per cluster, the cluster the merge fails on included, and its tokens
    assert sorted(llm.asked) == ["cat", "dog"]
    assert (out.tokens_in, out.tokens_out) == (22, 14)
    assert out.clusters_found == 2 and out.clusters_failed == 1
    assert [(r.canonical_key, r.merged_keys) for r in out.consolidated] == [
        ("dog", ["dog_name", "dog_food"])
    ]
    # no canonical row, no tombstone, and no run for the merged cluster or the failed one
    assert preview.inserts == [] and preview.executes == []

    texts = {
        "description": TOOL_DESCRIPTIONS["memory.consolidate"],
        "dry_run": MemoryConsolidateInput.model_fields["dry_run"].description or "",
    }
    for name, text in texts.items():
        assert "one model call per cluster" in text, (name, text)
        assert "no consolidation run" in text, (name, text)
        # the op's audit row is left by a preview too
        assert "no record" not in text and "writes nothing" not in text, (name, text)
    # the description ties the cost to the preview; the field is about the preview already
    assert "also under `dry_run`" in texts["description"]


_MERGED = json.dumps({"canonical_key": "dog", "canonical_value": "Bowie eats Acana kibble."})


@pytest.mark.asyncio
async def test_a_dry_run_carries_the_hash_and_the_members_with_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A preview without the members' ids and hashes, or with a hash over other parts
    # than the ones an apply sends back, cannot be applied.
    from server.memory.domain.consolidate_hash import cluster_hash

    rows = _two_row_cluster()
    rows[0]["value"] = "Bowie eats Acana. " + "x" * 600  # dog_food, the newer row
    rows[0]["content_sha256"] = b"c" * 64  # as the native client reads a FixedString
    rows[1]["value"] = json.dumps('The dog is named "Bowie".')  # as memory.set stores it
    ch = _CH(rows)
    _wire(monkeypatch, ch, _LLM(_MERGED))
    out = await handle_memory_consolidate(_input(dry_run=True))
    (previewed,) = out.consolidated
    assert (
        [m.model_dump() for m in previewed.members]
        == [  # oldest first
            {
                "memory_key": "dog_name",
                "memory_id": _NAME_ID,
                "content_sha256": "a" * 64,
                "value": 'The dog is named "Bowie".',
                "value_truncated": False,
            },
            {
                "memory_key": "dog_food",
                "memory_id": _FOOD_ID,
                "content_sha256": "c" * 64,
                "value": ("Bowie eats Acana. " + "x" * 600)[:600],
                "value_truncated": True,
            },
        ]
    )
    assert previewed.cluster_hash == cluster_hash(
        consolidate._hash_key(),
        org="o",
        namespace="n",
        agent="a",
        user_id="u",
        members=[(_FOOD_ID, "dog_food", "c" * 64), (_NAME_ID, "dog_name", "a" * 64)],
        canonical_key="dog",
        canonical_value="Bowie eats Acana kibble.",
    )
    assert re.fullmatch(r"[0-9a-f]{64}", previewed.cluster_hash)
    assert (previewed.merged_keys, previewed.cluster_size) == (["dog_name", "dog_food"], 2)


@pytest.mark.asyncio
async def test_a_merging_call_carries_no_hash(monkeypatch: pytest.MonkeyPatch) -> None:
    # Its result is written: a hash there would offer an apply of what is already merged.
    async def _no_emb_tomb(*_a: Any, **_k: Any) -> int:
        return 0

    monkeypatch.setattr("server.memory.store.tombstone_embeddings_for_key", _no_emb_tomb)
    ch = _CH(_two_row_cluster())
    _wire(monkeypatch, ch, _LLM(_MERGED))
    out = await handle_memory_consolidate(_input())
    (merged,) = out.consolidated
    assert (merged.cluster_hash, merged.members) == ("", [])
    assert merged.merged_keys == ["dog_name", "dog_food"]


def test_canonical_row_inherits_the_most_sensitive_source() -> None:
    """A 'medium' source (an email) merged into a canonical row must not come
    out unlabelled — the label rides with the content it describes."""
    cluster = [
        _cand(
            "contact",
            "11111111-1111-1111-1111-111111111111",
            age_days=3,
            emb=[1, 0, 0, 0],
            tags=[],
            files=[],
            concepts=[],
            valid_at=None,
            temporal_anchor=None,
            entities=[],
        ),
        _cand(
            "contact2",
            "22222222-2222-2222-2222-222222222222",
            age_days=1,
            emb=[1, 0, 0, 0],
            tags=[],
            files=[],
            concepts=[],
            valid_at=None,
            temporal_anchor=None,
            entities=[],
        ),
    ]
    cluster[0]["sensitivity"] = "medium"
    row = _consolidation_canonical_row(
        _input(),
        cluster,
        canonical_key="contact",
        canonical_value="Owner prefers email.",
        content_sha256="0" * 64,
        version=1,
        now=_T0,
        sensitivity=_summary_sensitivity(cluster, "Owner prefers email."),
    )
    assert row["sensitivity"] == "medium" and "sensitivity:medium" in row["tags"]
    # unlabelled sources, but the merged text itself carries a contact detail
    for c in cluster:
        c["sensitivity"] = ""
    row = _consolidation_canonical_row(
        _input(),
        cluster,
        canonical_key="contact",
        canonical_value="Owner: ops@example.com",
        content_sha256="0" * 64,
        version=1,
        now=_T0,
        sensitivity=_summary_sensitivity(cluster, "Owner: ops@example.com"),
    )
    assert row["sensitivity"] == "medium"
    row = _consolidation_canonical_row(
        _input(),
        cluster,
        canonical_key="contact",
        canonical_value="Owner prefers email.",
        content_sha256="0" * 64,
        version=1,
        now=_T0,
        sensitivity=_summary_sensitivity(cluster, "Owner prefers email."),
    )
    assert row["sensitivity"] == ""


# ----------------------------------------------------------------------
# (e) the merge guard: a lossy merge is refused, the sources stay
# ----------------------------------------------------------------------


@pytest.mark.asyncio
async def test_lossy_merge_is_refused_and_sources_stay(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    rows = _two_row_cluster()
    rows[0]["value"] = "Bowie eats Acana kibble, 300 g a day."
    rows[1]["value"] = "The dog adopted on 3 March 2023 is named Bowie."
    ch = _CH(rows)
    _wire(
        monkeypatch,
        ch,
        _LLM(
            json.dumps(
                {"canonical_key": "dog", "canonical_value": "The dog Bowie eats Acana kibble."}
            )
        ),
        guard=True,
    )

    with caplog.at_level(logging.WARNING, logger="server.memory.app.consolidate"):
        out = await handle_memory_consolidate(_input())
    assert out.clusters_found == 1 and out.consolidated == []
    assert out.clusters_failed == 1 and out.clusters_refused_lossy == 1
    assert not [t for t, _ in ch.inserts if t in ("loom.memory", "loom.memory_embeddings")]
    runs = [r for t, rs in ch.inserts if t == "loom.consolidation_runs" for r in rs]
    # a refusal is a `failed` run: the ledger's column lists no status of its own for it
    assert len(runs) == 1 and runs[0]["status"] == "failed"
    assert runs[0]["failure_reason"].startswith("merge lost distinguishing values: ")
    # what was lost, by kind and count: the sources' values never reach the run table
    assert "dates: 1" in runs[0]["failure_reason"] and "quantities: 1" in runs[0]["failure_reason"]
    assert "300" not in runs[0]["failure_reason"] and "march" not in runs[0]["failure_reason"]
    # a merge that keeps every value goes through
    ch2 = _CH(_two_row_cluster())
    for r in ch2.rows:
        r["value"] = {
            "dog_food": "Bowie eats Acana kibble, 300 g a day.",
            "dog_name": "The dog adopted on 3 March 2023 is named Bowie.",
        }[r["memory_key"]]
    _wire(
        monkeypatch,
        ch2,
        _LLM(
            json.dumps(
                {
                    "canonical_key": "dog",
                    "canonical_value": "Bowie, the dog adopted on 3 March 2023, eats Acana kibble, 300 g a day.",
                }
            )
        ),
        guard=True,
    )
    out2 = await handle_memory_consolidate(_input())
    assert out2.clusters_refused_lossy == 0 and len(out2.consolidated) == 1


@pytest.mark.asyncio
async def test_the_merge_guard_refuses_a_cluster_a_shared_entity_alone_formed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two rows at a cosine of 0.88, under the 0.92 that clusters with no shared entity,
    are one cluster through the entity both carry. Fails when such a cluster is merged
    without the guard: the summary below drops a date and a quantity."""
    rows = _two_row_cluster()
    rows[0]["value"] = "Bowie eats Acana kibble, 300 g a day."
    rows[1]["value"] = "The dog adopted on 3 March 2023 is named Bowie."
    rows[1]["embedding"] = [0.88, 0.475, 0.0, 0.0]
    assert 0.85 <= consolidate._cos(rows[0]["embedding"], rows[1]["embedding"]) < 0.92
    ch = _CH(rows)
    answer = json.dumps({"canonical_key": "dog", "canonical_value": "Bowie eats kibble."})
    _wire(monkeypatch, ch, _LLM(answer), guard=True)
    out = await handle_memory_consolidate(_input())
    assert (out.clusters_found, out.clusters_refused_lossy, out.consolidated) == (1, 1, [])
    assert _memory_rows(ch) == []
    # without the shared entity the two rows are no cluster, and no model is asked
    apart = _two_row_cluster()
    apart[1].update(embedding=[0.88, 0.475, 0.0, 0.0], entities=["acana"])
    ch = _CH(apart)
    _wire(monkeypatch, ch, _LLM(answer), guard=True)
    out = await handle_memory_consolidate(_input())
    assert (out.examined, out.clusters_found) == (2, 0)


@pytest.mark.asyncio
async def test_an_unlabelled_credential_row_never_reaches_the_merge_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # copy_to and imports leave a row unlabelled until the sweep; its value never goes into
    # the merge prompt.
    from server.memory.app.consolidate import handle_memory_consolidate

    token = "ghp_" + "a" * 36
    rows = _two_row_cluster()
    rows[0]["value"] = f"deploy token:\n{token}"
    sent: list[str] = []
    llm = _LLM('{"canonical_key":"dog","canonical_value":"a dog"}')

    async def _complete(system, user, max_tokens=256):
        sent.append(user)
        return await _LLM.complete(llm, system, user, max_tokens)

    llm.complete = _complete  # type: ignore[method-assign]
    _wire(monkeypatch, _CH(rows), llm)
    out = await handle_memory_consolidate(_input())
    assert out.examined == 1 and not any(token in u for u in sent)


@pytest.mark.parametrize(
    "since",
    [
        {"pinned": True},
        {"lock_mode": "no_delete"},
        {"content_sha256": "b" * 64},
        {"redacted_at": _T0},
    ],
    ids=["pinned", "locked", "rewritten", "redacted"],
)
@pytest.mark.asyncio
async def test_a_canonical_is_not_written_over_a_head_held_since_the_read(
    monkeypatch: pytest.MonkeyPatch, since: dict[str, Any]
) -> None:
    """The canonical key is a merged one whose head was pinned, locked or rewritten after
    the cluster read: the merge leaves it, and its cluster counts as failed."""
    inserted: list[Any] = []

    cluster = _two_row_cluster()
    over = next(r for r in cluster if r["memory_key"] == "dog_food")

    async def _head(identity, *, memory_key, **_):
        return _existing(over["memory_id"], memory_key).model_copy(update=since)

    async def _insert(rows, *a, **k):
        inserted.extend(rows)

    monkeypatch.setattr("server.memory.store.get_by_key", _head)
    monkeypatch.setattr("server.memory.store.insert_memory_versions", _insert)
    monkeypatch.setattr("server.memory.store.insert_versions_over_heads", _insert)
    with pytest.raises(consolidate._HeldSince):
        await consolidate._write_canonical(
            object(),
            _input(),
            _Emb(),
            cluster,
            canonical_key="dog_food",
            canonical_value="merged",
            now_naive=_T0,
            claimed=set(),
        )
    assert inserted == []


def _canonical_writes(monkeypatch: pytest.MonkeyPatch, *heads: Any) -> list[dict[str, Any]]:
    """`_write_canonical` reading `heads` at the keys of the same names; with the commits it
    makes, each running its `landed` and `then` as the commit does, and the lineage each
    `landed` links. No write is held to any key."""
    commits: list[dict[str, Any]] = []
    by_key = {h.memory_key: h for h in heads}

    async def _nothing_held(_at: Any, _keys: list[str]) -> set[str]:
        return set()

    async def _head(identity, *, memory_key, **_):
        assert identity.session_id == "-"  # the canonical row's own identity
        return by_key.get(memory_key)

    async def _commit(rows, read, *, ch=None, then=None, landed=None, on_commit=None, **k):
        from server.core import pg

        commits.append({"rows": rows, "read": read, **k})
        if on_commit is not None:
            on_commit()
        if not pg.enabled():  # the rows, `landed`, then `then`
            await landed()
            await then()
            return 0
        failed = None  # `then` under the lease, `landed` after the publish, then its error
        try:
            await then()
        except Exception as e:  # noqa: BLE001 — raised after `landed`, as the commit does
            failed = e
        await landed()
        if failed is not None:
            raise failed
        return 0

    async def _linked(**link):
        commits.append({"lineage": link["memory_links"]})

    monkeypatch.setattr("server.memory.store.get_by_key", _head)
    monkeypatch.setattr("server.memory.store.insert_versions_over_heads", _commit)
    monkeypatch.setattr("server.memory.app.evidence.link_belief_sources", _linked)
    monkeypatch.setattr(pg_held, "held_keys", _nothing_held)
    return commits


@pytest.mark.asyncio
async def test_a_canonical_over_a_merged_key_goes_above_it_with_every_merged_row_as_a_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _two_row_cluster()
    over = next(r for r in cluster if r["memory_key"] == "dog_food")
    head = _existing(over["memory_id"], "dog_food")  # as the cluster read it, at 5
    commits = _canonical_writes(monkeypatch, head)
    ch = _CH([])
    await consolidate._write_canonical(
        ch,
        _input(),
        _Emb(),
        cluster,
        canonical_key="dog_food",
        canonical_value="v",
        now_naive=_T0,
        claimed=set(),
    )
    commit, lineage = commits
    [row] = commit["rows"]
    assert commit["read"] == [head] and row["version"] >= 7
    assert lineage == {"lineage": [("dog_food", over["memory_id"])]}
    assert commit["sources"] == [(str(r["memory_id"]), 5) for r in cluster]
    assert commit["live_sources"] and commit["documented"] == [True]
    assert commit["carry_held"]  # a write held to the key since the target was read
    # the vector, written by the commit's `then`, at the row's own version and identity
    [(table, [vector])] = ch.inserts
    assert table == "loom.memory_embeddings"
    assert (vector["version"], vector["session_id"]) == (row["version"], "-")


@pytest.mark.parametrize("pinned", [False, True])
@pytest.mark.asyncio
async def test_a_key_holding_a_head_the_merge_never_read_gives_way_to_the_clusters_own(
    monkeypatch: pytest.MonkeyPatch, pinned: bool
) -> None:
    """The summary is not written over a live head it never read, protected or not: it
    takes the cluster's own key."""
    cluster = _two_row_cluster()
    unread = _existing("33333333-3333-3333-3333-333333333333", "taken").model_copy(
        update={"pinned": pinned}
    )
    commits = _canonical_writes(monkeypatch, unread)
    claimed: set[str] = set()
    row = await consolidate._write_canonical(
        _CH([]),
        _input(),
        _Emb(),
        cluster,
        canonical_key="taken",
        canonical_value="v",
        now_naive=_T0,
        claimed=claimed,
    )
    own = consolidate._cluster_key("taken", cluster)
    commit, lineage = commits
    assert row["memory_key"] == own and own.startswith("taken-") and commit["read"] == [None]
    assert lineage == {"lineage": [(own, row["memory_id"])]}
    assert claimed == {own}  # the model's key was another's row: left unclaimed


@pytest.mark.asyncio
async def test_a_key_another_cluster_of_the_pass_claimed_is_not_read_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Clusters merge concurrently: the second to choose a key takes its own, whatever the
    first has written yet."""
    cluster = _two_row_cluster()
    read: list[str] = []

    async def _head(identity, *, memory_key, **_):
        read.append(memory_key)

    monkeypatch.setattr("server.memory.store.get_by_key", _head)
    key, head = await consolidate._summary_target(_input(), cluster, "pets", {"pets"}, high=False)
    assert (key, head, read) == (consolidate._cluster_key("pets", cluster), None, [key])


@pytest.mark.asyncio
async def test_a_write_held_to_the_summarys_key_counts_as_that_write_committed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under Postgres a write held to a key keeps the summary off it, as it would once
    committed: the summary takes the cluster's own key over a key no merged row holds,
    and a merged row's key ends the merge as a row changed since the read."""
    cluster = _two_row_cluster()
    over = next(r for r in cluster if r["memory_key"] == "dog_food")
    asked: list[Any] = []

    async def _head(identity, *, memory_key, **_):
        return _existing(over["memory_id"], memory_key) if memory_key == "dog_food" else None

    async def _held(at: Any, keys: list[str]) -> set[str]:
        asked.append(at)
        return {"pets", "dog_food"} & set(keys)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr("server.memory.store.get_by_key", _head)
    monkeypatch.setattr(pg_held, "held_keys", _held)
    own = consolidate._cluster_key("pets", cluster)
    target = await consolidate._summary_target(_input(), cluster, "pets", set(), high=False)
    assert target == (own, None)
    with pytest.raises(consolidate._HeldSince):
        await consolidate._summary_target(_input(), cluster, "dog_food", set(), high=False)
    assert set(asked) == {("o", "n", "a", "u", "-")}


@pytest.mark.asyncio
async def test_a_summary_with_both_its_keys_taken_leaves_the_cluster(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both keys a summary may take hold rows the merge never read: nothing is written."""
    cluster = _two_row_cluster()
    own = consolidate._cluster_key("taken", cluster)
    commits = _canonical_writes(
        monkeypatch,
        _existing("33333333-3333-3333-3333-333333333333", "taken"),
        _existing("44444444-4444-4444-4444-444444444444", own),
    )
    ch = _CH([])
    with pytest.raises(consolidate._KeyTaken):
        await consolidate._write_canonical(
            ch,
            _input(),
            _Emb(),
            cluster,
            canonical_key="taken",
            canonical_value="v",
            now_naive=_T0,
            claimed=set(),
        )
    assert commits == []
    assert ch.inserts == []


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (pg_memory.AdmissionContendedError("moved"), consolidate._HeldSince),
        (pg_memory.MemoryErased(), consolidate._HeldSince),
        (ValidationError("refused", reason="forgotten"), consolidate._Forgotten),
        (ValidationError("too long", reason="value_too_long"), ValidationError),
    ],
    ids=["contended", "erased", "forgotten", "another 422"],
)
@pytest.mark.asyncio
async def test_what_the_merge_raises_for_each_commit_refusal(
    monkeypatch: pytest.MonkeyPatch, error: Exception, expected: type[Exception]
) -> None:
    """A commit that finds a merged row moved or erased, or refuses a forgotten value,
    refuses the cluster; any other 422 from the commit fails the call."""
    cluster = _two_row_cluster()
    over = next(r for r in cluster if r["memory_key"] == "dog_food")
    commits = _canonical_writes(monkeypatch, _existing(over["memory_id"], "dog_food"))

    async def _refused(*a, **k):
        commits.append(k)
        raise error

    monkeypatch.setattr("server.memory.store.insert_versions_over_heads", _refused)
    ch = _CH([])
    with pytest.raises(expected) as raised:
        await consolidate._write_canonical(
            ch,
            _input(),
            _Emb(),
            cluster,
            canonical_key="dog_food",
            canonical_value="v",
            now_naive=_T0,
            claimed=set(),
        )
    assert len(commits) == 1
    assert ch.inserts == []
    assert error in (raised.value, raised.value.__cause__)


@pytest.mark.asyncio
async def test_a_merged_key_in_another_session_is_retired_beside_a_canonical_of_its_own(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _two_row_cluster()
    for r in cluster:
        r["session_id"] = "s1"
    commits = _canonical_writes(monkeypatch)
    await consolidate._write_canonical(
        _CH([]),
        _input(),
        _Emb(),
        cluster,
        canonical_key="dog_food",
        canonical_value="v",
        now_naive=_T0,
        claimed=set(),
    )
    assert commits[0]["read"] == [None]  # a key of its own at session '-'
    retired = await _retire(monkeypatch, cluster, canonical_key="dog_food")
    assert retired[0] == [str(r["memory_id"]) for r in cluster]


def _patch_retire(
    monkeypatch: pytest.MonkeyPatch,
    *,
    contended: int = 0,
    erased: bool = False,
    held: frozenset[str] = frozenset(),
    gone: frozenset[str] = frozenset(),
) -> list[list[str]]:
    """The id batches `_retire_merged` writes tombstones for, the first `contended` of
    them refused under Postgres (a moved head, or an `erased` row), the `held` ids read
    as rewritten since the read and the `gone` ones as deleted, then a
    `["search rows"]` for each search-row retire and a `["chunks", key]` for each chunk
    retire it makes."""
    batches: list[list[str]] = []

    async def _write(org, ids, build, *, skip, **_):
        batches.append(list(ids))
        if len(batches) <= contended:
            raise pg_memory.MemoryErased() if erased else pg_memory.AdmissionContendedError("moved")
        for mid in ids:
            head = _existing(mid, "k")
            if mid in held:
                head = head.model_copy(update={"content_sha256": "b" * 64})
            if mid not in gone and not skip(head):
                build(head)

    async def _search_rows(*_a, **_k):
        batches.append(["search rows"])
        return 0

    async def _chunks(*, memory_key, **_):
        batches.append(["chunks", memory_key])

    monkeypatch.setattr("server.memory.store.write_versions_by_ids", _write)
    monkeypatch.setattr("server.memory.store.tombstone_embeddings_for_key", _search_rows)
    monkeypatch.setattr("server.memory.app.set_chunks.tombstone_set_chunks_fail_open", _chunks)
    return batches


async def _retire(
    monkeypatch: pytest.MonkeyPatch,
    cluster: list[dict[str, Any]],
    *,
    canonical_key: str,
    contended: int = 0,
    erased: bool = False,
    held: frozenset[str] = frozenset(),
    gone: frozenset[str] = frozenset(),
) -> list[list[str]]:
    """What `_retire_merged` writes (`_patch_retire`), checking what it answers."""
    from server.settings import settings

    batches = _patch_retire(monkeypatch, contended=contended, erased=erased, held=held, gone=gone)
    retired = await consolidate._retire_merged(
        _CH([]), _input(), cluster, canonical_key=canonical_key, now_naive=_T0
    )
    kept = consolidate._canonical_member(cluster, canonical_key)
    if contended >= settings.pg_admission_rounds:
        assert retired.ids == []  # no round wrote
        assert retired.left_live == [r["memory_key"] for r in cluster if r is not kept]
    else:  # the keys held since the read, and no key of a row retired or gone
        assert retired.left_live == [r["memory_key"] for r in cluster if r["memory_id"] in held]
    return batches


@pytest.mark.parametrize("contended", [1, 99])
@pytest.mark.asyncio
async def test_retiring_merged_rows_that_moved_reads_them_again(
    monkeypatch: pytest.MonkeyPatch, contended: int
) -> None:
    """A moved head refuses the batch: it is read again, up to `pg_admission_rounds`."""
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_admission_rounds", 3)
    cluster = _two_row_cluster()
    batches = await _retire(monkeypatch, cluster, canonical_key="dog", contended=contended)
    rounds = [b for b in batches if b[0] not in ("search rows", "chunks")]
    assert len(rounds) == min(contended + 1, 3)
    # a batch never written retires no search rows at versions that do not exist
    assert len(batches) - len(rounds) == (0 if contended >= 3 else 2 * len(cluster))


@pytest.mark.asyncio
async def test_a_merged_row_erased_while_retiring_is_read_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An erasure refuses the batch as a moved head does; read again, the row is gone."""

    batches = await _retire(
        monkeypatch,
        _two_row_cluster(),
        canonical_key="dog",
        contended=1,
        erased=True,
    )
    assert [b for b in batches if b[0] not in ("search rows", "chunks")] == [
        [r["memory_id"] for r in _two_row_cluster()]
    ] * 2


@pytest.mark.asyncio
async def test_the_merged_row_a_summary_writes_over_loses_its_chunks_not_its_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _two_row_cluster()
    batches = await _retire(monkeypatch, cluster, canonical_key="dog_food")
    assert batches[0] == ["chunks", "dog_food"]  # the summary's own key: no chunks of its own
    other = next(r for r in cluster if r["memory_key"] != "dog_food")
    assert batches[1] == [other["memory_id"]]


@pytest.mark.parametrize(
    ("refusal", "drop", "reason"),
    [
        ("_Blacklisted", "blacklisted", "the summary matches a blacklist pattern"),
        ("_HeldSince", "held_since_read", "a merged row changed since the read"),
        ("_Forgotten", "forgotten", "the summary repeats a forgotten value"),
        ("_KeyTaken", "key_taken", "no key was free for the summary"),
    ],
)
@pytest.mark.asyncio
async def test_a_cluster_the_merge_cannot_write_is_recorded_as_failed(
    monkeypatch: pytest.MonkeyPatch, refusal: str, drop: str, reason: str
) -> None:
    """Counted, in the drop ledger and in a failed run row, and nothing written; the run's
    reason is shown whole by `consolidations.list`."""
    ch = _CH(_two_row_cluster())
    _wire(
        monkeypatch,
        ch,
        _LLM(json.dumps({"canonical_key": "dog", "canonical_value": "Bowie eats Acana."})),
    )
    dropped: list[str] = []

    async def _refused(*_a, **_k):
        raise getattr(consolidate, refusal)("dog")

    monkeypatch.setattr(consolidate, "_write_canonical", _refused)
    monkeypatch.setattr(
        consolidate, "record_drop", lambda _org, _ns, _stage, why, **_: dropped.append(why)
    )
    out = await handle_memory_consolidate(_input())
    assert (out.clusters_failed, out.consolidated, dropped) == (1, [], [drop])
    assert not [t for t, _ in ch.inserts if t in ("loom.memory", "loom.memory_embeddings")]
    [run] = [r for t, rows in ch.inserts if t == "loom.consolidation_runs" for r in rows]
    assert (run["status"], run["failure_reason"]) == ("failed", reason)
    assert consolidate._shown_failure(reason) == reason


@pytest.mark.asyncio
async def test_merged_rows_left_live_are_recorded_beside_a_written_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_admission_rounds", 2)
    cluster = _two_row_cluster()
    ch = _CH(cluster)
    _wire(monkeypatch, ch, _LLM(json.dumps({"canonical_key": "dog_food", "canonical_value": "v"})))
    dropped: list[tuple[str, str, int]] = []

    async def _written(*_a, **_k):
        return {"memory_key": "dog_food", "memory_type": "semantic", "memory_id": _FOOD_ID}

    monkeypatch.setattr(consolidate, "_write_canonical", _written)
    monkeypatch.setattr(
        consolidate,
        "record_drop",
        lambda _org, _ns, _stage, why, *, item, n: dropped.append((why, item, n)),
    )
    _patch_retire(monkeypatch, contended=99)
    await handle_memory_consolidate(_input())
    # only the row the summary does not keep was to be retired
    assert dropped == [("retire_contended", "dog_name", 1)]
    [run] = [r for t, rows in ch.inserts if t == "loom.consolidation_runs" for r in rows]
    assert run["status"] == "written" and "left live" in run["failure_reason"]


@pytest.mark.parametrize("authority", ["postgres", "clickhouse"])
@pytest.mark.asyncio
async def test_a_failed_summary_vector_is_owed_under_postgres_and_raised_on_clickhouse(
    monkeypatch: pytest.MonkeyPatch, authority: str
) -> None:
    """The failure leaves the commit's `then`, so the commit does not settle the document
    it owes; the merge goes on under Postgres, where the delivery worker writes it."""
    from server.core import pg

    class _DownCH(_CH):
        async def insert(self, table, rows, settings=None):
            raise RuntimeError("CH down")

    commits = _canonical_writes(monkeypatch)
    monkeypatch.setattr(pg, "enabled", lambda: authority == "postgres")
    call = consolidate._write_canonical(
        _DownCH([]),
        _input(),
        _Emb(),
        _two_row_cluster(),
        canonical_key="dog",
        canonical_value="v",
        now_naive=_T0,
        claimed=set(),
    )
    if authority == "postgres":
        assert (await call)["memory_key"] == "dog"
    else:
        with pytest.raises(RuntimeError, match="CH down"):
            await call
    assert commits[0]["documented"] == [True]
    assert "lineage" in commits[1]  # written whatever the vector did


@pytest.mark.parametrize("authority", ["postgres", "clickhouse"])
@pytest.mark.asyncio
async def test_a_high_summarys_failed_fence_is_recorded_and_the_summary_stands(
    monkeypatch: pytest.MonkeyPatch, authority: str
) -> None:
    """At a key of no merged row's, only a vector still in flight goes unfenced: the key is
    recorded, and the merge goes on to retire its rows."""
    from server.core import pg
    from server.memory.app import high_fence

    async def _down(*_a, **_k):
        raise RuntimeError("CH down")

    dropped: list[tuple[str, str]] = []
    commits = _canonical_writes(monkeypatch)
    monkeypatch.setattr(pg, "enabled", lambda: authority == "postgres")
    monkeypatch.setattr(high_fence, "fence_high", _down)
    monkeypatch.setattr(
        high_fence, "record_drop", lambda _o, _n, _s, why, *, item: dropped.append((why, item))
    )
    row = await consolidate._write_canonical(
        _CH([]),
        _input(),
        _Emb(),
        _two_row_cluster(),
        canonical_key="dog",
        canonical_value="the deploy key is sk-proj-test-ABCDEFGHIJKLMNOPQRSTUVWX0123",
        now_naive=_T0,
        claimed=set(),
    )
    assert row["sensitivity"] == "high" and dropped == [("fence_failed", "a/-/dog")]
    assert commits[0]["documented"] == [False]


@pytest.mark.asyncio
async def test_a_high_summary_never_takes_a_merged_rows_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The merged row at the model's key keeps vectors only a fence would hide: the summary
    takes the cluster's own key, and the row is tombstoned with its vectors."""
    cluster = _two_row_cluster()
    over = next(r for r in cluster if r["memory_key"] == "dog_food")
    commits = _canonical_writes(monkeypatch, _existing(over["memory_id"], "dog_food"))
    row = await consolidate._write_canonical(
        _CH([]),
        _input(),
        _Emb(),
        cluster,
        canonical_key="dog_food",
        canonical_value="the deploy key is sk-proj-test-ABCDEFGHIJKLMNOPQRSTUVWX0123",
        now_naive=_T0,
        claimed=set(),
    )
    assert row["memory_key"] == consolidate._cluster_key("dog_food", cluster)
    assert row["memory_id"] != over["memory_id"] and commits[0]["read"] == [None]
    batches = await _retire(monkeypatch, cluster, canonical_key=row["memory_key"])
    assert batches[0] == [r["memory_id"] for r in cluster]  # both merged rows tombstoned


@pytest.mark.asyncio
async def test_a_summary_that_cannot_be_embedded_is_recorded_and_nothing_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.embedding as embmod

    class _Down(_Emb):
        async def embed(self, text):
            raise RuntimeError("embedder down")

    ch = _CH(_two_row_cluster())
    _wire(monkeypatch, ch, _LLM(json.dumps({"canonical_key": "dog", "canonical_value": "v"})))
    monkeypatch.setattr(embmod, "get_embedder", lambda: _Down())
    out = await handle_memory_consolidate(_input())
    assert (out.clusters_failed, out.consolidated) == (1, [])
    assert not [t for t, _ in ch.inserts if t in ("loom.memory", "loom.memory_embeddings")]
    [run] = [r for t, rows in ch.inserts if t == "loom.consolidation_runs" for r in rows]
    assert (run["status"], run["failure_reason"]) == ("failed", "the summary could not be embedded")


@pytest.mark.asyncio
async def test_a_summary_over_a_deleted_head_goes_above_it_on_clickhouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deleted head is read too, so a summary lands above one whose writer's clock ran
    ahead instead of below its tombstone, never served."""
    from server.core import pg
    from server.memory.store.rows import next_version

    asked: list[bool] = []
    ahead = _existing("33333333-3333-3333-3333-333333333333", "dog").model_copy(
        update={"version": next_version() + 10**12, "tombstoned_at": _T0}
    )

    async def _head(identity, *, memory_key, include_tombstoned=False, **_):
        asked.append(include_tombstoned)
        return ahead

    commits = _canonical_writes(monkeypatch)
    monkeypatch.setattr("server.memory.store.get_by_key", _head)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    row = await consolidate._write_canonical(
        _CH([]),
        _input(),
        _Emb(),
        _two_row_cluster(),
        canonical_key="dog",
        canonical_value="v",
        now_naive=_T0,
        claimed=set(),
    )
    assert asked == [True] and row["version"] >= ahead.version + 2
    assert commits[0]["read"] == [ahead]


@pytest.mark.asyncio
async def test_two_clusters_choosing_one_key_leave_it_to_the_one_whose_row_is_there(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first to read the key finds the other's row and takes its own key; the key is
    not left claimed, so the cluster holding that row writes over it."""
    owner = _two_row_cluster()  # dog_food (session '-') and dog_name
    other = [
        _cand("cat_food", "55555555-5555-5555-5555-555555555555", age_days=1, emb=[0, 1.0, 0, 0]),
        _cand("cat_name", "66666666-6666-6666-6666-666666666666", age_days=2, emb=[0, 1.0, 0, 0]),
    ]
    over = next(r for r in owner if r["memory_key"] == "dog_food")
    commits = _canonical_writes(monkeypatch, _existing(over["memory_id"], "dog_food"))
    claimed: set[str] = set()
    written = [
        await consolidate._write_canonical(
            _CH([]),
            _input(),
            _Emb(),
            cluster,
            canonical_key="dog_food",
            canonical_value="v",
            now_naive=_T0,
            claimed=claimed,
        )
        for cluster in (other, owner)
    ]
    assert [r["memory_key"] for r in written] == [
        consolidate._cluster_key("dog_food", other),
        "dog_food",
    ]
    assert written[1]["memory_id"] == over["memory_id"]  # over its own row, not beside it
    assert [c["read"] for c in commits if "read" in c][1] == [
        _existing(over["memory_id"], "dog_food")
    ]


@pytest.mark.asyncio
async def test_the_key_a_summary_gave_way_to_is_the_one_reported_and_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The result and the retire name the key written, not the one the model chose."""
    ch = _CH(_two_row_cluster())
    _wire(monkeypatch, ch, _LLM(json.dumps({"canonical_key": "dog", "canonical_value": "v"})))
    kept: list[str] = []

    async def _written(*_a, **_k):
        return {"memory_key": "dog_food", "memory_type": "semantic", "memory_id": _FOOD_ID}

    async def _retire(*_a, canonical_key, **_k):
        kept.append(canonical_key)
        return consolidate._Retired([], [])

    monkeypatch.setattr(consolidate, "_write_canonical", _written)
    monkeypatch.setattr(consolidate, "_retire_merged", _retire)
    out = await handle_memory_consolidate(_input())
    assert [r.canonical_key for r in out.consolidated] == kept == ["dog_food"]


@pytest.mark.asyncio
async def test_a_merged_row_held_since_the_read_is_left_live_and_recorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _two_row_cluster()
    moved = next(r for r in cluster if r["memory_key"] == "dog_name")
    dropped: list[tuple[str, str, int]] = []
    monkeypatch.setattr(
        consolidate,
        "record_drop",
        lambda _o, _n, _s, why, *, item, n: dropped.append((why, item, n)),
    )
    batches = await _retire(
        monkeypatch, cluster, canonical_key="dog", held=frozenset({moved["memory_id"]})
    )
    assert dropped == [("merged_row_left_live", "dog_name", 1)]
    # only the row tombstoned loses its search rows and chunks
    assert ["chunks", "dog_name"] not in batches and ["chunks", "dog_food"] in batches


@pytest.mark.asyncio
async def test_a_merged_row_deleted_since_the_read_is_not_held(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Gone, not left live: nothing is recorded and the retire is complete."""
    cluster = _two_row_cluster()
    deleted = next(r for r in cluster if r["memory_key"] == "dog_name")
    dropped: list[str] = []
    monkeypatch.setattr(
        consolidate, "record_drop", lambda _o, _n, _s, why, **_: dropped.append(why)
    )
    await _retire(monkeypatch, cluster, canonical_key="dog", gone=frozenset({deleted["memory_id"]}))
    assert dropped == []


@pytest.mark.asyncio
async def test_a_high_summary_with_its_own_key_taken_too_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The model's key holds a merged row and the cluster's own key a row the merge never
    read: nothing is free, and neither key is read twice."""
    cluster = _two_row_cluster()
    own = consolidate._cluster_key("dog_food", cluster)
    read: list[str] = []
    unread = _existing("33333333-3333-3333-3333-333333333333", own)

    async def _head(identity, *, memory_key, **_):
        read.append(memory_key)
        return unread if memory_key == own else None

    monkeypatch.setattr("server.memory.store.get_by_key", _head)
    with pytest.raises(consolidate._KeyTaken):
        await consolidate._summary_target(_input(), cluster, "dog_food", set(), high=True)
    assert read == [own]  # the merged row's key is skipped before any read


@pytest.mark.asyncio
async def test_a_summary_that_cannot_be_embedded_claims_no_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The embed runs before the key is chosen: another cluster of the pass may still take
    the model's key."""

    class _Down(_Emb):
        async def embed(self, text):
            raise RuntimeError("embedder down")

    commits = _canonical_writes(monkeypatch)
    claimed: set[str] = set()
    with pytest.raises(consolidate._EmbedFailed):
        await consolidate._write_canonical(
            _CH([]),
            _input(),
            _Down(),
            _two_row_cluster(),
            canonical_key="dog",
            canonical_value="v",
            now_naive=_T0,
            claimed=claimed,
        )
    assert claimed == set() and commits == []


@pytest.mark.asyncio
async def test_a_cluster_that_cannot_be_embedded_leaves_its_key_to_the_other(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two clusters choose one key and one cannot be embedded: the other writes the key
    itself, not the cluster's own fallback key."""
    import server.embedding as embmod
    from server.settings import settings

    monkeypatch.setattr(settings, "consolidation_merge_concurrency", 1)  # the failing one first

    rows = [
        _cand(f"{topic}{i}", f"{n}{i}" * 8, age_days=i, emb=emb, entities=[topic])
        for n, (topic, emb) in enumerate([("a", [1.0, 0, 0, 0]), ("b", [0, 1.0, 0, 0])])
        for i in (1, 2)
    ]

    embedded: list[str] = []

    class _OneDown(_Emb):
        async def embed(self, text):
            embedded.append(text)
            if text == "a merged":
                raise RuntimeError("embedder down")
            return await super().embed(text)

    class _SameKey(_LLM):
        async def complete(self, system, user, max_tokens=256):
            topic = next(t for t in "ab" if f"{t}1" in user)
            self.text = json.dumps({"canonical_key": "pets", "canonical_value": f"{topic} merged"})
            return await super().complete(system, user, max_tokens)

    ch = _CH(rows)
    _wire(monkeypatch, ch, _SameKey(""))
    monkeypatch.setattr(embmod, "get_embedder", lambda: _OneDown())
    out = await handle_memory_consolidate(_input())
    written = [r for t, batch in ch.inserts if t == "loom.memory" for r in batch]
    summaries = [r["memory_key"] for r in written if r.get("tombstoned_at") is None]
    assert embedded == ["a merged", "b merged"]  # the failing cluster went first
    assert (out.clusters_failed, summaries) == (1, ["pets"])


# ---------------------------------------------------------------- a required suite


def _dog_and_cat_rows() -> list[dict[str, Any]]:
    cat = {"entities": ["mog"]}
    food, name = "44444444-4444-4444-4444-444444444444", "33333333-3333-3333-3333-333333333333"
    return [
        *_two_row_cluster(),
        _cand("cat_food", food, age_days=2, emb=[0, 1.0, 0, 0], **cat),
        _cand("cat_name", name, age_days=9, emb=[0, 0.99, 0.01, 0], **cat),
    ]


class _PerCluster(_LLM):
    """Answers each cluster with its own summary key and records what it was asked."""

    def __init__(self, dog_key: str = "dog") -> None:
        super().__init__("")
        self.dog_key = dog_key
        self.asked: list[str] = []

    async def complete(self, system, user, max_tokens=256):
        dog = "dog_name" in user
        self.asked.append("dog" if dog else "cat")
        key = self.dog_key if dog else "cat"
        self.text = json.dumps({"canonical_key": key, "canonical_value": f"{key} merged"})
        return await super().complete(system, user, max_tokens)


@pytest.mark.parametrize("dry_run", [True, False])
@pytest.mark.asyncio
async def test_a_cluster_with_a_covered_key_makes_no_model_call(
    monkeypatch: pytest.MonkeyPatch, dry_run: bool
) -> None:
    """Fails when the model is asked to merge a cluster one of whose keys a required
    regression suite covers (the call is paid and its summary is then refused), when the
    cluster is counted as failed, or when a dry run answers differently."""
    from server.knowledge.app.suite_checks import Cover
    from server.knowledge.domain import suites

    cover = Cover(suites.coverage([("pets", ["dog_name"], [])]), frozenset({"pets"}))
    reads: list[tuple[str, str]] = []

    async def _cover(org: str, namespace: str, *, ch: Any) -> Cover:
        reads.append((org, namespace))
        return cover

    monkeypatch.setattr(consolidate.suite_holds, "required_cover", _cover)
    ch, llm = _CH(_dog_and_cat_rows()), _PerCluster()
    _wire(monkeypatch, ch, llm)
    dropped: list[str] = []
    monkeypatch.setattr(
        consolidate, "record_drop", lambda _org, _ns, _stage, why, **_: dropped.append(why)
    )

    out = await handle_memory_consolidate(_input(dry_run=dry_run))

    assert llm.asked == ["cat"] and reads == [("o", "n")]
    assert (out.clusters_found, out.clusters_checks_required, out.clusters_failed) == (2, 1, 0)
    assert [r.canonical_key for r in out.consolidated] == ["cat"] and dropped == ["checks_required"]
    written = {r["memory_key"] for t, rows in ch.inserts if t == "loom.memory" for r in rows}
    assert not written & {"dog_name", "dog_food"}
    skipped = [
        (r["status"], r["failure_reason"], r["source_memory_keys"], r["tokens_in"])
        for t, rows in ch.inserts
        if t == "loom.consolidation_runs"
        for r in rows
        if r["status"] != "written"
    ]
    reason = "checks_required: a required regression suite covers dog_name"
    assert skipped == ([] if dry_run else [("skipped", reason, ["dog_name", "dog_food"], 0)])
    assert consolidate._shown_failure(reason) == reason


@pytest.mark.asyncio
async def test_a_consolidation_with_no_cluster_reads_no_cover(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass that found nothing to merge still pays the suites' read."""

    async def _cover(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("the cover was read with no cluster to merge")

    monkeypatch.setattr(consolidate.suite_holds, "required_cover", _cover)
    far = [
        _cand("dog_food", "22222222-2222-2222-2222-222222222222", age_days=1, emb=[1.0, 0, 0, 0]),
        _cand("tax_year", "11111111-1111-1111-1111-111111111111", age_days=9, emb=[0, 0, 1.0, 0]),
    ]
    _wire(monkeypatch, _CH(far), _LLM(""))
    out = await handle_memory_consolidate(_input())
    assert (out.examined, out.clusters_found) == (2, 0)


@pytest.mark.asyncio
async def test_a_refused_canonical_key_is_counted_and_the_pass_goes_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the commit's refusal of a summary key the model made up under a covered
    prefix ends the pass, retires the cluster's sources, or goes uncounted."""
    from server.core.errors import ChecksRequiredError
    from server.memory import store as memory_repo
    from tests.unit.test_suite_write_gate import _held

    ch, llm = _CH(_dog_and_cat_rows()), _PerCluster(dog_key="deploy_pets")
    _wire(monkeypatch, ch, llm)
    insert = memory_repo.insert_versions_over_heads

    async def _commit(rows: list[dict[str, Any]], heads: Any, **kwargs: Any) -> Any:
        if rows[0]["memory_key"] == "deploy_pets":
            raise ChecksRequiredError([_held("deploy_pets")])
        return await insert(rows, heads, **kwargs)

    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _commit)

    out = await handle_memory_consolidate(_input())

    assert sorted(llm.asked) == ["cat", "dog"]
    assert (out.clusters_checks_required, out.clusters_failed) == (1, 1)
    assert [r.canonical_key for r in out.consolidated] == ["cat"]
    written = [r for t, rows in ch.inserts if t == "loom.memory" for r in rows]
    assert not [r for r in written if r["memory_key"] in ("dog_name", "dog_food", "deploy_pets")]
    [failed] = [
        r
        for t, rows in ch.inserts
        if t == "loom.consolidation_runs"
        for r in rows
        if r["status"] == "failed"
    ]
    reason = "checks_required: a required regression suite covers the summary's key"
    assert (failed["failure_reason"], failed["tokens_in"]) == (reason, 11)
    assert consolidate._shown_failure(reason) == reason


# ----------------------------------------------------------------------
# What a run records: the ids it tombstoned, the summary's id, the tombstone time
# ----------------------------------------------------------------------


def _runs(ch: _CH) -> list[dict[str, Any]]:
    return [r for t, rows in ch.inserts if t == "loom.consolidation_runs" for r in rows]


def _memory_rows(ch: _CH) -> list[dict[str, Any]]:
    return [r for t, rows in ch.inserts if t == "loom.memory" for r in rows]


async def _no_emb_tomb(*_a: Any, **_k: Any) -> int:
    """The stub answers every read with the cluster rows, so the search rows stay out."""
    return 0


async def _merge(monkeypatch: pytest.MonkeyPatch, canonical_key: str) -> _CH:
    """A consolidation of the two-row cluster through the handler, the summary written
    at `canonical_key`."""
    ch = _CH(_two_row_cluster())
    _wire(
        monkeypatch,
        ch,
        _LLM(json.dumps({"canonical_key": canonical_key, "canonical_value": "Bowie eats Acana."})),
    )
    monkeypatch.setattr("server.memory.store.tombstone_embeddings_for_key", _no_emb_tomb)
    await handle_memory_consolidate(_input())
    return ch


@pytest.mark.asyncio
async def test_consolidation_records_the_ids_it_tombstoned_and_the_output_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run that names no row, or rows other than the ones it tombstoned, leaves a
    merged memory looking deleted (or a deleted one looking merged)."""
    ch = await _merge(monkeypatch, "dog")
    [run] = _runs(ch)
    tombstoned = [r["memory_id"] for r in _memory_rows(ch) if r["tombstoned_at"] is not None]
    [summary] = [r for r in _memory_rows(ch) if r["tombstoned_at"] is None]
    assert sorted(run["source_memory_ids"]) == sorted(tombstoned) == [_NAME_ID, _FOOD_ID]
    assert run["output_memory_id"] == summary["memory_id"]
    assert run["output_memory_id"] not in run["source_memory_ids"]


@pytest.mark.asyncio
async def test_the_kept_row_is_not_recorded_as_a_source(monkeypatch: pytest.MonkeyPatch) -> None:
    """The summary takes a member's key: that member keeps its id, is the output, and was
    not tombstoned, so naming it a source would follow it to itself."""
    ch = await _merge(monkeypatch, "dog_food")
    [run] = _runs(ch)
    assert run["source_memory_ids"] == [_NAME_ID]
    assert run["output_memory_id"] == _FOOD_ID


async def _retired_run(
    monkeypatch: pytest.MonkeyPatch,
    *,
    held: frozenset[str] = frozenset(),
    gone: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """The run row of a two-row merge into a key of the summary's own, the `held` ids
    changed since the read and the `gone` ones deleted before the retire."""
    ch = _CH(_two_row_cluster())
    _wire(monkeypatch, ch, _LLM(json.dumps({"canonical_key": "dog", "canonical_value": "v"})))
    summary_id = "99999999-9999-9999-9999-999999999999"

    async def _written(*_a: Any, **_k: Any) -> dict[str, Any]:
        return {"memory_key": "dog", "memory_type": "semantic", "memory_id": summary_id}

    monkeypatch.setattr(consolidate, "_write_canonical", _written)
    _patch_retire(monkeypatch, held=held, gone=gone)
    await handle_memory_consolidate(_input())
    [run] = _runs(ch)
    assert (run["status"], run["output_memory_id"]) == ("written", summary_id)
    return run


@pytest.mark.asyncio
async def test_a_row_left_live_is_not_recorded_as_merged(monkeypatch: pytest.MonkeyPatch) -> None:
    """A member changed since the read stays live: recorded as a source, its later delete
    would read as this run's merge."""
    run = await _retired_run(monkeypatch, held=frozenset({_NAME_ID}))
    assert run["source_memory_ids"] == [_FOOD_ID]
    assert "left live" in run["failure_reason"]


@pytest.mark.asyncio
async def test_a_row_deleted_before_the_run_is_not_recorded_as_merged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A member its writer deleted before the retire reached it was not merged by the
    run: its tombstone is the writer's."""
    run = await _retired_run(monkeypatch, gone=frozenset({_NAME_ID}))
    assert run["source_memory_ids"] == [_FOOD_ID]
    assert run["failure_reason"] == ""


async def _unmerged_run(monkeypatch: pytest.MonkeyPatch, *, lossy: bool) -> _CH:
    """A consolidation of one cluster the model does not merge: its answer drops a date
    and a quantity (`lossy`), or is no JSON."""
    rows = _two_row_cluster()
    rows[0]["value"] = "Bowie eats Acana kibble, 300 g a day."
    rows[1]["value"] = "The dog adopted on 3 March 2023 is named Bowie."
    ch = _CH(rows)
    answer = json.dumps({"canonical_key": "dog", "canonical_value": "Bowie eats kibble."})
    _wire(monkeypatch, ch, _LLM(answer if lossy else "Sorry, I cannot merge these."), guard=lossy)
    await handle_memory_consolidate(_input())
    return ch


_UNMERGED = pytest.mark.parametrize("lossy", [False, True], ids=["unparseable", "lossy"])


@_UNMERGED
@pytest.mark.asyncio
async def test_a_run_that_wrote_nothing_records_no_ids(
    monkeypatch: pytest.MonkeyPatch, lossy: bool
) -> None:
    """No summary, so no row was tombstoned and no id is recorded."""
    ch = await _unmerged_run(monkeypatch, lossy=lossy)
    [run] = _runs(ch)
    assert run["status"] == "failed"
    assert (run["source_memory_ids"], run["output_memory_id"]) == ([], None)
    assert _memory_rows(ch) == []


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
@_UNMERGED
@pytest.mark.asyncio
async def test_an_unmerged_run_fits_the_ledger_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, lossy: bool
) -> None:
    """The run row of a failed or refused merge, inserted into `loom.consolidation_runs`
    as schema.sql defines it. Fails when the row carries a status the column's Enum8
    does not list: ClickHouse refuses the insert and the run is recorded nowhere."""
    [run] = _runs(await _unmerged_run(monkeypatch, lossy=lossy))
    ledger = KeptCH(tmp_path, ddl("consolidation_runs"))
    await ledger.insert("loom.consolidation_runs", [run])
    [stored] = await ledger.query_all(
        "SELECT CAST(status AS String) AS status, failure_reason, source_memory_keys, "
        "cluster_size FROM loom.consolidation_runs"
    )
    assert stored == {
        "status": "failed",
        "failure_reason": run["failure_reason"],
        "source_memory_keys": run["source_memory_keys"],
        "cluster_size": 2,
    }
    assert stored["failure_reason"].startswith("merge lost distinguishing values: ") == lossy


@pytest.mark.asyncio
async def test_ran_at_is_the_tombstone_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """A reader follows a tombstone to the run that names its id at the tombstone's
    second: a run row stamped at its insert, or a failed row of the call at another time,
    breaks the equality."""
    from server.core.datetimes import to_naive_utc_second

    ch = _CH(_dog_and_cat_rows())
    _wire(monkeypatch, ch, _PerCluster())
    written = consolidate._write_canonical

    async def _dog_only(ch_: Any, input: Any, embedder: Any, cluster: Any, **kw: Any) -> Any:
        if kw["canonical_key"] == "cat":
            raise consolidate._KeyTaken("cat")
        return await written(ch_, input, embedder, cluster, **kw)

    monkeypatch.setattr(consolidate, "_write_canonical", _dog_only)
    monkeypatch.setattr("server.memory.store.tombstone_embeddings_for_key", _no_emb_tomb)
    await handle_memory_consolidate(_input())
    runs = {r["status"]: r for r in _runs(ch)}
    assert set(runs) == {"written", "failed"}
    stamps = {r["tombstoned_at"] for r in _memory_rows(ch) if r["tombstoned_at"] is not None}
    assert len(stamps) == 1
    at = to_naive_utc_second(stamps.pop())
    assert runs["written"]["ran_at"] == at
    assert runs["failed"]["ran_at"] == at


@pytest.mark.asyncio
async def test_a_cluster_at_the_size_cap_records_every_id(monkeypatch: pytest.MonkeyPatch) -> None:
    """The most rows a call reads, merged into a member's key: every other row is a source."""
    import uuid

    rows = [
        _cand(f"k{i}", str(uuid.UUID(int=i + 1)), age_days=i % 30, emb=[1.0, 0.0, 0.0, 0.0])
        for i in range(1000)
    ]
    ch = _CH(rows)
    _wire(monkeypatch, ch, _LLM(json.dumps({"canonical_key": "k0", "canonical_value": "v"})))
    kept = rows[0]["memory_id"]

    async def _written(*_a: Any, **_k: Any) -> dict[str, Any]:
        return {"memory_key": "k0", "memory_type": "semantic", "memory_id": kept}

    monkeypatch.setattr(consolidate, "_write_canonical", _written)
    _patch_retire(monkeypatch)
    out = await handle_memory_consolidate(_input(limit=1000))
    assert out.clusters_found == 1
    [run] = _runs(ch)
    assert len(run["source_memory_ids"]) == len(set(run["source_memory_ids"])) == 999
    assert set(run["source_memory_ids"]) == {r["memory_id"] for r in rows} - {kept}
    assert run["output_memory_id"] == kept


@pytest.mark.asyncio
async def test_a_failed_ledger_insert_leaves_the_consolidation_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ledger is a record of the merge, not a step of it: a lost row loses the
    lineage, and the summary and the tombstones stand."""
    ch = _CH(_two_row_cluster(), fail_runs_insert=True)
    _wire(
        monkeypatch,
        ch,
        _LLM(json.dumps({"canonical_key": "dog", "canonical_value": "Bowie eats Acana kibble."})),
    )
    monkeypatch.setattr("server.memory.store.tombstone_embeddings_for_key", _no_emb_tomb)
    out = await handle_memory_consolidate(_input())
    assert (out.clusters_failed, len(out.consolidated)) == (0, 1)
    assert _runs(ch) == []
    assert len([r for r in _memory_rows(ch) if r["tombstoned_at"] is not None]) == 2


def retiring_seen(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The heads each summary write is marked as retiring (`org_quota.retiring`), which
    the Postgres commit counts against the head it adds."""
    seen: list[int] = []
    real = consolidate._write_canonical

    async def spy(*args: Any, **kwargs: Any) -> Any:
        seen.append(org_quota.retiring_heads())
        return await real(*args, **kwargs)

    monkeypatch.setattr(consolidate, "_write_canonical", spy)
    return seen


@pytest.mark.asyncio
async def test_the_summary_write_retires_the_two_members_it_replaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The summary write is marked as retiring the two members it replaces, which the
    Postgres commit counts against the head it adds."""
    seen = retiring_seen(monkeypatch)
    ch = await _merge(monkeypatch, "dog")
    [summary] = [r for r in _memory_rows(ch) if r["tombstoned_at"] is None]
    assert summary["memory_key"] == "dog"
    assert len([r for r in _memory_rows(ch) if r["tombstoned_at"] is not None]) == 2
    assert seen == [2] and org_quota.retiring_heads() == 0


def test_a_row_scoped_since_the_read_is_held() -> None:
    """A tags-only revision keeps the hash: a member scoped since the read is left as a
    pinned one is, while provenance tags alone hold nothing."""
    from server.core.hashing import hash_text

    row = _existing("m1", "dog_name")
    read_sha = hash_text(row.content_sha256)
    assert not consolidate._held_since(row, read_sha)
    scoped = row.model_copy(update={"tags": ["scope:session"]})
    assert consolidate._held_since(scoped, read_sha)
    provenance = row.model_copy(update={"tags": ["branch:feat/x", "lineage:abc"]})
    assert not consolidate._held_since(provenance, read_sha)
