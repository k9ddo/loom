"""`memory.move` renames a key and leaves the old key readable.

The destination is written through the real `memory.set` path (stubbed here,
its input asserted); the SOURCE row gains a version with `status='duplicate'`
and `duplicate_of` = the destination's memory_id, every other column carried
forward; the search mirror is re-emitted with the same status; the source's
chunks are tombstoned. After the move `memory.get(from_key)` answers the old
value with `canonical_key == to_key`, `follow: true` serves the new row with
`resolved_from == from_key`, list hides the old row by default and history
reads the append-only mirror the redirect version lands in. CH-free.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException

import server.memory.app.handlers as mem_handlers
import server.memory.app.move as mv
from server.core.errors import LoomServerError, PreconditionFailedError
from server.core.hashing import served_content_sha256, sha256_value, sha256_value_json
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory import store as memory_repo
from server.memory.api.models_crud import MemoryGetInput, MemorySetOutput
from server.memory.api.models_move import MemoryMoveInput
from server.memory.app import conflicts as cf
from server.memory.app import set_commit
from server.memory.app import write as write_mod
from server.memory.domain.fact_scope import EVERYWHERE_KEY
from server.memory.store import (
    EMBEDDING_PERSISTED_COLS,
    MEMORY_PERSISTED_COLS,
    MemoryRow,
)
from server.operations.base import Role
from server.operations.registry import ALL_OPERATIONS
from server.operations.toolsets import _MCP_ATOMIC_OPS, _MCP_CODING_OPS, _MCP_CORE_OPS, op_toolsets

_NOW = datetime(2026, 9, 18, 9, 0, 0)
_FROM = "alert_3f9c1a2b"
_TO = "replica_lag_after_merge_storm"
_SRC_ID = "11111111-1111-1111-1111-111111111111"
_DEST_ID = "22222222-2222-2222-2222-222222222222"
_THIRD_ID = "33333333-3333-3333-3333-333333333333"
_OLD_VALUE = {"alert": "ReplicaLag", "host": "ch-3", "minutes": 42}
_NEW_VALUE = "Replica lag follows a merge storm on the shared tier; lower the merge pool."


def _source(**over: Any) -> MemoryRow:
    base: dict[str, Any] = {
        "memory_id": _SRC_ID,
        "org": "test",
        "namespace": "ops-alerts",
        "agent": "sre",
        "user_id": "-",
        "session_id": "-",
        "memory_key": _FROM,
        "memory_type": "semantic",
        "value": _OLD_VALUE,
        "confidence": 0.9,
        "version": 100,
        "pinned": False,
        "created_at": _NOW - timedelta(days=3),
        "updated_at": _NOW - timedelta(days=1),
        "expires_at": None,
        "valid_at": datetime(2026, 9, 15),
        "run_id": "run-7",
        "source_trace": "observed://alertmanager",
        "tags": ["alert", "replica"],
        "entities": ["ch-3"],
        "temporal_anchor": datetime(2026, 9, 15, 8),
        "temporal_confidence": 0.7,
        "reinforcement_count": 3,
        "last_reinforced_at": _NOW - timedelta(days=1),
        "source_resource_id": "res-1",
        "actor": "process:sre-bot",
        "source_class": "observed",
        "sensitivity": "low",
        "files": ["deploy/ch.yaml"],
        "concepts": ["merge_storm"],
        "verified_by": "human:owner",
        "verified_at": _NOW - timedelta(days=2),
        "verified_sha256": "abc",
        "grounding": "cited",
        "evidence": "row 1000",
        "on_expire": "demote",
        "expire_reason": "seasonal",
        "char_limit": 4000,
    }
    base.update(over)
    return MemoryRow(**base)


_MIRROR_ROW: dict[str, Any] = {
    **EMBEDDING_PERSISTED_COLS,
    "org": "test",
    "namespace": "ops-alerts",
    "agent": "sre",
    "user_id": "-",
    "session_id": "-",
    "memory_key": _FROM,
    "content_excerpt": "ReplicaLag ch-3 42 (#alert_3f9c1a2b)",
    "content_sha256": sha256_value(_OLD_VALUE),
    "embedding_model": "fake-test",
    "embedding_dim": 3,
    "embedding": [0.1, 0.2, 0.3],
    "created_at": _NOW - timedelta(days=3),
    "last_reinforced_at": _NOW - timedelta(days=1),
    "version": 100,
    "tags": ["alert", "replica"],
    "entities": ["ch-3"],
    "status": "active",
    "confidence": 0.9,
    "source_resource_id": "res-1",
    "source_class": "observed",
    "verified": 1,
    "files": ["deploy/ch.yaml"],
    "concepts": ["merge_storm"],
}
_OTHER_AGENT_MIRROR = {**_MIRROR_ROW, "agent": "other-agent"}

_CHUNK_ROW: dict[str, Any] = {
    "agent": "sre",
    "session_id": f"memory.set:{_FROM}",
    "run_id": "-",
    "chunk_index": 0,
    "content_sha256": "c" * 64,
    "content": "Replica lag …",
    "embedding": [0.1, 0.1, 0.1],
    "embedding_model": "fake-test",
    "embedding_dim": 3,
    "parent_memory_key": _FROM,
    "line_start": 1,
    "line_end": 4,
}


class _CH:
    """Records inserts; `query_all` answers routed by a SQL needle."""

    def __init__(self, routes: list[tuple[str, list[dict[str, Any]]]] | None = None) -> None:
        self.inserts: list[tuple[str, list[dict[str, Any]], dict[str, Any]]] = []
        self.query_all_sqls: list[str] = []
        self.routes = routes or []
        self.fail_inserts_into: tuple[str, ...] = ()
        self.memory_heads: dict[Any, Any] = {}

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        if table in self.fail_inserts_into:
            raise RuntimeError(f"insert into {table} unavailable")
        self.inserts.append((table, [dict(r) for r in rows], settings or {}))
        if table == "loom.memory":
            from server.memory.store.rows import identity_key

            self.memory_heads.update({identity_key(row): row for row in rows})

    async def query_one(self, *_: Any, **__: Any) -> dict[str, Any] | None:
        return None

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.query_all_sqls.append(sql)
        if "FROM loom.memory FINAL" in sql and "PREWHERE (org, namespace" in sql:
            return [self.memory_heads[key] for key in params["keys"] if key in self.memory_heads]
        for needle, result in self.routes:
            if needle in sql:
                return [dict(r) for r in result]
        return []

    async def execute(self, *_: Any, **__: Any) -> None:
        return None

    def rows_for(self, table: str) -> list[dict[str, Any]]:
        return [r for t, rows, _ in self.inserts if t == table for r in rows]


def _ch_with_mirror_and_chunks() -> _CH:
    return _CH(
        routes=[
            ("FROM loom.memory_embeddings FINAL", [_MIRROR_ROW, _OTHER_AGENT_MIRROR]),
            ("FROM loom.memory_chunks FINAL", [_CHUNK_ROW]),
        ]
    )


class _Harness:
    """The move's collaborators: the source read, memory.set and memory.delete
    stubbed and recorded, a fake ClickHouse under the redirect write."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        source: MemoryRow | None,
        ch: _CH | None = None,
        set_out: MemorySetOutput | None = None,
    ) -> None:
        self.ch = ch or _ch_with_mirror_and_chunks()
        if source is not None:
            from server.memory.store.rows import identity_key

            self.ch.memory_heads[identity_key(source)] = source.model_dump()
        self.set_inputs: list[Any] = []
        self.delete_inputs: list[Any] = []
        self.get_by_key_calls: list[tuple[memory_repo.Identity, str]] = []
        self.set_out = set_out or MemorySetOutput(
            version=777,
            memory_id=_DEST_ID,
            content_sha256="d" * 64,
            memory_key=_TO,
            advisories=["base64-encoded"],
        )
        by_key: dict[str, MemoryRow | None] = {_FROM: source}

        async def _get_by_key(identity: Any, key: str, **_: Any) -> MemoryRow | None:
            self.get_by_key_calls.append((identity, key))
            return by_key.get(key)

        async def _set(inp: Any) -> MemorySetOutput:
            self.set_inputs.append(inp)
            return self.set_out

        async def _delete(inp: Any, dest_id: str) -> Any:
            self.delete_inputs.append(inp)
            self.deleted_for = dest_id
            return object()

        self.by_key = by_key
        monkeypatch.setattr(memory_repo, "get_by_key", _get_by_key)
        monkeypatch.setattr(write_mod, "handle_memory_set", _set)
        monkeypatch.setattr(
            "server.memory.app.write.handle_memory_set", write_mod.handle_memory_set
        )
        monkeypatch.setattr(mv, "_tombstone_source", _delete)
        monkeypatch.setattr(mv, "get_client", lambda: self.ch)


def _inp(**kw: Any) -> MemoryMoveInput:
    base: dict[str, Any] = {
        "org": "test",
        "namespace": "ops-alerts",
        "agent": "sre",
        "from_key": _FROM,
        "to_key": _TO,
    }
    base.update(kw)
    return MemoryMoveInput(**base)


def _move(inp: MemoryMoveInput) -> Any:
    return asyncio.run(mv.handle_memory_move(inp))


def _refusal(inp: MemoryMoveInput) -> HTTPException:
    with pytest.raises(HTTPException) as ei:
        _move(inp)
    return ei.value


def _redirect_row(ch: _CH) -> dict[str, Any]:
    rows = ch.rows_for("loom.memory")
    assert len(rows) == 1, rows
    return rows[0]


# ---------------------------------------------------------------- the move


def test_plain_move_writes_the_destination_through_memory_set_with_the_sources_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    out = _move(_inp())

    assert len(h.set_inputs) == 1
    s = h.set_inputs[0]
    assert (s.memory_key, s.value, s.memory_type) == (_TO, _OLD_VALUE, "semantic")
    assert (s.tags, s.entities, s.confidence) == (["alert", "replica"], ["ch-3"], 0.9)
    assert (s.valid_at, s.source_resource_id) == (datetime(2026, 9, 15), "res-1")
    assert s.source_trace == "observed://alertmanager"
    # the rename stays with the row's writer
    assert (s.org, s.namespace, s.agent, s.user_id, s.session_id) == (
        "test",
        "ops-alerts",
        "sre",
        "-",
        "-",
    )
    # `observed` is server-decided: not declared, so memory.set stamps it
    assert s.source_class is None
    assert s.classify is False and s.dry_run is False

    assert out.from_key == _FROM and out.to_key == _TO
    assert out.redirected is True and out.dry_run is False
    assert (out.memory_id, out.version, out.content_sha256) == (_DEST_ID, 777, "d" * 64)
    assert out.advisories == ["base64-encoded"]  # memory.set's, passed through

    red = _redirect_row(h.ch)
    assert red["status"] == "duplicate" and red["duplicate_of"] == _DEST_ID
    assert red["memory_key"] == _FROM and red["memory_id"] == _SRC_ID
    assert red["version"] > 100
    assert json.loads(red["value"]) == _OLD_VALUE  # the source's value is never rewritten


def test_a_declarable_source_class_is_carried_to_the_destination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source(source_class="imported"))
    _move(_inp())
    assert h.set_inputs[0].source_class == "imported"


def test_a_row_an_older_build_restored_with_the_delete_marker_moves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # An older build's restore of a memory.delete_version tombstone kept its marker on the
    # live row; memory.set refuses that trace, so the move's row drops it.
    h = _Harness(monkeypatch, source=_source(source_trace="memory.delete_version:42"))
    _move(_inp())
    assert h.set_inputs[0].source_trace == ""


def test_value_and_shape_overrides_reach_the_new_row_and_the_redirect_still_points_at_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    out = _move(
        _inp(
            value=_NEW_VALUE,
            memory_type="episodic",
            tags=["claim"],
            entities=["shared-tier"],
            valid_at=datetime(2026, 9, 18),
            source_resource_id="res-2",
        )
    )
    s = h.set_inputs[0]
    assert s.value == _NEW_VALUE and s.memory_type == "episodic"
    assert s.tags == ["claim"] and s.entities == ["shared-tier"]
    assert s.valid_at == datetime(2026, 9, 18) and s.source_resource_id == "res-2"
    assert out.memory_type == "episodic"

    red = _redirect_row(h.ch)
    assert red["status"] == "duplicate" and red["duplicate_of"] == _DEST_ID
    assert json.loads(red["value"]) == _OLD_VALUE  # the old shape stays under the old key
    assert red["memory_type"] == "semantic" and red["tags"] == ["alert", "replica"]


def test_keep_redirect_false_takes_the_delete_path_and_writes_no_redirect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    out = _move(_inp(keep_redirect=False))
    assert len(h.set_inputs) == 1 and h.set_inputs[0].memory_key == _TO
    assert len(h.delete_inputs) == 1
    d = h.delete_inputs[0]
    assert (d.memory_key, d.agent, d.user_id, d.session_id) == (_FROM, "sre", "-", "-")
    assert h.deleted_for == _DEST_ID
    assert out.redirected is False and out.memory_id == _DEST_ID
    assert h.ch.inserts == []  # Internal retirement (stubbed) owns the source's rows.


# ------------------------------------------- the destination write and its peers


async def _merge_answer(monkeypatch: pytest.MonkeyPatch, inp: Any, into: MemoryRow) -> Any:
    """What `memory.set` answers when its check merges the write into `into`: the real
    `_set_merge`, with the read of the row and its reinforcement stubbed."""

    async def _get_by_id(*_: Any, **__: Any) -> MemoryRow:
        return into

    async def _reinforce(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(memory_repo, "get_by_id", _get_by_id)
    monkeypatch.setattr(cf, "auto_reinforce_peer", _reinforce)
    monkeypatch.setattr(set_commit, "record_drop", lambda *_, **__: None)
    w = SimpleNamespace(input=inp, retyped_from="", version=778, new_sha="n" * 64)
    verdict = SimpleNamespace(existing_memory_id=str(into.memory_id), merge_scope="")
    return await set_commit._set_merge(w, None, None, verdict, [])


def _merging_into(monkeypatch: pytest.MonkeyPatch, h: _Harness, into: MemoryRow) -> None:
    """The destination write merges into `into` and writes nothing."""

    async def _set(inp: Any) -> Any:
        h.set_inputs.append(inp)
        return await _merge_answer(monkeypatch, inp, into)

    monkeypatch.setattr(write_mod, "handle_memory_set", _set)


class _PeersCH(_CH):
    """The peer statements over the source row alone, as ClickHouse answers them: a
    vector is left out when the statement excludes its key."""

    def __init__(self, source: MemoryRow) -> None:
        super().__init__()
        self.source = source
        self.peer_statements: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        peer = {k: getattr(self.source, k) for k in ("agent", "user_id", "session_id")}
        peer["memory_key"] = self.source.memory_key
        if "cosineDistance" in sql:
            self.peer_statements.append((sql, dict(params)))
            excluded = {params["self_key"]}
            if "{renamed_key:String}" in sql:
                excluded.add(params["renamed_key"])
            return [] if self.source.memory_key in excluded else [{**peer, "dist": 0.0}]
        if "{ids:Array(Tuple" in sql:
            row = {
                **peer,
                "memory_id": self.source.memory_id,
                "value": json.dumps(self.source.value),
                "pinned": False,
                "run_id": "-",
                "valid_at": None,
                "scope_tags": [],
            }
            return [row] if tuple(peer.values()) in [tuple(i) for i in params["ids"]] else []
        return await super().query_all(sql, params)


def _checked_destination_write(
    monkeypatch: pytest.MonkeyPatch, h: _Harness, source: MemoryRow, events: list[str]
) -> _PeersCH:
    """The destination write runs the real duplicate check over a namespace that holds
    the source row: merged, it answers as `memory.set` does and writes nothing."""
    peers = _PeersCH(source)
    monkeypatch.setattr(cf, "get_client", lambda: peers)

    async def _set(inp: Any) -> Any:
        h.set_inputs.append(inp)
        verdict = await cf.check_on_commit(
            write_scope=EVERYWHERE_KEY,
            org=inp.org,
            namespace=inp.namespace,
            agent=inp.agent,
            memory_type=inp.memory_type,
            memory_key=inp.memory_key,
            new_value=json.dumps(inp.value),
            new_embedding=[1.0, 0.0],
            new_user_id=inp.user_id,
            resolved_threshold=0.9,
            resolved_duplicate_threshold=0.97,
            resolved_policy=cf.DEFAULT_CONFLICT_POLICY,
            allowlisted_keys={},
        )
        if verdict.verdict == "merge":
            return await _merge_answer(monkeypatch, inp, source)
        events.append("destination written")
        return h.set_out

    monkeypatch.setattr(write_mod, "handle_memory_set", _set)
    return peers


def test_a_plain_move_is_not_merged_into_the_row_it_renames(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A move that keeps the value restates the source. Judged against the source, the
    destination write merges into it, writes nothing and answers the source's id, and
    the source is then retired into itself."""
    source = _source()
    h = _Harness(monkeypatch, source=source)
    events: list[str] = []
    peers = _checked_destination_write(monkeypatch, h, source, events)

    out = _move(_inp())

    assert events == ["destination written"]
    assert out.memory_id == _DEST_ID and out.redirected is True
    red = _redirect_row(h.ch)
    assert (red["memory_id"], red["status"], red["duplicate_of"]) == (
        _SRC_ID,
        "duplicate",
        _DEST_ID,
    )
    # The exclusion is the statement's own: the renamed key beside the write's key.
    (sql, params), *_ = peers.peer_statements
    assert "memory_key != {self_key:String}" in sql
    assert "memory_key != {renamed_key:String}" in sql
    assert (params["self_key"], params["renamed_key"]) == (_TO, _FROM)


def test_without_a_redirect_the_new_row_is_written_before_the_source_is_tombstoned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = _source()
    h = _Harness(monkeypatch, source=source)
    events: list[str] = []
    _checked_destination_write(monkeypatch, h, source, events)

    async def _tombstone(row: MemoryRow, dest_id: str) -> None:
        events.append(f"tombstoned {row.memory_key}")

    monkeypatch.setattr(mv, "_tombstone_source", _tombstone)
    out = _move(_inp(keep_redirect=False))

    assert events == ["destination written", f"tombstoned {_FROM}"]
    assert out.memory_id == _DEST_ID and out.redirected is False


def test_only_a_moves_destination_write_excludes_a_second_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Outside a move the same write is a restatement of the row: it merges."""
    source = _source()
    h = _Harness(monkeypatch, source=source)
    peers = _checked_destination_write(monkeypatch, h, source, [])
    out = asyncio.run(write_mod.handle_memory_set(mv._destination_input(_inp(), source)))
    assert (out.conflict_verdict, out.memory_id, out.noop) == ("merge", _SRC_ID, True)
    (sql, params), *_ = peers.peer_statements
    assert "renamed_key" not in sql and "renamed_key" not in params


@pytest.mark.parametrize("keep_redirect", [True, False])
def test_a_destination_write_that_answers_the_source_itself_fails_before_the_source_is_touched(
    monkeypatch: pytest.MonkeyPatch, keep_redirect: bool
) -> None:
    """Whatever path merges the write into the source, the source is never redirected to
    itself (hidden from every read) or tombstoned for a row that was not written."""
    source = _source()
    h = _Harness(monkeypatch, source=source)
    _merging_into(monkeypatch, h, source)

    with pytest.raises(LoomServerError) as ei:
        _move(_inp(keep_redirect=keep_redirect))

    assert ei.value.status_code == 500 and ei.value.code == "INTERNAL_ERROR"
    assert _FROM in ei.value.message and _TO in ei.value.message
    assert len(h.set_inputs) == 1
    assert h.ch.inserts == [] and h.delete_inputs == []


def test_a_destination_write_merged_into_a_third_row_redirects_the_source_to_that_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The value is already stored under another key: nothing is written, the merge
    names that row and the old key redirects to it."""
    h = _Harness(monkeypatch, source=_source())
    third = _source(memory_id=_THIRD_ID, memory_key="replica_lag_runbook", value=_NEW_VALUE)
    _merging_into(monkeypatch, h, third)

    out = _move(_inp(value=_NEW_VALUE))

    assert (out.memory_id, out.version, out.redirected) == (_THIRD_ID, 778, True)
    assert out.content_sha256 == served_content_sha256(_NEW_VALUE)
    assert _redirect_row(h.ch)["duplicate_of"] == _THIRD_ID
    assert [k for _, k in h.get_by_key_calls] == [_FROM]


def test_a_merge_that_names_no_row_redirects_to_the_live_row_under_the_new_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A merge into a row outside the caller's read scope names no id. The source is
    redirected to the live row under the new key, or the move is refused untouched."""
    h = _Harness(monkeypatch, source=_source())
    third = _source(memory_id=_THIRD_ID, memory_key="replica_lag_runbook", user_id="someone")
    _merging_into(monkeypatch, h, third)
    own_user = ReadFilters(scope="own_user", user_id="another", session_id=None)
    monkeypatch.setattr(set_commit, "request_scope", lambda: own_user)

    e = _refusal(_inp())
    assert e.status_code == 409 and e.detail["code"] == "DESTINATION_NOT_WRITTEN"
    assert h.ch.inserts == []

    h.by_key[_TO] = _source(memory_id=_DEST_ID, memory_key=_TO, value=_NEW_VALUE)
    out = _move(_inp())
    assert out.memory_id == _DEST_ID
    assert _redirect_row(h.ch)["duplicate_of"] == _DEST_ID
    assert [k for _, k in h.get_by_key_calls] == [_FROM, _TO, _FROM, _TO]


# ------------------------------------------------------------- the refusals


def test_missing_or_tombstoned_source_is_404(monkeypatch: pytest.MonkeyPatch) -> None:
    h = _Harness(monkeypatch, source=None)
    e = _refusal(_inp())
    assert e.status_code == 404 and e.detail["code"] == "NOT_FOUND"
    assert h.set_inputs == [] and h.ch.inserts == []

    h = _Harness(monkeypatch, source=_source(tombstoned_at=_NOW))
    e = _refusal(_inp())
    assert e.status_code == 404 and h.set_inputs == []


def test_same_key_is_400_before_any_read(monkeypatch: pytest.MonkeyPatch) -> None:
    h = _Harness(monkeypatch, source=_source())
    e = _refusal(_inp(to_key=_FROM))
    assert e.status_code == 400 and e.detail["code"] == "SAME_KEY"
    assert h.get_by_key_calls == [] and h.set_inputs == []


def test_an_already_redirected_source_is_409_naming_its_canonical(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source(status="duplicate", duplicate_of=_DEST_ID))
    e = _refusal(_inp())
    assert e.status_code == 409 and e.detail["code"] == "ALREADY_REDIRECTED"
    assert e.detail["duplicate_of"] == _DEST_ID
    assert h.set_inputs == [] and h.ch.inserts == []


def test_hash_precondition_is_409_on_mismatch_and_passes_on_the_current_hash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    e = _refusal(_inp(if_match_sha256="0" * 64))
    assert e.status_code == 409 and e.detail["code"] == "PRECONDITION_FAILED"
    assert e.detail["current_sha256"] == sha256_value_json(json.dumps(_OLD_VALUE))
    assert h.set_inputs == []

    out = _move(_inp(if_match_sha256=sha256_value_json(json.dumps(_OLD_VALUE))))
    assert out.redirected is True and len(h.set_inputs) == 1


def test_a_conditional_move_of_a_source_a_write_is_held_to_is_409(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under Postgres a write held to the source could fail the move's condition once
    committed: the move answers 409 `held_write` and writes nothing."""
    h = _Harness(monkeypatch, source=_source())
    asked: list[Any] = []

    async def _held_keys(identity: Any, keys: list[str]) -> set[str]:
        asked.append((identity, keys))
        return set(keys)

    monkeypatch.setattr(mv.held_writes, "pg", SimpleNamespace(enabled=lambda: True))
    monkeypatch.setattr(mv.held_writes.pg_held, "held_keys", _held_keys)
    with pytest.raises(PreconditionFailedError) as refused:
        _move(_inp(if_match_sha256=sha256_value_json(json.dumps(_OLD_VALUE))))
    assert refused.value.extra["reason"] == "held_write"
    assert asked == [(("test", "ops-alerts", "sre", "-", "-"), [_FROM])]
    assert h.set_inputs == [] and h.ch.inserts == []


@pytest.mark.parametrize("dry_run", [False, True])
def test_a_stale_hash_over_a_high_source_is_refused_without_its_hash(
    monkeypatch: pytest.MonkeyPatch, dry_run: bool
) -> None:
    # A refusal leaves no audit row: the hash of a `high` row comes from a read by key.
    source = _source(sensitivity="high")
    h = _Harness(monkeypatch, source=source)
    e = _refusal(_inp(if_match_sha256="0" * 64, dry_run=dry_run))
    assert e.status_code == 409 and e.detail["code"] == "PRECONDITION_FAILED"
    assert e.detail["current_sha256"] == ""
    assert served_content_sha256(source.value) not in e.detail["message"]
    assert h.set_inputs == [] and h.delete_inputs == [] and h.ch.inserts == []


def test_a_read_only_lock_refuses_the_move_and_a_no_delete_lock_permits_a_redirect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source(lock_mode="read_only", locked_by="human:owner"))
    e = _refusal(_inp())
    assert e.status_code == 423 and h.set_inputs == []

    h = _Harness(monkeypatch, source=_source(lock_mode="no_delete", locked_by="human:owner"))
    assert _move(_inp()).redirected is True
    e = _refusal(_inp(keep_redirect=False))
    assert e.status_code == 423 and h.delete_inputs == []


# ---------------------------------------------------------------- dry run


def test_dry_run_writes_nothing_and_previews_the_destination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    long_value = "x" * 900
    out = _move(_inp(dry_run=True, value=long_value, memory_type="episodic"))
    assert out.dry_run is True and out.redirected is False
    assert (out.memory_id, out.version, out.content_sha256) == ("", 0, "")
    assert out.memory_type == "episodic" and out.value_preview == "x" * 200
    assert h.set_inputs == [] and h.delete_inputs == [] and h.ch.inserts == []

    out = _move(_inp(dry_run=True))
    assert out.value_preview == json.dumps(_OLD_VALUE)[:200]


def test_a_dry_run_never_previews_a_high_value(monkeypatch: pytest.MonkeyPatch) -> None:
    # A high value is readable by key only, through an audited read.
    _Harness(monkeypatch, source=_source(sensitivity="high"))
    out = _move(_inp(dry_run=True))
    assert out.dry_run is True and out.value_preview == "" and out.sensitivity == "high"


# ------------------------------------------------ every column carried forward


def test_redirect_version_carries_every_memory_column_of_the_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = _source()
    h = _Harness(monkeypatch, source=source)
    _move(_inp())
    red = _redirect_row(h.ch)
    assert set(red) == set(MEMORY_PERSISTED_COLS)
    expected = memory_repo.build_memory_version_row(source)
    changed = {"version", "status", "duplicate_of", "updated_at"}
    for col in MEMORY_PERSISTED_COLS:
        if col in changed:
            continue
        assert red[col] == expected[col], col
    assert red["status"] == "duplicate" and red["duplicate_of"] == _DEST_ID
    assert red["updated_at"] > source.updated_at
    # the typed write: committed, not async
    table, _, settings = h.ch.inserts[0]
    assert table == "loom.memory" and settings.get("async_insert") == 0


def test_mirror_rows_of_the_source_identity_are_restamped_duplicate_with_every_column(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    _move(_inp())
    emb = h.ch.rows_for("loom.memory_embeddings")
    assert len(emb) == 1, emb  # the other agent's row under the same key is not touched
    row = emb[0]
    assert set(row) >= set(EMBEDDING_PERSISTED_COLS)
    assert row["status"] == "duplicate" and row["agent"] == "sre"
    assert row["version"] > _MIRROR_ROW["version"]
    for col in EMBEDDING_PERSISTED_COLS:
        if col in ("status", "version", "content_excerpt_lemma"):
            continue
        assert row[col] == _MIRROR_ROW[col], col
    assert any("FROM loom.memory_embeddings FINAL" in s for s in h.ch.query_all_sqls)


def test_source_chunks_are_tombstoned(monkeypatch: pytest.MonkeyPatch) -> None:
    h = _Harness(monkeypatch, source=_source())
    _move(_inp())
    chunks = h.ch.rows_for("loom.memory_chunks")
    assert len(chunks) == 1
    c = chunks[0]
    assert c["parent_memory_key"] == _FROM and c["tombstoned_at"] is not None
    assert c["session_id"] == f"memory.set:{_FROM}" and c["chunk_index"] == 0


def test_mirror_and_chunk_failures_leave_the_redirect_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _ch_with_mirror_and_chunks()
    ch.fail_inserts_into = ("loom.memory_embeddings", "loom.memory_chunks")
    h = _Harness(monkeypatch, source=_source(), ch=ch)
    out = _move(_inp())
    assert out.redirected is True
    assert _redirect_row(h.ch)["status"] == "duplicate"


# ------------------------------------------- what the readers do afterwards


def _redirected_source_row(monkeypatch: pytest.MonkeyPatch) -> MemoryRow:
    """The source row as `memory.get` reads it after the move: built from the
    redirect version the handler inserted."""
    h = _Harness(monkeypatch, source=_source())
    _move(_inp())
    red = _redirect_row(h.ch)
    return MemoryRow.from_snapshot(red, value=_OLD_VALUE, pinned=bool(red["pinned"]))


def _destination_row() -> MemoryRow:
    return _source(memory_id=_DEST_ID, memory_key=_TO, value=_NEW_VALUE, version=777)


def _wire_readers(monkeypatch: pytest.MonkeyPatch, redirect: MemoryRow) -> None:
    async def _get_by_key(identity: Any, key: str, **_: Any) -> MemoryRow | None:
        return redirect if key == _FROM else None

    async def _get_by_id(memory_id: str, **_: Any) -> MemoryRow | None:
        return _destination_row() if memory_id == _DEST_ID else None

    async def _canonical_keys_for(org: str, ns: str, ids: list[str]) -> dict[str, str]:
        return {_DEST_ID: _TO} if _DEST_ID in ids else {}

    monkeypatch.setattr(memory_repo, "get_by_key", _get_by_key)
    monkeypatch.setattr(memory_repo, "get_by_id", _get_by_id)
    monkeypatch.setattr(
        "server.memory.app.served_duplicates.canonical_keys_for", _canonical_keys_for
    )


def test_memory_get_on_the_old_key_answers_the_old_value_with_canonical_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    redirect = _redirected_source_row(monkeypatch)
    _wire_readers(monkeypatch, redirect)
    out = asyncio.run(
        mem_handlers._handle_memory_get(
            MemoryGetInput(org="test", namespace="ops-alerts", agent="sre", memory_key=_FROM)
        )
    )
    assert out.found is True and out.value == _OLD_VALUE
    assert out.status == "duplicate" and out.canonical_key == _TO
    assert out.resolved_from is None and out.memory_id == _SRC_ID


def test_memory_get_follow_serves_the_new_row_with_resolved_from(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    redirect = _redirected_source_row(monkeypatch)
    _wire_readers(monkeypatch, redirect)
    out = asyncio.run(
        mem_handlers._handle_memory_get(
            MemoryGetInput(
                org="test", namespace="ops-alerts", agent="sre", memory_key=_FROM, follow=True
            )
        )
    )
    assert out.found is True and out.value == _NEW_VALUE
    assert out.memory_id == _DEST_ID and out.status == "active"
    assert out.resolved_from == _FROM and out.canonical_key == _TO


def test_memory_list_hides_the_redirect_by_default_and_include_duplicates_shows_it() -> None:
    ident = memory_repo.Identity(org="test", namespace="ops-alerts", agent="sre")
    ch = _CH()
    asyncio.run(
        memory_repo.list_by_namespace(ident, ch=ch, include_duplicates=False, scope=WHOLE_NAMESPACE)
    )
    assert "status != 'duplicate'" in ch.query_all_sqls[-1]
    asyncio.run(
        memory_repo.list_by_namespace(ident, ch=ch, include_duplicates=True, scope=WHOLE_NAMESPACE)
    )
    assert "status != 'duplicate'" not in ch.query_all_sqls[-1]


def test_search_and_list_predicates_hide_a_duplicate_row() -> None:
    from server.memory.domain import temporal_sql

    assert "duplicate" not in temporal_sql.SERVED_STATUSES  # search's legs
    assert "duplicate" in temporal_sql.LIVE_STATUSES  # the write path still sees it


def test_memory_history_reads_the_append_only_mirror_the_redirect_lands_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _CH()
    ident = memory_repo.Identity(org="test", namespace="ops-alerts", agent="sre")
    asyncio.run(memory_repo.list_history(ident, _FROM, ch=ch, limit=10, scope=WHOLE_NAMESPACE))
    sql = ch.query_all_sqls[-1]
    assert "loom.memory_versions" in sql
    # the redirect is an INSERT into loom.memory; memory_versions_mv copies
    # every insert, status and duplicate_of included
    from pathlib import Path

    schema = (Path(__file__).resolve().parents[2] / "schemas/schema.sql").read_text()
    mv_at = schema.index("loom.memory_versions_mv TO loom.memory_versions")
    body = schema[mv_at : mv_at + 4000]
    assert "status" in body and "duplicate_of" in body


# ------------------------------------------------------- the watched edges

_UP = "assumption/pg"
_WRITTEN = _NOW - timedelta(days=2)


def _edge(from_key: str = _FROM, **over: Any) -> dict[str, Any]:
    """A stored `operator_edges` row as `watched_edge_rows` answers it."""
    row: dict[str, Any] = {
        "from_key": from_key,
        "to_key": _UP,
        "relation": "depends_on",
        "label": "",
        "explanation": "the alert reads replica lag",
        "evidence": [],
        "confidence": 1.0,
        "weight": 1.0,
        "author": "human:eli",
        "run_id": "-",
        "created_at": _WRITTEN,
        "tombstoned_at": None,
        "declared_at": _WRITTEN,
    }
    row.update(over)
    return row


def _version(key: str, agent: str, **over: Any) -> Any:
    from server.memory.domain.upstream import Version

    row: dict[str, Any] = {
        "memory_key": key,
        "memory_id": f"id-{agent}-{key}",
        "agent": agent,
        "user_id": "-",
        "session_id": "-",
        "version": 1,
        "stamped_at": _NOW.replace(tzinfo=mv.UTC) - timedelta(days=1),
    }
    return Version(**(row | over))


class _Edges:
    """The edge reads and writes of a move: the stored edges of each key, the edges
    into the old key, the rows of both keys (`read_keys`, and the old key's history
    `ladder_versions`), and every `link_edge` call in order."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        h: _Harness,
        *,
        out: list[dict[str, Any]] | None = None,
        at_new: list[dict[str, Any]] | None = None,
        into: list[Any] | None = None,
        versions: list[Any] | None = None,
    ) -> None:
        from server.memory.app.upstream import KeysRead

        self.links: list[list[dict[str, Any]]] = []
        self.into_reads = 0
        stored = {_FROM: out or [], _TO: at_new or []}
        by_key: dict[str, list[Any]] = {}
        for v in versions or []:
            by_key.setdefault(v.memory_key, []).append(v)

        async def _rows(_org: str, _ns: str, key: str, **_: Any) -> list[dict[str, Any]]:
            return [dict(r) for r in stored.get(key, [])]

        async def _into(*_: Any, **__: Any) -> list[Any]:
            self.into_reads += 1
            return list(into or [])

        async def _read(*_: Any, **__: Any) -> Any:
            return KeysRead(by_key, set(), {})

        async def _ladder(_org: str, _ns: str, keys: list[str], **_: Any) -> Any:
            return {k: by_key.get(k, []) for k in keys}, set()

        async def _link(*rows: dict[str, Any]) -> None:
            # the redirect row written so far tells a copy from a removal by its order
            after = bool(h.ch.rows_for("loom.memory"))
            self.links.append([{**r, "_after_redirect": after} for r in rows])

        monkeypatch.setattr(mv.operator_edges, "watched_edge_rows", _rows)
        monkeypatch.setattr(mv.operator_edges, "edges_into", _into)
        monkeypatch.setattr(mv.upstream, "read_keys", _read)
        monkeypatch.setattr(mv.upstream_reads, "ladder_versions", _ladder)
        monkeypatch.setattr(mv._ops, "link_edge", _link)


def _marker(h: _Harness) -> str:
    return getattr(h.set_inputs[0], "_trace", "") or ""


def test_a_move_copies_the_old_keys_edges_and_removes_them_with_its_last_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_move import CarriedEdge

    h = _Harness(monkeypatch, source=_source())
    reflection = _edge(from_key="reflection:run-9", run_id="run-9")
    e = _Edges(monkeypatch, h, out=[_edge(), reflection, _edge(to_key="gone", tombstoned_at=_NOW)])
    out = _move(_inp())

    assert _marker(h) == f'observed://alertmanager\nmoved:{{"id":"{_SRC_ID}","key":"{_FROM}"}}'
    copies, removals = e.links
    # the copy keeps the edge's write time and author, and lands before the source retires
    assert [(r["from_key"], r["to_key"], r["created_at"], r["author"]) for r in copies] == [
        (_TO, _UP, _WRITTEN, "human:eli")
    ]
    assert copies[0]["tombstoned_at"] is None and not copies[0]["_after_redirect"]
    assert copies[0]["org"] == "test" and copies[0]["namespace"] == "ops-alerts"
    # with no other row at the old key its edge goes, after the redirect
    assert [(r["from_key"], r["to_key"]) for r in removals] == [(_FROM, _UP)]
    assert removals[0]["tombstoned_at"] is not None and removals[0]["_after_redirect"]
    assert out.edges_carried == [CarriedEdge(from_key=_TO, to_key=_UP, relation="depends_on")]
    assert out.edges_refreshed == [] and out.old_edges_kept is False
    assert out.rows_sharing_edges == 0
    # with edges out of the old key the destination is marked whatever rests on it
    assert e.into_reads == 0


def test_a_move_copies_each_edge_with_its_declaration(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fails when a copy or a removal declares the edge at the move: it was declared when
    # the row first rested on its upstream, and an edge an older build wrote has no time.
    h = _Harness(monkeypatch, source=_source())
    declared = _WRITTEN - timedelta(days=5, microseconds=-250)
    out = [_edge(declared_at=declared), _edge(to_key="assumption/disk", declared_at=None)]
    e = _Edges(monkeypatch, h, out=out)
    _move(_inp())
    copies, removals = e.links
    want = [(_UP, declared), ("assumption/disk", None)]
    assert [(r["to_key"], r["declared_at"]) for r in copies] == want
    assert [(r["to_key"], r["declared_at"]) for r in removals] == want


def test_another_live_row_at_the_old_key_keeps_its_edges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    rows = [_version(_FROM, "sre"), _version(_FROM, "bob"), _version(_TO, "carol")]
    e = _Edges(monkeypatch, h, out=[_edge()], versions=rows)
    out = _move(_inp())
    assert len(e.links) == 1 and e.links[0][0]["from_key"] == _TO
    assert out.old_edges_kept is True and out.rows_sharing_edges == 1


def test_rows_sharing_the_edges_counts_only_rows_the_caller_may_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The old key keeps its edges for a row the caller cannot read; the count of rows
    at the new key names none of them."""
    h = _Harness(monkeypatch, source=_source(user_id="ann"))
    rows = [
        _version(_FROM, "sre", user_id="ann"),
        _version(_FROM, "bob", user_id="bea"),
        _version(_TO, "carol", user_id="ann"),
        _version(_TO, "dave", user_id="bea"),
    ]
    _Edges(monkeypatch, h, out=[_edge()], versions=rows)
    own_user = ReadFilters(scope="own_user", user_id="ann", session_id=None)
    monkeypatch.setattr(mv, "request_scope", lambda: own_user)
    out = _move(_inp(user_id="ann"))
    assert out.old_edges_kept is True and out.rows_sharing_edges == 1


def test_a_row_whose_postgres_head_the_history_lacks_keeps_the_edges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    e = _Edges(monkeypatch, h, out=[_edge()])

    async def _read(*_: Any, **__: Any) -> Any:
        from server.memory.app.upstream import KeysRead

        return KeysRead({}, set(), {("bob", "-", "-", _FROM): ("id-bob", 3)})

    monkeypatch.setattr(mv.upstream, "read_keys", _read)
    assert _move(_inp()).old_edges_kept is True
    assert len(e.links) == 1


def test_an_edge_the_new_key_holds_is_left_and_one_it_removed_is_written_after_the_removal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    removed_at = _NOW - timedelta(hours=1)
    e = _Edges(
        monkeypatch,
        h,
        out=[_edge(), _edge(to_key="assumption/disk")],
        at_new=[
            _edge(from_key=_TO, created_at=_NOW - timedelta(days=9)),
            _edge(
                from_key=_TO,
                to_key="assumption/disk",
                created_at=removed_at,
                tombstoned_at=removed_at,
            ),
        ],
    )
    out = _move(_inp())
    copies = e.links[0]
    assert [(r["to_key"], r["created_at"]) for r in copies] == [
        ("assumption/disk", removed_at + timedelta(seconds=1))
    ]
    assert [(c.to_key, c.already_present) for c in out.edges_carried] == [
        (_UP, True),
        ("assumption/disk", False),
    ]
    assert [c.to_key for c in out.edges_refreshed] == ["assumption/disk"]


def test_each_authors_row_of_an_edge_is_copied_and_removed_and_the_edge_listed_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_move import CarriedEdge

    h = _Harness(monkeypatch, source=_source())
    later = _WRITTEN + timedelta(hours=1)
    e = _Edges(monkeypatch, h, out=[_edge(), _edge(author="agent:ops", created_at=later)])
    out = _move(_inp())
    copies, removals = e.links
    assert [(r["from_key"], r["author"], r["created_at"]) for r in copies] == [
        (_TO, "human:eli", _WRITTEN),
        (_TO, "agent:ops", later),
    ]
    assert [(r["from_key"], r["author"]) for r in removals] == [
        (_FROM, "human:eli"),
        (_FROM, "agent:ops"),
    ]
    assert out.edges_carried == [CarriedEdge(from_key=_TO, to_key=_UP, relation="depends_on")]


def test_an_edge_into_the_destination_key_is_not_copied_but_leaves_the_old_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A key never links to itself: the moved row's edge to its new key is not carried.
    h = _Harness(monkeypatch, source=_source())
    e = _Edges(monkeypatch, h, out=[_edge(), _edge(to_key=_TO)])
    out = _move(_inp())
    copies, removals = e.links
    assert [(r["from_key"], r["to_key"]) for r in copies] == [(_TO, _UP)]
    assert [c.to_key for c in out.edges_carried] == [_UP]
    assert sorted(r["to_key"] for r in removals) == sorted([_UP, _TO])


def test_only_the_same_authors_removal_at_the_new_key_moves_the_copy_past_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _Harness(monkeypatch, source=_source())
    removed_at = _NOW - timedelta(hours=1)
    disk = "assumption/disk"
    e = _Edges(
        monkeypatch,
        h,
        out=[_edge(), _edge(to_key=disk)],
        at_new=[
            # another author removed their row of the first edge: no bump
            _edge(
                from_key=_TO, author="agent:ops", created_at=removed_at, tombstoned_at=removed_at
            ),
            # the same author removed theirs of the second: written after the removal
            _edge(from_key=_TO, to_key=disk, created_at=removed_at, tombstoned_at=removed_at),
        ],
    )
    out = _move(_inp())
    assert [(r["to_key"], r["created_at"]) for r in e.links[0]] == [
        (_UP, _WRITTEN),
        (disk, removed_at + timedelta(seconds=1)),
    ]
    assert [c.to_key for c in out.edges_refreshed] == [disk]
    assert [c.already_present for c in out.edges_carried] == [False, False]


def test_edges_into_the_old_key_mark_the_destination_and_write_no_edge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.domain.upstream import Edge

    h = _Harness(monkeypatch, source=_source())
    into = Edge("decisions/failover", _FROM, "depends_on", _NOW.replace(tzinfo=mv.UTC))
    e = _Edges(monkeypatch, h, into=[into])
    out = _move(_inp())
    assert _marker(h).endswith(f'\nmoved:{{"id":"{_SRC_ID}","key":"{_FROM}"}}')
    assert e.links == [] and out.edges_carried == []


def test_a_marked_row_moved_again_keeps_the_chain_without_edges_at_its_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = '{"id":"44444444-4444-4444-4444-444444444444","key":"alert_old"}'
    h = _Harness(monkeypatch, source=_source(source_trace=f"observed://x\nmoved:{first}"))
    e = _Edges(monkeypatch, h)
    _move(_inp())
    assert _marker(h) == f'observed://x\nmoved:{{"id":"{_SRC_ID}","key":"{_FROM}"}}'
    assert h.set_inputs[0].source_trace == "observed://x" and e.links == []


def test_a_row_a_marked_move_wrote_keeps_the_chain_after_a_later_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A verify or a pin since the first move dropped the marker from the head: the
    source's history still names the row it came from, so the move marks again. A
    marker on another row's history at the key does not count."""
    first = ("44444444-4444-4444-4444-444444444444", "alert_old")
    h = _Harness(monkeypatch, source=_source())
    moved = _version(_FROM, "sre", memory_id=_SRC_ID, moved_from=first)
    _Edges(monkeypatch, h, versions=[moved, _version(_FROM, "sre", memory_id=_SRC_ID)])
    _move(_inp())
    assert _marker(h).endswith(f'\nmoved:{{"id":"{_SRC_ID}","key":"{_FROM}"}}')

    h = _Harness(monkeypatch, source=_source())
    _Edges(monkeypatch, h, versions=[_version(_FROM, "bob", moved_from=first)])
    _move(_inp())
    assert _marker(h) == ""


def test_a_write_merged_into_a_row_the_store_held_carries_no_edge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing is written at the new key: no copy lands there, and the answer carries
    no edge and says the old key keeps its edges."""
    h = _Harness(monkeypatch, source=_source())
    third = _source(memory_id=_THIRD_ID, memory_key="replica_lag_runbook", value=_NEW_VALUE)
    _merging_into(monkeypatch, h, third)
    e = _Edges(monkeypatch, h, out=[_edge()])
    out = _move(_inp(value=_NEW_VALUE))
    assert _redirect_row(h.ch)["duplicate_of"] == _THIRD_ID
    assert e.links == [] and out.edges_carried == [] and out.old_edges_kept is True


def test_a_row_without_counted_edges_moves_without_the_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.domain.upstream import Edge

    h = _Harness(monkeypatch, source=_source())
    # a run's reflection rests on the row without raising notes, and a removed edge is none
    at = _NOW.replace(tzinfo=mv.UTC)
    into = [
        Edge("reflection:run-9", _FROM, "depends_on", at, run_id="run-9"),
        Edge("decisions/failover", _FROM, "depends_on", at, tombstoned=True),
    ]
    e = _Edges(monkeypatch, h, out=[_edge(tombstoned_at=_NOW)], into=into)
    _move(_inp())
    assert _marker(h) == "" and e.links == []


def test_moving_a_set_aside_decision_stamps_the_set_aside_trace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A set-aside decision's destination carries memory.set_aside's prefix, which marks a
    version where a decision's set-aside state changes, before the move marker. A
    decision not set aside and a set-aside hypothesis, whose state every version shows,
    move without it."""
    from server.memory.app import kind_records

    async def _open() -> bool:
        return True

    monkeypatch.setattr(kind_records, "kinds_open", _open)
    aside = ["set-aside:constraint", "set-aside-on:2026-12-15"]
    stored = "memory.set_aside:observed://alertmanager"
    decision = _source(memory_type="decision", tags=["decision", *aside], source_trace=stored)
    h = _Harness(monkeypatch, source=decision)
    _Edges(monkeypatch, h)
    _move(_inp())
    assert h.set_inputs[0].source_trace == "observed://alertmanager"
    assert _marker(h) == stored

    h = _Harness(monkeypatch, source=decision)
    _Edges(monkeypatch, h, out=[_edge()])
    _move(_inp())
    assert _marker(h) == f'{stored}\nmoved:{{"id":"{_SRC_ID}","key":"{_FROM}"}}'

    for source in (
        _source(memory_type="decision", tags=["decision"]),
        _source(memory_type="hypothesis", tags=aside, source_trace=stored),
    ):
        h = _Harness(monkeypatch, source=source)
        _Edges(monkeypatch, h)
        _move(_inp())
        assert _marker(h) == "" and h.set_inputs[0].source_trace == "observed://alertmanager"


# -------------------------------------------------------------- the registry


def test_the_op_is_writer_audited_not_idempotent_and_listed_under_all_only() -> None:
    op = {o.name: o for o in ALL_OPERATIONS}["memory.move"]
    assert op.required_role is Role.WRITER
    assert op.audit is True and op.idempotent is False
    assert op.maturity == "stable"
    assert op.input_model.__name__ == "MemoryMoveInput"
    assert op.output_model.__name__ == "MemoryMoveOutput"
    assert "memory.move" not in _MCP_CORE_OPS
    assert "memory.move" not in _MCP_CODING_OPS
    assert "memory.move" not in _MCP_ATOMIC_OPS
    assert op_toolsets("memory.move") == ["all"]


@pytest.mark.parametrize("cascade_fails", [False, True])
async def test_internal_move_retirement_announces_its_landed_tombstone(monkeypatch, cascade_fails):
    from unittest.mock import AsyncMock

    source = _source()
    write = AsyncMock()
    retire = AsyncMock(side_effect=RuntimeError("cascade unavailable") if cascade_fails else None)
    announce = AsyncMock(return_value=False)
    monkeypatch.setattr(mem_handlers, "_write_tombstone_row", write)
    monkeypatch.setattr(mem_handlers, "_retire_derived", retire)
    monkeypatch.setattr(mv.webhooks, "announce", announce)
    if cascade_fails:
        with pytest.raises(RuntimeError, match="cascade unavailable"):
            await mv._tombstone_source(source, _DEST_ID)
    else:
        await mv._tombstone_source(source, _DEST_ID)
    assert write.await_args.kwargs["exact"] is True
    # The tombstone names the destination, as the redirect does.
    assert write.await_args.kwargs["moved_to"] == _DEST_ID
    assert not write.await_args.kwargs.get("refuse_value", False)
    assert announce.await_args.args[0][0][0] == "memory.tombstoned"


def test_a_move_preserves_a_source_written_while_the_destination_was_created(monkeypatch):
    from server.memory.store.pg_memory import AdmissionContendedError
    from server.memory.store.rows import build_memory_version_row, identity_key

    source = _source()
    h = _Harness(monkeypatch, source=source)
    newer = source.model_copy(update={"value": "a newer fact", "version": source.version + 100})

    async def set_destination(inp):
        h.ch.memory_heads[identity_key(newer)] = build_memory_version_row(newer)
        return h.set_out

    monkeypatch.setattr(write_mod, "handle_memory_set", set_destination)
    with pytest.raises(AdmissionContendedError):
        _move(_inp())
    assert h.ch.rows_for("loom.memory") == []
