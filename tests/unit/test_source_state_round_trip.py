"""Every write of a source's sync state either carries the detail it read, so a key it
does not know (a stored qualification report, a key a later build adds) survives it, or
starts a new detail on purpose. A new `write_state` call fails the census until it is
classified here, and the writers a stored report passes through keep it."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.knowledge.app import conformance, source_sync
from server.knowledge.domain import source_worker_held as holds
from server.knowledge.domain import source_worker_schedule as schedule
from server.knowledge.domain.document_gate import HeldDocument
from server.knowledge.domain.sources import KnowledgeSource
from tests.unit.test_source_worker_ops import _claim, _commit, _done, _sync_now, _World
from tests.unit.test_source_worker_ops import world as world  # the fixture

SERVER = Path(__file__).resolve().parents[2] / "server"
# The names the sources store is imported under.
_STORE_NAMES = frozenset({"store", "source_store"})

# (module, enclosing function, place among its calls) -> why the call keeps the detail it
# read: every key it does not change is written back.
CARRIES: dict[tuple[str, str, int], str] = {
    ("knowledge/app/source_worker_turns.py", "_commit", 0): "the worker commit, through "
    "`schedule.ended` and `holds.observed`, which copy the detail",
    ("knowledge/app/source_worker_turns.py", "_record", 0): "a held put's record, through "
    "`holds.hold` and `holds.admit`, which copy the detail",
    ("knowledge/app/sources.py", "request_full_turn", 0): "a full-sync request, set on the "
    "detail read under the lease",
    ("knowledge/app/sources.py", "_update_state", 0): "merges its changes into the detail read",
    ("knowledge/app/sources.py", "edit_sync_detail", 0): "edits the detail read under the "
    "lease and writes it back whole",
    ("knowledge/app/source_sync.py", "_write_state", 0): "a native turn, recorded on the "
    "detail read under the lease",
    ("knowledge/app/source_sync.py", "_write_mirrored_state", 0): "a mirrored native "
    "source's mirror row, recorded on the row read",
    ("knowledge/app/source_sync.py", "_write_mined", 0): "the extraction state, set on the "
    "detail read under the lease",
}
# The calls that start a new detail, and why that is right.
RESETS: dict[tuple[str, str, int], str] = {
    ("knowledge/app/sources.py", "_add_shared", 0): "a new registration is a new spec",
    ("knowledge/app/assigned_sources.py", "handle_knowledge_source_worker_assign", 0): "a new "
    "assignment is a new spec",
    ("knowledge/app/mcp_worker_setup_register.py", "_write", 0): "a new registration",
    ("knowledge/app/connected_sources.py", "_add", 0): "a new registration",
    ("knowledge/app/crawl_sources.py", "_commit", 0): "a new registration",
    ("knowledge/app/sources.py", "retire_owner_inactive", 0): "a retired source keeps only "
    "why it was retired",
    ("knowledge/app/source_sync.py", "_write_mirrored_state", 1): "a mirrored native "
    "source's namespace row keeps only its request, status, times and a disabled upstream's "
    "record; it holds no report",
}


def _calls() -> Iterator[tuple[str, str, int]]:
    """Each call of the sources store's `write_state` under `server/`, by its module, its
    enclosing function and its place among that function's calls."""
    for path in sorted(SERVER.rglob("*.py")):
        text = path.read_text()
        if ".write_state(" not in text:
            continue
        tree = ast.parse(text)
        for function in ast.walk(tree):
            if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            found = [
                node
                for node in ast.walk(function)
                if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "write_state"
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id in _STORE_NAMES
            ]
            nested = {
                id(node)
                for inner in ast.walk(function)
                if inner is not function
                and isinstance(inner, ast.FunctionDef | ast.AsyncFunctionDef)
                for node in ast.walk(inner)
            }
            own = sorted((n for n in found if id(n) not in nested), key=lambda n: n.lineno)
            for place, _ in enumerate(own):
                yield path.relative_to(SERVER).as_posix(), function.name, place


def test_every_state_write_is_classified() -> None:
    found = set(_calls())
    assert found, "no write_state call found: did the store move?"
    assert not set(CARRIES) & set(RESETS)
    unclassified = found - set(CARRIES) - set(RESETS)
    assert not unclassified, f"classify each in CARRIES or RESETS: {sorted(unclassified)}"
    stale = (set(CARRIES) | set(RESETS)) - found
    assert not stale, f"no longer a write_state call: {sorted(stale)}"


_REPORT = {"spec_digest": "ab" * 32, "stage": "live", "results": []}
_KEPT = {conformance.REPORT_KEY: _REPORT, "a_later_key": {"n": 1}}


def _keeps(after: dict[str, Any] | None) -> None:
    assert after is not None
    assert {key: after.get(key) for key in _KEPT} == _KEPT


def test_the_pure_steps_of_the_carrying_writers_keep_unknown_keys() -> None:
    now = datetime(2026, 3, 10, 12, tzinfo=UTC)
    _keeps(
        schedule.ended(
            dict(_KEPT),
            version=1,
            listing="complete",
            error="",
            interval=600,
            full_interval=86_400,
            claimed_at=now,
            now=now,
        )
    )
    _keeps(holds.observed(dict(_KEPT), ["source-doc:s-1:page-1"]))
    entry = HeldDocument(
        source_uri="source-doc:s-1:page-1",
        suite="checks",
        revision=1,
        state="failed",
        passed=0,
        failed=1,
        unavailable=0,
        content_sha256="0" * 64,
    )
    held = holds.hold(dict(_KEPT), entry, full=False)
    _keeps(held)
    assert held is not None
    _keeps(holds.admit(held, "source-doc:s-1:page-1"))
    native = dict(_KEPT)
    source_sync._record_turn(native, source_sync.TurnResult(), now.isoformat())
    _keeps(native)


def _seed(world: _World) -> None:
    state = world.states.setdefault("notes", {"state_value": ""})
    state["detail"] = json.dumps({**json.loads(state.get("detail") or "{}"), **_KEPT})


def test_a_worker_turn_and_a_sync_request_keep_unknown_keys(world: _World) -> None:
    world.assign()
    claim = _claim().claim
    _seed(world)
    _commit(claim)
    _keeps(world.detail())
    _sync_now()
    _keeps(world.detail())
    _sync_now(full=True)
    _keeps(world.detail())
    _done(claim, 2)
    _keeps(world.detail())


_NATIVE = KnowledgeSource(
    org="acme", namespace="docs", name="drive", kind="gdrive", source_id="s-1"
)
_MIRROR = "acl-" + "a" * 24


@pytest.fixture
def rows(monkeypatch: pytest.MonkeyPatch) -> dict[tuple[str, str], dict[str, str]]:
    """The sources store of a native turn, as its unit tests patch it: each state row by
    namespace and key, read back as written, under a lease that is always free."""
    stored: dict[tuple[str, str], dict[str, str]] = {}

    async def read_states(
        org: str, namespace: str, sources: dict[str, str], **_: Any
    ) -> dict[str, dict[str, str]]:
        return {key: dict(stored[namespace, key]) for key in sources if (namespace, key) in stored}

    async def write_state(
        org: str, namespace: str, key: str, *, state_value: str, detail: Any, **_: Any
    ) -> None:
        stored[namespace, key] = {"state_value": state_value, "detail": json.dumps(detail)}

    @contextlib.asynccontextmanager
    async def lease(org: str, namespace: str, **_: Any) -> AsyncIterator[None]:
        yield

    async def current(src: KnowledgeSource) -> KnowledgeSource:
        return src

    monkeypatch.setattr(source_sync.store, "read_states", read_states)
    monkeypatch.setattr(source_sync.store, "write_state", write_state)
    monkeypatch.setattr(source_sync.source_ops, "sources_lease", lease)
    monkeypatch.setattr(source_sync.source_ops, "current_native_source", current)
    return stored


def _kept(rows: dict[tuple[str, str], dict[str, str]], namespace: str, key: str) -> None:
    rows[namespace, key] = {"state_value": "", "detail": json.dumps(_KEPT)}


def _detail_of(rows: dict[tuple[str, str], dict[str, str]], namespace: str, key: str) -> Any:
    return json.loads(rows[namespace, key]["detail"])


def test_a_native_turn_and_its_extraction_keep_unknown_keys(
    rows: dict[tuple[str, str], dict[str, str]],
) -> None:
    """Fails when a native turn's state write (`_write_state`) or its extraction leg's
    (`_write_mined`) drops a key it does not know."""
    _kept(rows, "docs", "drive")
    asyncio.run(source_sync._write_state(_NATIVE, {}, source_sync.TurnResult()))
    _keeps(_detail_of(rows, "docs", "drive"))
    asyncio.run(source_sync._write_mined(_NATIVE, None, [], pending=2))
    after = _detail_of(rows, "docs", "drive")
    _keeps(after)
    assert after["pending_extract"] == 2


def test_a_mirrored_turn_keeps_unknown_keys_in_its_mirror_row(
    rows: dict[tuple[str, str], dict[str, str]],
) -> None:
    """Fails when a mirrored native turn's write of its mirror row (`_write_mirrored_state`,
    its first call) drops a key it does not know."""
    _kept(rows, _MIRROR, "s-1")
    turn = source_sync.TurnResult()
    turn.mirror = _MIRROR
    mirror_row = rows[_MIRROR, "s-1"]
    asyncio.run(source_sync._write_mirrored_state(_NATIVE, {}, turn, {}, mirror_row))
    _keeps(_detail_of(rows, _MIRROR, "s-1"))
