"""The freshness of an entry another Loom instance indexes: two state reads per code call,
fan-outs and groups included, each answer built from the read after its last index read,
and nothing about such an entry kept per process (server/code/app/shipments.py)."""

from __future__ import annotations

import json
from typing import Any

import pytest

from server.code.app import shipments
from server.code.app.shipments import ShipmentWatch
from server.core import request_work
from server.core.errors import OverloadedError, ValidationError
from tests.unit.ch_fake import RecordingCH
from tests.unit.code_paths_kit import COMMIT, NOW_NS, NS, ORG, entry, serve_state, state_reads

HEAD, NEXT = COMMIT, "e" * 40
APPLIED = {"git_head": HEAD, "index_shipment": "s1"}
HALF = {**APPLIED, "index_shipment_unfinished": "s2"}
# a published counts row: half of the chunks embedded
COUNTS = json.dumps({"code_chunks": 10, "code_chunks_embedded": 5, "code_chunks_embeddable": 10})


def _shipped(monkeypatch: pytest.MonkeyPatch, *namespaces: str, local: tuple[str, ...] = ()):
    from server.code.domain.index import repos as index_repos
    from server.settings import settings

    entries = [entry(namespace=ns, repo=f"acme/{ns}") for ns in namespaces]
    entries += [entry(namespace=ns, repo=f"acme/{ns}", indexer="local") for ns in local]
    monkeypatch.setattr(index_repos, "configured_repos", lambda: entries)
    monkeypatch.setattr(settings, "code_org", ORG)


def _store(monkeypatch: pytest.MonkeyPatch, states: dict[str, dict[str, Any]]) -> RecordingCH:
    ch = serve_state(RecordingCH(strict=False), states)
    ch.install(monkeypatch)
    return ch


def _call() -> None:
    """A new code call, as the transport begins one: a fresh work bag."""
    request_work.begin()


def _repo() -> Any:
    from server.code.store.index import CodeRepo

    return CodeRepo()


# The marks


def test_moved_by_a_shipment_named_at_either_read() -> None:
    before = ShipmentWatch(head=HEAD, applied="s1")
    assert not before.moved(ShipmentWatch(head=HEAD, applied="s1"))
    assert before.moved(ShipmentWatch(unfinished=True, head=HEAD, applied="s1"))
    assert ShipmentWatch(unfinished=True, head=HEAD).moved(before)


def test_moved_by_a_shipment_applied_whole_in_between() -> None:
    before = ShipmentWatch(head=HEAD, applied="s1")
    # a complete snapshot of the head's own commit leaves the head where it was
    assert before.moved(ShipmentWatch(head=HEAD, applied="s2"))
    assert before.moved(ShipmentWatch(head=NEXT, applied="s2"))


def test_marks_of_unread_state() -> None:
    assert shipments.marks_of(None).unread
    marks = shipments.marks_of({"git_head": {"value": HEAD}, "index_shipment": {"value": "s1"}})
    assert (marks.head, marks.applied, marks.unfinished, marks.unread) == (HEAD, "s1", False, False)


# The round


@pytest.mark.asyncio
async def test_round_reads_external_namespaces_only(monkeypatch: pytest.MonkeyPatch) -> None:
    _shipped(monkeypatch, NS, local=("code-local",))
    ch = _store(monkeypatch, {NS: APPLIED})
    _call()
    assert await shipments.begin(_repo(), ORG, ["code-local"]) is None
    assert state_reads(ch) == []
    rnd = await shipments.begin(_repo(), ORG, [NS, "code-local"])
    assert rnd is not None and rnd.covers(NS) and not rnd.covers("code-local")
    assert [s.params["nss"] for s in state_reads(ch)] == [[NS]]


@pytest.mark.asyncio
async def test_a_round_ends_with_its_request(monkeypatch: pytest.MonkeyPatch) -> None:
    _shipped(monkeypatch, NS)
    ch = _store(monkeypatch, {NS: APPLIED})
    _call()
    first = await shipments.begin(_repo(), ORG, [NS])
    assert await shipments.begin(_repo(), ORG, [NS]) is first  # the same call: no read
    assert len(state_reads(ch)) == 1
    _call()  # a later request in the same task, as a worker pass makes
    assert shipments.current(ORG) is None
    assert await shipments.begin(_repo(), ORG, [NS]) is not first
    assert len(state_reads(ch)) == 2


@pytest.mark.asyncio
async def test_a_failed_read_before_leaves_no_block(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.app.common import index_as_of
    from server.observability import degradations

    _shipped(monkeypatch, NS)

    class Down:
        async def state_with_clock(self, org: str, namespaces: list[str]) -> Any:
            raise ConnectionError("down")

    _call()
    with degradations.scoped() as noted:
        rnd = await shipments.begin(Down(), ORG, [NS])
        assert rnd is not None and rnd.watch(NS).unread
        assert await index_as_of(Down(), ORG, NS, since=rnd.watch(NS)) == {}  # type: ignore[arg-type]
    assert any("as_of_unread" in n for n in noted)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("age_s", "window_s", "recent"),
    [(5, 20.0, True), (25, 20.0, False), (5, 0.0, False)],
)
async def test_recent_by_clickhouse_clock(
    monkeypatch: pytest.MonkeyPatch,
    settings_override: Any,
    age_s: int,
    window_s: float,
    recent: bool,
) -> None:
    settings_override(ch_read_your_writes_window_s=window_s)
    _shipped(monkeypatch, NS)
    applied_at = NOW_NS - age_s * 10**9
    _store(monkeypatch, {NS: {"git_head": HEAD, "index_shipment": ("s1", "", applied_at)}})
    _call()
    rnd = await shipments.begin(_repo(), ORG, [NS])
    assert rnd is not None and rnd.recent(NS) is recent


@pytest.mark.asyncio
async def test_window_turns_on_sequential_reads_until_after(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any
) -> None:
    from server.code.app.common import as_of_watch, index_as_of
    from server.core.ch import sequential_reads_var

    settings_override(ch_read_your_writes_window_s=20.0)
    _shipped(monkeypatch, NS)
    _store(monkeypatch, {NS: {"git_head": HEAD, "index_shipment": ("s1", "", NOW_NS - 10**9)}})
    _call()
    sequential_reads_var.set(False)
    across = await as_of_watch(index_as_of, _repo(), ORG, NS)
    assert sequential_reads_var.get() is True
    await across.after()
    assert sequential_reads_var.get() is False


# The block


@pytest.mark.asyncio
async def test_unfinished_before_any_head_is_the_p2_block(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.app.common import index_as_of

    _shipped(monkeypatch, NS)
    _store(monkeypatch, {NS: {"index_shipment_unfinished": "s1"}})
    _call()
    block = await index_as_of(_repo(), ORG, NS)
    assert {k: block[k] for k in ("commit", "stale", "stale_reason", "status", "lag_commits")} == {
        "commit": "",
        "stale": True,
        "stale_reason": "shipment_unfinished",
        "status": "stale",
        "lag_commits": -1,
    }


@pytest.mark.asyncio
async def test_unfinished_keeps_the_published_head(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.app.common import index_as_of

    _shipped(monkeypatch, NS)
    _store(monkeypatch, {NS: HALF})
    _call()
    block = await index_as_of(_repo(), ORG, NS)
    assert (block["commit"], block["stale_reason"], block["lag_commits"]) == (
        HEAD,
        "shipment_unfinished",
        -1,
    )


@pytest.mark.asyncio
async def test_a_shipment_applied_during_the_reads_makes_the_block_stale(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.app.common import as_of_watch, index_as_of

    _shipped(monkeypatch, NS)
    states = {NS: dict(APPLIED)}
    ch = _store(monkeypatch, states)
    _call()
    across = await as_of_watch(index_as_of, _repo(), ORG, NS)
    states[NS] = {"git_head": NEXT, "index_shipment": "s2"}  # applied whole meanwhile
    block = await across.after()
    assert (block["commit"], block["stale"], block["stale_reason"]) == (
        NEXT,
        True,
        "shipment_unfinished",
    )
    assert across.applied == "s1" and across.applied_after == "s2"
    assert len(state_reads(ch)) == 2
    assert await across.after() == block and len(state_reads(ch)) == 2  # made once


@pytest.mark.asyncio
async def test_a_settled_block_is_built_from_the_read_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.app.common import as_of_watch, index_as_of

    _shipped(monkeypatch, NS)
    _store(monkeypatch, {NS: APPLIED})
    _call()
    across = await as_of_watch(index_as_of, _repo(), ORG, NS)
    block = await across.after()
    assert (block["commit"], block["stale"], block.get("stale_reason")) == (HEAD, False, None)


@pytest.mark.asyncio
async def test_external_blocks_are_never_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.app import common

    _shipped(monkeypatch, NS, local=("code-local",))
    ch = _store(monkeypatch, {NS: APPLIED, "code-local": {"git_head": HEAD}})
    for _ in range(2):
        _call()
        assert (await common.index_as_of(_repo(), ORG, NS))["commit"] == HEAD
        assert (await common.index_as_of(_repo(), ORG, "code-local"))["commit"] == HEAD
    reads = [s.params.get("ns") for s in state_reads(ch)]
    assert reads.count(NS) == 2  # outside a round: one sequential read per call
    assert reads.count("code-local") == 1  # the 30 s cache, as on main
    assert common._AS_OF_CACHE.get((ORG, NS)) is None
    common._AS_OF_CACHE.pop((ORG, "code-local"))


# The coverage note


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("published", "note"),
    [(COUNTS, "lexical only until embeddings finish (50% embedded)"), (None, "")],
)
async def test_coverage_note_from_the_read_after(
    monkeypatch: pytest.MonkeyPatch, published: str | None, note: str
) -> None:
    from server.code.app.common import as_of_watch, embedding_coverage_note, index_as_of

    _shipped(monkeypatch, NS)
    state = dict(APPLIED) | ({"table_counts": published} if published else {})
    ch = _store(monkeypatch, {NS: state})
    _call()
    across = await as_of_watch(index_as_of, _repo(), ORG, NS)
    assert await embedding_coverage_note(_repo(), ORG, NS) == ""  # nothing read after yet
    await across.after()
    assert await embedding_coverage_note(_repo(), ORG, NS) == note
    assert len(state_reads(ch)) == 2
    assert not ch.statements("code_chunks")  # no count is scanned here


# Two statements per call


@pytest.mark.asyncio
async def test_fan_out_makes_two_state_reads_cold_and_warm(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.api.models_search import CodeSearchInput
    from server.code.app.search.handler import handle_code_search

    namespaces = [f"code-x{i}" for i in range(8)]
    _shipped(monkeypatch, *namespaces)
    states = {ns: {**APPLIED, "table_counts": COUNTS} for ns in namespaces}
    for _ in ("cold", "warm"):
        ch = _store(monkeypatch, states)
        _call()
        out = await handle_code_search(
            CodeSearchInput(org=ORG, namespaces=namespaces, query="retry")
        )
        reads = state_reads(ch)
        assert [sorted(s.params["nss"]) for s in reads] == [sorted(namespaces)] * 2
        assert "now_ns" in reads[0].sql and "now_ns" in reads[1].sql
        assert out.as_of  # each member's block, from the read after


@pytest.mark.asyncio
async def test_group_makes_two_state_reads_cold_and_warm(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.api.models_search import CodeSearchInput
    from server.code.app import groups
    from server.code.app.search.handler import handle_code_search

    members = [f"code-g{i}" for i in range(16)]
    _shipped(monkeypatch, *members)

    async def scope_of(_inp: Any, *, op: str) -> tuple[str, list[str]]:
        return ORG, members

    monkeypatch.setattr(groups, "scope_of", scope_of)
    states = {ns: {**APPLIED, "table_counts": COUNTS} for ns in members}
    for _ in ("cold", "warm"):
        ch = _store(monkeypatch, states)
        _call()
        await handle_code_search(CodeSearchInput(org=ORG, repo_group="g", query="retry"))
        assert [sorted(s.params["nss"]) for s in state_reads(ch)] == [sorted(members)] * 2


@pytest.mark.asyncio
async def test_single_namespace_search_makes_two_state_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.api.models_search import CodeSearchInput
    from server.code.app.search.handler import handle_code_search

    _shipped(monkeypatch, NS)
    for _ in ("cold", "warm"):
        ch = _store(monkeypatch, {NS: {**APPLIED, "table_counts": COUNTS}})
        _call()
        out = await handle_code_search(CodeSearchInput(org=ORG, namespace=NS, query="retry"))
        assert len(state_reads(ch)) == 2
        assert out.as_of["commit"] == HEAD
        assert out.note == "lexical only until embeddings finish (50% embedded)"


@pytest.mark.asyncio
async def test_local_entries_read_no_marks(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.api.models_search import CodeSearchInput
    from server.code.app.search.handler import handle_code_search

    namespaces = [f"code-l{i}" for i in range(3)]
    _shipped(monkeypatch, local=tuple(namespaces))
    ch = _store(monkeypatch, {ns: {"git_head": HEAD} for ns in namespaces})
    _call()
    await handle_code_search(CodeSearchInput(org=ORG, namespaces=namespaces, query="retry"))
    assert not ch.statements("now_ns")  # no statement added for an entry indexed here


@pytest.mark.asyncio
async def test_symbol_reads_the_state_once(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.api.models_symbol import CodeSymbolInput
    from server.code.app.symbol import handle_code_symbol
    from server.code.store.index import CodeRepo

    _shipped(monkeypatch, NS)
    row = {
        "symbol_id": "f1",
        "qualified_name": "pkg.Retry",
        "name": "Retry",
        "signature": "class Retry",
        "path": "src/retry.py",
        "start_line": 10,
        "end_line": 20,
        "tier": "treesitter",
        "kind": "class",
    }

    async def by_name(self: Any, *_a: Any, **_k: Any) -> list[dict[str, Any]]:
        return [dict(row)]

    monkeypatch.setattr(CodeRepo, "symbols_by_name", by_name)
    for _ in ("cold", "warm"):
        ch = _store(monkeypatch, {NS: APPLIED})
        _call()
        await handle_code_symbol(CodeSymbolInput(org=ORG, namespace=NS, name="Retry"))
        # its stamp readers and its head take the read before: it makes no block
        assert [s.params["nss"] for s in state_reads(ch)] == [[NS]]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("later", "verdict"),
    [
        ({**APPLIED, "extractor_stamp_guard": "old"}, None),  # converged at its own stamp
        ({**APPLIED}, "unknown"),  # no guard stamp recorded
        ({**APPLIED, "extractor_stamp_guard": "old", "index_shipment": "s2"}, "unknown"),
    ],
)
async def test_path_guards_judge_recorded_stamps_from_the_read_after(
    monkeypatch: pytest.MonkeyPatch, later: dict[str, Any], verdict: str | None
) -> None:
    from server.code.app import path_guards

    _shipped(monkeypatch, NS)
    states = {NS: {**APPLIED, "extractor_stamp_guard": "old"}}
    ch = _store(monkeypatch, states)
    repo = _repo()

    async def has_guards(*_a: Any) -> bool:
        return True

    monkeypatch.setattr(repo, "has_call_guards", has_guards)
    _call()
    await shipments.begin(repo, ORG, [NS])
    states[NS] = later
    out = await path_guards._unindexed_verdict(repo, ORG, NS, [], [], 0)
    assert (out.verdict if out is not None else None) == verdict
    assert len(state_reads(ch)) == 2
    assert path_guards._GUARD_STAGE_CACHE.get((ORG, NS)) is None


# Stamp readers


def test_shipped_stage_converged_needs_a_stamp_and_no_heal() -> None:
    from server.code.domain.index.state import heal_recorded, shipped_stage_converged

    stamped = {"extractor_stamp_symbol": {"value": "any"}}
    assert shipped_stage_converged(stamped, "symbol")
    assert not shipped_stage_converged({}, "symbol")
    healing = {**stamped, "extractor_stamp": {"value": "x", "detail": '{"target": "y"}'}}
    assert heal_recorded(healing) and not shipped_stage_converged(healing, "symbol")
    assert not heal_recorded({"extractor_stamp": {"value": "x", "detail": "not json"}})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("external", "chunks_at", "outgrown"),
    [(True, "older", True), (False, "older", False), (True, "", False)],
)
async def test_calibration_retry_reads_recorded_stamps(
    external: bool, chunks_at: str, outgrown: bool
) -> None:
    from server.code.workers.calibration import _fixture_row_outgrown

    class Repo:
        async def get_states(self, org: str, ns: str, keys: list[str]) -> dict[str, str]:
            return {"calibration_source": "fixture", "extractor_stamp_chunk": chunks_at}

    assert await _fixture_row_outgrown(Repo(), ORG, NS, external=external) is outgrown


# One head


@pytest.mark.asyncio
async def test_at_stable_head_refuses_while_unfinished(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.app.stable_head import at_stable_head

    _shipped(monkeypatch, NS)
    _store(monkeypatch, {NS: HALF})
    _call()

    async def build(_head: str) -> str:
        raise AssertionError("nothing is built over a half-applied shipment")

    with pytest.raises(OverloadedError) as err:
        await at_stable_head(_repo(), ORG, NS, build, what="drawing")
    assert err.value.extra["reason"] == "shipment_unfinished"


@pytest.mark.asyncio
@pytest.mark.parametrize("moved_to", [NEXT, HEAD])  # HEAD: a snapshot of the head's own commit
async def test_at_stable_head_builds_again_after_a_move(
    monkeypatch: pytest.MonkeyPatch, moved_to: str
) -> None:
    from server.code.app.stable_head import at_stable_head

    _shipped(monkeypatch, NS)
    states = {NS: dict(APPLIED)}
    ch = _store(monkeypatch, states)
    _call()
    heads: list[str] = []

    async def build(head: str) -> str:
        heads.append(head)
        if len(heads) == 1:
            states[NS] = {"git_head": moved_to, "index_shipment": "s2"}
        return head

    value, head, _kept = await at_stable_head(_repo(), ORG, NS, build, what="drawing")
    assert heads == [HEAD, moved_to] and (value, head) == (moved_to, moved_to)
    assert len(state_reads(ch)) == 3  # before, then one after each attempt


@pytest.mark.asyncio
async def test_at_commit_confirm_refuses_a_move(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.app import at_commit

    _shipped(monkeypatch, NS)
    states = {NS: dict(APPLIED)}
    _store(monkeypatch, states)
    _call()
    at = await at_commit.resolve(_repo(), ORG, NS, HEAD, op="code.symbol")
    assert at is not None and at.shipped == (ORG, NS)
    await at_commit.confirm(at, op="code.symbol")  # nothing applied: served
    states[NS] = {"git_head": HEAD, "index_shipment": "s2"}
    with pytest.raises(ValidationError, match="applied while this answer"):
        await at_commit.confirm(at, op="code.symbol")


@pytest.mark.asyncio
async def test_index_status_while_unfinished(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.api.models_status import CodeIndexStatusInput
    from server.code.app.index.commit_coverage import SHIPMENT_UNFINISHED
    from server.code.app.index_status import handle_code_index_status

    _shipped(monkeypatch, NS)
    _store(monkeypatch, {NS: HALF})
    _call()
    st = await handle_code_index_status(CodeIndexStatusInput(org=ORG, namespace=NS, commit=HEAD))
    assert st.fast_tier_lag == -1
    assert not st.commit_coverage.ready
    assert st.commit_coverage.waiting_on == [SHIPMENT_UNFINISHED]
