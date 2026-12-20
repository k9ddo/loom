"""Source rotation and live privacy policy remain valid across awaited work."""

import time
import uuid
from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.knowledge.workers import query_history as worker
from server.workers import pass_context

# The four keys a group carries beside its text: what the source's log recorded.
_LISTS = {
    "read_tables": ["d.t"],
    "tables_capped": 0,
    "read_columns": ["d.t.x"],
    "columns_capped": 0,
}


@pytest.fixture
def source(monkeypatch: pytest.MonkeyPatch) -> Any:
    row = {
        "org": "o",
        "namespace": "n",
        "name": "🙂" * 100,
        "source_id": str(uuid.uuid4()),
        "tombstoned_at": None,
    }
    monkeypatch.setattr(worker.settings, "knowledge_query_history_enabled", True)
    monkeypatch.setattr(worker.settings, "knowledge_query_history_min_users", 3)
    monkeypatch.setattr(worker, "require_draft_fleet", AsyncMock())
    monkeypatch.setattr(worker, "namespace_over_cap", AsyncMock(return_value=False))
    monkeypatch.setattr(worker, "erasure_since", AsyncMock(return_value=False))
    monkeypatch.setattr(worker.repo, "find", AsyncMock(return_value=row))
    monkeypatch.setattr(worker, "already_claimed", AsyncMock(return_value=False))
    monkeypatch.setattr(worker, "emit_worker_cost_event_for", lambda **kw: None)
    pass_context.begin("query_history")
    yield row
    pass_context.clear()


@pytest.mark.asyncio
async def test_unicode_source_name_cannot_truncate_rotation(
    source: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker.repo, "active_after", AsyncMock(return_value=[source]))
    monkeypatch.setattr(worker, "_source", AsyncMock(return_value=0))
    monkeypatch.setattr(worker, "record_pass", lambda name: nullcontext(SimpleNamespace()))
    await worker.run_pass()
    saved = pass_context.current().cursor
    assert saved == source["source_id"]
    pass_context.begin("query_history", resume_cursor=saved)
    assert worker._cursor() == source["source_id"]
    await worker.run_pass()
    assert worker.repo.active_after.await_args.args[0] == source["source_id"]


@pytest.mark.asyncio
async def test_exhausted_rotation_persists_a_nonempty_start_cursor(
    source: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pass_context.begin("query_history", resume_cursor=source["source_id"])
    monkeypatch.setattr(worker.repo, "active_after", AsyncMock(return_value=[]))
    monkeypatch.setattr(worker, "record_pass", lambda name: nullcontext(SimpleNamespace()))
    await worker.run_pass()
    saved = pass_context.current().cursor
    assert saved == str(uuid.UUID(int=0))
    pass_context.begin("query_history", resume_cursor=saved)
    assert worker._cursor() == saved


@pytest.mark.asyncio
@pytest.mark.parametrize("during_model", [False, True])
async def test_live_threshold_increase_invalidates_inflight_group(
    source: Any,
    monkeypatch: pytest.MonkeyPatch,
    during_model: bool,
) -> None:
    group = {
        "query_hash": 1,
        "template_hash": 2,
        "users": 3,
        "sql": "SELECT sum(x) FROM t",
        **_LISTS,
    }

    async def read(row: Any) -> Any:
        if not during_model:
            monkeypatch.setattr(worker.settings, "knowledge_query_history_min_users", 4)
        return [group]

    async def draft(*args: Any, **kwargs: Any) -> str:
        assert await kwargs["still_valid"]()
        monkeypatch.setattr(worker.settings, "knowledge_query_history_min_users", 4)
        assert not await kwargs["still_valid"]()
        return "candidate"

    model = AsyncMock(side_effect=draft)
    monkeypatch.setattr(worker, "read_groups", read)
    monkeypatch.setattr(worker, "draft", model)
    await worker._source(source, time.monotonic() + 60)
    assert model.await_count == int(during_model)


@pytest.mark.asyncio
async def test_gap_draft_invalidates_evidence_when_live_threshold_increases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.api.models_gaps import KnowledgeGapsDraftInput
    from server.knowledge.app import gap_drafts

    monkeypatch.setattr(gap_drafts.settings, "knowledge_gaps_enabled", True)
    monkeypatch.setattr(gap_drafts.settings, "knowledge_gaps_min_askers", 3)
    monkeypatch.setattr(
        gap_drafts.capture_consent, "level_uncached", AsyncMock(return_value="full")
    )
    monkeypatch.setattr(gap_drafts.gaps, "erasure_since", AsyncMock(return_value=False))
    monkeypatch.setattr(
        gap_drafts.repo, "gap_for_draft", AsyncMock(return_value={"head": "revenue", "samples": []})
    )
    monkeypatch.setattr(
        gap_drafts.repo, "draft_queries", AsyncMock(return_value=[("revenue", 3, 0)])
    )

    async def draft(*args: Any, **kwargs: Any) -> str:
        assert await kwargs["still_valid"]()
        monkeypatch.setattr(gap_drafts.settings, "knowledge_gaps_min_askers", 4)
        assert not await kwargs["still_valid"]()
        return "candidate"

    monkeypatch.setattr(gap_drafts, "draft", draft)
    result = await gap_drafts.handle_gap_draft(
        KnowledgeGapsDraftInput(org="o", namespace="n", gap_id="g")
    )
    assert result.candidate_id == "candidate"


async def test_source_stops_at_the_configured_draft_limit(
    source: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(worker.settings, "knowledge_query_history_max_drafts", 1)
    groups = [
        {"query_hash": i, "template_hash": i, "users": 3, "sql": "SELECT x FROM t", **_LISTS}
        for i in [1, 2]
    ]
    monkeypatch.setattr(worker, "read_groups", AsyncMock(return_value=groups))
    model = AsyncMock(return_value="candidate")
    monkeypatch.setattr(worker, "draft", model)
    assert await worker._source(source, time.monotonic() + 30) == 1
    assert model.await_count == 1


@pytest.mark.parametrize("capped", [(0, 0), (1, 0), (0, 1)])
async def test_source_stores_the_log_lists_and_sends_the_model_only_the_sql(
    source: Any, monkeypatch: pytest.MonkeyPatch, capped: tuple[int, int]
) -> None:
    sql = "SELECT sum(x) FROM t"
    group = {
        "query_hash": 1,
        "template_hash": 2,
        "users": 3,
        "sql": sql,
        # As the driver returns them: sequences and UInt8 flags.
        "read_tables": ("d.t", "d.base"),
        "tables_capped": capped[0],
        "read_columns": ("d.t.x",),
        "columns_capped": capped[1],
    }
    monkeypatch.setattr(worker, "read_groups", AsyncMock(return_value=[group]))
    model = AsyncMock(return_value="candidate")
    monkeypatch.setattr(worker, "draft", model)
    assert await worker._source(source, time.monotonic() + 30) == 1
    sent = model.await_args.kwargs
    assert sent["evidence"] == {"sql": sql}
    stored = sent["rests_on"]
    assert list(stored.items()) == [
        ("sql", sql),
        ("lists_from", "query_log"),
        ("tables_capped", bool(capped[0])),
        ("columns_capped", bool(capped[1])),
        ("tables", ["d.t", "d.base"]),
        ("columns", ["d.t.x"]),
    ]
    assert [type(stored[key]) for key in ("tables_capped", "columns_capped")] == [bool, bool]
    assert [type(stored[key]) for key in ("tables", "columns")] == [list, list]
    log = (
        "The SQL, tables and columns come from the source's query log, "
        "for the latest run of this query."
    )
    cut = " A list is cut at its limit: the source read more than it names."
    assert sent["note"] == log + (cut if any(capped) else "")


@pytest.mark.parametrize("when", ["claim", "after_draft"])
async def test_none_taking_effect_mid_pass_drafts_no_more_and_notes_no_failure(
    source: Any, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    """A configuration that sets LOOM_LLM_PROVIDER=none applied while a group's claim is
    read (the draft then refuses), or after a draft: no failure is noted, and the pass
    takes no further group or source."""
    from server.llm import client as llm_client

    def none_takes_effect() -> None:
        monkeypatch.setattr(worker.settings, "llm_provider", "none")
        monkeypatch.setattr(worker.settings, "llm_model", "")
        llm_client.reset()

    monkeypatch.setattr(worker.settings, "llm_provider", "openai")
    monkeypatch.setattr(worker.settings, "llm_model", "gpt-6-luna")
    other = {**source, "source_id": str(uuid.uuid4())}
    monkeypatch.setattr(worker.repo, "active_after", AsyncMock(return_value=[source, other]))
    monkeypatch.setattr(worker, "record_pass", lambda name: nullcontext(SimpleNamespace()))
    groups = [
        {"query_hash": i, "template_hash": i, "users": 3, "sql": "SELECT x FROM t", **_LISTS}
        for i in [1, 2]
    ]
    read: list[str] = []

    async def read_groups(row: Any) -> Any:
        read.append(row["source_id"])
        return groups

    async def claimed(*args: Any) -> bool:
        if when == "claim":
            none_takes_effect()
        return False

    drafted: list[str] = []

    async def draft(*args: Any, **kwargs: Any) -> str:
        drafted.append(kwargs["resource_id"])
        none_takes_effect()
        return "candidate"

    monkeypatch.setattr(worker, "read_groups", read_groups)
    monkeypatch.setattr(worker, "already_claimed", claimed)
    if when == "after_draft":
        monkeypatch.setattr(worker, "draft", draft)  # else the real one, which refuses
    result = await worker.run_pass()
    assert read == [source["source_id"]] and pass_context.current().count == 0
    if when == "claim":
        assert result == {"sources": 0, "attempted": 0}
    else:
        assert drafted == [f"{source['source_id']}/1/1"]
        assert result == {"sources": 1, "attempted": 1}


async def test_pass_bounds_source_selection_and_starts_no_work_after_its_deadline(
    source: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = {"now": 100.0}
    monkeypatch.setattr(worker, "time", SimpleNamespace(monotonic=lambda: clock["now"]))
    monkeypatch.setattr(worker.settings, "knowledge_query_history_max_sources", 2)
    monkeypatch.setattr(worker.settings, "knowledge_query_history_max_pass_seconds", 6.0)

    async def loaded(*args: Any, **kwargs: Any) -> Any:
        clock["now"] = 104.0
        return [source]

    monkeypatch.setattr(worker.repo, "active_after", AsyncMock(side_effect=loaded))
    turn = AsyncMock(return_value=0)
    monkeypatch.setattr(worker, "_source", turn)
    monkeypatch.setattr(worker, "record_pass", lambda name: nullcontext(SimpleNamespace()))
    assert await worker.run_pass() == {"sources": 0, "attempted": 0}
    assert worker.repo.active_after.await_args.args[1] == 2
    turn.assert_not_awaited()


def test_query_history_registry_uses_the_configured_cadence_and_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.workers.registry import enabled_workers

    monkeypatch.setattr(worker.settings, "knowledge_query_history_enabled", True)
    monkeypatch.setattr(worker.settings, "knowledge_query_history_interval_seconds", 1234)
    monkeypatch.setattr(worker.settings, "knowledge_query_history_max_pass_seconds", 90.0)
    spec = next(s for s in enabled_workers() if s.name == "query_history")
    assert spec.interval_seconds == 1234
    assert spec.max_pass_seconds == 90.0
    assert spec.pass_callable is worker.run_pass


async def test_the_worker_never_selects_a_check_only_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the worker's selection lacks the conjunct that leaves out a source
    registered for schema checks only: such a source would be read for drafts and start
    a model call nobody asked for."""
    from tests.unit.ch_fake import RecordingCH

    ch = RecordingCH(strict=False)
    monkeypatch.setattr(worker.repo, "_default_client", lambda: ch)
    await worker.repo.active_after(str(uuid.UUID(int=0)), 5, refused=())
    [statement] = ch.calls
    sql, params = statement.sql, statement.params
    where = sql.split(" WHERE ", 1)[1]
    assert where == (
        "source_id > {after:UUID} AND tombstoned_at IS NULL AND query_log = 1 "
        "ORDER BY source_id LIMIT {lim:UInt32}"
    )
    assert params == {"after": str(uuid.UUID(int=0)), "lim": 5}
