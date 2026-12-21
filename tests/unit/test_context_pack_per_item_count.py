"""server/memory/app/context_pack.py: the pack's `include_per_item` count. A section that
counts what the request's per-item scope leaves out and does not finish, cut by the
deadline or failed, leaves the answer with no number, since a partial count would read
as exact."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from typing import Any

import pytest

from server.core import per_item_scope
from server.memory.api.models_context import ContextPackInput
from server.memory.app import context_pack

COUNTING = per_item_scope.PerItemScope(
    per_item_scope.Items.NONE, per_item_scope.Rows.NONE, counts=True
)


async def _counted() -> str:
    per_item_scope.note_left_out([("acl-1", "doc://a")])
    return "counted"


async def _unfinished() -> None:
    per_item_scope.note_left_out([("acl-1", "doc://b")])
    await asyncio.sleep(3600)


async def _failed() -> None:
    per_item_scope.note_left_out([("acl-1", "doc://b")])
    raise RuntimeError("the search failed")


async def _left_out(
    monkeypatch: pytest.MonkeyPatch, knowledge: Awaitable[Any], *, deadline: float | None
) -> tuple[int | None, list[str]]:
    """The pack's count and its cut sections, with `knowledge` as its knowledge section
    beside a memory stack that counts and finishes."""
    monkeypatch.setattr(
        context_pack,
        "_section_work",
        lambda st, request, plan: {"memory_stack": _counted(), "knowledge": knowledge},
    )
    st = context_pack._PackState(ContextPackInput(org="acme", namespace="docs", agent="a"), {})
    until = None if deadline is None else asyncio.get_running_loop().time() + deadline
    with per_item_scope.bound(COUNTING):
        await context_pack._gather_sections(st, None, object(), until)  # type: ignore[arg-type]
        entry = per_item_scope.applied_entry()
    assert entry is not None
    return entry.left_out, st.cut


async def test_a_knowledge_section_the_deadline_cuts_leaves_no_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert await _left_out(monkeypatch, _unfinished(), deadline=0.05) == (None, ["knowledge"])


async def test_a_failed_knowledge_section_leaves_no_count(monkeypatch: pytest.MonkeyPatch) -> None:
    assert await _left_out(monkeypatch, _failed(), deadline=None) == (None, [])


@pytest.mark.parametrize("deadline", [None, 30.0])
async def test_sections_that_finish_answer_their_count(
    monkeypatch: pytest.MonkeyPatch, deadline: float | None
) -> None:
    assert await _left_out(monkeypatch, _counted(), deadline=deadline) == (1, [])
