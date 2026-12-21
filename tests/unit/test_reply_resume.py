"""The offset continuation (`server.transport.reply_budget.fit_reply` with an `offset`
shape): a cut names the replay that reads on, following it until a reply names none serves
every item once and every character of a text or a clipped item once, and a replay is
served from its position with or without a budget."""

from __future__ import annotations

import copy
from typing import Any

import pytest
from pydantic import ValidationError

from server.core.errors import ReplyBudgetTooSmallError
from server.core.read_envelope import ReplyBudget, Units, reply_digest, serve_units
from server.knowledge.api.models_knowledge import KnowledgeOutlineInput
from server.memory.app import read_receipts as rr
from server.operations.reply_shape import OFFSET, ReplyShape
from server.transport.reply_budget import (
    CLIP_MARKER,
    DEFAULT_SHAPE,
    HTTP_MEASURE,
    MIN_MARGIN_CHARS,
    Fitted,
    ResumeAt,
    fit_reply,
)

LEAD = ReplyShape(kind="items", paths=("files",), lead="content", resume=OFFSET)
ARGS = {"org": "acme", "namespace": "docs", "reply_chars": None}


def _rows(n: int, size: int = 300) -> list[dict[str, Any]]:
    return [{"key": f"k{i:02d}", "content": "x" * size} for i in range(n)]


async def _page(
    payload: dict[str, Any],
    shape: ReplyShape,
    chars: int | None,
    *,
    args: dict[str, Any] | None = None,
    at: ResumeAt | None = None,
) -> Fitted:
    budget = ReplyBudget(chars, "call") if chars is not None else ReplyBudget()
    return await fit_reply(
        copy.deepcopy(payload),
        budget,
        op="audit.list",
        args=args if args is not None else ARGS,
        shape=shape,
        measure=HTTP_MEASURE,
        resume_at=at,
    )


def _at(arguments: dict[str, Any]) -> ResumeAt:
    return ResumeAt(
        arguments["reply_offset"],
        arguments.get("reply_item_offset", 0),
        arguments.get("reply_set"),
    )


async def _walk(payload: dict[str, Any], shape: ReplyShape, chars: int) -> list[Fitted]:
    """Every page of `payload` under `chars`, following each `cut.next` as given."""
    pages, args, at = [], ARGS, None
    for _ in range(100):
        page = await _page(payload, shape, chars, args=args, at=at)
        assert HTTP_MEASURE.whole(page.payload) <= chars
        pages.append(page)
        next_call = (page.payload.get("cut") or {}).get("next")
        if next_call is None:
            return pages
        assert next_call["op"] == "audit.list"
        args, at = next_call["arguments"], _at(next_call["arguments"])
    raise AssertionError("the walk did not end")


async def test_following_next_serves_every_item_once_counting_from_the_start():
    rows = _rows(50)
    pages = await _walk({"rows": rows, "total": 50}, DEFAULT_SHAPE, 4_200)
    served = [row["key"] for page in pages for row in page.payload["rows"]]
    assert served == [row["key"] for row in rows]
    offsets = [page.payload["cut"]["next"]["arguments"]["reply_offset"] for page in pages[:-1]]
    kept = [len(page.payload["rows"]) for page in pages]
    assert offsets == [sum(kept[: i + 1]) for i in range(len(offsets))]
    assert 8 <= kept[0] <= 14 and len(pages) >= 4
    assert "cut" not in pages[-1].payload
    # The other arguments ride along as sent, without a null one.
    arguments = pages[0].payload["cut"]["next"]["arguments"]
    assert {k: arguments[k] for k in ("org", "namespace")} == {"org": "acme", "namespace": "docs"}
    assert "reply_chars" not in arguments and "reply_item_offset" not in arguments


async def test_a_lead_text_is_served_first_then_the_items():
    payload = {
        "content": "".join(chr(97 + i % 26) for i in range(3_000)),
        "files": [{"path": f"f{i}.md", "text": "y" * 200} for i in range(4)],
    }
    pages = await _walk(payload, LEAD, 1_200)
    assert len(pages) >= 3
    assert "".join(page.payload["content"] for page in pages) == payload["content"]
    files = [file["path"] for page in pages for file in page.payload["files"]]
    assert files == ["f0.md", "f1.md", "f2.md", "f3.md"]
    first = pages[0].payload
    assert first["files"] == [] and first["cut"]["dropped"] == 4
    assert first["cut"]["remaining"] == 3_000 - len(first["content"])


async def test_a_clipped_item_is_served_across_pages():
    text = "".join(chr(97 + i % 26) for i in range(20_000))
    pages = await _walk({"rows": [{"key": "a", "content": text}]}, DEFAULT_SHAPE, 5_000)
    assert len(pages) >= 4
    parts = [page.payload["rows"][0]["content"] for page in pages]
    assert all(part.endswith(CLIP_MARKER) for part in parts[:-1])
    assert "".join(part.removesuffix(CLIP_MARKER) for part in parts) == text
    arguments = [page.payload["cut"]["next"]["arguments"] for page in pages[:-1]]
    assert {a["reply_offset"] for a in arguments} == {0}
    assert [a["reply_item_offset"] for a in arguments] == sorted(
        a["reply_item_offset"] for a in arguments
    )


async def test_a_clipped_item_then_the_rest_continue_past_it():
    rows = [{"key": "big", "content": "b" * 6_000}, *_rows(3, 100)]
    pages = await _walk({"rows": rows}, DEFAULT_SHAPE, 2_500)
    whole = [row for page in pages for row in page.payload["rows"]]
    assert [row["key"] for row in whole if row["key"] != "big"] == ["k00", "k01", "k02"]
    big = "".join(row["content"].removesuffix(CLIP_MARKER) for row in whole if row["key"] == "big")
    assert big == rows[0]["content"]


async def test_a_clip_of_no_character_is_refused_rather_than_read_again():
    """A continuation into a clipped item that served none of its text would name the
    same position again: the reply is refused for the least budget that serves one."""
    payload = {"rows": [{"key": "a", "content": "x" * 5_000}]}
    with pytest.raises(ReplyBudgetTooSmallError) as small:
        await _page(payload, DEFAULT_SHAPE, 10)
    least = small.value.extra["min_reply_chars"]
    with pytest.raises(ReplyBudgetTooSmallError):
        await _page(payload, DEFAULT_SHAPE, least - MIN_MARGIN_CHARS)
    page = await _page(payload, DEFAULT_SHAPE, least)
    assert page.payload["cut"]["next"]["arguments"]["reply_item_offset"] > 0


async def test_a_text_answer_pages_by_characters():
    payload = {"body": "z" * 9_000, "title": "t"}
    pages = await _walk(payload, DEFAULT_SHAPE, 2_000)
    assert "".join(page.payload["body"] for page in pages) == payload["body"]
    assert all(page.payload["title"] == "t" for page in pages)


async def test_a_tie_for_the_longest_text_goes_to_the_first_field():
    payload = {"first": "a" * 1_000, "second": "b" * 1_000}
    page = await _page(payload, DEFAULT_SHAPE, 1_700)
    assert page.payload["second"] == payload["second"]
    assert 0 < len(page.payload["first"]) < 1_000


async def test_a_replay_whose_answer_changed_is_served_from_its_position_and_says_so():
    rows = _rows(30)
    first = await _page({"rows": rows}, DEFAULT_SHAPE, 4_200)
    arguments = first.payload["cut"]["next"]["arguments"]
    offset = arguments["reply_offset"]
    same = await _page({"rows": rows}, DEFAULT_SHAPE, 4_200, args=arguments, at=_at(arguments))
    assert "set_changed" not in same.payload
    assert same.payload["rows"][0]["key"] == rows[offset]["key"]
    changed_rows = [{**rows[0], "content": "changed"}, *rows[1:]]
    changed = await _page(
        {"rows": changed_rows}, DEFAULT_SHAPE, 4_200, args=arguments, at=_at(arguments)
    )
    assert changed.payload["set_changed"] is True
    assert changed.payload["rows"][0]["key"] == rows[offset]["key"]
    # The next page still names the first page's digest, so it says so too.
    assert changed.payload["cut"]["next"]["arguments"]["reply_set"] == arguments["reply_set"]


async def test_an_offset_past_the_end_serves_nothing_and_names_no_next():
    page = await _page({"rows": _rows(5)}, DEFAULT_SHAPE, 4_000, at=ResumeAt(99))
    assert page.payload["rows"] == [] and "cut" not in page.payload


async def test_a_replay_without_a_budget_is_served_from_its_position_whole():
    rows = _rows(10)
    page = await _page({"rows": rows}, DEFAULT_SHAPE, None, at=ResumeAt(4))
    assert [row["key"] for row in page.payload["rows"]] == [row["key"] for row in rows[4:]]
    assert "cut" not in page.payload and page.cut is None


async def test_a_call_without_a_budget_or_a_position_is_served_as_it_is():
    payload = {"rows": _rows(3)}
    page = await _page(payload, DEFAULT_SHAPE, None)
    assert page.payload == payload and page.kept == {} and page.dropped == []


@pytest.mark.parametrize(
    "fields",
    [
        {"reply_set": "0" * 32},
        {"reply_item_offset": 3},
        {"reply_item_offset": 3, "reply_set": "a" * 32},
    ],
)
def test_the_other_resume_fields_without_reply_offset_are_refused(fields):
    with pytest.raises(ValidationError) as refused:
        KnowledgeOutlineInput(org="acme", namespace="docs", source_uri="a.md", **fields)
    assert "reply_item_offset and reply_set" in str(refused.value)
    KnowledgeOutlineInput(org="acme", namespace="docs", source_uri="a.md", reply_offset=0, **fields)


async def test_the_receipts_follow_the_items_a_page_holds():
    rows = _rows(30)
    first = await _page({"rows": rows}, DEFAULT_SHAPE, 4_200)
    k = len(first.payload["rows"])
    assert first.kept == {"rows": (0, k, 30)}
    arguments = first.payload["cut"]["next"]["arguments"]
    second = await _page({"rows": rows}, DEFAULT_SHAPE, 4_200, args=arguments, at=_at(arguments))
    held = [row["key"] for row in second.payload["rows"]]
    start, end, total = second.kept["rows"]
    assert (start, total) == (k, 30) and held == [row["key"] for row in rows[start:end]]
    # The answer's own list, cut as the page holds it: the items the page left out (those
    # the first page served and those it dropped) get no receipt.
    view = rr._kept_view({"rows": rows}, second.kept)
    assert [row["key"] for row in view["rows"]] == held
    assert [row["key"] for row in second.dropped[:k]] == [row["key"] for row in rows[:k]]


async def test_an_item_an_earlier_page_clipped_has_its_receipt_from_that_page():
    rows = [{"key": "big", "content": "b" * 6_000}, *_rows(2, 100)]
    first = await _page({"rows": rows}, DEFAULT_SHAPE, 2_500)
    assert first.kept == {"rows": (0, 1, 3)}
    arguments = first.payload["cut"]["next"]["arguments"]
    second = await _page({"rows": rows}, DEFAULT_SHAPE, 2_500, args=arguments, at=_at(arguments))
    start, end, _ = second.kept["rows"]
    assert start == 1 and end >= 1


def test_the_digest_names_the_field_the_text_and_the_items():
    payload = {"body": "text", "rows": [{"a": 1}]}
    ranges = serve_units(payload, kind="ranges", paths=("body",), lead=None)
    items = serve_units(payload, kind="items", paths=("rows",), lead="body")
    assert ranges == Units("body", "text", []) and items == Units("body", "text", [{"a": 1}])
    assert len(reply_digest(ranges)) == 32 and reply_digest(ranges) != reply_digest(items)
    assert reply_digest(Units("other", "text", [])) != reply_digest(ranges)
