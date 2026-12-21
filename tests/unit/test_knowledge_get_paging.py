"""knowledge.get past its reply budget: each page fits the budget, following each page's
`cut.next` as given reads the span to its end, the pages of a whole read join to the text
byte for byte and only the last says it is complete; a continuation of a changed document
says so; a budget too small for any text is refused with the least that serves a page. The
transport's guard cuts what still does not fit, a page or a read it does not page, without
a refusal: a cut of a page's text says the answer is partial and leaves out the span and
the continuation it no longer holds, a cut elsewhere keeps them, and a page's cut is
recorded on the ledger row."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.code.domain import units
from server.core import request_work
from server.core.errors import ReplyBudgetTooSmallError
from server.core.read_envelope import Coverage, ReplyBudget, bind_budget
from server.knowledge.api.models_knowledge import (
    CharRange,
    DocumentPassage,
    KnowledgeGetInput,
    KnowledgeGetOutput,
    LineRange,
)
from server.knowledge.api.ops_knowledge import knowledge_get
from server.knowledge.app import document_reads, source_access
from server.knowledge.store import documents
from server.observability import metrics
from server.transport.reply_budget import Measure, fit_answer, fit_reply

URI = "docs/handbook.md"
# Text outside ASCII costs 6 characters a code point as the reply is measured.
TEXT = "".join(
    f"Section {n}: the café rota for shift {n} starts at the north gate.\n" for n in range(1, 400)
)
BUDGET = len(TEXT) // 3
# The transport's measure over MCP.
MCP = Measure(whole=units.reply_chars, ascii=True)


def _row(content: str = TEXT, doc_id: str = "22222222-2222-4222-8222-222222222222") -> Any:
    return documents.DocumentRow(
        org="acme",
        namespace="team",
        source_uri=URI,
        doc_id=doc_id,
        content=content,
        title="Handbook",
        version=10,
        revision=3,
        content_sha256="a" * 64,
        ingested_at=datetime(2025, 1, 1, tzinfo=UTC),
    )


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    world: dict[str, Any] = {"own": _row()}

    async def own(org: str, namespace: str, uri: str, **_: Any) -> Any:
        return world["own"] if uri == URI else None

    monkeypatch.setattr(
        source_access, "prepare", AsyncMock(return_value=SimpleNamespace(marked=False))
    )
    monkeypatch.setattr(documents, "get_one", AsyncMock(side_effect=own))
    return world


async def _read(budget: int | None, **fields: Any) -> KnowledgeGetOutput:
    """One call, under `budget` as the call's own `reply_chars` sets it."""
    asked = KnowledgeGetInput.model_validate(
        {"org": "acme", "namespace": "team", "source_uri": URI, **fields}
    )
    with bind_budget(ReplyBudget(budget, "call" if budget else None)):
        return await document_reads.handle_knowledge_get(asked)


async def _chain(budget: int, **fields: Any) -> list[KnowledgeGetOutput]:
    """The first page, then each page its predecessor's `cut.next` reads, as given."""
    pages = [await _read(budget, **{"reply_chars": budget, **fields})]
    while pages[-1].cut is not None and pages[-1].cut.next is not None:
        call = pages[-1].cut.next
        assert call.op == "knowledge.get" and len(pages) < 50
        pages.append(await _read(budget, **call.arguments))
    return pages


async def _guarded(payload: dict[str, Any], budget: int) -> dict[str, Any]:
    """`payload` as the transport sends it under `budget`, fitted by knowledge.get's shape."""
    assert knowledge_get.reply_shape is not None
    fitted = await fit_reply(
        payload,
        ReplyBudget(budget, "call"),
        op="knowledge.get",
        args={"source_uri": URI},
        shape=knowledge_get.reply_shape,
        measure=MCP,
    )
    return fitted.payload


def _measure(page: KnowledgeGetOutput) -> int:
    return units.reply_chars(page.model_dump(mode="json"))


def _spans(pages: list[KnowledgeGetOutput]) -> Iterator[tuple[int, int]]:
    for page in pages:
        assert page.range is not None
        yield page.range.char_start, page.range.char_end


async def test_a_whole_read_pages_within_its_budget_and_joins_byte_for_byte(
    reads: dict[str, Any],
) -> None:
    pages = await _chain(BUDGET)
    assert len(pages) >= 4  # the escaped text costs more than three budgets
    assert "".join(p.content or "" for p in pages) == TEXT
    assert all(_measure(p) <= BUDGET for p in pages)
    assert [p.complete for p in pages] == [False] * (len(pages) - 1) + [True]
    assert [p.evidence for p in pages][-2:] == ["partial", "complete"]
    spans = list(_spans(pages))
    assert spans[0][0] == 0 and spans[-1][1] == len(TEXT)
    assert all(a[1] == b[0] for a, b in zip(spans, spans[1:], strict=False))
    assert all(p.truncated and p.cut and p.cut.reason == "reply_budget" for p in pages[:-1])
    assert (pages[-1].truncated, pages[-1].cut) == (False, None)
    # Each page's text ends at a line break, as the text allows.
    assert all((p.content or "").endswith("\n") for p in pages)


async def test_a_cut_names_one_continuation_that_replays_the_call(reads: dict[str, Any]) -> None:
    """Fails when a cut page has a top-level `next` beside `cut.next`, or when `cut.next`
    drops the span, the call's `reply_chars` or a field that selects the text."""
    first = await _read(BUDGET, reply_chars=BUDGET, chars=CharRange(start=50))
    assert "next" not in KnowledgeGetOutput.model_fields
    assert first.cut is not None and first.cut.next is not None
    arguments = first.cut.next.arguments
    assert {k: arguments[k] for k in ("source_uri", "namespace", "reply_chars", "chars")} == {
        "source_uri": URI,
        "namespace": "team",
        "reply_chars": BUDGET,
        "chars": {"start": 50, "end": None},
    }
    assert first.range is not None
    assert arguments["reply_offset"] == first.range.char_end - 50
    assert len(arguments["reply_set"]) == 32
    assert first.cut.remaining == len(TEXT) - first.range.char_end


async def test_a_chain_that_starts_past_0_is_never_complete(reads: dict[str, Any]) -> None:
    pages = await _chain(BUDGET, chars=CharRange(start=50))
    assert "".join(p.content or "" for p in pages) == TEXT[50:]
    assert pages[-1].range is not None and pages[-1].range.char_end == len(TEXT)
    assert not any(p.complete for p in pages)


async def test_a_continuation_of_a_changed_document_says_so(reads: dict[str, Any]) -> None:
    first = await _read(BUDGET, reply_chars=BUDGET)
    assert first.cut is not None and first.cut.next is not None and first.set_changed is None
    reads["own"] = _row(TEXT.replace("café", "cafe"), doc_id="33333333-3333-4333-8333-333333333333")
    rest = await _chain(BUDGET, **first.cut.next.arguments)
    assert all(p.set_changed is True and p.complete is False for p in rest)
    assert rest[-1].range is not None and rest[-1].range.char_end == len(TEXT.replace("é", "e"))


async def test_the_continuation_has_one_scheme(reads: dict[str, Any]) -> None:
    fields = KnowledgeGetInput.model_fields
    assert {"reply_offset", "reply_set", "reply_item_offset"} <= fields.keys()
    assert not {"served_from", "served_doc_id"} & fields.keys()


async def test_a_budget_too_small_for_any_text_names_the_least_that_serves(
    reads: dict[str, Any],
) -> None:
    with pytest.raises(ReplyBudgetTooSmallError) as raised:
        await _read(400, reply_chars=400)
    detail = raised.value.extra
    assert (detail["bound_by"], detail["narrow"]) == ("call", ["chars", "lines"])
    least = detail["min_reply_chars"]
    page = await _read(least, reply_chars=least)
    assert page.content and page.cut is not None and _measure(page) <= least


async def test_ten_thousand_lines_are_served_a_page_at_a_time(reads: dict[str, Any]) -> None:
    reads["own"] = _row("".join(f"line {n}\n" for n in range(1, 12_001)))
    first = await _read(48_000, reply_chars=48_000, lines=LineRange(start=1, end=10_000))
    assert first.cut is not None and first.cut.next is not None and _measure(first) <= 48_000
    assert first.range is not None and first.range.line_start == 1
    assert (first.content or "").endswith(f"\nline {first.range.line_end}\n")
    pages = await _chain(48_000, lines=LineRange(start=1, end=10_000))
    served = "".join(p.content or "" for p in pages)
    assert served == "\n".join(f"line {n}" for n in range(1, 10_001))
    assert pages[-1].range is not None and pages[-1].range.line_end == 10_000


async def test_with_no_budget_a_read_is_never_cut(reads: dict[str, Any]) -> None:
    out = await _read(None)
    assert (out.content, out.truncated, out.cut, out.complete) == (TEXT, False, None, True)


# Fields the transport adds to a reply after the page was fitted, past the room it left.
STRAY = {"ignored_args": [f"stray_{n}" for n in range(400)]}


async def test_a_page_the_transport_still_cuts_says_it_is_partial(reads: dict[str, Any]) -> None:
    """Fails when a page that said `complete` is cut by the transport, past what the
    page left for the fields added after it (`ignored_args`), and still says so, or
    still names the `range` and passages of the text it no longer holds."""
    reads["own"] = _row(TEXT[:3_000])
    page = await _read(BUDGET, reply_chars=BUDGET)
    assert (page.complete, page.evidence, page.cut) == (True, "complete", None)
    payload = {**page.model_dump(mode="json"), **STRAY}
    assert MCP.whole(payload) > BUDGET and payload["range"]["char_end"] == 3_000
    sent = await _guarded(payload, BUDGET)
    assert TEXT.startswith(sent["content"]) and len(sent["content"]) < 3_000
    assert sent["truncated"] is True and sent["cut"]["clipped"] == 1
    assert (sent["complete"], sent["evidence"]) == (False, "partial")
    assert not {"range", "hidden_passages", "bidi_controls"} & sent.keys()
    assert sent["ignored_args"] == STRAY["ignored_args"] and MCP.whole(sent) <= BUDGET


async def test_a_cut_of_a_pages_text_drops_its_continuation(reads: dict[str, Any]) -> None:
    """Fails when the transport cuts the text of a page that reads on and keeps the
    page's `cut.next` or `cut.remaining`, which both start where the uncut text ended,
    so following it would skip what the cut left out."""
    page = (await _read(BUDGET, reply_chars=BUDGET)).model_dump(mode="json")
    assert page["cut"]["next"] and page["cut"]["remaining"]
    sent = await _guarded({**page, **STRAY}, BUDGET)
    assert page["content"].startswith(sent["content"]) and sent["content"] != page["content"]
    assert {k: v for k, v in sent["cut"].items() if v is not None} == {
        "reason": "reply_budget",
        "clipped": 1,
    }
    assert "range" not in sent and sent["complete"] is False


async def test_a_cut_of_a_pages_list_keeps_its_text_whole(reads: dict[str, Any]) -> None:
    """Fails when the transport, cutting a list of a page rather than its text, drops
    the page's continuation or its count still to read, or a whole read's `complete`,
    though the text they describe is whole."""
    sections = [
        {"heading": f"Section {n}", "note": "stale since the rota moved " * 4} for n in range(400)
    ]
    middle = (await _read(BUDGET, reply_chars=BUDGET)).model_dump(mode="json")
    reads["own"] = _row(TEXT[:3_000])
    whole = (await _read(BUDGET, reply_chars=BUDGET)).model_dump(mode="json")
    for page in (middle, whole):
        sent = await _guarded({**page, "stale_sections": sections}, BUDGET)
        assert 0 < len(sent["stale_sections"]) < len(sections)
        assert sent["content"] == page["content"] and sent["range"] == page["range"]
        assert (sent["complete"], sent["evidence"]) == (page["complete"], page["evidence"])
        own = page["cut"] or {}
        assert sent["cut"] == {
            **own,
            "reason": own.get("reason", "reply_budget"),
            "dropped": len(sections) - len(sent["stale_sections"]),
        }


async def test_a_read_at_a_past_time_held_as_passages_is_cut_not_refused() -> None:
    """A read at a past time of a document changed since answers the passages of then,
    which knowledge.get does not page. Fails when the transport, past the budget, cuts
    a short text instead of the passages, or refuses the answer naming fields to narrow
    by that a past-time read refuses (`chars`, `lines`)."""
    passages = [
        DocumentPassage(chunk_idx=n, content=f"Passage {n}: " + "the rota. " * 300, doc_version=9)
        for n in range(30)
    ]
    answer = KnowledgeGetOutput(
        found=True,
        source_uri=URI,
        title="Handbook",
        as_recorded="identified",
        passages=passages,
        history_coverage=Coverage(complete=True, summary="the passages recorded then"),
    ).model_dump(mode="json")
    assert MCP.whole(answer) > 48_000
    sent = await _guarded(answer, 48_000)
    assert sent["title"] == "Handbook" and 0 < len(sent["passages"]) < 30
    assert sent["passages"] == answer["passages"][: len(sent["passages"])]
    assert sent["truncated"] is True and sent["cut"]["dropped"] == 30 - len(sent["passages"])
    assert "next" not in sent["cut"] and MCP.whole(sent) <= 48_000
    with pytest.raises(ReplyBudgetTooSmallError) as refused:
        await _guarded(answer, 500)
    assert refused.value.extra["narrow"] == []


@pytest.fixture
def past(monkeypatch: pytest.MonkeyPatch, reads: dict[str, Any]) -> dict[str, Any]:
    """A read at a past time: the exact answer of the current row, or with `passages` set
    the passages of an earlier ingestion, a fresh answer each call."""
    from server.knowledge.app import past_time

    world: dict[str, Any] = {"passages": None}

    async def get_past(input: KnowledgeGetInput) -> KnowledgeGetOutput:
        if world["passages"] is None:
            return await past_time._exact(input, reads["own"], past_time._now())
        return KnowledgeGetOutput(
            found=True,
            source_uri=URI,
            title="Handbook",
            as_recorded="identified",
            passages=list(world["passages"]),
            history_coverage=Coverage(complete=True, summary="the passages recorded then"),
        )

    monkeypatch.setattr(past_time, "_fenced", AsyncMock(return_value=False))
    block = Coverage(complete=True, summary="")
    monkeypatch.setattr(past_time, "_coverage", AsyncMock(return_value=block))
    monkeypatch.setattr(past_time, "get_past", get_past)
    return world


async def test_a_past_read_of_the_exact_text_pages_at_that_time(past: dict[str, Any]) -> None:
    """Every page of a read at a past time reads the same instant: its `cut.next` names
    `known_as_of`, and the pages join to the text byte for byte."""
    at = datetime(2025, 6, 1, tzinfo=UTC)
    pages = await _chain(BUDGET, known_as_of=at.isoformat())
    assert len(pages) >= 4 and "".join(p.content or "" for p in pages) == TEXT
    assert all(p.as_recorded == "exact" and _measure(p) <= BUDGET for p in pages)
    for page in pages[:-1]:
        assert page.cut is not None and page.cut.next is not None
        assert page.cut.next.arguments["known_as_of"] == at.isoformat()
    assert pages[-1].complete is True


def _passages(n: int = 30, repeat: int = 300) -> list[DocumentPassage]:
    return [
        DocumentPassage(
            chunk_idx=i, content=f"Passage {i}: " + "the rota. " * repeat, doc_version=9
        )
        for i in range(n)
    ]


async def test_a_past_read_held_as_passages_serves_each_passage_once(
    past: dict[str, Any],
) -> None:
    """A read at a past time held as passages pages by passage: each page fits the budget,
    following `cut.next` as given serves every passage once in order, and a page read
    after the passages changed says `set_changed`."""
    past["passages"] = _passages()
    pages = await _chain(48_000, revision=2)
    served = [p.chunk_idx for page in pages for p in page.passages or []]
    assert len(pages) > 1 and served == list(range(30))
    assert all(_measure(p) <= 48_000 for p in pages)
    for page in pages[:-1]:
        assert page.cut is not None and page.cut.next is not None and page.truncated
        assert page.cut.next.arguments["revision"] == 2
    assert pages[-1].cut is None and not any(p.set_changed for p in pages)
    first = pages[0]
    assert first.cut is not None and first.cut.next is not None
    assert first.cut.dropped == 30 - len(first.passages or [])
    past["passages"] = _passages(repeat=301)
    again = await _read(48_000, **first.cut.next.arguments)
    assert again.set_changed is True


async def test_a_passage_alone_past_the_budget_is_refused(past: dict[str, Any]) -> None:
    past["passages"] = _passages(n=2)
    with pytest.raises(ReplyBudgetTooSmallError) as refused:
        await _read(1_000, revision=2, reply_chars=1_000)
    assert refused.value.extra["narrow"] == []
    assert refused.value.extra["min_reply_chars"] > 1_000


async def test_a_paged_read_records_its_cut_on_the_ledger_row(
    reads: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a page knowledge.get cut itself, which then fits the budget, leaves the
    ledger row's cut empty and the reply cut uncounted."""
    counted: list[tuple[str, str]] = []
    monkeypatch.setattr(metrics, "record_reply_cut", lambda *labels: counted.append(labels))
    bag = request_work.begin()
    asked = KnowledgeGetInput(org="acme", namespace="team", source_uri=URI, reply_chars=BUDGET)
    with bind_budget(ReplyBudget(BUDGET, "call")):
        page = await document_reads.handle_knowledge_get(asked)
        payload = page.model_dump(mode="json")
        fitted = await fit_answer(
            knowledge_get, page, payload, input_obj=asked, auth=None, measure=MCP
        )
    assert fitted.payload is payload and fitted.cut is None
    assert (bag.reply_chars, bag.reply_cut) == (BUDGET, "reply_budget:0:0")
    assert counted == [("self", "reply_budget")]
