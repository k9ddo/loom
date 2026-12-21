"""knowledge.get with `lines`: the range and the text's line count, of a namespace's own
document and of a mirrored copy, a range of any length, every other field the whole
document's, and the requests refused before any read."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.core.errors import PastTimeUnsupportedError, ValidationError
from server.core.read_envelope import Coverage
from server.knowledge.api.models_knowledge import KnowledgeGetInput, LineRange
from server.knowledge.app import document_reads, past_time, source_access, source_documents
from server.knowledge.app.source_access import Admitted
from server.knowledge.store import documents

SID = "11111111-1111-4111-8111-111111111111"
TEXT = "# Runbook\r\nstep one\nstep two\n\nstep four\n"
URI = "docs/runbook.md"


def _row(**fields: Any) -> documents.DocumentRow:
    own = {
        "org": "acme",
        "namespace": "team",
        "source_uri": URI,
        "doc_id": "22222222-2222-4222-8222-222222222222",
        "content": TEXT,
        "title": "Runbook",
        "version": 10,
        "revision": 3,
        "content_sha256": "a" * 64,
        "ingested_at": datetime(2025, 1, 1, tzinfo=UTC),
    }
    return documents.DocumentRow(**{**own, **fields})


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The namespace's own document at URI, a mirrored copy at any other address, and a
    plan that reads mirrors."""
    world: dict[str, Any] = {"own": _row(), "plan": SimpleNamespace(marked=True)}

    async def own(org: str, namespace: str, uri: str, **_: Any) -> Any:
        return world["own"] if uri == URI else None

    copy = _row(namespace="acl-" + "1" * 24, source_uri=f"gdrive:file#{SID}", revision=0)
    monkeypatch.setattr(source_access, "prepare", AsyncMock(return_value=world["plan"]))
    monkeypatch.setattr(documents, "get_one", AsyncMock(side_effect=own))
    monkeypatch.setattr(
        source_documents,
        "get",
        AsyncMock(return_value=source_documents.CheckedDocument(Admitted("team", {}, {}), copy)),
    )
    return world


def _get(uri: str = URI, **fields: Any) -> KnowledgeGetInput:
    return KnowledgeGetInput(org="acme", namespace="team", source_uri=uri, **fields)


@pytest.mark.parametrize("uri", [URI, "gdrive:file"])
async def test_get_lines_returns_those_lines_and_the_count(reads: dict[str, Any], uri: str) -> None:
    out = await document_reads.handle_knowledge_get(_get(uri, lines=LineRange(start=1, end=2)))
    assert (out.found, out.content, out.line_count) == (True, "# Runbook\nstep one", 5)
    past_end = await document_reads.handle_knowledge_get(_get(uri, lines=LineRange(start=4, end=9)))
    assert (past_end.content, past_end.line_count) == ("\nstep four", 5)
    beyond = await document_reads.handle_knowledge_get(_get(uri, lines=LineRange(start=6, end=7)))
    assert (beyond.found, beyond.content, beyond.line_count) == (True, "", 5)
    whole = await document_reads.handle_knowledge_get(_get(uri))
    assert (whole.content, whole.line_count, whole.namespace) == (TEXT, 5, "team")


async def test_a_ten_thousand_line_range_is_served(reads: dict[str, Any]) -> None:
    """No bound on a range's length: 10,000 lines of a longer text are served whole with
    no budget, and the range names them."""
    text = "".join(f"line {n}\n" for n in range(1, 12_001))
    reads["own"] = _row(content=text)
    out = await document_reads.handle_knowledge_get(_get(lines=LineRange(start=1, end=10_000)))
    assert out.content == "\n".join(f"line {n}" for n in range(1, 10_001))
    assert (out.line_count, out.truncated, out.cut, out.complete) == (12_000, False, None, False)
    assert out.range is not None
    assert (out.range.line_start, out.range.line_end) == (1, 10_000)
    assert out.range.char_end == text.index("line 10001")


async def test_get_lines_of_a_missing_document_answers_found_false(reads: dict[str, Any]) -> None:
    reads["plan"].marked = False
    out = await document_reads.handle_knowledge_get(
        _get("docs/none.md", lines=LineRange(start=1, end=1))
    )
    assert (out.found, out.content, out.line_count) == (False, None, None)


@pytest.fixture
def unchanged(monkeypatch: pytest.MonkeyPatch, reads: dict[str, Any]) -> None:
    """A read at a past time that finds the document unchanged since: the exact answer of
    its current row."""

    async def get_past(input: KnowledgeGetInput) -> Any:
        return await past_time._exact(input, reads["own"], past_time._now())

    monkeypatch.setattr(past_time, "_fenced", AsyncMock(return_value=False))
    block = Coverage(complete=True, summary="")
    monkeypatch.setattr(past_time, "_coverage", AsyncMock(return_value=block))
    monkeypatch.setattr(past_time, "get_past", get_past)


@pytest.mark.parametrize(
    "past", [{"revision": 3}, {"known_as_of": datetime(2025, 1, 1, tzinfo=UTC)}]
)
async def test_lines_at_a_past_time_read_the_exact_answer(
    unchanged: None, past: dict[str, Any]
) -> None:
    out = await document_reads.handle_knowledge_get(_get(lines=LineRange(start=2, end=3), **past))
    assert (out.as_recorded, out.content, out.line_count) == ("exact", "step one\nstep two", 5)
    assert out.range is not None and (out.range.line_start, out.range.line_end) == (2, 3)
    assert out.complete is False and out.history_coverage is not None


@pytest.mark.parametrize("span", [{"lines": LineRange(start=1, end=2)}, {"chars": {"start": 3}}])
async def test_a_span_of_a_passages_answer_is_refused(
    monkeypatch: pytest.MonkeyPatch, span: dict[str, Any]
) -> None:
    """The passages of an earlier ingestion are no one text a span addresses."""
    monkeypatch.setattr(past_time, "_fenced", AsyncMock(return_value=False))
    rows = [{"user_id": "u-1", "ingested_at": datetime(2024, 6, 1, tzinfo=UTC)}]
    with pytest.raises(PastTimeUnsupportedError, match="without lines or chars"):
        await past_time._identified(
            _get(revision=2, **span), _row(), rows, past_time._now(), past_time._Found()
        )


async def test_a_range_that_ends_before_it_starts_is_refused_before_any_read(
    reads: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError) as raised:
        await document_reads.handle_knowledge_get(_get(lines=LineRange(start=3, end=2)))
    assert raised.value.extra == {"reason": "bad_lines"}
    source_access.prepare.assert_not_awaited()  # type: ignore[attr-defined]
    documents.get_one.assert_not_awaited()  # type: ignore[attr-defined]


async def test_content_sha256_and_revision_stay_the_whole_documents(
    reads: dict[str, Any],
) -> None:
    whole = await document_reads.handle_knowledge_get(_get())
    ranged = await document_reads.handle_knowledge_get(_get(lines=LineRange(start=2, end=2)))
    differ = {"content", "range", "complete", "evidence"}
    assert ranged.model_dump(exclude=differ) == whole.model_dump(exclude=differ)
    assert (ranged.revision, ranged.content_sha256) == (3, "a" * 64)
