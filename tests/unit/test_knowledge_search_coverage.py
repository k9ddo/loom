"""The coverage of a knowledge.search answer: how the keyword ranking of searches merged
into one answer scored (`lexical_leg.first_path`), the documents leg once every read
ended (`knowledge_leg`) and the finished block with its sources, withheld copies and the
notes its producers added (`_covered`)."""

from __future__ import annotations

from typing import Any

import pytest

from server.core.read_envelope import ABSENCE_SENTENCE, CoverageNotes, SourceCoverage, SourceNote
from server.knowledge.api.models_knowledge import KnowledgeSearchInput, KnowledgeSearchOutput
from server.knowledge.app import coverage_tally, knowledge_search
from server.knowledge.app.coverage_sources import SourcesUnread
from server.knowledge.app.knowledge_search import _covered, _sourced, knowledge_leg
from server.knowledge.app.lexical_leg import first_path

CURRENT = SourceCoverage(name="wiki", kind="web", state="current")
BEHIND = SourceCoverage(name="archive", kind="web", state="behind")


def _input(**fields: Any) -> KnowledgeSearchInput:
    return KnowledgeSearchInput.model_validate(
        {"org": "acme", "namespace": "team", "query": "q", **fields}
    )


def _output(lexical: str | None = None) -> KnowledgeSearchOutput:
    output = KnowledgeSearchOutput(results=[], embedding_model="m")
    output._lexical = lexical
    return output


def test_a_merged_answer_names_the_ranking_that_read_least() -> None:
    assert first_path(["pruned", None, "capped"]) == "capped"
    assert first_path([None, "exhaustive", "pruned"]) == "pruned"
    assert first_path([None, None]) is None


def test_a_ranking_that_read_a_sample_leaves_the_leg_partly_searched() -> None:
    [leg] = _covered(_input(), _sourced(_output("capped"), [])).legs
    assert (leg.state, leg.reason, leg.hits, leg.lexical) == (
        "partial",
        "lexical_capped",
        0,
        "capped",
    )


def test_the_namespace_limit_decides_first_then_the_sample_then_the_states() -> None:
    cut = knowledge_leg("capped", ["ns-9"], sources_unread=True, hits=1)
    assert (cut.state, cut.reason, cut.namespaces) == ("partial", "fanout_limit", ["ns-9"])
    assert cut.lexical == "capped"
    sampled = knowledge_leg("capped", [], sources_unread=True, hits=1)
    assert (sampled.state, sampled.reason) == ("partial", "lexical_capped")
    unread = knowledge_leg("pruned", [], sources_unread=True)
    assert (unread.state, unread.reason, unread.lexical) == ("partial", "sources_unread", "pruned")
    whole = knowledge_leg(None, [], sources_unread=False, hits=0)
    assert (whole.state, whole.reason, whole.hits, whole.lexical) == ("searched", None, 0, None)


def test_the_answer_lists_its_sources_and_the_copies_it_withheld() -> None:
    output = _sourced(_output("exhaustive"), [BEHIND, CURRENT])
    with coverage_tally.collect():
        coverage_tally.add_withheld("unverified_copy", [("team", "a"), ("team", "a")])
        full = _covered(_input(coverage="full"), output)
        summary = _covered(_input(), output)
    assert full.sources == [BEHIND, CURRENT] and full.withheld == {"unverified_copy": 1}
    assert not full.complete and full.summary.endswith(ABSENCE_SENTENCE)
    assert summary.sources == [BEHIND] and summary.sources_current == 1


def test_unread_states_leave_the_documents_leg_partial() -> None:
    output = _sourced(_output(), SourcesUnread(ConnectionError("down")))
    cov = _covered(_input(), output)
    assert [(leg.state, leg.reason) for leg in cov.legs] == [("partial", "sources_unread")]
    assert cov.sources == [] and not cov.complete


def test_a_whole_search_of_current_sources_is_complete() -> None:
    output = _sourced(_output("pruned"), [CURRENT])
    cov = _covered(_input(coverage="full"), output)
    assert cov.complete and cov.sources == [CURRENT] and cov.withheld == {}
    assert cov.legs[0].lexical == "pruned"
    assert cov.summary.endswith(ABSENCE_SENTENCE)  # the answer is empty


def test_an_output_no_producer_noted_holds_empty_notes() -> None:
    """Fails when the notes slot starts as None, which a producer's `add` would raise on,
    or is shared between outputs."""
    first, second = _output(), _output()
    assert first._coverage_notes == CoverageNotes()
    first._coverage_notes.add(CoverageNotes(rechecked=1))
    assert second._coverage_notes == CoverageNotes()


async def test_every_producer_on_one_render_reaches_the_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the op's coverage drops the notes of one of two producers that added
    to the same render's slot."""
    handbook = SourceNote(name="Handbook", namespace="team")

    async def render(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
        output = _sourced(_output("pruned"), [CURRENT])
        output._coverage_notes.add(CoverageNotes(sources=[("source_withheld", handbook)]))
        output._coverage_notes.add(CoverageNotes(rechecked=2, recheck_unavailable=["r1"]))
        return output

    monkeypatch.setattr(knowledge_search, "_ordinary_search", render)
    answer = await knowledge_search.handle_knowledge_search(_input(coverage="full"))
    assert answer.coverage is not None
    assert answer.coverage.source_withheld == [handbook]
    assert (answer.coverage.rechecked, answer.coverage.recheck_unavailable) == (2, ["r1"])
    assert not answer.coverage.complete
    dumped = answer.model_dump(mode="json")
    assert dumped["coverage"]["source_withheld"] == [{"name": "Handbook", "namespace": "team"}]
    assert "_coverage_notes" not in dumped


@pytest.mark.parametrize(
    ("content", "held", "served"),
    [
        ("Annual recurring revenue is billed yearly.", False, True),
        ("Revenue is billed yearly.", False, False),
        ("Annual recurring revenue is billed yearly.", True, False),
    ],
    ids=["served", "no_whole_name", "already_held"],
)
async def test_the_glossary_pass_hands_the_notes_of_its_passages_to_the_answer(
    monkeypatch: pytest.MonkeyPatch, content: str, held: bool, served: bool
) -> None:
    """Fails when knowledge.search with `glossary` serves a passage of the glossary's pass
    without that pass's notes, keeps them when it serves none of its passages (each holds
    no whole name or is already served), drops the ordinary search's, or adds the pass's
    to the ordinary output's slot."""
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from server.knowledge.api.models_knowledge import _SearchHit
    from server.knowledge.app import glossary_search
    from server.memory.app.search.term_leg import NamedDefinitions
    from server.memory.domain.definition_check import SharedDefinition

    def passage() -> _SearchHit:
        return _SearchHit(
            source_uri="glossary-doc",
            content=content,
            chunk_idx=0,
            tags=[],
            distance=0.5,
            similarity=0.5,
            namespace="team",
        )

    handbook = SourceNote(name="Handbook", namespace="team")
    ordinary = _sourced(_output("pruned"), [CURRENT])
    ordinary.results = [passage()] if held else []
    ordinary._coverage_notes.add(CoverageNotes(sources=[("source_withheld", handbook)]))
    found = KnowledgeSearchOutput(results=[passage()], embedding_model="m")
    found._coverage_notes.add(CoverageNotes(rechecked=1, recheck_unavailable=["r1"]))
    discarded: list[bool] = []
    arr = SharedDefinition(
        "definition/arr",
        {"term": "annual recurring revenue", "aliases": ["ARR"]},
        ("acme", "team"),
        datetime.now(UTC),
        "event-1",
        1,
        "a" * 64,
    )

    async def ordinary_search(input: KnowledgeSearchInput, **_: Any) -> KnowledgeSearchOutput:
        return ordinary

    async def compared(input: KnowledgeSearchInput) -> list[str]:
        return ["team"]

    async def named(org: str, namespace: str, query: str) -> NamedDefinitions:
        return NamedDefinitions(
            "complete", [arr], {arr.memory_key: ["annual recurring revenue", "ARR"]}
        )

    async def resolve(input: KnowledgeSearchInput) -> Any:
        return knowledge_search.SearchRequest(input, ("team",), ())

    async def prepare(org: str, namespaces: list[str], *, counts_left_out: bool = False) -> None:
        return None

    async def run(request: Any, plan: Any) -> Any:
        return SimpleNamespace(output=found, proofs=None, discard=lambda: discarded.append(True))

    monkeypatch.setattr(knowledge_search, "_ordinary_search", ordinary_search)
    monkeypatch.setattr(glossary_search, "compared_namespaces", compared)
    monkeypatch.setattr(glossary_search, "named_definitions", named)
    monkeypatch.setattr(glossary_search, "resolve_search", resolve)
    monkeypatch.setattr(glossary_search, "prepare", prepare)
    monkeypatch.setattr(glossary_search, "run_checked_search", run)
    answer = await knowledge_search.handle_knowledge_search(
        _input(query="what is our ARR", glossary=True, coverage="full")
    )
    assert [h.source_uri for h in answer.results] == (["glossary-doc"] if served or held else [])
    assert answer.coverage is not None
    assert answer.coverage.source_withheld == [handbook]
    noted = (answer.coverage.rechecked, answer.coverage.recheck_unavailable)
    assert noted == ((1, ["r1"]) if served else (None, []))
    assert discarded == ([] if served else [True])  # its proofs and notes go back
    assert ordinary._coverage_notes.recheck_unavailable == []
