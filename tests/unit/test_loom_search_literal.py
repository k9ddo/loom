"""`search.query` under a literal filter (`contains`, `contains_whole`, `match: "all"`,
`uri_prefix`): the knowledge search applies every one, the conversation search
`contains` alone, and a section that cannot apply one the request sets is skipped as
`filtered_out`, so no hit lacking the literal is served. The similarity floor never
leaves a literal match out, and `min_similarity` replaces the deployment's floor."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

import server.memory.app.loom_search.fanout as fanout
from server.core.errors import PastTimeUnsupportedError, TooManyTokensError
from server.core.read_envelope import Coverage, finish_coverage
from server.knowledge.api.models_conversations import ConversationSearchInput
from server.knowledge.api.models_knowledge import (
    KnowledgeSearchInput,
    KnowledgeSearchOutput,
    _SearchHit,
)
from server.knowledge.app import gaps as gaps_app
from server.knowledge.app import knowledge_search, repo_docs, source_access
from server.memory.api.models_loom_search import SearchInput
from server.memory.app.loom_search import handler
from server.memory.app.loom_search import plan as loom_plan
from server.memory.app.loom_search.sections import SectionResult, plan_filters
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from server.transport import mcp_op
from server.transport.arg_check import ignored_block
from tests.fixtures.read_surface import WHOLE_ID_NEEDLE
from tests.unit._search_plan import NO_DEADLINE, plan_of, search_plan, turns_found

HOME = "team"
# The sections a request with each literal filter serves; every other one is skipped.
FILTERS: list[tuple[dict[str, Any], set[str]]] = [
    ({"contains": WHOLE_ID_NEEDLE}, {"knowledge", "conversations"}),
    ({"contains": WHOLE_ID_NEEDLE, "contains_whole": True}, {"knowledge"}),
    ({"match": "all"}, {"knowledge"}),
    ({"uri_prefix": ["docs/"]}, {"knowledge"}),
]


def _doc(uri: str, similarity: float, *matched: str) -> _SearchHit:
    return _SearchHit(
        source_uri=uri,
        chunk_idx=0,
        content=f"text of {uri}",
        tags=[],
        distance=1.0 - similarity,
        similarity=similarity,
        namespace=HOME,
        matched_by=list(matched),
        score=similarity,
    )


@pytest.fixture
def legs(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The fan-out over stand-ins: the knowledge search records its input in
    `legs["knowledge"]` and answers `legs["documents"]`, the conversation search records
    its input in `legs["conversations"]`, and the memory, profile and tracker searches
    fail the test when run."""
    legs: dict[str, Any] = {"knowledge": [], "conversations": [], "documents": []}

    def unrun(name: str) -> Any:
        async def leg(*_a: Any, **_k: Any) -> Any:
            raise AssertionError(f"the {name} section ran under a literal filter")

        return leg

    async def resolve(inp: Any) -> knowledge_search.SearchRequest:
        legs["knowledge"].append(inp)
        return knowledge_search.SearchRequest(inp.model_copy(deep=True), (inp.namespace,), ())

    async def prepare(
        org: str, _ns: Any, *, keeps_stale: bool = False, counts_left_out: bool = False
    ) -> Any:
        return source_access.ReadPlan(org, keeps_stale=keeps_stale)

    async def knowledge(_request: Any, _plan: Any) -> knowledge_search.CheckedSearch:
        output = KnowledgeSearchOutput(results=list(legs["documents"]), embedding_model="fake")
        return knowledge_search.CheckedSearch(output, None, SimpleNamespace(marked=False), [], 0)

    async def namespaces(_org: str, namespace: str, *_a: Any) -> tuple[list[str], list[str]]:
        return [namespace], []

    async def conversations(inp: ConversationSearchInput, **_: Any) -> Any:
        legs["conversations"].append(inp)
        return turns_found()

    async def all_hits(hits: Any, *_a: Any) -> Any:
        return hits

    monkeypatch.setattr(knowledge_search, "resolve_search", resolve)
    monkeypatch.setattr(knowledge_search, "run_checked_search", knowledge)
    monkeypatch.setattr("server.memory.app.loom_search.plan.prepare", prepare)
    monkeypatch.setattr("server.auth.fanout.namespaces_to_search", namespaces)
    monkeypatch.setattr(fanout, "memory_with_repo_decisions", unrun("memory"))
    monkeypatch.setattr(fanout, "search_profile", unrun("profile"))
    monkeypatch.setattr(fanout, "tracker_leg", unrun("tracker"))
    monkeypatch.setattr(fanout, "served_hits", all_hits)
    monkeypatch.setattr(fanout, "request_scope", lambda: SimpleNamespace(narrowed=False))
    monkeypatch.setattr(
        "server.knowledge.app.conversations.handle_conversation_search", conversations
    )
    return legs


def _searched(**fields: Any) -> tuple[dict[str, Any], Coverage]:
    async def run() -> tuple[dict[str, Any], Coverage]:
        plan = await search_plan(
            org="acme",
            namespace=HOME,
            query=f"why does {WHOLE_ID_NEEDLE} fail",
            namespace_scope="this",
            **fields,
        )
        return await fanout.search_sections(plan, NO_DEADLINE)

    return asyncio.run(run())


@pytest.mark.parametrize(("fields", "served"), FILTERS)
def test_a_section_that_cannot_apply_a_filter_is_skipped(
    legs: dict[str, Any], fields: dict[str, Any], served: set[str]
) -> None:
    """Fails when a section that cannot apply the request's literal filter runs and
    serves hits lacking the literal, when one that can is skipped, or when the skipped
    sections leave the answer incomplete."""
    _payload, cov = _searched(**fields)
    states = {leg.leg: (leg.state, leg.reason) for leg in cov.legs}
    for name, state in states.items():
        expected = ("searched", None) if name in served else ("skipped", "filtered_out")
        assert state == expected, name
    assert {"memory", "knowledge", "profile", "conversations"} <= set(states)
    assert finish_coverage(cov, empty=True, view="full").complete
    assert bool(legs["conversations"]) is ("conversations" in served)


def test_the_knowledge_search_applies_every_literal_field(legs: dict[str, Any]) -> None:
    """Fails when the knowledge search is sent the request without one of its literal
    fields, which would serve documents lacking the literal."""
    fields = {
        "contains": WHOLE_ID_NEEDLE,
        "contains_whole": True,
        "match": "all",
        "uri_prefix": ["docs/", "docs/"],
        "literal": "auto",
    }
    _searched(**fields)
    (asked,) = legs["knowledge"]
    assert (asked.contains, asked.contains_whole, asked.match) == (WHOLE_ID_NEEDLE, True, "all")
    assert (asked.uri_prefix, asked.literal) == (["docs/"], "auto")


async def test_the_repository_documents_take_every_literal_field(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the scoped repository's documents are searched without one of the
    literal fields, which would merge documents lacking the literal into a filtered
    knowledge section."""
    asked: list[KnowledgeSearchInput] = []

    async def resolve_search(inp: KnowledgeSearchInput) -> Any:
        asked.append(inp)
        return SimpleNamespace(namespaces=(inp.namespace,))

    monkeypatch.setattr(knowledge_search, "resolve_search", resolve_search)
    request = SearchInput(
        org="acme",
        namespace=HOME,
        query=f"why does {WHOLE_ID_NEEDLE} fail",
        contains=WHOLE_ID_NEEDLE,
        contains_whole=True,
        match="all",
        uri_prefix=["docs/"],
        literal="auto",
    )
    await repo_docs.resolve_repo_search(
        loom_plan._knowledge_input(request, "this"), repo_namespace="code-kj"
    )

    def literal_fields(inp: KnowledgeSearchInput) -> tuple[Any, ...]:
        return (inp.contains, inp.contains_whole, inp.match, inp.uri_prefix, inp.literal)

    assert [(i.namespace, literal_fields(i)) for i in asked] == [
        (ns, (WHOLE_ID_NEEDLE, True, "all", ["docs/"], "auto")) for ns in (HOME, "code-kj")
    ]


def test_the_help_row_names_the_floor_and_its_hidden_field() -> None:
    """Fails when an agent reading `search.query`'s `loom_op` help row cannot learn that
    hits under the similarity floor are counted, or which hidden field serves them."""
    row = mcp_op._row(OPERATIONS_BY_NAME["search.query"])
    assert "min_similarity" in row["optional"]
    assert "trimmed.below_floor" in row["purpose"]


def test_no_filter_skips_no_section() -> None:
    """Fails when `contains_whole` without `contains`, or the defaults, count as a filter."""
    base = {"org": "acme", "namespace": HOME, "query": "deploy"}
    assert plan_filters(SearchInput(**base)) == frozenset()
    assert plan_filters(SearchInput(**base, contains_whole=True)) == frozenset()
    assert plan_filters(SearchInput(**base, contains=" ")) == frozenset()


def test_the_floor_never_leaves_a_literal_match_out(legs: dict[str, Any]) -> None:
    """A literal match far from the query's meaning is served under the floor, and a hit
    the floor leaves out is counted: fails when the floor drops a literal match, or keeps
    a far hit no literal found."""
    legs["documents"] = [_doc("lit", 0.05, "literal"), _doc("far", 0.05, "meaning")]
    payload, cov = _searched()
    assert [h["source_uri"] for h in payload["knowledge"]["results"]] == ["lit"]
    assert payload["knowledge"][fanout.BELOW_FLOOR_DROPPED] == 1
    assert cov.trimmed.get("below_floor") == 1


@pytest.mark.parametrize(
    ("literal", "kept"),
    [("off", ["lit", "near"]), ("auto", ["lit", "words", "key", "near"])],
)
def test_auto_also_keeps_the_word_and_key_matches(literal: str, kept: list[str]) -> None:
    """Fails when `literal: "off"` keeps a far word or key match the floor left out
    before, or `auto` leaves out a match its words or a key found."""
    knowledge = {
        "results": [
            _doc("lit", 0.1, "literal").model_dump(),
            _doc("words", 0.1, "words", "meaning").model_dump(),
            _doc("key", 0.1, "key").model_dump(),
            _doc("far", 0.1, "meaning").model_dump(),
            _doc("near", 0.6, "meaning").model_dump(),
        ]
    }
    section, dropped = fanout.knowledge_above_floor(knowledge, 0.3, literal=literal)  # type: ignore[arg-type]
    assert [h["source_uri"] for h in section["results"]] == kept
    assert dropped == 5 - len(kept)


@pytest.mark.parametrize(
    ("served", "literal"), [(["lit", "far"], "first"), (["far"], "none"), ([], "none")]
)
def test_the_documents_leg_names_the_literal_of_the_hit_served_first(
    served: list[str], literal: str
) -> None:
    """The answer-first rules may withhold the literal match the search ranked first:
    fails when the leg says a literal match leads an answer that does not serve it, or
    says none leads one it leads."""
    leg = knowledge_search.knowledge_leg(None, [], sources_unread=False)
    result = SectionResult("knowledge", {}, leg, literal="ran")
    hits = {"lit": _doc("lit", 0.9, "literal", "meaning"), "far": _doc("far", 0.5, "meaning")}
    payload = {"knowledge": {"results": [hits[uri].model_dump() for uri in served]}}
    (knowledge,) = fanout._coverage([result], payload, {}).legs
    assert (knowledge.literal, knowledge.hits) == (literal, len(served))


def test_min_similarity_replaces_the_deployment_floor(legs: dict[str, Any]) -> None:
    """Fails when `min_similarity` is not the floor the knowledge section applies, or 0
    leaves a hit out."""
    legs["documents"] = [_doc("far", 0.05, "meaning"), _doc("mid", 0.5, "meaning")]
    payload, _ = _searched(min_similarity=0.0)
    assert [h["source_uri"] for h in payload["knowledge"]["results"]] == ["far", "mid"]
    payload, _ = _searched(min_similarity=0.9)
    assert payload["knowledge"]["results"] == []
    assert payload["knowledge"][fanout.BELOW_FLOOR_DROPPED] == 2
    plan = asyncio.run(search_plan(org="acme", namespace=HOME, query="deploy"))
    assert plan.min_similarity == settings.mcp_loom_search_knowledge_min_similarity


def test_a_literal_filter_runs_no_tracker_discovery() -> None:
    """Fails when the tracker namespaces are discovered for a section the filter skips."""
    plan = asyncio.run(
        search_plan(
            org="acme",
            namespace=HOME,
            query="deploy",
            contains="x",
            tracker_plan=AssertionError("the tracker namespaces were discovered"),
        )
    )
    assert plan.tracker is None


def test_match_all_over_too_many_words_is_refused_before_any_read() -> None:
    """Fails when a `match: "all"` query the knowledge search would refuse reaches the
    sections, where its refusal would read as a failed section."""
    words = " ".join(f"word{i:02d}" for i in range(33))
    with pytest.raises(TooManyTokensError):
        asyncio.run(
            handler.handle_search(SearchInput(org="o", namespace="n", query=words, match="all"))
        )


@pytest.mark.parametrize("fields", [f for f, _ in FILTERS if "contains_whole" not in f])
def test_a_literal_filter_is_refused_beside_a_time_field(fields: dict[str, Any]) -> None:
    """Fails when a search at another time, which reads the memory section alone, serves
    hits lacking the literal."""
    asked = SearchInput(
        org="o",
        namespace="n",
        query="deploy",
        known_as_of="2026-01-01T00:00:00Z",  # type: ignore[arg-type]
        namespace_scope="this",
        **fields,
    )
    with pytest.raises(PastTimeUnsupportedError):
        asyncio.run(handler.handle_search(asked))


def test_a_filtered_search_that_finds_nothing_records_no_gap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an empty answer under a literal filter is recorded as an unanswered
    question: the filter, not the namespace, left it empty."""
    misses: list[dict[str, Any]] = []
    monkeypatch.setattr(settings, "knowledge_gaps_enabled", True)
    monkeypatch.setattr(gaps_app, "reads_whole_namespace", lambda: True)
    monkeypatch.setattr(gaps_app, "record_miss", lambda **kw: misses.append(kw))
    empty: dict[str, Any] = {
        "memory": {
            "results": [],
            "abstain": True,
            "retrieval_risk": "abstain",
            "term_leg": "empty",
        },
        **{name: {"results": []} for name in ("knowledge", "profile", "conversations")},
    }

    def record(**extra: Any) -> None:
        q = SearchInput(org="o", namespace="ns", query="what is arr", **extra)
        handler._record_gap_miss(plan_of(q), empty, Coverage(complete=True, summary=""))

    for fields, _ in FILTERS:
        record(**fields)
    assert misses == []
    record()  # the same empty answer without a filter is a gap
    assert [m["op"] for m in misses] == ["search.query"]


def test_the_removed_phrase_is_named_with_its_replacement() -> None:
    """Fails when a caller that still sends `phrase` is served without being told that
    no filter applied, or without the field that replaced it."""
    block = ignored_block(
        OPERATIONS_BY_NAME["search.query"],
        {"org": "o", "namespace": "n", "query": "deploy", "phrase": "ECONNRESET"},
    )
    assert block == {"ignored_args": ["phrase"], "did_you_mean": {"phrase": "contains"}}
