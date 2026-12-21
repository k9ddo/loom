"""`glossary` on knowledge.search without a server: the two refusals, their codes and
fixes, the share of `top_k` the glossary may add, the checks on `glossary_namespaces`,
and the ordinary answer when a namespace could not be matched in full."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import ValidationError

from server.core import errors
from server.knowledge.api.models_knowledge import KnowledgeSearchInput, KnowledgeSearchOutput
from server.knowledge.app import glossary_search
from server.knowledge.app.glossary_search import glossary_room
from server.knowledge.domain.search_order import check_glossary
from server.memory.app.search.term_leg import NamedDefinitions
from server.memory.domain.definition_check import SharedDefinition
from server.memory.domain.definitions import Name
from server.settings import settings


@pytest.mark.parametrize(
    ("search_mode", "order", "refusal", "fix"),
    [
        ("semantic", "relevance", errors.GlossaryNeedsLexicalError, "Set search_mode"),
        ("lexical", "recent", errors.GlossaryOrderRecentError, "Set order"),
    ],
)
def test_glossary_is_refused_where_it_cannot_add_a_passage(
    search_mode: str, order: str, refusal: type[errors.ValidationError], fix: str
) -> None:
    with pytest.raises(refusal) as refused:
        check_glossary(search_mode=search_mode, order=order)
    assert refused.value.status_code == 422
    assert str(refused.value).startswith(fix)


@pytest.mark.parametrize("search_mode", ["hybrid", "lexical"])
def test_glossary_is_served_in_a_mode_with_a_lexical_leg(search_mode: str) -> None:
    check_glossary(search_mode=search_mode, order="relevance")


@pytest.mark.parametrize(("top_k", "room"), [(1, 1), (4, 1), (7, 1), (8, 2), (100, 25)])
def test_the_glossary_adds_a_quarter_of_top_k_and_at_least_one(top_k: int, room: int) -> None:
    assert glossary_room(top_k) == room


def _input(**fields: object) -> KnowledgeSearchInput:
    return KnowledgeSearchInput.model_validate(
        {"org": "o", "namespace": "n", "query": "q", **fields}
    )


def test_at_most_eight_glossary_namespaces_are_compared() -> None:
    eight = [f"ns-{i}" for i in range(8)]
    assert _input(glossary=True, glossary_namespaces=eight).glossary_namespaces == eight
    with pytest.raises(ValidationError, match="at most 8"):
        _input(glossary=True, glossary_namespaces=[*eight, "ns-8"])


def test_glossary_namespaces_without_glossary_are_refused() -> None:
    with pytest.raises(ValidationError, match="glossary_namespaces needs glossary"):
        _input(glossary_namespaces=["n"])


ARR = {"term": "annual recurring revenue", "aliases": ["ARR", "bookings"], "body": "Yearly."}


def _definition(key: str, value: Any, sha: str) -> SharedDefinition:
    return SharedDefinition(key, value, ("o", "n"), datetime.now(UTC), "event-1", 1, sha * 64)


def _named_arr(kept: list[str]) -> NamedDefinitions:
    """ARR's definition as the term leg serves it, holding `kept` of its names."""
    d = _definition("definition/arr", ARR, "a")
    return NamedDefinitions("complete", [d], {d.memory_key: kept})


def _hit(uri: str, *, lexical: float = 0.0, name: str = "") -> Any:
    from server.knowledge.api.models_knowledge import _SearchHit

    return _SearchHit(
        source_uri=uri,
        chunk_idx=0,
        content=uri,
        tags=[],
        distance=0.5,
        similarity=0.5,
        lexical_score=lexical,
        glossary_name=name,
    )


def _ordinary() -> Any:
    async def search(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
        return KnowledgeSearchOutput(results=[], embedding_model="fake")

    return search


@pytest.fixture
def searched(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """The names each extra pass searched; the pass itself adds nothing."""
    passes: list[list[str]] = []

    async def compared(input: KnowledgeSearchInput) -> list[str]:
        return input.glossary_namespaces or [input.namespace]

    async def added(input: Any, output: Any, names: list[str], room: int) -> tuple[list[Any], None]:
        passes.append(names)
        return [], None

    monkeypatch.setattr(glossary_search, "compared_namespaces", compared)
    monkeypatch.setattr(glossary_search, "_added", added)
    monkeypatch.setattr(settings, "memory_term_leg_wait_ms", 20)
    return passes


@pytest.mark.parametrize("limit", ["capped", "timed_out", "slow", "failed"])
async def test_a_namespace_matched_in_part_leaves_the_ordinary_answer(
    limit: str, searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a namespace past the definitions ceiling, the matching budget or the
    wait, or one whose read fails, lets a pass run, fails the search, or is not named in
    the status; a namespace that matched the definition beside it does not lift the
    limit."""

    async def named(org: str, namespace: str, query: str) -> NamedDefinitions:
        if namespace == "full":
            return _named_arr(["annual recurring revenue", "ARR"])
        if limit == "slow":
            await asyncio.sleep(1)
        if limit == "failed":
            raise RuntimeError("shared read failed")
        return NamedDefinitions(limit)  # type: ignore[arg-type]

    monkeypatch.setattr(glossary_search, "named_definitions", named)
    input = _input(query="what is our ARR", glossary=True, glossary_namespaces=["full", "part"])
    got: Any = await glossary_search.search(input, _ordinary())
    assert got.results == [] and searched == []
    status = "timed_out" if limit == "slow" else limit
    assert got.glossary.model_dump() == {"status": status, "definitions": []}


async def test_matching_runs_while_the_ordinary_search_does(
    searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the definitions are read only after the ordinary search."""

    matched = asyncio.Event()

    async def named(org: str, namespace: str, query: str) -> NamedDefinitions:
        matched.set()
        return _named_arr(["annual recurring revenue", "ARR"])

    async def ordinary(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
        # Returns only once the match has run: it times out if matching waits for it.
        await asyncio.wait_for(matched.wait(), 1)
        return KnowledgeSearchOutput(results=[], embedding_model="fake")

    monkeypatch.setattr(glossary_search, "named_definitions", named)
    input = _input(query="what is our ARR", glossary=True)
    got: Any = await glossary_search.search(input, ordinary)
    assert got.glossary.status == "expanded"
    assert searched == [["annual recurring revenue"]]


def test_the_names_searched_are_those_the_query_lacks_and_the_index_holds() -> None:
    names = ["annual recurring revenue", "ARR", "Annual Recurring Revenue", "AR"]
    # `ARR` is in the query, the second spelling folds onto the first, `AR` is too short
    # for the lexical index.
    assert glossary_search.other_names("what is our ARR", names) == ["annual recurring revenue"]
    # Each name once, in the order first written.
    spelled = ["run rate", "annual recurring revenue", "Run Rate"]
    assert glossary_search.other_names("ARR", spelled) == ["run rate", "annual recurring revenue"]


@pytest.mark.parametrize(
    ("text", "held"),
    [
        ("Our ARR grew.", "ARR"),
        ("Annual Recurring Revenue rose.", "annual recurring revenue"),
        ("The BARRIER held.", None),
        ("Revenue grew in the year.", None),
    ],
)
def test_a_passage_is_added_only_for_a_whole_name(text: str, held: str | None) -> None:
    names = [(n, Name.of(n)) for n in ("ARR", "annual recurring revenue")]
    assert glossary_search.held_name(text, names) == held


async def test_a_failed_pass_over_the_other_names_leaves_the_ordinary_answer(
    searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an error in the pass that searches the other names fails the search."""

    async def named(org: str, namespace: str, query: str) -> NamedDefinitions:
        return _named_arr(["annual recurring revenue", "ARR"])

    async def broken(
        input: Any, output: Any, names: list[str], room: int
    ) -> tuple[list[Any], None]:
        raise RuntimeError("lexical read failed")

    monkeypatch.setattr(glossary_search, "named_definitions", named)
    monkeypatch.setattr(glossary_search, "_added", broken)
    got: Any = await glossary_search.search(
        _input(query="what is our ARR", glossary=True), _ordinary()
    )
    assert got.results == []
    assert got.glossary.model_dump() == {"status": "failed", "definitions": []}


async def test_a_refused_request_reads_no_namespace(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a request the glossary refuses (422) is first checked as a read of each
    compared namespace, which could answer 403 instead."""

    async def compared(input: KnowledgeSearchInput) -> list[str]:
        raise AssertionError("read before the request was checked")

    monkeypatch.setattr(glossary_search, "compared_namespaces", compared)
    with pytest.raises(errors.GlossaryNeedsLexicalError):
        await glossary_search.search(
            _input(glossary=True, search_mode="semantic", glossary_namespaces=["other"]),
            _ordinary(),
        )


async def test_a_failed_ordinary_search_stops_the_matching(
    searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the matching keeps running after the ordinary search failed."""
    stopped = asyncio.Event()

    async def named(org: str, namespace: str, query: str) -> NamedDefinitions:
        try:
            await asyncio.sleep(5)
        finally:
            stopped.set()
        return NamedDefinitions("complete")

    async def failing(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
        await asyncio.sleep(0.01)
        raise RuntimeError("ordinary search failed")

    monkeypatch.setattr(glossary_search, "named_definitions", named)
    with pytest.raises(RuntimeError, match="ordinary search failed"):
        await glossary_search.search(_input(query="ARR", glossary=True), failing)
    await asyncio.wait_for(stopped.wait(), 1)


async def test_a_name_one_namespace_lost_is_not_searched(
    searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the pass searches a name one compared namespace's copy keeps but a
    later definition took from another's."""

    async def named(org: str, namespace: str, query: str) -> NamedDefinitions:
        kept = ["annual recurring revenue", "ARR", "bookings"]
        return _named_arr(kept if namespace == "finance" else kept[:2])

    monkeypatch.setattr(glossary_search, "named_definitions", named)
    input = _input(query="what is our ARR", glossary=True, glossary_namespaces=["finance", "sales"])
    got: Any = await glossary_search.search(input, _ordinary())
    assert got.glossary.status == "expanded"
    assert searched == [["annual recurring revenue"]]


def test_an_ordinary_hit_carries_no_glossary_name() -> None:
    from server.knowledge.api.models_knowledge import _SearchHit

    fields = {"source_uri": "u", "chunk_idx": 0, "content": "c", "tags": [], "distance": 0.5}
    assert "glossary_name" not in _SearchHit(**fields, similarity=0.5).model_dump()
    added = _SearchHit(**fields, similarity=0.5, glossary_name="ARR").model_dump()
    assert added["glossary_name"] == "ARR"


def _page(*hits: Any, missed: bool = False) -> KnowledgeSearchOutput:
    out = KnowledgeSearchOutput(results=list(hits), embedding_model="fake")
    out._query_vec, out._missed = [0.1, 0.2], missed
    return out


def _arr_defined(monkeypatch: pytest.MonkeyPatch) -> None:
    async def named(org: str, namespace: str, query: str) -> NamedDefinitions:
        return _named_arr(["annual recurring revenue", "ARR"])

    monkeypatch.setattr(glossary_search, "named_definitions", named)


def _passes_add(monkeypatch: pytest.MonkeyPatch, *uris: str) -> list[int]:
    """Each pass returns the passages `uris`, cut to the room it is given; the rooms
    asked for are listed."""
    rooms: list[int] = []

    async def added(input: Any, output: Any, names: list[str], room: int) -> tuple[list[Any], None]:
        rooms.append(room)
        return [_hit(u, name="annual recurring revenue") for u in uris][:room], None

    monkeypatch.setattr(glossary_search, "_added", added)
    return rooms


def _served(page: Any) -> list[tuple[str, bool]]:
    return [(h.source_uri, bool(h.glossary_name)) for h in page.results]


async def test_an_added_passage_takes_the_place_of_a_hit_only_the_vector_leg_found(
    searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the answer holds more than `top_k` hits, or when an added passage
    displaces a hit the lexical or exact-key leg matched rather than the lowest-ranked
    hit only the vector leg found."""
    _arr_defined(monkeypatch)
    rooms = _passes_add(monkeypatch, "spelled-1", "spelled-2")
    full = _page(
        _hit("direct-1", lexical=2.0),
        _hit("vector-1"),
        _hit("direct-2", lexical=1.0),
        _hit("vector-2"),
    )
    got: Any = await glossary_search.search(
        _input(query="what is our ARR", glossary=True, top_k=4), lambda _: _async(full)
    )
    assert rooms == [1]  # a quarter of 4
    assert _served(got) == [
        ("direct-1", False),
        ("vector-1", False),
        ("direct-2", False),
        ("spelled-1", True),
    ]


async def test_a_page_full_of_direct_matches_gets_nothing_added(
    searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a passage displaces a hit that matched the query's words, or when the
    pass runs with no room to add to."""
    _arr_defined(monkeypatch)
    rooms = _passes_add(monkeypatch, "spelled-1")
    full = _page(_hit("direct-1", lexical=2.0), _hit("direct-2", lexical=1.0))
    got: Any = await glossary_search.search(
        _input(query="what is our ARR", glossary=True, top_k=2), lambda _: _async(full)
    )
    assert rooms == [] and got.glossary.status == "expanded"
    assert _served(got) == [("direct-1", False), ("direct-2", False)]


async def test_an_empty_slot_is_filled_before_any_hit_is_displaced(
    searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    _arr_defined(monkeypatch)
    _passes_add(monkeypatch, "spelled-1", "spelled-2")
    short = _page(_hit("direct-1", lexical=2.0), _hit("vector-1"))
    got: Any = await glossary_search.search(
        _input(query="what is our ARR", glossary=True, top_k=8), lambda _: _async(short)
    )
    assert _served(got) == [
        ("direct-1", False),
        ("vector-1", False),
        ("spelled-1", True),
        ("spelled-2", True),
    ]


async def _async(value: Any) -> Any:
    return value


@pytest.mark.parametrize(("added", "recorded"), [(("spelled-1",), False), ((), True)])
async def test_a_gap_is_judged_on_the_answer_the_glossary_returns(
    added: tuple[str, ...],
    recorded: bool,
    searched: list[list[str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a query the ordinary hits miss is recorded as a gap although the
    glossary added a passage, or is not recorded when it added none."""
    _arr_defined(monkeypatch)
    _passes_add(monkeypatch, *added)
    misses: list[str] = []
    monkeypatch.setattr(
        glossary_search.gaps_app, "record_miss", lambda **kw: misses.append(kw["query"])
    )
    await glossary_search.search(
        _input(query="what is our ARR", glossary=True), lambda _: _async(_page(missed=True))
    )
    assert misses == (["what is our ARR"] if recorded else [])


async def test_names_one_namespace_defines_differently_are_ambiguous_whatever_the_first(
    searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when two namespaces that agree on the first name the query holds (MRR) but
    define a later one (ARR) differently answer `expanded`, or when the alternatives for
    ARR are not listed."""
    mrr = _definition("definition/mrr", {"term": "MRR", "aliases": []}, "m")
    arr = {
        "home": _definition("definition/arr", ARR, "a"),
        "sales": _definition("definition/arr", {"term": "ARR", "aliases": []}, "b"),
    }

    async def named(org: str, namespace: str, query: str) -> NamedDefinitions:
        d = arr[namespace]
        return NamedDefinitions(
            "complete", [mrr, d], {mrr.memory_key: ["MRR"], d.memory_key: ["ARR"]}
        )

    monkeypatch.setattr(glossary_search, "named_definitions", named)
    input = _input(query="MRR and ARR", glossary=True, glossary_namespaces=["home", "sales"])
    got: Any = await glossary_search.search(input, _ordinary())
    assert got.glossary.status == "ambiguous" and searched == []
    listed = {(d.namespace, d.content_sha256[0]) for d in got.glossary.definitions}
    assert listed == {("home", "a"), ("sales", "b")}


async def test_the_pass_reuses_the_query_vector(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the glossary's pass embeds its own query: it must take the ordinary
    search's vector, so an expanded search calls the embedder once."""
    from server.knowledge.app import knowledge_search

    asked: list[Any] = []

    class Checked:
        output, proofs = _page(), None

        def discard(self) -> None:
            pass

    async def resolve(input: KnowledgeSearchInput) -> Any:
        return knowledge_search.SearchRequest(input=input, namespaces=("n",), skipped=())

    async def prepare(org: str, namespaces: list[str], *, counts_left_out: bool = False) -> Any:
        assert counts_left_out  # the pass's hits are served in the search's answer
        return None

    async def run(request: Any, plan: Any) -> Any:
        asked.append(request)
        return Checked()

    monkeypatch.setattr(glossary_search, "resolve_search", resolve)
    monkeypatch.setattr(glossary_search, "prepare", prepare)
    monkeypatch.setattr(glossary_search, "run_checked_search", run)
    await glossary_search._added(_input(query="ARR"), _page(), ["annual"], 1)
    assert asked[0].query_vec == (0.1, 0.2) and asked[0].gaps is False


async def test_a_search_given_a_vector_does_not_embed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when `_run_search` embeds the query although its request carries one."""
    from server.knowledge.app import knowledge_search
    from server.knowledge.app.source_access import ReadPlan

    class Refusing:
        model_name = "fake"

        async def embed(self, text: str) -> list[float]:
            raise AssertionError("embedded although a vector was given")

    async def nothing(*args: Any, **kwargs: Any) -> list[Any]:
        return []

    monkeypatch.setattr(knowledge_search, "get_embedder", lambda: Refusing())
    monkeypatch.setattr(knowledge_search, "_search_private_first", nothing)
    request = knowledge_search.SearchRequest(
        input=_input(query="annual", search_mode="lexical"),
        namespaces=("n",),
        skipped=(),
        query_vec=(0.1, 0.2),
        gaps=False,
    )
    plan = ReadPlan(org="o")
    checked = await knowledge_search._run_search(request, plan)
    assert checked.output.query_vec == [0.1, 0.2]


async def test_the_code_note_speaks_of_the_hits_served(
    searched: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `code_note` still describes the ordinary page: an added passage that
    names code must bring the note, and dropping the only hit that named code must take
    it away."""
    _arr_defined(monkeypatch)

    async def coded(input: Any, output: Any, names: list[str], room: int) -> tuple[list[Any], None]:
        hit = _hit("spelled-1", name="annual recurring revenue")
        hit.code_state = "changed"
        return [hit], None

    monkeypatch.setattr(glossary_search, "_added", coded)
    plain = _page(_hit("direct-1", lexical=1.0))
    got: Any = await glossary_search.search(
        _input(query="what is our ARR", glossary=True, top_k=4), lambda _: _async(plain)
    )
    assert plain.code_note == "" and got.code_note

    _passes_add(monkeypatch, "spelled-2")
    weak = _hit("vector-1")
    weak.code_state = "changed"
    full = _page(_hit("direct-1", lexical=1.0), weak)
    full.code_note = "stale"
    got = await glossary_search.search(
        _input(query="what is our ARR", glossary=True, top_k=2), lambda _: _async(full)
    )
    assert [h.source_uri for h in got.results] == ["direct-1", "spelled-2"]
    assert got.code_note == ""
