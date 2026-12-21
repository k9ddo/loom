"""Unified search names an issue once: a general tracker row whose link a served
knowledge hit carries is dropped and counted, and the knowledge hit stays. A tracker leg
that times out leaves every knowledge hit; one that fails is left out and named in
`degraded`."""

from __future__ import annotations

import asyncio
from copy import deepcopy
from types import SimpleNamespace
from typing import Any

import pytest

from server.knowledge.api.models_conversations import ConversationSearchOutput
from server.knowledge.api.models_knowledge import KnowledgeSearchOutput, _SearchHit
from server.knowledge.app import catalog_section, knowledge_search, source_access
from server.memory.api.models_search import MemorySearchOutput
from server.memory.app.loom_search import fanout, tracker_leg
from server.memory.app.loom_search.answer_first import Lead
from server.observability import degradations
from server.tracker.api.models import TrackerSimilarOutput
from tests.unit._search_plan import NO_DEADLINE, search_plan, turns_found

ISSUE = "https://tracker.example.test/acme/widgets/issues/7"
OTHER = "https://tracker.example.test/acme/widgets/issues/8"


def _row(number: int, url: str) -> dict[str, Any]:
    return {
        "namespace": "tracker-one",
        "kind": "issue",
        "number": number,
        "state": "open",
        "score": 1.0 / number,
        "title": f"Issue {number}",
        "url": url,
    }


def _tracker(*rows: dict[str, Any]) -> dict[str, Any]:
    return {
        "mode": "search",
        "namespaces": ["tracker-one"],
        "namespace_limit": 8,
        "results": list(rows),
    }


def _knowledge(*links: str | None) -> dict[str, Any]:
    return {
        "results": [
            {"source_uri": f"doc-{i}", "content": f"passage {i}", "source_link": link}
            for i, link in enumerate(links)
        ]
    }


def test_a_tracker_row_with_a_kept_knowledge_hits_link_is_dropped() -> None:
    # Fails when the same issue answers as a tracker row and as a knowledge hit.
    section = fanout.drop_documented_issues(
        _tracker(_row(7, ISSUE), _row(8, OTHER)), _knowledge(ISSUE)
    )
    assert [row["number"] for row in section["results"]] == [8]


def test_the_knowledge_hit_stays() -> None:
    # Fails when the rule edits the section that carries the passage.
    knowledge = _knowledge(ISSUE, None)
    before = deepcopy(knowledge)
    fanout.drop_documented_issues(_tracker(_row(7, ISSUE)), knowledge)
    assert knowledge == before


def test_rows_with_another_link_or_none_stay() -> None:
    # Fails when a row is dropped for anything but an equal link: a hit with no link
    # and a row with no url name no address to compare.
    tracker = _tracker(_row(8, OTHER), _row(9, ""))
    before = deepcopy(tracker)
    assert fanout.drop_documented_issues(tracker, _knowledge(ISSUE, None, "")) == before
    assert fanout.drop_documented_issues(tracker, _knowledge(None)) is tracker
    assert tracker == before


def test_a_duplicate_check_section_is_untouched() -> None:
    # Fails when a dropped row changes the answer to "is this issue already reported".
    verdict = {
        "verdict": "duplicate_of",
        "namespaces": ["tracker-one"],
        "results": [{"number": 7, "title": "Issue 7", "url": ISSUE, "confidence": 0.9}],
        "nearest": [{"number": 8, "title": "Issue 8"}],
    }
    before = deepcopy(verdict)
    assert fanout.drop_documented_issues(verdict, _knowledge(ISSUE)) is verdict
    assert verdict == before


def test_the_count_is_reported_and_the_section_is_not_refilled() -> None:
    # Fails when the count is wrong, a section with nothing dropped gains the field,
    # or the rows that remain are reordered or changed.
    rows = [_row(7, ISSUE), _row(8, OTHER), _row(9, ISSUE + "#issuecomment-3")]
    tracker = _tracker(*rows)
    section = fanout.drop_documented_issues(tracker, _knowledge(ISSUE))
    assert section == {**_tracker(rows[1]), "duplicate_dropped": 2}
    assert tracker["results"] == rows, "the leg's own section is not edited"
    assert "duplicate_dropped" not in fanout.drop_documented_issues(
        tracker, _knowledge(OTHER + "9")
    )
    emptied = fanout.drop_documented_issues(_tracker(rows[0]), _knowledge(ISSUE))
    assert emptied["results"] == [] and emptied["duplicate_dropped"] == 1
    assert tracker_leg.tracker_text_lines(emptied) == [], "no heading over no row"


@pytest.mark.parametrize(
    ("row_url", "hit_link", "same"),
    [
        (ISSUE + "#issuecomment-3", ISSUE, True),
        (ISSUE, ISSUE + "#top", True),
        (ISSUE + "/", ISSUE, True),
        (ISSUE, ISSUE + "/#top", True),
        (ISSUE + "/?tab=timeline", ISSUE + "?tab=timeline#x", True),
        (ISSUE + "?tab=timeline", ISSUE, False),
        (ISSUE + "0", ISSUE, False),
        (ISSUE + "/comments", ISSUE, False),
        ("https://[not-a-host/issues/7", "https://[not-a-host/issues/7", False),
    ],
)
def test_links_compare_without_a_fragment_or_a_trailing_slash(
    row_url: str, hit_link: str, same: bool
) -> None:
    # Fails when a comment anchor or a trailing slash hides the same issue, when a
    # prefix or another query passes for it, or when a link that does not parse raises.
    section = fanout.drop_documented_issues(_tracker(_row(7, row_url)), _knowledge(hit_link))
    assert section.get("duplicate_dropped", 0) == (1 if same else 0)
    assert len(section["results"]) == (0 if same else 1)


def _hit(i: int, link: str | None) -> _SearchHit:
    return _SearchHit(
        source_uri=f"doc-{i}",
        content=f"passage {i}",
        chunk_idx=0,
        tags=[],
        distance=0.1,
        similarity=0.9,
        score=0.9 - i / 100,
        namespace="home",
        title=f"Document {i}",
        source_link=link,
    )


def _install(monkeypatch: pytest.MonkeyPatch, links: list[str | None]) -> None:
    """The fan-out over fakes: a knowledge leg serving one hit per link, the other
    sections empty, and the tracker leg as it runs."""

    async def resolve(inp: Any) -> knowledge_search.SearchRequest:
        return knowledge_search.SearchRequest(inp.model_copy(deep=True), (inp.namespace,), ())

    async def prepare(
        org: str, namespaces: Any, *, keeps_stale: bool = False
    ) -> source_access.ReadPlan:
        return source_access.ReadPlan(org, keeps_stale=keeps_stale)

    async def leaf(request: Any, plan: Any) -> knowledge_search.CheckedSearch:
        output = KnowledgeSearchOutput(
            results=[_hit(i, link) for i, link in enumerate(links)], embedding_model="fake"
        )
        return knowledge_search.CheckedSearch(output, None, SimpleNamespace(marked=False), [], 0)

    async def memory(*_args: Any, **_kwargs: Any) -> MemorySearchOutput:
        return MemorySearchOutput(results=[], embedding_model="fake")

    async def namespaces(org: str, namespace: str, *_args: Any) -> tuple[list[str], list[str]]:
        return [namespace], []

    async def profile(*_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        return []

    async def conversations(*_args: Any, **_kwargs: Any) -> ConversationSearchOutput:
        return turns_found()

    async def catalog(*_args: Any, **_kwargs: Any) -> tuple[list[Any], None]:
        return [], None

    monkeypatch.setattr(knowledge_search, "resolve_search", resolve)
    monkeypatch.setattr(catalog_section, "search", catalog)
    monkeypatch.setattr(knowledge_search, "run_checked_search", leaf)
    monkeypatch.setattr("server.memory.app.loom_search.plan.prepare", prepare)
    monkeypatch.setattr("server.auth.fanout.namespaces_to_search", namespaces)
    monkeypatch.setattr(fanout, "memory_with_repo_decisions", memory)
    monkeypatch.setattr(fanout, "search_profile", profile)
    monkeypatch.setattr(fanout, "_conversation_leg", conversations)
    monkeypatch.setattr(fanout, "request_scope", lambda: SimpleNamespace(narrowed=False))


async def _search(plan: tracker_leg.TrackerSearchPlan | None, top_k: int = 5) -> dict[str, Any]:
    payload, _ = await fanout.search_sections(
        await search_plan(
            org="acme",
            namespace="home",
            agent="reader",
            query="widget retention",
            top_k=top_k,
            tags=[],
            kinds_first=[],
            namespace_scope="this",
            recipe="",
            bodies="excerpt",
            page="",
            explain=False,
            repo_namespace="",
            tracker_plan=plan,
        ),
        NO_DEADLINE,
    )
    return payload


def _plan(timeout_s: float) -> tracker_leg.TrackerSearchPlan:
    deadline = asyncio.get_running_loop().time() + timeout_s
    return tracker_leg.TrackerSearchPlan("acme", ("tracker-one",), deadline, 8)


async def test_the_fan_out_names_an_issue_once(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fails when the fan-out serves the tracker row of an issue its knowledge section
    # already answers with, or loses that knowledge hit.
    _install(monkeypatch, [ISSUE + "/", None])

    async def similar(_input: Any) -> TrackerSimilarOutput:
        return TrackerSimilarOutput(items=[_row(7, ISSUE + "#issuecomment-3"), _row(8, OTHER)])

    monkeypatch.setattr("server.tracker.app.similar.similar_in_namespace", similar)
    payload = await _search(_plan(30.0))
    assert [row["number"] for row in payload["tracker"]["results"]] == [8]
    assert payload["tracker"]["duplicate_dropped"] == 1
    assert [hit["source_link"] for hit in payload["knowledge"]["results"]] == [ISSUE + "/", None]


async def test_a_withheld_knowledge_hit_drops_no_tracker_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a row is dropped for a knowledge hit the answer does not serve: the
    # issue would then be named nowhere.
    _install(monkeypatch, [ISSUE])

    async def similar(_input: Any) -> TrackerSimilarOutput:
        return TrackerSimilarOutput(items=[_row(7, ISSUE)])

    def withhold(payload: dict[str, Any], *_args: Any, **_kwargs: Any) -> Lead:
        payload["knowledge"]["results"] = []
        return Lead()

    monkeypatch.setattr("server.tracker.app.similar.similar_in_namespace", similar)
    monkeypatch.setattr(fanout, "answer_first", withhold)
    payload = await _search(_plan(30.0))
    assert [row["number"] for row in payload["tracker"]["results"]] == [7]
    assert "duplicate_dropped" not in payload["tracker"]


async def test_a_tracker_leg_that_times_out_leaves_every_knowledge_hit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a tracker search that never answers costs a knowledge hit or adds a
    # tracker section: a full page of hits, every one carrying a tracker link.
    links: list[str | None] = [f"{ISSUE}{i}" for i in range(100)]
    _install(monkeypatch, links)
    cancelled = asyncio.Event()

    async def never(_input: Any) -> TrackerSimilarOutput:
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
        return TrackerSimilarOutput()

    monkeypatch.setattr("server.tracker.app.similar.similar_in_namespace", never)
    # The deadline is taken before the fan-out starts, so it leaves the legs time to
    # start: the tracker search is then cancelled while it waits, not skipped.
    payload = await _search(_plan(0.5), top_k=100)
    assert cancelled.is_set()
    assert "tracker" not in payload
    assert [hit["source_link"] for hit in payload["knowledge"]["results"]] == links
    # A deadline that passed before the leg started reads no tracker either.
    payload = await _search(_plan(-1.0), top_k=100)
    assert "tracker" not in payload
    assert [hit["source_link"] for hit in payload["knowledge"]["results"]] == links


async def test_a_failed_tracker_leg_is_left_out_and_named_in_degraded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a tracker search that raised adds a `tracker` section or an `error` under
    # any section, or is not named in `degraded`: a caller could not tell it from no match.
    _install(monkeypatch, [])

    async def down(_input: Any) -> TrackerSimilarOutput:
        raise RuntimeError("the tracker store did not answer")

    monkeypatch.setattr("server.tracker.app.similar.similar_in_namespace", down)
    with degradations.unit():
        payload = await _search(_plan(30.0))
        assert degradations.current() == ["loom_search: tracker_dropped (RuntimeError)"]
    assert "tracker" not in payload
    for section in ("memory", "knowledge", "profile", "conversations"):
        assert "error" not in payload[section], section
