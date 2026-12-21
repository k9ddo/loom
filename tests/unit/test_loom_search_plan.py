"""`build_plan` settles what a `search.query` request reads before any section starts:
the fan-out with its fallback, the tracker preparation and which sections run, capture
consent over every namespace read, and the knowledge scope.

The plan's reads are stood in; each test records what they were asked.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.memory.api.models_loom_search import SearchInput
from server.memory.app.loom_search import plan as loom_plan
from server.memory.app.loom_search.tracker_leg import TrackerSearchPlan
from server.observability import degradations

ORG = "acme"
HOME = "home"
_TRACKER = TrackerSearchPlan(ORG, ("tracker-a",), deadline=math.inf, namespace_limit=1)


@dataclass
class _Asked:
    """What the plan's reads answer, and what they were asked."""

    tracker: TrackerSearchPlan | BaseException | None = None
    narrowed: bool = False
    fanout_error: Exception | None = None
    repo_namespace: str = ""
    trackers: int = 0
    knowledge: list[Any] = field(default_factory=list)
    consent: list[tuple[str, list[str]]] = field(default_factory=list)


@pytest.fixture
def asked(monkeypatch: pytest.MonkeyPatch) -> _Asked:
    from server.auth import fanout as auth_fanout
    from server.knowledge.app.source_access import ReadPlan
    from server.observability import capture_consent

    got = _Asked()

    async def namespaces(org: str, namespace: str, scope: str) -> tuple[list[str], list[str]]:
        if got.fanout_error is not None:
            raise got.fanout_error
        return ([namespace, "team-x"], ["team-y"]) if scope == "all_mine" else ([namespace], [])

    async def repository(_org: str) -> str:
        return got.repo_namespace

    async def tracker(*_args: Any, **_kwargs: Any) -> TrackerSearchPlan | None:
        got.trackers += 1
        if isinstance(got.tracker, BaseException):
            raise got.tracker
        return got.tracker

    async def narrow_to(org: str, namespaces: list[str]) -> None:
        got.consent.append((org, list(namespaces)))

    async def knowledge(
        input: Any, repo_namespace: str, _scope: Any = None
    ) -> tuple[str, ReadPlan]:
        # Recorded with the consent narrowed before it, which the scope must follow.
        got.knowledge.append((input.namespace_scope, repo_namespace, len(got.consent)))
        return "scope", ReadPlan(input.org)

    monkeypatch.setattr(auth_fanout, "namespaces_to_search", namespaces)
    monkeypatch.setattr(loom_plan, "repo_namespace_in_scope", repository)
    monkeypatch.setattr(loom_plan, "prepare_tracker_search", tracker)
    monkeypatch.setattr(loom_plan, "request_scope", lambda: SimpleNamespace(narrowed=got.narrowed))
    monkeypatch.setattr(capture_consent, "narrow_to", narrow_to)
    monkeypatch.setattr(loom_plan, "_prepare_knowledge", knowledge)
    return got


def _input(**fields: Any) -> SearchInput:
    return SearchInput(org=ORG, namespace=HOME, query="deploy day", **fields)


async def test_the_fanout_and_its_unread_names_come_from_one_read(asked: _Asked) -> None:
    """Fails when the plan reads other namespaces than the fan-out gives, loses the
    names it left unread, or narrows consent over fewer namespaces than it reads."""
    asked.repo_namespace = "repo"
    plan = await loom_plan.build_plan(_input())
    assert (plan.namespace_scope, plan.namespaces, plan.namespaces_skipped) == (
        "all_mine",
        (HOME, "team-x"),
        ("team-y",),
    )
    assert plan.repo_namespace == "repo"
    assert asked.consent == [(ORG, [HOME, "team-x", "repo"])]


async def test_an_unresolved_fanout_narrows_to_the_addressed_namespace(
    asked: _Asked,
) -> None:
    """Fails when a fan-out that cannot be resolved widens the search, fails it, or
    leaves `degraded` silent about the narrowing."""
    asked.fanout_error = RuntimeError("the grants read failed")
    degradations.begin()
    plan = await loom_plan.build_plan(_input())
    assert (plan.namespace_scope, plan.namespaces, plan.namespaces_skipped) == ("this", (HOME,), ())
    assert asked.consent == [(ORG, [HOME])]
    assert any("namespaces_unresolved" in note for note in degradations.current())
    # The knowledge scope follows the narrowing.
    assert asked.knowledge == [("this", "", 1)]


async def test_a_caller_with_no_tracker_namespace_has_no_tracker_section(
    asked: _Asked,
) -> None:
    """Fails when the tracker corpus is listed to a caller who reads no tracker
    namespace, so the answer names a leg that does not exist for them."""
    plan = await loom_plan.build_plan(_input())
    assert asked.trackers == 1
    assert plan.sections == {"memory", "knowledge", "profile", "conversations"}
    assert plan.tracker is None


async def test_a_request_without_the_tracker_section_prepares_no_tracker_search(
    asked: _Asked,
) -> None:
    """Fails when a request that leaves the tracker out still runs its discovery, whose
    time comes out of the sections' deadline and whose namespaces narrow consent."""
    asked.tracker = _TRACKER
    plan = await loom_plan.build_plan(_input(sections=["memory"]))
    assert asked.trackers == 0
    assert plan.sections == {"memory"} and plan.tracker is None
    assert asked.consent == [(ORG, [HOME, "team-x"])]
    assert asked.knowledge == []


async def test_a_prepared_tracker_shares_consent_and_a_failed_one_is_kept(
    asked: _Asked,
) -> None:
    """Fails when the tracker's namespaces escape the consent the other sections read
    under, another org's are narrowed under the caller's org, or a failed preparation
    is dropped instead of kept for the tracker section to report."""
    asked.tracker = _TRACKER
    plan = await loom_plan.build_plan(_input(namespace_scope="this"))
    assert plan.tracker is _TRACKER and "tracker" in plan.sections
    assert asked.consent == [(ORG, [HOME, "tracker-a"])]

    asked.consent.clear()
    asked.tracker = TrackerSearchPlan("other-org", ("tracker-b",), math.inf, 1)
    await loom_plan.build_plan(_input(namespace_scope="this"))
    assert asked.consent == [(ORG, [HOME]), ("other-org", ["tracker-b"])]

    asked.tracker = TimeoutError()
    plan = await loom_plan.build_plan(_input(namespace_scope="this"))
    assert plan.tracker is asked.tracker and "tracker" in plan.sections


@pytest.mark.parametrize("why", ["reviewed_only", "narrowed"])
async def test_a_read_the_tracker_cannot_answer_lists_it_unprepared(
    asked: _Asked, why: str
) -> None:
    """Fails when `reviewed_only` or a token scoped below the namespace runs the
    tracker discovery, or drops the section that reports itself skipped."""
    asked.tracker = _TRACKER
    asked.narrowed = why == "narrowed"
    plan = await loom_plan.build_plan(_input(reviewed_only=why == "reviewed_only"))
    assert asked.trackers == 0
    assert "tracker" in plan.sections and plan.tracker is None
    assert plan.narrowed is asked.narrowed


@pytest.mark.parametrize(
    ("fields", "live"),
    [
        ({"live": True}, True),
        ({"live": False}, False),
        ({"live": True, "reviewed_only": True}, False),
        ({"live": True, "since": datetime(2026, 1, 1, tzinfo=UTC)}, False),
        ({"live": True, "page": "next"}, False),
        ({"live": True, "tags": ["deploy"]}, False),
        ({"live": True, "exclude_tags": ["wip"]}, False),
        # The every-tag switch with no tag narrows nothing.
        ({"live": True, "tags_every": True}, True),
    ],
    ids=["asked", "not_asked", "reviewed_only", "window", "page", "tags", "exclude_tags", "every"],
)
async def test_the_live_section_runs_only_for_an_undated_first_page(
    asked: _Asked, fields: dict[str, Any], live: bool
) -> None:
    """Fails when live sources, whose hits carry no date or tag, are asked under a date
    window, tags, excluded tags, a later page or `reviewed_only`, or are not asked when
    the request wants them."""
    plan = await loom_plan.build_plan(_input(**fields))
    assert ("live" in plan.sections) is live


async def test_the_knowledge_scope_is_prepared_after_consent_for_a_section_that_runs(
    asked: _Asked,
) -> None:
    """Fails when the knowledge scope is resolved before consent is narrowed, for a
    request that leaves knowledge out, or under `reviewed_only`, where the section is
    skipped."""
    asked.repo_namespace = "repo"
    plan = await loom_plan.build_plan(_input())
    assert asked.knowledge == [("all_mine", "repo", 1)]
    assert plan.knowledge is not None and plan.knowledge[0] == "scope"

    asked.knowledge.clear()
    for fields in ({"sections": ["memory", "profile"]}, {"reviewed_only": True}):
        assert (await loom_plan.build_plan(_input(**fields))).knowledge is None
    assert asked.knowledge == []
