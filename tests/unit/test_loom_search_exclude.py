"""`search.query`'s `exclude` sends each ref to the section that serves it: a document
hit's ref to the knowledge search, a conversation turn's ref to the conversation
section, any other ref to the memory search as a key; and `dedupe` and
`collapse_documents` reach the knowledge search."""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core.evidence import hit_ref
from server.knowledge.api.models_conversations import _ConversationHit
from server.knowledge.api.models_docset import EXCLUDE_WIRE_MAX
from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.memory.api.models_loom_search import SearchInput
from server.memory.api.models_search import MemorySearchInput
from server.memory.app.loom_search import fanout
from server.memory.app.loom_search import plan as loom_plan
from server.memory.app.loom_search.sections import Seen
from server.settings import Settings
from tests.unit._search_plan import plan_of, search_plan, turns_found

DOC = hit_ref("home", "handbook.md", 0, 1)
TURN = "session:s-1#3"


def _input(**fields: Any) -> SearchInput:
    return SearchInput(org="acme", namespace="home", query="deploy day", **fields)


def _plan(**fields: Any) -> Any:
    input = _input(**fields)
    return dataclasses.replace(plan_of(input), exclude=loom_plan.seen_refs(input.exclude))


def _turn(ref: str) -> _ConversationHit:
    return _ConversationHit(
        ref=ref,
        thread_id="s-1",
        said="user",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        content_excerpt="deploy day",
        match="lexical",
    )


@pytest.mark.parametrize(
    ("refs", "seen"),
    [
        ([], Seen()),
        ([DOC], Seen(documents=(DOC,))),
        ([TURN], Seen(turns=frozenset({TURN}))),
        (["prefs/editor"], Seen(keys=("prefs/editor",))),
        # A doc: prefix without a digest's form is no hit's ref.
        (["doc:handbook"], Seen(keys=("doc:handbook",))),
        (["session:s-1"], Seen(keys=("session:s-1",))),
        ([DOC, TURN, "k", DOC, "k"], Seen((DOC,), frozenset({TURN}), ("k",))),
    ],
    ids=["none", "document", "turn", "key", "doc-word", "no-turn", "mixed-once"],
)
def test_each_ref_goes_to_the_section_that_serves_it(refs: list[str], seen: Seen) -> None:
    # Fails when a document ref reaches the memory search as a key, a turn ref is sent
    # to the knowledge search, or a ref repeated is excluded twice.
    assert loom_plan.seen_refs(refs) == seen


async def test_the_knowledge_search_takes_the_document_refs_and_the_fold_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when the plan sends the knowledge search a ref of another section, or routes
    # the refs once for the plan and otherwise for the knowledge search.
    from server.knowledge.app.source_access import ReadPlan

    asked: list[KnowledgeSearchInput] = []

    async def knowledge(input: KnowledgeSearchInput, repo_namespace: str) -> Any:
        asked.append(input)
        return None, ReadPlan(input.org)

    async def fanned(org: str, namespace: str, scope: str) -> tuple[list[str], list[str]]:
        return [namespace], []

    monkeypatch.setattr(loom_plan, "_prepare_knowledge", knowledge)
    monkeypatch.setattr("server.auth.fanout.namespaces_to_search", fanned)
    plan = await search_plan(
        org="acme",
        namespace="home",
        query="deploy day",
        exclude=[TURN, DOC, "prefs/editor"],
        collapse_documents=True,
    )
    [know] = asked
    assert (know.exclude, know.dedupe, know.collapse_documents) == ([DOC], True, True)
    assert plan.exclude == Seen((DOC,), frozenset({TURN}), ("prefs/editor",))
    plain = loom_plan.knowledge_input(_input(dedupe=False), "this")
    assert (plain.exclude, plain.dedupe, plain.collapse_documents) == ([], False, False)


def test_search_folds_copies_by_default_and_a_knowledge_search_does_not() -> None:
    # A knowledge search answers each hit it ranked unless asked; the unified search
    # serves a passage once.
    assert _input().dedupe is True
    bare = KnowledgeSearchInput(org="acme", namespace="home", query="q")
    assert bare.dedupe is False and bare.exclude == [] and bare.collapse_documents is False


def test_the_memory_search_takes_the_other_refs_as_keys() -> None:
    asked = fanout._memory_input(_plan(exclude=["prefs/editor", DOC, TURN, "a-key"]))
    assert asked.exclude_keys == ["a-key", "prefs/editor"]
    assert fanout._memory_input(_plan()).exclude_keys == []


def test_the_conversation_section_asks_for_a_turn_more_per_excluded_turn() -> None:
    assert fanout._conversation_input(_plan(top_k=5, exclude=[TURN, DOC])).top_k == 6
    assert fanout._conversation_input(_plan(top_k=5)).top_k == 5
    many = [f"session:s-1#{n}" for n in range(1, 31)]
    capped = fanout._conversation_input(_plan(top_k=190, exclude=many))
    assert capped.top_k == fanout.CONVERSATION_TOP_K_MAX


def test_an_excluded_turn_is_left_out_and_the_section_is_cut_at_its_top_k() -> None:
    # Fails when a turn the caller has seen comes back, or the turn asked for in its
    # place is served past the section's page.
    plan = _plan(top_k=2, exclude=[TURN])
    found = turns_found([_turn("session:s-1#1"), _turn(TURN), _turn("session:s-1#4")])
    assert [h.ref for h in fanout._unseen_turns(found, plan).hits] == [
        "session:s-1#1",
        "session:s-1#4",
    ]
    more = turns_found([_turn(f"session:s-1#{n}") for n in (1, 2, 4)])
    assert len(fanout._unseen_turns(more, plan).hits) == 2


def test_without_excluded_turns_the_section_is_served_as_found() -> None:
    found = turns_found([_turn(TURN)])
    assert fanout._unseen_turns(found, _plan(exclude=[DOC])) is found


def test_the_wire_bound_is_the_settings_own() -> None:
    # Fails when a request the setting's highest value allows is refused at the wire, or
    # the wire lets through more than any deployment serves.
    bound = next(
        m.le for m in Settings.model_fields["search_exclude_max"].metadata if hasattr(m, "le")
    )
    assert bound == EXCLUDE_WIRE_MAX
    for model in (SearchInput, KnowledgeSearchInput, MemorySearchInput):
        field = "exclude_keys" if model is MemorySearchInput else "exclude"
        lengths = [
            m.max_length for m in model.model_fields[field].metadata if hasattr(m, "max_length")
        ]
        assert lengths == [EXCLUDE_WIRE_MAX], model.__name__
