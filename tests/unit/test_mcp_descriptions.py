"""The tool texts an agent reads before it serves a meeting or chat decision say to present
an unconfirmed one as a lead and name where the person confirms it: the decision itself
(its Unconfirmed label) or `loom review show <memory_id>`, since a review queue page of
the default window need not hold it. `namespace.register_ontology` names the vocabulary
fields an entry takes, `facts.traverse` says what a closure walks and what it does not,
`namespace.confirm_ontology` says what a confirmation records, and
`namespace.try_ontology` what it shows."""

from __future__ import annotations

import asyncio

import pytest

from server.transport import mcp_tools
from server.transport.mcp_descriptions import (
    ASSISTANT_TOOL_DESCRIPTIONS,
    EMPTY_RESULT_RULE,
    TOOL_DESCRIPTIONS,
    UNCONFIRMED_LEADS,
)
from server.transport.mcp_op import _INSTEAD

SHOW = "loom review show <memory_id>"
LABEL = "Unconfirmed label"


def _search_text() -> str:
    return next(
        t["description"]
        for t in mcp_tools._synthetic_tool_descriptors_core()
        if t["name"] == "loom_search"
    )


def test_the_sentence_names_the_command_and_the_label() -> None:
    assert SHOW in UNCONFIRMED_LEADS and LABEL in UNCONFIRMED_LEADS
    assert "lead" in UNCONFIRMED_LEADS and "speaker and time" in UNCONFIRMED_LEADS


@pytest.mark.parametrize("op", ["decision.precedents", "context.pack"])
def test_the_decision_reading_ops_carry_it(op: str) -> None:
    assert TOOL_DESCRIPTIONS[op].endswith(UNCONFIRMED_LEADS)


def test_loom_search_carries_it() -> None:
    assert _search_text().endswith(UNCONFIRMED_LEADS)


@pytest.mark.parametrize("toolset", ["core", "coding", "atomic"])
def test_every_listing_with_loom_search_serves_it(toolset: str) -> None:
    tools = asyncio.run(mcp_tools._tools_descriptor(toolset=toolset))
    search = next(t for t in tools if t["name"] == "loom_search")
    assert SHOW in search["description"]


def test_a_review_an_agent_tries_names_where_the_person_reviews_it() -> None:
    text = _INSTEAD["decision.review"]
    assert SHOW in text and LABEL in text
    assert "only a person" in text


def test_loom_search_says_an_empty_result_is_not_absence() -> None:
    """An agent reads the rule before it says nothing exists: the sentence the summary
    ends with, and where to look first."""
    assert "not evidence of absence" in EMPTY_RESULT_RULE
    assert "coverage.summary" in EMPTY_RESULT_RULE
    assert EMPTY_RESULT_RULE in _search_text()


def test_register_ontology_names_the_vocabulary_fields_agents_are_told() -> None:
    assert TOOL_DESCRIPTIONS["namespace.register_ontology"] == (
        "Register an entity type or relation verb for a namespace's graph, with usage notes "
        "agents are told, code refs (<repo>:<path>#<Symbol>), aliases and transitive (admin)."
    )


def test_try_ontology_says_what_it_shows_and_that_it_reads_no_memory() -> None:
    assert TOOL_DESCRIPTIONS["namespace.try_ontology"] == (
        "Show which team vocabulary terms a prompt, or a read of a file, would give an agent, "
        "with the exact text; reads no memory."
    )


def test_traverse_says_a_closure_walks_memories_not_code() -> None:
    # Fails when an agent asked for a code dependency is not sent to the code ops, or the
    # assistant, which has neither code.impact nor code.callers, is sent to them.
    closure = (
        "`closure` follows one transitive relation from the seed in one direction, out (what "
        "it reaches) or in (what reaches it), with the chain of stored facts behind each "
        "node; it walks facts recorded in memories, not code imports: for code dependencies "
        "use {}"
    )
    assert TOOL_DESCRIPTIONS["facts.traverse"].endswith(
        closure.format("code.impact or code.callers.")
    )
    assistant = ASSISTANT_TOOL_DESCRIPTIONS["facts.traverse"]
    assert assistant.endswith(closure.format("code.symbol, which leads with the callers."))


def test_confirm_ontology_says_it_records_the_commits_read() -> None:
    assert TOOL_DESCRIPTIONS["namespace.confirm_ontology"] == (
        "Confirm that a possibly stale team vocabulary term still matches its code, at the "
        "commits you read (admin)."
    )
