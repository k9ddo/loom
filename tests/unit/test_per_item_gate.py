"""server/transport/gates.py `per_item`: the transports bind each call's per-item scope
from its op, its field, its headers and its caller, and `handled` puts the scope's entry
in an answer's `applied`."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from server.auth import sign_in_client
from server.auth.jwt import mint_token, verify_token
from server.core import per_item_scope, request_work
from server.core.per_item_scope import RECALL_LIMIT, Items, Rows
from server.core.read_envelope import Applied
from server.knowledge.api.models_knowledge import KnowledgeSearchOutput
from server.memory.api.models_context import ContextPackInput
from server.operations.registry import OPERATIONS_BY_NAME
from server.transport import gates

PACK = OPERATIONS_BY_NAME["context.pack"]
SEARCH = OPERATIONS_BY_NAME["knowledge.search"]


@pytest.fixture(autouse=True)
def unbound() -> Iterator[None]:
    per_item_scope.clear()
    yield
    per_item_scope.clear()


def _pack(**fields: object) -> ContextPackInput:
    return ContextPackInput(org="acme", namespace="notes", agent="a", **fields)  # type: ignore[arg-type]


def _person(**claims: object):
    return verify_token(
        mint_token(
            subject="ana@example.com",
            org="acme",
            namespaces=["notes"],
            roles=["viewer"],
            is_service_account=False,
            session_id="s-1",
            **claims,  # type: ignore[arg-type]
        )
    )


def test_a_recall_read_without_the_field_serves_no_item_and_counts() -> None:
    gates.per_item(PACK, None, _pack(), transport="http")
    scope = per_item_scope.current()
    assert (scope.items, scope.rows, scope.counts, scope.requested) == (
        Items.NONE,
        Rows.NONE,
        True,
        None,
    )


def test_the_field_and_the_automatic_header_reach_the_scope() -> None:
    gates.per_item(PACK, None, _pack(include_per_item=True), transport="http", read="automatic")
    scope = per_item_scope.current()
    assert (scope.items, scope.clamp, scope.requested) == (
        Items.ADMITTED,
        frozenset({RECALL_LIMIT}),
        True,
    )


def test_the_automatic_mark_reaches_the_scope() -> None:
    with request_work.bind(request_work.RequestWork()):
        request_work.mark_automatic()
        gates.per_item(SEARCH, None, object(), transport="mcp")
    scope = per_item_scope.current()
    assert (scope.items, scope.counts) == (Items.ADMITTED, False)


def test_the_build_header_decides_an_earlier_clients_read() -> None:
    gates.per_item(SEARCH, None, object(), transport="http", sdk="loom-py/1.4.2")
    assert per_item_scope.current().rows is Rows.OWN
    gates.per_item(SEARCH, None, object(), transport="http", sdk="loom-py/1.5.0")
    assert per_item_scope.current().rows is Rows.ADMITTED


def test_the_caller_kind_is_the_tokens() -> None:
    gates.per_item(PACK, _person(sign_in_client=sign_in_client.DASHBOARD), _pack(), transport="mcp")
    assert per_item_scope.current().caller_kind == "dashboard"
    gates.per_item(PACK, _person(), _pack(), transport="mcp")
    assert per_item_scope.current().caller_kind == "people"
    gates.per_item(PACK, None, _pack(), transport="mcp")
    assert per_item_scope.current().caller_kind == "other"


def test_a_counting_scope_adds_its_entry_to_an_answer_that_has_applied() -> None:
    gates.per_item(PACK, None, _pack(include_per_item=False), transport="mcp")
    per_item_scope.note_left_out([("acl-1", "doc://a")])
    held = Applied(field="top_k", requested=50, served=20)
    answer = gates._with_per_item_entry(
        KnowledgeSearchOutput(results=[], embedding_model="m", applied=[held])
    )
    assert answer.applied == [
        held,
        Applied(
            field="include_per_item", requested=False, served="none", reason="left_out", left_out=1
        ),
    ]
    assert gates._with_per_item_entry({"applied": 1}) == {"applied": 1}


def test_a_scope_that_does_not_count_leaves_the_answer_as_it_is() -> None:
    gates.per_item(SEARCH, None, object(), transport="mcp")
    answer = KnowledgeSearchOutput(results=[], embedding_model="m")
    assert gates._with_per_item_entry(answer) is answer


def test_own_rows_alone_mark_the_request_and_leave_the_answer_unflagged() -> None:
    bag = request_work.RequestWork()
    with request_work.bind(bag):
        assert request_work.note_own_only()
        assert bag.mirror_marked
        assert request_work.flag_response({"rows": []}) == {"rows": []}


@pytest.mark.parametrize("own_first", [True, False])
def test_any_other_mark_flags_the_answer(own_first: bool) -> None:
    with request_work.bind(request_work.RequestWork()):
        if own_first:
            request_work.note_own_only()
        request_work.mark_mirrored()
        if not own_first:
            request_work.note_own_only()
        assert request_work.flag_response({"rows": []}) == {"mirrored": True, "rows": []}


def test_outside_a_request_own_rows_mark_nothing() -> None:
    assert not request_work.note_own_only()
    assert request_work.flag_response({"rows": []}) == {"rows": []}
