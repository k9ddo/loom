"""server/core/per_item_scope.py: the one resolution of a request's per-item scope from
its op's census class, the field it sent, its client build and the automatic mark."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Literal

import pytest

from server.core import per_item_scope
from server.core.client_build import parse
from server.core.per_item_scope import (
    BULK_LIMIT,
    RECALL_LIMIT,
    CensusClass,
    Items,
    PerItemScope,
    RequestFacts,
    Rows,
    resolve,
)
from server.core.read_envelope import Applied

READ, BULK, RECALL, RENDERED = (
    CensusClass.READ,
    CensusClass.BULK,
    CensusClass.RECALL,
    CensusClass.RENDERED,
)
NONE, OWN, ADMITTED = Rows.NONE, Rows.OWN, Rows.ADMITTED
# A deliberate read: an MCP tool call, which is never an earlier client's.
MCP = RequestFacts(op="knowledge.search", transport="mcp")


@pytest.fixture
def unbound() -> Iterator[None]:
    """Nothing bound, as outside a request the transport bound."""
    per_item_scope.clear()
    yield


def _cell(
    cls: CensusClass | None, sent: per_item_scope.Sent, facts: RequestFacts = MCP
) -> tuple[Items, Rows, bool]:
    scope = resolve(cls, sent, facts)
    return scope.items, scope.rows, scope.counts


@pytest.mark.parametrize(
    ("cls", "sent", "cell"),
    [
        (BULK, None, (Items.NONE, OWN, True)),
        (READ, None, (Items.ADMITTED, ADMITTED, False)),
        (RECALL, None, (Items.NONE, NONE, True)),
        (BULK, False, (Items.NONE, NONE, True)),
        (READ, False, (Items.NONE, NONE, True)),
        (RECALL, False, (Items.NONE, NONE, True)),
        (BULK, "own", (Items.NONE, OWN, True)),
        (READ, "own", (Items.NONE, OWN, True)),
        (RECALL, "own", (Items.NONE, OWN, True)),
        (BULK, True, (Items.ADMITTED, ADMITTED, True)),
        (READ, True, (Items.ADMITTED, ADMITTED, False)),
        (RECALL, True, (Items.ADMITTED, ADMITTED, True)),
        # A rendered block serves neither, whatever the request says.
        (RENDERED, None, (Items.NONE, NONE, False)),
        (RENDERED, True, (Items.NONE, NONE, False)),
        # An op that serves no content reads what a write names as a read does.
        (None, None, (Items.ADMITTED, ADMITTED, False)),
    ],
)
def test_every_cell_of_the_table(
    cls: CensusClass | None, sent: per_item_scope.Sent, cell: tuple[Items, Rows, bool]
) -> None:
    assert _cell(cls, sent) == cell


@pytest.mark.parametrize(
    ("cls", "automatic", "clamp"),
    [
        (BULK, False, {BULK_LIMIT}),
        (BULK, True, {BULK_LIMIT, RECALL_LIMIT}),
        (READ, False, set()),
        (READ, True, {RECALL_LIMIT}),
        (RECALL, False, {RECALL_LIMIT}),
    ],
)
def test_true_names_the_limits_that_bound_it_and_counts_when_any_does(
    cls: CensusClass, automatic: bool, clamp: set[str]
) -> None:
    scope = resolve(cls, True, RequestFacts(op="x", transport="http", automatic=automatic))
    assert (scope.clamp, scope.counts) == (clamp, bool(clamp))


@pytest.mark.parametrize("cls", [BULK, READ, RECALL])
def test_no_limit_bounds_a_dashboard_session(cls: CensusClass) -> None:
    facts = RequestFacts(op="x", transport="http", automatic=True, caller_kind="dashboard")
    scope = resolve(cls, True, facts)
    assert (scope.items, scope.clamp, scope.counts) == (Items.ADMITTED, frozenset(), False)


@pytest.mark.parametrize(
    ("transport", "header", "earlier"),
    [
        ("http", None, True),
        ("http", "loom-py/1.4.2", True),
        ("http", "loom-py/1.5.0", False),
        ("http", "loom-py/1.6.1", False),
        ("http", "loom-go/0.1.0", True),
        ("http", "loom-go/0.2.0", False),
        # A client the map does not name is no build.
        ("http", "my-script/9.0.0", True),
        ("mcp", None, False),
    ],
)
def test_an_earlier_clients_automatic_read_serves_its_own_rows_and_counts(
    transport: Literal["http", "mcp"], header: str | None, earlier: bool
) -> None:
    facts = RequestFacts(op="memory.search", transport=transport, build=parse(header))
    expected = (Items.ADMITTED, OWN, True) if earlier else (Items.ADMITTED, ADMITTED, False)
    assert _cell(READ, None, facts) == expected


def test_no_limit_bounds_a_persons_export() -> None:
    """Only the export of the data held about one person: an operator's export of a
    namespace takes the limits."""
    persons = RequestFacts(
        op="erasure.export", transport="http", automatic=True, persons_export=True
    )
    scope = resolve(READ, True, persons)
    assert (scope.items, scope.rows, scope.clamp, scope.counts) == (
        Items.ADMITTED,
        ADMITTED,
        frozenset(),
        False,
    )
    namespace = RequestFacts(op="erasure.export", transport="http", automatic=True)
    assert resolve(READ, True, namespace).clamp == {RECALL_LIMIT}


def test_the_earlier_client_rule_reads_only_its_ops_and_only_with_no_field() -> None:
    http = RequestFacts(op="memory.list", transport="http")
    assert _cell(READ, None, http) == (Items.ADMITTED, ADMITTED, False)
    asked = RequestFacts(op="memory.search", transport="http")
    assert _cell(READ, True, asked) == (Items.ADMITTED, ADMITTED, False)


def test_a_scope_keeps_who_asked_and_what() -> None:
    facts = RequestFacts(op="x", transport="mcp", caller_kind="people", own_actor="user:ana")
    scope = resolve(BULK, "own", facts)
    assert (scope.caller_kind, scope.own_actor, scope.requested) == ("people", "user:ana", "own")


def test_nothing_bound_serves_nothing_and_counts_nothing(unbound: None) -> None:
    assert per_item_scope.current() == per_item_scope.UNBOUND
    assert (per_item_scope.UNBOUND.items, per_item_scope.UNBOUND.rows) == (Items.NONE, NONE)
    per_item_scope.note_left_out([("acl-1", "doc://a")])
    assert per_item_scope.applied_entry() is None


def test_a_counting_scope_answers_one_entry_with_each_item_left_out_once(unbound: None) -> None:
    per_item_scope.bind(resolve(RECALL, None, MCP))
    # No read of the request counted yet: the answer is told nothing.
    assert per_item_scope.applied_entry() is None
    per_item_scope.note_left_out()
    assert per_item_scope.applied_entry() == Applied(
        field="include_per_item",
        requested=None,
        served={"items": "none", "rows": "none"},
        reason="left_out",
        left_out=0,
    )
    per_item_scope.note_left_out([("acl-1", "doc://a"), ("acl-1", "doc://b")])
    per_item_scope.note_left_out([("acl-1", "doc://a")])  # another leg finds it again
    entry = per_item_scope.applied_entry()
    assert entry is not None and entry.left_out == 2


def test_a_failed_count_names_no_number(unbound: None) -> None:
    """A partial count would read as exact; the next request counts afresh."""
    per_item_scope.bind(resolve(RECALL, None, MCP))
    per_item_scope.note_left_out([("acl-1", "doc://a")])
    per_item_scope.note_uncounted()
    entry = per_item_scope.applied_entry()
    assert entry is not None and entry.left_out is None
    per_item_scope.bind(resolve(RECALL, None, MCP))
    per_item_scope.note_left_out()
    entry = per_item_scope.applied_entry()
    assert entry is not None and entry.left_out == 0


async def test_a_counting_read_that_does_not_finish_names_no_number(unbound: None) -> None:
    """What a failed or cancelled read counted by then is partial; one that finishes
    answers its count."""
    per_item_scope.bind(resolve(RECALL, None, MCP))
    with per_item_scope.counting():
        per_item_scope.note_left_out([("acl-1", "doc://a")])
    entry = per_item_scope.applied_entry()
    assert entry is not None and entry.left_out == 1

    async def read(fails: bool) -> None:
        with per_item_scope.counting():
            per_item_scope.note_left_out([("acl-1", "doc://b")])
            if fails:
                raise RuntimeError("a leg failed")
            await asyncio.sleep(3600)

    for fails in (True, False):
        per_item_scope.bind(resolve(RECALL, None, MCP))
        task = asyncio.create_task(read(fails))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(RuntimeError if fails else asyncio.CancelledError):
            await task
        entry = per_item_scope.applied_entry()
        assert entry is not None and entry.left_out is None, fails


def test_the_entry_names_the_items_and_the_rows_served_apart(unbound: None) -> None:
    """An earlier client's search serves admitted items and only its own rows."""
    facts = RequestFacts(op="knowledge.search", transport="http")
    per_item_scope.bind(resolve(READ, None, facts))
    per_item_scope.note_left_out()
    entry = per_item_scope.applied_entry()
    assert entry is not None and entry.served == {"items": "admitted", "rows": "own"}


def test_a_scope_that_does_not_count_answers_no_entry(unbound: None) -> None:
    per_item_scope.bind(resolve(READ, None, MCP))
    per_item_scope.note_left_out([("acl-1", "doc://a")])
    assert per_item_scope.applied_entry() is None


def test_a_block_binding_ends_with_the_block(unbound: None) -> None:
    scope = PerItemScope(Items.ADMITTED, ADMITTED)
    with per_item_scope.bound(scope):
        assert per_item_scope.current() is scope
    assert per_item_scope.current() == per_item_scope.UNBOUND
