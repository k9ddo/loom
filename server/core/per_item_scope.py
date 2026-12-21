"""One resolution per request of the per-item content a read serves.

A per-item item is a document read through its own access list: a copy in a mirror. A
per-item row is a stored row whose label carries such an item, or one kept in a person's
own scope. A content read's `include_per_item` asks for them: `false` for none, `"own"`
for the caller's own rows, `true` for every one the caller's per-item check admits. The
transport resolves the request once (`resolve`), from the op's census class
(`server.operations.content.CENSUS`), the field, the client's build
(`server.core.client_build`) and the automatic mark, and binds the answer for the call
(`bind`). Every read takes it from `current()` and never reads the field itself.

| sent    | bulk               | read                   | recall             |
|---------|--------------------|------------------------|--------------------|
| absent  | none, own; counts  | admitted, admitted (1) | none, none; counts |
| `false` | none, none; counts | none, none; counts     | none, none; counts |
| `"own"` | none, own; counts  | none, own; counts      | none, own; counts  |
| `true`  | admitted, admitted | admitted, admitted     | admitted, admitted |

Each cell is (items, rows). (1) An HTTP request that names no build at or above its
client's entry, on an op of `client_build.EARLIER_AUTOMATIC_READS`, serves items as the
check admits and only the caller's own rows, and counts. A rendered op takes no field and
serves neither. An op with no class serves no content and takes no field: what it reads
to check the target of a write (a report's document) it reads as a read does, under each
item's check, and counts nothing. `true` names the collection limits that bound it
(`clamp`): `bulk_per_item` on a bulk read, `recall_per_item` on a recall read and on any
read the client marks automatic, none on a dashboard session's read or a person's export
(`RequestFacts.persons_export`); a scope a limit bounds counts, so its answer reads the
same whether or not the limit left anything out.

Under a scope that counts, each read that counts what it leaves out says so
(`note_left_out`), and the answer then carries one `include_per_item` entry in its
`applied`: the items and rows it served, and how many the caller's per-item check admits
that it left out, 0 when none, so an answer reads the same whether or not unreadable
content matched (`applied_entry`), and no number when a count failed or a read that
counts did not finish (`note_uncounted`, `counting`).
Outside a request the transport bound (a route outside the op endpoint, the MCP primer's
resources and prompts, a worker), `current()` serves neither and counts nothing.

No I/O.
"""

from __future__ import annotations

from collections.abc import Hashable, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Final, Literal

from server.core import client_build
from server.core.client_build import ClientBuild
from server.core.read_envelope import Applied

# The field's values: None when the request did not send it.
Sent = bool | Literal["own"] | None
# Who the token speaks for: a person's dashboard sign-in, any other person (a sign-in, a
# personal token), or anyone else (an agent, a bot, a service token).
CallerKind = Literal["dashboard", "people", "other"]

# The collection limits that may bound a scope that admits per-item content.
RECALL_LIMIT: Final = "recall_per_item"
BULK_LIMIT: Final = "bulk_per_item"
FIELD: Final = "include_per_item"


class CensusClass(StrEnum):
    # Pages, fetches or exports a scope's rows without a question.
    BULK = "bulk"
    # A question, an answer or a keyed read.
    READ = "read"
    # What a client recalls into a session: served per-item content only when asked.
    RECALL = "recall"
    # A block rendered for readers Loom cannot check one by one: no field, and no
    # per-item content whatever the request says.
    RENDERED = "rendered"


class Items(StrEnum):
    """Which per-item documents a read serves."""

    NONE = "none"
    ADMITTED = "admitted"


class Rows(StrEnum):
    """Which rows carrying a per-item item or a kept person entry a read serves."""

    NONE = "none"
    OWN = "own"
    ADMITTED = "admitted"


@dataclass(frozen=True, slots=True)
class RequestFacts:
    """What a request says beside its body."""

    op: str
    transport: Literal["http", "mcp"]
    # `X-Loom-SDK`, parsed; None for no build.
    build: ClientBuild | None = None
    # The client marked the read as one it made on its own (`X-Loom-Read: automatic`).
    automatic: bool = False
    caller_kind: CallerKind = "other"
    # The caller's writer actor: a row it wrote is its own.
    own_actor: str = ""
    # An export of the data held about one person, which no collection limit bounds.
    persons_export: bool = False


@dataclass(frozen=True, slots=True)
class PerItemScope:
    items: Items
    rows: Rows
    # The collection limits that bound `ADMITTED`.
    clamp: frozenset[str] = frozenset()
    caller_kind: CallerKind = "other"
    own_actor: str = ""
    # The answer carries the `include_per_item` entry of `applied`.
    counts: bool = False
    requested: Sent = None


# Outside a bound request: no per-item content, and nothing counted.
UNBOUND: Final = PerItemScope(Items.NONE, Rows.NONE)


def resolve(cls: CensusClass | None, sent: Sent, facts: RequestFacts) -> PerItemScope:
    """The scope of a request to an op of census class `cls` (None: unclassified) that
    sent `include_per_item` as `sent`."""

    def scope(
        items: Items, rows: Rows, *, counts: bool, clamp: frozenset[str] = frozenset()
    ) -> PerItemScope:
        return PerItemScope(
            items=items,
            rows=rows,
            clamp=clamp,
            caller_kind=facts.caller_kind,
            own_actor=facts.own_actor,
            counts=counts,
            requested=sent,
        )

    if cls is CensusClass.RENDERED:
        return scope(Items.NONE, Rows.NONE, counts=False)
    if sent is True:
        limits = {RECALL_LIMIT} if facts.automatic or cls is CensusClass.RECALL else set()
        if cls is CensusClass.BULK:
            limits.add(BULK_LIMIT)
        unclamped = facts.caller_kind == "dashboard" or facts.persons_export
        clamp = frozenset() if unclamped else frozenset(limits)
        return scope(Items.ADMITTED, Rows.ADMITTED, counts=bool(clamp), clamp=clamp)
    if sent == "own":
        return scope(Items.NONE, Rows.OWN, counts=True)
    if sent is False:
        return scope(Items.NONE, Rows.NONE, counts=True)
    if cls is CensusClass.BULK:
        return scope(Items.NONE, Rows.OWN, counts=True)
    if cls is CensusClass.RECALL:
        return scope(Items.NONE, Rows.NONE, counts=True)
    if cls is CensusClass.READ and _earlier_client(facts):
        return scope(Items.ADMITTED, Rows.OWN, counts=True)
    return scope(Items.ADMITTED, Rows.ADMITTED, counts=False)


def _earlier_client(facts: RequestFacts) -> bool:
    """An HTTP read an earlier release's client makes on its own, by its op and build.
    An MCP tool call is a deliberate read, never one of them."""
    return (
        facts.transport == "http"
        and facts.op in client_build.EARLIER_AUTOMATIC_READS
        and not client_build.at_least(facts.build)
    )


@dataclass(slots=True)
class _Bound:
    scope: PerItemScope
    # A read of the request counted what the scope leaves out (`note_left_out`).
    counted: bool = False
    # A count of the request failed (`note_uncounted`).
    uncounted: bool = False
    # What the request left out that the caller's per-item check admits, each once.
    left_out: set[Hashable] = field(default_factory=set)


_bound: ContextVar[_Bound | None] = ContextVar("loom_per_item_scope", default=None)


def bind(scope: PerItemScope) -> None:
    """Bind `scope` for the rest of the request, with nothing left out yet."""
    _bound.set(_Bound(scope))


def clear() -> None:
    """Drop the binding: an MCP batch runs its entries in one context, so neither an entry
    nor a call refused before its scope is resolved reads under an earlier call's."""
    _bound.set(None)


@contextmanager
def bound(scope: PerItemScope) -> Iterator[None]:
    """Bind `scope` inside the block only."""
    token = _bound.set(_Bound(scope))
    try:
        yield
    finally:
        _bound.reset(token)


def current() -> PerItemScope:
    """The request's scope; `UNBOUND` outside one."""
    held = _bound.get()
    return held.scope if held is not None else UNBOUND


def note_left_out(items: Iterable[Hashable] = ()) -> None:
    """Record that a read of this request counts what its scope leaves out, and count
    `items` among it, which the caller's per-item check admits: each one once, however
    many reads find it. A read that counts calls it before it knows what it will find, so
    the answer's entry does not depend on what matched. Nothing when the scope does not
    count."""
    held = _bound.get()
    if held is not None and held.scope.counts:
        held.counted = True
        held.left_out.update(items)


@contextmanager
def counting() -> Iterator[None]:
    """Around a read that counts what the request's scope leaves out, from its start
    (`note_left_out`): one that does not finish, failed or cancelled (a pack section its
    deadline cuts), names no count (`note_uncounted`), since what it counted by then is
    partial."""
    note_left_out()
    try:
        yield
    except BaseException:
        note_uncounted()
        raise


def note_uncounted() -> None:
    """Record that a count of what this request's scope leaves out failed: the answer's
    entry then names no count, since a partial one would read as exact. Nothing when the
    scope does not count."""
    held = _bound.get()
    if held is not None and held.scope.counts:
        held.uncounted = True


def applied_entry() -> Applied | None:
    """The answer's `include_per_item` entry: the items and rows the scope served, and the
    count, None when a count failed (`note_uncounted`). None when the scope does not count
    or no read of the request counted."""
    held = _bound.get()
    if held is None or not held.counted:
        return None
    scope = held.scope
    return Applied(
        field=FIELD,
        requested=scope.requested,
        served={"items": scope.items.value, "rows": scope.rows.value},
        reason="left_out",
        left_out=None if held.uncounted else len(held.left_out),
    )
