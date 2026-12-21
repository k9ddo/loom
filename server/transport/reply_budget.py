"""A read reply fitted to its reply budget, measured on what the transport sends.

The budget is the lowest of the call's `reply_chars`, the connection's `?reply_chars=` and,
over MCP, the live `mcp_reply_max_chars` (`reply_budget`). The transport binds it around
the handler (`read_envelope.bind_budget`) and fits the reply after its post-handler rows
(`fit_reply`), by the op's `ReplyShape`:

- `items` keeps the longest prefix of its lists in serve order, counts the rest in
  `cut.dropped`, clips at most one item that does not fit alone (in a text field,
  `ReplyShape.clip`), and names the call that reads the rest in `cut.next`: a parker's
  (`PARKERS`), else the shape's resume. A field rendered from a list the cut shortened
  or clipped in (`ReplyShape.derived`) is left out. A shape's `lead` text is served
  before the items: a reply it alone overflows is cut in it, with every item left out.
- `rows` drops trailing rows into `cut.dropped`, with no continuation.
- `ranges` cuts its text field, and leaves out the fields that describe the span it held
  (`ReplyShape.derived`).
- `self` (an op that fits itself) is cut only when its answer still does not fit, as a
  read op that declares no shape is. A shape that names the field holding the span its op
  paged (`ReplyShape.span`) offers its fields to narrow by only to an answer that holds
  one.
- `whole` is never cut: an answer that does not fit is refused.

A read op that declares no shape is cut in its largest top-level list, or its longest
top-level text when that is larger, as measured on the reply (`DEFAULT_SHAPE`).

A shape that resumes by `OFFSET` continues a cut by replaying the call: its `cut.next`
is the call with the `ReplyResume` fields (`read_envelope.offset_next`), which name the
positions earlier pages served (the characters of the lead or text, then the items), the
characters of an item a page clipped, and the digest of the uncut answer. The replay's
handler answers as before, and the fit serves the answer from that position
(`read_envelope.skip_served`), budget or none, before it cuts the rest: following
`cut.next` until a reply has none serves every item once, and each character of a text
or a clipped item once. The shape a read op with none declared is cut by, and the digest,
are taken from the uncut answer, so every page counts the same positions; a replay whose
answer digests otherwise is still served from its position, with `set_changed`. A cut an
answer already carries (`cut`) is merged with the fit's, never replaced. Its continuation
is kept only while the fit leaves whole the text the answer's op paged; a cut of that
text also leaves out the count still to read, and the page then says it no longer covers
the whole text (`evidence.as_partial`). A reply within its budget is sent as it is, unless
its parker names a rest the answer does not hold (a parked page that read part of its
list): it is cut then, as one over its budget would be, keeping what fits beside the
continuation.

A cut keeps at least one item, clipped or whole, or one character of a range: a reply that
cannot is refused with `ReplyBudgetTooSmallError`, which names the least budget that serves
one. Fitting measures the skeleton once, each item once and a text by the escaped length
of its slices, and measures the whole reply only to find it over and to confirm the
result, so a large reply costs a few full measures.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
from functools import cached_property
from typing import Any, Final, NamedTuple

from pydantic import BaseModel

from server.auth.jwt import AuthInfo
from server.core import escaped_text, evidence, request_work
from server.core.errors import ReplyBudgetTooSmallError
from server.core.read_envelope import (
    BoundBy,
    Cut,
    CutReason,
    Envelope,
    NextCall,
    ReplyBudget,
    Resumed,
    clip_field,
    current_budget,
    lists_at,
    offset_next,
    reply_digest,
    serve_units,
    skip_served,
    value_at,
    with_clamp,
    with_lists,
)
from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput
from server.memory.app import search_pages
from server.memory.app.loom_search import parked
from server.memory.app.search import date_window, output
from server.observability import degradations, metrics
from server.operations.base import Operation
from server.operations.reply_shape import (
    NARROW_HINTS,
    OFFSET,
    REPLY_CHARS_WIRE_MAX,
    REPLY_OFFSET_MAX,
    ReplyShape,
)
from server.settings import settings

# Room for what grows between the skeleton a refusal measures and a retry's reply: the
# digits of counts and the length of a continuation's arguments.
MIN_MARGIN_CHARS: Final = 64
# Ends a clipped text. A cut's `next` resumes after the clipped item, not inside it.
CLIP_MARKER: Final = "…[clipped: read the item by its address]"
# A continuation argument as long as the handles a parker writes, so a reply measured with
# it seldom overflows once the real continuation is filled in.
_PLACEHOLDER_ARG: Final = "0" * 64
# The digest an offset continuation's placeholder names, as long as a real one.
_PLACEHOLDER_DIGEST: Final = "0" * 32
# The tries a range cut makes while a filled continuation outgrows the placeholder, each
# shorter by what the last went over.
_RANGE_TRIES: Final = 4

# The connection's `?reply_chars=`, bound per MCP request; None when it sends none.
_CONNECTION: ContextVar[int | None] = ContextVar("loom_connection_reply_chars", default=None)

# (dropped items as sent, in serve order; items kept) -> the call that reads the dropped
# ones, and with none dropped the call that reads what the answer itself left out (None
# for an answer that holds all it has)
ParkFn = Callable[[list[Any], int], Awaitable[NextCall | None]]
# A call's arguments as validated, or the function that dumps them when a cut needs them.
Arguments = Mapping[str, Any] | Callable[[], Mapping[str, Any]]


# op -> a factory the transport calls once per cut reply with the handler's answer (its
# models, private attributes kept), the caller (None with authentication off) and the
# validated input the handler ran on. The parker it returns reads the answer's items by
# position, never the dropped wire items, which lost the private attributes a serve-time
# check reads.
def _memory_parker(result: Any, auth: AuthInfo | None, input: BaseModel) -> ParkFn:
    """`memory.search`'s parker: the hits a cut drops, parked with their bodies as a page
    of the answer's list (`search_pages.park_dropped`), under the filters the answer's rows
    were kept by: a page's own (`_page_filters`), which its call need not send again, else
    the search's. None with nothing dropped (the answer names the rest of its list in
    `next_page`), for an answer at another time, whose rows a page read today cannot
    serve, and for items that are not the answer that was cut."""

    async def park(dropped: list[Any], kept: int) -> NextCall | None:
        if not dropped or not isinstance(result, MemorySearchOutput):
            return None
        if not isinstance(input, MemorySearchInput) or input.as_of or input.known_as_of:
            return None
        if kept + len(dropped) != len(result.results):
            return None
        filters = result._page_filters or (
            input.reviewed_only,
            date_window.parked_window(input),
            output.parked_tag_filter(input),
        )
        return await search_pages.park_dropped(
            dropped=result.results[kept:],
            first_page=result.results[:kept],
            input=input,
            candidates_total=result.candidates_total,
            namespaces_searched=result.namespaces_searched,
            namespaces_skipped=result.namespaces_skipped,
            filters=search_pages.PageFilters(*filters),
            degraded=degradations.current(),
        )

    return park


# The ops whose parker reads the refs the request's renders noted (`parked.ref_book`).
_NOTING_OPS: Final = ("search.query", "knowledge.search")
PARKERS: dict[str, Callable[[Any, AuthInfo | None, BaseModel], ParkFn]] = {
    # The relevance searches park the hits a cut left out as references (`parked.park`),
    # and `memory.search` its dropped hits as a page of its own list.
    **{op: parked.parker(op) for op in (*_NOTING_OPS, "conversation.search")},
    "memory.search": _memory_parker,
}


def parked_refs(op_name: str, budget: ReplyBudget) -> AbstractContextManager[object]:
    """The ref book a parker of `op_name` reads (`parked.ref_book`), bound around the
    handler and the fit; nothing for an op whose parker reads none, or a call with no
    budget, which is never cut."""
    parks = op_name in _NOTING_OPS and budget.chars is not None
    return parked.ref_book() if parks else nullcontext()


class InvalidConnectionParam(ValueError):
    """A connection's `?reply_chars=` that is not a whole number in range."""


# What a tool call on a connection whose `?reply_chars=` is malformed is answered.
CONNECTION_REFUSAL: Final = (
    f"reply_chars on the connection URL must be a whole number from 1 to {REPLY_CHARS_WIRE_MAX:,}."
)


def connection_reply_chars(query: Mapping[str, str]) -> int | None:
    """The connection's `?reply_chars=`, or None when it sends none. Raises
    `InvalidConnectionParam` for a value that is not a whole number from 1 to the wire
    maximum."""
    raw = query.get("reply_chars")
    if raw is None:
        return None
    # Its length bounded first: `int` refuses a digit string past its conversion limit.
    digits = raw.isascii() and raw.isdigit() and len(raw) <= len(str(REPLY_CHARS_WIRE_MAX))
    chars = int(raw) if digits else 0
    if not 1 <= chars <= REPLY_CHARS_WIRE_MAX:
        raise InvalidConnectionParam(CONNECTION_REFUSAL)
    return chars


def bind_connection(chars: int | None) -> None:
    """Bind the connection's `?reply_chars=` for the rest of the request."""
    _CONNECTION.set(chars)


def connection_chars() -> int | None:
    """The connection's `?reply_chars=` bound for the request, or None."""
    return _CONNECTION.get()


def reply_budget(requested: int | None, connection: int | None, *, mcp: bool) -> ReplyBudget:
    """The lowest of the call's `reply_chars`, the connection's and, over MCP, the live
    `mcp_reply_max_chars`, read per call. A tie names the call, then the connection. With no
    bound at all (HTTP without `reply_chars`) there is no budget."""
    ceiling = settings.mcp_reply_max_chars if mcp else None
    named: tuple[tuple[int | None, BoundBy], ...] = (
        (requested, "call"),
        (connection, "connection"),
        (ceiling, "transport_ceiling"),
    )
    bounds = [(chars, bound) for chars, bound in named if chars is not None]
    if not bounds:
        return ReplyBudget()
    chars, bound_by = min(bounds, key=lambda bound: bound[0])
    clamped = requested if requested is not None and chars < requested else None
    return ReplyBudget(chars, bound_by, clamped)


def shape_of(op: Operation) -> ReplyShape | None:
    """How the transport fits `op`'s reply: its declared shape, else the default shape of
    a read op; None for any other op, whose reply is not fitted."""
    if op.reply_shape is not None:
        return op.reply_shape
    return DEFAULT_SHAPE if op.read_only else None


# The shape of a read op that declares none: an `items` shape with no paths, which a fit
# resolves on the reply (`_measured_shape`) to the reply's largest top-level list, or its
# longest top-level text when that is larger, continued by replaying the call. A declared
# `items` shape names its paths.
DEFAULT_SHAPE: Final = ReplyShape(kind="items", resume=OFFSET)
# The top-level fields a default cut never shortens: the envelope's, the notes the
# transport adds and an answer's own continuation.
_NOT_CUT: Final = frozenset({*Envelope.model_fields, "degraded", "did_you_mean", "next"})


def _measured_shape(payload: dict[str, Any], measure: Measure) -> ReplyShape:
    """`DEFAULT_SHAPE` resolved on `payload`: `items` over its largest non-empty top-level
    list, else `ranges` over its longest top-level text, whichever is larger, each part
    measured once and none of `_NOT_CUT`, ties going to the first field. With neither,
    `ranges` with no field, which refuses."""
    largest: tuple[int, str] | None = None
    longest: tuple[int, str] | None = None
    for key, value in payload.items():
        if key in _NOT_CUT:
            continue
        if isinstance(value, list) and value:
            size = measure.item(value)
            largest = largest if largest is not None and largest[0] >= size else (size, key)
        elif isinstance(value, str):
            size = measure.text(value)
            longest = longest if longest is not None and longest[0] >= size else (size, key)
    if largest is not None and (longest is None or largest[0] >= longest[0]):
        return ReplyShape(kind="items", paths=(largest[1],))
    return ReplyShape(kind="ranges", paths=(longest[1],) if longest is not None else ())


@dataclass(frozen=True)
class Measure:
    """How a transport measures what it sends: `whole` measures a reply, and `ascii`
    says the measure writes non-ASCII text as escapes (MCP's `units.reply_chars`) rather
    than as itself (HTTP's compact JSON), which sets the length of an item and a text."""

    whole: Callable[[dict[str, Any]], int]
    ascii: bool

    def item(self, value: Any) -> int:
        """`value` as one more entry of a list: its JSON and a separator."""
        if self.ascii:
            return len(json.dumps(value, default=str)) + 2
        return len(_compact(value)) + 1

    def text(self, value: str) -> int:
        """The escaped length of `value` without its quotes."""
        return escaped_text.escaped_len(value, ascii=self.ascii)

    def prefix(self, text: str, room: int) -> int:
        """The longest prefix of `text` whose escaped form takes at most `room`
        characters."""
        return escaped_text.fitting_end(text, 0, len(text), room, ascii=self.ascii)


def _compact(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, default=str)


HTTP_MEASURE: Final = Measure(whole=lambda payload: len(_compact(payload)), ascii=False)


@dataclass(frozen=True)
class Fitted:
    """A reply as fitted: the payload to send, the items it left out in serve order (those
    earlier pages served, then those the cut dropped), the fit's own cut (None when it cut
    nothing) and, for each list the reply holds less of than the answer, its path with the
    answer's items the reply holds, as (first, end), and the items the answer held."""

    payload: dict[str, Any]
    dropped: list[Any] = dataclasses.field(default_factory=list)
    cut: Cut | None = None
    kept: dict[str, tuple[int, int, int]] = dataclasses.field(default_factory=dict)


class ResumeAt(NamedTuple):
    """Where a replayed call's earlier pages stopped (`ReplyResume`): the positions they
    served, the characters of the item there they served, and the digest of the answer
    the first page was cut from (None when the call sent none)."""

    offset: int
    item_offset: int = 0
    digest: str | None = None


@dataclass(frozen=True)
class _Offset:
    """A page of an answer continued by offset: the call's `reply_offset` (positions of the
    uncut answer earlier pages served), the answer from there, the digest the page's
    continuation names (the first page's) and, for each list, the items earlier pages
    served whole."""

    at: int
    resumed: Resumed
    digest: str
    skip: dict[str, int]

    @property
    def items_at(self) -> int:
        """The position of the first item the page holds: past the text."""
        return self.at + len(self.resumed.text)


@dataclass(kw_only=True)
class _Fit:
    """One fitting: what every strategy reads."""

    payload: dict[str, Any]
    bound_by: BoundBy
    chars: int
    reason: CutReason
    op: str
    arguments: Arguments
    shape: ReplyShape
    measure: Measure
    result: Any
    park: ParkFn | None
    render: Callable[[NextCall], dict[str, Any] | None]
    # The text field the answer's op paged (`_paged_text`), where the answer's own
    # `cut.next` reads on from; None for an answer no op paged.
    paged: str | None = None
    # The page of an answer continued by offset; None for any other shape.
    offset: _Offset | None = None

    @cached_property
    def keeps_page(self) -> bool:
        """Whether the fit leaves whole the text the answer's op paged, so the answer's own
        continuation, the count still to read and its claim to the whole text still hold."""
        return self.paged is not None and self.paged not in self.shape.paths

    @cached_property
    def stale(self) -> tuple[str, ...]:
        """The parts of the cut the answer carried that the fit makes untrue: none while it
        keeps the page; once it cuts the paged text, the continuation and the count still to
        read, which start where the uncut text ended; of an answer no op paged, the
        continuation, which reads on past what the fit leaves out."""
        if self.paged is None:
            return ("next",)
        return () if self.keeps_page else ("next", "remaining")

    @cached_property
    def args(self) -> Mapping[str, Any]:
        """The call's arguments, dumped once a cut needs them."""
        return self.arguments() if callable(self.arguments) else self.arguments

    def refuse(self, size: int) -> ReplyBudgetTooSmallError:
        return ReplyBudgetTooSmallError(
            min_reply_chars=size + MIN_MARGIN_CHARS,
            bound_by=self.bound_by,
            chars=self.chars,
            narrow=self.shape.narrow,
            hints=NARROW_HINTS,
        )

    def with_cut(
        self, payload: dict[str, Any], cut: Cut, next_call: NextCall | None
    ) -> dict[str, Any]:
        """`payload` marked cut, merged with what still holds of the cut the answer carried
        (`_merged_cut`), its continuation rendered for the connection, and the answer's own
        continuation field (`ReplyShape.resume_field`) set to the continuation's argument,
        or to null when it has none: the field pointed past what the cut left out."""
        merged = _merged_cut(self.payload.get("cut"), cut, stale=self.stale)
        rendered = self.render(next_call) if next_call is not None else None
        if rendered is not None:
            merged["next"] = rendered
        out = {**payload, "truncated": True, "cut": merged}
        if self.paged is not None and not self.keeps_page:
            out = evidence.as_partial(out)
        if self.shape.resume_field is not None:
            field, argument = self.shape.resume_field
            out[field] = next_call.arguments.get(argument) if next_call is not None else None
        return out

    @property
    def skipped(self) -> list[Any]:
        """The items earlier pages of an answer continued by offset served whole."""
        return self.offset.resumed.skipped if self.offset is not None else []

    def first_clip(self, item: Any) -> str | None:
        """The field a cut clips in `item`, the first item the reply holds: of a page
        continued by offset, the field the uncut item is clipped in on every page."""
        if self.offset is not None:
            return self.offset.resumed.first_clip
        return _clip_field(item, self.shape)

    def resumed_at(self, offset: int, item_offset: int = 0) -> NextCall:
        """The replay that serves an answer continued by offset from position `offset`,
        and `item_offset` characters into the item there."""
        assert self.offset is not None
        return offset_next(
            self.op, self.args, offset=offset, item_offset=item_offset, digest=self.offset.digest
        )

    async def next_call(
        self, dropped: list[Any], kept: int, clipped: int | None = None
    ) -> NextCall | None:
        """The call that reads what a cut leaves out after the first `kept` items, the last
        clipped to `clipped` characters when it was: a parker's, else the resume's; rows
        have none. An answer continued by offset reads on inside a clipped item."""
        if self.shape.kind == "rows":
            return None
        if self.park is not None:
            return await self.park(dropped, kept)
        if self.offset is not None:
            if clipped is not None:
                return self.resumed_at(
                    self.offset.items_at, self.offset.resumed.item_offset + clipped
                )
            return self.resumed_at(self.offset.items_at + kept) if dropped else None
        if callable(self.shape.resume):
            return self.shape.resume(self.args, self.result, kept)
        return None

    def text_next(self, kept: int) -> NextCall | None:
        """The call that reads a text on from the `kept` characters a cut keeps: the
        replay of an answer continued by offset, else the resume hook's."""
        if self.offset is not None:
            return self.resumed_at(self.offset.at + kept)
        resume = self.shape.resume
        return resume(self.args, self.result, kept) if callable(resume) else None

    def placeholder(self) -> NextCall | None:
        """A continuation at least as long as most real ones, for the skeleton's measure;
        None when the reply can have none."""
        if self.shape.kind == "rows" or (self.park is None and self.shape.resume is None):
            return None
        if self.park is None and self.offset is not None:
            return offset_next(
                self.op,
                self.args,
                offset=REPLY_OFFSET_MAX,
                item_offset=REPLY_OFFSET_MAX,
                digest=_PLACEHOLDER_DIGEST,
            )
        return NextCall(op=self.op, arguments={**self.args, "page": _PLACEHOLDER_ARG})


async def fit_reply(
    payload: dict[str, Any],
    budget: ReplyBudget,
    *,
    op: str,
    args: Arguments,
    shape: ReplyShape,
    measure: Measure,
    park: ParkFn | None = None,
    result: Any = None,
    render: Callable[[NextCall], dict[str, Any] | None] | None = None,
    resume_at: ResumeAt | None = None,
) -> Fitted:
    """`payload` fitted to `budget` by `shape`, measured by `measure`. A call's `reply_chars`
    that a lower bound clamped is named in `applied`. `args` are the call's arguments as
    validated, or the function that dumps them, called only when a cut needs them; `result`
    the handler's answer (a resume hook reads it), `park` the parker of the dropped items,
    or of the rest of an answer that holds part of a list, `render` the continuation as
    the connection calls it (HTTP's `{op, arguments}` when None) and `resume_at` where the
    earlier pages of a call replayed by an `OFFSET` shape stopped, from which the answer is
    served with no budget too. Raises `ReplyBudgetTooSmallError` when no cut keeps an
    item, clipped or whole, or a character of a range, or a `whole` reply does not fit."""
    if budget.chars is None and resume_at is None:
        return Fitted(payload)
    if budget.clamped_from is not None:
        payload = with_clamp(payload, budget)
    offset: _Offset | None = None
    if shape.resume == OFFSET and resume_at is not None:
        shape, offset = _resumed(payload, shape, measure, resume_at)
        payload = offset.resumed.payload
    if budget.chars is None:
        return _served(payload, shape, offset)
    size = measure.whole(payload)
    # Given nothing dropped, a parker names the rest of an answer that holds part of a list.
    if size <= budget.chars and (park is None or await park([], 0) is None):
        return _served(payload, shape, offset)
    paged = _paged_text(payload, shape)
    if shape.kind == "self" or (shape.kind == "items" and not shape.paths):
        # An answer its op did not fit is cut where it is largest. The fields to narrow by
        # of a shape that names a span narrow that span, which an answer its op did not
        # page (a read at a past time) holds none of and may refuse.
        shape = dataclasses.replace(
            _measured_shape(payload, measure),
            narrow=shape.narrow if shape.span is None or paged is not None else (),
            derived=shape.derived,
            resume=shape.resume,
        )
    if shape.resume == OFFSET and offset is None:
        shape, offset = _resumed(payload, shape, measure, ResumeAt(0))
    bound_by = budget.bound_by
    assert bound_by is not None  # a budget that holds chars names what set it
    fit = _Fit(
        payload=payload,
        bound_by=bound_by,
        chars=budget.chars,
        reason=budget.cut_reason,
        op=op,
        arguments=args,
        shape=shape,
        measure=measure,
        result=result,
        park=park,
        render=render or (lambda call: {"op": call.op, "arguments": call.arguments}),
        paged=paged,
        offset=offset,
    )
    if shape.kind == "whole":
        raise fit.refuse(size)
    if shape.kind == "rows" or (shape.kind == "items" and not _lead_overflows(fit)):
        return await _fit_items(fit)
    return await _fit_range(fit, lead=shape.kind == "items")


def _resumed(
    payload: dict[str, Any], shape: ReplyShape, measure: Measure, at: ResumeAt
) -> tuple[ReplyShape, _Offset]:
    """`payload`, an answer of an `OFFSET` shape, served from `at`: the shape resolved on
    the uncut answer, so every page counts the same positions (`_measured_shape`), and the
    page (`read_envelope.skip_served`), which says `set_changed` when the uncut answer
    digests otherwise than the page `at` continues."""
    if shape.kind == "items" and not shape.paths:
        measured = _measured_shape(payload, measure)
        shape = dataclasses.replace(shape, kind=measured.kind, paths=measured.paths)
    units = serve_units(payload, kind=shape.kind, paths=shape.paths, lead=shape.lead)
    digest = reply_digest(units)
    resumed = skip_served(
        payload,
        units,
        paths=shape.paths,
        offset=at.offset,
        item_offset=at.item_offset,
        clip=shape.clip if shape.kind == "items" else (),
    )
    if at.digest is not None and at.digest != digest:
        resumed = dataclasses.replace(resumed, payload={**resumed.payload, "set_changed": True})
    skip, left = {}, len(resumed.skipped)
    for path, held in lists_at(payload, shape.paths):
        skip[path], left = min(left, len(held)), max(left - len(held), 0)
    return shape, _Offset(at.offset, resumed, at.digest or digest, skip)


def _served(payload: dict[str, Any], shape: ReplyShape, offset: _Offset | None) -> Fitted:
    """`payload` sent as it is: of a page continued by offset, with the items earlier pages
    served left out of it (`Fitted.dropped`, `Fitted.kept`)."""
    if offset is None:
        return Fitted(payload)
    lists = lists_at(payload, shape.paths)
    held = sum(len(items) for _, items in lists)
    return Fitted(payload, offset.resumed.skipped, None, _kept_counts(lists, held, offset))


def _lead_overflows(fit: _Fit) -> bool:
    """Whether the reply with the shape's lead text whole and every item left out still
    overflows, so the cut falls in the lead."""
    lead = fit.shape.lead
    if lead is None or not isinstance(fit.payload.get(lead), str) or not fit.payload[lead]:
        return False
    lists = lists_at(fit.payload, fit.shape.paths)
    held = sum(len(items) for _, items in lists)
    empty = with_lists(fit.payload, {path: [] for path, _ in lists})
    skeleton = fit.with_cut(empty, Cut(reason=fit.reason, dropped=held), fit.placeholder())
    return fit.measure.whole(skeleton) > fit.chars


def _paged_text(payload: Mapping[str, Any], shape: ReplyShape) -> str | None:
    """The text field `payload`'s op paged, when the answer holds the span it names
    (`ReplyShape.span`); None for an answer its op did not page."""
    if shape.span is None or payload.get(shape.span) is None:
        return None
    return shape.paths[0]


def _merged_cut(own: Any, cut: Cut, *, stale: tuple[str, ...]) -> dict[str, Any]:
    """`cut` as the reply carries it, merged with `own`, the cut the answer already
    carried (a dumped `Cut`, or None), without its `stale` parts (`_Fit.stale`): `own`'s
    reason and the items each left out or clipped summed, a null count counting none."""
    out = cut.model_dump(exclude_none=True)
    if not isinstance(own, dict):
        return out
    merged = {k: v for k, v in own.items() if k not in stale}
    for count in ("dropped", "clipped", "remaining"):
        if merged.get(count) is not None or count in out:
            merged[count] = (merged.get(count) or 0) + (out.get(count) or 0)
    return merged


# ------------------------------------------------------------------------- items and rows


def without(payload: dict[str, Any], fields: Sequence[str]) -> dict[str, Any]:
    """`payload` without the field at each dotted path, copying only the dicts on the way;
    a path that is missing is skipped."""
    out = dict(payload)
    for field in fields:
        *parents, last = field.split(".")
        node = out
        for key in parents:
            child = node.get(key)
            if not isinstance(child, dict):
                break
            node[key] = dict(child)
            node = node[key]
        else:
            node.pop(last, None)
    return out


def derived_of(shape: ReplyShape, paths: Iterable[str]) -> list[str]:
    """The fields `shape` renders from the lists at `paths` (`ReplyShape.derived`)."""
    cut = set(paths)
    return [field for path, fields in shape.derived if path in cut for field in fields]


async def _fit_items(fit: _Fit) -> Fitted:
    lists = lists_at(fit.payload, fit.shape.paths)
    flat = [item for _, items in lists for item in items]
    placeholder = Cut(reason=fit.reason, dropped=len(flat))
    skeleton = fit.with_cut(_shortened(fit, lists, flat, 0, False), placeholder, fit.placeholder())
    base = fit.measure.whole(skeleton)
    key = fit.first_clip(flat[0]) if flat else None
    if base > fit.chars:
        raise fit.refuse(base + (_least(flat[0], key, fit) if flat else 0))
    # A list's derived fields ride with its last item: the skeleton left them out.
    derived = _derived_sizes(fit, lists)
    k, used = 0, base
    for item in flat:
        used += fit.measure.item(item) + derived.get(k, 0)
        if used > fit.chars:
            break
        k += 1
    room, clip = fit.chars - base, None
    if k == 0 and flat:
        # The first item does not fit whole: it is clipped, or the reply of no item that
        # would be left is refused for the least a clip, or the item, needs.
        clip = _clipped(flat[0], key, room, fit)
        if clip is None:
            raise fit.refuse(base + _least(flat[0], key, fit))
        k = 1
    while True:
        items = [clip[0], *flat[1:]] if clip is not None else flat
        payload, cut = await _cut_items(fit, lists, items, k, clip[1] if clip else None)
        size = fit.measure.whole(payload)
        if size <= fit.chars:
            break
        if k > 1:
            # The filled continuation or counts outgrew the placeholder: one item fewer, and
            # the tail parked again from there. A blob an earlier step parked is left to expire.
            k -= 1
            continue
        # The one item left still does not fit: it is clipped shorter by the excess, or the
        # reply of no item that would be left is refused for this one's size.
        if clip is None:
            room = fit.measure.item(flat[0]) if flat else 0
        room -= size - fit.chars
        clip = _clipped(flat[0], key, room, fit) if flat else None
        if clip is None:
            raise fit.refuse(size)
    return Fitted(payload, [*fit.skipped, *flat[k:]], cut, _kept_counts(lists, k, fit.offset))


def _derived_sizes(fit: _Fit, lists: list[tuple[str, list[Any]]]) -> dict[int, int]:
    """For the serve-order index of each list's last item, the room the fields rendered
    from the list take (`ReplyShape.derived`), which a reply keeping that item carries."""
    sizes: dict[int, int] = {}
    end = 0
    for path, items in lists:
        end += len(items)
        fields = [(f, value_at(fit.payload, f)) for f in derived_of(fit.shape, (path,))]
        size = sum(fit.measure.item({f: v}) for f, v in fields if v is not None)
        if items and size:
            sizes[end - 1] = size
    return sizes


def _kept_counts(
    lists: list[tuple[str, list[Any]]], k: int, offset: _Offset | None = None
) -> dict[str, tuple[int, int, int]]:
    """The path of each list the reply holds less of than the answer, when it holds the
    first `k` of `lists`' items in serve order, with the answer's items it holds, as
    (first, end), and all it held: of a page continued by offset, past the items earlier
    pages served, its first item too when they served it in part."""
    out: dict[str, tuple[int, int, int]] = {}
    continued = offset is not None and offset.resumed.item_offset > 0
    for path, items in lists:
        start = offset.skip.get(path, 0) if offset is not None else 0
        end = start + min(max(k, 0), len(items))
        first = start + 1 if continued and items else start
        continued = continued and not items
        if end < start + len(items) or first:
            out[path] = (min(first, end), end, start + len(items))
        k -= len(items)
    return out


def _shortened(
    fit: _Fit, lists: list[tuple[str, list[Any]]], items: list[Any], k: int, clipped: bool
) -> dict[str, Any]:
    """The reply holding the first `k` of `items` (the lists' items in serve order, the
    first clipped when `clipped`), without the fields rendered from a list it shortened or
    clipped in."""
    at, by_path, cut_paths = 0, {}, []
    for path, held in lists:
        by_path[path] = items[at : at + len(held)][: max(k - at, 0)]
        # The clipped item is the first in serve order: that of the first list with items.
        if len(by_path[path]) < len(held) or (clipped and held and at == 0):
            cut_paths.append(path)
        at += len(held)
    payload = without(with_lists(fit.payload, by_path), derived_of(fit.shape, cut_paths))
    if fit.shape.kind == "rows" and "row_count" in payload:
        payload["row_count"] = k
    return payload


async def _cut_items(
    fit: _Fit, lists: list[tuple[str, list[Any]]], items: list[Any], k: int, clipped: int | None
) -> tuple[dict[str, Any], Cut]:
    """The reply holding the first `k` of `items`, the first clipped to `clipped`
    characters when it was, marked cut with the call that reads the rest."""
    payload = _shortened(fit, lists, items, k, clipped is not None)
    cut = Cut(reason=fit.reason, dropped=len(items) - k, clipped=None if clipped is None else 1)
    return fit.with_cut(payload, cut, await fit.next_call(items[k:], k, clipped)), cut


def _clip_field(item: Any, shape: ReplyShape) -> str | None:
    """The field a cut clips in `item`: the longest text of the shape's `clip` fields it
    holds; None for an item of `rows`, or one that holds none of them."""
    return clip_field(item, shape.clip) if shape.kind == "items" else None


def _clipped(item: Any, key: str | None, room: int, fit: _Fit) -> tuple[Any, int] | None:
    """`item` with its clip field `key` cut to fit `room` with the clip marker, and the
    characters of the field it keeps; None when it has none or does not fit even with
    that text empty, or, continued by offset, with no character of it, since its
    continuation would read the same character again. Its address and its own
    continuation stay whole."""
    if key is None:
        return None
    room -= fit.measure.item({**item, key: ""}) + fit.measure.text(CLIP_MARKER)
    if room < 0:
        return None
    kept = fit.measure.prefix(item[key], room)
    if kept == 0 and fit.offset is not None:
        return None
    return {**item, key: item[key][:kept] + CLIP_MARKER}, kept


def _least(item: Any, key: str | None, fit: _Fit) -> int:
    """The least room `item` takes in a reply: clipped in `key` to its marker, or whole
    when it cannot be clipped."""
    if key is None:
        return fit.measure.item(item)
    return fit.measure.item({**item, key: ""}) + fit.measure.text(CLIP_MARKER)


# ------------------------------------------------------------------------- ranges


def _text_field(payload: dict[str, Any], shape: ReplyShape) -> str | None:
    """The field a range cut shortens: the shape's, else the longest top-level text that
    is none of `_NOT_CUT`."""
    if shape.paths:
        return shape.paths[0] if isinstance(payload.get(shape.paths[0]), str) else None
    texts = [(len(v), k) for k, v in payload.items() if isinstance(v, str) and k not in _NOT_CUT]
    return max(texts)[1] if texts else None


async def _fit_range(fit: _Fit, *, lead: bool = False) -> Fitted:
    """The text field cut to what the rest of the reply leaves, without the fields that
    describe the span it held, with the resume's continuation when the shape has one. With
    `lead`, the text is the shape's lead and every item is left out with it. A cut of a
    page continued by offset counts the characters it leaves in `remaining`."""
    key = fit.shape.lead if lead else _text_field(fit.payload, fit.shape)
    if key is None:
        raise fit.refuse(fit.measure.whole(fit.payload))
    text: str = fit.payload[key]
    lists = lists_at(fit.payload, fit.shape.paths) if lead else []
    flat = [item for _, items in lists for item in items]
    rest = without(
        with_lists(fit.payload, {path: [] for path, _ in lists}),
        derived_of(fit.shape, (key, *(path for path, _ in lists))),
    )

    def cut_of(kept: int) -> Cut:
        remaining = len(text) - kept if fit.offset is not None else None
        return Cut(reason=fit.reason, dropped=len(flat) or None, clipped=1, remaining=remaining)

    base = fit.measure.whole(fit.with_cut({**rest, key: ""}, cut_of(0), fit.placeholder()))
    # A cut that keeps no character is no answer, and its continuation would read the same
    # range again: it is refused for the least that keeps one.
    least = base + fit.measure.text(text[:1])
    if least > fit.chars:
        raise fit.refuse(least)
    kept = fit.measure.prefix(text, fit.chars - base)
    for _ in range(_RANGE_TRIES):
        cut = cut_of(kept)
        payload = fit.with_cut({**rest, key: text[:kept]}, cut, fit.text_next(kept))
        over = fit.measure.whole(payload) - fit.chars
        if over <= 0:
            kept_counts = _kept_counts(lists, 0, fit.offset)
            return Fitted(payload, [*fit.skipped, *flat], cut, kept_counts)
        kept -= over
        if kept < 1:
            break
    raise fit.refuse(least)


def ledger_cut(cut: Cut | None) -> str:
    """A cut as the ledger records it, `<reason>:<dropped>:<clipped>`; '' for none."""
    if cut is None:
        return ""
    return f"{cut.reason}:{cut.dropped or 0}:{cut.clipped or 0}"


async def fit_answer(
    op: Operation,
    result: Any,
    payload: Any,
    *,
    input_obj: BaseModel,
    auth: AuthInfo | None,
    measure: Measure,
    render: Callable[[NextCall], dict[str, Any] | None] | None = None,
) -> Fitted:
    """`payload`, the reply a transport sends for `result`, fitted to the request's budget
    by `op`'s shape, with the parker `PARKERS` names for it. The ledger row records the
    budget and the cut, the fit's or else the one an op that fits itself made
    (`request_work.note_reply`). A cut the op made, or one that left out or clipped an item,
    is counted: a page within its budget that names the rest of its list is no cut to the
    budget. A reply that is no object, or of an op with no shape, is sent as it is, and so
    is one with no budget unless its call continues a cut answer (`resume_at`)."""
    budget, shape, at = current_budget(), shape_of(op), resume_at(input_obj)
    if shape is None or not isinstance(payload, dict) or (budget.chars is None and at is None):
        return Fitted(payload)
    if budget.chars is not None:
        request_work.note_reply(budget.chars)
    factory = PARKERS.get(op.name)
    fitted = await fit_reply(
        payload,
        budget,
        op=op.name,
        args=lambda: input_obj.model_dump(mode="json", exclude_unset=True),
        shape=shape,
        measure=measure,
        park=factory(result, auth, input_obj) if factory is not None else None,
        result=result,
        render=render,
        resume_at=at,
    )
    cut = fitted.cut or (_own_cut(payload) if shape.kind == "self" else None)
    if cut is not None and budget.chars is not None:
        request_work.note_reply(budget.chars, ledger_cut(cut))
        if fitted.cut is None or fitted.cut.dropped or fitted.cut.clipped:
            metrics.record_reply_cut(
                shape.kind if op.reply_shape is not None else "default", cut.reason
            )
    return fitted


def resume_at(input_obj: BaseModel) -> ResumeAt | None:
    """Where the earlier pages of a call that continues a cut answer stopped, from its
    `ReplyResume` fields; None for a call that sends no `reply_offset`."""
    offset = getattr(input_obj, "reply_offset", None)
    if offset is None:
        return None
    item_offset = getattr(input_obj, "reply_item_offset", None) or 0
    return ResumeAt(offset, item_offset, getattr(input_obj, "reply_set", None))


def _own_cut(payload: dict[str, Any]) -> Cut | None:
    """The cut an answer carries, without its continuations, which the transport has
    rendered for the connection in a form `NextCall` does not read."""
    own = payload.get("cut")
    if not isinstance(own, dict):
        return None
    return Cut.model_validate({k: v for k, v in own.items() if k not in ("next", "next_live")})
