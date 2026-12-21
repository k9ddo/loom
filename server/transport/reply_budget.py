"""A read reply fitted to its reply budget, measured on what the transport sends.

The budget is the lowest of the call's `reply_chars`, the connection's `?reply_chars=` and,
over MCP, the live `mcp_reply_max_chars` (`reply_budget`). The transport binds it around
the handler (`read_envelope.bind_budget`) and fits the reply after its post-handler rows
(`fit_reply`), by the op's `ReplyShape`:

- `items` keeps the longest prefix of its lists in serve order, counts the rest in
  `cut.dropped`, clips at most one item that does not fit alone (in a text field,
  `ReplyShape.clip`), and names the call that reads the rest in `cut.next`: a parker's
  (`PARKERS`), else the shape's resume hook. A field rendered from a list the cut
  shortened or clipped in (`ReplyShape.derived`) is left out.
- `rows` drops trailing rows into `cut.dropped`, with no continuation.
- `ranges` cuts its text field, and leaves out the fields that describe the span it held
  (`ReplyShape.derived`).
- `self` (an op that fits itself) is cut only when its answer still does not fit, as a
  read op that declares no shape is. A shape that names the field holding the span its op
  paged (`ReplyShape.span`) offers its fields to narrow by only to an answer that holds
  one.
- `whole` is never cut: an answer that does not fit is refused.

A read op that declares no shape is cut in its largest top-level list, or its longest
top-level text when that is larger, as measured on the reply (`DEFAULT_SHAPE`). A cut an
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
from typing import Any, Final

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
    current_budget,
    with_clamp,
)
from server.memory.app.loom_search import parked
from server.observability import metrics
from server.operations.base import Operation
from server.operations.reply_shape import NARROW_HINTS, REPLY_CHARS_WIRE_MAX, ReplyShape
from server.settings import settings

# Room for what grows between the skeleton a refusal measures and a retry's reply: the
# digits of counts and the length of a continuation's arguments.
MIN_MARGIN_CHARS: Final = 64
# Ends a clipped text. A cut's `next` resumes after the clipped item, not inside it.
CLIP_MARKER: Final = "…[clipped: read the item by its address]"
# A continuation argument as long as the handles a parker writes, so a reply measured with
# it seldom overflows once the real continuation is filled in.
_PLACEHOLDER_ARG: Final = "0" * 64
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
PARKERS: dict[str, Callable[[Any, AuthInfo | None, BaseModel], ParkFn]] = {
    # The relevance searches park the hits a cut left out as references (`parked.park`).
    op: parked.parker(op)
    for op in ("search.query", "knowledge.search")
}


def parked_refs(op_name: str, budget: ReplyBudget) -> AbstractContextManager[object]:
    """The ref book a parker of `op_name` reads (`parked.ref_book`), bound around the
    handler and the fit; nothing for an op no parker serves, or a call with no budget,
    which is never cut."""
    parks = op_name in PARKERS and budget.chars is not None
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
# longest top-level text when that is larger. A declared `items` shape names its paths.
DEFAULT_SHAPE: Final = ReplyShape(kind="items")
# The top-level fields a default cut never shortens: the envelope's, the notes the
# transport adds and an answer's own continuation.
_NOT_CUT: Final = frozenset({*Envelope.model_fields, "degraded", "did_you_mean", "next"})


def _measured_shape(payload: dict[str, Any], measure: Measure) -> ReplyShape:
    """`DEFAULT_SHAPE` resolved on `payload`: `items` over its largest non-empty top-level
    list, else `ranges` over its longest top-level text, whichever is larger, each part
    measured once and none of `_NOT_CUT`. With neither, `ranges` with no field, which
    refuses."""
    fields = [(k, v) for k, v in payload.items() if k not in _NOT_CUT]
    lists = [(measure.item(v), k) for k, v in fields if isinstance(v, list) and v]
    texts = [(measure.text(v), k) for k, v in fields if isinstance(v, str)]
    largest, longest = max(lists, default=None), max(texts, default=None)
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
    """A reply as fitted: the payload to send, the items dropped in serve order, the
    fit's own cut (None when it cut nothing) and, for each list it shortened, its path and
    the items it kept of the items it held."""

    payload: dict[str, Any]
    dropped: list[Any] = dataclasses.field(default_factory=list)
    cut: Cut | None = None
    kept: dict[str, tuple[int, int]] = dataclasses.field(default_factory=dict)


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

    async def next_call(self, dropped: list[Any], kept: int) -> NextCall | None:
        """The call that reads what a cut leaves out: a parker's, else the resume hook's;
        rows have none."""
        if self.shape.kind == "rows":
            return None
        if self.park is not None:
            return await self.park(dropped, kept)
        if self.shape.resume is not None:
            return self.shape.resume(self.args, self.result, kept)
        return None

    def placeholder(self) -> NextCall | None:
        """A continuation at least as long as most real ones, for the skeleton's measure;
        None when the reply can have none."""
        if self.shape.kind == "rows" or (self.park is None and self.shape.resume is None):
            return None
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
) -> Fitted:
    """`payload` fitted to `budget` by `shape`, measured by `measure`. A call's `reply_chars`
    that a lower bound clamped is named in `applied`. `args` are the call's arguments as
    validated, or the function that dumps them, called only when a cut needs them; `result`
    the handler's answer (a resume hook reads it), `park` the parker of the dropped items,
    or of the rest of an answer that holds part of a list, and `render` the continuation as
    the connection calls it (HTTP's `{op, arguments}` when None). Raises
    `ReplyBudgetTooSmallError` when no cut keeps an item, clipped or whole, or a character
    of a range, or a `whole` reply does not fit."""
    if budget.chars is None:
        return Fitted(payload)
    if budget.clamped_from is not None:
        payload = with_clamp(payload, budget)
    size = measure.whole(payload)
    # Given nothing dropped, a parker names the rest of an answer that holds part of a list.
    if size <= budget.chars and (park is None or await park([], 0) is None):
        return Fitted(payload)
    paged = _paged_text(payload, shape)
    if shape.kind == "self" or (shape.kind == "items" and not shape.paths):
        # An answer its op did not fit is cut where it is largest. The fields to narrow by
        # of a shape that names a span narrow that span, which an answer its op did not
        # page (a read at a past time) holds none of and may refuse.
        shape = dataclasses.replace(
            _measured_shape(payload, measure),
            narrow=shape.narrow if shape.span is None or paged is not None else (),
            derived=shape.derived,
        )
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
    )
    if shape.kind == "whole":
        raise fit.refuse(size)
    if shape.kind in ("items", "rows"):
        return await _fit_items(fit)
    return await _fit_range(fit)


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


def lists_at(payload: dict[str, Any], paths: Sequence[str]) -> list[tuple[str, list[Any]]]:
    """The lists at `paths`, in order; a path that is missing or holds no list is skipped,
    never created."""
    return [(path, value) for path in paths if isinstance(value := _at(payload, path), list)]


def _at(payload: dict[str, Any], path: str) -> Any:
    """The value at the dotted `path`, or None."""
    value: Any = payload
    for key in path.split("."):
        value = value.get(key) if isinstance(value, dict) else None
    return value


def with_lists(payload: dict[str, Any], lists: Mapping[str, list[Any]]) -> dict[str, Any]:
    """`payload` with the list at each path replaced, copying only the dicts on the way."""
    out = dict(payload)
    for path, items in lists.items():
        *parents, last = path.split(".")
        node = out
        for key in parents:
            node[key] = dict(node[key])
            node = node[key]
        node[last] = items
    return out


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
    if base > fit.chars:
        raise fit.refuse(base + (_least(flat[0], fit) if flat else 0))
    # A list's derived fields ride with its last item: the skeleton left them out.
    derived = _derived_sizes(fit, lists)
    k, used = 0, base
    for item in flat:
        used += fit.measure.item(item) + derived.get(k, 0)
        if used > fit.chars:
            break
        k += 1
    room, clipped = fit.chars - base, None
    if k == 0 and flat:
        # The first item does not fit whole: it is clipped, or the reply of no item that
        # would be left is refused for the least a clip, or the item, needs.
        clipped = _clipped(flat[0], room, fit)
        if clipped is None:
            raise fit.refuse(base + _least(flat[0], fit))
        k = 1
    items = [clipped, *flat[1:]] if clipped is not None else flat
    while True:
        payload, cut = await _cut_items(fit, lists, items, k, clipped is not None)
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
        if clipped is None:
            room = fit.measure.item(flat[0]) if flat else 0
        room -= size - fit.chars
        clipped = _clipped(flat[0], room, fit) if flat else None
        if clipped is None:
            raise fit.refuse(size)
        items = [clipped, *flat[1:]]
    return Fitted(payload, flat[k:], cut, _kept_counts(lists, k))


def _derived_sizes(fit: _Fit, lists: list[tuple[str, list[Any]]]) -> dict[int, int]:
    """For the serve-order index of each list's last item, the room the fields rendered
    from the list take (`ReplyShape.derived`), which a reply keeping that item carries."""
    sizes: dict[int, int] = {}
    end = 0
    for path, items in lists:
        end += len(items)
        fields = [(f, _at(fit.payload, f)) for f in derived_of(fit.shape, (path,))]
        size = sum(fit.measure.item({f: v}) for f, v in fields if v is not None)
        if items and size:
            sizes[end - 1] = size
    return sizes


def _kept_counts(lists: list[tuple[str, list[Any]]], k: int) -> dict[str, tuple[int, int]]:
    """The path of each list the first `k` items in serve order shorten, and the items
    they keep of it, of all it held."""
    out: dict[str, tuple[int, int]] = {}
    for path, items in lists:
        if k < len(items):
            out[path] = (max(k, 0), len(items))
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
    fit: _Fit, lists: list[tuple[str, list[Any]]], items: list[Any], k: int, clipped: bool
) -> tuple[dict[str, Any], Cut]:
    payload = _shortened(fit, lists, items, k, clipped)
    cut = Cut(reason=fit.reason, dropped=len(items) - k, clipped=1 if clipped else None)
    return fit.with_cut(payload, cut, await fit.next_call(items[k:], k)), cut


def _clip_field(item: Any, shape: ReplyShape) -> str | None:
    """The field a cut clips in `item`: the longest text of the shape's `clip` fields it
    holds; None for an item of `rows`, or one that holds none of them."""
    if shape.kind != "items" or not isinstance(item, dict):
        return None
    texts = [(len(item[key]), key) for key in shape.clip if isinstance(item.get(key), str)]
    return max(texts)[1] if texts else None


def _clipped(item: Any, room: int, fit: _Fit) -> Any:
    """`item` with its clip field cut to fit `room` with the clip marker, or None when it
    has none or does not fit even with that text empty. Its address and its own
    continuation stay whole."""
    key = _clip_field(item, fit.shape)
    if key is None:
        return None
    room -= fit.measure.item({**item, key: ""}) + fit.measure.text(CLIP_MARKER)
    if room < 0:
        return None
    return {**item, key: item[key][: fit.measure.prefix(item[key], room)] + CLIP_MARKER}


def _least(item: Any, fit: _Fit) -> int:
    """The least room `item` takes in a reply: clipped to its marker, or whole when it
    cannot be clipped."""
    key = _clip_field(item, fit.shape)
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


async def _fit_range(fit: _Fit) -> Fitted:
    """The text field cut to what the rest of the reply leaves, without the fields that
    describe the span it held, with the hook's continuation when the shape has one."""
    key = _text_field(fit.payload, fit.shape)
    if key is None:
        raise fit.refuse(fit.measure.whole(fit.payload))
    text: str = fit.payload[key]
    resume = fit.shape.resume
    cut = Cut(reason=fit.reason, clipped=1)
    rest = without(fit.payload, derived_of(fit.shape, (key,)))
    placeholder = fit.placeholder() if resume is not None else None
    base = fit.measure.whole(fit.with_cut({**rest, key: ""}, cut, placeholder))
    # A cut that keeps no character is no answer, and its continuation would read the same
    # range again: it is refused for the least that keeps one.
    least = base + fit.measure.text(text[:1])
    if least > fit.chars:
        raise fit.refuse(least)
    kept = fit.measure.prefix(text, fit.chars - base)
    for _ in range(_RANGE_TRIES):
        next_call = resume(fit.args, fit.result, kept) if resume is not None else None
        payload = fit.with_cut({**rest, key: text[:kept]}, cut, next_call)
        over = fit.measure.whole(payload) - fit.chars
        if over <= 0:
            return Fitted(payload, [], cut)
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
    budget. A reply that is no object, or of an op with no shape, is sent as it is."""
    budget, shape = current_budget(), shape_of(op)
    if budget.chars is None or shape is None or not isinstance(payload, dict):
        return Fitted(payload)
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
    )
    cut = fitted.cut or (_own_cut(payload) if shape.kind == "self" else None)
    if cut is not None:
        request_work.note_reply(budget.chars, ledger_cut(cut))
        if fitted.cut is None or fitted.cut.dropped or fitted.cut.clipped:
            metrics.record_reply_cut(
                shape.kind if op.reply_shape is not None else "default", cut.reason
            )
    return fitted


def _own_cut(payload: dict[str, Any]) -> Cut | None:
    """The cut an answer carries, without its continuations, which the transport has
    rendered for the connection in a form `NextCall` does not read."""
    own = payload.get("cut")
    if not isinstance(own, dict):
        return None
    return Cut.model_validate({k: v for k, v in own.items() if k not in ("next", "next_live")})
