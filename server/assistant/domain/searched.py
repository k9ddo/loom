"""What an answer's searches covered: the filters each one ran with, in words, and the
union of the coverage blocks its reads returned.

Both come from the receipts of calls the answer made and the server accepted, never
from the answer's text. A source a search names is one its source filter matched by
name among the sources the caller reads, which refuses any other (`unknown_source`), so
a name in `searched` is the source's own name as the catalogue lists it. Pure: the
receipts are the app layer's (`server.assistant.app.tools.Receipt`).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC
from typing import Any, Final, Protocol

from pydantic import AwareDatetime, TypeAdapter
from pydantic import ValidationError as PydanticValidationError

from server.core.past_time import Gap
from server.core.read_envelope import (
    NARROWING_REASONS,
    Coverage,
    CoverageNotes,
    LegCoverage,
    LegState,
    SourceCoverage,
    SourceState,
    TrimmedReason,
    WithheldReason,
    coverage_notes,
    finish_coverage,
)

# What `searched` says for a search that names no source.
ALL_SOURCES: Final = "all sources"
# The search ops and the inputs of each that narrow what it reads: a search is named in
# `searched` by them, and an answer's repeat of a search is one with the same query and
# the same filters (`server.assistant.app.tools`).
SEARCH_FILTERS: Final[Mapping[str, tuple[str, ...]]] = {
    "knowledge.search": ("sources", "kinds", "tags", "uri_prefix", "since", "until", "date"),
    "knowledge.grep": ("uri_prefix",),
    "search.query": ("sources", "kinds", "tags", "uri_prefix", "since", "until", "date"),
}
# The ops whose answer carries the shared coverage block. `knowledge.get`'s `coverage`
# is a report of the document's extraction, not one.
COVERAGE_OPS: Final = frozenset(
    {"knowledge.search", "memory.search", "insights.query", "search.query"}
)

# How far each leg state falls short of a whole read: of one leg's entries in several
# blocks, the one that falls furthest short stands for the leg. A skip the request
# narrowed falls short of nothing, so it ranks below a search.
_LEG_RANK: Final[Mapping[LegState, int]] = {
    "searched": 0,
    "skipped": 1,
    "partial": 2,
    "not_found": 3,
    "rate_limited": 4,
    "cut_off": 5,
    "unavailable": 6,
    "refused": 7,
}
_NARROWED_RANK: Final = -1
_SOURCE_RANK: Final[Mapping[SourceState, int]] = {
    "current": 0,
    "behind": 1,
    "paused": 2,
    "not_syncing": 3,
    "unknown": 4,
}
_INSTANT: Final = TypeAdapter(AwareDatetime)


class ReceiptView(Protocol):
    """One call an answer made and the server answered."""

    @property
    def op(self) -> str: ...
    @property
    def arguments(self) -> Mapping[str, Any]: ...
    @property
    def result(self) -> Mapping[str, Any]: ...


def searched(receipts: Iterable[ReceiptView]) -> list[str]:
    """One entry per search receipt, each distinct entry once, in first-seen order: its
    `sources` joined by ", ", else `ALL_SOURCES`, then its other filters inside one pair
    of parentheses, joined by "; ": "kind <k>" per kind, "tag <t>" per tag, "under <p>"
    per prefix, then its window, "<date> <since> to <until>", "<date> since <since>" or
    "<date> until <until>", with each instant as its UTC date and <date> `modified` or
    `created`."""
    return list(dict.fromkeys(_entry(r.arguments) for r in receipts if r.op in SEARCH_FILTERS))


def _entry(arguments: Mapping[str, Any]) -> str:
    base = ", ".join(_texts(arguments.get("sources"))) or ALL_SOURCES
    qualifiers = [
        *(f"kind {kind}" for kind in _texts(arguments.get("kinds"))),
        *(f"tag {tag}" for tag in _texts(arguments.get("tags"))),
        *(f"under {prefix}" for prefix in _texts(arguments.get("uri_prefix"))),
    ]
    if window := _window(arguments):
        qualifiers.append(window)
    return f"{base} ({'; '.join(qualifiers)})" if qualifiers else base


def _texts(value: Any) -> list[str]:
    return [v for v in value if isinstance(v, str) and v] if isinstance(value, list) else []


def _window(arguments: Mapping[str, Any]) -> str:
    since, until = arguments.get("since"), arguments.get("until")
    basis = "created" if arguments.get("date") == "created" else "modified"
    if since and until:
        return f"{basis} {_day(since)} to {_day(until)}"
    if since:
        return f"{basis} since {_day(since)}"
    if until:
        return f"{basis} until {_day(until)}"
    return ""


def _day(value: Any) -> str:
    """An instant the search accepted, as its UTC date; as sent when it does not read as
    one."""
    try:
        return _INSTANT.validate_python(value).astimezone(UTC).date().isoformat()
    except PydanticValidationError:
        return str(value)


def coverage_union(receipts: Iterable[ReceiptView]) -> Coverage | None:
    """The union of the present-time coverage blocks of the `COVERAGE_OPS` receipts, in
    the summary view; None when none carries a block that reads as `Coverage`.

    A leg takes the entry that falls furthest short of a whole read (`_LEG_RANK`), with
    its reason and details, the hits summed, the longest time and the union of the
    namespaces. A source takes its worst state, the earliest sync and the largest lag
    bound. The withheld and trimmed counts take each reason's largest count, never a
    sum, since two searches can count one copy. Gaps and source notes are each kept once.
    A block that was not complete keeps the union incomplete."""
    blocks = [c for r in receipts if r.op in COVERAGE_OPS and (c := _block(r.result)) is not None]
    if not blocks:
        return None
    legs: dict[str, LegCoverage] = {}
    sources: dict[str, SourceCoverage] = {}
    withheld: dict[WithheldReason, int] = {}
    trimmed: dict[TrimmedReason, int] = {}
    gaps: dict[str, Gap] = {}
    notes = CoverageNotes()
    for block in blocks:
        for leg in block.legs:
            held = legs.get(leg.leg)
            legs[leg.leg] = leg if held is None else _leg(held, leg)
        for source in block.sources:
            known = sources.get(source.name)
            sources[source.name] = source if known is None else _source(known, source)
        for reason, n in block.withheld.items():
            withheld[reason] = max(withheld.get(reason, 0), n)
        for why, n in block.trimmed.items():
            trimmed[why] = max(trimmed.get(why, 0), n)
        for gap in block.gaps:
            gaps.setdefault(gap.model_dump_json(), gap)
        notes.add(_notes(block))
    union = Coverage(
        complete=True,
        legs=list(legs.values()),
        sources=list(sources.values()),
        withheld=withheld,
        trimmed=trimmed,
        gaps=list(gaps.values()),
        summary="",
    )
    coverage_notes(union, notes)
    return finish_coverage(
        union,
        empty=sum(leg.hits or 0 for leg in union.legs) == 0,
        view="summary",
        past_complete=False if any(not b.complete for b in blocks) else None,
    )


def _block(result: Mapping[str, Any]) -> Coverage | None:
    """`result`'s coverage block as a present-time `Coverage`; None for none, one that
    does not validate, or one of another time."""
    raw = result.get("coverage")
    if not isinstance(raw, Mapping):
        return None
    try:
        block = Coverage.model_validate(raw)
    except PydanticValidationError:
        return None
    return block if block.clock is None else None


def _leg_rank(leg: LegCoverage) -> int:
    if leg.state == "skipped" and leg.reason in NARROWING_REASONS:
        return _NARROWED_RANK
    return _LEG_RANK[leg.state]


def _leg(held: LegCoverage, more: LegCoverage) -> LegCoverage:
    worse = more if _leg_rank(more) > _leg_rank(held) else held
    return worse.model_copy(
        update={
            "hits": _sum(held.hits, more.hits),
            "ms": _max(held.ms, more.ms),
            "namespaces": _union(held.namespaces, more.namespaces),
        }
    )


def _source(held: SourceCoverage, more: SourceCoverage) -> SourceCoverage:
    worse = more if _SOURCE_RANK[more.state] > _SOURCE_RANK[held.state] else held
    synced = [t for t in (held.last_synced_at, more.last_synced_at) if t is not None]
    return worse.model_copy(
        update={
            "last_synced_at": min(synced, default=None),
            "lag_bound_s": _max(held.lag_bound_s, more.lag_bound_s),
        }
    )


def _notes(block: Coverage) -> CoverageNotes:
    return CoverageNotes(
        sources=[
            *(("connect_to_read", note) for note in block.connect_to_read),
            *(("source_withheld", note) for note in block.source_withheld),
        ],
        rechecked=block.rechecked,
        recheck_unavailable=list(block.recheck_unavailable),
    )


def _sum(a: int | None, b: int | None) -> int | None:
    return None if a is None and b is None else (a or 0) + (b or 0)


def _max(a: int | None, b: int | None) -> int | None:
    return a if b is None else b if a is None else max(a, b)


def _union(a: Sequence[str] | None, b: Sequence[str] | None) -> list[str] | None:
    return None if a is None and b is None else sorted({*(a or ()), *(b or ())})


__all__ = [
    "ALL_SOURCES",
    "COVERAGE_OPS",
    "SEARCH_FILTERS",
    "ReceiptView",
    "coverage_union",
    "searched",
]
