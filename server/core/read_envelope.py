"""The fields every read reply shares: what the read covered, the request options it
served differently, where it was cut and the one call that continues it.

`Coverage` says what a read read and what it left out: each leg's state (a corpus
searched, cut off, skipped by the request), each source's sync state, the copies it
withheld and the hits a request option trimmed, and one fixed sentence for a person. An
answer about another time carries the same block with its past-time fields set
(`server.core.past_time.build_coverage`), and dumps exactly the keys that block always
had. Coverage counts only what the caller may read: an unread namespace is never named,
and an item whose access list excludes the caller is counted nowhere.

`principal_set_digest` names who asks, so a stored continuation is served to that
principal set only; the caller-side builder is `server.auth.context.principal_of`.

`ReplyBudget` is the request's reply budget in characters, the one home of the value:
the transport computes it (`server.transport.reply_budget.reply_budget`) and binds it
(`bind_budget`) around the handler, and a handler that fits its own answer reads it with
`current_budget()`, so no handler imports the transport.

A read also hands the builder notes (`CoverageNotes`): the sources in scope the caller
must connect and present an account to read or that an admin withheld, each by name and
never by item, and the served hits whose access could not be rechecked live, by ref.

`ABSENCE_SENTENCE`, `NARROWING_REASONS`, `LEG_WORDS`, `LIVE_LEG_WORDS`, `REASON_WORDS` and
`STATE_WORDS` are the one wording of coverage, here and outside the server:
`scripts/codegen/coverage_words.py` copies them, with ports of `leg_words` and
`leg_phrase`, to the dashboard's module and to the phrase fixture its ports test against,
so a change to any of them reruns it. The notes' words (`NOTE_WORDS`, `recheck_words`)
have no port: every view renders them inside `summary`.

No I/O: every plane's domain and api code may import this module.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from typing import Any, Final, Literal, get_args

from pydantic import BaseModel, ConfigDict, Field, SerializerFunctionWrapHandler, model_serializer

from server.core.past_time import Clock, Gap, KindCoverage, Precision, ValidBasis

LegState = Literal[
    "searched",
    "partial",
    "cut_off",
    "rate_limited",
    "unavailable",
    "skipped",
    "refused",
    "not_found",
]
# A leg skipped for one of these reasons was narrowed away by the request, so it is not
# selected and never makes the answer incomplete. A corpus the request did not ask for
# is not listed at all.
NARROWING_REASONS: Final[frozenset[str]] = frozenset(
    {"filtered_out", "no_query", "not_at_record_time", "identity", "owner", "order_recent"}
)
# A leg in one of these states served its read, `partial` with a part left unread.
SERVED_STATES: Final[frozenset[str]] = frozenset({"searched", "partial"})
# A leg partly searched for one of these reasons names, in `namespaces`, the readable
# namespaces a limit left unread.
UNREAD_REASONS: Final[frozenset[str]] = frozenset({"fanout_limit", "scope_ceiling"})
# A coverage leg's name, at most.
LEG_CHARS: Final = 80
SourceState = Literal["current", "behind", "not_syncing", "paused", "unknown"]
WithheldReason = Literal[
    "unverified_copy",
    "stale_copy",
    "acl_stale",
    "audience",
    "label",
    "changed_since_page",
    "unplaceable",
]
TrimmedReason = Literal["answer_first", "below_floor", "no_created_at", "archived"]
HeldBackReason = Literal[
    "home_fact_leads", "tracker_verdict_leads", "loom_output", "below_precision_floor"
]
CutReason = Literal["deadline", "cap", "limit", "hub", "nodes", "reply_budget", "transport_ceiling"]
CoverageView = Literal["summary", "full"]
# Why a source in scope served the caller nothing: the caller must connect and present
# an account to read it, or an admin has not acknowledged what it exposes.
NoteReason = Literal["connect_to_read", "source_withheld"]

# not a setting: the summary view's size; test_the_summary_view_fits_its_bound names its case
SUMMARY_VIEW_MAX_CHARS = 1_000
# not a setting: the summary sentence is fixed wording, the same on every deployment
SUMMARY_NAMES_MAX = 5

# The one wording of the absence rule; tool descriptions that state it start with it.
ABSENCE_SENTENCE: Final = "An empty result is not evidence of absence."
# A leg as the summary sentence names it. `live:<name>` reads `LIVE_LEG_WORDS` and the
# name, and a leg with no entry reads as its own name.
LEG_WORDS: Final = {
    "memory": "memory",
    "knowledge": "documents",
    "profile": "the profile",
    "conversations": "conversations",
    "tracker": "issues and releases",
    "catalog": "the catalogue",
    "skills": "skills",
    "live": "live sources",
    # The sections of a context pack that no search names otherwise.
    "other_namespaces": "other namespaces",
    "working_memory": "working memory",
    "namespace_health": "namespace health",
    "namespace_guide": "the namespace guide",
    "mentor": "mentor notes",
    "memory_stack": "the memory stack",
}
LIVE_LEG_WORDS: Final = "live source"
# Why a leg is in the state it is, in words. A leg that failed may carry an error code
# instead, which has no words and adds none.
REASON_WORDS: Final = {
    "filtered_out": "your filters leave it out",
    "no_query": "needs words to search",
    "order_recent": "not used when ordering by date",
    "not_at_record_time": "no past-time view",
    "identity": "needs a user or session",
    "audience": "not readable by the audience",
    "not_permitted": "not permitted",
    "deadline": "ran out of time",
    "timeout": "timed out",
    "hits": "result cap reached",
    "bytes": "size cap reached",
    "series": "series cap reached",
    "breaker_open": "paused after repeated failures",
    "fanout_limit": "too many namespaces",
    "scope_ceiling": "past the scope limit",
    "not_configured": "not configured",
    "sources_unread": "source states could not be read",
    "cards_unread": "source cards could not be read",
    "lexical_capped": "very common words ranked over a sample",
    "budget": "too many live calls at once",
    "registration_refused": "its checks failed",
    "reach_unverified": "access could not be verified",
    "upstream_error": "the source answered with an error",
    "mapping_changed": "its tool changed and needs approval",
    "owner": "another person's connected account",
    "kind": "its kind is not searched live",
    "source_limit": "past the live source limit",
}
# The leg reasons: a new one is a new entry of `REASON_WORDS`, so every reason has words.
LEG_REASONS: Final[frozenset[str]] = frozenset(REASON_WORDS)
# A leg state in words. `searched` and `partial` have none: each has its own clause.
STATE_WORDS: Final = {
    "cut_off": "cut off",
    "rate_limited": "rate limited",
    "unavailable": "unavailable",
    "skipped": "skipped",
    "refused": "refused",
    "not_found": "not found",
}
_SOURCE_STATE_LEADS: Final = {
    "behind": "Behind",
    "not_syncing": "Not syncing",
    "paused": "Paused",
    "unknown": "Sync state unknown",
}
# Each count's words after its number; `_ONE_WORDS` holds the few that change for one.
_WITHHELD_WORDS: Final = {
    "unverified_copy": "unverified copies",
    "stale_copy": "stale copies",
    "acl_stale": "with a stale access list",
    "audience": "not readable by the audience",
    "label": "labelled for other readers",
    "changed_since_page": "changed since the page was made",
    "unplaceable": "outside their source's scope",
}
_TRIMMED_WORDS: Final = {
    "answer_first": "held back by a leading answer",
    "below_floor": "below the similarity floor",
    "no_created_at": "without a creation date",
    "archived": "archived",
}
_ONE_WORDS: Final = {"unverified_copy": "unverified copy", "stale_copy": "stale copy"}
# The lead of each source note's clause; the names and their links follow.
NOTE_WORDS: Final[dict[NoteReason, str]] = {
    "source_withheld": "Withheld until an admin acknowledges what the source exposes",
    "connect_to_read": "Connect and present your account to read",
}


class NextCall(BaseModel):
    """The one call that continues or completes a read.

    It names no tool: `server.transport.next_render.render_next` takes the tool from the
    registry for the connection that asks.
    """

    model_config = ConfigDict(extra="forbid")

    # The op to call.
    op: str = Field(min_length=1, max_length=64)
    # The arguments to call it with.
    arguments: dict[str, Any] = Field(default_factory=dict)


class Applied(BaseModel):
    """A request option the read served differently from how it was asked."""

    # The input field.
    field: str
    # The value the request sent.
    requested: Any
    # The value the read used.
    served: Any
    # The setting that bounded it, when one did, by its settings field name.
    setting: str | None = None
    # Why it was served differently, as a code (`no_query`).
    reason: str | None = None


class Cut(BaseModel):
    """Where a reply was cut, what it left out and the call that reads the rest."""

    reason: CutReason
    # Items left out.
    dropped: int | None = Field(default=None, ge=0)
    # Items served in part.
    clipped: int | None = Field(default=None, ge=0)
    # Items still to read, when known.
    remaining: int | None = Field(default=None, ge=0)
    # The call that reads the rest.
    next: NextCall | None = None
    # The call that reads the rest of the live results.
    next_live: NextCall | None = None


class _NullsLeftOut(BaseModel):
    """A part of the coverage block that leaves out its null fields.

    A leg or a source then carries no list of nulls.
    """

    @model_serializer(mode="wrap")
    def _without_nulls(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return {k: v for k, v in handler(self).items() if v is not None}


class VectorLeg(_NullsLeftOut):
    """The vector index method one namespace's leg read with."""

    namespace: str
    method: str
    # Why the method's index was not used, when it was not.
    skipped: str | None = None


class RerankLeg(_NullsLeftOut):
    """The second-stage reranker a leg's head went through, or why it did not."""

    endpoint: str
    state: Literal["applied", "skipped"]
    reason: str | None = None


class HeldBack(BaseModel):
    """Hits a leg held back behind a leading answer, and why."""

    count: int = Field(ge=1)
    reason: HeldBackReason


class LegCoverage(_NullsLeftOut):
    """One corpus or source a read searched: its state and why."""

    # memory, knowledge, profile, conversations, tracker, catalog, live, or live:<name>.
    leg: str = Field(min_length=1, max_length=LEG_CHARS)
    state: LegState
    # A `LEG_REASONS` value, or the error code of a leg that failed.
    reason: str | None = None
    # Hits the leg returned, when it reports them.
    hits: int | None = Field(default=None, ge=0)
    # Milliseconds the leg took.
    ms: int | None = Field(default=None, ge=0)
    # Seconds until a rate-limited or broken upstream takes the leg's next call.
    retry_after_s: float | None = Field(default=None, ge=0)
    # Namespaces the reason concerns, readable ones only (a fan-out or scope limit).
    namespaces: list[str] | None = None
    # How many more names the summary view left out of `namespaces`.
    namespaces_more: int | None = Field(default=None, ge=1)
    held_back: HeldBack | None = None
    vector: list[VectorLeg] | None = None
    rerank: RerankLeg | None = None
    lexical: str | None = None
    literal: str | None = None
    tier: str | None = None


class SourceNote(_NullsLeftOut):
    """A source in scope that served the caller nothing, by its name alone.

    A note never carries an item of the source or a count of its items."""

    model_config = ConfigDict(extra="forbid")

    name: str
    # The collection that holds the source, which the caller reads.
    namespace: str
    # Where the caller connects an account to read it; `connect_to_read` only.
    link: str | None = None


@dataclasses.dataclass
class CoverageNotes:
    """What a read hands the coverage builder beside its legs and counts. A producer
    extends a notes slot with `add` and never assigns it, so every producer's notes on
    one answer reach it; an answer served from several reads' hits takes a new slot
    that joins theirs (`joined`)."""

    sources: list[tuple[NoteReason, SourceNote]] = dataclasses.field(default_factory=list)
    # How many of the top hits the read rechecked live; None when it rechecked none.
    rechecked: int | None = None
    # The refs of served hits whose recheck failed, each once.
    recheck_unavailable: list[str] = dataclasses.field(default_factory=list)

    def add(self, other: CoverageNotes) -> None:
        """Take `other`'s notes after these: its source notes, the larger `rechecked`,
        and each ref these do not hold yet."""
        self.sources += other.sources
        self.rechecked = _larger(self.rechecked, other.rechecked)
        self.recheck_unavailable = _merged(self.recheck_unavailable, other.recheck_unavailable)

    @classmethod
    def joined(cls, *slots: CoverageNotes) -> CoverageNotes:
        """A new slot holding `slots`' notes in order. Adding to one of them instead would
        change the notes of the output that holds it."""
        notes = cls()
        for slot in slots:
            notes.add(slot)
        return notes


def _larger(held: int | None, more: int | None) -> int | None:
    return held if more is None else max(held or 0, more)


def _merged(held: list[str], more: list[str]) -> list[str]:
    return list(dict.fromkeys([*held, *more]))


class SourceCoverage(_NullsLeftOut):
    """A source a read drew on, and how current its copy is."""

    name: str
    kind: str
    # How the source is read: indexed, a rolling window, cached or live.
    mode: str | None = None
    state: SourceState
    last_synced_at: datetime | None = None
    # Seconds the source may lag before it reads `behind`.
    lag_bound_s: int | None = Field(default=None, ge=0)


# The keys a past-time block has always dumped, in their order; `as_of`,
# `retention_days` and `valid_basis` stay when null.
_PAST_KEYS: Final = (
    "clock",
    "known_as_of",
    "record_defaulted",
    "as_of",
    "namespace",
    "complete",
    "kinds",
    "gaps",
    "todays",
    "precision",
    "retention_days",
    "valid_basis",
    "summary",
)
# The keys of a present-time block, in their order, and those it always dumps.
_PRESENT_KEYS: Final = (
    "complete",
    "legs",
    "sources",
    "sources_current",
    "sources_more",
    "withheld",
    "trimmed",
    "gaps",
    "facet_counts_scope",
    "delegation",
    "connect_to_read",
    "source_withheld",
    "rechecked",
    "recheck_unavailable",
    "source_notes_more",
    "summary",
)
_ALWAYS_PRESENT: Final = frozenset(
    {"complete", "legs", "sources", "withheld", "trimmed", "summary"}
)
_UNSET: Final[tuple[Any, ...]] = (None, [], {})


class Coverage(BaseModel):
    """What a read covered and what it may leave out.

    A block with `clock` set answers a read of another time and dumps the past-time keys;
    one without dumps the present-time keys.
    """

    complete: bool
    legs: list[LegCoverage] = Field(default_factory=list)
    sources: list[SourceCoverage] = Field(default_factory=list)
    # How many sources the summary view left out because they are current.
    sources_current: int | None = None
    # How many more sources that are not current the summary view left out.
    sources_more: int | None = None
    withheld: dict[WithheldReason, int] = Field(default_factory=dict)
    trimmed: dict[TrimmedReason, int] = Field(default_factory=dict)
    gaps: list[Gap] = Field(default_factory=list)
    facet_counts_scope: str | None = None
    delegation: str | None = None
    # Sources in scope the caller must connect and present an account to read.
    connect_to_read: list[SourceNote] = Field(default_factory=list)
    # Sources in scope an admin withheld until they acknowledge what the source exposes.
    source_withheld: list[SourceNote] = Field(default_factory=list)
    # How many of the top hits were rechecked live.
    rechecked: int | None = None
    # The refs of served hits whose access could not be rechecked live; no view cuts it.
    recheck_unavailable: list[str] = Field(default_factory=list)
    # How many entries of `connect_to_read` and `source_withheld` the summary view left out.
    source_notes_more: int | None = None
    # The block in words.
    summary: str
    # Past-time fields, set exactly when the request named a time.
    # The clock the read used.
    clock: Clock | None = None
    # The record instant the read used.
    known_as_of: datetime | None = None
    # True when the request named no record time and the read used now.
    record_defaulted: bool | None = None
    # The world instant asked about, or null.
    as_of: datetime | None = None
    # The one namespace read.
    namespace: str | None = None
    kinds: list[KindCoverage] | None = None
    # What in the answer is today's state, not the state at the instants asked.
    todays: list[str] | None = None
    precision: Precision | None = None
    # The retention window in force, in days, or null.
    retention_days: int | None = None
    # Counts by the source of the world start; world questions only.
    valid_basis: ValidBasis | None = None

    @model_serializer(mode="wrap")
    def _one_shape(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if self.clock is None:
            keys = [k for k in _PRESENT_KEYS if k in _ALWAYS_PRESENT or data.get(k) not in _UNSET]
        else:
            extra = [k for k in _PRESENT_KEYS if k not in _PAST_KEYS and data.get(k) not in _UNSET]
            keys = [*_PAST_KEYS[:-1], *extra, "summary"]
        return {k: data[k] for k in keys if k in data}


class Envelope(BaseModel):
    """The reply fields every read op shares.

    An output mixes it in once it fills the fields.
    """

    coverage: Coverage | None = None
    # Request options served differently from how they were asked.
    applied: list[Applied] = Field(default_factory=list)
    truncated: bool = False
    cut: Cut | None = None
    # Request fields this server does not read.
    ignored_args: list[str] | None = None
    # How many namespaces the caller may read that the read did not.
    namespaces_unread_count: int | None = Field(default=None, ge=0)
    # True when the set a continuation reads changed since its first page.
    set_changed: bool | None = None


def coverage_add_leg(cov: Coverage, leg: LegCoverage) -> None:
    """Add `leg` to `cov`, in the place of an earlier entry of the same leg."""
    for i, held in enumerate(cov.legs):
        if held.leg == leg.leg:
            cov.legs[i] = leg
            return
    cov.legs.append(leg)


def coverage_withhold(cov: Coverage, reason: WithheldReason, n: int) -> None:
    """Count `n` items withheld for `reason`; a count below one changes nothing."""
    if n > 0:
        cov.withheld[reason] = cov.withheld.get(reason, 0) + n


def coverage_trim(cov: Coverage, reason: TrimmedReason, n: int) -> None:
    """Count `n` items a request option trimmed for `reason`; a count below one changes
    nothing."""
    if n > 0:
        cov.trimmed[reason] = cov.trimmed.get(reason, 0) + n


def coverage_note(cov: Coverage, reason: NoteReason, note: SourceNote) -> None:
    """Add `note` to `cov`'s list for `reason`, unless that list names its source."""
    held = cov.connect_to_read if reason == "connect_to_read" else cov.source_withheld
    if all((n.namespace, n.name) != (note.namespace, note.name) for n in held):
        held.append(note)


def coverage_notes(cov: Coverage, notes: CoverageNotes) -> None:
    """Add `notes` to `cov`: each source note (`coverage_note`), the larger `rechecked`,
    and each ref of a failed recheck once, in order."""
    for reason, note in notes.sources:
        coverage_note(cov, reason, note)
    cov.rechecked = _larger(cov.rechecked, notes.rechecked)
    cov.recheck_unavailable = _merged(cov.recheck_unavailable, notes.recheck_unavailable)


def selected_legs(legs: Iterable[LegCoverage]) -> list[LegCoverage]:
    """The legs the request selected: every leg but those it narrowed away."""
    return [leg for leg in legs if not _narrowed(leg)]


def _narrowed(leg: LegCoverage) -> bool:
    return leg.state == "skipped" and leg.reason in NARROWING_REASONS


def finish_coverage(
    cov: Coverage,
    *,
    empty: bool,
    view: CoverageView,
    past_complete: bool | None = None,
    vector_method: str | None = None,
) -> Coverage:
    """A copy of `cov` with `complete` and `summary` set from its parts, zero counts
    dropped and, under the summary view, cut until it fits `SUMMARY_VIEW_MAX_CHARS` or no
    cut is left.

    The answer is complete exactly when every selected leg was searched, every source
    is current, no source is left to connect (`connect_to_read`) or withheld by an
    admin (`source_withheld`), no copy was withheld and `past_complete` is not false; a
    trim never makes it incomplete, nor does a failed recheck, whose hit its stored
    access list admitted. `empty` says the answer holds no item. The summary view
    lists only the sources that are not current, counting the rest in
    `sources_current`, and only the live sources' legs that were not searched
    (`_folded_live_sources`), drops the vector entries that used `vector_method` (the
    configured method) and were not skipped, then cuts names into the `*_more` counts
    and sources and legs to their codes until the block fits (`_FITTING`). No cut drops
    a leg, a ref of a failed recheck or the summary, so more legs, legs not searched or
    long source names can keep a block above the bound."""
    out = cov.model_copy(deep=True)
    out.withheld = {r: n for r, n in out.withheld.items() if n > 0}
    out.trimmed = {r: n for r, n in out.trimmed.items() if n > 0}
    out.complete = (
        all(leg.state == "searched" for leg in selected_legs(out.legs))
        and all(s.state == "current" for s in out.sources)
        and not out.connect_to_read
        and not out.source_withheld
        and not out.withheld
        and past_complete is not False
    )
    out.summary = summary_sentence(out, empty=empty)
    if view == "summary":
        _summary_view(out, vector_method)
    return out


def present_coverage(
    legs: Iterable[LegCoverage],
    *,
    sources: Iterable[SourceCoverage] = (),
    withheld: Mapping[WithheldReason, int] | None = None,
    trimmed: Mapping[TrimmedReason, int] | None = None,
    empty: bool,
    view: CoverageView,
    vector_method: str | None = None,
    notes: CoverageNotes | None = None,
) -> Coverage:
    """The finished coverage (`view`) of a read of the present: `legs` in their order,
    the `sources` it drew on, the copies it `withheld` and the items a request option
    `trimmed`, by reason, and the `notes` its producers handed over. Every read that
    answers what is held now builds its block here. `empty` says the answer holds no
    item."""
    cov = Coverage(complete=True, summary="")
    for leg in legs:
        coverage_add_leg(cov, leg)
    cov.sources.extend(sources)
    for reason, n in (withheld or {}).items():
        coverage_withhold(cov, reason, n)
    for why, n in (trimmed or {}).items():
        coverage_trim(cov, why, n)
    if notes is not None:
        coverage_notes(cov, notes)
    return finish_coverage(cov, empty=empty, view=view, vector_method=vector_method)


def fanout_leg(
    leg: str, unread: Sequence[str], *, reason: str = "fanout_limit", hits: int | None = None
) -> LegCoverage:
    """Leg `leg` of a read over the caller's namespaces: searched, or partly searched
    when a limit (`reason`, one of `UNREAD_REASONS`) left the readable `unread` names
    out. `hits` counts what the answer holds, when the leg reports it."""
    if unread:
        return LegCoverage(leg=leg, state="partial", reason=reason, hits=hits, namespaces=[*unread])
    return LegCoverage(leg=leg, state="searched", hits=hits)


def fanout_coverage(
    leg: str, *, unread: Sequence[str], hits: int, view: CoverageView = "summary"
) -> Coverage:
    """The finished coverage (`view`) of a read with one leg over the caller's
    namespaces (`fanout_leg`, cut by the fan-out's limit). `hits` counts what the answer
    holds."""
    return present_coverage([fanout_leg(leg, unread, hits=hits)], empty=hits == 0, view=view)


def _summary_view(cov: Coverage, vector_method: str | None) -> None:
    cov.legs = _folded_live_sources(cov.legs)
    if cov.sources:
        current = sum(s.state == "current" for s in cov.sources)
        cov.sources_current = (cov.sources_current or 0) + current
        cov.sources = [s for s in cov.sources if s.state != "current"]
    if vector_method is not None:
        for leg in cov.legs:
            if leg.vector:
                kept = [v for v in leg.vector if v.method != vector_method or v.skipped]
                leg.vector = kept or None
    for cut in _FITTING:
        if _size(cov) <= SUMMARY_VIEW_MAX_CHARS:
            return
        cut(cov)


def _size(cov: Coverage) -> int:
    return len(json.dumps(cov.model_dump(mode="json")))


def _keep_namespaces(n: int) -> Callable[[Coverage], None]:
    def cut(cov: Coverage) -> None:
        for leg in cov.legs:
            rest = len(leg.namespaces or ()) - n
            if rest > 0:
                leg.namespaces_more = (leg.namespaces_more or 0) + rest
                leg.namespaces = (leg.namespaces or [])[:n] or None

    return cut


def _keep_sources(n: int) -> Callable[[Coverage], None]:
    def cut(cov: Coverage) -> None:
        rest = len(cov.sources) - n
        if rest > 0:
            cov.sources_more = (cov.sources_more or 0) + rest
            cov.sources = cov.sources[:n]

    return cut


def _keep_notes(n: int) -> Callable[[Coverage], None]:
    # The two lists of sources only: `recheck_unavailable` names served hits, and an
    # agent that asked for rechecks must tell each one it serves unchecked.
    def cut(cov: Coverage) -> None:
        for reason in get_args(NoteReason):
            held: list[SourceNote] = getattr(cov, reason)
            rest = len(held) - n
            if rest > 0:
                cov.source_notes_more = (cov.source_notes_more or 0) + rest
                setattr(cov, reason, held[:n])

    return cut


def _bare_sources(cov: Coverage) -> None:
    cov.sources = [SourceCoverage(name=s.name, kind=s.kind, state=s.state) for s in cov.sources]


def _skipped_vectors_only(cov: Coverage) -> None:
    for leg in cov.legs:
        if leg.vector:
            leg.vector = [v for v in leg.vector if v.skipped] or None


def _bare_legs(cov: Coverage) -> None:
    cov.legs = [
        LegCoverage(
            leg=leg.leg,
            state=leg.state,
            reason=leg.reason,
            namespaces=leg.namespaces,
            namespaces_more=leg.namespaces_more,
        )
        for leg in cov.legs
    ]


# The cuts that fit the summary view, in the order they apply while it is too long. The
# source notes go first, to five and then one per reason; the last three leave each leg
# its state, its reason and its names, then every name to the counts. No cut drops a
# leg, a ref of a failed recheck or the summary.
_FITTING: Final = (
    _keep_notes(SUMMARY_NAMES_MAX),
    _keep_notes(1),
    _keep_namespaces(1),
    _keep_sources(SUMMARY_NAMES_MAX),
    _keep_sources(1),
    _bare_sources,
    _skipped_vectors_only,
    _bare_legs,
    _keep_namespaces(0),
    _keep_sources(0),
)


def leg_words(leg: str) -> str:
    """The leg named `leg` as the summary sentence names it."""
    if leg.startswith("live:"):
        return f"{LIVE_LEG_WORDS} {leg.removeprefix('live:')}"
    return LEG_WORDS.get(leg, leg)


def leg_phrase(leg: str, state: str | None, reason: str | None) -> str:
    """`<leg words> (<state words>[: <reason words>])`. A state with no words
    (`searched`, `partial` or None) and a reason with no words (an error code or None)
    add nothing; with neither, the parenthesis is left out."""
    detail = ": ".join(
        p for p in (STATE_WORDS.get(state or ""), REASON_WORDS.get(reason or "")) if p
    )
    return f"{leg_words(leg)} ({detail})" if detail else leg_words(leg)


def _clause(lead: str, items: list[str]) -> str:
    return f"{lead}: {', '.join(items)}." if items else ""


def _names(names: list[str]) -> str:
    shown = ", ".join(names[:SUMMARY_NAMES_MAX])
    more = len(names) - SUMMARY_NAMES_MAX
    return f"{shown} and {more} more" if more > 0 else shown


def _folded_live_sources(legs: list[LegCoverage]) -> list[LegCoverage]:
    """`legs` less each live source's leg (`live:<name>`) that was searched, when the
    `live` leg is among them: its state and hits stand for those sources."""
    if not any(leg.leg == "live" for leg in legs):
        return legs
    return [leg for leg in legs if leg.state != "searched" or not leg.leg.startswith("live:")]


def _legs_clauses(legs: list[LegCoverage]) -> list[str]:
    selected = selected_legs(legs)
    searched = [leg_words(leg.leg) for leg in selected if leg.state == "searched"]
    partly = [leg_phrase(leg.leg, None, leg.reason) for leg in selected if leg.state == "partial"]
    missed = [
        leg_phrase(leg.leg, leg.state, leg.reason)
        for leg in selected
        if leg.state not in SERVED_STATES
    ]
    narrowed = [leg_phrase(leg.leg, None, leg.reason) for leg in legs if _narrowed(leg)]
    if searched:
        lead = f"Searched {', '.join(searched)}."
    else:
        # With no leg searched whole, the "Partly searched" clause opens the block: those
        # legs were searched, so "Searched nothing." would be false.
        lead = "" if partly else "Searched nothing."
    return [
        lead if legs else "",
        _clause("Partly searched", partly),
        _clause("Not searched", missed),
        _clause("Skipped by the request", narrowed),
    ]


def _sources_clause(sources: list[SourceCoverage]) -> str:
    parts = []
    for state, lead in _SOURCE_STATE_LEADS.items():
        names = [s.name for s in sources if s.state == state]
        if names:
            parts.append(f"{lead}: {_names(names)}.")
    return " ".join(parts)


def _note_clause(reason: NoteReason, notes: list[SourceNote]) -> str:
    # The sources of one kind share one link, so the clause names it once per group.
    by_link: dict[str | None, list[str]] = {}
    for note in notes:
        by_link.setdefault(note.link, []).append(note.name)
    groups = [
        f"{_names(names)} ({link})" if link else _names(names) for link, names in by_link.items()
    ]
    return f"{NOTE_WORDS[reason]}: {'; '.join(groups)}." if groups else ""


def recheck_words(n: int) -> str:
    """The sentence for `n` served hits whose access could not be rechecked live."""
    if n == 1:
        return "Access to 1 hit could not be rechecked live; it is served as last synced."
    return f"Access to {n} hits could not be rechecked live; they are served as last synced."


def _counts_clause(lead: str, counts: dict[str, int], words: dict[str, str]) -> str:
    items = [
        f"{n} {_ONE_WORDS.get(r, words[r]) if n == 1 else words[r]}"
        for r, n in counts.items()
        if n > 0
    ]
    return _clause(lead, items)


def summary_sentence(cov: Coverage, *, empty: bool) -> str:
    """The block in fixed words for a person: the legs searched, partly searched, not
    searched and skipped by the request, the sources that are not current, the sources
    an admin withheld or the caller must connect to read, the hits whose recheck
    failed, the withheld and trimmed counts, and `ABSENCE_SENTENCE` when the answer is
    empty or not complete. It names legs and reasons in words, never as codes, and
    names only readable things; a live source searched is named only through the
    `live` leg (`_folded_live_sources`). `empty` says the answer holds no item."""
    withheld = {r: cov.withheld.get(r, 0) for r in get_args(WithheldReason)}
    trimmed = {r: cov.trimmed.get(r, 0) for r in get_args(TrimmedReason)}
    clauses = [
        *_legs_clauses(_folded_live_sources(cov.legs)),
        _sources_clause(cov.sources),
        _note_clause("source_withheld", cov.source_withheld),
        _note_clause("connect_to_read", cov.connect_to_read),
        recheck_words(len(cov.recheck_unavailable)) if cov.recheck_unavailable else "",
        _counts_clause("Withheld", withheld, _WITHHELD_WORDS),
        _counts_clause("Trimmed by request options", trimmed, _TRIMMED_WORDS),
        ABSENCE_SENTENCE if empty or not cov.complete else "",
    ]
    return " ".join(c for c in clauses if c)


def principal_set_digest(
    *,
    org: str,
    subject: str,
    acting_party: str,
    audience: str,
    reach: Iterable[tuple[str, str]],
    read_claims: str = "",
) -> str:
    """Who asks, as 32 hex characters: the sha256 of the canonical JSON of the caller's
    org, subject, acting party, audience and `(namespace, role)` reach pairs, the pairs
    sorted and deduplicated, and of `read_claims` (what else in the token changes which
    rows it reads) when there are any. A stored continuation bound to it is served to
    the same principal set only. It reads no live grant: what the caller may read is
    checked again where content is served."""
    who: dict[str, Any] = {
        "org": org,
        "subject": subject,
        "acting_party": acting_party,
        "audience": audience,
        "reach": sorted({(ns, role) for ns, role in reach}),
    }
    if read_claims:
        who["read_claims"] = read_claims
    canonical = json.dumps(who, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()[:32]


# What bound a reply budget: the call's `reply_chars`, the connection's `?reply_chars=`,
# or the transport's ceiling (`mcp_reply_max_chars`).
BoundBy = Literal["call", "connection", "transport_ceiling"]


@dataclasses.dataclass(frozen=True)
class ReplyBudget:
    """The most characters a reply may hold, and what set that bound."""

    # None: no budget, as for an HTTP call that sends no `reply_chars`.
    chars: int | None = None
    bound_by: BoundBy | None = None
    # The call's `reply_chars` when a lower bound won; the reply names the clamp.
    clamped_from: int | None = None

    @property
    def cut_reason(self) -> CutReason:
        """The reason a reply cut to this budget names: the transport's ceiling, or a
        bound the call or its connection set."""
        return "transport_ceiling" if self.bound_by == "transport_ceiling" else "reply_budget"


NO_BUDGET: Final = ReplyBudget()
_BUDGET: ContextVar[ReplyBudget] = ContextVar("loom_reply_budget", default=NO_BUDGET)


def current_budget() -> ReplyBudget:
    """The request's reply budget; `NO_BUDGET` outside a call that set one."""
    return _BUDGET.get()


@contextmanager
def bind_budget(budget: ReplyBudget) -> Iterator[None]:
    """Run the body under `budget`; the transport binds it once per call."""
    token = _BUDGET.set(budget)
    try:
        yield
    finally:
        _BUDGET.reset(token)


@contextmanager
def budget_share(chars: int | None) -> Iterator[None]:
    """Run the body under at most `chars` of the reply budget: `current_budget()` answers
    the lower of the two, with the bound it had. None, or a request with no budget,
    changes nothing."""
    held = current_budget()
    if chars is None or held.chars is None or chars >= held.chars:
        yield
        return
    with bind_budget(dataclasses.replace(held, chars=max(chars, 0))):
        yield


def with_clamp(payload: dict[str, Any], budget: ReplyBudget) -> dict[str, Any]:
    """`payload` with the call's clamped `reply_chars` named in `applied`, with the
    setting that clamped it when the transport ceiling did: what the transport adds to a
    reply whose budget a lower bound set, and what a handler that fits itself measures."""
    if budget.bound_by == "transport_ceiling":
        applied = Applied(
            field="reply_chars",
            requested=budget.clamped_from,
            served=budget.chars,
            setting="mcp_reply_max_chars",
        )
    else:
        applied = Applied(field="reply_chars", requested=budget.clamped_from, served=budget.chars)
    held = payload.get("applied")
    entries = held if isinstance(held, list) else []
    return {**payload, "applied": [*entries, applied.model_dump(exclude_none=True)]}


# ------------------------------------------------------------------ the offset continuation

# The arguments by which a replayed call names where its earlier pages stopped
# (`server.operations.reply_shape.ReplyResume`).
RESUME_ARGS: Final = ("reply_offset", "reply_item_offset", "reply_set")


def value_at(payload: Mapping[str, Any], path: str) -> Any:
    """The value at the dotted `path`, or None."""
    value: Any = payload
    for key in path.split("."):
        value = value.get(key) if isinstance(value, Mapping) else None
    return value


def lists_at(payload: Mapping[str, Any], paths: Sequence[str]) -> list[tuple[str, list[Any]]]:
    """The lists at `paths`, in order; a path that is missing or holds no list is skipped,
    never created."""
    return [(path, value) for path in paths if isinstance(value := value_at(payload, path), list)]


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


@dataclasses.dataclass(frozen=True)
class Units:
    """An answer as an offset continuation counts its positions: the characters of its
    lead or text field, then its items in serve order."""

    # The lead (items) or text (ranges) field; None when the answer has none.
    field: str | None
    # Its value; '' when the answer holds no text there.
    text: str
    # The lists at the shape's paths, flattened in serve order; [] for a text answer.
    items: list[Any]


def serve_units(
    payload: Mapping[str, Any], *, kind: str, paths: Sequence[str], lead: str | None
) -> Units:
    """The units of `payload` cut by a shape of `kind` over `paths`: a text answer's field
    is its first path; a list answer's is its `lead`, served before the items."""
    field = paths[0] if kind == "ranges" and paths else lead if kind == "items" else None
    text = payload.get(field) if field is not None else None
    items = [] if kind != "items" else [i for _, held in lists_at(payload, paths) for i in held]
    return Units(field, text if isinstance(text, str) else "", items)


def reply_digest(units: Units) -> str:
    """32 hex characters naming `units`: a replay whose answer digests otherwise reads
    something other than the page it continues."""
    canonical = json.dumps(
        [units.field, units.text, units.items],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )
    return hashlib.blake2b(canonical.encode("utf-8", "surrogatepass"), digest_size=16).hexdigest()


def clip_field(item: Any, fields: Sequence[str]) -> str | None:
    """The field of `item` a cut clips: the longest of `fields` it holds as text, ties going
    to the first; None when it holds none."""
    best: str | None = None
    if isinstance(item, Mapping):
        for name in fields:
            text = item.get(name)
            if isinstance(text, str) and (best is None or len(text) > len(item[best])):
                best = name
    return best


@dataclasses.dataclass(frozen=True)
class Resumed:
    """An answer served from the position an offset continuation names."""

    payload: dict[str, Any]
    # The text from the position on ('' once it is all served).
    text: str
    # The items no earlier page served whole, the first cut by `item_offset`.
    items: list[Any]
    # The items earlier pages served whole, as the uncut answer holds them.
    skipped: list[Any]
    # The characters of the first item's clip field earlier pages served; 0 for none.
    item_offset: int
    # That field, as the uncut item holds it, so every page clips the same field.
    first_clip: str | None


def skip_served(
    payload: dict[str, Any],
    units: Units,
    *,
    paths: Sequence[str],
    offset: int,
    item_offset: int,
    clip: Sequence[str],
) -> Resumed:
    """`payload` without the first `offset` positions of `units`, its uncut answer: the text
    from `offset` while that lies inside it, else no text and the items from
    `offset - len(text)`, the first of them with its clip field (`clip_field`) starting at
    `item_offset`. An `item_offset` that does not fall inside an item's clip field is not
    one a page names, and is read as 0. An offset past the end serves no text and no item."""
    n = len(units.text)
    skipped = 0 if offset < n else min(offset - n, len(units.items))
    items = units.items[skipped:]
    first = clip_field(items[0], clip) if items else None
    if offset < n or first is None or not 0 < item_offset < len(items[0][first]):
        item_offset = 0
    else:
        items = [{**items[0], first: items[0][first][item_offset:]}, *items[1:]]
    out = dict(payload)
    if offset and units.field is not None and isinstance(out.get(units.field), str):
        out[units.field] = units.text[offset:]
    if skipped or item_offset:
        lists, at = {}, 0
        for path, held in lists_at(payload, paths):
            lists[path] = items[max(at - skipped, 0) : max(at + len(held) - skipped, 0)]
            at += len(held)
        out = with_lists(out, lists)
    return Resumed(
        payload=out,
        text=units.text[offset:],
        items=items,
        skipped=units.items[:skipped],
        item_offset=item_offset,
        first_clip=first,
    )


def offset_next(
    op: str, args: Mapping[str, Any], *, offset: int, item_offset: int, digest: str
) -> NextCall:
    """The call that reads the answer on from position `offset`, and `item_offset`
    characters into the item there: the call's other arguments as sent, without a null
    one, and `digest`, the uncut answer's. It names no tool: `render_next` fills one in
    per listing."""
    arguments = {k: v for k, v in args.items() if v is not None and k not in RESUME_ARGS}
    arguments["reply_offset"] = offset
    if item_offset:
        arguments["reply_item_offset"] = item_offset
    arguments["reply_set"] = digest
    return NextCall(op=op, arguments=arguments)
