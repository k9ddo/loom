"""Named document sets resolved under the caller's reach: the documents of one namespace,
and the mirrored copies of its sources the caller may read, that each set's fields keep,
as a `knowledge.search` with `order: "recent"` keeps them paged to its end.

A set holds no text. Each member is its address, title, tags, link and dates
(`DocSetRow`), read from its document row. Two passes fill a set, newest first in each:
the namespace's own documents (`search.recent_order`, `_PAGE` versions a read, each one
its source's head serves), then the mirrored copies a mirror pass admits for the caller
(`source_search.discover`). A document reachable both ways is counted once, as the
namespace's own, and a member whose document row is gone by the second read is left out.
A set stops at its document cap or its share of bytes (`Collected.more`), and a deadline
that cancels it keeps what it collected (`Collected.cut_off`). Every read runs as the
service user; the answer counts only what the caller may read.
"""

from __future__ import annotations

import asyncio
import dataclasses
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import datetime
from typing import NamedTuple

from server.core import pg, scan_slots
from server.core.datetimes import parse_iso_dt
from server.core.diagnostics import private_work
from server.core.errors import DocSetRefusedError
from server.core.evidence import clean_iso, clean_time
from server.core.read_envelope import (
    Coverage,
    LegCoverage,
    LegState,
    WithheldReason,
    present_coverage,
)
from server.embedding import get_embedder
from server.knowledge.api.models_docset import DocSetSpec
from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.knowledge.app import bm25 as knowledge_bm25
from server.knowledge.app import (
    copy_freshness,
    coverage_sources,
    coverage_tally,
    pg_serving,
    search,
    source_access,
    source_filter,
    source_search,
)
from server.knowledge.app.coverage_sources import Sources, SourcesUnread
from server.knowledge.app.knowledge_search import scoped_query
from server.knowledge.app.source_access import Admitted, ReadPlan
from server.knowledge.app.source_filter import SourceSelection
from server.knowledge.domain.date_range import date_range
from server.knowledge.domain.docset import DocSetRow
from server.knowledge.domain.document_access import public_tags
from server.knowledge.domain.search_match import check_every_token
from server.knowledge.domain.source_fields import display_link
from server.knowledge.store import documents
from server.knowledge.store.source_candidates import Leg

# The versions one read of the order statement returns: a deadline keeps every page read
# before it.
_PAGE = 1_000  # not a setting: a statement's page, well under any set's cap
# The longest title a member carries, in characters: at the largest cap a set stays near
# ten megabytes.
TITLE_CHARS = 512  # not a setting: the set's table holds no text, only what names it


@dataclass
class Collected:
    """What one set holds so far, by the address each member is served at, in the order
    it was kept. A cancelled set keeps what it held."""

    rows: dict[str, DocSetRow] = field(default_factory=dict)
    # Of `rows`, the members only a mirror holds.
    from_mirrors: int = 0
    # The documents left out for recording no creation time under `date: "created"`.
    no_created_at: int = 0
    # The encoded size of `rows`, by the measure the set was resolved with.
    bytes: int = 0
    # More documents matched than the set holds: its cap or its share of bytes stopped it.
    more: bool = False
    # The deadline cancelled the set before it finished.
    cut_off: bool = False
    # How long the set took to resolve, in milliseconds.
    ms: int = 0
    # Every address read so far, kept or left out: another version of one is not read.
    seen: set[str] = field(default_factory=set, repr=False)


@dataclass(frozen=True)
class Resolved:
    """A request's sets and what its coverage reports of their reads."""

    sets: dict[str, Collected]
    # The sources of the namespace with their sync states, or `SourcesUnread`.
    sources: Sources
    # The copies the reads left out for their state, by reason (`coverage_tally`).
    withheld: dict[WithheldReason, int]
    # A mirror pass could not be read: its copies are in no set.
    mirror_unread: bool

    def coverage(self) -> Coverage:
        """The coverage of the sets' reads, as one documents leg: cut off when the
        deadline cut a set; partly searched when the mirror pass could not be read
        (`reach_unverified`), when a set stopped at its cap (`hits`) or when the source
        states could not be read (`sources_unread`), the first that holds; else searched.
        Its hits count the documents the sets hold, each once."""
        sets = self.sets.values()
        documents = len({uri for s in sets for uri in s.rows})
        state: LegState = "partial"
        reason: str | None
        if any(s.cut_off for s in sets):
            state, reason = "cut_off", "deadline"
        elif self.mirror_unread:
            reason = "reach_unverified"
        elif any(s.more for s in sets):
            reason = "hits"
        elif isinstance(self.sources, SourcesUnread):
            reason = "sources_unread"
        else:
            state, reason = "searched", None
        leg = LegCoverage(leg="knowledge", state=state, reason=reason, hits=documents)
        no_created_at = sum(s.no_created_at for s in sets)
        return present_coverage(
            [leg],
            sources=[] if isinstance(self.sources, SourcesUnread) else self.sources,
            withheld=self.withheld,
            trimmed={"no_created_at": no_created_at} if no_created_at else None,
            empty=documents == 0,
            view="summary",
        )


async def check(org: str, namespace: str, name: str, spec: DocSetSpec) -> SourceSelection | None:
    """Refuse what a search refuses of set `name`'s fields, before any document is read:
    an `until` earlier than `since`, a `match: "all"` over too many words, more `sources`
    or `kinds` than `search_sources_max`, and a source name the caller cannot read in
    `namespace` (`errors.unknown_source`); and a `query` that holds no word, which a
    search ordered by date would read as no query, so the set would hold every document.
    Answers the sources `sources` and `kinds` select; None when it sends neither."""
    date_range(spec.since, spec.until)
    if spec.query is not None:
        words = knowledge_bm25.tokenize(spec.query)
        if not words:
            raise DocSetRefusedError(
                f"doc_sets names {name!r} with a query that holds no word to match (a run of "
                "three or more letters or digits): send contains for a shorter string, or "
                "leave query out",
                reason="doc_set_no_word",
                name=name,
            )
        if spec.match == "all":
            check_every_token(words)
    # top_k 0: a set names no page size of its own.
    source_filter.check_limits(top_k=0, sources=spec.sources, kinds=spec.kinds)
    return await source_filter.resolve(org, [namespace], sources=spec.sources, kinds=spec.kinds)


async def resolve(
    org: str,
    namespace: str,
    specs: Mapping[str, tuple[DocSetSpec, SourceSelection | None]],
    *,
    cap: int,
    byte_cap: int,
    measure: Callable[[DocSetRow], int],
    timeout_s: float,
) -> Resolved:
    """Every set of `specs` (each with its `check`ed selection), read at once, each up to
    `cap` documents and `byte_cap` bytes by `measure`. A set still reading after
    `timeout_s` is cancelled and keeps what it holds, `cut_off`; a set that raised fails
    the call with its error, and the others are cancelled. The namespace's source states
    are read beside the sets."""
    plan = await source_access.prepare(org, [namespace], keeps_stale=True)
    sets = {name: Collected() for name in specs}
    with coverage_tally.collect() as tally:
        tasks = {
            name: asyncio.create_task(_timed(reads, sets[name]), name="insights.doc_set")
            for name, (spec, chosen) in specs.items()
            if (reads := _reads(org, namespace, spec, chosen, plan, cap, byte_cap, measure))
        }
        _, sources = await coverage_sources.beside(
            _within(tasks, sets, timeout_s), org, [namespace], mirrors=plan.searched_sources
        )
    return Resolved(sets, sources, tally.counts(), plan.failed or plan.unread)


async def _timed(reads: _Reads, out: Collected) -> None:
    started = time.monotonic()
    try:
        await reads.fill(out)
    finally:
        out.ms = int((time.monotonic() - started) * 1000)


async def _within(
    tasks: Mapping[str, asyncio.Task[None]], sets: Mapping[str, Collected], timeout_s: float
) -> None:
    """Wait for `tasks` until `timeout_s` or the first that raises; cancel the rest and
    wait for them, so no read outlives the call. A set cancelled at the deadline is
    `cut_off`; the first error of a set that raised is raised."""
    if not tasks:
        return
    try:
        done, pending = await asyncio.wait(
            tasks.values(), timeout=timeout_s, return_when=asyncio.FIRST_EXCEPTION
        )
    finally:
        running = [t for t in tasks.values() if not t.done()]
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)
    for name, task in tasks.items():
        if task in done and (error := task.exception()) is not None:
            raise error
        if task in pending:
            sets[name].cut_off = True


class _Member(NamedTuple):
    """A version an order read returned, as `pg_serving` judges it, with the address it
    is served at (`source_uri`) and the row that stores it (`stored`)."""

    namespace: str
    source_uri: str
    revision: int
    doc_version: int
    dated_at: datetime | None
    stored: tuple[str, str]


@dataclass(frozen=True)
class _Reads:
    """One set's reads: its query, the plan its mirror pass reads under, and its caps."""

    org: str
    query: search.HybridSearchQuery
    plan: ReadPlan
    cap: int
    byte_cap: int
    measure: Callable[[DocSetRow], int]
    # `since` or `until` compare creation times: a document that records none is left out.
    by_creation: bool

    async def fill(self, out: Collected) -> None:
        with private_work() if self.plan.marked else nullcontext(), scan_slots.counting(self.org):
            if await self._own(out) and self.plan.discovery_sources:
                await self._mirrored(out)

    async def _own(self, out: Collected) -> bool:
        """The namespace's own documents, page by page; whether the set has room left."""
        after = None
        while True:
            order = await search.recent_order(dataclasses.replace(self.query, after=after))
            versions = [
                _Member(
                    r["namespace"],
                    r["source_uri"],
                    int(r["revision"]),
                    int(r["doc_version"]),
                    parse_iso_dt(r["dated_at"]),
                    (r["namespace"], r["source_uri"]),
                )
                for r in order.rows
            ]
            if pg.enabled():
                # A search ordered by date serves the versions the heads serve, and under
                # the ClickHouse authority each document's row dated latest.
                versions, _ = await pg_serving.keep_served(self.org, versions)
            if not await self._keep(versions, out, mirrored=False):
                return False
            if order.cut_at is None:
                return True
            after = order.cut_at

    async def _mirrored(self, out: Collected) -> None:
        """The mirrored copies the caller may read of documents the set has not read. The
        pool counts copies, not documents, so one that fills may stop short of more: the
        set is then flagged as cut."""
        namespace = self.query.namespaces[0]
        filled: dict[Leg, Admitted] = {}
        pools = await source_search.discover(
            self.plan,
            self.query,
            legs=("recent",),
            limit=self.cap - len(out.rows) + 1,
            ordinary={(namespace, uri) for uri in out.seen},
            filled=filled,
        )
        copies = [
            _Member(
                item.namespace,
                item.candidate["source_uri"].rsplit("#", 1)[0],
                0,
                0,
                parse_iso_dt(item.candidate.get("dated_at")),
                (item.candidate["namespace"], item.candidate["source_uri"]),
            )
            for item in pools.get("recent", [])
        ]
        if await self._keep(copies, out, mirrored=True) and filled:
            out.more = True

    async def _keep(self, versions: Sequence[_Member], out: Collected, *, mirrored: bool) -> bool:
        """Keep, in order, the first version of each document the set has not read, with
        what its document row says, until the set is full; whether it has room left. A
        copy whose source passed the withhold bound since the order read is left out, as
        a search hit is."""
        fresh: dict[str, _Member] = {}
        for v in versions:
            if v.source_uri not in out.seen:
                fresh.setdefault(v.source_uri, v)
        if not fresh:
            return True
        held = await copy_freshness.withheld_at(self.org, [v.stored for v in fresh.values()])
        kept = [v for v in fresh.values() if not held.hides(*v.stored)]
        found = {
            (r["namespace"], r["source_uri"]): r
            for r in await documents.set_members(self.org, [v.stored for v in kept])
        }
        for v in kept:
            out.seen.add(v.source_uri)
            row = found.get(v.stored)
            if row is None:
                continue  # retired since the order read: fail closed
            created = _epoch(clean_iso(row["created"]))
            if created is None and self.by_creation:
                out.no_created_at += 1
                continue
            member = DocSetRow(
                source_uri=v.source_uri,
                title=str(row["title"])[:TITLE_CHARS],
                tags=tuple(public_tags([str(t) for t in row["tags"] or ()])),
                source_link=display_link(str(row["source_link"] or "")) or "",
                dated_at=_epoch(v.dated_at),
                created_at=created,
            )
            size = self.measure(member)
            if len(out.rows) >= self.cap or out.bytes + size > self.byte_cap:
                out.more = True
                return False
            out.rows[v.source_uri] = member
            out.bytes += size
            out.from_mirrors += int(mirrored)
        return True


def _reads(
    org: str,
    namespace: str,
    spec: DocSetSpec,
    chosen: SourceSelection | None,
    plan: ReadPlan,
    cap: int,
    byte_cap: int,
    measure: Callable[[DocSetRow], int],
) -> _Reads | None:
    """The reads of one set; None when its source filter selects no source here."""
    if chosen is not None and not (chosen.homes and namespace in chosen.namespaces):
        return None
    by_creation = spec.date == "created" and (spec.since is not None or spec.until is not None)
    query = _query(org, namespace, spec, chosen)
    return _Reads(org, query, plan, cap, byte_cap, measure, by_creation)


def _query(
    org: str, namespace: str, spec: DocSetSpec, chosen: SourceSelection | None
) -> search.HybridSearchQuery:
    """The query a `knowledge.search` of `namespace` ordered by date reads `spec` with, a
    page at a time."""
    asked = KnowledgeSearchInput(
        org=org,
        namespace=namespace,
        query=spec.query or "",
        match=spec.match,
        contains=spec.contains,
        contains_whole=spec.contains_whole,
        tags=spec.tags,
        tags_every=spec.tags_every,
        uri_prefix=spec.uri_prefix,
        since=spec.since,
        until=spec.until,
        date=spec.date,
        order="recent",
        search_mode="lexical",
    )
    words = knowledge_bm25.tokenize(asked.query)
    return scoped_query(
        asked,
        [namespace],
        model=get_embedder().model_name,
        query_vec=[],
        top_k=_PAGE,
        words=words,
        tokens=words,
        recent=True,
        source_homes=chosen.homes if chosen is not None else (),
    )


def _epoch(value: datetime | str | None) -> int | None:
    """`value`, a time or its ISO text, as UTC epoch seconds (`clean_time`); None for
    none and for a time before 1971."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    at = clean_time(value)
    return int(at.timestamp()) if at is not None else None


__all__ = ["TITLE_CHARS", "Collected", "Resolved", "check", "resolve"]
