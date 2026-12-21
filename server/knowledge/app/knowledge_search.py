"""knowledge.search over one namespace or the caller's namespaces, the addressed one
and the private ones first: in hybrid mode the vector, BM25 and exact-key legs fused
by weighted reciprocal rank, each under the request's filters, under `literal: "auto"`
the literal leg, whose matches rank first, and under `rewrite: "on"` the rewrite leg.
The hits fused are then ranked by the request's preferences (`prefer`).
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import heapq
import logging
from contextlib import nullcontext, suppress
from typing import TYPE_CHECKING, Any, NamedTuple

from server.auth import sharing
from server.auth.fanout import namespaces_to_search
from server.core import request_work, scan_slots
from server.core.cursor_envelope import filters_digest
from server.core.datetimes import utc_now
from server.core.diagnostics import private_work
from server.core.errors import ValidationError
from server.core.evidence import hit_ref, ordered_matches
from server.core.read_envelope import (
    Applied,
    Coverage,
    LegCoverage,
    TrimmedReason,
    fanout_leg,
    present_coverage,
)
from server.core.vectors.private_first import search_private_first
from server.embedding import get_embedder
from server.embedding.bound import bounded_embed
from server.embedding.documents import fit_inputs
from server.identity.app import namespace_visibility
from server.identity.app.namespace_lifecycle import reach_of
from server.knowledge.api.models_docset import LiteralOutcome
from server.knowledge.api.models_knowledge import (
    KnowledgeSearchInput,
    KnowledgeSearchOutput,
    VectorIndexSkip,
    _SearchHit,
)
from server.knowledge.api.models_live_search import (
    KnowledgeLiveHit,
    KnowledgeLiveResults,
    LiveSourceOutcome,
    LiveSourceRef,
)
from server.knowledge.app import (
    coverage_tally,
    discussion_hits,
    document_rules,
    hit_copies,
    hit_documents,
    hit_evidence,
    hit_marks,
    hit_priors,
    lexical_leg,
    lifecycle,
    links_read,
    live_search,
    rewrite_leg,
    source_filter,
    source_publication,
    vector_index_read,
)
from server.knowledge.app import gaps as gaps_app
from server.knowledge.app.coverage_sources import Sources, SourcesUnread, beside
from server.knowledge.app.marks_read import Key
from server.knowledge.app.readable import readable_namespaces, readable_subset
from server.knowledge.app.source_access import ReadPlan
from server.knowledge.app.source_corpus import LostCorpus
from server.knowledge.app.source_filter import SourceSelection
from server.knowledge.app.source_search_proofs import SearchProofs
from server.knowledge.domain import lifecycle as lifecycle_domain
from server.knowledge.domain import mark_notes, search_cursor
from server.knowledge.domain.chunking import embedding_text
from server.knowledge.domain.date_range import date_range
from server.knowledge.domain.docset import DocSetFilter
from server.knowledge.domain.document_review import ReviewRules
from server.knowledge.domain.hit_folding import Document
from server.knowledge.domain.search_cursor import PageEdge, Position
from server.knowledge.domain.search_match import check_every_token
from server.knowledge.domain.search_order import (
    UNSCORED_SOURCE,
    RecentClamp,
    check_recent,
    clamp_recent,
    copy_position,
    listing_filters,
    newest_first,
)
from server.knowledge.store.documents import PageDocument
from server.llm import endpoint_posture
from server.memory.app.log_once import LogOnce
from server.memory.app.read_receipts import note_document
from server.memory.domain.use_guidance import document_guidance
from server.observability import degradations, metrics
from server.settings import local_rerank_alias, settings

log = logging.getLogger(__name__)

# The edge of a page whose every read reached its end: no document follows it.
_READ_TO_THE_END = PageEdge()

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from server.embedding import Embedder
    from server.knowledge.app.search import ChunkHit, HybridSearchQuery
    from server.knowledge.app.search_legs import LegPools
    from server.knowledge.app.source_ranking import RankedHit
    from server.knowledge.app.source_search_passes import SearchPasses

# A hit this close (cosine similarity) answers the query: as a first-pass hit it ends a
# private-first search before its public pass, and it ranks ahead of noise sections.
PRIVATE_HIT_THRESHOLD = 0.30

# A rejected deployment default is logged once per value, not once per search.
_BAD_DEFAULT_LOGGED = LogOnce()


class _Head(NamedTuple):
    """What the reads of a ranking's head found (`_SearchRenderer._head`)."""

    # The document rows read, by stored address; None when none was read.
    found: dict[Key, PageDocument] | None
    # The archives and grades the page serves.
    lifecycles: lifecycle_domain.LifecycleMap | None
    # Each replaced document's replacer among the head's, as served.
    replaced: dict[Document, Document]
    # The stored documents a live document replaces.
    superseded: frozenset[Document]


@dataclasses.dataclass(frozen=True)
class _SearchRenderer:
    input: KnowledgeSearchInput
    embedder: Embedder
    query_vec: list[float]
    endpoint: str
    pool: int
    skipped: list[str]
    marked: bool
    document_fields: bool
    # Where the ordinary pass of a search ordered by date stopped: the edge of a render
    # that is given none, as the fallback without the mirrored copies is.
    ordinary_edge: PageEdge = _READ_TO_THE_END
    # What ranked the search's vector legs, as the passes behind every render recorded it.
    vector: vector_index_read.Report = dataclasses.field(default_factory=vector_index_read.Report)
    # The pages the search's lexical legs returned, recorded the same way.
    lexical: lexical_leg.Report = dataclasses.field(default_factory=lexical_leg.Report)
    # Whether a render that answers nothing records a miss (`_missed`).
    gaps: bool = True
    # The literal leg's terms the search ran (`literal_terms_for`); () for none.
    literals: tuple[str, ...] = ()
    # What a search ordered by date served otherwise than sent; None for any other.
    clamp: RecentClamp | None = None
    # `rewrite: "on"` served off, and why (`rewrite_leg.resolve`); None otherwise.
    rewrite: Applied | None = None

    async def render(
        self,
        rows: list[tuple[str, list[ChunkHit]]],
        dropped: int,
        proofs: SearchProofs | None = None,
        edge: PageEdge | None = None,
    ) -> KnowledgeSearchOutput:
        """`edge` is where the reads behind `rows` stopped, for a search ordered by date;
        None for the ordinary pass's own."""
        with private_work() if self.marked else nullcontext():
            return await self._render(rows, dropped, proofs, edge or self.ordinary_edge)

    async def _render(
        self,
        rows: list[tuple[str, list[ChunkHit]]],
        dropped: int,
        proofs: SearchProofs | None,
        edge: PageEdge,
    ) -> KnowledgeSearchOutput:
        literal = self.input.contains is not None
        if self.input.order == "recent":
            all_hits = _newest_first([_as_search_hits([group], literal=literal) for group in rows])
        else:
            all_hits = _as_search_hits(rows, literal=literal)
            all_hits.sort(
                key=lambda hit: ("literal" in hit.matched_by, hit.score, hit.similarity),
                reverse=True,
            )
        option = self.input.lifecycle
        reach = reach_of(self.input.org)
        # Another option reads the archives of every hit before ranking them; the default
        # reads the page's beside its other reads.
        lmap = (
            None if option == "include" else await lifecycle.read(self.input.org, all_hits, reach)
        )
        head = await self._head(all_hits, lmap)
        if self._prefers:
            from server.knowledge.app.search_legs import fusion_weights

            weights, k = fusion_weights(self.input.lexical_weight)
            # Before the reranker, which orders the head they leave.
            hit_priors.apply_priors(
                all_hits,
                self.input.prefer,
                lifecycles=head.lifecycles,
                superseded=head.superseded,
                weights=weights,
                k=k,
                half_life_days=settings.search_prior_recent_half_life_days,
                max_boost=settings.search_prior_max_boost,
                now=utc_now(),
            )
        all_hits, reranked_by, archived, applied = await self._ranked(all_hits, lmap, proofs)
        if self.input.collapse_sections:
            all_hits = _collapse_by_section(all_hits)
        ordered = literal_first(noise_last(all_hits))
        by_creation = _by_creation(self.input)
        ordered, folded = hit_copies.serve(
            self.input,
            ordered,
            replaced=head.replaced,
            lifecycles=head.lifecycles,
            # A document with no creation time is left out below: it is no one's copy.
            takes_part=(lambda hit: hit.created_at is not None) if by_creation else None,
        )
        uncreated: list[tuple[int, _SearchHit]] = []
        if by_creation:
            ordered, uncreated = _created_only(ordered)
        top, next_cursor = _page(self.input, ordered, edge)
        no_created_at = _uncreated_before(uncreated, ordered, top, next_cursor, self.input)
        if self.input.narrow_spans and top:
            await _narrow_spans(self.embedder, self.query_vec, top, proofs=proofs)
        top = await dressed_hits(
            self.input,
            top,
            documents=self.document_fields,
            lmap=head.lifecycles,
            read_lifecycles=option == "include" and head.lifecycles is lmap,
            proofs=proofs,
            keep_order=self.input.order != "relevance",
            filled=head.found,
        )
        missed = _missed(
            self.input, top, skipped=bool(self.skipped), dropped=bool(dropped or archived)
        )
        if self.gaps and missed:
            gaps_app.record_miss(
                op="knowledge.search",
                org=self.input.org,
                namespace=self.input.namespace,
                query=self.input.query,
            )
        output = KnowledgeSearchOutput(
            results=top,
            code_note=mark_notes.once_per_reply(top),
            embedding_model=self.embedder.model_name,
            namespaces_skipped=self.skipped,
            reranked_by=reranked_by,
            stale_dropped=dropped,
            vector_methods=self.vector.vector_methods(),
            vector_index_skipped=[
                VectorIndexSkip(namespace=namespace, reason=reason)
                for namespace, reason in self.vector.vector_index_skipped()
            ],
            lexical_methods=self.lexical.lexical_methods(),
            tie_shortlisted_legs=self.lexical.tie_shortlisted_legs(),
            applied=[
                *(self.clamp.applied if self.clamp is not None else ()),
                *applied,
                *_literal_applied(self.input),
                *hit_priors.unapplied(self.input),
                *((self.rewrite,) if self.rewrite is not None else ()),
            ],
            dedupe_collapsed=folded,
        )
        output._lexical = self.lexical.lexical_path()
        output._literal = self._literal_outcome()
        output._archived_trimmed = archived
        output._no_created_at = no_created_at
        output._rerank = self.clamp.rerank if self.clamp is not None else None
        if self.input.order == "recent":
            # Set, null included, only by a search ordered by date: the answer of a
            # ranked search, which is not paged, carries no such key.
            output.next_cursor = next_cursor
        output._query_vec, output._missed = self.query_vec, missed
        return output

    @property
    def _prefers(self) -> bool:
        """Whether `prefer` reorders the hits: a render served as text reads none of the
        documents its priors weigh."""
        return self.document_fields and hit_priors.applies(self.input)

    async def _head(
        self, hits: list[_SearchHit], lmap: lifecycle_domain.LifecycleMap | None
    ) -> _Head:
        """The reads of the ranking's head that the page takes before it is cut, at once:
        its documents, filled into `hits` (`hit_documents.fill`, which takes off a copy
        past the withhold bound), for a creation-date filter, for the links, dates and
        grades `dedupe` compares and for the dates and grades `prefer` ranks by; for
        `dedupe`, and `prefer` `current` or `authoritative`, also the archives and grades
        of its namespaces when the ranking read none (`lmap` None under `include`); in
        relevance order for `dedupe` the replaces links among its documents, and for
        `prefer` `current` the documents a live document replaces."""
        input = self.input
        dedupe = input.dedupe and self.document_fields
        prefer = set(input.prefer) if self._prefers else set()
        graded = dedupe or bool(prefer & {"current", "authoritative"})
        if not dedupe and not prefer and not _by_creation(input):
            return _Head(None, lmap, {}, frozenset())
        # The reads below take the head as it is before `fill` takes a copy off it.
        head = list(hits)

        async def archives() -> lifecycle_domain.LifecycleMap | None:
            if not graded or lmap is not None or input.lifecycle != "include":
                return lmap
            return await lifecycle.read(input.org, head, reach_of(input.org))

        async def replacers() -> dict[Document, Document]:
            if not dedupe or input.order == "recent":
                return {}
            return await hit_copies.replacers(input.org, head)

        async def superseded() -> frozenset[Document]:
            if "current" not in prefer:
                return frozenset()
            stored = list(dict.fromkeys(hit_documents.stored_at(h) for h in head))
            return frozenset(await links_read.replacers(input.org, stored))

        return _Head(
            *await asyncio.gather(
                hit_documents.fill(input.org, hits), archives(), replacers(), superseded()
            )
        )

    def _literal_outcome(self) -> LiteralOutcome | None:
        """What the search's literal passes did (`KnowledgeSearchOutput._literal`)."""
        if self.input.contains is not None:
            return "filter"
        if not self.literals:
            return None
        return "dropped" if self.lexical.literal_dropped else "ran"

    async def _ranked(
        self,
        all_hits: list[_SearchHit],
        lmap: lifecycle_domain.LifecycleMap | None,
        proofs: SearchProofs | None,
    ) -> tuple[list[_SearchHit], str, int, list[Applied]]:
        """`all_hits` in their served order under the request's `lifecycle` option and
        the reranker, each saying what ranked it (`hit_evidence.label_ranking`); with the
        reranker that ordered them ('' for none), how many archived hits were left out and
        the option's `applied` entries. `lmap` is None for `include` and for a read that
        failed, which serves the option as `include`."""
        option = self.input.lifecycle
        applied = [lifecycle_domain.unread(option)] if option != "include" and lmap is None else []
        archived = 0
        if option == "exclude_archived" and lmap is not None:
            # before the rerank: a hit left out is no reranker's input
            all_hits, archived, applied = lifecycle_domain.apply(
                all_hits, option, functools.partial(lifecycle.archive_for, lmap=lmap)
            )
        if proofs is not None:
            await proofs.check()
        reranked_by, ordered = "", 0
        if self.endpoint and len(all_hits) > 1:
            all_hits, ordered = await _rerank(self.endpoint, self.input.query, all_hits, self.pool)
            if proofs is not None:
                await proofs.check()
            reranked_by = self.endpoint if ordered else ""
        if self.input.order != "recent":
            hit_evidence.label_ranking(all_hits, reranked_by, ordered)
        if option == "down_rank" and lmap is not None:
            # after the rerank: no reranker lifts an archived hit again
            all_hits, _, applied = lifecycle_domain.apply(
                all_hits,
                option,
                functools.partial(lifecycle.archive_for, lmap=lmap),
                ranked=self.input.order != "recent",
                reranked=bool(reranked_by),
            )
        return all_hits, reranked_by, archived, applied


async def dressed_hits(
    input: KnowledgeSearchInput,
    top: list[_SearchHit],
    *,
    documents: bool,
    lmap: lifecycle_domain.LifecycleMap | None,
    read_lifecycles: bool,
    proofs: SearchProofs | None,
    keep_order: bool,
    filled: dict[Key, PageDocument] | None = None,
) -> list[_SearchHit]:
    """The hits of a page as a search serves them. With `documents`, each gets its
    document's fields, its code marks and their note, its lifecycle and its evidence,
    from reads of its stored address: the lifecycles `lmap` a ranking already read (None
    when that read failed), or with `read_lifecycles` those read here beside the others,
    and the document rows `filled` a ranking already read and filled them from (None to
    read them here); without `documents`, its use guidance alone. With `keep_order` every
    hit keeps its place; without, a hit an open mark ranks lower moves below its fresh
    peers, as in a relevance order. `proofs`, the publication check of a page of mirrored
    copies, is rechecked once the reads end."""
    found: dict[Key, PageDocument] = {}
    marked: hit_marks.ServedPage | None = None
    rules: dict[str, ReviewRules] | None = None
    if documents:
        # The reads go to the stored addresses: a hit `fill` drops is not applied.
        page = asyncio.gather(
            _documented(input, top) if filled is None else _discussed(input, top, filled),
            hit_marks.read(input.org, top, op="knowledge.search"),
            hit_marks.reader_rules(input.org, top, op="knowledge.search"),
        )
        if read_lifecycles:
            # The page's archives, read beside its other reads.
            (found, marked, rules), lmap = await asyncio.gather(
                page, lifecycle.read(input.org, top, reach_of(input.org))
            )
        else:
            found, marked, rules = await page
    if proofs is not None:
        await proofs.check()
    if marked is not None:
        # `apply` moves a lowered hit in relevance order alone.
        order = "recent" if keep_order else "relevance"
        top = hit_marks.apply(top, found, marked, order=order, rules=rules)
        hit_marks.note_lowered(top)
    else:
        for hit in top:
            # Publication checks establish access to this revision, independent of
            # factual review.
            hit.use_guidance = document_guidance(hit.source_class, hit._source_state)
    if documents:
        if lmap is not None:
            lifecycle.label(top, lmap)
        hit_evidence.fill(top, found, lmap)
    return top


def knowledge_leg(
    lexical: str | None,
    unread: Sequence[str],
    *,
    sources_unread: bool,
    hits: int | None = None,
) -> LegCoverage:
    """The documents leg of an answer, once its every read ended: partly searched when
    the namespace limit left the readable `unread` names out (`fanout_limit`, which
    names them), when its keyword ranking read a sample (`lexical` is `capped`:
    `lexical_capped`) or when its source states could not be read (`sources_unread`),
    the first that holds; else searched. It names how the keyword ranking scored
    (`lexical`, of the searches merged into the answer the one that read least:
    `lexical_leg.first_path`); its caller names what the literal passes did once the
    answer is final (`literal_coverage`)."""
    leg = fanout_leg("knowledge", unread, hits=hits)
    if leg.state == "searched" and lexical == "capped":
        leg = LegCoverage(leg="knowledge", state="partial", reason="lexical_capped", hits=hits)
    elif leg.state == "searched" and sources_unread:
        leg = LegCoverage(leg="knowledge", state="partial", reason="sources_unread", hits=hits)
    leg.lexical = lexical
    return leg


def literal_coverage(outcome: LiteralOutcome | None, first_matched_by: Sequence[str]) -> str | None:
    """The documents leg's `literal`, from what the passes did and how the first hit
    served matched: `filter` (every hit holds the request's `contains`), `first` (the
    passes ran and a literal match leads), `none` (they ran and none leads), `dropped`
    (they failed); None when no literal applied."""
    if outcome != "ran":
        return outcome
    return "first" if "literal" in first_matched_by else "none"


def literal_terms_for(input: KnowledgeSearchInput) -> tuple[str, ...]:
    """The literal leg's terms for `input`: the query's identifiers (`literal_terms`)
    under `literal: "auto"` in a hybrid search ranked by relevance; () in one mode, by
    date, and with `contains`, which every hit already holds."""
    if input.literal != "auto" or input.contains is not None:
        return ()
    if input.search_mode != "hybrid" or input.order != "relevance":
        return ()
    from server.knowledge.app.literal_terms import literal_terms

    return literal_terms(input.query)


def _literal_applied(input: KnowledgeSearchInput) -> list[Applied]:
    """`literal: "auto"` served as `off` where no literal leg runs: one mode alone, or an
    order by date."""
    if input.literal == "auto" and (input.search_mode != "hybrid" or input.order != "relevance"):
        return [Applied(field="literal", requested="auto", served="off")]
    return []


def literal_first(hits: list[_SearchHit]) -> list[_SearchHit]:
    """`hits` with the literal matches first, each group in its order, so a reranker or
    the noise filter moves none below another hit; as given when none or every hit is
    one."""
    first = [h for h in hits if "literal" in h.matched_by]
    if not first or len(first) == len(hits):
        return hits
    return first + [h for h in hits if "literal" not in h.matched_by]


def _covered(input: KnowledgeSearchInput, output: KnowledgeSearchOutput) -> Coverage:
    """The coverage (`input.coverage`) of a knowledge.search answer, read once its every
    read ended: its documents leg (`knowledge_leg`), the sources of the namespaces it
    read, the copies its reads left out for their state (`coverage_tally`) and the notes
    its producers added to the output."""
    leg = knowledge_leg(
        output._lexical,
        output.namespaces_skipped,
        sources_unread=output._sources_unread,
        hits=len(output.results),
    )
    leg.literal = literal_coverage(
        output._literal, output.results[0].matched_by if output.results else ()
    )
    leg.rerank = output._rerank
    live = output.live.results if output.live is not None else []
    counts: tuple[tuple[TrimmedReason, int], ...] = (
        ("archived", output._archived_trimmed),
        ("no_created_at", output._no_created_at),
    )
    trimmed = {reason: n for reason, n in counts if n}
    return present_coverage(
        [leg],
        sources=output._sources,
        withheld=coverage_tally.withheld(),
        trimmed=trimmed or None,
        empty=not output.results and not live,
        view=input.coverage,
        notes=output._coverage_notes,
    )


def _sourced(output: KnowledgeSearchOutput, sources: Sources | None) -> KnowledgeSearchOutput:
    """`output` holding the coverage sources read beside its search (`_covered`)."""
    if isinstance(sources, SourcesUnread):
        output._sources, output._sources_unread = [], True
    elif sources is not None:
        output._sources, output._sources_unread = list(sources), False
    return output


async def _documented(
    input: KnowledgeSearchInput, hits: list[_SearchHit]
) -> dict[Key, PageDocument]:
    """`hit_documents.fill`, then the `discussion` of each hit of a meeting or chat, from
    the kind `fill` read: the rows read, by stored address."""
    return await _discussed(input, hits, await hit_documents.fill(input.org, hits))


async def _discussed(
    input: KnowledgeSearchInput, hits: list[_SearchHit], found: dict[Key, PageDocument]
) -> dict[Key, PageDocument]:
    """The `discussion` of each of `hits` of a meeting or chat, from the kind
    `hit_documents.fill` read into `found`, the rows it read by stored address; `found`."""
    await discussion_hits.attach_discussion(
        input.org, hits, include_turns=input.include_turns, narrow=input.narrow_spans
    )
    return found


@dataclasses.dataclass
class CheckedSearch:
    output: KnowledgeSearchOutput
    proofs: SearchProofs | None
    _renderer: _SearchRenderer
    _ordinary: list[tuple[str, list[ChunkHit]]]
    _ordinary_dropped: int
    lost: bool = False
    ordinary_rerank_possible: bool = False
    # The coverage sources of the namespaces searched, when the caller read them beside
    # the search (`checked_knowledge_search`).
    sources: Sources | None = None
    # The served render's notes; the ordinary fallback swaps in its own.
    held: degradations.Held = dataclasses.field(default_factory=lambda: degradations.hold([]))
    _noted: list[degradations.Entry] = dataclasses.field(init=False)
    _failed: bool = dataclasses.field(default=False, init=False)
    _checking: asyncio.Lock = dataclasses.field(
        default_factory=asyncio.Lock, init=False, repr=False
    )

    def __post_init__(self) -> None:
        self._noted = list(self.held.entries)

    @property
    def marked(self) -> bool:
        return self._renderer.marked

    @property
    def metadata_uses_mirrors(self) -> bool:
        """Private routing can change retained metadata after all its hits are displaced."""
        return self.proofs is not None and (
            bool(self.output.reranked_by)
            or self.ordinary_rerank_possible
            or self.output.stale_dropped != self._ordinary_dropped
        )

    async def _fallback(self) -> KnowledgeSearchOutput:
        if self._failed:
            raise LostCorpus()
        if self.proofs is not None:
            source_publication.discard(self.proofs)
            self.proofs, self.lost = None, True
            try:
                self.output, self._noted = await _attempt(
                    self._renderer.render(self._ordinary, self._ordinary_dropped)
                )
            except BaseException:
                self._failed = True
                self.discard()  # nothing of it is served; the caller names the failure
                raise
        return self._served()

    def _served(self) -> KnowledgeSearchOutput:
        # the served render's notes, in place of a discarded render's
        self.held.swap(self._noted)
        return self.output

    def discard(self) -> None:
        """Take the served render's notes back: the caller serves nothing of this search
        until it reads it again."""
        self.held.swap([])

    async def ordinary(self) -> KnowledgeSearchOutput:
        async with self._checking:
            with private_work() if self.marked else nullcontext():
                return await self._fallback()

    async def current(self) -> KnowledgeSearchOutput:
        """Return the renewed reply, rebuilding one ordinary fallback after access loss."""
        async with self._checking:
            with private_work() if self.marked else nullcontext():
                if self._failed:
                    raise LostCorpus()
                if self.proofs is not None:
                    try:
                        await self.proofs.check()
                    except LostCorpus:
                        return await self._fallback()
                return self._served()


@dataclasses.dataclass(frozen=True)
class SearchRequest:
    input: KnowledgeSearchInput
    namespaces: tuple[str, ...]
    skipped: tuple[str, ...]
    # Whether each hit gets its document's title, link and date and its `synced_from`
    # (`hit_documents`). A caller that serves no hit turns it off: the search then
    # reads no document.
    document_fields: bool = True
    # The position the request's `cursor` names; None for a first page.
    after: Position | None = None
    # Whether a search that answers nothing records a miss. Off for a pass the search
    # runs for itself, such as the glossary's, and for a search whose caller judges the
    # miss on its own answer (`KnowledgeSearchOutput.missed`).
    gaps: bool = True
    # The query's vector, when a pass reuses its search's instead of embedding its own.
    query_vec: tuple[float, ...] = ()
    # The sources `sources` and `kinds` select; None when the request sends neither.
    sources: SourceSelection | None = None
    # What a search ordered by date serves otherwise than sent; None for any other.
    clamp: RecentClamp | None = None

    def selects_nothing(self) -> bool:
        """Whether the source filter leaves no document to read: no source selected, or
        none in a namespace the search reads."""
        return self.sources is not None and not (self.sources.tags and self.namespaces)


async def handle_knowledge_search(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
    if input.include_hidden:  # before any read
        document_rules.require_person("include_hidden")
    source_filter.check_limits(
        top_k=input.top_k, sources=input.sources, kinds=input.kinds, exclude=input.exclude
    )
    # Under the Postgres authority every ClickHouse read below counts on one of the org's
    # scan slots, as a memory search's do.
    with scan_slots.counting(input.org):
        if input.page.strip():
            return await _parked_page(input)
        return await _knowledge_search(input)


async def _parked_page(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
    """The page `input.page` names of the hits a reply budget cut from an earlier search:
    each read again by its key under the caller's current access, in parked order, those
    that fail counted `changed_since_page`. No search runs. A handle that is unknown,
    expired, of another op or parked for another principal answers no hits with
    `page_expired`."""
    # Imported here: `parked` reads documents through `parked_reads`, which imports this
    # module.
    from server.knowledge.app import parked_reads
    from server.memory.app.loom_search import parked

    found = await parked.read_page("knowledge.search", input.org, input.namespace, input.page)
    answer = await parked.serve_page(op="knowledge.search", found=found)
    if answer is None:
        return KnowledgeSearchOutput(
            results=[],
            embedding_model=get_embedder().model_name,
            coverage=parked.expired_coverage("knowledge", view=input.coverage),
            abstain_code="page_expired",
        )
    hits = answer.hits("knowledge")
    coverage = parked.page_coverage(answer, view=input.coverage)
    metrics.record_coverage("knowledge.search", coverage)
    output = KnowledgeSearchOutput(
        results=hits,
        code_note=parked_reads.served_note(hits),
        embedding_model=get_embedder().model_name,
        coverage=coverage,
        applied=answer.applied,
    )
    output._parked_page = answer.parked_page()
    return output


async def _knowledge_search(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
    if input.known_as_of is not None:
        from server.knowledge.app import past_time

        past = await past_time.search_past(input)
        if input.lifecycle != "include":
            # The archives are today's: a read at another time ranks and labels by none.
            past.applied.append(
                Applied(
                    field="lifecycle",
                    requested=input.lifecycle,
                    served="include",
                    reason="known_as_of",
                )
            )
        if input.literal != "off":
            # A read at another time runs no literal leg.
            past.applied.append(
                Applied(
                    field="literal", requested=input.literal, served="off", reason="known_as_of"
                )
            )
        # Nor a preference or the rewrite leg: its ranking is the legs' fusion alone.
        if input.prefer:
            past.applied.append(
                Applied(field="prefer", requested=input.prefer, served=[], reason="known_as_of")
            )
        if input.rewrite != "off":
            past.applied.append(
                Applied(field="rewrite", requested="on", served="off", reason="known_as_of")
            )
        return past
    # Every read below counts the copies it leaves out for their state into the answer's
    # coverage.
    with coverage_tally.collect():
        if input.glossary:
            from server.knowledge.app import glossary_search

            output = await glossary_search.search(
                input, functools.partial(_ordinary_search, gaps=False)
            )
        else:
            output = await _ordinary_search(input)
        coverage = _covered(input, output)
    metrics.record_coverage("knowledge.search", coverage)
    # on the reply, not the render: a checked search can render again, and the glossary
    # adds and drops hits
    request_work.note_served_hits(hit_marks.served_key(hit) for hit in output.results)
    return output.model_copy(update={"coverage": coverage})


async def _ordinary_search(
    input: KnowledgeSearchInput, *, gaps: bool = True
) -> KnowledgeSearchOutput:
    if input.live_sources:
        return await _search_with_live_sources(input)  # records no miss (`_missed`)
    checked = await checked_knowledge_search(input, gaps=gaps)
    source_publication.retain(checked.proofs)
    return _sourced(checked.output, checked.sources)


def _check_live_request(input: KnowledgeSearchInput) -> None:
    """Refuse what the live search cannot honour beside `live_sources`: a query over
    1,000 characters, a filter on stored chunks, or one source named twice, as `@me`
    and by its personal collection's name."""
    from server.auth.context import current_auth
    from server.auth.gateway import personal_namespace

    if len(input.query) > 1000:
        raise ValidationError("live_sources takes a query of at most 1,000 characters")
    for name in _STORED_CHUNK_FILTERS:
        if _narrows(input, name):
            raise ValidationError(
                f"live_sources cannot be combined with {name}: a live source is not filtered by it"
            )
    auth = current_auth()
    named: set[tuple[str, str]] = set()
    for ref in input.live_sources:
        try:
            namespace = personal_namespace(auth, input.org, ref.namespace)
        except ValueError:
            namespace = ref.namespace  # `@me` from no end user names no collection
        if (namespace, ref.name) in named:
            raise ValidationError(
                "live_sources names a source more than once: `@me` is the caller's "
                "personal collection"
            )
        named.add((namespace, ref.name))


async def _search_with_live_sources(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
    """The indexed search and, beside it, a live search of the sources the request
    names, over the namespaces the request reads. The answer's `live` section holds
    their hits and one outcome per source; an indexed search that fails or is cancelled
    cancels and joins the live one."""
    from server.knowledge.app.source_access import prepare

    _check_live_request(input)
    request = await resolve_search(input)
    task = asyncio.create_task(
        live_search.search(
            input.org,
            list(request.namespaces),
            input.query,
            top_k=input.top_k,
            selection=[(ref.namespace, ref.name) for ref in input.live_sources],
        ),
        name="knowledge.search.live",
    )
    try:
        plan = await prepare(request.input.org, list(request.namespaces), keeps_stale=True)
        checked, sources = await beside(
            run_checked_search(request, plan),
            plan.org,
            request.namespaces,
            mirrors=plan.searched_sources,
        )
        source_publication.retain(checked.proofs)
        found = await task
        with private_work() if request_work.mirror_marked() else nullcontext():
            found = await live_search.publish(found)
        output = checked.output.model_copy(update={"live": _live_section(found)})
        output._live_legs = () if found is None else found.legs
        return _sourced(output, sources)
    finally:
        if not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


def _live_section(found: live_search.LiveResult | None) -> KnowledgeLiveResults:
    """The wire form of a named live search: its hits in source order, each under the
    names the request gave its source, and the outcomes."""
    if found is None or found.outcomes is None:
        raise RuntimeError("a named live search answers its outcomes")
    return KnowledgeLiveResults(
        results=[
            KnowledgeLiveHit(
                id=hit.id,
                title=hit.title,
                url=hit.url,
                provider=hit.provider,
                content=hit.content,
                source=LiveSourceRef(namespace=part.named[0], name=part.named[1]),
            )
            for part in found.contributions
            if part.named is not None
            for hit in part.hits
        ],
        sources=[LiveSourceOutcome(**dataclasses.asdict(outcome)) for outcome in found.outcomes],
        reason=found.reason,
    )


async def shared_passages(org: str, namespace: str, query: str, top_k: int) -> list[ChunkHit]:
    """The passages of the namespace's shared documents that answer `query`, of the
    `top_k` that rank first: the vector, BM25 and exact-key legs fused, each reading
    only chunks of documents written for no one user, and each hit one its source's head
    serves. A passage answers by the rule that keeps a search from being recorded as a
    miss (`_missed`): it is as close as `_close`, or an exact-key match. A read made
    for the namespace and not for a caller: it records no miss and no receipt."""
    from server.knowledge.app import bm25 as knowledge_bm25
    from server.knowledge.app import pg_serving
    from server.knowledge.app.search import HybridSearchQuery
    from server.knowledge.app.search_legs import collect
    from server.knowledge.domain.exact_keys import query_keys

    embedder = get_embedder()
    base = HybridSearchQuery(
        org=org,
        namespaces=(namespace,),
        embedding_model=embedder.model_name,
        query_vec=await embedder.embed(query),
        top_k=top_k,
        tokens=knowledge_bm25.tokenize(query),
        keys=query_keys(query),
        shared_only=True,
    )

    captured: list[LegPools] = []

    async def fetch(width: int) -> list[ChunkHit]:
        legs = await collect(dataclasses.replace(base, top_k=width), "hybrid", lexical_weight=1.0)
        captured[:] = [legs]
        return await legs.ranked()

    hits, _ = await pg_serving.served_search(org, fetch, top_k)
    hits, _ = await captured[0].read(hits, functools.partial(pg_serving.keep_served_chunks, org))
    close = _close()
    return [h for h in hits[:top_k] if 1.0 - h.distance >= close or h.keys_matched]


async def _collection_and_inside(org: str, collection: str) -> tuple[list[str], list[str]]:
    """What a search of `collection` reads under `namespace_scope: "this"`: the collection
    and the collections inside it the caller reads, as a search of a folder reads its
    sub-folders, level by level. One the caller may not read, or whose check could not
    run, is left out and never refuses the search. Past `knowledge_search_max_namespaces`
    besides the collection, the rest are skipped."""
    # ponytail: one gate check a collection inside; a wide tree pays one cached check each.
    inside = (await sharing.tree(org)).below(collection)
    read = await readable_subset(org, collection, inside)
    cap = settings.knowledge_search_max_namespaces
    return read[: cap + 1], read[cap + 1 :]


async def resolve_search(input: KnowledgeSearchInput) -> SearchRequest:
    """The request `input` searches with: its checks run, its namespaces resolved under
    the caller's reach, and under `order: "recent"` the options a search by date serves
    otherwise (`search_order.clamp_recent`). `sources` and `kinds` narrow the namespaces
    to those of the sources they select (`input._selection`, resolved here when unset),
    the namespace limit's unread ones included."""
    date_range(input.since, input.until)  # refuses `until` earlier than `since`
    if input.cursor is not None:
        search_cursor.check_order(input.order)
    from server.knowledge.app import bm25 as knowledge_bm25

    tokens = knowledge_bm25.tokenize(input.query)
    if input.match == "all":
        check_every_token(tokens)
    clamp = None
    if input.order == "recent":
        check_recent(tokens=tokens, filters=listing_filters(input))
        clamp = clamp_recent(
            search_mode=input.search_mode,
            endpoint=_rerank_endpoint(input),
            rerank_sent=input.rerank,
            narrow_spans=input.narrow_spans,
        )
        input = input.model_copy(update={"search_mode": "lexical", "narrow_spans": False})
    input = _scoped_for_caller(input.model_copy(deep=True))
    # Refused before any read. The cursor names a position only: the namespaces below
    # come from the token on every page.
    after = None
    if input.cursor is not None:
        after = search_cursor.decode(input.cursor, _cursor_digest(input))
    namespaces, skipped = await _search_scope(input)
    selection: SourceSelection | None = input._selection
    if selection is None:
        selection = await source_filter.resolve(
            input.org, [*namespaces, *skipped], sources=input.sources, kinds=input.kinds
        )
    if selection is not None:
        namespaces = [ns for ns in namespaces if ns in selection.namespaces]
        skipped = [ns for ns in skipped if ns in selection.namespaces]
    return SearchRequest(
        input, tuple(namespaces), tuple(skipped), after=after, sources=selection, clamp=clamp
    )


async def resolve_selection(input: KnowledgeSearchInput) -> SourceSelection | None:
    """The sources `input`'s `sources` and `kinds` select among those of the namespaces
    its search reads (`source_filter.resolve`); None when it sends neither."""
    if not input.sources and not input.kinds:
        return None
    namespaces, skipped = await _search_scope(_scoped_for_caller(input))
    return await source_filter.resolve(
        input.org, [*namespaces, *skipped], sources=input.sources, kinds=input.kinds
    )


def _scoped_for_caller(input: KnowledgeSearchInput) -> KnowledgeSearchInput:
    """`input` as the caller's search reads it: an end user's search reads what it names
    (`namespaces`), not every collection the user reaches, so another agent's files stay
    out of it."""
    from server.auth.context import current_auth
    from server.auth.gateway import is_end_user

    if is_end_user(current_auth()) and "namespace_scope" not in input.model_fields_set:
        return input.model_copy(update={"namespace_scope": "this"})
    return input


async def _search_scope(input: KnowledgeSearchInput) -> tuple[list[str], list[str]]:
    """The namespaces a search of `input` reads, and the readable ones its namespace
    limit left unread."""
    if input.namespaces:
        return await readable_namespaces(input.org, input.namespace, input.namespaces), []
    if (
        input.namespace_scope == "this"
        and input.known_as_of is None
        and sharing.is_collection(input.namespace)
    ):
        return await _collection_and_inside(input.org, input.namespace)
    namespaces, skipped = await namespaces_to_search(
        input.org,
        input.namespace,
        input.namespace_scope,
        cap=settings.knowledge_search_max_namespaces,
        kinds=settings.knowledge_search_fanout_kinds,
    )
    return list(namespaces), list(skipped)


async def checked_knowledge_search(
    input: KnowledgeSearchInput, *, gaps: bool = True
) -> CheckedSearch:
    from server.knowledge.app.source_access import prepare

    request = dataclasses.replace(await resolve_search(input), gaps=gaps)
    plan = await prepare(request.input.org, list(request.namespaces), keeps_stale=True)
    # The source states of the coverage are read while the search runs.
    checked, sources = await beside(
        run_checked_search(request, plan),
        plan.org,
        request.namespaces,
        mirrors=plan.searched_sources,
    )
    checked.sources = sources
    return checked


async def run_checked_search(request: SearchRequest, plan: ReadPlan) -> CheckedSearch:
    if request.input.org != plan.org:
        raise ValueError("document read scope changed")
    # The search's reads count on the org's scan slots for the ops that search documents
    # without the knowledge.search op (loom_search, memory.ask, source passages).
    with private_work() if plan.marked else nullcontext(), scan_slots.counting(plan.org):
        return await _run_search(request, plan)


async def _run_search(request: SearchRequest, plan: ReadPlan) -> CheckedSearch:
    from server.knowledge.app.source_search_passes import SearchPasses
    from server.observability.otel import traced

    input = request.input
    namespaces, skipped = list(request.namespaces), list(request.skipped)
    nothing = request.selects_nothing()
    checked = SearchPasses(plan) if plan.marked and not nothing else None
    embedder = get_embedder()
    # A search ordered by date embeds nothing and takes no reranker, the deployment's
    # default included: its statement reads no vector and its page is in date order. A
    # source filter that selects nothing reads nothing at all.
    recent = input.order == "recent"

    async def query_vector() -> list[float]:
        if recent or nothing or request.query_vec:
            return list(request.query_vec)
        # Bound embedding as in memory search so a stalled provider releases the request.
        with traced("embed.compute.query", model=embedder.model_name):
            return await bounded_embed(embedder, input.query)

    async def rewritten() -> tuple[list[float], Applied | None]:
        # A source filter that selects nothing reads nothing: no model is asked either.
        return ([], None) if nothing else await rewrite_leg.resolve(input)

    # The rewrite's model call runs beside the query's embedding, not after it.
    query_vec, (rewrite_vec, rewrite) = await asyncio.gather(query_vector(), rewritten())
    endpoint = "" if recent else _rerank_endpoint(input)
    pool = _rerank_pool(endpoint)
    dropped = _Dropped()
    literals = literal_terms_for(input)
    search = _namespaces_search(
        input,
        embedder,
        query_vec,
        pool,
        dropped,
        checked=checked,
        after=request.after,
        literals=literals,
        rewrite_vec=rewrite_vec,
        source_tags=request.sources.tags if request.sources is not None else (),
    )
    proofs: SearchProofs | None = None
    with vector_index_read.reporting() as vector, lexical_leg.reporting() as lexical:
        if nothing:
            results_per_ns: list[tuple[str, list[ChunkHit]]] = []
            ordinary, ordinary_dropped = results_per_ns, 0
        elif checked is not None:
            results_per_ns, ordinary, ordinary_dropped = await _search_marked(
                input, namespaces, search, checked, dropped, literals=literals
            )
            proofs = checked.proofs if checked.proofs.mirrored else None
        else:
            results_per_ns = await _search_private_first(
                input, namespaces, search, literals=literals
            )
            ordinary, ordinary_dropped = results_per_ns, dropped.count
    if lexical.lexical_path() == "capped":
        # Once a request: its passes record their pages in one report, and the other
        # searches of its answer (a repository's, a wider one) count nothing more.
        lexical_leg.count_lexical_capped()
    if checked is not None and recent:
        # The fused list is cut at the leg's width, like each pass behind it.
        cut = sum(len(hits) for _, hits in results_per_ns) >= input.top_k * 3
        dropped.served = dropped.ordinary.with_mirrored(checked.mirrored_through(), cut=cut)
    renderer = _SearchRenderer(
        input,
        embedder,
        query_vec,
        endpoint,
        pool,
        skipped,
        plan.marked,
        request.document_fields,
        dropped.ordinary,
        vector,
        lexical,
        gaps=request.gaps,
        literals=literals,
        clamp=request.clamp,
        rewrite=rewrite,
    )
    lost = False
    try:
        output, noted = await _attempt(
            renderer.render(results_per_ns, dropped.count, proofs, dropped.served)
        )
    except LostCorpus:
        output, noted = await _attempt(renderer.render(ordinary, ordinary_dropped))
        proofs, lost = None, True
    return CheckedSearch(
        output,
        proofs,
        renderer,
        ordinary,
        ordinary_dropped,
        lost=lost,
        ordinary_rerank_possible=bool(endpoint) and sum(len(hits) for _, hits in ordinary) > 1,
        held=degradations.hold(noted),
    )


async def _attempt(
    render: Awaitable[KnowledgeSearchOutput],
) -> tuple[KnowledgeSearchOutput, list[degradations.Entry]]:
    """A render's answer and the notes it took, as its scoped list stands (with its held
    groups and `unkeepable` mark). A render that raises, one that lost a mirrored
    document among them, takes its notes with it: a rerank or span fallback of an answer
    not served must not be named."""
    with degradations.scoped() as noted:
        output = await render
    return output, noted


# The fields that narrow a knowledge.search to part of the namespace's documents.
# `tags_every` is not one: it narrows only a search that names `tags`.
_HARD_FILTERS = (
    "tags",
    "exclude_tags",
    "since_seconds",
    "since",
    "until",
    "namespaces",
    "uri_prefix",
    "session_ids",
    "source_classes",
    "formats",
    "block_types",
    "match",
    "contains",
    "sources",
    "kinds",
)

# The filters a live source cannot honour. `namespaces` is not one: it is how a request
# names the collection a source is in.
_STORED_CHUNK_FILTERS = tuple(f for f in _HARD_FILTERS if f != "namespaces")


def _narrows(input: KnowledgeSearchInput, name: str) -> bool:
    """Whether the request sets the hard filter `name`. A literal is set whatever its
    text: `-` is a string to find, where `gaps_app.filtered` reads it as an unset
    identity field."""
    if name == "contains":
        return input.contains is not None
    return gaps_app.filtered(input, (name,))


def docset_of(input: KnowledgeSearchInput) -> DocSetFilter:
    """The document-set filter the request names, which every leg applies. The
    whole-identifier flag without a literal has no effect, so it is dropped."""
    whole = input.contains_whole and input.contains is not None
    return DocSetFilter(contains=input.contains, contains_whole=whole)


def _missed(
    input: KnowledgeSearchInput, top: list[_SearchHit], *, skipped: bool, dropped: bool
) -> bool:
    """No hit answers an unfiltered query: none as close as the noise filter's threshold,
    none an exact-key match, and in lexical mode none at all (its hits are BM25's,
    whatever their cosine). A fan-out that stopped short, or hits the authority dropped or
    `lifecycle: exclude_archived` left out (`dropped`), is no gap, and neither is a request
    that names live sources: what they answer is not stored. A later page of a search
    ordered by date is no gap either: its first page held the hits; nor is a search that
    left out refs already seen (`exclude`), which may have answered it."""
    if not settings.knowledge_gaps_enabled or skipped or dropped or input.live_sources:
        return False
    if input.cursor is not None or input.exclude:
        return False
    if any(_narrows(input, name) for name in _HARD_FILTERS):
        return False
    if input.search_mode == "lexical" and top:
        return False
    return not answered(top)


def answered(hits: Sequence[_SearchHit]) -> bool:
    """Whether a hit answers its query: one as close as the noise filter's threshold, an
    exact-key match or a literal match."""
    close = _close()
    return any(h.similarity >= close or h.keys_matched or "literal" in h.matched_by for h in hits)


def noise_last(hits: list[_SearchHit]) -> list[_SearchHit]:
    """`hits` with the noise sections moved below the last hit close to the query
    (`_close`): every hit ranked above that one, close or not, comes before them, and
    every other hit keeps its order. A query about the noise itself still finds it when
    no close hit ranks below it. As given when `knowledge_noise_filter` is off."""
    if not settings.knowledge_noise_filter:
        return hits
    close = _close()
    last = max((i for i, h in enumerate(hits) if not h.noise and h.similarity >= close), default=-1)
    head = hits[: last + 1]
    return [h for h in head if not h.noise] + [h for h in head if h.noise] + hits[last + 1 :]


def not_noise() -> Callable[[Any], bool] | None:
    """The predicate that drops noise sections from what an agent is handed unasked
    (context.pack, memory.stack); None, keeping every hit, with the filter off."""
    return (lambda h: not h.noise) if settings.knowledge_noise_filter else None


def _close() -> float:
    """The similarity of a hit that answers the query: `PRIVATE_HIT_THRESHOLD`, or the
    embedder's calibrated noise floor where unrelated text scores higher."""
    from server.memory.app.embedder_calibration import effective_noise_floor

    return max(PRIVATE_HIT_THRESHOLD, effective_noise_floor(PRIVATE_HIT_THRESHOLD))


def _rerank_endpoint(input: KnowledgeSearchInput) -> str:
    """The reranker this call uses: the request's, else the deployment default; '' for
    none ("none" turns the default off). An LLM-free read reranks only as its request
    names, and never with the builtin LLM reranker; a default that is not a reranker a
    request may name (a URL, an unconfigured name, Cohere behind a gateway) is none."""
    from server.core.llm_free import reads_llm_free
    from server.memory.domain.rerank_names import BUILTIN_OPENAI, check_rerank_name

    endpoint = input.rerank
    if not endpoint and not reads_llm_free():
        try:
            endpoint = check_rerank_name(settings.knowledge_search_rerank_default)
        except ValueError as e:
            if _BAD_DEFAULT_LOGGED.first(settings.knowledge_search_rerank_default):
                log.warning("knowledge_search_rerank_default is not used: %s", e)
            endpoint = ""
    if endpoint == "none" or (endpoint.startswith(BUILTIN_OPENAI) and reads_llm_free()):
        return ""
    return endpoint


def _rerank_pool(endpoint: str) -> int:
    """The fused hits handed to the reranker `endpoint`, which the legs fetch at least;
    builtin:local scores the first 30 of them (`LOCAL_RERANK_TOP`), the rest following in
    fused order. 0 with no reranker."""
    return settings.knowledge_search_rerank_top if endpoint else 0


async def _rerank(
    endpoint: str,
    query: str,
    hits: list[_SearchHit],
    top: int,
) -> tuple[list[_SearchHit], int]:
    """The first `top` fused hits in the reranker's order, each with the score it gave
    (`rerank_score`), the rest after it, and how many leading hits the reranker ordered:
    through the last one it scored, else as many as it orders (`scored_top`); 0 when it
    produced no order. Each candidate shows the chunk's context (title, description,
    breadcrumb) before its text. A held or refused model call fails the search, except
    one held for its endpoint's posture (`ModelEndpointInsecure`), which keeps the fused
    order like a timeout or any other failure (the rerank service hands back its
    input)."""
    from server.memory.app.rerank import RerankCandidate, rerank
    from server.memory.domain.rerank_names import scored_top

    chars = settings.knowledge_search_rerank_excerpt_chars
    head, tail = hits[:top], hits[top:]
    candidates = []
    for i, h in enumerate(head):
        # At most half the excerpt is context: a long description must not crowd out
        # the chunk's own text, or every chunk of a document reads the same.
        context = h._context[: chars // 2]
        text = embedding_text(context, h.content)
        candidates.append(
            RerankCandidate(
                memory_key=str(i),
                namespace="",
                content_excerpt=text[:chars],
                memory_type="document",
                similarity=h.similarity,
            )
        )
    # builtin:local bounds its own slot wait and inference by the timeout (a cut here would end
    # every slot wait as a timeout); `own_deadline` makes its cut inference no provider failure.
    local = local_rerank_alias(endpoint) is not None
    try:
        # A slow provider costs the page its rerank, never the search its answer. The call
        # is judged by the namespace storing each candidate, a mirror's included.
        async with asyncio.timeout(None if local else settings.knowledge_search_rerank_timeout_s):
            with endpoint_posture.carrying(hit_documents.stored_at(h)[0] for h in head):
                ordered = await rerank(
                    endpoint=endpoint,
                    prompt_template="",
                    query=query,
                    candidates=candidates,
                    excerpt_chars=chars,
                    timeout_s=settings.knowledge_search_rerank_timeout_s if local else None,
                    own_deadline=local,
                )
    except TimeoutError as e:
        # The search's own deadline, not the provider's failure: no health record.
        degradations.partial("rerank", "input_order_kept", e)
        log.info("knowledge.search rerank cut at %ss", settings.knowledge_search_rerank_timeout_s)
        return hits, 0
    # A reply puts the candidates it scored first and the ones it left out after them,
    # unscored and in input order. On a failure, or an order it could not read, the
    # service hands back its input unscored: then no reranker ordered the page. A scored
    # reply that keeps the fused order still ordered it.
    through = 1 + max((i for i, c in enumerate(ordered) if c.rank_score is not None), default=-1)
    if not through and [c.memory_key for c in ordered] == [c.memory_key for c in candidates]:
        return hits, 0
    reranked = []
    for c in ordered:
        hit = head[int(c.memory_key)]
        hit.rerank_score = c.rank_score
        reranked.append(hit)
    return reranked + tail, through or scored_top(endpoint, len(head))


@dataclasses.dataclass
class _Dropped:
    """The candidates a search dropped as not served (`pg_serving`). For a search
    ordered by date it also records where the page's reads stopped: the ordinary pass
    alone, and what is served."""

    count: int = 0
    ordinary: PageEdge = _READ_TO_THE_END
    served: PageEdge = _READ_TO_THE_END


def _cursor_digest(input: KnowledgeSearchInput) -> str:
    """The digest a cursor of this request carries: the query's tokens, the scope the
    request names and every filter on the stored chunks. `top_k` and `live_sources` are
    not in it: a later page may change its size and leave the live sources out."""
    from server.knowledge.app import bm25 as knowledge_bm25

    scope = ("org", "namespace", "namespace_scope", "namespaces")
    filters = ("tags", "tags_every", "since_seconds", "since", "until", "uri_prefix")
    kinds = ("session_ids", "source_classes", "formats", "block_types")
    # In the digest only when the request sets one, so a cursor of a request that sets
    # none reads the same on a build without these fields.
    exact = tuple(name for name in ("match", "contains", "exclude_tags") if _narrows(input, name))
    exact += ("contains_whole",) if docset_of(input).contains_whole else ()
    exact += ("literal",) if input.literal != "off" else ()
    exact += ("include_hidden",) if input.include_hidden else ()
    exact += tuple(name for name in ("sources", "kinds") if getattr(input, name))
    exact += ("date",) if input.date != "modified" else ()
    exact += ("prefer",) if input.prefer else ()
    exact += ("rewrite",) if input.rewrite != "off" else ()
    return filters_digest(
        {
            "tokens": knowledge_bm25.tokenize(input.query),
            **{name: getattr(input, name) for name in (*scope, *filters, *kinds, *exact)},
        }
    )


def _position(hit: _SearchHit) -> Position:
    """A served hit's place in a search ordered by date, under the namespace and address
    it is served at: the row of the chunk it serves, or for a mirrored copy the place of
    every copy of that address and second."""
    if hit._stored_at is not None:
        return copy_position(hit._dated_at, hit.namespace, hit.source_uri)
    return newest_first(hit._dated_at, hit.namespace, hit.source_uri, hit._doc_version)


def _page(
    input: KnowledgeSearchInput, hits: list[_SearchHit], edge: PageEdge
) -> tuple[list[_SearchHit], str | None]:
    """The `top_k` hits served and, for a search ordered by date, the cursor of the next
    page (`search_cursor.cut_page`); None when no document follows, and in relevance
    order."""
    if input.order != "recent":
        return hits[: input.top_k], None
    top, position = search_cursor.cut_page(hits, input.top_k, edge, _position)
    if position is None:
        return top, None
    return top, search_cursor.encode(position, _cursor_digest(input))


def _by_creation(input: KnowledgeSearchInput) -> bool:
    """Whether `since` and `until` compare the documents' creation times: `date:
    "created"` with a bound set."""
    return input.date == "created" and (input.since is not None or input.until is not None)


def _created_only(
    hits: list[_SearchHit],
) -> tuple[list[_SearchHit], list[tuple[int, _SearchHit]]]:
    """`hits`, filled from their documents, less those whose document records no creation
    time, which the statement let through for this check; and the hits left out, each
    with how many kept hits precede it. Every hit is one the caller may read, so only
    those are counted."""
    kept: list[_SearchHit] = []
    uncreated: list[tuple[int, _SearchHit]] = []
    for hit in hits:
        if hit.created_at is None:
            uncreated.append((len(kept), hit))
        else:
            kept.append(hit)
    return kept, uncreated


def _uncreated_before(
    uncreated: list[tuple[int, _SearchHit]],
    ordered: list[_SearchHit],
    top: list[_SearchHit],
    next_cursor: str | None,
    input: KnowledgeSearchInput,
) -> int:
    """The documents with no creation time a page left out up to its end (`top`, the
    served part of `ordered`): all of them once the page ends the search, else those
    before the first hit it did not serve, which a later page reads again."""
    ended = next_cursor is None and (input.order == "recent" or len(top) == len(ordered))
    return len(
        {(h.namespace, h.source_uri) for before, h in uncreated if ended or before < len(top)}
    )


async def _unanswered(org: str, legs: LegPools, hits: list[ChunkHit]) -> list[ChunkHit]:
    """`hits` of a later page without the documents an earlier page answered: those
    that hold a matching version the head check serves at or before the position
    (`search.answered_before`). The leg's pool loses them too, so none shadows a
    mirrored copy. `hits` as given on a first page."""
    from server.knowledge.app import pg_serving
    from server.knowledge.app.search import answered_before

    addresses = list(dict.fromkeys((h.namespace, h.source_uri) for h in hits))
    earlier = await answered_before(legs.query, addresses)
    if not earlier:
        return hits
    served, _gone = await pg_serving.keep_served(org, earlier)
    answered = {(h.namespace, h.source_uri) for h in served}
    legs.pools = {
        leg: [h for h in pool if (h.namespace, h.source_uri) not in answered]
        for leg, pool in legs.pools.items()
    }
    return [h for h in hits if (h.namespace, h.source_uri) not in answered]


def page_rows(input: KnowledgeSearchInput, pool: int) -> int:
    """The rows a search asks its legs for. Collapsing sections, folding copies and
    collapsing documents leave out hits after the statement: ask for three times the
    page, so it still fills when at most twice the page folds, and one more row for each
    ref `exclude` names. A preference (`prefer`) asks for as many, so a preferred hit
    ranked past the page can move onto it. `pool` is a reranker's head when one applies
    (0 when none does): the legs fetch at least that many, not that many times three."""
    if input.order == "recent":
        # One row per document version comes back and one hit per document is served:
        # three times the page leaves room for the versions the head check drops and
        # for a document's other live versions.
        rows = input.top_k * 3
    else:
        folds = input.collapse_sections or input.dedupe or input.collapse_documents
        wide = folds or input.exclude or input.prefer
        rows = max(input.top_k * 3 if wide else input.top_k, pool)
    # Twice that under a creation-date filter, whose statement lets through the documents
    # that record no creation time for the render to leave out, so the page still fills.
    return (rows * 2 if _by_creation(input) else rows) + len(input.exclude)


def default_vector_leg_rows(org: str, namespace: str) -> int:
    """The rows the vector leg of a search of the namespace is asked for when the
    request sets no field but its query: the page of `page_rows`, with the reranker
    this caller's search takes, as a hybrid search widens its fused legs."""
    from server.knowledge.app.search_legs import fused_rows

    asked = KnowledgeSearchInput(org=org, namespace=namespace, query="")
    return fused_rows(page_rows(asked, _rerank_pool(_rerank_endpoint(asked))))


def scoped_query(
    input: KnowledgeSearchInput,
    namespaces: Sequence[str],
    *,
    model: str,
    query_vec: list[float],
    top_k: int,
    words: list[str],
    **legs: Any,
) -> HybridSearchQuery:
    """The query a search of `input` over `namespaces` reads with: its scope and every
    filter it asks for, `words` being the query's words (`bm25.tokenize`), and the legs'
    inputs `legs`, a source filter's tags among them (`source_tags`)."""
    from server.knowledge.app.search import HybridSearchQuery

    window = date_range(input.since, input.until)
    created = input.date == "created"
    return HybridSearchQuery(
        org=input.org,
        namespaces=tuple(namespaces),
        embedding_model=model,
        query_vec=query_vec,
        top_k=top_k,
        tags=list(input.tags or []),
        tags_every=input.tags_every,
        exclude_tags=list(input.exclude_tags),
        since_seconds=input.since_seconds,
        dated=None if created else window,
        created=window if created else None,
        # A search ordered by date with neither a word nor a literal lists every document
        # its filters keep.
        list_all=input.order == "recent" and not words and input.contains is None,
        uri_prefixes=list(input.uri_prefix or []),
        session_ids=list(input.session_ids),
        source_classes=list(input.source_classes),
        formats=list(input.formats),
        block_types=list(input.block_types),
        every_token=words if input.match == "all" else [],
        docset=docset_of(input),
        brute_force=input.brute_force,
        include_hidden=input.include_hidden,
        **legs,
    )


def _namespaces_search(
    input: KnowledgeSearchInput,
    embedder: Embedder,
    query_vec: list[float],
    pool: int,
    dropped: _Dropped,
    *,
    checked: SearchPasses | None = None,
    after: Position | None = None,
    literals: tuple[str, ...] = (),
    rewrite_vec: list[float] | None = None,
    source_tags: tuple[str, ...] = (),
) -> Callable[[list[str]], Awaitable[list[tuple[str, list[ChunkHit]]]]]:
    """A search over several namespaces in the requested mode, one statement per leg
    whatever their number: the vector leg alone (semantic), the lexical leg alone
    (lexical), or in hybrid mode the vector, lexical and exact-key legs fused, with the
    literal leg over the query's identifiers `literals` (`literal_terms_for`) and the
    rewrite leg ranked by `rewrite_vec` (`rewrite_leg.resolve`) fused in. The hits
    come back grouped per namespace, each one its source's head serves
    (`pg_serving.served_search`), and what is left out is counted in `dropped`. A fused
    search reads the rows of its lexical hits after that check, for the hits of the page
    alone (`LegPools.read`). A search ordered by date reads after the position `after`,
    the one its cursor names, and records in `dropped` where its order statement
    stopped. `source_tags` keeps the documents of the sources a source filter selected."""
    from server.knowledge.app import bm25 as knowledge_bm25
    from server.knowledge.app import pg_serving
    from server.knowledge.app.search_legs import collect
    from server.knowledge.domain.exact_keys import query_keys

    words = knowledge_bm25.tokenize(input.query)
    tokens = words if input.search_mode != "semantic" else []
    # The exact-key leg runs in hybrid mode, fused with the other two.
    keys = query_keys(input.query) if input.search_mode == "hybrid" else []

    page_k = page_rows(input, pool)
    recent = input.order == "recent"

    async def _ranked(namespaces: list[str], top_k: int) -> LegPools:
        base = scoped_query(
            input,
            namespaces,
            model=embedder.model_name,
            query_vec=query_vec,
            top_k=top_k,
            words=words,
            literals=literals,
            tokens=tokens,
            keys=keys,
            rewrite_vec=rewrite_vec or [],
            recent=recent,
            after=after if recent else None,
            source_tags=source_tags,
        )
        return await collect(
            base,
            input.search_mode,
            lexical_weight=input.lexical_weight,
            # The pass over a namespace's assigned sources ranks the pools again.
            pooled_rows=checked is not None,
        )

    async def _search(namespaces: list[str]) -> list[tuple[str, list[ChunkHit]]]:
        captured: list[LegPools] = []

        async def fetch(top_k: int) -> list[ChunkHit]:
            legs = await _ranked(namespaces, top_k)
            captured[:] = [legs]
            return await legs.ranked()

        hits, gone = await pg_serving.served_search(input.org, fetch, page_k, by_date=recent)
        # The rows of the fused page's lexical hits, read once the rule has judged it.
        hits, late = await captured[0].read(
            hits, functools.partial(pg_serving.keep_served_chunks, input.org)
        )
        dropped.count += gone + late
        if recent:
            hits = await _unanswered(input.org, captured[0], hits)
            cut_at = captured[0].cut_at
            dropped.ordinary = dropped.served = PageEdge(more=cut_at is not None, resume=cut_at)
        if checked is not None:
            legs = captured[0]
            serving, fallback = await legs.serving(hits)
            dropped.count += len(hits) - len(fallback)
            hits = fallback
            await checked.collect(
                legs.query,
                serving,
                legs=tuple(legs.pools),
                fallback=hits,
                top_k=page_k,
                weights=legs.weights,
                k=legs.k,
            )
        by_ns: dict[str, list[ChunkHit]] = {}
        for hit in hits:
            by_ns.setdefault(hit.namespace, []).append(hit)
        return list(by_ns.items())

    return _search


async def _search_marked(
    input: KnowledgeSearchInput,
    namespaces: list[str],
    search: Callable[[list[str]], Awaitable[list[tuple[str, list[ChunkHit]]]]],
    checked: SearchPasses,
    dropped: _Dropped,
    *,
    literals: tuple[str, ...] = (),
) -> tuple[list[tuple[str, list[ChunkHit]]], list[tuple[str, list[ChunkHit]]], int]:
    from server.core.ch import set_query_tag
    from server.core.vectors.private_first import best_similarity, private_first_passes

    possible = [namespaces]
    if _private_first(input, literals) and len(namespaces) > 1:
        visibility = await namespace_visibility.visibility_map(input.org, namespaces)
        split = private_first_passes(input.namespace, namespaces, visibility)
        if split is not None:
            possible = [names for names in split if names]
    counts = []
    set_query_tag("knowledge.mirror.search_passes")
    for names in possible:
        before = dropped.count
        await search(names)
        counts.append(dropped.count - before)

    def selected(
        passes: list[list[RankedHit]],
    ) -> tuple[list[tuple[str, list[ChunkHit]]], int, int]:
        if len(passes) > 1:
            first = [(item.chunk.namespace, [item.chunk]) for item in passes[0]]
            if best_similarity(first, not_noise()) >= PRIVATE_HIT_THRESHOLD:
                passes = passes[:1]
        by_ns: dict[str, list[ChunkHit]] = {}
        for pool in passes:
            for item in pool:
                by_ns.setdefault(item.chunk.namespace, []).append(item.chunk)
        return list(by_ns.items()), sum(counts[: len(passes)]), len(passes)

    finished = await checked.finish()
    final, dropped.count, used = selected(finished)
    checked.restrict_proofs(finished[:used])
    ordinary, ordinary_dropped, _ = selected(checked.ordinary())
    return final, ordinary, ordinary_dropped


def _private_first(input: KnowledgeSearchInput, literals: tuple[str, ...]) -> bool:
    """Whether an `all_mine` search reads the addressed and private namespaces first, and
    the public ones only when no hit of that pass answers the query. A search ordered by
    date has no similarity to end the first pass on. A `lifecycle` other than `include`
    could end it on an archived hit it then leaves out or ranks lower, so the public
    namespaces that replace an archived one would go unread. A search with literal terms
    (`literals`) could end it on a close hit that holds none of them, so a public
    document that holds one would go unread. Each reads every namespace in one pass."""
    return (
        input.namespace_scope == "all_mine"
        and input.order != "recent"
        and input.lifecycle == "include"
        and not literals
    )


async def _search_private_first(
    input: KnowledgeSearchInput,
    namespaces: list[str],
    search: Callable[[list[str]], Awaitable[list[tuple[str, list[ChunkHit]]]]],
    *,
    literals: tuple[str, ...] = (),
) -> list[tuple[str, list[ChunkHit]]]:
    from server.observability.otel import traced

    return await search_private_first(
        input.namespace,
        namespaces,
        search,
        visibility=(
            functools.partial(namespace_visibility.visibility_map, input.org)
            if _private_first(input, literals)
            else None
        ),
        threshold=PRIVATE_HIT_THRESHOLD,
        # A noise section near the query does not stand in for the public documents.
        may_end=not_noise(),
        span=functools.partial(traced, "ch.query.chunks", top_k=input.top_k),
    )


def _as_search_hits(
    results_per_ns: list[tuple[str, list[ChunkHit]]], *, literal: bool = False
) -> list[_SearchHit]:
    """The hits the legs ranked as a search serves them, each with its ref and how it
    matched: also `literal` when the request's literal string held for every hit."""
    # Imported here: `parked` reads documents through `parked_reads`, which imports this
    # module.
    from server.memory.app.loom_search import parked

    also = ("literal",) if literal else ()
    noting = parked.noting()
    all_hits: list[_SearchHit] = []
    for ns, hits in results_per_ns:
        for h in hits:
            # The revision this search read, for a receipt of a hit the answer keeps.
            note_document(ns, h.source_uri, revision=h.revision, doc_version=h.doc_version)
            ref = hit_ref(ns, h.source_uri, h.chunk_idx, h.doc_version)
            matched_by = ordered_matches((*h.matched, *also))
            if noting:
                # Where a cut parks the hit: its key, and a mirrored copy's stored row,
                # which its dump leaves out.
                parked.note(
                    "knowledge",
                    ref,
                    parked.chunk_ref(
                        ns, h.source_uri, h.chunk_idx, h.doc_version, h.revision, h.stored_at
                    ),
                )
            hit = _SearchHit(
                ref=ref,
                matched_by=matched_by,
                source_uri=h.source_uri,
                chunk_idx=h.chunk_idx,
                content=h.content,
                tags=h.tags,
                distance=h.distance,
                similarity=1.0 - h.distance,
                namespace=ns,
                ingested_at=h.ingested_at,
                section_path=list(h.section_path),
                section=h.section,
                lexical_score=h.lexical_score,
                # semantic-only hits rank by similarity; fused / lexical
                # hits carry the score their leg or the fusion assigned
                score=h.score if h.score else (1.0 - h.distance),
                agent=h.agent,
                session_id=h.session_id,
                source_class=h.source_class,
                revision=h.revision,
                format=h.format,
                block_type=h.block_type,
                locator=h.locator,
                keys_matched=list(h.keys_matched),
                noise=h.noise,
                hidden=h.hidden,
                hidden_spans=h.hidden_spans,
            )
            hit._context = h.context  # per hit: two versions of one chunk carry their own
            hit._stored_at = h.stored_at
            hit._char_start, hit._line_start = h.char_start, h.line_start
            hit._dated_at = h.dated_at
            hit._doc_version = h.doc_version
            all_hits.append(hit)
    return all_hits


def _newest_first(pages: list[list[_SearchHit]]) -> list[_SearchHit]:
    """One hit per document, newest first, of a search ordered by date. Each of `pages`
    is one namespace's hits in the order their statement gave them, so they are merged
    on the statement's key, not sorted again. A document's first hit is kept: the first
    matching chunk of the version dated latest among those the head check left in, which
    is not always the one written last where a document holds several live versions.
    Each live version took a row of the statement's page, so fewer than `top_k`
    documents can come out of a full page. Each is marked as unscored
    (`UNSCORED_SOURCE`)."""
    seen: set[tuple[str, str]] = set()
    out: list[_SearchHit] = []
    for hit in heapq.merge(*pages, key=_position, reverse=True):
        if (address := (hit.namespace, hit.source_uri)) not in seen:
            seen.add(address)
            hit.source = UNSCORED_SOURCE
            out.append(hit)
    return out


async def _narrow_spans(
    embedder: Embedder,
    query_vec: list[float],
    top: list[_SearchHit],
    *,
    proofs: SearchProofs | None = None,
) -> None:
    """The sentence window nearest the query, per hit, from one batched embed over every
    returned chunk's windows. Fail-open."""
    from server.observability.otel import traced

    try:
        from server.memory.app.spans import best_spans

        async def _embed_many(texts: list[str]) -> list[list[float]]:
            if proofs is not None:
                await proofs.check()
            # A sentence window is sized in characters, and a chunk stored under another
            # embedder or window setting can hold one past this embedder's limit.
            vectors = list(
                await embedder.embed_many(await fit_inputs(embedder, texts, path="span"))
            )
            if proofs is not None:
                await proofs.check()
            return vectors

        # The windows are the hits' text: the call is judged by the namespace storing each
        # hit, a mirror's included, as the rerank is.
        with (
            traced("embed.compute.spans", n=len(top)),
            endpoint_posture.carrying(hit_documents.stored_at(h)[0] for h in top),
        ):
            spans = await best_spans(query_vec, [h.content for h in top], _embed_many)
        for hit, sp in zip(top, spans, strict=False):
            if sp is not None:
                hit.span, hit.span_start, hit.span_end = sp.text, sp.start, sp.end
                hit.span_similarity = sp.similarity
    except LostCorpus:
        raise
    except Exception as e:  # noqa: BLE001 — the chunk is still the answer
        degradations.partial("knowledge", "spans_unnarrowed", e)
        log.debug("knowledge.search span narrowing skipped: %s", e)


def _collapse_by_section(hits: list[_SearchHit]) -> list[_SearchHit]:
    """One hit per (namespace, document, section), best-ranked first, with the
    number of folded siblings on the survivor. Hits with no section path are
    left alone: a headless document's windows are distinct units."""
    seen: dict[tuple[str, str, tuple[str, ...]], _SearchHit] = {}
    out: list[_SearchHit] = []
    for h in hits:
        if not h.section_path:
            out.append(h)
            continue
        key = (h.namespace, h.source_uri, tuple(h.section_path))
        survivor = seen.get(key)
        if survivor is None:
            seen[key] = h
            out.append(h)
        else:
            survivor.siblings_folded += 1
    return out
