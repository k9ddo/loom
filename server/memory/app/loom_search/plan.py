"""`build_plan`: what a `search.query` request reads, settled before any section starts.

The fan-out is read once here: the profile section reads its namespaces, and the
profile and memory legs name those its limit left unread. The memory and conversation
searches resolve the same fan-out again from the request's memo (`resolve_fanout`, by
org, limit and kinds), so each of their legs names namespaces from the read its search
used; the knowledge scope resolves the knowledge fan-out, with its own limit and kinds,
once here too. The knowledge and conversation legs name the namespaces their own search
left unread, and the memory leg adds those its search left past the scope ceiling.
Prompt text is captured at the most restrictive consent of every namespace read, the
code scope's repository namespace and every planned tracker namespace included, before
any section runs.

The request's limits, its order (`search_order.order_for`) and its source filter are
settled first: a query with no word lists newest first under a filter, and a source
name the caller cannot read is refused before any section runs.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Final, Literal, NamedTuple, get_args

from server.code.app.repo_scope import repo_namespace_in_scope
from server.core.errors import ValidationError
from server.core.read_envelope import Applied
from server.identity.app.request_scope import request_scope
from server.knowledge.app import repo_docs, source_filter
from server.knowledge.app.source_access import ReadPlan, prepare
from server.knowledge.domain.search_order import Order, listing_filters, order_for, recent_words
from server.memory.api.models_loom_search import SearchInput, SectionName
from server.memory.app.loom_search.sections import SearchPlan, plan_filters
from server.memory.app.loom_search.tracker_leg import TrackerSearchPlan, prepare_tracker_search
from server.memory.app.search import date_window
from server.observability import degradations
from server.settings import settings

if TYPE_CHECKING:
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput
    from server.knowledge.app.knowledge_search import SearchScope
    from server.memory.app.search_pages import ParkedPage

log = logging.getLogger(__name__)

# The corpora a request may select; `live` is asked for by its own field.
SECTION_NAMES: Final[tuple[str, ...]] = get_args(SectionName)
# The sections that honour `sources` and `kinds`.
SOURCE_SECTIONS: Final = frozenset({"knowledge", "live"})
SOURCES_WITHOUT_SECTION: Final = (
    "sources and kinds filter the knowledge and live sections; add knowledge to sections "
    "or leave sources and kinds out."
)


class ServedOrder(NamedTuple):
    """The order a `search.query` is served in (`served_order`)."""

    order: Order
    # Its `applied` entry when the rule served it otherwise than sent.
    applied: Applied | None
    # Whether the query holds no word, so the knowledge section lists what the filters keep.
    listing: bool


def served_order(input: SearchInput) -> ServedOrder:
    """The order `input` is served in (`search_order.order_for`), a word being any run of
    letters or digits of the query, as a search by date matches it
    (`search_order.recent_words`)."""
    words = recent_words(input.query)
    order, applied = order_for(tokens=words, filters=listing_filters(input), requested=input.order)
    return ServedOrder(order, applied, not words)


def continued_order(input: SearchInput, order: Order) -> ServedOrder:
    """The order a page of `input` is served in: `order`, the one its first call was
    served in. The order rule is not run again: a first call an older build served may
    hold no word and no filter."""
    return ServedOrder(order, None, not recent_words(input.query))


async def build_plan(
    input: SearchInput,
    *,
    parked: ParkedPage | None = None,
    cursor: str | None = None,
    continued: bool = False,
    served: ServedOrder | None = None,
) -> SearchPlan:
    """The plan of `input`, addressed to the namespace the transport authorized, with the
    page its `page` names as the handler read it (`parked`), in the order `served` (the
    handler's, computed here when not given). A later page of a listing ordered by date
    (`continued`) continues its knowledge search from the `knowledge.search` cursor
    `cursor`, by date, under the limits its first call was admitted with, and selects
    what is left of its sources: a source gone since its first page selects nothing
    instead of being refused. An
    `all_mine` search also reads the caller's memory-kind namespaces; when they cannot
    be resolved it narrows to `namespace`, never widens.

    The tracker search is prepared here when the request selects it, so its targets
    share the consent; its error is kept for the tracker section to report. A caller
    with no readable tracker namespace has no tracker corpus, so the section is not
    listed. Under `reviewed_only`, a narrowed read or a literal filter (`plan_filters`)
    the search is not prepared, so no discovery tells whether the caller reads one: the
    section is listed and reports itself skipped. The knowledge scope and source access
    are prepared after the consent is narrowed, unless the knowledge section does not
    run."""
    from server.auth.fanout import namespaces_to_search
    from server.knowledge.app.knowledge_search import resolve_scope
    from server.observability.capture_consent import narrow_to

    if continued:
        # Neither a limit lowered since its first call nor the order rule refuses a page.
        order, order_applied, listing = served or continued_order(input, "recent")
    else:
        source_filter.check_limits(top_k=input.top_k, sources=input.sources, kinds=input.kinds)
        order, order_applied, listing = served or served_order(input)
    sections = set(input.sections or SECTION_NAMES)
    # A live hit is undated and carries no tag: under a window, required or excluded tags
    # or a later page the live sources are not asked, nor under `reviewed_only`.
    if input.live and not (
        input.reviewed_only
        or date_window.asked(input)
        or input.page.strip()
        or input.tags
        or input.exclude_tags
    ):
        sections.add("live")
    sourced = bool(input.sources or input.kinds)
    if sourced and not sections & SOURCE_SECTIONS:
        raise ValidationError(
            SOURCES_WITHOUT_SECTION, reason="sources_without_section", field="sources"
        )
    namespace_scope: Literal["this", "all_mine"] = input.namespace_scope or "all_mine"
    try:
        read, skipped = await namespaces_to_search(input.org, input.namespace, namespace_scope)
    except Exception as e:  # noqa: BLE001 — no fan-out namespaces narrows the search, never widens
        degradations.partial("loom_search", "namespaces_unresolved", e)
        log.warning("search namespace resolution failed (non-fatal): %s", e)
        # Consent is narrowed below over the addressed namespace (plus the code
        # scope's repository namespace), so no section reads wider than its consent.
        read, skipped, namespace_scope = [input.namespace], [], "this"
    # Under a code scope the repository's documents and decisions are read too (on a later
    # page, its documents only).
    repo_namespace = await repo_namespace_in_scope(input.org)
    narrowed = request_scope().narrowed
    filters = plan_filters(input)
    # Refused here, before any section reads, alike for a name that does not exist and
    # one the caller cannot read; the knowledge section searches the scope resolved here.
    know_input = knowledge_input(input, namespace_scope, order=order, cursor=cursor)
    scope = await resolve_scope(know_input, refuse=not continued) if sourced else None
    selection = scope.sources if scope is not None else None
    # Under a literal or source filter, or an order by date, the tracker section is
    # skipped (`filter_skip`, `order_skip`): no discovery.
    skips_tracker = filters or sourced or order == "recent"
    prepared = "tracker" in sections and not (input.reviewed_only or narrowed or skips_tracker)
    tracker = await _tracker(input) if prepared else None
    consent = [*read, repo_namespace] if repo_namespace else list(read)
    if isinstance(tracker, TrackerSearchPlan) and tracker.org == input.org:
        consent.extend(ns for ns in tracker.namespaces if ns not in consent)
    await narrow_to(input.org, consent)
    if isinstance(tracker, TrackerSearchPlan) and tracker.org != input.org:
        await narrow_to(tracker.org, list(tracker.namespaces))
    if prepared and tracker is None:
        sections.discard("tracker")
    # The knowledge plane records no review by another person: under `reviewed_only` its
    # section is skipped, and no scope is resolved for it.
    knowledge = (
        await _prepare_knowledge(know_input, repo_namespace, scope)
        if "knowledge" in sections and not input.reviewed_only
        else None
    )
    live_deadline_s, live_applied = _live_deadline(
        input.live_deadline_ms if "live" in sections else None
    )
    return SearchPlan(
        input=input,
        org=input.org,
        namespace=input.namespace,
        agent=input.agent,
        query=input.query,
        top_k=input.top_k,
        namespace_scope=namespace_scope,
        namespaces=tuple(read),
        namespaces_skipped=tuple(skipped),
        repo_namespace=repo_namespace,
        tracker=tracker,
        sections=frozenset(sections),
        narrowed=narrowed,
        view=input.coverage,
        knowledge=knowledge,
        min_similarity=float(
            settings.mcp_loom_search_knowledge_min_similarity
            if input.min_similarity is None
            else input.min_similarity
        ),
        filters=filters,
        live_deadline_s=live_deadline_s,
        live_applied=live_applied,
        parked=parked,
        order=order,
        listing=listing,
        order_applied=order_applied,
        selection=selection,
    )


def _live_deadline(requested: int | None) -> tuple[float, Applied | None]:
    """The live section's seconds for `live_deadline_ms`: the default when unset, the
    ceiling when past it, which `applied` then names."""
    if requested is None:
        return settings.knowledge_live_search_timeout_s, None
    max_s = settings.knowledge_live_search_timeout_max_s
    if requested / 1000 <= max_s:
        return requested / 1000, None
    applied = Applied(
        field="live_deadline_ms",
        requested=requested,
        served=int(max_s * 1000),
        setting="knowledge_live_search_timeout_max_s",
    )
    return max_s, applied


async def _tracker(input: SearchInput) -> TrackerSearchPlan | Exception | None:
    """The prepared tracker search, None when the caller reads no tracker namespace, or
    the error its preparation raised."""
    try:
        return await prepare_tracker_search(input.query, org=input.org, top_k=input.top_k)
    except Exception as e:  # noqa: BLE001 — the tracker section reports it; the others answer
        return e


def knowledge_input(
    input: SearchInput,
    namespace_scope: Literal["this", "all_mine"],
    *,
    order: Order | None = None,
    cursor: str | None = None,
) -> KnowledgeSearchInput:
    """The `knowledge.search` input the knowledge section of `input` searches with, over
    `namespace_scope`, in `order` (the one `input` is served in when not given), from
    `cursor` when given; a parked page reads its document refs under the same filters."""
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput

    return KnowledgeSearchInput(
        org=input.org,
        namespace=input.namespace,
        query=input.query,
        top_k=input.top_k,
        tags=list(input.tags),
        tags_every=input.tags_every,
        exclude_tags=list(input.exclude_tags),
        namespace_scope=namespace_scope,
        include_turns=input.include_turns,
        since=input.since,
        until=input.until,
        lifecycle=input.lifecycle,
        contains=input.contains,
        contains_whole=input.contains_whole,
        match=input.match,
        uri_prefix=list(input.uri_prefix),
        literal=input.literal,
        sources=list(input.sources),
        kinds=list(input.kinds),
        date=input.date,
        order=order or served_order(input).order,
        cursor=cursor,
    )


async def _prepare_knowledge(
    input: KnowledgeSearchInput, repo_namespace: str, scope: SearchScope | None
) -> tuple[repo_docs.RepoSearchRequest | Exception, ReadPlan]:
    """The knowledge scope (with the repository's documents), over `scope` when the plan
    resolved it, and its source access, or the error resolving it raised with an empty
    access, which the knowledge section reports."""
    try:
        request = await repo_docs.resolve_repo_search(
            input, repo_namespace=repo_namespace, scope=scope
        )
        return request, await prepare(input.org, request.namespaces, keeps_stale=True)
    except Exception as error:  # noqa: BLE001 — a failed knowledge scope leaves other sections available
        return error, ReadPlan(input.org)
