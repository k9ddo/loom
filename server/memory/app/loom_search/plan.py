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
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Final, Literal, get_args

from server.code.app.repo_scope import repo_namespace_in_scope
from server.core.read_envelope import Applied
from server.identity.app.request_scope import request_scope
from server.knowledge.app import repo_docs
from server.knowledge.app.source_access import ReadPlan, prepare
from server.memory.api.models_loom_search import SearchInput, SectionName
from server.memory.app.loom_search.sections import SearchPlan, plan_filters
from server.memory.app.loom_search.tracker_leg import TrackerSearchPlan, prepare_tracker_search
from server.memory.app.search import date_window
from server.observability import degradations
from server.settings import settings

if TYPE_CHECKING:
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput
    from server.memory.app.search_pages import ParkedPage

log = logging.getLogger(__name__)

# The corpora a request may select; `live` is asked for by its own field.
SECTION_NAMES: Final[tuple[str, ...]] = get_args(SectionName)


async def build_plan(input: SearchInput, *, parked: ParkedPage | None = None) -> SearchPlan:
    """The plan of `input`, addressed to the namespace the transport authorized, with the
    page its `page` names as the handler read it (`parked`). An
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
    from server.observability.capture_consent import narrow_to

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
    sections = set(input.sections or SECTION_NAMES)
    if input.sections is None and not input.page.strip():
        # The catalogue cards come with a first page of every search that names no
        # sections; a later page continues the hits of the others.
        sections.add("catalog")
    filters = plan_filters(input)
    # Under a literal filter the tracker section is skipped (`filter_skip`): no discovery.
    prepared = "tracker" in sections and not (input.reviewed_only or narrowed or filters)
    tracker = await _tracker(input) if prepared else None
    consent = [*read, repo_namespace] if repo_namespace else list(read)
    if isinstance(tracker, TrackerSearchPlan) and tracker.org == input.org:
        consent.extend(ns for ns in tracker.namespaces if ns not in consent)
    await narrow_to(input.org, consent)
    if isinstance(tracker, TrackerSearchPlan) and tracker.org != input.org:
        await narrow_to(tracker.org, list(tracker.namespaces))
    if prepared and tracker is None:
        sections.discard("tracker")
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
    # The knowledge plane records no review by another person: under `reviewed_only` its
    # section is skipped, and no scope is resolved for it.
    knowledge = (
        await _prepare_knowledge(knowledge_input(input, namespace_scope), repo_namespace)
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
    input: SearchInput, namespace_scope: Literal["this", "all_mine"]
) -> KnowledgeSearchInput:
    """The `knowledge.search` input the knowledge section of `input` searches with, over
    `namespace_scope`; a parked page reads its document refs under the same filters."""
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
    )


async def _prepare_knowledge(
    input: KnowledgeSearchInput, repo_namespace: str
) -> tuple[repo_docs.RepoSearchRequest | Exception, ReadPlan]:
    """The knowledge scope (with the repository's documents) and its source access, or
    the error resolving it raised with an empty access, which the knowledge section
    reports."""
    try:
        request = await repo_docs.resolve_repo_search(input, repo_namespace=repo_namespace)
        return request, await prepare(input.org, request.namespaces, keeps_stale=True)
    except Exception as error:  # noqa: BLE001 — a failed knowledge scope leaves other sections available
        return error, ReadPlan(input.org)
