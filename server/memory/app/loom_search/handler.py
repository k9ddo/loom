"""search: the loom_search fan-out as a registry operation (wire models in
server/memory/api/models_loom_search.py; the legs and assembly in memory/app/loom_search)."""

from __future__ import annotations

from contextlib import nullcontext
from datetime import UTC, datetime
from typing import Any

from server.core.diagnostics import private_work
from server.core.errors import ValidationError
from server.core.past_time import Instants, Kind
from server.core.read_envelope import (
    UNREAD_REASONS,
    Coverage,
    finish_coverage,
)
from server.core.request_work import mirror_marked
from server.knowledge.app import bm25 as knowledge_bm25
from server.knowledge.domain.search_match import check_every_token
from server.memory.api.models_loom_search import SearchInput, SearchOutput
from server.memory.api.models_search import MemorySearchInput
from server.memory.app import past_time
from server.memory.app.loom_search import parked
from server.memory.app.loom_search.fanout import (
    SERVED_APPLIED,
    SERVED_LIVE_LEGS,
    SERVED_MEMORY_HITS,
    memory_section,
    search_sections,
)
from server.memory.app.loom_search.plan import build_plan, continued_order, served_order
from server.memory.app.loom_search.sections import BudgetDeadline, SearchPlan
from server.memory.app.search import date_window
from server.memory.app.search.output import page_expired_output
from server.memory.app.search_pages import PAGE_VERSION
from server.memory.domain.search_types import RecentNote
from server.observability import degradations, metrics

# The kinds the search returns with no time field and not with one.
_LEFT_OUT_AT_A_PAST_TIME: tuple[Kind, ...] = ("documents", "conversations", "tracker")


def _page_expired(input: SearchInput) -> SearchOutput:
    """The answer to a `page` that is unknown, expired, of a version this build does not
    read or parked for another principal: empty, `page_expired`, its memory section the
    memory leg's own answer to an expired page, and no leg run, so the caller runs the
    search again rather than reading a later page's other sections as the whole answer."""
    return SearchOutput.model_validate(
        {
            "coverage": parked.expired_coverage("memory", view=input.coverage),
            "memory": memory_section(
                page_expired_output().model_dump(), input.query, input.namespace
            ),
            "abstain_code": "page_expired",
        }
    )


async def _search_at(input: SearchInput, instants: Instants) -> SearchOutput:
    """The search at another time: the memory section alone, over the addressed
    namespace and every agent, as `memory.search` answers there with the same time
    fields, the namespace's shared copies at that time among its hits. No other section
    is run; each comes back empty, and `coverage` names the kinds left out."""
    from server.memory.app.search.past_time import search_at

    with degradations.unit():
        found = await search_at(
            MemorySearchInput(
                org=input.org,
                namespace=input.namespace,
                agent="*",
                query=input.query,
                top_k=input.top_k,
                tags=list(input.tags),
                tags_every=input.tags_every,
                exclude_tags=list(input.exclude_tags),
                bodies=input.bodies,
            ),
            instants,
            searched=_LEFT_OUT_AT_A_PAST_TIME,
        )
    assert found.coverage is not None  # a search at another time always answers one
    memory = memory_section(found.model_dump(mode="json"), input.query, input.namespace)
    memory.pop("coverage", None)
    empty: dict[str, Any] = {"results": []}
    out = SearchOutput(
        coverage=found.coverage,
        memory=memory,  # type: ignore[arg-type]
        knowledge=dict(empty),  # type: ignore[arg-type]
        profile=dict(empty),
        conversations=dict(empty),
    )
    out._memory_hits = list(found.results)
    return out


async def handle_search(input: SearchInput) -> SearchOutput:
    """The sections for `input.query`, addressed to the namespace the transport
    authorized (`build_plan`), run under one deadline taken from the op's latency budget
    (`BudgetDeadline`), with the coverage of every section's leg."""
    if input.reviewed_only and input.bodies == "unit":
        # Refused before any read: a unit body is document text, which no review covers.
        raise ValidationError("reviewed_only cannot be combined with bodies")
    # Refused before any leg runs, so no section answers it as its own error.
    date_window.window(input)  # refuses `until` earlier than `since`
    if input.match == "all":
        check_every_token(knowledge_bm25.tokenize(input.query))
    # A page continues the call that parked it in the order that call was served in, and
    # runs no order rule: the build that served it may have taken a query with no word and
    # no filter, which any other call is refused for. A memory page continues a search by
    # relevance, the one order that searches memory; a listing's page continues one by
    # date (`parked.search_query_recent_page`).
    served = continued_order(input, "relevance") if input.page.strip() else served_order(input)
    # A time field reads the version history of the addressed namespace by its own
    # short path: nothing below serves a request that carries one.
    instants = past_time.instants_of(
        "search.query",
        known_as_of=input.known_as_of,
        as_of=input.as_of,
        todays={
            "namespace_scope": input.namespace_scope == "all_mine",
            "live": input.live,
            "page": input.page.strip(),
            "bodies": input.bodies == "unit",
            "reviewed_only": input.reviewed_only,
            "since": input.since is not None,
            "until": input.until is not None,
            # The memory section that answers there applies no literal filter.
            "contains": input.contains is not None,
            "match": input.match == "all",
            "uri_prefix": bool(input.uri_prefix),
            # The memory section alone answers at another time.
            "sections": input.sections is not None and "memory" not in input.sections,
            # Documents are not searched at another time, nor listed by date.
            "sources": bool(input.sources),
            "kinds": bool(input.kinds),
            "date": input.date == "created",
            "order": served.order == "recent",
        },
    )
    if instants is not None:
        return await _search_at(input, instants)
    memory_page = None
    if input.page.strip():
        # A page of the memory leg's ranked tail continues the fan-out; one of the hits a
        # reply budget cut is served from its parked refs alone.
        found = await parked.read_page("search.query", input.org, input.namespace, input.page)
        version = found[2].get("v") if found is not None else None
        if found is None or version not in _PAGE_VERSIONS:
            return _page_expired(input)
        if version == parked.PAGE_VERSION_REFS:
            page = await parked.search_query_page(input, found)
            return page if page is not None else _page_expired(input)
        if version == parked.PAGE_VERSION_RECENT:
            page = await parked.search_query_recent_page(input, found)
            return page if page is not None else _page_expired(input)
        memory_page = found
    listed_at = datetime.now(UTC)
    plan = await build_plan(input, parked=memory_page, served=served)
    payload, cov = await search_sections(plan, BudgetDeadline())
    recent = await _listing(input, plan, payload, listed_at) if plan.order == "recent" else None
    with private_work() if mirror_marked() else nullcontext():
        _record_gap_miss(plan, payload, cov)
        served = payload.pop(SERVED_MEMORY_HITS, [])  # none from a stand-in fan-out
        live_legs = payload.pop(SERVED_LIVE_LEGS, ())
        empty = not any(leg.hits for leg in cov.legs)
        coverage = finish_coverage(cov, empty=empty, view=plan.view)
        metrics.record_coverage("search.query", coverage)
        applied = [a for a in (plan.order_applied, plan.live_applied) if a is not None]
        applied += payload.pop(SERVED_APPLIED, [])
        out = SearchOutput.model_validate({**payload, "coverage": coverage, "applied": applied})
        out._memory_hits = served
        out._live_legs = live_legs
        out._repo_namespace = plan.repo_namespace
        out._recent = recent
        return out


# The parked pages a `search.query` page reads: the memory leg's own, a cut reply's refs,
# and a listing ordered by date.
_PAGE_VERSIONS = frozenset({PAGE_VERSION, parked.PAGE_VERSION_REFS, parked.PAGE_VERSION_RECENT})


async def _listing(
    input: SearchInput, plan: SearchPlan, payload: dict[str, Any], listed_at: datetime
) -> RecentNote:
    """Where the listing of `input`, ordered by date and read at `listed_at`, continues:
    its knowledge section's `knowledge.search` cursor, taken off the section, which
    instead names the page of the next documents (`cut`) when any follow. With the
    knowledge section not searched the note holds no cursor and no scope, and a cut of
    the answer still parks a version 4 list: an older build answers it as expired instead
    of reading a first call it would refuse, such as one with an empty query."""
    from server.knowledge.app import parked_reads
    from server.knowledge.app.repo_docs import RepoSearchRequest

    knowledge = payload.get("knowledge")
    prepared = plan.knowledge[0] if plan.knowledge is not None else None
    args = parked.continued(input)
    if not isinstance(knowledge, dict) or not isinstance(prepared, RepoSearchRequest):
        return RecentNote(None, "", listed_at, args, plan.repo_namespace)
    cursor = knowledge.pop("next_cursor", None)
    note = RecentNote(
        cursor, parked_reads.scope_digest(prepared.base), listed_at, args, plan.repo_namespace
    )
    if cursor is not None:
        await parked.continue_listing(input, knowledge, note)
    return note


# The held-back reasons that mean an answer led and the rest was set aside.
_ANSWER_LED = frozenset({"home_fact_leads", "tracker_verdict_leads"})


def _record_gap_miss(plan: SearchPlan, payload: dict[str, Any], cov: Coverage) -> None:
    """A knowledge-gap miss of `plan`'s request: the memory section missed as
    `memory.search` does or had every hit fall below the precision floor, every other
    section came back empty, and nothing failed, led, narrowed the search or left archived
    hits out (`cov`, the answer's legs and trims)."""
    from server.knowledge.app.gaps import reads_whole_namespace, record_miss
    from server.knowledge.domain.gaps import memory_missed, unsettled
    from server.settings import settings

    if not settings.knowledge_gaps_enabled:
        return
    input, repo_namespace = plan.input, plan.repo_namespace
    if input.reviewed_only or date_window.asked(input) or plan.filters:
        return  # a filtered search that finds nothing is no gap in the namespace
    if plan.selection is not None or plan.order == "recent":
        return  # a source filter, or a listing by date, asks for part of the namespace
    if payload.get("live"):
        return  # a live answer must not become a persisted unanswered-query contribution
    if input.page.strip() or input.tags or input.exclude_tags:
        return  # a later page was judged with the first; tags narrow the search
    if any(leg.held_back and leg.held_back.reason in _ANSWER_LED for leg in cov.legs):
        return  # an answer led and withheld the rest
    if payload.get("tracker") or any(leg.reason in UNREAD_REASONS for leg in cov.legs):
        return  # tracker evidence answered, or the fan-out stopped short
    if any(leg.state in ("unavailable", "cut_off") for leg in cov.legs):
        return  # a section failed or ran out of time
    if cov.trimmed.get("archived"):
        return  # `lifecycle: exclude_archived` left hits out, as `knowledge.search` judges it
    memory = payload.get("memory") or {}
    others = [payload.get(k) or {} for k in ("knowledge", "profile", "conversations")]
    if any(s.get("results") for s in others):
        return
    hits = memory.get("results") or []
    if memory.get("term_leg") not in ("complete", "empty") or any(h.get("governed") for h in hits):
        return  # a governed definition answers, or a term leg not complete or empty may hold one
    if repo_namespace and repo_namespace != input.namespace:
        if any(h.get("namespace") == repo_namespace for h in hits):
            return  # a decision merged from the scoped repository answers
    if hits and not memory_missed(
        bool(memory.get("abstain")), str(memory.get("retrieval_risk") or "")
    ):
        return
    if any(
        unsettled(
            degraded=s.get("degraded"),
            pending_extraction=int(s.get("pending_extraction") or 0),
            stale_dropped=int(s.get("stale_dropped") or 0),
        )
        for s in (memory, *others)
    ):
        return
    if not reads_whole_namespace():
        return
    record_miss(
        op="search.query",
        org=input.org,
        namespace=input.namespace,
        query=input.query,
    )
