"""The loom_search fan-out: one question over every plane that could answer it.

Memory (plus the scoped repository's decisions), knowledge (plus the scoped
repository's documents), profile, conversations, authorized tracker records and,
when asked, the asker's live sources are registered sections (`sections.py`),
run at once under one deadline after their capture consent is resolved; the
sections are assembled into one payload and trimmed by the answer-first rules
(answer_first.py), and each section's leg goes into the answer's coverage. An
issue that a served knowledge hit and a general tracker row both name is served
once, as the hit (`drop_documented_issues`). A failed section returns
`{"error": ..., "results": []}` and one the deadline cut returns
`{"results": [], "cut_off": "deadline"}`; the others still answer. A section that
cannot apply a literal filter the request sets (`contains`, `match: "all"`,
`uri_prefix`) reports itself skipped, so no section serves a hit lacking the literal.
Typed input refusals propagate instead of producing partial results. The MCP
`loom_search` tool renders this payload as its text and lean result; the `search`
operation returns it as is.
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import nullcontext
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

from server.core import cut_deadline, request_tail, request_work, scan_slots
from server.core.ch import set_query_tag
from server.core.diagnostics import private_work
from server.core.errors import ValidationError, VectorInputTooLargeError
from server.core.read_envelope import (
    SERVED_STATES,
    Applied,
    Coverage,
    CoverageNotes,
    Cut,
    LegCoverage,
    LegState,
    NextCall,
    RerankLeg,
    coverage_add_leg,
    coverage_notes,
    coverage_trim,
    coverage_withhold,
    fanout_leg,
)
from server.identity.app.request_scope import request_scope
from server.knowledge.api.models_docset import LiteralOutcome, LiteralPass
from server.knowledge.app import (
    coverage_sources,
    coverage_tally,
    live_search,
    repo_docs,
    source_publication,
)
from server.knowledge.app.knowledge_search import knowledge_leg, literal_coverage
from server.knowledge.app.lexical_leg import first_path
from server.knowledge.app.source_access import ReadPlan
from server.knowledge.domain import mark_notes
from server.knowledge.domain.hit_folding import canonical_link
from server.live.domain.model import LegResult
from server.memory.api.models_loom_search import (
    SOURCE_TITLE_CHARS,
    DecisionQuoteHit,
    LiveSearchHit,
    LiveSearchResults,
    SearchInput,
)
from server.memory.api.models_search import MemorySearchInput, _MemorySearchHit
from server.memory.app.agent_rules import request_rule_agent, served_hits
from server.memory.app.ask.reader_render import READER_EXCERPT_CHARS, render_reader_block
from server.memory.app.decision_trust import TrustFields
from server.memory.app.loom_search.answer_first import (
    HELD_BACK,
    TURNS_BESIDE_A_LEAD,
    Lead,
    answer_first,
    held_back_of,
)
from server.memory.app.loom_search.repo_decisions import memory_with_repo_decisions
from server.memory.app.loom_search.sections import (
    Deadline,
    Earlier,
    PlanFilter,
    SearchPlan,
    SectionResult,
    filter_skip,
    finish_section,
    note_dropped,
    order_skip,
    register_section,
    run_sections,
)
from server.memory.app.loom_search.tracker_leg import tracker_leg
from server.memory.app.profile_search import search_profile
from server.memory.app.serve_line import drop_off_line_search_hits
from server.memory.domain import code_change
from server.memory.domain.context_block import keeps_served_place
from server.memory.domain.cut_mark import marked
from server.memory.domain.memory_kinds import kind_tags, serve_kinds_first
from server.observability import metrics

if TYPE_CHECKING:
    from server.knowledge.api.models_conversations import (
        ConversationSearchInput,
        ConversationSearchOutput,
    )
    from server.knowledge.api.models_knowledge import KnowledgeSearchOutput

log = logging.getLogger(__name__)

# Query words that name nothing in a profile section — otherwise "where does
# the user live" matches every persona that says "user".
_PROFILE_STOPWORDS: frozenset[str] = frozenset(
    {
        "about",
        "after",
        "again",
        "before",
        "being",
        "could",
        "does",
        "doing",
        "during",
        "every",
        "first",
        "from",
        "have",
        "having",
        "here",
        "into",
        "just",
        "know",
        "like",
        "more",
        "most",
        "much",
        "only",
        "other",
        "over",
        "please",
        "same",
        "should",
        "since",
        "some",
        "still",
        "such",
        "than",
        "that",
        "their",
        "them",
        "then",
        "there",
        "these",
        "they",
        "thing",
        "things",
        "this",
        "those",
        "through",
        "under",
        "user",
        "users",
        "very",
        "want",
        "what",
        "when",
        "where",
        "which",
        "while",
        "with",
        "would",
        "your",
    }
)


def profile_hit_matches(query: str, label: str, value: str) -> bool:
    """A profile section matches when the whole query, or a query word of
    three or more letters, appears in its label — or when the whole query,
    or a query word of five or more letters that is not a stopword, appears
    in its value. Labels are names ("persona", "home"); values are prose,
    where short words match everything."""
    ql = str(query or "").lower().strip()
    if not ql:
        return False
    words = [t.strip(".,;:!?\"'()") for t in ql.split()]
    label_l = str(label or "").lower()
    if ql in label_l or any(len(t) > 2 and t in label_l for t in words):
        return True
    value_l = str(value or "").lower()
    if not value_l:
        return False
    if ql in value_l:
        return True
    return any(len(t) >= 5 and t not in _PROFILE_STOPWORDS and t in value_l for t in words)


# The match kinds (`matched_by`) the similarity floor never leaves out, by `literal`.
_FLOOR_EXEMPT: dict[LiteralPass, frozenset[str]] = {
    "auto": frozenset({"literal", "words", "key"}),
    "off": frozenset({"literal"}),
}


def knowledge_above_floor(
    knowledge: dict[str, Any], min_similarity: float, *, literal: LiteralPass
) -> tuple[dict[str, Any], int]:
    """The knowledge section without the hits under `min_similarity`, and how many it
    left out. A literal match is never left out; under `literal` auto neither is a hit
    the words leg or the exact-key leg matched. A hit with no similarity stays; 0 keeps
    every hit."""
    hits = knowledge.get("results")
    if not isinstance(hits, list) or min_similarity <= 0:
        return knowledge, 0
    exempt = _FLOOR_EXEMPT[literal]
    kept = [
        h
        for h in hits
        if not isinstance(h, dict)
        or h.get("similarity") is None
        or not exempt.isdisjoint(h.get("matched_by") or ())
        or float(h.get("similarity") or 0.0) >= min_similarity
    ]
    return {**knowledge, "results": kept}, len(hits) - len(kept)


_FloorMode = Literal["readmit", "ids_only", "drop"]


def floor_mode() -> _FloorMode:
    """loom_search's sub-floor handling (`mcp_loom_search_floor_mode`), validated."""
    from server.settings import settings

    mode = str(settings.mcp_loom_search_floor_mode)
    if mode == "readmit":
        return "readmit"
    if mode == "ids_only":
        return "ids_only"
    return "drop"


def drop_flagged_hits(memory: dict[str, Any]) -> dict[str, Any]:
    """The memory section without the rows the calibration flagged `below_threshold`,
    when at least one row is not flagged. The floor (`floor_mode`) and the abstain
    calibration are two thresholds: `drop` removes rows under the similarity floor,
    while the calibration flags rows under its own, higher bar — the reader is told to
    ignore those, so the agent surface does not serve them. The reader block loses their
    paragraphs when `search_sections` renders the block from the final rows. When
    every row is flagged the section is left as is: an abstain-shaped answer keeps its
    evidence."""
    hits = memory.get("results")
    if not isinstance(hits, list) or not hits:
        return memory
    flagged = [h for h in hits if isinstance(h, dict) and h.get("below_threshold")]
    if not flagged or len(flagged) == len(hits):
        return memory
    kept = [h for h in hits if not (isinstance(h, dict) and h.get("below_threshold"))]
    return {**memory, "results": kept, "below_threshold_dropped": len(flagged)}


def drop_documented_issues(tracker: dict[str, Any], knowledge: dict[str, Any]) -> dict[str, Any]:
    """The tracker section without the rows a served knowledge hit already names: in a
    `mode: "search"` section, a row whose `url` is the `source_link` of a hit of
    `knowledge`, with `duplicate_dropped` counting them. The hit is the form that stays:
    it carries the passage, the link and the date. The row carries the kind, number, title,
    state and link, so the answer then names the issue's state only where the passage does.
    The section is not refilled, and a duplicate-check section is returned as is: its rows
    answer whether the issue is already reported."""
    rows, hits = tracker.get("results"), knowledge.get("results")
    if tracker.get("mode") != "search" or not isinstance(rows, list) or not isinstance(hits, list):
        return tracker
    served = {canonical_link(h.get("source_link")) for h in hits if isinstance(h, dict)} - {""}
    kept = [
        r for r in rows if not isinstance(r, dict) or canonical_link(r.get("url")) not in served
    ]
    if len(kept) == len(rows):
        return tracker
    return {**tracker, "results": kept, "duplicate_dropped": len(rows) - len(kept)}


async def _conversation_leg(conv_input: ConversationSearchInput) -> ConversationSearchOutput:
    """The conversation leg. loom_search offers no delete, so it reads no session's
    writers, and it finishes the coverage the leg joins, so the leg names every
    namespace the search left unread."""
    from server.knowledge.app.conversations import handle_conversation_search

    return await handle_conversation_search(conv_input, deletable=False, view="full")


async def _run_knowledge(
    prepared: repo_docs.RepoSearchRequest | Exception, plan: ReadPlan
) -> repo_docs.RepoSearch:
    if isinstance(prepared, Exception):
        raise prepared
    return await repo_docs.run_repo_search(prepared, plan)


# The key of the knowledge section that counts the hits the similarity floor dropped;
# absent when none was.
BELOW_FLOOR_DROPPED = "below_floor_dropped"


class _Knowledge(NamedTuple):
    """The knowledge section as served, how the keyword ranking of the searches it was
    built from scored (`lexical_leg.first_path`) and what their literal passes did,
    which its coverage leg names (`knowledge_leg`), and the coverage notes, the options
    served otherwise than sent and the archived hits left out of the search whose hits
    it serves, with those that held no creation date under `date: "created"`, why the
    reranker did not run and the passages `collapse_documents` folded into each of its
    hits, by ref; the section carries none of them."""

    section: dict[str, Any]
    lexical: str | None
    notes: CoverageNotes
    applied: tuple[Applied, ...] = ()
    archived: int = 0
    literal: LiteralOutcome | None = None
    no_created_at: int = 0
    rerank: RerankLeg | None = None
    documents_folded: Mapping[str, int] = MappingProxyType({})


async def _filtered_knowledge(
    first: KnowledgeSearchOutput,
    widen: Callable[[int], Awaitable[KnowledgeSearchOutput]],
    plan: SearchPlan,
    top_k: int,
) -> _Knowledge:
    know = first.model_dump()
    know.pop("applied", None)
    lexical = first._lexical
    # A dump drops the coverage notes, so they are taken from the search whose hits are
    # served: the widened one once its hits answer; its applied options, archived trims
    # and literal passes too.
    notes, applied, archived = first._coverage_notes, first.applied, first._archived_trimmed
    literal, uncreated, rerank = first._literal, first._no_created_at, first._rerank
    served = first

    async def expanded(k: int) -> list[dict[str, Any]]:
        nonlocal lexical, notes, applied, archived, literal, uncreated, rerank, served
        found = await widen(k)
        notes, applied, archived = found._coverage_notes, found.applied, found._archived_trimmed
        literal, uncreated, rerank = found._literal, found._no_created_at, found._rerank
        served = found
        wider = found.model_dump()
        # Widening changes the served reranker, and a wider ranking that read a sample
        # leaves the answer incomplete; other metadata belongs to the first pass, and the
        # copies' count is the served hits' (`_note_folds_of_served`).
        know["reranked_by"] = wider["reranked_by"]
        lexical = first_path([lexical, found._lexical])
        return list(wider["results"])

    know["results"] = await served_hits(
        know["results"], expanded, lambda hit: hit["tags"], request_rule_agent(plan.agent), top_k
    )
    # A page ordered by date is unscored: no similarity to hold a floor against.
    floor = 0.0 if plan.order == "recent" else plan.min_similarity
    section, below = knowledge_above_floor(know, floor, literal=plan.input.literal)
    if below:
        section[BELOW_FLOOR_DROPPED] = below
    documents = {h.ref: h._documents_folded for h in served.results if h._documents_folded}
    return _Knowledge(
        section, lexical, notes, tuple(applied), archived, literal, uncreated, rerank, documents
    )


async def _ordinary_knowledge(
    first: repo_docs.RepoSearch,
    wider: repo_docs.RepoSearch | None,
    plan: SearchPlan,
) -> _Knowledge:
    await first.ordinary()
    served_wider = False

    async def expanded(k: int) -> KnowledgeSearchOutput:
        nonlocal served_wider
        if wider is not None:
            # A wider fallback is additive; served_hits keeps the first on failure.
            await wider.ordinary()
            served_wider = True
            return wider.output
        request = first.request.wider(k)
        # The saved authorized scopes run without any new mirror discovery.
        ordinary = await repo_docs.run_repo_search(request, ReadPlan(request.base.input.org))
        return await ordinary.current()

    knowledge = await _filtered_knowledge(
        first.output, expanded, plan, int(first.request.base.input.top_k)
    )
    if wider is not None and not served_wider:
        wider.discard()  # unused or failed: its legs' notes go with it, its renders' too
    return knowledge


async def _knowledge_section(
    first: repo_docs.RepoSearch, read: ReadPlan, plan: SearchPlan
) -> _Knowledge:
    wider: repo_docs.RepoSearch | None = None
    widening_error: Exception | None = None
    top_k = int(first.request.base.input.top_k)

    async def expanded(k: int) -> KnowledgeSearchOutput:
        nonlocal wider
        wider = await repo_docs.run_repo_search(first.request.wider(k), read)
        return wider.output

    async def eager(k: int) -> KnowledgeSearchOutput:
        nonlocal widening_error
        try:
            return await expanded(k)
        except Exception as error:  # noqa: BLE001 — the ranking that is served names it
            # A first ranking whose widening failed is never served: `cached` raises the
            # error again for the renewed ranking if it still needs the wider result.
            widening_error = error
            return first.output

    try:
        if not read.marked:
            return await _filtered_knowledge(first.output, expanded, plan, top_k)
        set_query_tag("knowledge.mirror.fanout")
        await first.current()
        if not first.fresh():
            return await _ordinary_knowledge(first, None, plan)
        initial = await _filtered_knowledge(first.output, eager, plan, top_k)
        if wider is None and widening_error is None:
            if first.fresh():
                for proof in first.publication_proofs:
                    source_publication.retain(proof)
                return initial
            return await _ordinary_knowledge(first, None, plan)
        await first.current()
        if not first.fresh():
            return await _ordinary_knowledge(first, wider, plan)
        used_wider = False

        async def cached(_k: int) -> KnowledgeSearchOutput:
            nonlocal used_wider
            used_wider = True
            if widening_error is not None:
                raise widening_error
            assert wider is not None
            # Renew only when the renewed first pass still needs the wider result.
            await wider.current()
            return wider.output

        final = await _filtered_knowledge(first.output, cached, plan, top_k)
        if not first.fresh() or (used_wider and wider is not None and not wider.fresh()):
            return await _ordinary_knowledge(first, wider, plan)
        for result in (first, wider) if used_wider and wider is not None else (first,):
            for proof in result.publication_proofs:
                source_publication.retain(proof)
        if wider is not None and not used_wider:
            wider.discard()  # built for the first ranking, unused by the renewed one
        return final
    except BaseException:
        # the section is an error, which the caller names: nothing of either search is served
        for search in (first, wider):
            if search is not None:
                search.discard()
        raise


async def _published_knowledge(
    first: repo_docs.RepoSearch, read: ReadPlan, plan: SearchPlan
) -> _Knowledge:
    with request_tail.publication_group() as publication:
        knowledge = await _knowledge_section(first, read, plan)
        # answer_first retains section metadata and counts withheld hits.
        publication.commit()
        return knowledge


# The section of a leg `reviewed_only` did not run. Its plane records no review by another
# person, so the leg is not started: the answer names the section instead of serving it
# unfiltered.
NOT_SEARCHED: dict[str, Any] = {"results": [], "skipped": "reviewed_only"}
# The section of a corpus the request's `sections` left out.
NOT_SELECTED: dict[str, Any] = {"results": [], "skipped": "sections"}


def _conversations_section(conv: ConversationSearchOutput) -> dict[str, Any]:
    """The thread-history section, bundled so "have we discussed X" lands in the same
    call: the search's dump with its hits under `results` alone. Its coverage block's
    leg is the answer's conversations leg (`_ConversationsSection`)."""
    conv_dump = conv.model_dump()
    conv_hits = conv_dump.get("results") or conv_dump.get("hits") or []
    # One list, not the same hits twice under `hits` and `results`.
    conv_dump.pop("hits", None)
    conv_dump.pop("coverage", None)
    return {**conv_dump, "results": conv_hits}


def _raise_fatal(results: Iterable[SectionResult], *, reviewed_only: bool) -> None:
    """Raise the first section error that is the call's answer rather than its section's:
    a query too long to embed, a refusal of the memory leg under `reviewed_only`, or a
    cancellation."""
    for error in (r.error for r in results if r.error is not None):
        if (
            isinstance(error, VectorInputTooLargeError)
            or (reviewed_only and isinstance(error, ValidationError))
            or not isinstance(error, Exception)
        ):
            raise error


# The literal filters the conversation section applies: `contains`, as its search's
# word-bounded `phrase`.
_CONVERSATION_FILTERS: frozenset[PlanFilter] = frozenset({"contains"})
# The most hits the conversation search answers (its own `top_k` bound).
CONVERSATION_TOP_K_MAX = 200


def _searched(
    name: str, value: Any, unread: Sequence[str] = (), reason: str = "fanout_limit"
) -> SectionResult:
    """Section `name` serving `value`: searched, or partly searched when a namespace limit
    left the readable `unread` names out, for `reason`."""
    return SectionResult(name, value, fanout_leg(name, unread, reason=reason))


def _skipped(name: str, reason: str) -> LegCoverage:
    return LegCoverage(leg=name, state="skipped", reason=reason)


def _exact_text(plan: SearchPlan) -> bool:
    """Whether the call asked for exact text: a `contains`, or the `verbatim` recipe."""
    return plan.input.contains is not None or plan.input.recipe == "verbatim"


def _memory_input(plan: SearchPlan) -> MemorySearchInput:
    asked = MemorySearchInput(
        org=plan.org,
        namespace=plan.namespace,
        # Cross-agent: a search spans what every tool wrote; one agent's would miss most hits.
        agent="*",
        query=plan.query,
        top_k=plan.top_k,
        tags=list(plan.input.tags),
        tags_every=plan.input.tags_every,
        exclude_tags=list(plan.input.exclude_tags),
        namespace_scope=plan.namespace_scope,
        recipe=plan.input.recipe,
        bodies=plan.input.bodies,
        # A summary is read by its head; memory.get holds the rest.
        short_summaries=True,
        # The agent surface always gets the "there is more" affordance.
        paging=True,
        page=plan.input.page.strip(),
        floor_mode=floor_mode(),
        quality_filter=True,
        # The memory section is memory.ask's reader block (dated, in ask order, whole
        # excerpts), rebuilt below from the rows kept; this render gives its instructions.
        render="reader",
        reviewed_only=plan.input.reviewed_only,
        since=plan.input.since,
        until=plan.input.until,
        exclude_keys=list(plan.exclude.keys),
    )
    # Each decision hit of the first page says where its outcome quote was said.
    asked._serve_quotes = True
    asked._parked = plan.parked
    return asked


def conversation_words(input: SearchInput) -> tuple[str, str | None]:
    """The query and the phrase the conversation section of `input` searches with: the
    literal alone when it names one, since with the question's words session search would
    also want one of them in each turn, and a turn holding only the literal would be
    lost."""
    literal = input.contains
    return ("" if literal is not None else input.query), literal


def _conversation_input(plan: SearchPlan) -> ConversationSearchInput:
    from server.knowledge.api.models_conversations import ConversationSearchInput

    query, phrase = conversation_words(plan.input)
    return ConversationSearchInput(
        org=plan.org,
        namespace=plan.namespace,
        agent="*",
        query=query,
        phrase=phrase,
        search_mode="lexical" if _exact_text(plan) else "hybrid",
        # Unset lists the turns holding the literal newest first, as without a query.
        order="recent" if plan.order == "recent" and query else None,
        # One more turn for each excluded one, which the section leaves out
        # (`_unseen_turns`); past the search's own bound the page may come back short.
        top_k=min(plan.top_k + len(plan.exclude.turns), CONVERSATION_TOP_K_MAX),
        namespace_scope=plan.namespace_scope,
    )


def _unseen_turns(found: ConversationSearchOutput, plan: SearchPlan) -> ConversationSearchOutput:
    """`found` without the turns `exclude` names, cut at the section's `top_k`. The
    conversation search takes no exclusion of its own, so the section asks it for as many
    more turns (`_conversation_input`)."""
    if not plan.exclude.turns:
        return found
    hits = [hit for hit in found.hits if hit.ref not in plan.exclude.turns]
    return found.model_copy(update={"hits": hits[: min(plan.top_k, CONVERSATION_TOP_K_MAX)]})


class _MemorySection:
    """The memory search plus the scoped repository's decisions. Its value is the
    search's output, which `search_sections` renders after the answer-first rules. Its
    leg names the namespaces the fan-out's limit left unread, then those its search left
    past the scope ceiling, which name the reason when the limit left none."""

    name = "memory"

    def applies(self, plan: SearchPlan) -> LegCoverage | None:
        return filter_skip(self.name, plan) or order_skip(self.name, plan)

    async def run(self, plan: SearchPlan) -> SectionResult:
        # A later page continues the home search alone; the knowledge leg re-runs on
        # every page and keeps the repository's documents.
        page = plan.input.page.strip()
        found = await memory_with_repo_decisions(
            _memory_input(plan), repo_namespace="" if page else plan.repo_namespace
        )
        await drop_off_line_search_hits(
            plan.org, plan.namespace, found.results, plan.input.include_scoped
        )
        fanned = list(plan.namespaces_skipped)
        unread = list(dict.fromkeys([*fanned, *found.namespaces_skipped]))
        return _searched(self.name, found, unread, "fanout_limit" if fanned else "scope_ceiling")


class _KnowledgeSection:
    """The knowledge search plus the scoped repository's documents, over the scope
    `build_plan` prepared, less the rules promoted for another bot. Over mirrored items
    its value is the search before its publication check, which `search_sections` runs
    once every section has answered (`finish_section`), so a permission revoked
    meanwhile is caught. Its leg names the namespaces the knowledge search's own limit
    left unread."""

    name = "knowledge"

    def applies(self, plan: SearchPlan) -> LegCoverage | None:
        # Its plane records no review by another person; it applies every literal filter.
        return _skipped(self.name, "filtered_out") if plan.input.reviewed_only else None

    async def run(self, plan: SearchPlan) -> SectionResult:
        assert plan.knowledge is not None  # build_plan prepares it whenever the section runs
        prepared, read = plan.knowledge
        # The source states of the coverage are read while the search runs.
        first, sources = await coverage_sources.beside(
            _run_knowledge(prepared, read),
            plan.org,
            prepared.namespaces if isinstance(prepared, repo_docs.RepoSearchRequest) else [],
            mirrors=read.searched_sources,
            left=cut_deadline.left_s,
        )
        if read.marked:
            return _searched(self.name, (first, sources))
        return await _knowledge_result(first, read, plan, sources)


async def _knowledge_result(
    first: repo_docs.RepoSearch,
    read: ReadPlan,
    plan: SearchPlan,
    sources: coverage_sources.Sources,
) -> SectionResult:
    """The knowledge section served from its search `first` and source access `read`,
    with the coverage `sources` read beside the search. Its leg is the search's
    (`knowledge_leg`), the hits the similarity floor dropped are a trim of the answer,
    and its notes are those of the search whose hits it serves. What its literal passes
    did rides on the result, for the leg to name once the answer is trimmed
    (`_coverage`)."""
    knowledge = await _published_knowledge(first, read, plan)
    section, lexical, notes, applied, archived, literal, uncreated, rerank, documents = knowledge
    leg = knowledge_leg(
        lexical,
        section.get("namespaces_skipped") or [],
        sources_unread=isinstance(sources, coverage_sources.SourcesUnread),
    )
    leg.rerank = rerank
    result = SectionResult(
        "knowledge",
        section,
        leg,
        applied=list(applied),
        literal=literal,
        documents_folded=documents,
    )
    result.notes.add(notes)
    result.trimmed["below_floor"] = int(section.get(BELOW_FLOOR_DROPPED) or 0)
    if archived:
        result.trimmed["archived"] = archived
    if uncreated:
        result.trimmed["no_created_at"] = uncreated
    if not isinstance(sources, coverage_sources.SourcesUnread):
        result.sources = list(sources)
    return result


class _ProfileSection:
    """Profile sections of the fan-out's namespaces; its leg names those the fan-out's
    limit left unread."""

    name = "profile"

    def applies(self, plan: SearchPlan) -> LegCoverage | None:
        if plan.input.reviewed_only:
            return _skipped(self.name, "filtered_out")
        return filter_skip(self.name, plan) or order_skip(self.name, plan)

    async def run(self, plan: SearchPlan) -> SectionResult:
        rows = await search_profile(  # By words, then by meaning
            plan.org,
            list(plan.namespaces),
            plan.query,
            top_k=plan.top_k,
            lexical=profile_hit_matches,
            scope=request_scope(),
        )
        return _searched(self.name, {"results": list(rows)}, plan.namespaces_skipped)


class _ConversationsSection:
    """Past-session turns by words and meaning. Given a `contains` it lists the turns that
    hold it, newest first, whatever words the question holds; under the `verbatim`
    recipe it ranks them by the question's words alone. Its rows carry no user bound the
    leg could apply, so a read scoped below the namespace gets no conversations. Its
    search matches a literal word-bounded, never as a whole identifier, and keeps no
    document address or every-word filter: under `contains_whole`, `match: "all"` or
    `uri_prefix`, and under a source filter, it is skipped. A search ordered by date lists
    the turns that hold its words newest first; with no word, the turns that hold its
    literal, else it is skipped (`no_query`)."""

    name = "conversations"

    def applies(self, plan: SearchPlan) -> LegCoverage | None:
        if plan.input.reviewed_only:
            return _skipped(self.name, "filtered_out")
        if plan.narrowed:
            return _skipped(self.name, "identity")
        if (skipped := filter_skip(self.name, plan, _CONVERSATION_FILTERS)) is not None:
            return skipped
        if plan.listing and plan.input.contains is None:
            return _skipped(self.name, "no_query")
        return None

    async def run(self, plan: SearchPlan) -> SectionResult:
        found = _unseen_turns(await _conversation_leg(_conversation_input(plan)), plan)
        assert found.coverage is not None  # the conversation search always finishes one
        # The search's own leg names what its own fan-out left unread; the hits are
        # counted once the answer-first rules served them.
        leg = found.coverage.legs[0].model_copy(update={"hits": None})
        return SectionResult(self.name, _conversations_section(found), leg)


class _TrackerSection:
    """Issues and pull requests of the tracker namespaces `build_plan` prepared; a
    scoped defect report gets the duplicate-check verdict."""

    name = "tracker"

    def applies(self, plan: SearchPlan) -> LegCoverage | None:
        if plan.input.reviewed_only:
            return _skipped(self.name, "filtered_out")
        if plan.narrowed:
            return _skipped(self.name, "identity")
        return filter_skip(self.name, plan) or order_skip(self.name, plan)

    async def run(self, plan: SearchPlan) -> SectionResult:
        if isinstance(plan.tracker, Exception):
            raise plan.tracker
        section = await tracker_leg(plan.query, plan=plan.tracker, top_k=plan.top_k)
        return _searched(self.name, section)


class _LiveSection:
    """The asker's connected sources, read live and never stored, each source its own
    leg (`live:<name>`) listed after the section's. A caller with no connected source
    to search is skipped. The section's leg is searched when every source's leg was,
    partly searched when some were, and otherwise reads as its first source's leg; a
    source whose leg failed, missed its deadline or lost its hits in the publication
    check cuts only its own hits. Each leg carries its wait for a rate limit or a
    breaker, and the section's leg the longest of them."""

    name = "live"

    def applies(self, plan: SearchPlan) -> LegCoverage | None:
        return filter_skip(self.name, plan, sources=True) or order_skip(self.name, plan)

    async def run(self, plan: SearchPlan) -> SectionResult:
        namespaces = (
            [*plan.namespaces, plan.repo_namespace] if plan.repo_namespace else plan.namespaces
        )
        # Under a source filter only the selected sources are asked.
        found = await live_search.search(
            plan.org,
            list(namespaces),
            plan.query,
            top_k=plan.top_k,
            selection=(
                None
                if plan.selection is None
                else [(s.namespace, s.name) for s in plan.selection.sources]
            ),
            deadline_s=plan.live_deadline_s,
        )
        if found is None:
            return SectionResult(self.name, None, _skipped(self.name, "not_configured"))
        if found.reason:
            return SectionResult(self.name, None, _skipped(self.name, "not_permitted"))
        with private_work() if request_work.mirror_marked() else nullcontext():
            found = await live_search.publish(found)
            bodies = plan.input.bodies != "none"
            hits = [
                LiveSearchHit(
                    id=hit.id,
                    title=hit.title,
                    url=hit.url,
                    provider=hit.provider,
                    content=hit.content if bodies else "",
                )
                for hit in found.hits
            ]
        legs = found.legs
        state, reason = _live_state(legs)
        value = LiveSearchResults(results=hits) if hits else None
        waits = [r.retry_after_s for r in legs if r.retry_after_s is not None]
        return SectionResult(
            self.name,
            value,
            LegCoverage(
                leg=self.name, state=state, reason=reason, retry_after_s=max(waits, default=None)
            ),
            withheld={"unplaceable": sum(r.withheld.get("unplaceable", 0) for r in legs)},
            legs=[
                LegCoverage(
                    leg=name,
                    state=r.state,
                    reason=r.reason,
                    hits=r.rows,
                    ms=r.stats.elapsed_ms if r.stats else None,
                    retry_after_s=r.retry_after_s,
                )
                for name, r in zip(_live_leg_names(legs), legs, strict=True)
            ],
            live_legs=legs,
        )


def _live_state(legs: Sequence[LegResult]) -> tuple[LegState, str | None]:
    """The live section's state: `searched` when every source's leg searched (or there
    was none), `partial` when some served, whose legs say why, else the state and reason
    of the first leg."""
    if all(r.state == "searched" for r in legs):
        return "searched", None
    if any(r.state in SERVED_STATES for r in legs):
        return "partial", None
    return legs[0].state, legs[0].reason


# not a setting: the coverage leg name's length bound (`LegCoverage.leg`)
_LEG_NAME_MAX = 80


def _live_leg_names(legs: Sequence[LegResult]) -> list[str]:
    """`live:<source name>` for each leg, or `live:<namespace>/<source name>` for names
    two legs share, the namespace cut from the left to fit the leg name's bound. Names
    the cut leaves equal end in `#<n>`, the n-th of them; a source name has no `#`."""
    shared = Counter(r.source_name for r in legs)
    names = [_live_leg_name(r, shared[r.source_name] > 1) for r in legs]
    equal = Counter(names)
    seen: Counter[str] = Counter()
    for i, (r, name) in enumerate(zip(legs, names, strict=True)):
        if equal[name] > 1:
            seen[name] += 1
            names[i] = _live_leg_name(r, True, f"#{seen[name]}")
    return names


def _live_leg_name(r: LegResult, qualified: bool, tag: str = "") -> str:
    name = f"live:{r.source_name}"
    if qualified:
        room = _LEG_NAME_MAX - len(name) - len(tag) - 1
        name = f"live:{r.namespace[-room:] if room > 0 else ''}/{r.source_name}"
    return name[: _LEG_NAME_MAX - len(tag)] + tag


for _section in (
    _MemorySection(),
    _KnowledgeSection(),
    _ProfileSection(),
    _ConversationsSection(),
    _TrackerSection(),
    _LiveSection(),
):
    register_section(_section)


def _unserved(plan: SearchPlan, result: SectionResult | None) -> dict[str, Any]:
    """The section of a corpus that served no search: one the request left out, one
    its `applies` skipped, or the error or cut its result carries."""
    if result is None:
        return dict(NOT_SELECTED)
    if result.value is None:
        return dict(NOT_SEARCHED) if plan.input.reviewed_only else {"results": []}
    return dict(result.value)


# The time the publication check of a knowledge search over mirrored items keeps before
# the deadline: the sections stop that much earlier.
# not a setting: the op's latency budget is the knob; this only splits its end
PUBLICATION_RESERVE_S = 0.25


async def search_sections(plan: SearchPlan, deadline: Deadline) -> tuple[dict[str, Any], Coverage]:
    """The assembled loom_search payload for `plan` and its coverage before
    `finish_coverage`: one leg per section the plan selects, in their order, each with
    the hits it served and the hits the answer-first rules held back. Every section
    reads the namespaces of `plan`, and the knowledge section leaves out the rules
    promoted for a bot other than the one `request_rule_agent(plan.agent)` names.

    A read of mirrored items (the knowledge scope `build_plan` prepared) runs every
    section as private work, and its knowledge section's publication check runs once
    every section answered, so a permission revoked meanwhile is caught, under the same
    deadline (`finish_section`): cut there, nothing of its searches is served. The
    sections then stop `PUBLICATION_RESERVE_S` before the deadline, so one that runs to
    it leaves the check its time.

    Under `reviewed_only` the memory section alone runs, with the field, so its check
    filters the rows before the cut; the others report themselves skipped, and
    knowledge, profile and conversations answer `NOT_SEARCHED`. A refusal of the
    memory leg is raised, since a section error would read as an empty filtered answer;
    so are a query too long to embed and a cancellation.

    The memory rows kept for a session, branch or person off the request's line are left
    out unless `include_scoped` (`serve_line.drop_off_line_search_hits`). `since` and
    `until` reach the memory leg, its repository decisions, the knowledge leg and its
    repository documents; the profile, conversation and tracker legs take no date. A
    leading home fact withholds none of the turns a search for exact text found."""
    # The source access of a read of mirrored items, None for any other read.
    mirrored = plan.knowledge[1] if plan.knowledge and plan.knowledge[1].marked else None
    reviewed_only = plan.input.reviewed_only
    sections_deadline = deadline if mirrored is None else Earlier(deadline, PUBLICATION_RESERVE_S)
    # Under the Postgres authority all the sections' reads count on one scan slot claim.
    with (
        nullcontext() if mirrored is None else private_work(),
        scan_slots.counting(plan.org),
        coverage_tally.collect() as tally,
    ):
        results = {r.name: r for r in await run_sections(plan, sections_deadline)}
        _raise_fatal(results.values(), reviewed_only=reviewed_only)
        knowledge = results.get("knowledge")
        if mirrored is not None and knowledge is not None and knowledge.leg.state in SERVED_STATES:
            (first, sources), read = knowledge.value, mirrored
            knowledge = await finish_section(
                knowledge, lambda: _knowledge_result(first, read, plan, sources), deadline
            )
            _raise_fatal([knowledge], reviewed_only=reviewed_only)
            results["knowledge"] = knowledge
        if knowledge is not None and knowledge.leg.state in SERVED_STATES:
            # The copies the documents leg's reads left out for their state.
            knowledge.withheld = tally.counts()
        note_dropped(results.values())

        # The QA verdict leads when the question is a defect report.
        payload: dict[str, Any] = {}
        tracker = results.get("tracker")
        if (
            tracker is not None
            and tracker.leg.state in SERVED_STATES
            and isinstance(tracker.value, dict)
        ):
            payload["tracker"] = tracker.value
        payload["memory"], models, settled, moved = _served_memory(plan, results.get("memory"))
        _serve_the_others(plan, results, payload)

        lead = answer_first(
            payload,
            plan.namespace,
            explain=plan.input.explain,
            moved=moved,
            keep_conversations=None if _exact_text(plan) else TURNS_BESIDE_A_LEAD,
        )
        held: dict[str, dict[str, int]] = payload.pop(HELD_BACK, {})
        if "tracker" in payload:
            # After the trimming: only a knowledge hit the answer serves stands for its issue.
            payload["tracker"] = drop_documented_issues(payload["tracker"], payload["knowledge"])
        read_in = _served_models(payload, models)  # memory.ask's order, not `kinds_first`'s
        # `kinds_first` does not reorder a later page
        page = plan.input.page.strip()
        _serve_kinds_first(payload, models, [] if page else plan.input.kinds_first, lead)
        _note_code_of_served(payload["memory"])
        _note_marks_of_served(payload["knowledge"])
        _note_folds_of_served(payload["knowledge"], knowledge)
        if settled is not None:
            # The block is rendered from the rows left after trimming, through their models:
            # the dumps hide the score_components the restatement notes read. The
            # repository's rows are labelled, unless the search is addressed to it.
            label = "" if plan.repo_namespace == plan.namespace else plan.repo_namespace
            payload["memory"]["reader_block"] = render_reader_block(
                [marked(m, READER_EXCERPT_CHARS) for m in read_in],
                settled.query,
                label_namespace=label,
                namespace=plan.namespace,
            )
        payload[SERVED_MEMORY_HITS] = _served_models(payload, models)
        payload[SERVED_APPLIED] = [
            a for r in results.values() if r.leg.state in SERVED_STATES for a in r.applied
        ]
        return payload, _coverage(results.values(), payload, held)


# Each dumped memory row and its search model, by the row's id. Holding the row keeps its
# id from being reused, so a step that copied a row would fail the lookup.
_Models = dict[int, tuple[dict[str, Any], _MemorySearchHit]]


def _served_memory(
    plan: SearchPlan, result: SectionResult | None
) -> tuple[dict[str, Any], _Models, MemorySearchInput | None, frozenset[int]]:
    """The memory section as the payload carries it, each decision row with where its
    quote was said (`decision_quote`), its rows' search models, the input the search ran
    (the block renders with its sanitized query, as memory.search does; None when the
    section served no search) and the ids of the rows the search moved for stale code."""
    if result is None or result.leg.state not in SERVED_STATES:
        return _unserved(plan, result), {}, None, frozenset()
    found = result.value
    dumped = found.model_dump()
    models: _Models = {}
    for d, m in zip(dumped["results"], found.results, strict=True):
        models[id(d)] = (d, m)
        if (quote := decision_quote(m._quote)) is not None:
            d["quote"] = quote.model_dump()
    moved = frozenset(i for i, (_, m) in models.items() if code_change.moved_for_stale_code(m))
    section = memory_section(dumped, plan.query, plan.namespace)
    return drop_flagged_hits(section), models, found._settled_input, moved


def memory_section(dumped: dict[str, Any], query: str, namespace: str) -> dict[str, Any]:
    """A dumped `memory.search` answer as the memory section of a `search.query` answer
    to `query` in `namespace`: its `next_page` handle as the section's `cut`, whose `next`
    reads the memory leg's next page; no `cut` when it has none."""
    out = dict(dumped)
    if next_page := out.pop("next_page", ""):
        arguments = {
            "page": next_page,
            "query": query,
            "namespace": namespace,
            "sections": ["memory"],
        }
        cut = Cut(reason="limit", next=NextCall(op="search.query", arguments=arguments))
        out["cut"] = cut.model_dump(exclude_none=True)
    return out


def decision_quote(t: TrustFields | None) -> DecisionQuoteHit | None:
    """Where a decision hit's outcome quote was said, from its trust fields read with the
    quote, and the read of the quoted document; None for a hit with no quote or whose
    document the caller cannot read (`TrustFields.quote_source`). The quoted words are
    left out: memory.get of the decision serves them."""
    if t is None or t.quote is None or t.quote_source is None:
        return None
    q, (namespace, uri) = t.quote, t.quote_source
    return DecisionQuoteHit(
        source_title=t.source_title[:SOURCE_TITLE_CHARS],
        speaker=q.speaker,
        said_at=q.said_at,
        offset_start_ms=q.offset_start_ms,
        recording_file=q.recording_file,
        offset_text=q.offset_text,
        link=q.link,
        link_kind=q.link_kind,
        next=NextCall(op="knowledge.get", arguments={"source_uri": uri, "namespace": namespace}),
    )


def _serve_the_others(
    plan: SearchPlan, results: dict[str, SectionResult], payload: dict[str, Any]
) -> None:
    """The knowledge, profile, conversations and live sections of `payload`."""
    for name in ("knowledge", "profile", "conversations"):
        section = results.get(name)
        if section is not None and section.leg.state in SERVED_STATES:
            payload[name] = section.value
        else:
            payload[name] = _unserved(plan, section)
    live = results.get("live")
    if live is not None and live.leg.state in SERVED_STATES:
        payload[SERVED_LIVE_LEGS] = live.live_legs
        if live.value is not None:
            payload["live"] = live.value


def _coverage(
    results: Iterable[SectionResult], payload: dict[str, Any], held: dict[str, dict[str, int]]
) -> Coverage:
    """One leg per section result, in order, as its section set it: a served leg with the
    hits its section serves and what its literal passes did for the first of them
    (`literal_coverage`), and the hits the answer-first rules held back (`held`, per
    section and reason), which count as trims of the answer. Every section's coverage
    notes join the block in the same order."""
    cov = Coverage(complete=True, summary="")
    for result in results:
        leg = result.leg
        if leg.state in SERVED_STATES:
            served = payload.get(result.name)
            leg.hits = _hit_count(served)
            if result.literal is not None:
                leg.literal = literal_coverage(result.literal, _first_matched_by(served))
        leg.held_back = held_back_of(held.get(result.name, {}))
        coverage_add_leg(cov, leg)
        for extra in result.legs:
            coverage_add_leg(cov, extra)
        for withheld, n in result.withheld.items():
            coverage_withhold(cov, withheld, n)
        for trimmed, n in result.trimmed.items():
            coverage_trim(cov, trimmed, n)
        cov.sources.extend(result.sources)
        coverage_notes(cov, result.notes)
    for counts in held.values():
        for why, n in counts.items():
            coverage_trim(
                cov, "below_floor" if why == "below_precision_floor" else "answer_first", n
            )
    return cov


def _hit_count(section: Any) -> int:
    rows = (
        section.get("results") if isinstance(section, dict) else getattr(section, "results", None)
    )
    return len(rows) if isinstance(rows, list) else 0


def _first_matched_by(section: Any) -> Sequence[str]:
    """How the first hit a served section holds matched (`matched_by`); () for none."""
    rows = section.get("results") if isinstance(section, dict) else None
    first = rows[0] if isinstance(rows, list) and rows else None
    return (first.get("matched_by") or ()) if isinstance(first, dict) else ()


# The key `search_sections` returns the search models of the served memory rows under.
# It is no section of the answer: the op's handler takes it off the payload and keeps the
# models on the output (`SearchOutput._memory_hits`). The models ride in the payload, not
# beside it, so a function that stands in for the fan-out returns sections alone.
SERVED_MEMORY_HITS = "_memory_hits"
# The same for the live legs the live section served (`SearchOutput._live_legs`).
SERVED_LIVE_LEGS = "_live_legs"
# The payload key of the request options the served sections served otherwise than sent,
# which the answer's `applied` names.
SERVED_APPLIED = "_applied"


def _served_models(
    payload: dict[str, Any], models: dict[int, tuple[dict[str, Any], _MemorySearchHit]]
) -> list[_MemorySearchHit]:
    """The search models of the memory rows served (`models`, by the dumped row's id), in
    the order they are served."""
    return [models[id(d)][1] for d in payload["memory"].get("results") or []]


def _serve_kinds_first(
    payload: dict[str, Any],
    models: dict[int, tuple[dict[str, Any], _MemorySearchHit]],
    kinds_first: list[str],
    lead: Lead,
) -> None:
    """Serve the memory rows of the named kinds first, in place. A row `keeps_served_place`
    names keeps its position, as do the home fact `answer_first` leads with and, under
    `explain`, the rows it would have withheld, so `explain` serves the order served
    without it with those rows in their places."""
    tags = kind_tags(kinds_first)
    rows = payload["memory"].get("results") or []
    if not tags or not rows:
        return
    held = {id(models[id(d)][1]) for d in rows if d is lead.row or id(d) in lead.kept_by_explain}
    served = serve_kinds_first(
        _served_models(payload, models), tags, lambda m: id(m) in held or keeps_served_place(m)
    )
    dump_of = {id(m): d for d, m in models.values()}
    payload["memory"]["results"] = [dump_of[id(m)] for m in served]


def _note_code_of_served(memory: dict[str, Any]) -> None:
    """Set the memory section's `code_note` from the rows left after trimming: the
    search's own is of every row it served. A failed leg's section has none."""
    if "code_note" in memory:
        states = (str(h.get("code_state") or "") for h in memory["results"])
        memory["code_note"] = code_change.compared(states)


def _note_folds_of_served(knowledge: dict[str, Any], result: SectionResult | None) -> None:
    """Set the knowledge section's `dedupe_collapsed` from the hits left after trimming,
    and count those with the passages `collapse_documents` folded into them (`result`'s
    `documents_folded`) in `loom.search.collapsed_total`: a copy of a hit the trims left
    out is not served."""
    hits = [h for h in knowledge.get("results") or () if isinstance(h, dict)]
    folded: Counter[str] = Counter(alt["why"] for h in hits for alt in h.get("alternates") or ())
    if folded:
        knowledge["dedupe_collapsed"] = dict(folded)
    else:
        knowledge.pop("dedupe_collapsed", None)
    by_ref: Mapping[str, int] = result.documents_folded if result is not None else {}
    documents = sum(by_ref.get(str(h.get("ref")), 0) for h in hits)
    metrics.record_search_collapsed({**folded, "document": documents})


def _note_marks_of_served(knowledge: dict[str, Any]) -> None:
    """Set the knowledge section's `code_note` from the hits left after trimming, and
    name on the request's row those an open mark ranked lower: the search's own note is
    of every hit it served. A failed or skipped leg's section has neither."""
    if "code_note" in knowledge:
        hits = knowledge["results"]
        knowledge["code_note"] = mark_notes.once_per_reply(hits)
        request_work.note_served_hits(
            (h["namespace"], h["source_uri"], h["chunk_idx"]) for h in hits
        )
