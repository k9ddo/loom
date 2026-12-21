"""Domain metrics for Loom — retrieval quality and system state.

`otel.py` owns the OTel plumbing (providers, exporters, the per-op
`loom.requests` / `loom.request.duration` pair). This module owns the metrics
that describe *whether Loom is doing its job*, which is a different question
from whether requests are fast.

Rate, latency and errors per operation say nothing about whether retrieval
found anything, what it cost, or whether the background planes keep up: a
search that returns confidently wrong results in 40ms looks perfect on an HTTP
dashboard.

Two design rules, both load-bearing:

1. **Cardinality discipline.** Attributes are drawn only from a closed set:
   operation and bounded enums (plane names, abstain reasons, outcomes). Never
   a namespace, org, trust, consumer, process id, `memory_key`, `user_id`,
   `session_id`, query text or any other id: a deployment holds millions of
   namespaces, and each would mint series until the per-instrument limit folds
   every later tenant into the overflow series. Per-tenant figures are read
   from the ledger with org and namespace fixed. A value a caller can choose
   goes through a bounding helper (`_short_label`, `messages_bucket`) first.

2. **State goes in observable gauges, not counters.** Backlogs, breaker state
   and row counts are *levels*, not events. OTel observable gauges invoke a
   callback at export time, so they cost nothing on the request path — but the
   export interval is 3s and the export timeout is 2.5s, so any callback that
   touches ClickHouse MUST be cached AND must never produce inline (see
   `metrics_gauges._TTLCache`). An uncached CH query here would mean 20 extra
   queries a minute forever; a blocking one means a `MetricsTimeoutError` and a
   dropped export cycle every time the cache refreshes. The gauges live in
   `metrics_gauges`; this module holds the event instruments.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from itertools import product
from typing import Any, get_args

from server.core.diagnostics import public_only
from server.core.read_envelope import Coverage, NoteReason, selected_legs
from server.observability.token_estimate import estimate_value
from server.settings import settings as _settings

log = logging.getLogger(__name__)

# Instruments; None until `init_domain_metrics()` runs (or if OTel is off).
_search_results: Any = None
_search_top_similarity: Any = None
_search_confidence: Any = None
_search_judged_relevance: Any = None
_search_judge_verdict: Any = None
_search_abstain: Any = None
_search_plane_hits: Any = None
_search_assist: Any = None
_search_session_truncated: Any = None
_search_session_hits: Any = None
_search_coverage_incomplete: Any = None
_reply_cut: Any = None
_memory_writes: Any = None
_paid_errors: Any = None
_meter_lost: Any = None
_meter_unattributed: Any = None
_meter_unmetered: Any = None
_org_usage_drift: Any = None
_org_usage_timeouts: Any = None
_process_refusals: Any = None
_egress_refused: Any = None
_memory_build_tokens: Any = None
_memory_extraction_yield: Any = None
_extract_cost_per_row: Any = None
_memory_drops: Any = None
_links_refused: Any = None
_vocabulary_reads: Any = None
_links_written: Any = None
_links_deferred: Any = None
_instruction_plans: Any = None
_suggestion_events: dict[str, Any] = {}
_anchoring: Any = None
_anchoring_ms: Any = None
_anchoring_rows: Any = None
_anchor_marks_raised: Any = None
_anchor_marks_cleared: Any = None
_hidden_marked: Any = None
_secrets: Any = None
_hidden_reads: Any = None
_hidden_spans_stale: Any = None
_person_only_refusals: Any = None
_hidden_recheck: Any = None
_stt_jobs: Any = None
_stt_audio_seconds: Any = None
_document_purge: Any = None
_ontology_refs_owed: Any = None
_governance_removed: Any = None
_governance_deferred: Any = None
_store_check_checked: Any = None
_access_withheld: Any = None
_access_stale_sources: Any = None
_catalog_lint_findings: Any = None
_catalog_requests: Any = None
_source_qualification: Any = None
_source_clock_lag: Any = None
_source_fields_dropped: Any = None
_source_redactions: Any = None
_source_profile_refused: Any = None
_revalidation: Any = None
_decision_cascade: Any = None
_turn_map_writes: Any = None
_enumeration_shaped: Any = None
_attribute_tagged: Any = None
_graph_support_rereads: Any = None
_policy_decisions: Any = None
_procedure_runs: Any = None
_procedure_evolve: Any = None
_run_progress_parts: Any = None
_run_active_rows: Any = None
_run_intent_overlaps: Any = None
_run_links_resolved: Any = None
_code_why_verdicts: Any = None
_question_events: Any = None
_op_cost: Any = None
_op_tokens: Any = None
_llm_fallback: Any = None
_provider_retries: Any = None
_tracker_sections: Any = None
_tracker_section_ms: Any = None
_tracker_not_provided: Any = None
_tracker_edges_dropped: Any = None
_llm_response_cache: Any = None
_worker_passes: Any = None
_worker_pass_duration: Any = None
_auth_refusals: Any = None
_assistant_refusals: Any = None
_agents_provisioned: Any = None
_orgs_signed_up: Any = None
_jit_orgs_created: Any = None
_identity_index_skips: Any = None
_budget_backoff_served: Any = None
_budget_unverified: Any = None
_embed_inputs_cut: Any = None
_embed_inputs_refused: Any = None
_embed_reuse: Any = None
_embed_calls_saved: Any = None
_listing_tokens: Any = None
_knowledge_windows: Any = None
_live_legs: Any = None
_live_leg_duration: Any = None
_live_breaker_transitions: Any = None
_live_cache: Any = None
_live_check_failures: Any = None
_live_handle_refusals: Any = None
_live_registrations_unsafe: Any = None
_live_owner_notices: Any = None
_live_verifies: Any = None
_live_cancels: Any = None
_upstream_draws: Any = None
_upstream_throttles: Any = None
_upstream_headers_unparsed: Any = None

# The buckets of `loom.mcp.listing_tokens`, from 1,000 to 80,000 tokens: a curated roster
# lists a few thousand, the whole surface tens of thousands.
_LISTING_TOKEN_BOUNDS = tuple(1000.0 * k for k in (1, 2, 3, 4, 6, 8, 10, 15, 20, 30, 40, 60, 80))
# The buckets of `loom.live.leg_duration`, from 50 ms to the longest live deadline.
_LIVE_LEG_BOUNDS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 600.0)
# A clock's lag from a quarter hour to a week, in seconds: its bounds sit between an hour and
# a few days.
_CLOCK_LAG_BOUNDS = (
    900.0,
    1800.0,
    3600.0,
    7200.0,
    14400.0,
    43200.0,
    86400.0,
    172800.0,
    259200.0,
    604800.0,
)

_initialized = False

# Planes whose `distance` is a genuine vector cosine. Everything else stores a
# synthesized value: "record" holds 1 - lexical_rank_score, and
# "computed"/"derived"/"scalar" evidence rows hardcode distance=0.0. Only these
# may feed a similarity metric — see record_search_quality.
# Ops whose response this module describes. An explicit set, not duck typing:
# keying on `results` alone would also match memory.get_many (a dict),
# memory.related and knowledge.search, padding the abstain-rate denominator, and
# requiring `retrieval_risk` would drop memory.search_trace, which has no such
# field. `test_every_search_op_is_covered_by_the_shape_gate` fails if a new op
# grows a retrieval envelope without being added here.
# code.search deliberately mirrors memory.search's abstain wire fields so
# this same pipeline covers it (span attrs, Langfuse scores, abstain
# metrics). Its hits carry no cosine `distance`, so the quality histograms
# skip them harmlessly.
_SEARCH_OPS: frozenset[str] = frozenset(
    {"memory.search", "memory.search_trace", "memory.ask", "code.search", "knowledge.search"}
)

# Hit `source` values whose `distance` is a genuine cosine (knowledge hits
# mark themselves "knowledge"; their distance is the vector leg's cosine even
# in hybrid mode, where `score` is the fused rank).
_COSINE_PLANES: frozenset[str] = frozenset(
    {"fact", "chunk", "summary", "entity_summary", "observation", "anchor", "knowledge"}
)


def _short_label(value: str | None) -> str:
    """A worker name, or a namespace handed to a trace score: '-' when empty, cut at
    64 characters."""
    if not value:
        return "-"
    text = str(value)
    return text if len(text) <= 64 else text[:64]


def init_domain_metrics(meter: Any) -> None:
    """Create the domain instruments on an existing meter.

    Called from `otel.py` once the MeterProvider exists. Safe to call twice.
    """
    global _initialized
    if _initialized:
        return
    try:
        _init_search_instruments(meter)
        _init_memory_instruments(meter)
        _init_anchor_instruments(meter)
        _init_governance_instruments(meter)
        _init_access_instruments(meter)
        _init_catalog_instruments(meter)
        _init_source_field_instruments(meter)
        _init_revalidation_instruments(meter)
        _init_hidden_text_instruments(meter)
        _init_screen_instruments(meter)
        _init_document_purge_instruments(meter)
        _init_ontology_refs_instruments(meter)
        _init_lineage_instruments(meter)
        _init_discussion_instruments(meter)
        _init_stt_instruments(meter)
        _init_procedure_instruments(meter)
        _init_run_instruments(meter)
        _init_build_cost_instruments(meter)
        _init_cost_instruments(meter)
        _init_tracker_check_instruments(meter)
        _init_embed_input_instruments(meter)
        _init_embed_reuse_instruments(meter)
        _init_knowledge_window_instruments(meter)
        _init_worker_instruments(meter)
        _init_auth_instruments(meter)
        _init_egress_instruments(meter)
        _init_assistant_instruments(meter)
        _init_usage_meter_instruments(meter)
        _init_org_usage_instruments(meter)
        _init_org_delete_instruments(meter)
        _init_org_identity_instruments(meter)
        _init_task_instruments(meter)
        _init_read_batch_instruments(meter)
        _init_live_instruments(meter)
        _init_upstream_budget_instruments(meter)
        from server.observability import pg_pipeline

        pg_pipeline.register(meter)
        _initialized = True
        log.info("loom domain metrics initialized")
    except Exception as e:  # noqa: BLE001 — metrics init must not stop startup
        log.warning("domain metrics init failed: %s", e)


def _init_search_instruments(meter: Any) -> None:
    """The retrieval-quality instruments."""
    global _search_results, _search_top_similarity, _search_confidence
    global _search_judged_relevance, _search_judge_verdict, _search_abstain
    global _search_plane_hits, _search_assist, _search_session_truncated, _search_session_hits
    global _search_coverage_incomplete, _reply_cut
    # --- Retrieval quality -------------------------------------------
    # The core question: did the search find anything, and did it know
    # how sure it was?
    _search_results = meter.create_histogram(
        name="loom.search.results",
        description="Number of results returned per search",
        unit="1",
    )
    # The single most diagnostic retrieval signal. A drifting top
    # similarity means the corpus, the embedder or the query mix changed
    # — visible here long before users report bad answers.
    _search_top_similarity = meter.create_histogram(
        name="loom.search.top_similarity",
        description="Cosine similarity of the best hit (1.0 - distance)",
        unit="1",
    )
    _search_confidence = meter.create_histogram(
        name="loom.search.confidence",
        description="Loom's own retrieval_confidence for the response",
        unit="1",
    )
    # The INDEPENDENT quality axis. `confidence` and `top_similarity` above
    # are loom grading itself against its own embedder's distance
    # distribution; this comes from a judge that shares none of that state, so
    # the two can disagree — and the disagreement is the signal.
    #
    # Emitted as a metric, not only as a Langfuse score, for two reasons: the
    # alert that pages on quality collapse should not depend on a third party
    # being up, and it belongs beside the self-graded series it is meant to be
    # compared against.
    _search_judged_relevance = meter.create_histogram(
        name="loom.search.judged_relevance",
        description="Independent LLM judge's relevance rating for a sampled search",
        unit="1",
    )
    _search_judge_verdict = meter.create_counter(
        name="loom.search.judge_verdict",
        description="Judge verdicts on sampled searches, by category",
        unit="1",
    )
    # Abstention is a feature, not an error — but a rising abstain rate is
    # the earliest signal that retrieval has stopped working.
    _search_abstain = meter.create_counter(
        name="loom.search.abstain",
        description="Searches that abstained, by reason",
        unit="1",
    )
    # Which retrieval plane actually produced the winning hits. Tells you
    # which legs earn their latency: if the chunk plane never wins, it is
    # costing you a round-trip for nothing.
    _search_plane_hits = meter.create_counter(
        name="loom.search.plane_hits",
        description="Hits contributed per retrieval plane/source",
        unit="1",
    )
    # Optional LLM assists (rerank / HyDE / iterative judge) each add 1-3s.
    # Counting them separates "search is slow" from "search needed help".
    _search_assist = meter.create_counter(
        name="loom.search.assist",
        description="Optional retrieval assists engaged, by kind",
        unit="1",
    )
    # A session search whose words matched more turns than it scores: only the newest
    # months were ranked. A rising count says the cap is too low for the corpus.
    _search_session_truncated = meter.create_counter(
        name="loom.search.session_truncated",
        description="Session searches that scored only the newest months, by source",
        unit="1",
    )
    # Which source and which ranking serve session search's hits: how often the words
    # leg finds a turn the meaning leg does not.
    _search_session_hits = meter.create_counter(
        name="loom.search.session_hits",
        description="Session search hits served, by source and match",
        unit="1",
    )
    # A search answer whose coverage is not complete, once per reason: a leg not fully
    # searched, a source not current or copies withheld. Tells which part of the data
    # plane leaves answers short.
    _search_coverage_incomplete = meter.create_counter(
        name="loom.search.coverage_incomplete",
        description="Search answers whose coverage is incomplete, by operation and reason",
        unit="1",
    )
    # A read reply cut to its reply budget: which kind of reply and whether the caller's
    # budget or the transport's ceiling cut it.
    _reply_cut = meter.create_counter(
        name="loom.reply.cut",
        description="Read replies cut to their reply budget, by reply shape and reason",
        unit="1",
    )


def _init_memory_instruments(meter: Any) -> None:
    """The memory lifecycle instruments."""
    global _paid_errors, _memory_writes, _policy_decisions, _memory_drops
    global _enumeration_shaped, _attribute_tagged, _graph_support_rereads, _instruction_plans
    global _suggestion_events, _links_refused, _vocabulary_reads
    global _links_written, _links_deferred
    # --- Memory lifecycle --------------------------------------------
    # Belief revision outcomes. `outcome` is a closed enum, so this stays
    # low-cardinality while answering "are writes being merged, flagged as
    # conflicts, or rejected outright?"
    # A request that ran the model (or the embedder) and then
    # failed is money spent for nothing; the ledger row has the cost and
    # the error code, this counter puts them on the same panel as latency.
    _paid_errors = meter.create_counter(
        name="loom.ops.paid_errors",
        description="Failed requests that had already incurred upstream cost",
        unit="1",
    )
    _memory_writes = meter.create_counter(
        name="loom.memory.writes",
        description=(
            "Memory write outcomes (created/updated/merged/duplicate/"
            "conflicted/rejected/blacklisted/too_large/precondition_failed/"
            "error/unchanged)"
        ),
        unit="1",
    )

    # Ingest drop ledger (memory/app/drops.py). `stage` and `reason` are
    # bounded by convention (they also land in LowCardinality columns);
    # the free-text `item` never becomes a label.
    # History-policy gate verdicts (identity/app/policy_gate.py): mode × decision
    # × errored. In shadow mode `deny` counts what enforce WOULD block.
    _policy_decisions = meter.create_counter(
        name="loom.policy.decisions",
        description="History-policy gate decisions by mode, decision and errored",
        unit="1",
    )

    _memory_drops = meter.create_counter(
        name="loom.memory.drops",
        description=(
            "Items the memory ingest pipeline dropped, truncated or gave "
            "up on, by stage and reason (mirrors loom.memory_drops)"
        ),
        unit="1",
    )

    # Links refused at write; `reason` is a closed enum (`self_link`, the relation
    # registry's `relation_unknown`, `relation_retired` and `endpoint_type`, and
    # `source_unknown`: a mirrored copy no registered source names, not derived).
    _links_refused = meter.create_counter(
        name="loom.links.refused",
        description="Links refused at write, by reason",
        unit="1",
    )
    # Link rows an owner's write stored, by relation (a seed relation's name, `other` for
    # a namespace's own) and authority; and the document waves whose links were deferred.
    _links_written = meter.create_counter(
        name="loom.links.written",
        description="Link rows owners' writes stored, by relation and authority",
        unit="1",
    )
    _links_deferred = meter.create_counter(
        name="loom.links.derive_deferred",
        description="Documents and copies whose links, aliases and record were deferred",
        unit="1",
    )

    # Team vocabulary reads by `read` (the presence read or the build) and `result`: hit
    # (answered from this process's cache), miss (read now), failed (serves no vocabulary
    # for 10 s and is noted on no pack of a namespace without it) or stale (a build not
    # kept because a register of its namespace moved its generation meanwhile).
    _vocabulary_reads = meter.create_counter(
        name="loom.vocabulary.reads",
        description="Team vocabulary presence reads and builds, by read and result",
        unit="1",
    )

    _enumeration_shaped = meter.create_counter(
        name="loom.memory.search.enumeration_shaped",
        description=(
            "memory.search queries shaped like a memory-extraction locator "
            "(asks for the stored records as a class); "
            "a signal, not a refusal"
        ),
        unit="1",
    )

    _attribute_tagged = meter.create_counter(
        name="loom.memory.attribute_tagged",
        description=(
            "Memory rows labelled attribute:<class> at write time — the value "
            "mentions a protected attribute or a proxy"
        ),
        unit="1",
    )

    # A walk, a path, a list of relations, a read of neighbours and the entity test of a
    # summary or an outline test live support for the facts the read can keep; where the
    # strongest of them lost their rows the read is made again over more candidates.
    _graph_support_rereads = meter.create_counter(
        name="loom.memory.graph.support_rereads",
        description=(
            "Hops of facts.traverse, frontiers of facts.path, pages of facts.list, "
            "neighbour reads of facts.related and entity tests of namespace.summary and "
            "memory.outline read a second time under the support test, by operation"
        ),
        unit="1",
    )

    # How often a plan for a repository's instruction file adds a rule, only edits the
    # file, counts for the offer, or answers empty and why.
    _instruction_plans = meter.create_counter(
        name="loom.memory.instruction_plans",
        description=(
            "memory.instructions_plan answers by outcome: added, changed, counted, or "
            "the reason nothing was added"
        ),
        unit="1",
    )

    # What becomes of link and kind suggestions, one counter an event, by type and
    # relation: a low accepted share against rejected means the pass suggests noise.
    _suggestion_events = {
        event: meter.create_counter(
            name=f"loom.memory.suggestions.{event}",
            description=f"Link and kind suggestions {event}, by type and relation",
            unit="1",
        )
        for event in ("made", "accepted", "rejected", "expired", "dropped")
    }


def _init_anchor_instruments(meter: Any) -> None:
    """The instruments of documents' anchors."""
    global _anchoring, _anchoring_ms, _anchoring_rows, _anchor_marks_raised, _anchor_marks_cleared
    # A document write whose anchors could not be recorded is stored anyway (`deferred`);
    # the outcomes tell a parse's cost from a delete's tombstones and a write the record
    # already described, and the time is what anchoring adds inside the write's claim.
    _anchoring = meter.create_counter(
        name="loom.knowledge.anchoring",
        description="Document writes by anchoring outcome: parsed, restamped, deleted, deferred",
        unit="1",
    )
    _anchoring_ms = meter.create_histogram(
        name="loom.knowledge.anchoring_ms",
        description="Wall time of a document write's anchoring wave, by outcome",
        unit="ms",
    )
    _anchoring_rows = meter.create_counter(
        name="loom.knowledge.anchoring_rows",
        description="Parse records and anchor rows document writes inserted, by outcome",
        unit="1",
    )
    # Parts of document marks: opened by the anchor worker or a write, closed by how.
    _anchor_marks_raised = meter.create_counter(
        name="loom.knowledge.anchor_marks_raised",
        description="Parts of document section marks opened: an anchored definition changed",
        unit="1",
    )
    _anchor_marks_cleared = meter.create_counter(
        name="loom.knowledge.anchor_marks_cleared",
        description="Parts of document section marks closed, by how",
        unit="1",
    )


def _init_governance_instruments(meter: Any) -> None:
    """The instruments of the documents source governance deletes or defers."""
    global _governance_removed, _governance_deferred, _store_check_checked
    _governance_removed = meter.create_counter(
        name="loom.knowledge.governance.removed",
        description="Documents source governance deleted for good, and chat threads it "
        "removed messages past retention from, by source kind, cause and reason",
        unit="1",
    )
    _governance_deferred = meter.create_counter(
        name="loom.knowledge.governance.deferred",
        description="Documents source governance recorded as deferred by a legal hold, by "
        "source kind, cause and reason",
        unit="1",
    )
    _store_check_checked = meter.create_counter(
        name="loom.knowledge.store_check.checked",
        description="Stored transcripts the store check asked the store about, by mode and verdict",
        unit="1",
    )


def _init_access_instruments(meter: Any) -> None:
    """The instruments of the uploads an access list kept from their readers, and of the
    mirrored sources the copy age scan finds with stale lists."""
    global _access_withheld, _access_stale_sources
    _access_withheld = meter.create_counter(
        name="loom.knowledge.access.withheld",
        description="Uploads to a mirrored source not stored because their access list was "
        "absent, too long or read ahead of the server's clock, or sent with a list already "
        "past the source's bound (acl_stale), by reason",
        unit="1",
    )
    _access_stale_sources = meter.create_counter(
        name="loom.knowledge.access.stale_sources",
        description="Mirrored sources assigned to a worker subject, not paused, that the copy "
        "age scan found holding a copy whose access list is past the source's bound, so no "
        "reader is shown it; each pass adds the sources of the page it read",
        unit="{source}",
    )


def _init_catalog_instruments(meter: Any) -> None:
    """The instruments of the source card lint, the catalogue's reads and its clocks."""
    global _catalog_lint_findings, _catalog_requests, _source_clock_lag, _source_qualification
    _catalog_lint_findings = meter.create_counter(
        name="loom.catalog.lint.findings",
        description="Findings the source card lint made of a card write, by rule and action "
        "(refuse or advise)",
        unit="1",
    )
    _catalog_requests = meter.create_counter(
        name="loom.catalog.requests",
        description="knowledge.catalog reads, by result (ok or failed)",
        unit="1",
    )
    _source_qualification = meter.create_counter(
        name="loom.source.qualification",
        description="Capability word results stored from a qualification, by stage, word "
        "and outcome",
        unit="1",
    )
    _source_clock_lag = meter.create_histogram(
        name="loom.source.clock_lag",
        description="Seconds each clock of a source lagged when the catalogue refreshed it, "
        "by clock (content, deletion)",
        unit="s",
        explicit_bucket_boundaries_advisory=_CLOCK_LAG_BOUNDS,
    )


def _init_source_field_instruments(meter: Any) -> None:
    """The instruments of what the field profiles of source workers did to the records
    they read."""
    global _source_fields_dropped, _source_redactions, _source_profile_refused
    _source_fields_dropped = meter.create_counter(
        name="loom.source.fields_dropped",
        description="Fields a source worker's field profile left out of the records it read",
        unit="1",
    )
    _source_redactions = meter.create_counter(
        name="loom.source.redactions",
        description="Values a source worker's field profile redacted, by kind (domain, mask, drop)",
        unit="1",
    )
    _source_profile_refused = meter.create_counter(
        name="loom.source.profile_refused",
        description="Documents a source worker did not send because their record does not "
        "have the shape its field profile needs",
        unit="1",
    )


def _init_revalidation_instruments(meter: Any) -> None:
    """The instrument of the revalidation pass at the end of a source's sync turn."""
    global _revalidation
    _revalidation = meter.create_counter(
        name="loom.knowledge.revalidation",
        description="Revalidation pass outcomes by kind: checked, changed, gone, moved, "
        "skipped, partial, error",
        unit="1",
    )


def _init_document_purge_instruments(meter: Any) -> None:
    """The instrument of the purge of documents removed for privacy."""
    global _document_purge
    _document_purge = meter.create_counter(
        name="loom.knowledge.purge",
        description="Documents removed for privacy that a knowledge_document_purge pass "
        "handled, by outcome: purged (every version and copy gone), left (rows still "
        "readable, purged again at a later pass)",
        unit="1",
    )


def _init_ontology_refs_instruments(meter: Any) -> None:
    """The instrument of the code-ref rows a register could not write under the refs
    lease and left to the follow."""
    global _ontology_refs_owed
    _ontology_refs_owed = meter.create_counter(
        name="loom.ontology_refs.owed",
        description="Vocabulary entries whose code-ref rows a register left owed, by result: "
        "written (its owed item stored), failed (not stored: the hourly reconcile writes "
        "the rows), settled (a follow pass wrote the rows)",
        unit="1",
    )


def _init_lineage_instruments(meter: Any) -> None:
    """The instrument of the decision cascade."""
    global _decision_cascade
    _decision_cascade = meter.create_counter(
        name="loom.decision.cascade",
        description="Mined decisions the decision_cascade pass acted on after their document "
        "left every read or came back, by action: retired, deleted (purged), kept (a person "
        "stood behind it), restored",
        unit="1",
    )


def _init_screen_instruments(meter: Any) -> None:
    """The instrument of the document write path's secret screen."""
    global _secrets
    _secrets = meter.create_counter(
        name="loom.knowledge.secrets",
        description="Credential-shaped values document writes screened, by action: masked, "
        "held, refused (a document or a bulk call not stored) or detector_error (a text "
        "held, or refused before every replica screens, because the detector failed); and "
        "held values a namespace admin released or purged",
        unit="1",
    )


def _init_hidden_text_instruments(meter: Any) -> None:
    """The instruments of text an original file hid, and of the acts only a person takes."""
    global _hidden_marked, _hidden_reads, _hidden_spans_stale, _person_only_refusals
    global _hidden_recheck
    _hidden_marked = meter.create_counter(
        name="loom.knowledge.hidden_passages_marked",
        description="Hidden passages document writes stored as an ingest, a source sync or an "
        "instance import marked them, by reason and whether default reads leave them out",
        unit="1",
    )
    _hidden_reads = meter.create_counter(
        name="loom.knowledge.hidden_reads",
        description="Reads a person opted into hidden text with include_hidden, by op",
        unit="1",
    )
    _hidden_spans_stale = meter.create_counter(
        name="loom.knowledge.hidden_spans_stale",
        description="Reads of a document whose stored hidden-text spans did not match its "
        "text, served as holding none or, in the file hook, as its pointer, by op",
        unit="1",
    )
    _person_only_refusals = meter.create_counter(
        name="loom.knowledge.person_only_refusals",
        description="Acts only a person may take refused, by act and why: agent or mcp",
        unit="1",
    )
    _hidden_recheck = meter.create_counter(
        name="loom.knowledge.hidden_recheck",
        description="Hidden-text recheck runs of live documents, by outcome: checked, "
        "reflagged, text_changed, conflict, failed, cancelled, retried (the job runs again) "
        "or published (the row landed and a later step failed)",
        unit="1",
    )


def _init_discussion_instruments(meter: Any) -> None:
    """The instruments of meeting and chat documents."""
    global _turn_map_writes
    _turn_map_writes = meter.create_counter(
        name="loom.knowledge.turn_map.writes",
        description="Turn maps written beside a stored meeting or chat document, by outcome: "
        "written, or deferred when the map insert failed after the document's row",
        unit="1",
    )


def _init_stt_instruments(meter: Any) -> None:
    """The instruments of the transcribe stage of audio and video jobs."""
    global _stt_jobs, _stt_audio_seconds
    _stt_jobs = meter.create_counter(
        name="loom.knowledge.stt.jobs",
        description="Transcribe-stage runs of audio and video jobs, by how each ended "
        "(transcribed: handed to the ingest queue; waiting: back to pending, the attempt "
        "refunded; retried; failed; cut: erased or cancelled while it ran) and by the "
        "route's backend (none when no route was read); a job in a mirror is not counted",
        unit="1",
    )
    _stt_audio_seconds = meter.create_counter(
        name="loom.knowledge.stt.audio_seconds",
        description="Seconds of audio or video the transcriber's answered calls measured, by "
        "backend; a job in a mirror is not counted",
        unit="s",
    )


def _init_procedure_instruments(meter: Any) -> None:
    """The procedure plane instruments."""
    global _procedure_runs, _procedure_evolve
    # --- Procedure plane ---------------------------------------------
    # Runs an agent reported against a procedure, by outcome, and what
    # evolve did with them. Together they answer "are procedures being
    # exercised, do they work, and is consolidation converging?".
    _procedure_runs = meter.create_counter(
        name="loom.procedure.runs",
        description="Procedure executions reported via procedure.record_run, by outcome",
        unit="1",
    )
    _procedure_evolve = meter.create_counter(
        name="loom.procedure.evolve",
        description="procedure.evolve calls by result (changed/stable/template)",
        unit="1",
    )


def _init_run_instruments(meter: Any) -> None:
    """The run coordination instruments."""
    global _run_progress_parts, _run_active_rows, _run_intent_overlaps, _run_links_resolved
    global _code_why_verdicts, _question_events
    # The parts of each run.progress call (its live state, its checks, its commits and pull
    # request), by whether they were applied: a rising share not applied means clients
    # report on runs that are closed, not theirs or without a repository, or past a run's
    # limit of checks.
    _run_progress_parts = meter.create_counter(
        name="loom.run.progress.parts",
        description="Parts of run.progress calls, by part and whether they were applied",
        unit="1",
    )
    # The runs run.active answers, by state and tier (`full`: a run of a namespace the
    # caller reads): what the boards and orchestrators polling the fleet see.
    _run_active_rows = meter.create_counter(
        name="loom.run.active.rows",
        description="Runs run.active answers, by state and tier",
        unit="1",
    )
    # The overlaps run.intent answers, by kind and by how much of the other run is shown.
    _run_intent_overlaps = meter.create_counter(
        name="loom.run.intent.overlaps",
        description="Overlaps run.intent answered, by kind and tier",
        unit="1",
    )
    # The pending commits the PR history worker resolved, by the rule that resolved them:
    # a share of `branch` and `sha` that falls means clients stopped naming their PRs, and
    # none at all while runs report commits means the resolver is failing.
    _run_links_resolved = meter.create_counter(
        name="loom.run.links.resolved",
        description="Pending run commits resolved to a pull request or a direct push, by source",
        unit="1",
    )
    # The code.why answers, by verdict and by whether a linked run was left out for the
    # caller (`hidden_linked`, never in the answer): a high share of `no_readable_run`
    # with hidden linked runs means runs are kept in namespaces their readers' teammates
    # cannot read.
    _code_why_verdicts = meter.create_counter(
        name="loom.code_why.verdict",
        description="code.why answers, by verdict and whether a linked run was left out",
        unit="1",
    )
    # Questions agents ask people, by event: asked, settled (by a precedent), answered (with
    # how the answer reached Loom), dismissed, expired_read (a read past the deadline of an
    # open question) and poll_inbox_miss (a poll read without its inbox, org-wide).
    _question_events = meter.create_counter(
        name="loom.question.events",
        description="Question events, by event and how an answer reached Loom",
        unit="1",
    )


def _init_build_cost_instruments(meter: Any) -> None:
    """The build-side cost instruments."""
    global _memory_build_tokens, _memory_extraction_yield, _extract_cost_per_row
    # --- Build-side cost --------------------------------
    # What it costs to BUILD memory, separately from what it costs to
    # read it. `loom.memory.build.tokens{stage,direction}` is the raw
    # spend; `loom.memory.extraction_yield` is prompt tokens per memory
    # actually written by one extraction call.
    _memory_build_tokens = meter.create_counter(
        name="loom.memory.build.tokens",
        description="LLM tokens spent building memory, by stage and direction (in/out)",
        unit="1",
    )
    _memory_extraction_yield, _extract_cost_per_row = _extraction_histograms(meter)


def _init_cost_instruments(meter: Any) -> None:
    """The spend, token, tracker and LLM instruments."""
    global _op_cost, _op_tokens, _tracker_sections, _tracker_section_ms, _tracker_not_provided
    global _llm_fallback
    global _llm_response_cache, _budget_backoff_served, _budget_unverified, _listing_tokens
    global _provider_retries
    # --- Cost / tokens ------------------------------------------------
    # Authoritative spend stays in loom.agent_events; these put it in the
    # same store as latency and retrieval quality so a spend spike and a
    # latency spike can be correlated without a cross-store join.
    _op_cost = meter.create_counter(
        name="loom.cost.usd",
        description="Upstream provider spend attributed to an operation",
        unit="USD",
    )
    _op_tokens = meter.create_counter(
        name="loom.tokens",
        description="Tokens consumed, by kind (embed/llm_input/llm_output)",
        unit="1",
    )
    _tracker_sections, _tracker_section_ms, _tracker_not_provided = _tracker_instruments(meter)
    # A primary LLM provider gave up after its retries and another model
    # answered (server/llm/fallback.py). Attributes: from/to model, reason.
    _llm_fallback = meter.create_counter(
        name="loom.llm.fallback",
        description="LLM calls answered by the fallback model after a provider outage",
        unit="1",
    )
    # A model or embedding provider call's retry decision (server/clients/_retry.py), by
    # `upstream` (the provider id) and `outcome`: `sent`, `budget_spent` (the call's time
    # budget leaves no room for the wait) or `share_exhausted` (past the retry share).
    _provider_retries = meter.create_counter(
        name="loom.provider.retries",
        description="Model and embedding provider retries, sent or refused, by outcome",
        unit="1",
    )
    # The exact-prompt response cache (server/llm/cache.py):
    # one increment per wrapped call, outcome hit | miss, by model.
    _llm_response_cache = meter.create_counter(
        name="loom.llm.response_cache",
        description="LLM calls checked against the exact-prompt response cache, by outcome",
        unit="1",
    )
    # The cost caps' per-process entries (server/observability/budget.py).
    _budget_backoff_served = meter.create_counter(
        name="loom.budget.backoff_served_total",
        description="Fail-open cost checks answered from a namespace's older spend read, "
        "since its last read failed",
        unit="1",
    )
    _budget_unverified = meter.create_counter(
        name="loom.budget.unverified_total",
        description="Fail-open cost checks that went ahead with no spend read",
        unit="1",
    )
    # A zero each, so the first increase after a start moves increase().
    _budget_backoff_served.add(0)
    _budget_unverified.add(0)
    # What a client reads before its first call: one point per `tools/list` answer. The
    # default boundaries stop at 10,000, below the larger listings.
    _listing_tokens = meter.create_histogram(
        name="loom.mcp.listing_tokens",
        description="Estimated tokens of one tools/list answer, by toolset, profile and plane",
        unit="{token}",
        explicit_bucket_boundaries_advisory=_LISTING_TOKEN_BOUNDS,
    )


def _init_embed_input_instruments(meter: Any) -> None:
    """The embedding input-limit instruments: every input past its embedder's limit is
    either cut with the truncation mark (by who sent it) or refused (by model), never cut
    silently."""
    global _embed_inputs_cut, _embed_inputs_refused
    _embed_inputs_cut = meter.create_counter(
        name="loom.embed.inputs_cut",
        description="Embedding inputs cut to the embedder's limit with a mark, by path",
        unit="1",
    )
    _embed_inputs_refused = meter.create_counter(
        name="loom.embed.inputs_refused",
        description="Embedding inputs refused past the embedder's limit, by model",
        unit="1",
    )


def _init_embed_reuse_instruments(meter: Any) -> None:
    """How often a knowledge write's embedding inputs keep a stored vector
    (`server/knowledge/app/vector_reuse.py`), and the provider calls that saved."""
    global _embed_reuse, _embed_calls_saved
    _embed_reuse = meter.create_counter(
        name="loom.embed.reuse",
        description="Embedding inputs of knowledge writes checked against stored vectors, "
        "by write path, model and outcome",
        unit="1",
    )
    _embed_calls_saved = meter.create_counter(
        name="loom.embed.calls_saved",
        description="Knowledge write embeddings answered wholly by stored vectors, so no "
        "provider call was sent",
        unit="1",
    )


def _init_knowledge_window_instruments(meter: Any) -> None:
    """How documents are cut: the windows of each stored document version, by the content
    class they were sized by."""
    global _knowledge_windows
    _knowledge_windows = meter.create_counter(
        name="loom.knowledge.windows",
        description="Document windows of each stored document version, by content class",
        unit="1",
    )


def _init_worker_instruments(meter: Any) -> None:
    """The background worker instruments."""
    global _worker_passes, _worker_pass_duration
    # --- Background workers -------------------------------------------
    # An in-process snapshot alone would make a worker that fails every
    # other pass look healthy whenever you happen to look, with no pass
    # duration anywhere. `worker` is bounded by the
    # registry (~25 names); `outcome` is success|failure.
    _worker_passes = meter.create_counter(
        name="loom.worker.passes",
        description="Background worker passes, by worker and outcome (success|failure)",
        unit="1",
    )
    _worker_pass_duration = meter.create_histogram(
        name="loom.worker.pass_duration_ms",
        description="Wall-clock duration of one background worker pass",
        unit="ms",
    )


def _init_auth_instruments(meter: Any) -> None:
    """The authentication instruments, and the refusals made before any route runs."""
    global _auth_refusals, _agents_provisioned, _process_refusals, _orgs_signed_up
    global _jit_orgs_created, _identity_index_skips
    # A refused bearer has no op ledger row (the request has no principal yet;
    # a /v1/me/* route writes only its own me.* row) and never reaches the SLI
    # rollup, so this counter is the trace of a 401 storm or of every caller
    # getting 503 while the revocation list is unloaded. `loom.surface` is `op`
    # where a verified twin of the request writes a counted row, so the server-fault
    # SLO adds the `unavailable` ones to both of its terms (docs/operations/monitoring.md).
    _auth_refusals = meter.create_counter(
        name="loom.auth.refusals",
        description=(
            "Requests refused for their bearer token (none, one that failed"
            " verification, or one that could not be checked yet), by reason, transport"
            " (http, mcp, or scim for the SCIM provider's token) and loom.surface (op|other)"
        ),
        unit="1",
    )
    # A gated cell, a drifted configuration, a model change or a stopping process
    # answers 503 before auth and the op route, so neither the ledger nor the counter
    # above sees it.
    _process_refusals = meter.create_counter(
        name="loom.process.refusals",
        description=(
            "Requests this process refused before any route ran, by loom.error_code,"
            " loom.transport (http, mcp, other) and loom.surface (op|other)"
        ),
        unit="1",
    )
    # A zero for every attribute set, so the first refusal after a start moves rate().
    for transport, reason, surface in product(
        AUTH_REFUSAL_TRANSPORTS, AUTH_REFUSAL_REASONS, SURFACES
    ):
        attrs = {"reason": reason, "loom.transport": transport, "loom.surface": surface}
        _auth_refusals.add(0, attributes=attrs)
    for transport, code, surface in product(TRANSPORTS, PROCESS_REFUSAL_CODES, SURFACES):
        attrs = {"loom.error_code": code, "loom.transport": transport, "loom.surface": surface}
        _process_refusals.add(0, attributes=attrs)
    # A leaked issuer key or a runaway control plane names new agents without
    # end: each one costs a namespace, and the trust stops at --max-agents. The
    # trust that surges is loom.auth.trusts_surging's to count, not a label here.
    _agents_provisioned = meter.create_counter(
        name="loom.auth.agents_provisioned",
        description=(
            "First exchanges of an agent of a workload trust, by outcome: made (its"
            " namespace was made) or at_cap (refused, the trust had made --max-agents)"
        ),
        unit="1",
    )
    # Deployment-wide and unlabelled: an alert on its hourly increase is the platform's
    # one view of a sign-up flood; refusing on it would let a few addresses stop everyone.
    _orgs_signed_up = meter.create_counter(
        name="loom.signup.orgs_created",
        description="Orgs a verified self-service sign-up created",
        unit="1",
    )
    # The same view of platform sign-ins under oidc_jit_org_mode=personal.
    _jit_orgs_created = meter.create_counter(
        name="loom.signin.jit_orgs_created",
        description="Personal orgs a first platform sign-in created",
        unit="1",
    )
    _identity_index_skips = meter.create_counter(
        name="loom.identity_index.posts_skipped",
        description=(
            "Posts to the router's email-to-org index that failed and were left to the"
            " daily reconcile"
        ),
        unit="1",
    )


def _init_egress_instruments(meter: Any) -> None:
    """The outbound host check's instrument."""
    global _egress_refused
    # Each outbound call to a host the outbound host allowlist does not list, reported or
    # refused. `host` is the host for the first 50 a process sees, then `other`: the
    # ledger rows Health reads keep the real host.
    _egress_refused = meter.create_counter(
        name="loom.egress.refused",
        description=(
            "Outbound calls to a host the outbound host allowlist does not list, by host"
            " (the first 50 a process sees, then other), mode (report: sent, enforce:"
            " refused) and component (web, workers, cli)"
        ),
        unit="1",
    )


# `upstream_budget.STATS` keys, by the `event` each counts as.
_BUDGET_STORE_EVENTS: Mapping[str, str] = {
    "conflicts": "conflict",
    "contended": "contended",
    "unavailable": "unavailable",
    "unwritten_reports": "unwritten_report",
}


def _init_upstream_budget_instruments(meter: Any) -> None:
    """The instruments of the upstream budgets document-source clients draw from
    (docs/architecture/upstream-budgets.md). `kind` is the upstream, a source kind;
    `method_class` and `principal_class` come from closed sets: never an org, a
    namespace, a credential or a subject. A draw under private work, such as a connected
    source's, is not counted (`public_only`)."""
    from opentelemetry.metrics import CallbackOptions, Observation

    from server.core import upstream_budget

    global _upstream_draws, _upstream_throttles, _upstream_headers_unparsed
    _upstream_draws = meter.create_counter(
        name="loom.upstream_budget.draws",
        description="Draws of upstream calls from their budget, by kind, method class, "
        "principal class and outcome: granted, waited (granted after a wait), refused or "
        "unavailable (the budget store did not answer)",
        unit="{draw}",
    )
    _upstream_throttles = meter.create_counter(
        name="loom.upstream_budget.throttles",
        description="Upstream answers that were a rate limit, by kind and method class",
        unit="{answer}",
    )
    _upstream_headers_unparsed = meter.create_counter(
        name="loom.upstream_budget.headers_unparsed",
        description="Rate-limit headers of upstream answers that could not be read, by kind",
        unit="{header}",
    )

    def store_events(_options: CallbackOptions) -> list[Observation]:
        return [
            Observation(upstream_budget.STATS[key], {"event": event})
            for key, event in _BUDGET_STORE_EVENTS.items()
        ]

    meter.create_observable_counter(
        name="loom.upstream_budget.store_events",
        callbacks=[store_events],
        description="Budget store events in a process, by event: conflict (a write lost to "
        "another), contended (a draw left undecided), unavailable (no answer) or "
        "unwritten_report (an observation not stored)",
        unit="{event}",
    )


def _init_live_instruments(meter: Any) -> None:
    """The live broker's instruments. `kind` is the engine (or a re-read leg's source
    kind), `state` the leg's or breaker's state, `reason` the leg's from a closed set:
    never a registration, a source name or an org. A leg or transition under private
    work, such as a connected source's search, is not counted (`public_only`)."""
    global _live_legs, _live_leg_duration, _live_breaker_transitions, _live_cache
    global _live_check_failures, _live_registrations_unsafe, _live_owner_notices
    global _live_verifies, _live_cancels, _live_handle_refusals
    _live_legs = meter.create_counter(
        name="loom.live.legs",
        description="Live legs the broker ran, by kind, final state and reason",
        unit="1",
    )
    _live_leg_duration = meter.create_histogram(
        name="loom.live.leg_duration",
        description="Seconds from a live run's start to each leg's end, by kind and state",
        unit="s",
        explicit_bucket_boundaries_advisory=_LIVE_LEG_BOUNDS,
    )
    # A registration that keeps failing opens its breaker again after each cooldown, so a
    # rising count of `open` names an upstream that stays down.
    _live_breaker_transitions = meter.create_counter(
        name="loom.live.breaker_transitions",
        description="Live breaker transitions in a process, by kind and the state entered",
        unit="1",
    )
    # A low share of hits beside misses says the operations' cache times, or the
    # registrations' permission lag, are shorter than the reads' repeat interval; a high
    # share of `left` beside `shared` says upstream calls outlast the legs that join them.
    _live_cache = meter.create_counter(
        name="loom.live.cache",
        description=(
            "Live legs looked up in a process's result cache, by outcome: hit, miss, shared"
            " (served by an identical leg in flight), left (stopped waiting for it) or stored"
        ),
        unit="1",
    )
    # `reason` is a checklist item's code, or `timeout` for a run cut at its bound.
    _live_check_failures = meter.create_counter(
        name="loom.live.check_failures",
        description="Failing items of live source checklist runs, by item, and runs cut at "
        "their bound (timeout)",
        unit="1",
    )
    # Set by the check worker's pass, on the process that holds the workers lease; 0 on
    # one that lost it.
    _live_registrations_unsafe = meter.create_gauge(
        name="loom.live.registrations_unsafe",
        description="Live sources that do not serve: refused by their last checklist run, or "
        "ready with no passing run within live_registration_check_max_age_s",
        unit="{registration}",
    )
    _live_owner_notices = meter.create_counter(
        name="loom.live.owner_notices",
        description="Notices to a live source's owners, by kind: a source its checklist refused",
        unit="1",
    )
    # Every `fresh.verify` outside private work. A rising share of `unavailable` or
    # `rate_limited` beside the item states says more fresh reads end with no current
    # state read: the upstream fails, or its budget holds the calls.
    _live_verifies = meter.create_counter(
        name="loom.live.verifies",
        description=(
            "Fresh reads of one cited item, by its source kind and outcome: the item's state"
            " upstream, or why none was read"
        ),
        unit="1",
    )
    # A rising share of `confirmed="false"` says statements stopped at their deadline
    # are not proven stopped on the source: the kill found nothing (the statement had
    # ended), or the source refused it.
    _live_cancels = meter.create_counter(
        name="loom.live.cancel_total",
        description=(
            "Live statements Loom killed at their deadline, by whether the source confirmed"
            " the kill"
        ),
        unit="1",
    )
    # A rising count of `org_bytes` says an org pages large results more than
    # live_handle_max_bytes_per_org holds; `fleet` counts only during a rolling upgrade.
    _live_handle_refusals = meter.create_counter(
        name="loom.live.handle_refusals",
        description=(
            "Live results cut to a reply budget whose rest was not stored, by reason: the org"
            " holds live_handle_max_bytes_per_org (org_bytes), or not every server runs this"
            " version yet (fleet)"
        ),
        unit="1",
    )


def _init_assistant_instruments(meter: Any) -> None:
    """The native assistant's instruments."""
    global _assistant_refusals
    # Every error the assistant answers, on assistant.ask and on its chat route, before
    # its answer or inside its stream: a rise of one reason names what to fix (a bound,
    # a provider, a grant) without reading the ledger.
    _assistant_refusals = meter.create_counter(
        name="loom.assistant.refusals",
        description=(
            "Errors the native assistant answered, by reason (the error's detail.reason;"
            " none for no reason, other for one the assistant's table does not name)"
        ),
        unit="1",
    )


# `authorized_party`: a token that misses one of its end-user issuer's required claims.
AUTH_REFUSAL_REASONS = (
    "missing",
    "malformed",
    "expired",
    "revoked",
    "invalid",
    "unavailable",
    "authorized_party",
)
AUTH_REFUSAL_TRANSPORTS = ("http", "mcp", "scim")
# The transports of a request metric; anything else is counted as the last.
TRANSPORTS = ("http", "mcp", "other")
# `op`: a request whose verified twin writes a ledger row the request metrics count.
SURFACES = ("op", "other")
# The 503s ModelMaintenanceMiddleware and RetirementMiddleware answer with.
PROCESS_REFUSAL_CODES = (
    "AUTH_UNAVAILABLE",
    "CONFIG_DRIFT",
    "MODEL_CHANGE_IN_PROGRESS",
    "GATEWAY_REQUIRED",
    "PROCESS_STOPPING",
)


def auth_refusal_reason(error: BaseException | None) -> str:
    """The bounded reason for a refused bearer: `missing` when there was
    none, else the `reason` its TokenError was raised with."""
    if error is None:
        return "missing"
    reason = getattr(error, "reason", "invalid")
    return reason if reason in AUTH_REFUSAL_REASONS else "invalid"


@public_only
def record_auth_refusal(
    error: BaseException | None, *, transport: str, surface: str = "other", n: int = 1
) -> None:
    """`n` ticks of `loom.auth.refusals`. Never raises."""
    if _auth_refusals is None:
        return
    try:
        _auth_refusals.add(
            n,
            attributes={
                "reason": auth_refusal_reason(error),
                "loom.transport": transport,
                "loom.surface": surface if surface in SURFACES else "other",
            },
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_assistant_refusal(reason: str) -> None:
    """One tick of `loom.assistant.refusals`; `reason` is already a bounded label.
    Never raises."""
    if _assistant_refusals is None:
        return
    try:
        _assistant_refusals.add(1, attributes={"reason": reason})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_process_refusal(code: str, *, transport: str, surface: str) -> None:
    """One tick of `loom.process.refusals`. Never raises."""
    if _process_refusals is None:
        return
    try:
        _process_refusals.add(
            1,
            attributes={
                "loom.error_code": code,
                "loom.transport": transport if transport in TRANSPORTS else "other",
                "loom.surface": surface if surface in SURFACES else "other",
            },
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_egress_refused(host: str, *, mode: str, component: str) -> None:
    """One tick of `loom.egress.refused`; `host` is already bounded. Never raises."""
    if _egress_refused is None:
        return
    try:
        _egress_refused.add(1, attributes={"host": host, "mode": mode, "component": component})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_agent_provisioned(*, outcome: str) -> None:
    """One tick of `loom.auth.agents_provisioned`; `outcome` is made or at_cap.
    Never raises."""
    if _agents_provisioned is None:
        return
    try:
        _agents_provisioned.add(1, attributes={"outcome": outcome})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_jit_org_created() -> None:
    """One tick of `loom.signin.jit_orgs_created`. Never raises."""
    if _jit_orgs_created is None:
        return
    try:
        _jit_orgs_created.add(1)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_identity_index_skip() -> None:
    """One tick of `loom.identity_index.posts_skipped`. Never raises."""
    if _identity_index_skips is None:
        return
    try:
        _identity_index_skips.add(1)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_org_signup() -> None:
    """One tick of `loom.signup.orgs_created`. Never raises."""
    if _orgs_signed_up is None:
        return
    try:
        _orgs_signed_up.add(1)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_search_quality(
    op_name: str,
    *,
    namespace: str,
    result: Any,
    transport: str = "http",
    query: str = "",
    org: str = "",
) -> None:
    """Emit retrieval-quality metrics from a search response.

    Duck-typed on the response rather than keyed to an op name, so
    `memory.search`, `memory.search_trace` and any future search-shaped op are
    all covered without a branch per op. Never raises: a telemetry bug must
    not fail a served request.

    Deliberately NOT gated on the domain instruments existing. Those are created
    only under `exporter_mode == "ch"`, but span export is configured
    independently — returning early when they are None would leave OTLP
    deployments with no `loom.search.*` span attributes at all, and the
    documented "show me the searches that abstained" query would return zero
    rows. Span attribution runs first; the metric
    recording below is what checks for instruments.
    """
    try:
        get = result.get if isinstance(result, dict) else lambda k, d=None: getattr(result, k, d)
        hits = get("results", None)
        if op_name not in _SEARCH_OPS or not isinstance(hits, list):
            return  # not a search op, or not a list of hits

        attrs = {
            "loom.operation": op_name,
            "loom.transport": transport if transport in ("http", "mcp") else "other",
        }

        # ---- Phase 1: parse. No emission, so a shape surprise cannot cost us
        # the span attribution below.
        conf = get("retrieval_confidence", None)
        conf_f = float(conf) if isinstance(conf, (int, float)) else None

        # Best distance among hits whose `distance` is ACTUALLY a cosine.
        # `distance` is overloaded: record-plane rows store
        # max(0, 1 - lexical_rank_score) — token overlap — and injected
        # computed/derived evidence rows hardcode distance=0.0, i.e. a perfect
        # 1.0. A plain min over every hit would report near-perfect quality for
        # searches that abstained, and every aggregational query would record
        # exactly 1.0, pinning the decile buckets in the top bin so the panel
        # that exists to catch degradation would read healthy.
        best_distance = None
        per_plane: dict[str, int] = {}
        for h in hits:
            get_h = h.get if isinstance(h, dict) else lambda k, d=None, _h=h: getattr(_h, k, d)
            src = str(get_h("source", "") or "") or "unknown"
            per_plane[src[:32]] = per_plane.get(src[:32], 0) + 1
            if src not in _COSINE_PLANES:
                continue
            d = get_h("distance")
            if isinstance(d, (int, float)) and (best_distance is None or d < best_distance):
                best_distance = float(d)
        top_sim = (1.0 - best_distance) if best_distance is not None else None
        if top_sim is None:
            # code.search: its units carry a fused RRF `score`, not a cosine
            # distance, so the per-hit walk above finds nothing. The handler
            # exposes the top vector-leg cosine at response level instead;
            # without this fallback the retrieval-quality panel and its
            # alert would be blind to the whole code plane.
            rt = get("top_similarity")
            if isinstance(rt, (int, float)) and not isinstance(rt, bool) and rt > 0:
                top_sim = float(rt)

        abstained = bool(get("abstain", False))
        reason = str(get("abstain_reason", "") or "unspecified")[:48]
        code = ""
        if abstained:
            # The metric label MUST be the bounded code, never the prose reason:
            # `abstain_reason` interpolates the similarity and threshold values,
            # so every distinct float would mint a new series — truncating the
            # string bounds its length, not its cardinality. Classify by prefix
            # for a response without `abstain_code`.
            code = str(get("abstain_code", "") or "")
            if code not in (
                "no_match",
                "below_threshold",
                "low_calibrated_confidence",
                "entity_absent",
                "not_covered",
                "page_expired",
            ):
                if reason.startswith("no memories matched"):
                    code = "no_match"
                elif reason.startswith("top hit similarity"):
                    code = "below_threshold"
                elif reason.startswith("calibrated retrieval confidence"):
                    code = "low_calibrated_confidence"
                else:
                    code = "unspecified"

        # Assists are recorded into SearchContext.actual_work and reach the
        # response inside `retrieval_work`.
        work = get("retrieval_work", None)
        if not isinstance(work, dict):
            work = {}

        def _flag(*keys: str) -> bool:
            """True if any key is a truthy bool or a non-zero call counter."""
            for k in keys:
                v = work.get(k)
                if isinstance(v, bool) and v:
                    return True
                if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                    return True
            return False

        assists = {
            "hyde": _flag("hyde_initial_used", "llm_hyde_calls"),
            "rerank": _flag("inline_rerank_used", "external_rerank_used"),
            "iterative_judge": _flag("llm_iterative_judge_calls"),
            # code.ask / code.search expand=true: LLM identifier proposal
            "query_expand": _flag("llm_query_expand_calls"),
        }
        used = [kind for kind, on in assists.items() if on]

        # ---- Phase 2: span attribution, FIRST, as the docstring promises.
        # Deliberately not gated on the domain instruments: those exist only
        # under exporter_mode == "ch", while span export is configured
        # independently, and the span is the only per-request record the
        # documented drill-downs can use.
        from server.observability import otel as _otel

        _otel.set_search_attributes(
            hits=len(hits),
            confidence=conf_f,
            top_similarity=top_sim,
            abstain=abstained,
            abstain_reason=reason if abstained else "",
            assists=used,
        )

        # Langfuse scores, from the same parsed values. Fire-and-forget: enqueued
        # onto a bounded queue and posted by a background task, so a slow or down
        # Langfuse cannot add latency to a search. Placed with span attribution
        # rather than with the metrics below because, like the span, it is
        # per-request and does not depend on the domain instruments existing.
        try:
            from server.observability import langfuse_scores as _scores

            _scores.record_search_scores(
                confidence=conf_f,
                top_similarity=top_sim,
                abstained=abstained,
                abstain_code=code,
                namespace=_short_label(namespace),
            )
        except Exception:  # noqa: BLE001 — scores are additive; never fail a search
            pass

        # Independent judging of a sampled fraction. Here, not at the transports,
        # because this function is already the single funnel both of them call and
        # it has the parsed hits in hand — a second call site would drift.
        #
        # Off unless `retrieval_judge_sample_rate` > 0. Queued, never awaited: it
        # is an LLM call and this runs inside the request.
        try:
            if query:
                from server.observability import langfuse_scores as _sc
                from server.observability import retrieval_judge as _judge

                tid = _sc._current_trace_id()
                if tid:
                    _judge.submit(
                        trace_id=tid,
                        query=query,
                        hits=hits,
                        org=org,
                        # The whole name, uncut: the judge's call is consented, judged
                        # and metered by it.
                        namespace=namespace or "-",
                    )
        except Exception:  # noqa: BLE001 — judging is additive
            pass

        # ---- Phase 3: metrics. Each instrument is guarded individually.
        if _search_results is not None:
            _search_results.record(len(hits), attributes=attrs)
        if conf_f is not None and _search_confidence is not None:
            _search_confidence.record(conf_f, attributes=attrs)
        if top_sim is not None and _search_top_similarity is not None:
            _search_top_similarity.record(top_sim, attributes=attrs)
        if abstained and _search_abstain is not None:
            _search_abstain.add(1, attributes={**attrs, "reason": code})
        if _search_plane_hits is not None:
            for plane, n in per_plane.items():
                _search_plane_hits.add(n, attributes={**attrs, "plane": plane})
        if _search_assist is not None:
            for kind in used:
                _search_assist.add(1, attributes={**attrs, "kind": kind})

    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_judged_relevance(*, relevance: float, verdict: str, scheme: str = "") -> None:
    """Record the independent judge's verdict for one sampled search.

    Called from the judge's background worker, not the request path. The verdict
    label is bounded to the judge's four categories — it is derived from model
    output, so an unbounded label here would let an LLM mint metric series.

    `scheme` names how `relevance` was DERIVED, so points from different
    scoring schemes are never averaged together; a point with no `scheme`
    attribute (`Attributes['scheme'] = ''`) has none.

    A bounded constant defined in code, not model output — so it does not
    reopen the cardinality hole the verdict label is careful about.
    """
    try:
        attrs: dict[str, str] = {}
        if scheme:
            attrs["scheme"] = scheme[:40]
        if _search_judged_relevance is not None:
            _search_judged_relevance.record(max(0.0, min(1.0, float(relevance))), attributes=attrs)
        if _search_judge_verdict is not None:
            bounded = (
                verdict
                if verdict in ("answers", "partial", "off_topic", "empty")
                else "unspecified"
            )
            _search_judge_verdict.add(1, attributes={**attrs, "verdict": bounded})
    except Exception:  # noqa: BLE001 — telemetry must never break the judge
        pass


@public_only
def record_cost(
    op_name: str,
    *,
    cost_usd: float,
    embed_tokens: int,
    llm_input_tokens: int,
    llm_output_tokens: int,
) -> None:
    """Emit spend and token counters for one operation.

    Cost already lands in `loom.agent_events.upstream_cost_usd`, which cost.summary
    reads. It is not the billing record: its queue drops rows when full or when a flush
    fails, and billing reads `loom.usage_meter` (`usage_meter`). This exists so cost sits
    in the SAME store as latency and retrieval quality: answering "the p99 doubled and
    spend tripled — same cause?" should not require joining a CH table against a
    metrics backend. Counters here are for trend and alerting, not invoicing.

    Called from `observability/ledger.emit_agent_event`, which both the HTTP and MCP
    transports funnel through, so one hook covers every op on both interfaces.
    """
    if _op_cost is None:
        return
    try:
        attrs = {"loom.operation": op_name}
        # Skip zero-cost ops entirely: most operations touch no upstream, and
        # emitting a 0 for each would triple the series count for no signal.
        if cost_usd > 0:
            _op_cost.add(float(cost_usd), attributes=attrs)
        if embed_tokens:
            _op_tokens.add(int(embed_tokens), attributes={**attrs, "kind": "embed"})
        if llm_input_tokens:
            _op_tokens.add(int(llm_input_tokens), attributes={**attrs, "kind": "llm_input"})
        if llm_output_tokens:
            _op_tokens.add(int(llm_output_tokens), attributes={**attrs, "kind": "llm_output"})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def _tracker_instruments(meter: Any) -> tuple[Any, Any, Any]:
    """One tracker-source read per planned section of tracker.answer: served | empty |
    tracker_unavailable | restricted_required | not_provided, by template — the rate of
    `tracker_unavailable` per template is what says a budget is wrong; `empty` per template
    says a statement is wrong — the read's wall time by template (a section that
    read nothing has none), and each section or part a source could not provide, by
    template and part, which says what a source's data lacks."""
    sections = meter.create_counter(
        name="loom.tracker.sections",
        description="tracker.answer sections by template and status",
        unit="1",
    )
    section_ms = meter.create_histogram(
        name="loom.tracker.section_ms",
        description="Wall time of one tracker.answer section's read, by template",
        unit="ms",
    )
    not_provided = meter.create_counter(
        name="loom.tracker.template_not_provided",
        description="tracker.answer sections and parts a source could not provide, "
        "by template and part",
        unit="1",
    )
    return sections, section_ms, not_provided


@public_only
def record_tracker_section(*, template: str, status: str, ms: float, restricted: bool) -> None:
    """One tracker.answer section: its template, its status and the time its read
    took. Labels are bounded: templates come from the
    catalogue, statuses from a fixed set; no namespace, no question text."""
    if _tracker_sections is None:
        return
    try:
        attrs = {
            "loom.tracker.template": template,
            "loom.tracker.status": status,
            "loom.tracker.restricted": "1" if restricted else "0",
        }
        _tracker_sections.add(1, attributes=attrs)
        unread = ("restricted_required", "not_provided", "planned")
        if _tracker_section_ms is not None and status not in unread:
            _tracker_section_ms.record(float(ms), attributes={"loom.tracker.template": template})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_tracker_not_provided(*, template: str, part: str) -> None:
    """One tracker.answer section (`part` "") or part of one that the source could not
    provide. Labels are bounded: the template and its parts come from the catalogue;
    no namespace, no source name."""
    if _tracker_not_provided is None:
        return
    try:
        _tracker_not_provided.add(
            1, attributes={"loom.tracker.template": template, "loom.tracker.part": part}
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def _init_tracker_check_instruments(meter: Any) -> None:
    """The tracker source check's instruments."""
    global _tracker_edges_dropped
    # Edges of a check's sample whose end matches no item row, by the reason of the first
    # unmatched end: issue, change, restricted or unknown_type. Only the admin check
    # counts them; a read drops such an edge uncounted.
    _tracker_edges_dropped = meter.create_counter(
        name="loom.tracker.edges_dropped",
        description="Dangling edges a tracker source check found in its sample, by reason",
        unit="1",
    )


@public_only
def record_tracker_edges_dropped(*, reason: str, n: int) -> None:
    """`n` dangling edges of one check's sample under `reason`. The label is bounded: four
    reasons, no namespace, no source name."""
    if _tracker_edges_dropped is None or n <= 0:
        return
    try:
        _tracker_edges_dropped.add(int(n), attributes={"loom.tracker.reason": reason})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_coverage(op: str, cov: Coverage) -> None:
    """One `loom.search.coverage_incomplete` count per distinct reason of an answer of
    `op` whose coverage is not complete: `leg_<state>` for a selected leg not searched,
    `source_<state>` for a source not current, `connect_to_read` and `source_withheld`
    for a source that served the caller nothing, `withheld_<reason>` for copies left
    out. Labels are bounded: the op is one of the search ops, the reasons come from the
    coverage vocabularies. Never raises."""
    if _search_coverage_incomplete is None or cov.complete:
        return
    try:
        for reason in coverage_reasons(cov):
            _search_coverage_incomplete.add(1, attributes={"loom.operation": op, "reason": reason})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_reply_cut(op_class: str, reason: str) -> None:
    """One `loom.reply.cut` count for a reply cut to its budget: `op_class` is the shape
    the op declares (`items`, `rows`, `ranges`, `self`) or `default`, `reason`
    `reply_budget` or `transport_ceiling`. Never raises."""
    if _reply_cut is None:
        return
    try:
        _reply_cut.add(1, attributes={"op_class": op_class, "reason": reason})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def coverage_reasons(cov: Coverage) -> list[str]:
    """Why `cov` is not complete, each reason once, in the block's order."""
    reasons = [
        *(f"leg_{leg.state}" for leg in selected_legs(cov.legs) if leg.state != "searched"),
        *(f"source_{source.state}" for source in cov.sources if source.state != "current"),
        *(reason for reason in get_args(NoteReason) if getattr(cov, reason)),
        *(f"withheld_{reason}" for reason, n in cov.withheld.items() if n > 0),
    ]
    return list(dict.fromkeys(reasons))


UNLISTED_MODEL = "unlisted"


def model_label(model: str) -> str:
    """A model name as a metric label: a model the pricing table lists or the
    deployment's own LLM / fallback / embedding model keeps its name, anything else is
    `unlisted`. A model name can arrive from a request (`memory.ask`'s
    `mid_model`) or a namespace's rerank endpoint, and as a raw label every
    distinct string would mint series."""
    from server.observability.cost_accumulator import PRICE_PER_1K_TOKENS

    name = str(model or "")
    if name in PRICE_PER_1K_TOKENS or name in (
        _settings.llm_model,
        _settings.llm_fallback_model.strip(),
        _settings.embedding_model,
    ):
        return name
    return UNLISTED_MODEL


@public_only
def record_llm_fallback(*, from_model: str, to_model: str, reason: str) -> None:
    """One LLM call answered by the fallback model. Bounded labels: models
    through `model_label`, `reason` from server/llm/fallback.py (an HTTP status
    and the provider's error code, a timeout, a transport error)."""
    if _llm_fallback is None:
        return
    try:
        _llm_fallback.add(
            1,
            attributes={
                "loom.llm.from_model": model_label(from_model),
                "loom.llm.to_model": model_label(to_model),
                "loom.llm.fallback_reason": reason,
            },
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_provider_retry(upstream: str, outcome: str) -> None:
    """One retry decision of a provider call. Bounded labels: `upstream` is a provider id
    (`anthropic`, `openai`, `compatible`, ...), `outcome` one of `sent`, `budget_spent`,
    `share_exhausted`."""
    if _provider_retries is None:
        return
    try:
        _provider_retries.add(1, attributes={"upstream": upstream, "outcome": outcome})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def _extraction_histograms(meter: Any) -> tuple[Any, Any]:
    """The two build-side histograms: `loom.memory.extraction_yield` (prompt
    tokens per memory written) and the marginal cost of construction —
    provider dollars per row one set_from_messages wrote, by the namespace's
    kind (traffic class), so a change that doubles rows or halves calls moves
    a number an operator watches."""
    extraction_yield = meter.create_histogram(
        name="loom.memory.extraction_yield",
        description="Prompt tokens per memory written by one extraction call",
        unit="1",
    )
    cost_per_row = meter.create_histogram(
        name="loom.extract.cost_per_row_usd",
        description="Upstream USD per memory row written by one extraction, by namespace kind",
        unit="USD",
    )
    return extraction_yield, cost_per_row


@public_only
def record_extract_cost_per_row(*, namespace_kind: str, cost_usd: float, rows: int) -> None:
    """One extraction's provider dollars per row written. A
    call that wrote nothing records its whole cost against one row, as the
    yield histogram does, so a namespace whose extraction writes nothing
    reads as the most expensive, not as free. Bounded label: the class."""
    if _extract_cost_per_row is None:
        return
    try:
        _extract_cost_per_row.record(
            float(cost_usd) / float(max(1, int(rows))),
            attributes={"loom.namespace_kind": str(namespace_kind or "unclassified")[:32]},
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_llm_response_cache(*, model: str, outcome: str) -> None:
    """One LLM call checked against the exact-prompt response cache. Bounded
    labels: the model through `model_label`, `outcome` is hit | miss."""
    if _llm_response_cache is None:
        return
    try:
        _llm_response_cache.add(
            1, attributes={"loom.llm.model": model_label(model), "loom.llm.cache_outcome": outcome}
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_listing_tokens(
    *, toolset: str, profile: str, plane: str, tools: list[dict[str, Any]]
) -> None:
    """One point per `tools/list`: the estimated tokens of `tools`, walked only when the
    point is kept. `toolset` is the resolved listing, a roster or the sorted parts of a
    union of curated rosters joined by `+`; `profile` is the resolved schema profile;
    `plane` is the one plane the listing holds, `code` or `memory`, or '' for every tool
    of its toolset. All three are closed sets."""
    if _listing_tokens is None:
        return
    try:
        _listing_tokens.record(
            estimate_value(tools, item_kind="tool_definition"),
            attributes={"toolset": toolset, "profile": profile, "plane": plane},
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_worker_pass(name: str, *, success: bool, duration_ms: float) -> None:
    """One tick of `loom.worker.passes` + `loom.worker.pass_duration_ms`.

    Called from `server.workers.status.record_pass`. No-op until the meter
    exists (OTel off, CLI process without metrics). Never raises.
    """
    try:
        attrs = {"worker": _short_label(name)}
        if _worker_passes is not None:
            _worker_passes.add(
                1, attributes={**attrs, "outcome": "success" if success else "failure"}
            )
        if _worker_pass_duration is not None:
            _worker_pass_duration.record(float(duration_ms), attributes=attrs)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_live_leg(*, kind: str, state: str, reason: str, seconds: float) -> None:
    """One live leg's end: `loom.live.legs` and `loom.live.leg_duration`. `reason` is
    already bounded. Never raises."""
    try:
        if _live_legs is not None:
            _live_legs.add(1, attributes={"kind": kind, "state": state, "reason": reason})
        if _live_leg_duration is not None:
            _live_leg_duration.record(seconds, attributes={"kind": kind, "state": state})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_live_breaker_transition(*, kind: str, state: str) -> None:
    """One tick of `loom.live.breaker_transitions`. Never raises."""
    if _live_breaker_transitions is None:
        return
    try:
        _live_breaker_transitions.add(1, attributes={"kind": kind, "state": state})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_live_check_failure(*, reason: str) -> None:
    """One tick of `loom.live.check_failures`. Never raises."""
    if _live_check_failures is None:
        return
    try:
        _live_check_failures.add(1, attributes={"reason": reason})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_upstream_draw(
    *, kind: str, method_class: str, principal_class: str, outcome: str
) -> None:
    """One tick of `loom.upstream_budget.draws`. Never raises."""
    if _upstream_draws is None:
        return
    try:
        _upstream_draws.add(
            1,
            attributes={
                "kind": kind,
                "method_class": method_class,
                "principal_class": principal_class,
                "outcome": outcome,
            },
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_upstream_answer(*, kind: str, method_class: str, throttled: bool, unparsed: int) -> None:
    """What one upstream answer counts: a tick of `loom.upstream_budget.throttles` when it
    was a rate limit, and its unreadable rate-limit headers in
    `loom.upstream_budget.headers_unparsed`. Never raises."""
    try:
        if throttled and _upstream_throttles is not None:
            _upstream_throttles.add(1, attributes={"kind": kind, "method_class": method_class})
        if unparsed and _upstream_headers_unparsed is not None:
            _upstream_headers_unparsed.add(unparsed, attributes={"kind": kind})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def set_live_registrations_unsafe(count: int) -> None:
    """`loom.live.registrations_unsafe`, as the check worker's pass counted it. Never
    raises."""
    if _live_registrations_unsafe is None:
        return
    try:
        _live_registrations_unsafe.set(int(count))
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def clear_live_registrations_unsafe() -> None:
    """`loom.live.registrations_unsafe` at 0: this process runs no more check passes, and
    a gauge keeps exporting its last value. Never raises."""
    set_live_registrations_unsafe(0)


def record_live_owner_notice(*, kind: str) -> None:
    """One tick of `loom.live.owner_notices`. Never raises."""
    if _live_owner_notices is None:
        return
    try:
        _live_owner_notices.add(1, attributes={"kind": kind})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_live_cache(*, outcome: str) -> None:
    """One tick of `loom.live.cache`: `hit`, `miss`, `shared`, `left` or `stored`. Never
    raises."""
    if _live_cache is None:
        return
    try:
        _live_cache.add(1, attributes={"outcome": outcome})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_live_verify(*, kind: str, outcome: str) -> None:
    """One tick of `loom.live.verifies`: `kind` is a registered reader's source kind, or
    `other` for a kind with none, `outcome` an item state or a `FreshUnavailableReason`.
    Never raises."""
    if _live_verifies is None:
        return
    try:
        _live_verifies.add(1, attributes={"kind": kind, "outcome": outcome})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_live_handle_refusal(*, reason: str) -> None:
    """One tick of `loom.live.handle_refusals`: `org_bytes` or `fleet`. Never raises."""
    if _live_handle_refusals is None:
        return
    try:
        _live_handle_refusals.add(1, attributes={"reason": reason})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_live_cancel(*, confirmed: bool) -> None:
    """One tick of `loom.live.cancel_total`: a live statement killed at its deadline,
    `confirmed` when its source proved it stopped. Never raises."""
    if _live_cancels is None:
        return
    try:
        _live_cancels.add(1, attributes={"confirmed": "true" if confirmed else "false"})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_memory_drop(*, stage: str, reason: str, n: int = 1) -> None:
    """Count `n` dropped items at `stage` for `reason` (both bounded enums)."""
    if _memory_drops is None:
        return
    try:
        _memory_drops.add(
            int(n),
            attributes={"stage": str(stage)[:32], "reason": str(reason)[:32]},
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_links_refused(refused: Mapping[str, int]) -> None:
    """Count refused links by reason, a bounded enum. Never raises."""
    if _links_refused is None:
        return
    try:
        for reason, n in refused.items():
            _links_refused.add(int(n), attributes={"reason": str(reason)[:32]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_vocabulary_read(read: str, result: str) -> None:
    """Count one team vocabulary read: `read` "presence" or "build", `result` "hit",
    "miss", "failed" or "stale". Never raises."""
    if _vocabulary_reads is None:
        return
    try:
        _vocabulary_reads.add(1, attributes={"read": read[:32], "result": result[:32]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_links_written(written: Mapping[tuple[str, str], int]) -> None:
    """Count stored link rows by (relation, authority), both bounded. Never raises."""
    if _links_written is None:
        return
    try:
        for (relation, authority), n in written.items():
            attrs = {"relation": str(relation)[:64], "authority": str(authority)[:8]}
            _links_written.add(int(n), attributes=attrs)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_links_deferred(n: int) -> None:
    """Count `n` documents of a write, or copies of a sync's catch-up, whose links were
    deferred. Never raises."""
    if _links_deferred is None:
        return
    try:
        _links_deferred.add(int(n))
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_instruction_plan(*, outcome: str) -> None:
    """Count one memory.instructions_plan answer: "added" (a rule added), "changed" (lines
    only rewritten, removed or marked), "counted" (count_only), or the reason nothing was
    added ("no_namespace", …, "all_stated"). A bounded enum of ten values."""
    if _instruction_plans is None:
        return
    try:
        _instruction_plans.add(1, attributes={"outcome": str(outcome)[:32]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_link_suggestions(event: str, *, type: str, relation: str = "", n: int = 1) -> None:
    """Count `n` suggestions of `type` (`kind` or `link`) and `relation` ("" for a kind)
    by what became of them: "made" (stored pending by the pass), "accepted", "rejected",
    "expired" (asked after their expiry) or "dropped" (their row was rejected in review,
    changed or redacted)."""
    counter = _suggestion_events.get(event)
    if counter is None:
        return
    try:
        counter.add(n, attributes={"type": type, "relation": relation})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_document_anchoring(*, outcome: str, ms: float, rows_written: int) -> None:
    """One published document's anchoring: "parsed" (its text parsed and recorded),
    "restamped" (its record already described the text: nothing inserted), "deleted"
    (its rows tombstoned) or "deferred" (it failed and the document was stored anyway);
    `ms` the wall time of the wave it was anchored in, `rows_written` its rows."""
    if _anchoring is None:
        return
    attrs = {"outcome": str(outcome)[:16]}
    try:
        _anchoring.add(1, attributes=attrs)
        _anchoring_ms.record(float(ms), attributes=attrs)
        _anchoring_rows.add(int(rows_written), attributes=attrs)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_anchor_marks(raised: int, *, cleared: Mapping[str, int]) -> None:
    """Count the mark parts one write wave opened and closed (`how`: a close reason, a
    closed set)."""
    if _anchor_marks_raised is None or _anchor_marks_cleared is None:
        return
    try:
        if raised:
            _anchor_marks_raised.add(raised)
        for how, n in cleared.items():
            _anchor_marks_cleared.add(n, attributes={"how": str(how)[:24]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_secrets(action: str, n: int = 1) -> None:
    """Count `n` values the document screen took `action` on, or a namespace admin
    released or purged (`released`, `purged`); nothing for 0."""
    if _secrets is None or n <= 0:
        return
    try:
        _secrets.add(n, attributes={"action": str(action)[:24]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_hidden_marked(reasons: Mapping[tuple[str, bool], int]) -> None:
    """Count the hidden passages one write stored as its caller marked them, by (reason,
    excluded)."""
    if _hidden_marked is None:
        return
    try:
        for (reason, excluded), n in reasons.items():
            attrs = {"reason": str(reason)[:32], "excluded": "true" if excluded else "false"}
            _hidden_marked.add(n, attributes=attrs)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_governance_removals(
    *, kind: str, cause: str, removed: int, deferred: int, reason: str = ""
) -> None:
    """Add one privacy_remove answer of source governance, or its chat threads rewritten
    without their messages past retention. `kind`: the source kind (recording, gdrive,
    notion, linear, slack); `cause`: retention, rule, store_deleted, source_removed, or
    retention_shortened for the rewrites; `reason`: why a person asked the removal, a
    `document` rule's or a source's removal for good (privacy, legal, quality or other),
    '' otherwise. No org, namespace, source name or address. Never raises."""
    try:
        attributes = {"kind": kind, "cause": cause, "reason": reason}
        if _governance_removed is not None and removed > 0:
            _governance_removed.add(removed, attributes=attributes)
        if _governance_deferred is not None and deferred > 0:
            _governance_deferred.add(deferred, attributes=attributes)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_access_withheld(reason: str, n: int) -> None:
    """Add `n` uploads to a mirrored source an access list kept from its readers.
    `reason`: absent, too_many_entries or checked_at for one not stored; acl_stale for
    one sent with a list already past the source's bound. No org, namespace, source or
    address. Never raises."""
    try:
        if _access_withheld is not None and n > 0:
            _access_withheld.add(n, attributes={"reason": reason[:32]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_access_stale_sources(n: int) -> None:
    """Add `n` mirrored sources a pass of the copy age scan found with a copy whose list is
    past the source's bound. No org, namespace, source or address. Never raises."""
    try:
        if _access_stale_sources is not None and n > 0:
            _access_stale_sources.add(n)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_catalog_lint(rule: str, action: str) -> None:
    """Add one finding of the source card lint on a card write. `rule`: the lint rule;
    `action`: refuse or advise. No org, source or text. Never raises."""
    try:
        if _catalog_lint_findings is not None:
            _catalog_lint_findings.add(1, attributes={"rule": rule, "action": action})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_catalog_request(result: str) -> None:
    """Add one `knowledge.catalog` read. `result`: ok or failed. No org or source. Never
    raises."""
    try:
        if _catalog_requests is not None:
            _catalog_requests.add(1, attributes={"result": result})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_source_fields(*, dropped: int, redactions: dict[str, int], refused: int) -> None:
    """Add what a source worker's field profile did since the turn's last commit:
    `dropped` fields, `redactions` by kind (domain, mask, drop) and `refused` documents.
    No org, namespace or source; one committed inside a private scope is not counted.
    Never raises."""
    try:
        if _source_fields_dropped is not None and dropped > 0:
            _source_fields_dropped.add(dropped)
        if _source_redactions is not None:
            for kind, n in redactions.items():
                if n > 0:
                    _source_redactions.add(n, attributes={"kind": kind})
        if _source_profile_refused is not None and refused > 0:
            _source_profile_refused.add(refused)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_source_qualification(stage: str, word: str, outcome: str) -> None:
    """Add one capability word result of a stored qualification report. `stage`: offline
    or live; `word`: the capability word, as `kind`; `outcome`: proven, failed or
    not_claimed. No org or source; one stored inside a private scope is not counted.
    Never raises."""
    try:
        if _source_qualification is not None:
            _source_qualification.add(
                1, attributes={"stage": stage, "kind": word, "outcome": outcome}
            )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_source_clock_lag(clock: str, seconds: float) -> None:
    """Record how far one clock of a source lagged at a catalogue refresh. `clock`: content
    or deletion, the clocks with a time outside a private scope. No org or source; a
    mirrored source's clocks, refreshed in its private scope, are not recorded. Never
    raises."""
    try:
        if _source_clock_lag is not None:
            _source_clock_lag.record(max(0.0, seconds), attributes={"clock": clock})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_store_check(*, mode: str, verdict: str) -> None:
    """Add one stored transcript whose store answer the store check turned into a verdict.
    `mode`: check or follow; `verdict`: present, missing or unknown. No org, source or
    address. Never raises."""
    try:
        if _store_check_checked is not None:
            _store_check_checked.add(1, attributes={"mode": mode, "verdict": verdict})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_revalidation(kind: str, outcomes: Mapping[str, int]) -> None:
    """Add one revalidation pass's counts by outcome: copies checked, changed, gone,
    moved and skipped, and a pass that ended partial or with an error. `kind`: the
    source kind, cut at 32 characters. No org, source or address. Never raises."""
    try:
        if _revalidation is None:
            return
        for outcome, n in outcomes.items():
            if n > 0:
                _revalidation.add(n, attributes={"kind": kind[:32], "outcome": outcome})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_document_purge(*, purged: int, left: int) -> None:
    """Count one purge batch's documents by outcome."""
    if _document_purge is None:
        return
    try:
        for outcome, n in (("purged", purged), ("left", left)):
            if n:
                _document_purge.add(n, attributes={"outcome": outcome})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_ontology_refs_owed(result: str, n: int = 1) -> None:
    """Count `n` owed vocabulary entries by `result`: written, failed or settled."""
    if _ontology_refs_owed is None or n <= 0:
        return
    try:
        _ontology_refs_owed.add(n, attributes={"result": result})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_decision_cascade(action: str, n: int) -> None:
    """Count `n` decisions the cascade acted on with `action`. Never raises."""
    if _decision_cascade is None or n <= 0:
        return
    try:
        _decision_cascade.add(n, attributes={"action": action})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_hidden_read(*, op: str, stale: bool) -> None:
    """One read of hidden text: a person's opted-in read, or (`stale`) a document whose
    stored spans did not verify."""
    instrument = _hidden_spans_stale if stale else _hidden_reads
    if instrument is None:
        return
    try:
        instrument.add(1, attributes={"op": str(op)[:40]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_turn_map_write(*, outcome: str, n: int = 1) -> None:
    """`n` ticks of `loom.knowledge.turn_map.writes`; `outcome` is written or deferred.
    Never raises."""
    if _turn_map_writes is None:
        return
    try:
        _turn_map_writes.add(n, attributes={"outcome": str(outcome)[:16]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_person_only_refusal(*, act: str, why: str) -> None:
    """One person-only act refused (`why`: agent, or mcp for a call not over HTTP)."""
    if _person_only_refusals is None:
        return
    try:
        _person_only_refusals.add(1, attributes={"act": str(act)[:24], "why": str(why)[:8]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_hidden_recheck(*, outcome: str) -> None:
    """One hidden-text recheck run ended with `outcome`."""
    if _hidden_recheck is None:
        return
    try:
        _hidden_recheck.add(1, attributes={"outcome": str(outcome)[:16]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_stt_job(*, state: str, backend: str) -> None:
    """One transcribe-stage run ended as `state`: transcribed, waiting, retried, failed or
    cut."""
    if _stt_jobs is None:
        return
    try:
        _stt_jobs.add(1, attributes={"state": str(state)[:16], "backend": str(backend)[:24]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_stt_seconds(*, seconds: float, backend: str) -> None:
    """The seconds of media an answered transcription call measured."""
    if _stt_audio_seconds is None:
        return
    try:
        _stt_audio_seconds.add(max(0.0, float(seconds)), attributes={"backend": str(backend)[:24]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_attribute_tagged(*, attribute: str) -> None:
    """Count one attribute:<class> label written."""
    if _attribute_tagged is None:
        return
    try:
        _attribute_tagged.add(1, attributes={"attribute": str(attribute)[:32]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_graph_support_reread(*, op: str) -> None:
    """Count one hop of `facts.traverse`, frontier of `facts.path`, page of `facts.list`,
    neighbour read of `facts.related` or entity test of `namespace.summary` and
    `memory.outline` (`op`) read a second time under the support test
    (`server.memory.app.facts._supported_rows`, `server.memory.app.graph_entities`)."""
    if _graph_support_rereads is None:
        return
    try:
        _graph_support_rereads.add(1, attributes={"loom.operation": str(op)[:64]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_session_truncated(*, source: str) -> None:
    """Count one session search whose words leg scored only the newest months."""
    if _search_session_truncated is None:
        return
    try:
        _search_session_truncated.add(1, attributes={"source": _short_label(source)})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_session_hits(counts: Mapping[tuple[str, str], int]) -> None:
    """Count the hits one session search served, per (source, match)."""
    if _search_session_hits is None:
        return
    try:
        for (source, match), n in counts.items():
            _search_session_hits.add(
                n, attributes={"source": _short_label(source), "match": _short_label(match)}
            )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_enumeration_shaped() -> None:
    """Count one enumeration-shaped memory.search query."""
    if _enumeration_shaped is None:
        return
    try:
        _enumeration_shaped.add(1)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_policy_decision(*, mode: str, decision: str, errored: bool) -> None:
    """Count one history-policy gate decision (bounded labels)."""
    if _policy_decisions is None:
        return
    try:
        _policy_decisions.add(
            1,
            attributes={
                "mode": str(mode)[:16],
                "decision": str(decision)[:16],
                "errored": bool(errored),
            },
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_procedure_run(*, ok: bool) -> None:
    """Count one reported procedure execution by outcome."""
    if _procedure_runs is None:
        return
    try:
        _procedure_runs.add(1, attributes={"outcome": "ok" if ok else "fail"})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_run_progress(*, part: str, accepted: bool) -> None:
    """Count one part of a run.progress call (`state`, `check`, `commit`, `pr`) by whether
    it was applied."""
    if _run_progress_parts is None:
        return
    try:
        _run_progress_parts.add(
            1, attributes={"part": part, "accepted": "true" if accepted else "false"}
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_run_active_rows(states: Mapping[str, int], *, tier: str) -> None:
    """Count the runs of one `tier` (`full`, `presence`) that one run.active call
    answers, `states` by their state."""
    if _run_active_rows is None:
        return
    try:
        for state, n in states.items():
            _run_active_rows.add(n, attributes={"state": state, "tier": tier})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_run_intent_overlap(*, kind: str, tier: str) -> None:
    """Count one overlap run.intent answered, by kind (`same_path`, `same_symbol`,
    `radius`) and the other run's tier (`full`, `presence`, `hidden`)."""
    if _run_intent_overlaps is None:
        return
    try:
        _run_intent_overlaps.add(1, attributes={"kind": kind, "tier": tier})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_run_link_resolved(*, source: str) -> None:
    """Count one pending run commit resolved, by its source (`explicit`, `trailer`, `sha`,
    `branch`, `direct`)."""
    if _run_links_resolved is None:
        return
    try:
        _run_links_resolved.add(1, attributes={"source": source})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_code_why_verdict(*, verdict: str, hidden_linked: bool) -> None:
    """Count one code.why answer by its verdict (`found`, `no_readable_run`, `unknown`)
    and whether a run linked to its lines was left out for the caller."""
    if _code_why_verdicts is None:
        return
    try:
        _code_why_verdicts.add(
            1,
            attributes={"verdict": verdict, "hidden_linked": "true" if hidden_linked else "false"},
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_question_event(event: str, answered_via: str = "") -> None:
    """Count one question event; `answered_via` is set on `answered`."""
    if _question_events is None:
        return
    try:
        _question_events.add(1, attributes={"event": event, "answered_via": answered_via})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_procedure_evolve(*, result: str) -> None:
    """Count one evolve call by result (changed / stable / template)."""
    if _procedure_evolve is None:
        return
    try:
        _procedure_evolve.add(1, attributes={"result": str(result)[:16]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


# `messages` on loom.memory.extraction_yield is the caller's batch size. As a
# raw number it would multiply stage x histogram buckets by up to
# 1000 values; these ranges hold the label to six.
MESSAGES_BUCKETS: tuple[tuple[int, str], ...] = (
    (0, "0"),
    (1, "1"),
    (5, "2-5"),
    (20, "6-20"),
    (100, "21-100"),
)
MESSAGES_BUCKET_OVER = "101+"


def messages_bucket(messages: int) -> str:
    """The `messages` label for a batch of this many messages:
    0 | 1 | 2-5 | 6-20 | 21-100 | 101+."""
    n = max(0, int(messages))
    return next((label for top, label in MESSAGES_BUCKETS if n <= top), MESSAGES_BUCKET_OVER)


@public_only
def record_extraction_build(
    *,
    tokens_in: int,
    tokens_out: int,
    written: int,
    messages: int = 0,
    stage: str = "extract",
) -> None:
    """Account one extraction call on the build side: tokens by direction and
    the yield (prompt tokens per memory written). A call that wrote nothing
    records its tokens against a yield of the full prompt (written treated as
    1), so a namespace whose extraction produces no memories reads as the
    most expensive, not as free. Never raises."""
    if _memory_build_tokens is None and _memory_extraction_yield is None:
        return
    try:
        attrs = {"stage": str(stage)[:32]}
        if _memory_build_tokens is not None:
            if tokens_in:
                _memory_build_tokens.add(int(tokens_in), attributes={**attrs, "direction": "in"})
            if tokens_out:
                _memory_build_tokens.add(int(tokens_out), attributes={**attrs, "direction": "out"})
        if _memory_extraction_yield is not None and tokens_in:
            _memory_extraction_yield.record(
                float(tokens_in) / float(max(1, written)),
                attributes={**attrs, "messages": messages_bucket(messages)},
            )
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


# The usage meter's gaps (server/observability/usage_meter.py), by the closed reasons it
# declares. Not public_only: they carry no tenant, and a private request's gap is still a gap.
def _init_usage_meter_instruments(meter: Any) -> None:
    global _meter_lost, _meter_unattributed, _meter_unmetered
    from server.observability import usage_meter

    _meter_lost = meter.create_counter(
        name="loom.meter.lost_total",
        description=(
            "Usage-meter increments this process could not land: its final flush failed"
            " (final_flush), or the clock went back to a day it had already dropped"
            " (dropped_day); by reason"
        ),
        unit="1",
    )
    _meter_unattributed = meter.create_counter(
        name="loom.meter.unattributed_cost_nano_usd",
        description=(
            "Model spend, nano-USD, the usage meter bills to no org: the deployment's own"
            " calls (system), calls made for no org (no_org) and calls by a token acting"
            " outside its own org (other_org); by reason"
        ),
        unit="1",
    )
    _meter_unmetered = meter.create_counter(
        name="loom.meter.unmetered_requests",
        description=(
            "Requests answered ok that the usage meter does not bill, by reason:"
            " no_admission, org_mismatch, other_org, answer_token, replay"
        ),
        unit="1",
    )
    # A zero for every reason, so the first increase after a start moves increase().
    for reason in usage_meter.LOST_REASONS:
        _meter_lost.add(0, attributes={"reason": reason})
    for reason in usage_meter.UNATTRIBUTED_REASONS:
        _meter_unattributed.add(0, attributes={"reason": reason})
    for reason in usage_meter.UNMETERED_REASONS:
        _meter_unmetered.add(0, attributes={"reason": reason})


# The org_usage_recount worker's findings under the Postgres authority, by unit.
def _init_org_usage_instruments(meter: Any) -> None:
    global _org_usage_drift, _org_usage_timeouts
    _org_usage_drift = meter.create_counter(
        name="loom.org_usage.recount_drift",
        description="Heads an org's usage counters were off by at a recount, by unit",
        unit="1",
    )
    _org_usage_timeouts = meter.create_counter(
        name="loom.org_usage.recount_timeouts",
        description="Org recounts stopped at org_usage_recount_timeout_s, by unit",
        unit="1",
    )


_read_batch_dropped: Any = None
# The tables the read batch registered, so the counter starts each one's series at zero
# when it is created after them.
_read_batch_tables: set[str] = set()


def _init_read_batch_instruments(meter: Any) -> None:
    """The rows a read leaves after its answer (read receipts, exposures) that the
    process's batch lost, by table. A table name is one of the few the batch registers;
    its queue levels are gauges (`metrics_gauges`)."""
    global _read_batch_dropped
    _read_batch_dropped = meter.create_counter(
        name="loom.read_batch.dropped_rows",
        description="Rows the read batch lost, by table: dropped past its queue bound, or "
        "in an insert that failed",
        unit="1",
    )
    # A zero per table, so the first loss after a start moves increase().
    for table in sorted(_read_batch_tables):
        _read_batch_dropped.add(0, attributes={"table": table})


def start_read_batch_series(table: str) -> None:
    """Start `table`'s series of the counter at zero, now or when the counter is created,
    so the first loss after a start moves increase()."""
    _read_batch_tables.add(table)
    record_read_batch_drop(table, 0)


# Not `public_only`: a count of rows lost by table says nothing of what was read, and the
# loss of a private read's receipts is the audit gap the alert exists for.
def record_read_batch_drop(table: str, rows: int) -> None:
    """Count `rows` the read batch lost for `table`. Never raises."""
    if _read_batch_dropped is None:
        return
    try:
        _read_batch_dropped.add(rows, attributes={"table": table})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


_task_late_commits: Any = None


# Under the Postgres authority, task writes whose commit became visible past the cursor
# lag after their stamp (server/tasks/store/pg_tasks.py); each is named in a log line.
def _init_task_instruments(meter: Any) -> None:
    global _task_late_commits
    _task_late_commits = meter.create_counter(
        name="loom.task_events.late_commits_total",
        description=(
            "Task events whose commit became visible more than the cursor lag after their"
            " stamp, so a cursor may have passed them; each is named in a log line"
        ),
        unit="1",
    )
    # A zero, so the first increase after a start moves increase().
    _task_late_commits.add(0)


def record_task_event_late_commit() -> None:
    if _task_late_commits is not None:
        _task_late_commits.add(1)


_org_delete_waiting: Any = None
_org_delete_stuck: Any = None


def _init_org_delete_instruments(meter: Any) -> None:
    global _org_delete_waiting, _org_delete_stuck
    # No org attribute: one series each, however many orgs are deleted.
    _org_delete_waiting = meter.create_gauge(
        name="loom.org_delete.waiting_orgs",
        description="Orgs due for the org_delete job's ClickHouse delete past the 1,000 a pass "
        "names, left for the next pass",
        unit="1",
    )
    _org_delete_stuck = meter.create_gauge(
        name="loom.org_delete.stuck",
        description="Org deletions whose count still found rows after three rounds; each is "
        "named in a log line, and `loom org erase` runs it again",
        unit="1",
    )


_org_sso_orgs: Any = None
_org_issuer_orgs: Any = None


def _init_org_identity_instruments(meter: Any) -> None:
    global _org_sso_orgs, _org_issuer_orgs
    _org_sso_orgs = meter.create_gauge(
        name="loom.org_identity.sso_orgs",
        description="Orgs with an enabled sign-in connection in this process's org identity "
        "index, at its last read",
        unit="1",
    )
    _org_issuer_orgs = meter.create_gauge(
        name="loom.org_identity.issuer_orgs",
        description="Orgs with an enabled end-user token issuer of their own in this "
        "process's org identity index, at its last read",
        unit="1",
    )


def record_org_sso_orgs(count: int) -> None:
    if _org_sso_orgs is not None:
        _org_sso_orgs.set(int(count))


def record_org_issuer_orgs(count: int) -> None:
    if _org_issuer_orgs is not None:
        _org_issuer_orgs.set(int(count))


def record_org_usage_recount_drift(unit: str, heads: int) -> None:
    if _org_usage_drift is not None:
        _org_usage_drift.add(int(heads), attributes={"unit": unit})


def record_org_usage_recount_timeout(unit: str) -> None:
    if _org_usage_timeouts is not None:
        _org_usage_timeouts.add(1, attributes={"unit": unit})


def record_org_delete(*, waiting: int, stuck: int) -> None:
    if _org_delete_waiting is not None and _org_delete_stuck is not None:
        _org_delete_waiting.set(waiting)
        _org_delete_stuck.set(stuck)


@public_only
def record_embed_input_cut(path: str) -> None:
    """One embedding input cut to its embedder's limit with the truncation mark. `path`
    is one of `_provider.CutPath`'s names."""
    if _embed_inputs_cut is None:
        return
    try:
        _embed_inputs_cut.add(1, attributes={"path": path})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_knowledge_windows(content_class: str, n: int) -> None:
    """`n` document windows of one stored document version, by the content class they were
    sized by (one of `content_class.CONTENT_CLASSES`); nothing for a version that planned
    none (no class, or no window)."""
    if _knowledge_windows is None or not (content_class and n):
        return
    try:
        _knowledge_windows.add(n, attributes={"content_class": content_class})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_embed_reuse(
    *, path: str, model: str, hits: int, misses: int, lookup_failed: bool
) -> None:
    """One knowledge write's embedding inputs checked against stored vectors: `hits` kept
    a stored vector, and the `misses` go to the embedder, counted as `lookup_failed` when
    a lookup could not answer. A write with no miss saved a provider call. Bounded labels:
    `path` is one of `vector_reuse.ReusePath`'s names, the model goes through
    `model_label`."""
    if _embed_reuse is None or _embed_calls_saved is None:
        return
    try:
        labels = {"path": path, "model": model_label(model)}
        miss = "lookup_failed" if lookup_failed else "miss"
        for outcome, n in (("hit", hits), (miss, misses)):
            if n:
                _embed_reuse.add(n, attributes={**labels, "outcome": outcome})
        if hits and not misses:
            _embed_calls_saved.add(1, attributes=labels)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_embed_input_refused(model: str) -> None:
    """One embedding input refused past its embedder's limit. `model` is the embedder's
    configured name, never a request's, cut at 64 characters."""
    if _embed_inputs_refused is None:
        return
    try:
        _embed_inputs_refused.add(1, attributes={"model": _short_label(model)})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def record_budget_backoff_served() -> None:
    if _budget_backoff_served is not None:
        _budget_backoff_served.add(1)


def record_budget_unverified() -> None:
    if _budget_unverified is not None:
        _budget_unverified.add(1)


def record_meter_lost(reason: str, increments: int) -> None:
    if _meter_lost is not None:
        _meter_lost.add(int(increments), attributes={"reason": reason})


def record_meter_unattributed(reason: str, nano_usd: int) -> None:
    if _meter_unattributed is not None:
        _meter_unattributed.add(int(nano_usd), attributes={"reason": reason})


def record_meter_unmetered(reason: str) -> None:
    if _meter_unmetered is not None:
        _meter_unmetered.add(1, attributes={"reason": reason})


@public_only
def record_paid_error(op_name: str) -> None:
    """Count a failed request that had already paid an upstream call. Its code and
    tenant are on its ledger row (`loom.agent_events`)."""
    if _paid_errors is None:
        return
    try:
        _paid_errors.add(1, attributes={"loom.operation": str(op_name)[:64]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


@public_only
def record_memory_write(*, outcome: str) -> None:
    """Count a belief-revision outcome. `outcome` must be a bounded enum."""
    if _memory_writes is None:
        return
    try:
        _memory_writes.add(1, attributes={"outcome": str(outcome)[:24]})
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass
