"""memory.* operator / maintenance ops — reindex, agents_list, consolidate,
consolidate_apply, consolidations.list."""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.code.domain.event_coverage import EventCoverage
from server.core.content_tag import CONTENT
from server.memory.api.models_common import IdentityName, _Identity
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars


class MemoryConsolidateInput(_Identity, PerItemInput):
    """Periodic consolidation pass — merges fragmented memories about the same
    subject that slip past hash-dedup and extraction-time dedup.

    Algorithm:
      1. Fetch active memories for this identity (`limit` cap)
      2. Cluster by cosine similarity >= similarity_threshold AND entity overlap
      3. Per cluster, LLM-merge into one canonical memory (preserves unique facts)
      4. Write the merged memory; tombstone the merged-from keys; audit
      5. Return one entry per merge

    `dry_run=True` skips step 4 (preview only). Cost: one LLM call per cluster, under
    `dry_run` too; a consolidation run is recorded per cluster outside `dry_run`.
    """

    # At most this many of the identity's newest eligible rows are clustered.
    limit: int = Field(default=200, ge=10, le=1000)
    # Cosine at which two rows may cluster; they also need a shared entity unless
    # the cosine reaches max(threshold + 0.05, 0.92).
    similarity_threshold: float = Field(default=0.85, ge=0.0, le=1.0)
    min_age_seconds: int = Field(
        default=3600,
        ge=0,
        description=(
            "Skip memories newer than this — protects in-flight writes "
            "from being consolidated away before retrieval can use them."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "True previews: one model call per cluster, no memory written and no "
            "consolidation run recorded; a merging call asks the model again, so its "
            "merges can differ."
        ),
    )


class ConsolidateMember(BaseModel):
    """One memory of a previewed cluster, as the merge read it."""

    memory_key: str
    memory_id: str
    # The memory's stored content hash: `memory.consolidate_apply` takes it back as sent.
    content_sha256: str
    # The first 600 characters of the memory's text.
    value: str
    # True when the text is longer than `value` shows.
    value_truncated: bool = False


class MemoryConsolidateResult(BaseModel):
    # The summary's key. Under `dry_run` the merge model's choice; a write takes the
    # cluster's own key instead when that one is taken, or when the summary is 'high'
    # and a merged row sits there.
    canonical_key: str
    canonical_value: Annotated[str, CONTENT]
    merged_keys: list[str]
    cluster_size: int
    # Under `dry_run`, the 64 hex digits `memory.consolidate_apply` takes to write this
    # cluster as previewed; '' on a merging call, whose result is already written.
    cluster_hash: str = ""
    # Under `dry_run`, the cluster's memories, oldest first; empty on a merging call.
    members: list[ConsolidateMember] = Field(default_factory=list)


class MemoryConsolidateOutput(BaseModel):
    # One entry per cluster merged (or that would be, under `dry_run`).
    consolidated: list[MemoryConsolidateResult] = Field(default_factory=list)
    # Eligible rows read: live, unpinned, unlocked, embedded, older than
    # `min_age_seconds`, and neither labelled `high` nor reading as `high`
    # (never sent to the merge model).
    examined: int = 0
    # Clusters of two or more rows found.
    clusters_found: int = 0
    # Clusters not merged: the merge LLM call failed or returned an unparseable or
    # incomplete JSON object, the merge guard refused it, a merged row changed since
    # the read, the summary's keys were taken, or the summary could not be embedded.
    # Each is logged and, outside `dry_run`, recorded in loom.consolidation_runs with
    # status='failed' and its cause in `failure_reason`.
    clusters_failed: int = 0
    # Of the failed clusters, those the merge guard refused because the merged
    # text lost a date, quantity, identifier or name one source carried, or holds
    # fewer of a negation than one source (every negation word counts as one "not", a
    # form of stop or quit as that word); the sources stay as they were.
    clusters_refused_lossy: int = 0
    # Clusters left as they are because a required regression suite covers one of their
    # keys: left out before the merge model is asked (recorded with status='skipped'), or
    # refused when the model named such a key for the summary (also counted in
    # `clusters_failed`). A person revises such a key once the suite holds passing
    # results for the new text.
    clusters_checks_required: int = 0
    # Always 0: rows newer than `min_age_seconds` are left out of the read, not
    # counted.
    skipped_in_flight: int = 0
    # Prompt tokens of the merge LLM calls.
    tokens_in: int = 0
    # Completion tokens of the merge LLM calls.
    tokens_out: int = 0


# ============================================================
# memory.consolidate_apply — write the clusters a dry run previewed
# ============================================================


class ConsolidateApplyMember(BaseModel):
    """A member of a previewed cluster, as the preview answered it; `value` is not read."""

    memory_key: str
    memory_id: str
    content_sha256: str


class ConsolidateApplyCluster(BaseModel):
    """One `consolidated` entry of a `memory.consolidate` dry run, as it was answered.

    It is sent back whole or cut to these fields; `merged_keys` and `cluster_size` are
    not read."""

    cluster_hash: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        description="The `cluster_hash` the dry run answered for this cluster, unchanged.",
    )
    canonical_key: str = Field(
        min_length=1, description="The previewed `canonical_key`, unchanged."
    )
    canonical_value: str = Field(
        min_length=1,
        description="The previewed `canonical_value`, unchanged: an edited text is skipped.",
    )
    # 1000 is the most rows a preview reads (`MemoryConsolidateInput.limit`).
    members: list[ConsolidateApplyMember] = Field(
        min_length=2,
        max_length=1000,
        description="The previewed `members`, each with its key, id and content hash.",
        fail_fast=True,
    )


class MemoryConsolidateApplyInput(_Identity):
    """Write the clusters a `memory.consolidate` dry run previewed, with no model call.

    Each is written as previewed. `agent` and `user_id` are the preview's."""

    clusters: list[ConsolidateApplyCluster] = Field(
        min_length=1,
        max_length=50,
        description="The previewed clusters to merge, at most 50 a call.",
    )


class ConsolidateApplyResult(BaseModel):
    cluster_hash: str
    # `applied`: the summary is stored and the members retired. `already_applied`: an
    # earlier call did both; nothing written. `skipped`: nothing written; preview again
    # (`changed`, `unsafe_merge`, `checks_required`) or send it again (`not_reached`).
    # `failed`: the summary could not be written; `reason` names why.
    status: str
    # '' for `applied` with every member retired; `members_left_live` when one changed
    # while the summary was written and stays beside it.
    reason: str = ""
    # The key that holds the summary: the cluster's own key when the previewed one was
    # taken; '' when no summary exists.
    canonical_key: str = ""
    # The member keys this call retired.
    retired_keys: list[str] = Field(default_factory=list)


class MemoryConsolidateApplyOutput(BaseModel):
    # One entry for each cluster sent, in the order sent.
    clusters: list[ConsolidateApplyResult] = Field(default_factory=list)


# ============================================================
# consolidations.list — history of memory-consolidation runs
# ============================================================


class ConsolidationsListInput(_Identity, ReplyChars):
    """Namespace-scoped consolidation-run history. agent + user_id are
    optional — runs aggregate across them when omitted."""

    agent: str = "-"
    user_id: IdentityName = "-"
    # At most this many runs returned, newest first.
    limit: int = Field(default=50, ge=1, le=500)


class ConsolidationRunRow(BaseModel):
    run_id: str
    memory_type: str
    source_memory_ids: list[str]
    source_memory_keys: list[str]
    cluster_size: int
    cluster_cohesion: float
    output_memory_id: str
    output_memory_key: str
    llm_provider: str
    llm_model: str
    tokens_in: int
    tokens_out: int
    duration_ms: int
    status: str
    failure_reason: str
    ran_at: str


class ConsolidationsListOutput(BaseModel):
    # The namespace's consolidation runs, newest first, one per cluster examined.
    rows: list[ConsolidationRunRow]


# ============================================================
# memory.agents_list — distinct agent names for the UI agent picker
# ============================================================


class MemoryAgentsListInput(_Identity, ReplyChars):
    """Distinct agent names that have ever written into (org, namespace).
    agent + user_id are forced sentinels — we aggregate ACROSS them to discover
    which agents exist."""

    agent: str = "-"
    user_id: IdentityName = "-"


class MemoryAgentsListOutput(BaseModel):
    # Distinct agent names with a live embedding row in the namespace, sorted.
    agents: list[str]


class MemoryHealthInput(_Identity, ReplyChars, PerItemInput):
    """Knowledge-base health for (org, namespace): how much of what is stored
    is ever recalled, what is silent, what earns its keep. agent + user_id are
    sentinels — the report aggregates across them."""

    agent: str = "-"
    user_id: IdentityName = "-"
    # A live row with no recall credit and no agent read in this many days is silent;
    # `silent_older` also needs the row to be older than this.
    silent_after_days: int = Field(default=30, ge=1, le=3650)
    # How many entries `top_recalled` lists.
    top_k: int = Field(default=10, ge=1, le=50)
    # True skips the scan of the live rows: only `staleness.event_*`,
    # `staleness.upstream_*` and `conflicted` are filled, and every other count is 0.
    events_only: bool = False
    # How many ISO weeks, this one included, `user_corrections` reports (1-12).
    correction_weeks: int = Field(default=12, ge=1, le=12)


class MemoryHealthTypeRow(BaseModel):
    memory_type: str
    live: int
    recalled: int


class MemoryHealthTopRow(BaseModel):
    memory_key: str
    memory_type: str
    recall_count: int
    used_count: int
    # relied on in runs that ended badly
    harm_count: int = 0
    last_recalled_at: datetime | None = None


class EventStaleSample(BaseModel):
    """One out-of-date memory and the event that makes it so."""

    memory_key: str
    memory_id: str
    ref: str  # "#4127", or a branch name
    kind: str  # pr | issue | branch
    state: str  # merged | closed
    state_reason: str = ""  # "not_planned" for an issue closed as not planned
    event_at: datetime  # when the item merged or closed
    cue: str  # the in-flight wording's class, such as `until`
    by: str  # the memory's writer, as its actor names it
    phrase: Annotated[str, CONTENT]  # "PR #4127 merged 2026-12-09"


class MemoryHealthStaleness(BaseModel):
    """Staleness distribution of the live rows: how old they are, how many carry a
    validity end or an expiry, how many are pinned, and how long since ranking last saw
    them reinforced."""

    by_age: dict[str, int] = Field(default_factory=dict)  # lt7d / d7_30 / d30_90 / gt90d
    with_validity_end: int = 0  # valid_to or invalid_at set
    with_validity_end_share: float = 0.0
    with_expiry: int = 0
    expiring_7d: int = 0
    pinned: int = 0
    days_since_reinforced_p50: int = 0
    days_since_reinforced_p90: int = 0
    # Memories out of date: one names a PR or issue as unfinished that merged or closed
    # after it was written. Only repositories the caller may read are counted.
    event_flagged: int = 0
    # True when `event_flagged` is a lower bound: the namespace holds 10,000 references
    # or more, or more than 1,000 out-of-date memories.
    event_flagged_lower_bound: bool = False
    # The out-of-date memories, newest event first, at most 50.
    event_flagged_rows: list[EventStaleSample] = Field(default_factory=list)
    # Whether out-of-date checks run for each repository the namespace's memories name
    # that the caller may read, and for the request's X-Loom-Repo repository; at most 20.
    event_coverage: list[EventCoverage] = Field(default_factory=list)
    # Memories that rest on a memory that changed after they were written or last
    # confirmed, one count a memory and edge, inside the caller's read scope; null when
    # the count could not be read.
    upstream_flagged: int | None = None
    # True when `upstream_flagged` is a lower bound: the count had no time left to start,
    # stopped at its time or at 1,000 notes, or found 2,000 changed upstream keys in one
    # window of links.
    upstream_flagged_lower_bound: bool = False
    # Whether the namespace may hold a `depends_on` or `derived_from` edge that raises
    # these notes: false means it holds none, so no memory of it can be counted; null
    # when that could not be read.
    upstream_edges: bool | None = None


class MemoryHealthFootprint(BaseModel):
    """Stored size of the live rows: summed value length and its ~4-chars-per-
    token estimate. An estimate, not a tokenizer count."""

    value_chars: int = 0
    value_tokens_est: int = 0
    tokens_per_row_est: float = 0.0


class MemoryHealthStoreWrites(BaseModel):
    """Agent and harness writes by store over the sessions closed in the report's
    window, from the coding plugins' per-session counts (`metadata.store_writes` of
    their runs)."""

    # Sessions closed in the window whose run carries counts.
    sessions: int = 0
    # Agent saves to Loom; null when no session measured them.
    loom: int | None = None
    # Agent saves to Claude Code auto memory or Codex memories; null when not measured.
    native: int | None = None
    # Native memory files new or changed during a session that no edit of its own agent
    # names; null when not measured. They include another session's edits to the same
    # folder and the agent's shell writes, and a file counts once for each session open
    # when it changed.
    harness: int | None = None
    # native / (loom + native) over the sessions that measured both, 0..1; null when
    # that sum is 0.
    native_share: float | None = None


class UserCorrectionWeek(BaseModel):
    """One ISO week of the namespace's user corrections."""

    # The ISO week, as `2026-W07`.
    week: str
    # Its Monday.
    start: date
    # The user turns session captures examined, the sessions they came from, and the
    # corrections found in them that nobody dismissed.
    turns: int
    sessions: int
    corrections: int
    # Corrections per 100 user turns and per session; null when no turn was examined.
    per_100_turns: float | None = None
    per_session: float | None = None


class UserCorrectionRate(BaseModel):
    """How often users corrected their coding agents in the namespace, by ISO week."""

    # Whether captures here count user corrections now (`memory.user_corrections.list`).
    counting: bool
    # The requested weeks, oldest first, a week with no examined turn included.
    weeks: list[UserCorrectionWeek] = Field(default_factory=list)


class MemoryHealthIdentity(BaseModel):
    """Where the one-time identity pass stands in the namespace, and what it changed."""

    # `swept` once the pass has swept the namespace. `pending` until then while it has
    # repaired the namespace, its walk over every namespace has not ended, or a
    # catch-up in hand has not passed the namespace's org. `not_needed` otherwise: the
    # walk has ended and no catch-up in hand can still reach the namespace's org.
    pass_state: Literal["pending", "swept", "not_needed"]
    # Joins the identifier gate refuses that the pass cut, each with an entry.
    healed: int | None = None
    # Spelling-variant groups joined by this release.
    variant_groups: int | None = None
    # Graph rows written under a reversed join that the pass re-derived from their text.
    repaired_rows: int | None = None
    # Graph rows of such a join whose text names no single other name of its group.
    not_rederived: int | None = None
    # Rows search still serves that hold a joined name their text does not name.
    residue_rows: int | None = None
    # When the pass swept the namespace (ISO 8601, UTC).
    swept_at: str | None = None


class MemoryHealthOutput(BaseModel):
    # Active, untombstoned rows in the namespace, across every agent and user.
    live: int
    # Live rows with their own recall credit, or whose key an agent read recalled in the
    # last `silent_after_days` days. Which ops count: the usage counters doc.
    recalled_ever: int
    # Live rows with at least one reported use.
    used_ever: int
    harmed_ever: int = 0  # live rows with at least one harm event
    silent: int  # live, no recall credit, and no agent read in the last silent_after_days
    silent_older: int  # silent AND older than silent_after_days
    # `silent` / `live`, 0..1; 0 when the namespace holds no live row.
    silent_share: float
    # Echo of the request's `silent_after_days`.
    silent_after_days: int
    # Per memory type: live rows and how many are recalled (as `recalled_ever` counts them),
    # largest first.
    by_type: list[MemoryHealthTypeRow] = Field(default_factory=list)
    # The live rows with the most recall credits (then use count), at most `top_k`.
    top_recalled: list[MemoryHealthTopRow] = Field(default_factory=list)
    # Age buckets, validity-end, expiry and pin counts, and days since reinforced.
    staleness: MemoryHealthStaleness = Field(default_factory=MemoryHealthStaleness)
    # Summed value length of the live rows and its chars/4 token estimate.
    footprint: MemoryHealthFootprint = Field(default_factory=MemoryHealthFootprint)
    # Live conflicted rows in the caller's read scope, restatements of a replaced value
    # included: the count the session primer's conflicts line reads, and `total` beside the
    # Review queue's `open_conflicts`, cached per read scope for
    # `LOOM_MEMORY_CONFLICTS_COUNT_TTL_S`. Null when the
    # count could not be read, or from a server that does not report it.
    conflicted: int | None = None
    # Where the coding agents saved, over the sessions closed in the last
    # `silent_after_days` days (from 00:00 UTC): null with no counted session, with
    # `events_only`, or when the totals could not be read.
    store_writes: MemoryHealthStoreWrites | None = None
    # The weekly user-correction rate over `correction_weeks`. Null when it could not be
    # read, before every replica keeps the events, with `events_only`, or from a server
    # that does not report it.
    user_corrections: UserCorrectionRate | None = None
    # The one-time identity pass in this namespace. Null when it could not be read in
    # time, or from a server that does not report it.
    identity: MemoryHealthIdentity | None = None


# ============================================================
# memory.reindex — re-embed a namespace under the current embedding_model.
# Needed after an embedder switch: search filters by embedding_model, so
# rows embedded under the old model otherwise become invisible.
# ============================================================


class MemoryReindexInput(BaseModel):
    org: str
    namespace: str
    # Max rows per call (bounded to avoid spiking the embedder / holding CH locks).
    limit: int = Field(default=200, ge=1, le=2000)
    # Also re-embed rows already matching the current model (force a clean rebuild).
    force: bool = False
    # The previous call's next_cursor, to go on below the last memory it embedded or left
    # out; omit to start at the newest memory.
    cursor: str | None = None


class MemoryReindexOutput(BaseModel):
    # Rows re-embedded in this call.
    processed: int
    # Rows read but left as they were: the embedding model does not take their text (too
    # long by Loom's count, or refused by the provider with a 400, 403, 413 or 422).
    left_out: int = 0
    # Pass as cursor to go on; null once the namespace was read to its oldest memory.
    next_cursor: str | None = None
    # Always 0: rows with a vector of the current model are not read unless `force`.
    skipped_already_current: int
    # The embedding model the rows were re-embedded under (the current one).
    target_model: str
    # The vector dimension of that model.
    target_dim: int


# ============================================================
# memory.resolve_orphan_duplicates — re-activate duplicates whose
# canonical is gone.
#
# A row is set status='duplicate' + duplicate_of=<peer> by
# conflicts.check_on_commit when it's a same-fact/different-words match of a
# LIVE peer: it stays in recall but defers to that canonical. If the canonical
# later disappears (duplicate_of never set, or it's now tombstoned / superseded
# / not a live active head), the row is an ORPHAN duplicate — stuck 'duplicate'
# forever with nothing live to defer to. conflicts.resolve only handles
# 'conflicted' and knowledge.dedup_resolve is the knowledge plane; both reject
# an empty canonical, so nothing re-activates these. This op does: it re-emits
# each orphan with status='active' (a standalone memory, not a duplicate of
# anything live). Idempotent — a re-activated row is no longer 'duplicate'.
# ============================================================


class MemoryResolveOrphanDuplicatesInput(BaseModel):
    """Scan (org, namespace) for orphaned duplicate rows and re-activate them.

    An orphan is a live active-head row with status='duplicate' whose
    duplicate_of is empty OR points at a memory that is no longer a live active
    head in this namespace. `dry_run=True` returns the candidates without
    writing anything.
    """

    org: str
    namespace: str
    # Max orphan rows to re-activate per call. Caller pages by re-running (the
    # op is idempotent — re-activated rows drop out of the scan).
    limit: int = Field(default=500, ge=1, le=5000)
    # True lists the orphan candidates without re-activating them.
    dry_run: bool = False


class MemoryResolveOrphanDuplicatesOutput(BaseModel):
    # Orphan duplicates the scan matched.
    candidates: int = 0
    # Rows re-emitted status='active' (0 under dry_run).
    reactivated: int = 0
    # Echo of the request's `dry_run`.
    dry_run: bool = False
    # memory_ids of the affected (candidate) rows.
    memory_ids: list[str] = Field(default_factory=list)
