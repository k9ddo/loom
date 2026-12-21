"""Cost plane — cost.summary over agent_cost_rollup_daily and the live agent_events tail."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Final, Literal, get_args

from pydantic import BaseModel, Field, field_validator, model_validator

from server.core.naming import declared_id
from server.operations.reply_shape import ReplyResume

# `memory_key` and `user_id` live only on loom.agent_events, not the MV grain —
# grouping or filtering by either switches cost.summary to a direct
# events-table scan (slower, but the only place those columns exist).
# `instance_label` and `build_commit` name
# the PROCESS that wrote the row — the deployment (`deploy:web:blue`) against
# every isolated bench server — which `traffic_class` (the class the request ran
# under) does not: a bench with a service-account token on a namespace that is not a
# bench is `production` by class and a bench by label. Events-scan only.
# `model` books each model an op called, an embedder included, its own spend: an op of
# two models counts in both rows. Events-scan only.
# `prompt_id`, `run_id` and `session_id` roll up a caller-declared turn (`x-loom-prompt-id`),
# the server's run and the identity tuple's session: each is the summary's only dimension,
# over at most `TURN_WINDOW_DAYS`. Events-scan only.
# `bot` is the bot a call ran as, `source` the registered source whose work a row
# records (a sync turn, a worker turn's calls), and `idp_group` each of the caller's
# identity-provider groups, by membership at read time: a call counts once in each of
# its caller's groups, so those rows overlap. Events-scan only.
GroupDim = Literal[
    "namespace",
    "agent",
    "day",
    "operation",
    "memory_key",
    "user_id",
    "model",
    "traffic_class",
    "instance_label",
    "build_commit",
    "prompt_id",
    "run_id",
    "session_id",
    "bot",
    "source",
    "idp_group",
]
GROUP_BY_VALUES: Final = get_args(GroupDim)
TURN_DIMS: Final = ("prompt_id", "run_id", "session_id")
TOP_OPS: Final = 10  # not a setting: the length of a turn row's op list, a wire bound
# not a setting: the turn scan's inclusive window in days, which the op's budget assumes
TURN_WINDOW_DAYS: Final = 31
# What a summary reads beside the ledger: `storage` and `index_memory` are per namespace,
# `compute` follows the grouping.
Measure = Literal["storage", "index_memory", "compute"]


def _default_group_by() -> list[GroupDim]:
    return ["operation"]


class CostSummaryInput(ReplyResume):
    """Cost rollup over a date window.

    Set `namespace=None` (or omit) to aggregate across all the org's
    namespaces — CFO-facing view. Use `group_by=["namespace"]` to keep
    the per-namespace breakdown in that case.
    """

    org: str
    namespace: str | None = None
    # Inclusive lower bound of the window, compared against each event's UTC day.
    from_date: date
    to_date: date = Field(..., description="Inclusive upper bound")
    group_by: list[GroupDim] = Field(
        default_factory=_default_group_by,
        description="Dimensions to GROUP BY. Defaults to operation-level rollup.",
        fail_fast=True,
    )
    agent: str | None = None
    # Only this op name (for example 'memory.ask'); None counts every op.
    operation: str | None = None
    # One end user only (forces an events scan); None or "-" = every user.
    user_id: str | None = None
    # One class only (production | interactive | bench | background);
    # forces an events scan like `user_id`.
    traffic_class: str | None = None
    # One launcher's processes (`deploy:web:blue`,
    # `iso:w6m1:7864`, …); forces an events scan like `user_id`.
    instance_label: str | None = None
    # Read the exact-prompt response cache's totals off the
    # ledger (`out_llm_cache_hits` / `out_llm_cache_saved_usd` on memory.ask
    # rows). Free on the events-scan path; on the roll-up path it is one
    # bounded statement over the window's memory.ask rows (the roll-up has no
    # args). Off, `cache_hits` / `cache_saved_usd` read 0 and nothing is read.
    include_cache: bool = True
    # Measures read beside the ledger sums: `storage` (bytes on disk) and `index_memory`
    # (loaded vector index bytes) on rows grouped by namespace alone or the ungrouped
    # total, `compute` (ClickHouse CPU seconds) on every row. Empty (default): none.
    measures: list[Measure] = Field(default_factory=list, max_length=3, fail_fast=True)

    @model_validator(mode="after")
    def _turn_dims_alone(self) -> CostSummaryInput:
        if not any(d in TURN_DIMS for d in self.group_by):
            return self
        if len(self.group_by) != 1:
            raise ValueError(
                "group_by: prompt_id, run_id and session_id roll up alone; "
                "send one of them as the only dimension"
            )
        if (self.to_date - self.from_date).days + 1 > TURN_WINDOW_DAYS:
            raise ValueError(
                f"group_by: prompt_id, run_id and session_id cover at most {TURN_WINDOW_DAYS} "
                "days; narrow from_date and to_date"
            )
        if self.measures:
            raise ValueError(
                "measures: a summary by prompt_id, run_id or session_id reads none; "
                "leave measures empty"
            )
        return self


class OpCount(BaseModel):
    op: str
    # Calls of `op` in the row's group.
    n: int


class CostSummaryRow(BaseModel):
    """One row of the result. Dimensions populated only when grouped by."""

    namespace: str | None = None
    agent: str | None = None
    day: date | None = None
    operation: str | None = None
    memory_key: str | None = None
    user_id: str | None = None
    # A model the ops called, LLM or embedder, with its own cost and tokens ('' = ops that
    # called no model). Events-scan only.
    model: str | None = None
    # Production | interactive | bench | background ('' when unrecorded). Events-scan only.
    traffic_class: str | None = None
    # The writing process's launcher label and build ('' when unrecorded).
    # Events-scan only.
    instance_label: str | None = None
    build_commit: str | None = None
    # The bot the calls ran as ('' when none was recorded). Events-scan only.
    bot: str | None = None
    # The source id the rows record work for ('' for work of no source), and its name, a
    # removed source's included ('' when the registry no longer holds the id, or the
    # source lives outside what the caller reads). Events-scan only.
    source: str | None = None
    source_name: str | None = None
    # An identity-provider group of the callers, `group:<id>` ('' for a caller in none).
    # Events-scan only.
    idp_group: str | None = None
    ops: int
    errors: int
    tokens: int
    embed_tokens: int
    cost_usd: float
    latency_p50_ms: float
    latency_p95_ms: float
    latency_p99_ms: float
    # Response-cache hits and the dollars they did not spend
    # on this row's asks. Events-scan only (the roll-up carries no args); 0
    # on roll-up rows — read the totals instead.
    cache_hits: int = 0
    cache_saved_usd: float = 0.0
    # Estimated tokens of what these ops handed back to the agent (UTF-8 bytes / 4 by
    # content class). Events-scan only; null on roll-up rows. Rows an older build wrote
    # count characters / 4 (`build_commit` tells them apart).
    response_tokens: int | None = None
    # How `response_tokens` is counted: an estimate, never a provider's token count.
    response_tokens_basis: Literal["estimated_bytes_by_class"] = "estimated_bytes_by_class"
    # Ops in this row that called a model with no price for that kind of call (completion
    # or embedding): `cost_usd` holds $0 for those calls, or the other kind's rate for a
    # model priced only as that kind. Grouped by `model`, the ops whose calls of that model
    # had none. A marked request counts only for a platform admin. Rows written by builds
    # that do not count them read 0.
    unpriced_ops: int = 0
    # The turn, run or session of a row grouped by one; '' is the undeclared group: rows
    # written with no id, an older build's among them.
    prompt_id: str | None = None
    run_id: str | None = None
    session_id: str | None = None
    # When the group's first call started (its end less its latency). Turn rows only, as
    # every field below.
    started_at: datetime | None = None
    # The group's request rows; `ops` also counts its worker rows.
    calls: int | None = None
    # Its search and fetch calls that returned no item or abstained.
    calls_empty: int | None = None
    # Over the group's calls, Loom time (latency less the waits on model providers and
    # live sources) and those waits, in ms. A worker row records no wait, so it counts in
    # neither.
    loom_ms: int | None = None
    provider_wait_ms: int | None = None
    # From the start of the group's first call to the end of its first search or fetch
    # call that returned at least one item: a trend figure. Null when none did, and on the
    # undeclared group.
    first_evidence_ms: int | None = None
    # The group's ten most frequent ops, most calls first, ties by name.
    top_ops: list[OpCount] | None = None
    # With `measures`: the namespace's bytes on disk and its ready vector indexes' loaded
    # bytes (on a row grouped by namespace alone, or the ungrouped total), the ClickHouse
    # CPU seconds of the row's calls and turns, and their cost at the deployment's unit
    # prices (null when no measure the row holds has a price).
    storage_bytes: int | None = None
    index_memory_bytes: int | None = None
    compute_cpu_s: float | None = None
    estimated_cost_usd: float | None = None


class CostSummaryOutput(BaseModel):
    # One row per distinct value of the `group_by` dimensions, most ops first (by turn, run
    # or session, the undeclared group first, then the most recently started), at most
    # 5,000; empty when the caller can read no namespace in the org.
    rows: list[CostSummaryRow]
    # Sum of `ops` over the returned rows; grouped by `model`, each op counts once, under
    # its costliest model; grouped by `idp_group`, each op counts once over the scope.
    total_ops: int
    # Sum of `errors` (ops that failed) over the returned rows; grouped by `model` or
    # `idp_group`, each failed op counts once, as in `total_ops`.
    total_errors: int
    # Sum of `unpriced_ops` over the returned rows; grouped by `model` or `idp_group`, each
    # op counts once, as in `total_ops`. Above 0, `total_cost_usd` leaves out the price of
    # those ops' calls.
    total_unpriced_ops: int = 0
    # Sum of the upstream provider spend (`upstream_cost_usd`) over the returned rows, in
    # USD; grouped by `idp_group`, the scope's spend with each op counted once.
    total_cost_usd: float
    # Exact-prompt response cache over the window —
    # LLM calls served from the table and the price-table dollars they did
    # not spend. `total_cost_usd` is what WAS spent; the two never overlap.
    cache_hits: int = 0
    # USD the response-cache hits did not spend, rounded to 6 places; 0 when `include_cache`
    # is off or the filter excludes `memory.ask`.
    cache_saved_usd: float = 0.0
    # The `group_by` values this build accepts: a client offers a value only when listed, so
    # an answer without the field, from a build that lists none, offers none.
    group_by_values: list[str] = Field(default_factory=list)
    # With `measures`: the scope's bytes on disk (null when `storage` was not read).
    total_storage_bytes: int | None = None
    # The scope's loaded vector index bytes (null when `index_memory` was not read).
    total_index_memory_bytes: int | None = None
    # The scope's ClickHouse CPU seconds, each call counted once whatever the grouping
    # (null when `compute` was not read).
    total_compute_cpu_s: float | None = None
    # The totals' cost at the deployment's unit prices; null when no measure read has a
    # price.
    total_estimated_cost_usd: float | None = None
    # True when a measure read has a unit price: every `estimated_cost_usd` is an estimate
    # at those prices.
    estimated: bool = False
    # The first day of the window the query log holds on every replica; compute before it
    # is not counted. Null when `compute` was not read or the log holds no day of it.
    compute_from: date | None = None


# namespace=None returns an org-wide rollup across every namespace in the org.
class BudgetStatusInput(ReplyResume):
    org: str
    namespace: str | None = None
    # Named end user's daily budget within namespace; omitted returns namespace totals.
    user_id: str | None = None


class BudgetStatusOutput(BaseModel):
    namespace: str
    # The selected logical end user, or None for namespace and org totals.
    user_id: str | None = None
    # Upstream spend in USD over the current hour and the 24 before it (org-wide: the last
    # 24 hours); user mode returns null unless the caller is a platform admin without
    # namespace-role restrictions.
    spent_24h_usd: float | None
    # Effective namespace or named-user cap: namespace override, else server default.
    # 0.0 means uncapped; org-wide rollups are always uncapped.
    cap_usd: float
    # `namespace` / `global` for namespace caps, `namespace_user` / `global_user`
    # for user caps, `uncapped` when disabled, or `org` for an org-wide rollup.
    cap_source: Literal["namespace", "global", "namespace_user", "global_user", "uncapped", "org"]
    # True when real spend reaches the selected cap, even if withheld; false org-wide.
    over_cap: bool
    # In user mode, namespace spend can independently prevent new work.
    namespace_over_cap: bool | None = None
    # Fraction spent, clamped to 0..1; null when uncapped or user spend is withheld.
    pct_of_cap: float | None = None
    namespaces_with_spend: int = 0  # org-wide mode only
    # True when an op in the window called a model with no price, so the spend leaves out
    # the price of those calls and a cap compares priced spend only. A marked request
    # counts only for a platform admin. Rows from builds that do not count unpriced calls
    # never set it.
    partial: bool = False
    # Those ops; null when user spend is withheld.
    unpriced_ops: int | None = 0


class TurnUsage(BaseModel):
    """One assistant turn's raw usage counters, as the transcript carries
    them. `input_tokens` is the uncached share; cache reads and writes are
    separate, and writes are split by TTL because they price differently."""

    message_id: str = Field(min_length=1, max_length=128)
    model: str = Field(min_length=1, max_length=128)
    input_tokens: int = Field(default=0, ge=0, le=100_000_000)
    cache_read_tokens: int = Field(default=0, ge=0, le=100_000_000)
    cache_creation_5m_tokens: int = Field(default=0, ge=0, le=100_000_000)
    cache_creation_1h_tokens: int = Field(default=0, ge=0, le=100_000_000)
    output_tokens: int = Field(default=0, ge=0, le=100_000_000)
    # ISO-8601 time of the turn (the transcript's timestamp). Empty or not a
    # time: the time this message_id is recorded with, else now.
    turn_at: str = Field(default="", max_length=40)
    # The prompt this turn answered, as the client's Loom calls of the same turn declare it
    # (`x-loom-prompt-id`), so the turn joins `cost.summary` grouped by `prompt_id`. A
    # malformed id is stored as '', never refused.
    prompt_id: str = ""
    # Reasoning tokens the provider reported, already counted in `output_tokens`. A count
    # above `output_tokens` is stored as 0 and counted in `reasoning_dropped`.
    reasoning_tokens: int = Field(default=0, ge=0, le=100_000_000)

    @field_validator("prompt_id", mode="before")
    @classmethod
    def _drop_malformed(cls, value: Any) -> str:
        # The rule a Loom call's own prompt id passes, so a turn and its calls keep or
        # drop one id alike.
        return declared_id(value)


class CostRecordTurnsInput(BaseModel):
    """The coding agent's own spend for one session, a batch of turns per
    call. Posted by the plugin's Stop hook from the transcript tail; the
    server prices each turn and writes
    loom.agent_turn_usage, ReplacingMergeTree on (session, message_id) so a
    turn re-sent on the next Stop overwrites itself."""

    org: str
    namespace: str
    agent: str = "-"
    user_id: str = "-"
    session_id: str = Field(min_length=1, max_length=128)
    consumer: str = Field(default="", max_length=64)
    # The turns to record, 1 to 200 per call; a turn re-sent with the same `message_id`
    # replaces its earlier row.
    turns: list[TurnUsage] = Field(min_length=1, max_length=200)


class CostRecordTurnsOutput(BaseModel):
    # Turns written to the ledger; 0 when the write failed (the call still succeeds).
    recorded: int
    # Turns whose model the price table knows; 0 when the write failed.
    priced: int
    # Models the price table does not know: their rows carry cost_usd=0 and
    # priced=false; add them to PRICE_PER_1K_TOKENS rather than trusting $0.
    unpriced_models: list[str] = Field(default_factory=list)
    # Total price of the priced turns in this batch, in USD, rounded to 6 places.
    cost_usd: float = 0.0
    # Turns dated over 5 s after the server's clock: the client's clock runs
    # ahead, so a run's cost window may place them late. They are stored as
    # sent. The plugins post fire-and-forget and do not read this.
    turns_dated_ahead: int = 0
    # Turns that posted more `reasoning_tokens` than `output_tokens`, which hold them: each
    # is stored with `reasoning_tokens` 0 and its other counters as sent.
    reasoning_dropped: int = 0


# `prompt_id` groups the turns by the prompt their client declared: '' is the undeclared group.
AgentGroupDim = Literal["namespace", "agent", "day", "model", "consumer", "session_id", "prompt_id"]


class CostAgentSummaryInput(ReplyResume):
    """The coding agent's own spend (loom.agent_turn_usage)
    over a date window — the series `cost.summary` does not cover, which
    prices what LOOM spends upstream. `namespace=None` aggregates the
    caller's accessible namespaces. Default grouping is by model, the
    dimension the price depends on."""

    org: str
    namespace: str | None = None
    # Inclusive lower bound of the window, compared against each turn's UTC day.
    from_date: date
    to_date: date = Field(..., description="Inclusive upper bound")
    group_by: list[AgentGroupDim] = Field(
        default=["model"],
        description="Dimensions to GROUP BY. Defaults to a per-model rollup.",
        fail_fast=True,
    )
    agent: str | None = None
    consumer: str | None = None


class CostAgentSummaryRow(BaseModel):
    namespace: str | None = None
    agent: str | None = None
    day: date | None = None
    model: str | None = None
    consumer: str | None = None
    session_id: str | None = None
    # The prompt of a row grouped by `prompt_id`; '' is the undeclared group: turns posted
    # with no id, or to a server that did not store one.
    prompt_id: str | None = None
    turns: int
    sessions: int
    input_tokens: int
    cache_read_tokens: int
    cache_write_tokens: int
    output_tokens: int
    # The reasoning tokens inside `output_tokens`; 0 where the client reported none.
    reasoning_tokens: int = 0
    cost_usd: float
    # turns whose model the price table did not know: their cost is $0 here,
    # and the honest number is "unknown", not "free"
    unpriced_turns: int


class CostAgentSummaryOutput(BaseModel):
    # One row per distinct value of the `group_by` dimensions, highest cost first, at most
    # 5,000; empty when the caller can read no namespace in the org.
    rows: list[CostAgentSummaryRow]
    # Sum of `turns` over the returned rows.
    total_turns: int
    # Distinct sessions: the sum over rows when grouped by `session_id`, else the largest
    # row's count (a lower bound when a session spans several rows).
    total_sessions: int
    # Sum of `cost_usd` over the returned rows, in USD; unpriced turns count as 0.
    total_cost_usd: float
    # Turns whose model the price table did not know, summed over the returned rows.
    unpriced_turns: int
