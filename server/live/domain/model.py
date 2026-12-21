"""The live plane's typed values: a registration, its operations, one leg the broker runs
and what the leg answered.

A leg is one call to one upstream: a connected source's native search, a named operation
of a registered database, a re-read of one cited item. Its runner reads its `LegContext`
and answers an `EngineAnswer`, or raises `LegFailure` with a classified state; the broker
(`server.live.app.broker`) turns either into the leg's `LegResult`. Parameters, statements,
queries and items are never logged, traced or stored: their reprs leave them out.

No I/O: the broker, the engines and other planes import these types.
"""

from __future__ import annotations

import json
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast

from server.core.read_envelope import LegState

if TYPE_CHECKING:
    from server.core.upstream_budget import Declared
    from server.live.domain.sqltext import Lexed

CredentialMode = Literal["service", "connected", "obo", "none"]
CheckState = Literal["pending", "ready", "refused"]
# Whether a registration answers: its check state, or `stale` for a ready one whose last
# passing check is past its maximum age.
ServingState = Literal["ready", "pending", "refused", "stale"]
Engine = Literal["native", "clickhouse", "mapped", "promql", "postgres", "composite"]
LegKind = Literal["search", "op", "verify", "sql", "promql"]
OpKind = Literal["query", "get", "status", "search"]
ParamType = Literal[
    "string", "int", "float", "bool", "datetime", "duration", "enum", "array_string", "array_int"
]
type JsonValue = str | int | float | bool | None | list[JsonValue] | dict[str, JsonValue]

# A registration's name in its namespace.
NAME_PATTERN: Final = r"^[a-z][a-z0-9_-]{1,63}$"
# An operation's id in its spec.
OPERATION_PATTERN: Final = r"^[a-z][a-z0-9_]{1,63}$"
# The operation id an ad hoc statement is logged under on the target and audited under,
# which a spec may not give an operation.
ADHOC_OPERATION: Final = "adhoc"
# An unquoted identifier: a column or a login a fix statement may name as it is.
COLUMN_PATTERN: Final = r"^[A-Za-z_][A-Za-z0-9_]{0,127}$"
# A qualified table or view, `<db>.<table>`.
OBJECT_PATTERN: Final = r"^[A-Za-z_][A-Za-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_]{0,127}$"
# The tables and views one registration may read, at most: the stored lists, the checks
# that read them and a spec's card texts are sized for it.
# not a setting: a protocol bound, alike on every deployment
OBJECTS_MAX: Final = 256
# A qualified column, `<db>.<table>.<column>`.
VALUE_COLUMN_PATTERN: Final = (
    r"^[A-Za-z_][A-Za-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_]{0,127}$"
)

# The actor of what the live plane does outside any caller's token: a leg run for no
# caller, a re-check's verdict, a notice to a source's owners.
SYSTEM_ACTOR: Final = "system:live"

# The time a ClickHouse leg's runner gets between stopping its statement and the broker's
# outer cut, to send the statement's cancel: the leg's stop time is this, or half the time
# left when less, before the cut.
# not a setting: a protocol bound, alike on every deployment
CANCEL_WAIT_S: Final = 2.0


@dataclass(frozen=True, slots=True)
class Limits:
    """A registration's options; a spec may only narrow them."""

    # The most rows an operation's estimate may read before it is refused.
    estimate_max_rows: int = 1_000_000_000
    # The longest one leg of the registration may run.
    max_execution_s: float = 60.0
    # The widest time range one call may ask.
    max_range_s: float = 7 * 86_400.0
    # The finest step a series query may ask.
    min_step_s: float = 15.0
    max_points_per_series: int = 11_000
    max_series: int = 500
    # The registration's legs one process runs at once, never divided among processes:
    # the upstream budget and the target's own limits bound the deployment's load. One
    # checklist run also reads at most this many objects at once.
    max_in_flight: int = 4
    # Seconds a change of who may read the upstream may take to show in Loom: no cached
    # result older than this is served.
    permission_lag_s: float = 60.0

    @classmethod
    def of(cls, raw: Mapping[str, Any]) -> Limits:
        """The limits a stored `limits_json` object names; an unknown key is left out and a
        missing one takes its default."""
        return cls(**{f: raw[f] for f in cls.__dataclass_fields__ if f in raw})


@dataclass(frozen=True, slots=True)
class Registration:
    """A governed upstream a leg reads, as the broker sees it. The connection fields stay
    in the store row."""

    org: str
    namespace: str
    source_name: str
    source_id: str
    engine: Engine
    credential_mode: CredentialMode
    generation: int
    # A connected registration's owner subject.
    owner: str = ""
    limits: Limits = Limits()
    # The approved spec's digest; "" with none.
    active_spec: str = ""
    state: CheckState = "ready"
    # When every check last passed; None when none has.
    check_ok_at: datetime | None = None


# The time a store row reads for a moment that never happened (`toDateTime64(0, 3)`).
_NEVER = datetime(1970, 1, 1)
# The array and flag columns, as `SourceRow` holds them.
_ARRAYS = ("replica_hosts", "objects", "attested_objects", "value_columns")
_READ: Final[Mapping[str, Callable[[Any], Any]]] = {
    **dict.fromkeys(_ARRAYS, tuple),
    **dict.fromkeys(("deleted", "secure", "cluster_reads"), bool),
}


def _same(value: Any) -> Any:
    return value


def instant(value: datetime) -> datetime | None:
    """A stored time, or None for one that never happened."""
    return None if value.replace(tzinfo=None) == _NEVER else value


@dataclass(frozen=True, slots=True)
class SourceRow:
    """One stored version of a registration (`loom.live_sources`), every column as read.
    The credential stays sealed: only the engine that connects opens it."""

    org: str
    namespace: str
    source_name: str
    version: int
    deleted: bool
    # Stable across the registration's versions, until a remove.
    source_id: str
    engine: str
    credential_mode: str
    host: str
    port: int
    secure: bool
    database: str
    login: str
    credential_enc: str = field(repr=False)
    # Raised by each re-add, rotate and spec activation.
    generation: int
    replica_hosts: tuple[str, ...]
    objects: tuple[str, ...]
    objects_json: str
    attested_objects: tuple[str, ...]
    value_columns: tuple[str, ...]
    ad_hoc_sql: int
    ad_hoc_sql_by: str
    cluster_reads: bool
    required_filters_json: str
    limits_json: str
    engine_json: str
    active_spec: str
    pending_spec: str
    check_state: str
    checked_at: datetime
    check_ok_at: datetime
    check_items: str
    server_version: str
    agent: str
    user_id: str
    session_id: str
    actor: str
    source_class: str
    created_at: datetime
    updated_at: datetime

    @classmethod
    def of(cls, row: Mapping[str, Any]) -> SourceRow:
        """The row a store read answered (every column of the table)."""
        return cls(**{f: _READ.get(f, _same)(row[f]) for f in cls.__dataclass_fields__})

    def columns(self) -> dict[str, Any]:
        """Every column, as an insert writes it."""
        out = {f: getattr(self, f) for f in self.__dataclass_fields__}
        return out | {f: list(out[f]) for f in _ARRAYS}

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.org, self.namespace, self.source_name)

    @property
    def limits(self) -> Limits:
        return Limits.of(json.loads(self.limits_json or "{}"))

    @property
    def required_filters(self) -> dict[str, str]:
        """`{table: column}` every statement over the table must filter on."""
        filters: dict[str, str] = json.loads(self.required_filters_json or "{}")
        return filters

    def registration(self) -> Registration:
        return Registration(
            org=self.org,
            namespace=self.namespace,
            source_name=self.source_name,
            source_id=self.source_id,
            engine=cast(Engine, self.engine),
            credential_mode=cast(CredentialMode, self.credential_mode),
            generation=self.generation,
            limits=self.limits,
            active_spec=self.active_spec,
            state=cast(CheckState, self.check_state),
            check_ok_at=instant(self.check_ok_at),
        )


@dataclass(frozen=True, slots=True)
class Param:
    """One typed parameter of an operation."""

    name: str
    type: ParamType
    required: bool = False
    # Bounds of an int, float or duration (seconds).
    min: float | None = None
    max: float | None = None
    # Bounds of a string or of each string of an array.
    max_length: int | None = None
    # Matched whole.
    pattern: str | None = None
    # An enum's allowed values.
    values: tuple[str, ...] = ()
    # On the first datetime of a pair: the widest span between the two, in seconds.
    max_range_s: float | None = None
    # The other datetime of a range.
    pair: str | None = None
    # Narrowing it shrinks what the operation reads.
    narrows: bool = False
    # The parameter's text an agent reads.
    description: str = ""


@dataclass(frozen=True, slots=True)
class Operation:
    """One admin-approved operation of a registration's spec, as the broker sees it."""

    # OPERATION_PATTERN
    id: str
    kind: OpKind
    title: str
    description: str
    # Who may call it beyond the namespace's readers: role:<writer|admin> or subject:<s>;
    # empty admits every reader of the namespace.
    audience: tuple[str, ...] = ()
    # Seconds a result may be served from a process's cache; None or 0: never cached.
    cache_ttl_s: float | None = None
    tags: tuple[str, ...] = ()
    # What runs: one of {"sql": ...}, {"view": "<db>.<view>"} or {"endpoint": ...}.
    body: Mapping[str, str] = field(default_factory=dict, repr=False)
    params: tuple[Param, ...] = ()
    # The (name, type) of each column it answers, in order, as the target reports them.
    columns: tuple[tuple[str, str], ...] = ()
    # Values the golden check binds; admin-written, never logged.
    golden_params: Mapping[str, Any] = field(default_factory=dict, repr=False)
    # Seconds the newest rows may take to arrive upstream.
    ingestion_lag_s: float = 0.0
    # The most rows its estimate may read; None: the registration's bound.
    estimate_max_rows: int | None = None
    cluster_reads: bool = False


@dataclass(frozen=True, slots=True)
class Spec:
    """A registration's named operations, as approved by their digest."""

    digest: str
    namespace: str
    source_name: str
    operations: Mapping[str, Operation]
    # The registration card's text and each allowed table's: {"description", "cards"}.
    header: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class LiveItem:
    """An item-shaped hit of a leg."""

    # The upstream id.
    id: str
    title: str = field(repr=False)
    url: str | None = field(repr=False)
    # The source kind.
    kind: str
    # At most 200 characters.
    content: str = field(default="", repr=False)
    # "<namespace>/<source_name>/<id>"
    locator: str = ""


@dataclass(frozen=True, slots=True)
class ResultTable:
    """A leg's rows, normalised once as they were read."""

    columns: tuple[tuple[str, str], ...]
    rows: tuple[tuple[JsonValue, ...], ...] = field(repr=False)
    total: int
    total_exact: bool
    # The JSON length of each row.
    sizes: tuple[int, ...] = field(default=(), repr=False)
    rows_sha256: str = ""


@dataclass(frozen=True, slots=True)
class LegStats:
    elapsed_ms: int
    upstream_calls: int
    # None where the upstream reports no count.
    rows_read: int | None = None
    bytes_read: int | None = None
    remote_query_id: str = ""
    # Whether the statement stopped at the leg's deadline was proven stopped on the
    # upstream; None for a leg that sent no stop.
    cancel_confirmed: bool | None = None


@dataclass(frozen=True, slots=True)
class Estimate:
    """What an operation's statement would read, from the upstream's own estimate taken
    before it runs. The counts are None unless every table the estimate names is one an
    admin attested no row policy restricts: the estimate counts rows before any policy
    filters them."""

    rows: int | None
    marks: int | None
    parts: int | None
    # The most rows the call may read; a larger estimate refuses it.
    ceiling: int
    # False when the upstream gave no estimate: a source with no marks, or an engine or
    # operation kind that has none.
    estimable: bool
    counts_withheld: bool

    @classmethod
    def unestimated(cls, ceiling: int) -> Estimate:
        """The estimate of an engine or operation kind that has none."""
        return cls(
            rows=None,
            marks=None,
            parts=None,
            ceiling=ceiling,
            estimable=False,
            counts_withheld=False,
        )


@dataclass(frozen=True, slots=True)
class LegContext:
    """What a runner knows of its leg's run. Never the caller's token or reach."""

    org: str
    request_id: str
    # The leg's position in the legs the broker received.
    index: int
    # Monotonic: the runner stops its upstream call here.
    deadline: float
    # Monotonic: the broker's outer cut; a cancel the runner sends ends before it.
    request_deadline: float
    # The principal-set digest of the caller; "service" for Loom's own legs.
    principal: str
    # "" when no span is recorded.
    traceparent: str
    # Drawn by the broker for each attempt, so two upstream statements never share an id.
    nonce: str
    # 0, or 1 on the broker's one retry.
    attempt: int = 0

    def remaining_s(self) -> float:
        return max(0.0, self.deadline - time.monotonic())


@dataclass(frozen=True, slots=True)
class EngineAnswer:
    """What a runner answers for its leg."""

    items: tuple[LiveItem, ...] = field(default=(), repr=False)
    table: ResultTable | None = None
    bytes: int = 0
    # Items or rows dropped as outside the registration's declared scope.
    unplaceable: int = 0
    stats: LegStats | None = None
    # `partial` or `cut_off` at the engine's own bound; `refused` before a run.
    state: LegState = "searched"
    reason: str | None = None
    # Fixed words only: an error class and a declared identifier.
    detail: Mapping[str, str] = field(default_factory=dict)
    # When the upstream read the answer's data.
    as_of: datetime | None = None
    # What the statement would read, taken before it ran.
    estimate: Estimate | None = None
    # How to fix a refusal: the fixed keys of its reason (`outcomes`).
    rewrite: Mapping[str, Any] | None = None
    # As `LegFailure.breaker`: None lets the broker judge the answer by the one breaker
    # rule; False frees the breaker's probe whatever the state.
    breaker: bool | None = None

    @classmethod
    def unavailable(cls, reason: str) -> EngineAnswer:
        return cls(state="unavailable", reason=reason)

    @classmethod
    def skipped(cls, reason: str) -> EngineAnswer:
        return cls(state="skipped", reason=reason)

    @classmethod
    def refused(
        cls,
        reason: str,
        *,
        rewrite: Mapping[str, Any] | None = None,
        estimate: Estimate | None = None,
        stats: LegStats | None = None,
    ) -> EngineAnswer:
        return cls(state="refused", reason=reason, rewrite=rewrite, estimate=estimate, stats=stats)

    @classmethod
    def estimated(cls, estimate: Estimate, *, upstream_calls: int) -> EngineAnswer:
        """The answer of a call that asks only for its estimate: no rows. With
        `upstream_calls` 0 nothing reached the upstream, so the broker's breaker learns
        nothing from it."""
        return cls(estimate=estimate, stats=LegStats(elapsed_ms=0, upstream_calls=upstream_calls))


class LegFailure(Exception):
    """A runner's classified failure. The broker copies its state, reason, retry_after_s
    and detail onto the leg's result, and runs the leg once more when it is `transient`
    and time is left. `breaker=None` lets the broker judge the outcome by the one breaker
    rule (`outcomes.breaker_verdict`); False frees the breaker's probe whatever the
    state. `code`: the error code the upstream answered with, when it named one.
    `sent_before`: the statements the attempt sent before the one that failed, which the
    broker counts with it."""

    def __init__(
        self,
        state: LegState,
        reason: str | None,
        *,
        transient: bool = False,
        retry_after_s: float | None = None,
        breaker: bool | None = None,
        detail: Mapping[str, str] | None = None,
        code: int | None = None,
    ) -> None:
        super().__init__(state, reason)
        self.state: LegState = state
        self.reason = reason
        self.transient = transient
        self.retry_after_s = retry_after_s
        self.breaker = breaker
        self.detail: Mapping[str, str] = detail or {}
        self.code = code
        # The leg's estimate, set when its estimate statement answered before this failure:
        # the failed leg keeps it.
        self.estimate: Estimate | None = None
        self.sent_before = 0


class Runner(Protocol):
    def __call__(self, leg: Leg, ctx: LegContext, /) -> Awaitable[EngineAnswer]: ...


@dataclass(frozen=True, slots=True)
class Leg:
    """One call the broker runs."""

    # The call id, or live:<namespace>/<source> for a search leg.
    id: str
    registration: Registration
    kind: LegKind
    runner: Runner = field(repr=False)
    operation: Operation | None = None
    params: Mapping[str, Any] = field(default_factory=dict, repr=False)
    # Ad hoc statement text: digested, never logged.
    statement: str | None = field(default=None, repr=False)
    # The ad hoc statement as the guard's text rules passed it when the call resolved, so
    # the runner never reads the text again.
    lexed: Lexed | None = field(default=None, repr=False)
    # A search leg's query.
    query: str | None = field(default=None, repr=False)
    # The rows the call reads at most; None: the operation's own bound.
    max_rows: int | None = None
    # The call's columns in order; None: every declared one.
    fields: tuple[str, ...] | None = None
    # Named by the request: never dropped by selection.
    named: bool = False
    # The age in seconds of the oldest result the request accepts; 0 reads the upstream,
    # None asks nothing beyond the operation's own bound.
    max_age_s: float | None = None
    # The budget a native leg draws on, its source's credential and kind; "" draws on
    # the registration's own (`broker.budget_prefix`).
    credential_id: str = ""
    upstream: str = ""
    # Each method class's limit an admin declared for that budget
    # (`source_draw.declared_of`); {} draws at the documented rates.
    declared: Mapping[str, Declared] = field(default_factory=dict, repr=False)
    # The address of the one item a re-read leg reads, whatever its outcome; '' for any
    # other leg, whose hits name themselves (`LiveItem.locator`).
    locator: str = ""
    # Answer the call's estimate and read no data; never answered from or kept in the cache.
    estimate_only: bool = False


@dataclass(frozen=True, slots=True)
class LegResult:
    """What one leg did: its state and reason, and counts and digests, never a value
    outside `table` and `items`."""

    id: str
    namespace: str
    registration_id: str
    source_name: str
    engine: Engine
    # '' for a search leg; ADHOC_OPERATION for an ad hoc statement.
    operation_id: str
    credential_mode: CredentialMode
    state: LegState
    reason: str | None
    # Rows or items returned, and their bytes.
    rows: int
    bytes: int
    # One per item-shaped hit.
    locators: tuple[str, ...]
    params_digest: str = ""
    # The operation's or the statement's digest.
    digest: str = ""
    retry_after_s: float | None = None
    table: ResultTable | None = None
    items: tuple[LiveItem, ...] = field(default=(), repr=False)
    withheld: Mapping[str, int] = field(default_factory=dict)
    stats: LegStats | None = None
    # Answered from a cached result rather than the upstream.
    from_cache: bool = False
    # Fixed words; never in the audit row.
    detail: Mapping[str, str] = field(default_factory=dict)
    # When the upstream read the result's data; a cached result keeps its read's time.
    as_of: datetime | None = None
    estimate: Estimate | None = None
    # How to fix a refusal the runner answered.
    rewrite: Mapping[str, Any] | None = None
