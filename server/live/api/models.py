"""`live.query`: a batch of calls to the approved operations of a namespace's live
sources, each named `<namespace>/<live source>/<operation>` as a catalogue hit shows it,
run in parallel and answered in request order, each with its own status."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Final, Literal, Self

from pydantic import (
    BaseModel,
    Field,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    StringConstraints,
    model_validator,
)

from server.core.content_tag import CONTENT
from server.core.input_bounds import ClosedModel
from server.core.read_envelope import Cut, Envelope
from server.live.domain.formats import Format
from server.operations.base import MCP_HIDDEN
from server.operations.reply_shape import ReplyChars

# A parameter's value as JSON carries it: strict, so the text "10" never reaches an int
# parameter as 10, and is refused naming the parameter.
_ParamValue = StrictStr | StrictInt | StrictFloat | StrictBool | None
_ParamName = Annotated[str, Field(max_length=64)]

# not a setting: the most calls the wire takes, the maximum of `live_query_max_calls`
CALLS_WIRE_MAX = 256
# not a setting: the longest ad hoc statement the wire takes
SQL_WIRE_MAX = 65_536
# The refusal of a call that names neither an operation nor a live source with a
# statement, or both.
CALL_SHAPE = "Send op, or source with sql."
# not a setting: the longest deadline the wire takes, the maximum of
# `live_query_deadline_max_s`
DEADLINE_MS_WIRE_MAX = 600_000
# not a setting: the longest handle life the wire takes, the maximum of `live_handle_ttl_s`
HANDLE_TTL_S_WIRE_MAX = 86_400
# not a setting: the rows one page read answers at most, the wire's bound
PAGE_LIMIT_MAX: Final = 10_000
# not a setting: the rows a page read answers when it sends no limit, the wire's default
PAGE_LIMIT_DEFAULT: Final = 1_000
# not a setting: the furthest row a page read may start at, JSON's exact-integer range;
# the end of its window still binds as a UInt64
OFFSET_WIRE_MAX: Final = 2**53 - 1
# A handle id: `lh_`, its expiry in base 36 and 32 random hex.
HANDLE_ID_PATTERN: Final = r"^lh_([0-9a-z]{1,10})_[0-9a-f]{32}$"
_HandleId = Annotated[str, StringConstraints(pattern=HANDLE_ID_PATTERN)]
# The fields only a page read takes, and those only a run of calls takes.
_PAGE_FIELDS: Final = ("offset", "limit", "format")
_CALL_FIELDS: Final = ("handle_ttl_s", "deadline_ms", "max_age_s")

CallStatus = Literal[
    "ok", "partial", "cut_off", "rate_limited", "refused", "unavailable", "not_found", "skipped"
]


class LiveCallIn(ClosedModel):
    """One call: an approved operation, or one ad hoc statement on a live source.

    A statement runs only on a live source whose admin turned ad hoc SQL on."""

    # A label echoed on the call's answer; c<position> when unset.
    id: Annotated[str, Field(max_length=64)] | None = None
    # The operation as a catalogue hit shows it: <namespace>/<live source>/<operation>.
    op: Annotated[str, Field(min_length=5, max_length=256)] | None = None
    # The live source an ad hoc statement runs on: <namespace>/<live source>.
    source: Annotated[str, Field(min_length=3, max_length=256)] | None = None
    # One read-only statement (SELECT, WITH, DESCRIBE, SHOW or EXPLAIN ESTIMATE) over the
    # source's tables, with its values written in, sent with `source` instead of `op`.
    sql: Annotated[str, Field(min_length=1, max_length=SQL_WIRE_MAX)] | None = None
    # The operation's typed parameters, checked against its declaration: a JSON number for
    # an int, a time as now, now-1h or ISO 8601 with Z or an offset.
    params: dict[
        _ParamName,
        _ParamValue | Annotated[list[_ParamValue], Field(max_length=1000, fail_fast=True)],
    ] = Field(default_factory=dict, max_length=64, fail_fast=True)
    # The columns to return, in this order; every declared column when unset.
    fields: list[Annotated[str, Field(max_length=256)]] | None = Field(
        default=None, max_length=256, fail_fast=True
    )
    # Answer only what the call would read, its estimate, and read no data; default false.
    estimate_only: bool = False
    # The most rows to return; Loom reads one more to tell whether more exist. Every row
    # up to live_result_max_bytes when unset.
    max_rows: int | None = Field(default=None, ge=1)
    # How the rows are written: objects (the default, one object per row), table (one
    # array per row, the columns every row shares in constants) or csv (one text).
    format: Format = "objects"

    @property
    def address(self) -> str:
        """What the call names: its operation, or an ad hoc call's live source."""
        return self.op or self.source or ""

    @model_validator(mode="after")
    def _one_target(self) -> LiveCallIn:
        sent = (self.op is not None, self.source is not None, self.sql is not None)
        if sent not in ((True, False, False), (False, True, True)):
            raise ValueError(CALL_SHAPE)
        return self


class LiveQueryInput(ReplyChars):
    org: str
    # The calls, run in parallel; at most live_query_max_calls. Not with handle.
    calls: list[LiveCallIn] | None = Field(
        default=None, min_length=1, max_length=CALLS_WIRE_MAX, fail_fast=True
    )
    # Read a page of an earlier call's stored result, as its cut's next names it, instead
    # of running calls.
    handle: _HandleId | None = None
    # The page's first row in the stored result, 0 when unset; with handle only.
    offset: int = Field(default=0, ge=0, le=OFFSET_WIRE_MAX)
    # The page's rows at most, 1000 when unset; with handle only.
    limit: int = Field(default=PAGE_LIMIT_DEFAULT, ge=1, le=PAGE_LIMIT_MAX)
    # How the page's rows are written, as a call's format; with handle only.
    format: Format = "objects"
    # Seconds a result this request stores stays readable, with calls only;
    # live_handle_ttl_s when unset, and never longer.
    handle_ttl_s: int | None = Field(
        default=None, ge=60, le=HANDLE_TTL_S_WIRE_MAX, json_schema_extra=MCP_HIDDEN
    )
    # Most milliseconds the request waits for its calls, with calls only;
    # live_query_deadline_s when unset, and at most live_query_deadline_max_s.
    deadline_ms: int | None = Field(
        default=None, ge=1, le=DEADLINE_MS_WIRE_MAX, json_schema_extra=MCP_HIDDEN
    )
    # The oldest cached result, in seconds, a call may be answered from, with calls only;
    # 0 reads the upstream. Unset: the operation's own cache time.
    max_age_s: float | None = Field(default=None, ge=0, json_schema_extra=MCP_HIDDEN)

    @model_validator(mode="after")
    def _calls_or_handle(self) -> Self:
        if (self.calls is None) == (self.handle is None):
            raise ValueError("send exactly one of calls and handle")
        sent = self.model_fields_set
        wrong = _CALL_FIELDS if self.handle is not None else _PAGE_FIELDS
        if extra := [f for f in wrong if f in sent]:
            kind = "calls" if self.handle is not None else "handle"
            raise ValueError(f"{', '.join(extra)} goes only with {kind}")
        return self


class LiveCallSource(BaseModel):
    """The live source a call read."""

    namespace: str
    name: str
    engine: str
    credential_mode: str
    mode: Literal["live"] = "live"


class LiveCallStats(BaseModel):
    """What a call cost."""

    elapsed_ms: int
    # Statements or requests sent upstream; 0 for a cached answer.
    upstream_calls: int
    # Rows and bytes the upstream read, where it reports them; a ClickHouse source
    # reports neither.
    rows_read: int | None = None
    bytes_read: int | None = None
    # For a statement stopped at its deadline: whether the source confirmed it stopped.
    cancel_confirmed: bool | None = None


class LiveCallEstimate(BaseModel):
    """What a call would read, estimated by the source before it runs."""

    # Rows, marks and parts the statement would read; null unless every table it reads is
    # attested to have no row policy.
    rows: int | None = None
    marks: int | None = None
    parts: int | None = None
    # The most rows the call may read; a larger estimate refuses it.
    ceiling: int
    # False when the source gave no estimate: a table with no marks, or an operation kind
    # that has none.
    estimable: bool
    # The counts are withheld because a table read is not attested.
    counts_withheld: bool = False


class LiveHandleRef(BaseModel):
    """Where the rest of a cut result is stored, readable by the caller alone until
    `expires_at`: `cut.next` pages it."""

    id: str
    expires_at: datetime
    # Bytes of row JSON stored.
    bytes: int
    # Every row of the result, or, when the read stopped at a bound, at least this many.
    rows_total: int | None = None
    rows_total_at_least: int | None = None


class LiveReceipt(BaseModel):
    """What identifies a call's full result, however much of it the reply carries: a
    chart or a citation names `digest`."""

    # The sha256 of the operation address, the parameters' digest, the columns and every
    # row read, in order.
    digest: str
    # The operation address.
    op: str
    # The parameters as bound, relative times resolved.
    params: dict[str, Any]
    # The digest of `params`.
    params_digest: str
    # The rows the digest covers.
    rows: int


class LiveCallResult(BaseModel):
    """One call's answer, in the request's order."""

    id: str
    # The address the call named, as it was sent: the operation's, or an ad hoc call's
    # live source.
    op: str
    # None when the address names nothing the caller can read.
    source: LiveCallSource | None = None
    status: CallStatus
    # Why the call did not answer ok: a fixed reason.
    reason: str | None = None
    # Seconds to wait before asking again (rate_limited, breaker_open).
    retry_after_s: float | None = None
    # The (name, type) of each column of the result, in order.
    columns: Annotated[list[tuple[str, str]] | None, CONTENT] = None
    # The rows the reply carries, in the call's format: one object per row (objects), one
    # array per row without the columns in constants (table), or one csv text.
    rows: list[Any] | str | None = None
    # A table's columns whose value every row shares, by name: put back at their places
    # in `columns`, they rebuild each row.
    constants: Annotated[dict[str, Any] | None, CONTENT] = None
    # Rows the reply carries.
    row_count: int = 0
    # Every row the operation answered, when the read ended.
    rows_total: int | None = None
    # Reading stopped at a bound before the last row: at least this many in all.
    rows_total_at_least: int | None = None
    # The reply carries fewer rows than the operation answered.
    truncated: bool = False
    # Where the rows were cut: `next` reads the rest from the handle.
    cut: Cut | None = None
    # The stored rest of a result cut to the reply budget.
    handle: LiveHandleRef | None = None
    # When the live source read the rows.
    as_of: datetime | None = None
    # Rows up to this time have all arrived at the source; later ones may still come.
    complete_through: datetime | None = None
    # The window ends after `complete_through`, so a later call may answer more rows.
    provisional: bool = False
    stats: LiveCallStats | None = None
    # What the call would read, estimated before it ran.
    estimate: LiveCallEstimate | None = None
    # A fixed hint for an answered call that read no rows over a time window.
    hint: str | None = None
    # The digest of the operation and its bound parameters.
    operation_digest: str | None = None
    # An ad hoc call's: the digest of its statement, whitespace collapsed.
    statement_digest: str | None = None
    # The call ran a statement the caller wrote, not an approved operation.
    generated: bool = False
    # How to fix a refusal: fixed keys per reason, and a `text` sentence for a person.
    rewrite: dict[str, Any] | None = None
    # What identifies the full result, in any format and however much of it is carried.
    receipt: LiveReceipt | None = None


class LiveQueryOutput(Envelope):
    # The request's id, which every statement's query id and log comment carry.
    request_id: str
    # Each call's answer, in the request's order.
    calls: list[LiveCallResult]
