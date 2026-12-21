"""The ClickHouse runners: one approved operation's statement on the registration's host,
or one ad hoc statement that passed the guard, and the helpers every statement of a live
call builds its id, settings and headers with.

A `query` or `search` operation's statement, and an ad hoc query once its plan passed, is
estimated first (`EXPLAIN ESTIMATE`, with the run's parameters and settings): an estimate
over the ceiling refuses the call, and the statement never runs. A statement's answer is read raw
(`JSONCompactEachRowWithNamesAndTypes`) and parsed line by line on the event loop, so a
slow or hanging target holds only its own task, never a thread Loom's own ClickHouse reads
need. Nothing is answered until the read ends cleanly or Loom stops it at a bound: an
error after some rows is still the leg's failure. At the leg's deadline the statement is
killed by its query id while its response is still open, and only then closed, so the
kill's answer proves whether it stopped.

The target sees, per statement, a query id that names the request, the call and the
attempt, a `log_comment` that names the operation, and a `quota_key` that is a keyed
hash of the principal set; the parameter values go to it bound, never in the text.
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import math
import re
import time
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Any, Final, Literal, NoReturn

from clickhouse_connect.driver.exceptions import ProgrammingError

from server.clients import upstream_draw
from server.core import upstream_budget
from server.core.background import TaskSet, create_deferred_task, retrieve_task
from server.core.ch_errors import error_code, error_name, is_transient_network_error
from server.core.datetimes import utc_now
from server.core.secrets_at_rest import unseal
from server.core.single_flight import SingleFlight
from server.live.app import broker, registrations
from server.live.app.registrations import Pinned
from server.live.domain import checks, digests, guard, jsonrows, outcomes, schema_text, sqltext
from server.live.domain.guard import GuardPass, GuardRefusal
from server.live.domain.model import (
    ADHOC_OPERATION,
    CANCEL_WAIT_S,
    EngineAnswer,
    Estimate,
    JsonValue,
    Leg,
    LegContext,
    LegFailure,
    LegStats,
    Limits,
    Operation,
    SourceRow,
)
from server.live.domain.spec import statement_of, window_of
from server.live.store import remote_clickhouse
from server.live.store.remote_clickhouse import CREDENTIAL_PURPOSE
from server.observability import metrics
from server.settings import settings

log = logging.getLogger(__name__)

# not a setting: the clients one process keeps, one per source, generation and host
CLIENTS_MAX: Final = 256
# A statement's wait for the target's next bytes beyond the registration's longest leg.
# not a setting: a protocol bound, alike on every deployment
_READ_SLACK_S: Final = 10.0
# The body read after the first line that is no row, for the error code in it.
# not a setting: a protocol bound, alike on every deployment
TRAILER_MAX_BYTES: Final = 4096
_FORMAT: Final = "JSONCompactEachRowWithNamesAndTypes"
_CODE: Final = re.compile(rb"Code: (\d+)")
# The UTF-8 bytes of plan text one ad hoc statement's guard reads at most; a larger plan
# is refused as too complex.
# not a setting: a protocol bound, alike on every deployment
GUARD_TREE_MAX_BYTES: Final = 4 * 1024 * 1024
# The statement that reads the target's plan of an ad hoc query, and where a syntax
# error says it stopped in the target's error text.
_GUARD_PREFIX: Final = "EXPLAIN QUERY TREE "
_POSITION: Final = re.compile(r"position (\d+)")
# A quoted name in a driver error, matched against the source's declared names only.
_QUOTED: Final = re.compile(r"'([^'\n]{1,256})'|`([^`\n]{1,256})`")
# The operation kinds read by key, whose statements are not estimated.
_UNESTIMATED: Final = frozenset({"get", "status"})
# The parameters an estimate refusal names, at most.
# not a setting: a protocol bound, alike on every deployment
_NARROWING_MAX: Final = 8
KILL_SQL: Final = "KILL QUERY WHERE query_id = {qid:String} SYNC"
# The least time a kill is sent with before the broker's cut.
# not a setting: a protocol bound, alike on every deployment
_KILL_MIN_S: Final = 0.05

_WIDE_INTS: Final = frozenset({"Int64", "UInt64", "Int128", "UInt128", "Int256", "UInt256"})
_FLOATS: Final = frozenset({"Float32", "Float64", "BFloat16"})
# Sent as JSON text with `date_time_output_format = 'iso'`: kept as the server wrote it.
_TEXTS: Final = frozenset(
    {
        "String",
        "FixedString",
        "UUID",
        "IPv4",
        "IPv6",
        "Enum8",
        "Enum16",
        "Date",
        "Date32",
        "DateTime",
        "DateTime64",
        "Time",
        "Time64",
    }
)


# ---- the statement helpers


def statement_id(ctx: LegContext, part: str) -> str:
    """The query id of one statement of a leg: `part` is `run`, `estimate`, `guard` or
    `kill`. The request id may repeat (an SDK sends one id on every retry), so the
    attempt's nonce keeps the id unique on the target, which refuses a second running
    statement with the same id."""
    return f"loom_{ctx.request_id}_{ctx.nonce}_{ctx.index}_{ctx.attempt}_{part}"


def log_comment_of(request_id: str, op_address: str, principal: str) -> str:
    """The `log_comment` a statement carries into the target's query log."""
    return json.dumps(
        {
            "loom_request": request_id,
            "op": op_address,
            "principal": digests.principal_tag(principal, secret=settings.jwt_secret),
        },
        separators=(",", ":"),
    )


def _op_id(op: Operation | None) -> str:
    """The operation id a statement is logged under: `op`'s, or an ad hoc statement's."""
    return op.id if op is not None else ADHOC_OPERATION


def statement_settings(
    row: SourceRow, ctx: LegContext, stop: float, part: str, *, op: str
) -> dict[str, Any]:
    """What a statement of operation `op` sends as its settings: `max_execution_time` in
    whole seconds to `stop` (monotonic), at least 1 and at most the registration's
    longest leg; its `log_comment`; every DateTime as UTC ISO 8601 with `Z`; the admission
    wait to `stop` on a server that has the setting; and the query id and quota key,
    which the client sends as URL parameters, where ClickHouse reads them."""
    left = stop - time.monotonic()
    sent: dict[str, Any] = {
        "max_execution_time": max(1, min(math.floor(left), math.floor(row.limits.max_execution_s))),
        "log_comment": log_comment_of(
            ctx.request_id, f"{row.namespace}/{row.source_name}/{op}", ctx.principal
        ),
        "date_time_output_format": "iso",
    }
    if "workload_admission_timeout_ms" in checks.sent_settings_for(row.server_version):
        sent["workload_admission_timeout_ms"] = max(1, math.floor(left * 1000))
    sent["query_id"] = statement_id(ctx, part)
    sent["quota_key"] = digests.principal_tag(ctx.principal, secret=settings.jwt_secret)
    return sent


def statement_headers(ctx: LegContext) -> dict[str, str]:
    """The trace context a statement sends as an HTTP header, when a span records."""
    return {"traceparent": ctx.traceparent} if ctx.traceparent else {}


# ---- clients


@dataclass(slots=True)
class _Held:
    client: Any
    loop: asyncio.AbstractEventLoop
    # The blocks reading through the client now; a retired client closes after the last.
    users: int = 0
    retired: bool = False
    # Built for a caller of an older generation than one held: kept by no one but its
    # users, and retired after the last.
    stale: bool = False


_Key = tuple[str, str, int, str, str]


class _Clients:
    """One long-lived client per (org, source id, generation, host, pinned address), so
    no client is built per principal or per call: the quota key rides each statement.
    At most `CLIENTS_MAX`, the least recently used evicted. A client of the same source
    with an older generation, or of the same host at another address, is retired when a
    newer one is built, and one built for an older generation than one held serves only
    the callers that asked for it. A retired or evicted client closes once no block reads
    through it. Building is shared per key, and a failed build is not kept."""

    def __init__(self, max_clients: int = CLIENTS_MAX) -> None:
        self._held: OrderedDict[_Key, _Held] = OrderedDict()
        self._building: SingleFlight[_Key, _Held] = SingleFlight()
        self._closing = TaskSet()
        self._max = max_clients

    async def get(self, row: SourceRow, pinned: Pinned) -> _Held:
        """The key's client with one more user, counted in the step that finds it live:
        one retired while its build was awaited is built again, so `release` never
        meets a client that closed under its user."""
        key = (row.org, row.source_id, row.generation, pinned.host, pinned.address)
        while True:
            held = self._held.get(key)
            if held is not None and held.loop is asyncio.get_running_loop():
                self._held.move_to_end(key)
            else:
                build = functools.partial(self._build, key, row, pinned)
                held = await self._building.run(key, build)
            if not held.retired:
                held.users += 1
                return held

    async def _build(self, key: _Key, row: SourceRow, pinned: Pinned) -> _Held:
        password = unseal(CREDENTIAL_PURPOSE, row.credential_enc)
        if not password:
            raise LegFailure("unavailable", "registration_refused", breaker=False)
        client = await remote_clickhouse.client(
            {
                "host": pinned.host,
                "port": row.port,
                "secure": row.secure,
                "database": row.database,
                "login": row.login,
            },
            password=password,
            address=pinned.address,
            read_timeout_s=row.limits.max_execution_s + _READ_SLACK_S,
        )
        held = _Held(client, asyncio.get_running_loop())
        org, source_id, generation, host, _ = key
        if any(k[:2] == (org, source_id) and k[2] > generation for k in self._held):
            held.stale = True
            return held
        replaced = [
            k
            for k in self._held
            if k[:2] == (org, source_id)
            and (k[2] < generation or (k[2] == generation and k[3] == host))
        ]
        for k in replaced:
            self.retire(self._held.pop(k))
        self._held[key] = held
        while len(self._held) > self._max:
            self.retire(self._held.popitem(last=False)[1])
        return held

    def retire(self, held: _Held) -> None:
        held.retired = True
        if held.users == 0:
            self._close(held)

    def _close(self, held: _Held) -> None:
        # A client of another event loop (a test's, ended) cannot close here: dropped.
        if held.loop is asyncio.get_running_loop():
            self._closing.spawn(_close(held.client), name="live.clickhouse.close", detached=True)

    def release(self, held: _Held) -> None:
        held.users -= 1
        if held.users == 0 and (held.retired or held.stale):
            # Retired, so a caller of the same build that resumes after this builds again.
            self.retire(held)


async def _close(client: Any) -> None:
    try:
        await client.close()
    except Exception as e:  # noqa: BLE001 — a client that fails to close is dropped all the same
        log.debug("live clickhouse client close failed: %s", type(e).__name__)


_CLIENTS = _Clients()


@asynccontextmanager
async def client_for(row: SourceRow, host: str) -> AsyncIterator[Any]:
    """The client for `host` (`row.host` or one of `row.replica_hosts`), connected to the
    address `registrations.pin` vetted for it, held for the block. A refused pin or a
    stored credential that cannot be opened raises
    `LegFailure("unavailable", "registration_refused", breaker=False)`."""
    pinned = await registrations.pin(row, host)
    if pinned.refusal:
        raise LegFailure("unavailable", "registration_refused", breaker=False)
    held = await _CLIENTS.get(row, pinned)
    try:
        yield held.client
    finally:
        _CLIENTS.release(held)


# ---- the run statement's answer


class _Cancelled(LegFailure):
    """The run statement stopped at the leg's deadline. `confirmed`: the target proved it
    stopped, by listing it in its kill's answer or by ending it at its own time limit."""

    def __init__(self, confirmed: bool) -> None:
        super().__init__("cut_off", "deadline")
        self.confirmed = confirmed


def _unbounded(n: int) -> bool:
    """The room of a stream with no table behind it yet: its header lines."""
    return True


class RowStream:
    """One statement's answer as it is read: `header` holds the (name, type) pairs of its
    first two lines, and iterating yields each later line as a row, its numbers with a
    fraction as Decimal. The first line that is no JSON array of the header's arity is
    the target's error trailer: the leg fails with the class of the code it names. A
    line longer than `max_line` ends the rows and sets `overlong`, and one whose bytes
    `room` refuses (the process holds no more rows) ends them too."""

    def __init__(self, chunks: AsyncIterator[bytes], *, max_line: int) -> None:
        self._chunks = chunks
        self._max_line = max_line
        self._buf = bytearray()
        # The first unread byte of `_buf`; the read part is dropped once per chunk.
        self._at = 0
        # The first byte of `_buf` not yet searched for a newline.
        self._scan = 0
        self._ended = False
        self.header: tuple[tuple[str, str], ...] = ()
        self.overlong = False
        # Asked for the bytes of a line still being read, so a wide row's buffer counts
        # against what the process holds before it is parsed (`TableBuilder.room`).
        self.room: Callable[[int], bool] = _unbounded

    async def _more(self) -> bool:
        """Append the body's next chunk, yielding to the loop after it; False at its end."""
        if self._ended:
            return False
        chunk = await anext(self._chunks, None)
        if chunk is None:
            self._ended = True
            return False
        del self._buf[: self._at]
        self._scan -= self._at
        self._at = 0
        self._buf += chunk
        await asyncio.sleep(0)
        return True

    async def _line(self) -> bytes | None:
        """The next whole line without its newline; None at the end of the body, of an
        overlong line or of one the process has no room for."""
        while True:
            end = self._buf.find(b"\n", self._scan)
            if end >= 0:
                line = bytes(self._buf[self._at : end])
                self._at = self._scan = end + 1
                return line
            self._scan = len(self._buf)
            pending = self._scan - self._at
            if pending > self._max_line:
                self.overlong = True
                return None
            if not self.room(pending):
                return None
            if not await self._more():
                if self._at < len(self._buf):
                    line = bytes(self._buf[self._at :])
                    self._at = self._scan = len(self._buf)
                    return line
                return None

    async def _trailer(self, line: bytes) -> NoReturn:
        """Fail on the error trailer that starts at `line`: its code is the first one in
        that line and the next `TRAILER_MAX_BYTES` of the body. Nothing else of the text
        is kept."""
        while len(self._buf) - self._at < TRAILER_MAX_BYTES and await self._more():
            pass
        after = bytes(self._buf[self._at : self._at + TRAILER_MAX_BYTES])
        found = _CODE.search(line + b"\n" + after)
        code = int(found.group(1)) if found else None
        if code == outcomes.TIMEOUT_EXCEEDED:
            raise _Cancelled(True)
        raise LegFailure(
            "unavailable",
            "upstream_error",
            detail={"class": outcomes.upstream_class(code), "identifier": ""},
            code=code,
        )

    async def open(self) -> None:
        names, types = await self._line(), await self._line()
        try:
            header = list(zip(json.loads(names or b""), json.loads(types or b""), strict=True))
        except (TypeError, ValueError):
            await self._trailer(names or b"")
        if not all(isinstance(n, str) and isinstance(t, str) for n, t in header):
            await self._trailer(names or b"")
        self.header = tuple(header)

    def __aiter__(self) -> RowStream:
        return self

    async def __anext__(self) -> list[Any]:
        line = await self._line()
        if line is None:
            raise StopAsyncIteration
        try:
            row = json.loads(line, parse_float=Decimal)
        except ValueError:
            row = None
        if not isinstance(row, list) or len(row) != len(self.header):
            await self._trailer(line)
        return row


@asynccontextmanager
async def stream_rows(
    client: Any,
    sql: str,
    params: Mapping[str, Any],
    *,
    sent: Mapping[str, Any],
    headers: Mapping[str, str],
    max_line: int,
) -> AsyncIterator[RowStream]:
    """The statement with the settings `sent`, its header read, its lines at most
    `max_line` bytes (`RowStream`). Leaving the block closes the response, which stops
    the query on the target."""
    body = await client.raw_stream(
        sql,
        parameters=dict(params),
        settings=dict(sent),
        fmt=_FORMAT,
        transport_settings=dict(headers),
    )
    async with body:
        stream = RowStream(body, max_line=max_line)
        await stream.open()
        yield stream


# ---- values


Decoder = Callable[[Any], JsonValue]


def _loose(value: Any) -> JsonValue:
    """A value of a type with no decoder of its own, numbers kept as numbers."""
    if isinstance(value, Decimal):
        return float(value) if value.is_finite() else None
    if isinstance(value, list):
        return [_loose(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _loose(v) for k, v in value.items()}
    return jsonrows.normalise(value)


def _wide_int(value: Any) -> JsonValue:
    if value is None:
        return None
    try:
        n = int(value)
    except (TypeError, ValueError):
        return _loose(value)
    return n if -jsonrows.SAFE_INT_MAX <= n <= jsonrows.SAFE_INT_MAX else str(n)


def _float(value: Any) -> JsonValue:
    if value is None or isinstance(value, bool):
        return value
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _decimal(value: Any) -> JsonValue:
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return jsonrows.normalise(value) if isinstance(value, Decimal) else _loose(value)


def _text(value: Any) -> JsonValue:
    return value if value is None or isinstance(value, str) else _loose(value)


def _array(each: Decoder) -> Decoder:
    def decode(value: Any) -> JsonValue:
        return [each(v) for v in value] if isinstance(value, list) else _loose(value)

    return decode


def _map(each: Decoder) -> Decoder:
    def decode(value: Any) -> JsonValue:
        if isinstance(value, dict):
            return {str(k): each(v) for k, v in value.items()}
        return _loose(value)

    return decode


def _tuple(names: Sequence[str], each: Sequence[Decoder]) -> Decoder:
    by_name = dict(zip(names, each, strict=False))

    def decode(value: Any) -> JsonValue:
        if isinstance(value, list) and len(value) == len(each):
            return [d(v) for d, v in zip(each, value, strict=True)]
        if isinstance(value, dict):
            return {str(k): by_name.get(k, _loose)(v) for k, v in value.items()}
        return _loose(value)

    return decode


def _of(t: Any) -> Decoder:
    base = t.base_type
    if base in _WIDE_INTS:
        return _wide_int
    if base in _FLOATS:
        return _float
    if base == "Decimal":
        return _decimal
    if base in _TEXTS:
        return _text
    if base in ("Array", "SimpleAggregateFunction"):
        inner = _of(t.element_type)
        return _array(inner) if base == "Array" else inner
    if base == "Map":
        return _map(_of(t.value_type))
    if base == "Tuple":
        return _tuple(t.element_names or (), [_of(e) for e in t.element_types])
    if base == "Nested":
        return _array(_tuple(t.element_names or (), [_of(e) for e in t.element_types]))
    if base == "Bool" or base.startswith(("Int", "UInt")):
        return jsonrows.normalise
    return _loose


@functools.lru_cache(maxsize=1024)
def _decoder(type_name: str) -> Decoder:
    """The decoder of one column type, parsed once by clickhouse-connect's type parser;
    a type it cannot parse keeps its values loosely."""
    from clickhouse_connect.datatypes.registry import get_from_name

    try:
        return _of(get_from_name(type_name))
    except Exception:  # noqa: BLE001 — a type the parser does not know still answers its values
        return _loose


def decode_row(types: Sequence[str]) -> Callable[[Sequence[Any]], tuple[JsonValue, ...]]:
    """The one row encoding, by column type: a Decimal as its exact text; a float as a
    number, a non-finite one as null; a 64-bit or wider integer as a number within
    ±(2**53 - 1), else as its decimal text; a time as the ISO text the server sent; a
    UUID, address, enum or string as text; arrays, tuples, maps and nullable or
    low-cardinality columns walked to their elements."""
    decoders = tuple(_decoder(t) for t in types)

    def decode(raw: Sequence[Any]) -> tuple[JsonValue, ...]:
        return tuple(d(v) for d, v in zip(decoders, raw, strict=True))

    return decode


# ---- failures


def _declared(row: SourceRow, op: Operation | None) -> frozenset[str]:
    """The names an error may be reported by: the operation's columns and parameters,
    and the allowed objects and their columns."""
    names: set[str] = set()
    if op is not None:
        names.update(name for name, _ in op.columns)
        names.update(p.name for p in op.params)
    for obj in schema_text.objects_from_json(row.objects_json):
        names.update((obj.object, obj.object.rpartition(".")[2]))
        names.update(c.name for c in obj.columns)
    names.discard("")
    return frozenset(names)


def error_class(
    exc: BaseException, row: SourceRow, op: Operation | None
) -> tuple[outcomes.UpstreamClass, str | None]:
    """The class of a statement's failure, and the first quoted name in its text that
    the source declares (`_declared`), else None. A setting the client judged
    unchangeable is `access_denied`. The text is read for that match only."""
    if isinstance(exc, ProgrammingError):
        cls: outcomes.UpstreamClass = "access_denied"
    else:
        cls = outcomes.upstream_class(error_code(exc))
    names = _declared(row, op)
    for found in _QUOTED.finditer(str(exc)):
        if (token := found.group(1) or found.group(2)) in names:
            return cls, token
    return cls, None


def _failure(e: Exception, op: Operation | None, row: SourceRow) -> LegFailure:
    """The leg's failure for a driver error: a dropped connection runs once more, a
    statement the target ended at its own time limit is cut at the deadline, and anything
    else is an `upstream_error` of its class."""
    if is_transient_network_error(e):
        return LegFailure("unavailable", "upstream_error", transient=True)
    if error_code(e) == outcomes.TIMEOUT_EXCEEDED:
        return _Cancelled(True)
    cls, identifier = error_class(e, row, op)
    code = error_code(e)
    log.debug("live clickhouse statement failed: code %s, class %s", code, cls)
    return LegFailure(
        "unavailable",
        "upstream_error",
        detail={"class": cls, "identifier": identifier or ""},
        code=code,
    )


async def _draw() -> None:
    """One call from the leg's upstream budget; a refusal sent nothing. A budget store
    that did not answer propagates, and the statement it was drawn for is not sent."""
    try:
        await upstream_draw.draw("default")
    except upstream_draw.BudgetDenied as e:
        raise LegFailure("rate_limited", None, retry_after_s=e.retry_after_s, breaker=False) from e


def _raised(
    e: Exception, window: asyncio.Timeout | None, op: Operation | None, row: SourceRow
) -> LegFailure:
    """The leg's failure for what a statement run under `window` raised: the window's end
    is the leg's deadline; a timeout of the client's own, its start-up or a read that
    stalled, is the target's."""
    if isinstance(e, LegFailure):
        return e
    if isinstance(e, TimeoutError):
        if window is not None and window.expired():
            return LegFailure("cut_off", "deadline")
        return LegFailure(
            "unavailable", "upstream_error", detail={"class": "timeout", "identifier": ""}
        )
    return _failure(e, op, row)


# ---- the estimate


def estimate_ceiling(op: Operation | None, limits: Limits) -> int:
    """The most rows a call may read: the lower of its operation's own bound and the live
    source's, the live source's alone for an ad hoc statement (`op` None)."""
    own = op.estimate_max_rows if op is not None else None
    return min(limits.estimate_max_rows, own or limits.estimate_max_rows)


async def estimate(
    row: SourceRow, ctx: LegContext, sql: str, params: Mapping[str, Any], op: Operation | None
) -> tuple[Estimate, bool]:
    """Statement `sql` under `EXPLAIN ESTIMATE`, with the run's parameters and settings, on
    the registration's host: its estimate, and whether its rows pass the ceiling of `op`,
    the operation it runs (None: an ad hoc query). The estimate counts rows before any
    row policy filters them, so its counts are shown only when every table it lists, and
    a view operation's view, is attested. An answer that lists no table (a source with
    no marks) is not estimable and passes."""
    await _draw()
    sent = statement_settings(row, ctx, ctx.deadline, "estimate", op=_op_id(op))
    window = asyncio.timeout_at(ctx.deadline)
    try:
        async with window, client_for(row, row.host) as client:
            rows = await remote_clickhouse.query(
                client,
                "EXPLAIN ESTIMATE " + sql,
                params,
                settings=sent,
                headers=statement_headers(ctx),
            )
    except Exception as e:  # noqa: BLE001 — every driver failure becomes a fixed class, never its text
        raise _raised(e, window, op, row) from None
    ceiling = estimate_ceiling(op, row.limits)
    if not rows:
        return Estimate.unestimated(ceiling), False
    objects = {f"{r['database']}.{r['table']}" for r in rows}
    if op is not None and "view" in op.body:
        objects.add(op.body["view"])
    withheld = not objects <= set(row.attested_objects)
    total = sum(int(r["rows"]) for r in rows)
    found = Estimate(
        rows=None if withheld else total,
        marks=None if withheld else sum(int(r["marks"]) for r in rows),
        parts=None if withheld else sum(int(r["parts"]) for r in rows),
        ceiling=ceiling,
        estimable=True,
        counts_withheld=withheld,
    )
    return found, total > ceiling


def _narrowing(op: Operation) -> list[str]:
    """The parameters an estimate refusal names: those the operation marks as narrowing,
    else the two ends of its first time range."""
    named = [p.name for p in op.params if p.narrows]
    if not named and (window := window_of(op)) is not None:
        named = [window[0].name, window[1].name]
    return named[:_NARROWING_MAX]


def _over_ceiling(op: Operation | None, found: Estimate, *, sent: int = 1) -> EngineAnswer:
    """The refusal of a call whose estimate is over its ceiling, after `sent` statements:
    an operation's names the parameters that narrow it."""
    params = _narrowing(op) if op is not None else []
    text = outcomes.estimate_text(
        found.rows, found.ceiling, params, of="this operation" if op else "this live source"
    )
    return EngineAnswer.refused(
        "estimate_over_budget",
        rewrite={"text": text, "params": params},
        estimate=found,
        stats=LegStats(elapsed_ms=0, upstream_calls=sent),
    )


# ---- the kill at the deadline


async def _kill_on(
    row: SourceRow, ctx: LegContext, host: str, qid: str, *, op: str, until: float
) -> bool:
    """Kill statement `qid` on `host` by `until` (monotonic): True when the answer lists
    it as finished. A statement already ended answers no row, or `NOTHING_TO_KILL`."""
    left = until - time.monotonic()
    if left < _KILL_MIN_S:
        return False
    try:
        async with asyncio.timeout(left), client_for(row, host) as client:
            rows = await remote_clickhouse.query(
                client,
                KILL_SQL,
                {"qid": qid},
                settings=statement_settings(row, ctx, until, "kill", op=op),
                headers=statement_headers(ctx),
            )
    except Exception as e:  # noqa: BLE001 — a kill that fails reads unconfirmed; the leg still answers
        if error_code(e) != outcomes.NOTHING_TO_KILL:
            log.info("live clickhouse kill failed: %s", error_name(e) or type(e).__name__)
        return False
    return any(r.get("query_id") == qid and r.get("kill_status") == "finished" for r in rows)


async def cancel(row: SourceRow, ctx: LegContext, qid: str, *, op: str, until: float) -> bool:
    """Kill statement `qid` of operation `op` by `until` (monotonic): on the leg's pinned
    host, then, unless that proved it stopped, on every replica host at once. True only
    when a kill's answer lists the statement. A kill draws nothing from the budget."""
    if await _kill_on(row, ctx, row.host, qid, op=op, until=until):
        return True
    others = [h for h in row.replica_hosts if h != row.host]
    killed = await asyncio.gather(*(_kill_on(row, ctx, h, qid, op=op, until=until) for h in others))
    return any(killed)


async def _cancel_detached(row: SourceRow, ctx: LegContext, qid: str, op: str) -> None:
    """The kill of a statement whose leg the broker cut: its answer reaches only the
    metric, since the leg has answered."""
    confirmed = await cancel(row, ctx, qid, op=op, until=time.monotonic() + CANCEL_WAIT_S)
    metrics.record_live_cancel(confirmed=confirmed)


# ---- the runners


def _distinct_names(header: Sequence[tuple[str, str]]) -> list[tuple[str, str]]:
    """An ad hoc statement's header with a repeated name told apart by a `_<n>` suffix no
    other column has (`SELECT n, n` answers `n` and `n_2`): a row is keyed by name."""
    taken = {name for name, _ in header}
    if len(taken) == len(header):
        return list(header)
    seen: set[str] = set()
    last: dict[str, int] = {}
    out: list[tuple[str, str]] = []
    for name, type_name in header:
        unique = name
        while unique in seen or (unique != name and unique in taken):
            last[name] = last.get(name, 1) + 1
            unique = f"{name}_{last[name]}"
        seen.add(unique)
        out.append((unique, type_name))
    return out


async def _read(
    row: SourceRow,
    ctx: LegContext,
    leg: Leg,
    sql: str,
    op: Operation | None,
    sent: Mapping[str, Any],
) -> jsonrows.TableBuilder:
    """The rows of run statement `sql`, as read, projected to the call's fields, up to the
    call's row bound and `live_result_max_bytes`, and within what the process may hold of
    results. An operation's statement must answer its declared columns
    (`columns_mismatch` else); an ad hoc one answers its own, each name distinct
    (`_distinct_names`)."""
    async with (
        client_for(row, row.host) as client,
        stream_rows(
            client,
            sql,
            leg.params,
            sent=sent,
            headers=statement_headers(ctx),
            max_line=settings.live_result_max_bytes,
        ) as stream,
    ):
        if op is not None and checks.golden_result(op.columns, stream.header) is not None:
            raise LegFailure(
                "unavailable",
                "upstream_error",
                detail={"class": "columns_mismatch", "identifier": ""},
            )
        builder = jsonrows.TableBuilder(
            op.columns if op is not None else _distinct_names(stream.header),
            fields=leg.fields,
            max_bytes=settings.live_result_max_bytes,
            max_rows=leg.max_rows,
            reserve=broker.reserve_result_bytes,
            decode=decode_row([t for _, t in stream.header]),
        )
        stream.room = builder.room
        async for r in stream:
            if not builder.add(r):
                break
        if stream.overlong:
            builder.stop("bytes")
    return builder


async def _run(
    row: SourceRow,
    ctx: LegContext,
    leg: Leg,
    sql: str,
    op: Operation | None,
    sent: Mapping[str, Any],
) -> jsonrows.TableBuilder:
    """Read run statement `sql` until the leg's deadline. At the deadline it is killed with
    its response still open, then the response is closed: closed first, a statement that
    stopped on the close leaves nothing to kill, and the kill would prove nothing. Cut
    by the broker past the deadline, the kill runs on after the leg answered."""
    qid = str(sent["query_id"])
    op_id = _op_id(op)
    read = asyncio.ensure_future(_read(row, ctx, leg, sql, op, sent))
    try:
        done, _ = await asyncio.wait((read,), timeout=max(0.0, ctx.deadline - time.monotonic()))
    except asyncio.CancelledError:
        read.cancel()
        read.add_done_callback(retrieve_task)
        create_deferred_task(_cancel_detached(row, ctx, qid, op_id), name="live.clickhouse.kill")
        raise
    if not done:
        until = min(time.monotonic() + CANCEL_WAIT_S, ctx.request_deadline - _KILL_MIN_S)
        try:
            confirmed = await cancel(row, ctx, qid, op=op_id, until=until)
        finally:
            read.cancel()
            read.add_done_callback(retrieve_task)
        metrics.record_live_cancel(confirmed=confirmed)
        raise _Cancelled(confirmed)
    try:
        return read.result()
    except Exception as e:  # noqa: BLE001 — every driver failure becomes a fixed class, never its text
        raise _raised(e, None, op, row) from None


def _cut_at_deadline(
    started: float, calls: int, found: Estimate, run_id: str = "", confirmed: bool | None = None
) -> EngineAnswer:
    """The answer of a leg cut at its deadline after `calls` statements: `run_id` names its
    run statement when one was sent, and `confirmed` says whether its kill proved it
    stopped."""
    return EngineAnswer(
        stats=LegStats(
            elapsed_ms=int((time.monotonic() - started) * 1000),
            upstream_calls=calls,
            remote_query_id=run_id,
            cancel_confirmed=confirmed,
        ),
        state="cut_off",
        reason="deadline",
        estimate=found,
    )


def _unanswered(before: int) -> LegFailure:
    """A budget store that did not answer a draw after `before` statements were sent: the
    leg is unavailable with its probe freed, and those statements still count."""
    failure = LegFailure("unavailable", None, breaker=False)
    failure.sent_before = before
    return failure


async def _after_estimate(
    row: SourceRow,
    ctx: LegContext,
    leg: Leg,
    sql: str,
    op: Operation | None,
    *,
    found: Estimate | None,
    before: int,
    started: float,
) -> EngineAnswer:
    """The leg's answer once its estimate passed: `sql` run as its `run` statement after
    the `before` statements sent ahead of it, until the leg's deadline. The answer
    carries `found`, the estimate an estimate statement answered, else
    `Estimate.unestimated`; a call for its estimate alone answers it with no rows. A
    failure keeps `found` and counts the statements before it."""
    shown = found or Estimate.unestimated(estimate_ceiling(op, row.limits))
    if leg.estimate_only:
        return EngineAnswer.estimated(shown, upstream_calls=before)
    try:
        if ctx.remaining_s() > 0:
            await _draw()
        if ctx.remaining_s() <= 0:
            # The statements before it or the draw spent the leg's time: the statement is
            # never sent, so there is nothing to kill.
            return _cut_at_deadline(started, before, shown)
        sent = statement_settings(row, ctx, ctx.deadline, "run", op=_op_id(op))
        as_of = utc_now()
        builder = await _run(row, ctx, leg, sql, op, sent)
    except _Cancelled as c:
        return _cut_at_deadline(started, before + 1, shown, sent["query_id"], c.confirmed)
    except LegFailure as e:
        e.estimate, e.sent_before = found, before
        raise
    except upstream_budget.Unavailable as e:
        raise _unanswered(before) from e
    stats = LegStats(
        elapsed_ms=int((time.monotonic() - started) * 1000),
        upstream_calls=before + 1,
        remote_query_id=sent["query_id"],
    )
    stopped = builder.stopped
    if stopped == "budget" and builder.rows == 0:
        return EngineAnswer(stats=stats, state="skipped", reason="budget", estimate=shown)
    cut = stopped in ("bytes", "budget")
    return EngineAnswer(
        table=builder.build(exact=stopped is None),
        bytes=builder.bytes,
        stats=stats,
        state="cut_off" if cut else "searched",
        reason="bytes" if cut else None,
        as_of=as_of,
        estimate=shown,
    )


async def run_operation(leg: Leg, ctx: LegContext) -> EngineAnswer:
    """Run the leg's approved operation on the registration's host with the bound
    parameters, until the leg's deadline: a `query` or `search` operation's estimate
    first, which refuses a call over its ceiling, then the statement, whose answer carries
    the estimate (`Estimate.unestimated` for a `get` or `status` operation). A call for
    its estimate alone answers it with no rows, a `get` or `status` one before anything
    is sent."""
    op = leg.operation
    if op is None:
        raise TypeError("a ClickHouse leg runs an operation")
    row = await registrations.leg_row(leg.registration)
    started = time.monotonic()
    found: Estimate | None = None
    if op.kind not in _UNESTIMATED:
        found, over = await estimate(row, ctx, statement_of(op), leg.params, op)
        if over:
            return _over_ceiling(op, found)
    return await _after_estimate(
        row,
        ctx,
        leg,
        statement_of(op),
        op,
        found=found,
        before=int(found is not None),
        started=started,
    )


# ---- ad hoc statements

# The ad hoc forms the target plans before they run, and those it estimates.
_PLANNED: Final = frozenset({"select", "with", "explain_estimate"})
_ESTIMATED: Final = frozenset({"select", "with"})


def guard_refused(refusal: GuardRefusal) -> EngineAnswer:
    """An ad hoc leg its guard statement refused: `sql_refused` with the rule it broke in
    `detail` (`GuardRefusal.detail`), from which the call's answer builds its rewrite."""
    return EngineAnswer(
        state="refused",
        reason="sql_refused",
        detail=refusal.detail(),
        stats=LegStats(elapsed_ms=0, upstream_calls=1),
    )


def _syntax_pos(e: BaseException, lexed: sqltext.Lexed) -> int:
    """The character of the ad hoc statement where the target's syntax error stopped, from
    the byte it reports in the plan statement (1-based, after `EXPLAIN QUERY TREE `); 0
    when it reports none."""
    found = _POSITION.search(str(e))
    if found is None:
        return 0
    before = (_GUARD_PREFIX + lexed.body).encode()[: int(found.group(1)) - 1]
    body_at = len(lexed.statement) - len(lexed.body)
    return max(0, len(before.decode(errors="ignore")) - len(_GUARD_PREFIX) + body_at)


class _PlanBytes:
    """The bytes of a plan read so far, at most `GUARD_TREE_MAX_BYTES`, each reserved from
    what the process may hold of results until the request ends, as rows' bytes are: more
    than the read holds at once, a line and the reader's open path (`guard.PlanReader`).
    `stopped` says why a read ended early."""

    def __init__(self) -> None:
        self.size = 0
        self._reserved = 0
        self.stopped: Literal["too_complex", "budget"] | None = None

    def room(self, n: int) -> bool:
        """Whether `n` bytes past those read fit, reserving them; a reader asks it for a
        line it is still reading, whose reservation the line then uses."""
        need = self.size + n
        if need > GUARD_TREE_MAX_BYTES:
            self.stopped = "too_complex"
            return False
        if need > self._reserved:
            if not broker.reserve_result_bytes(need - self._reserved):
                self.stopped = "budget"
                return False
            self._reserved = need
        return True

    def take(self, line: str) -> bool:
        """Count `line` and its line break; False, counting nothing, when they do not fit."""
        n = len(line.encode()) + 1
        if not self.room(n):
            return False
        self.size += n
        return True


async def _judged_plan(
    row: SourceRow, ctx: LegContext, lexed: sqltext.Lexed
) -> GuardPass | GuardRefusal | None:
    """The guard's verdict on the target's plan of the statement's query (`EXPLAIN QUERY
    TREE`), its `guard` statement, judged line by line as it arrives until the leg's
    deadline (`guard.PlanReader`), against the live source's tables and required filters.
    The first refusal stops the read, which closes the response. The statement runs with
    no setting beyond the leg's own: the user's pinned result bound, with overflow
    `throw`, ends a plan too large to send, and Loom reads at most `GUARD_TREE_MAX_BYTES`
    of it, one line as the whole, within what the process may hold of results
    (`_PlanBytes`). None when the process holds no more; a refusal the target's error
    names a rule for (`_plan_refusal`); any other failure raises as a fixed class."""
    await _draw()
    sent = statement_settings(row, ctx, ctx.deadline, "guard", op=ADHOC_OPERATION)
    plan = _PlanBytes()
    reader = guard.PlanReader(allowed=frozenset(row.objects), required=row.required_filters)
    window = asyncio.timeout_at(ctx.deadline)
    try:
        async with (
            window,
            client_for(row, row.host) as client,
            stream_rows(
                client,
                _GUARD_PREFIX + lexed.body,
                {},
                sent=sent,
                headers=statement_headers(ctx),
                max_line=GUARD_TREE_MAX_BYTES,
            ) as stream,
        ):
            stream.room = plan.room
            async for r in stream:
                line = str(r[0]) if r else ""
                if not plan.take(line) or reader.read(line) is not None:
                    break
            if stream.overlong or plan.stopped == "too_complex":
                return GuardRefusal("too_complex", "")
            if plan.stopped == "budget":
                return None
    except Exception as e:  # noqa: BLE001 — every driver failure refuses by its code or becomes a fixed class, never its text
        if (refusal := _plan_refusal(e, row, lexed)) is not None:
            return refusal
        raise _raised(e, window, None, row) from None
    return reader.verdict()


def _plan_refusal(e: Exception, row: SourceRow, lexed: sqltext.Lexed) -> GuardRefusal | None:
    """The refusal the target's error on the plan statement names by its code, holding no
    upstream text but a position or a declared name; None for a timeout, a dropped
    connection or an error that names no rule, which fails the leg."""
    if isinstance(e, LegFailure):
        rule = outcomes.guard_rule(e.code)
        return None if rule is None else GuardRefusal(rule, "")
    if isinstance(e, TimeoutError) or is_transient_network_error(e):
        return None
    rule = outcomes.guard_rule(error_code(e))
    if rule == "syntax":
        return GuardRefusal("syntax", "a syntax error", pos=_syntax_pos(e, lexed))
    if rule == "unknown_identifier":
        _, identifier = error_class(e, row, None)
        return GuardRefusal(rule, identifier or outcomes.UNDECLARED_NAME)
    return None if rule is None else GuardRefusal(rule, "")


async def _plan_verdict(
    row: SourceRow, ctx: LegContext, lexed: sqltext.Lexed
) -> EngineAnswer | None:
    """The answer of an ad hoc query its `guard` statement stops: refused with the rule
    the target's plan of it breaks, or skipped when the process holds no more results.
    None when it may run. An EXPLAIN ESTIMATE runs only over attested tables."""
    verdict = await _judged_plan(row, ctx, lexed)
    if verdict is None:
        return EngineAnswer(
            state="skipped", reason="budget", stats=LegStats(elapsed_ms=0, upstream_calls=1)
        )
    if isinstance(verdict, GuardPass):
        unattested = sorted(verdict.tables - set(row.attested_objects))
        if lexed.leading != "explain_estimate" or not unattested:
            return None
        verdict = GuardRefusal("table_not_attested", unattested[0])
    return guard_refused(verdict)


async def run_sql_leg(leg: Leg, ctx: LegContext) -> EngineAnswer:
    """Run the leg's ad hoc statement, which the guard's text rules passed when the call
    resolved, once the rest of the guard passes it: for a query, the target's plan of it
    judged against the live source's tables and required filters (an EXPLAIN ESTIMATE
    only over attested tables), then a SELECT or WITH query's estimate, which refuses it
    over the live source's ceiling, then the statement itself as the `run` statement,
    killed at the leg's deadline. A DESCRIBE or SHOW form runs as it is, its table
    checked when the call was resolved. A call for its estimate alone answers a query's
    once its plan passed, and any other form's, which has none, before anything is sent.

    What the target answered for the statement is the statement's own and frees the
    breaker's probe: an error with a code, an end at the target's own time limit, and a
    run statement's kill at the leg's deadline that the target confirmed. What the target
    answered for a caller's statement thus never opens the breaker that the source's
    named operations share. A plan or estimate statement cut at the deadline, a kill the
    target did not confirm, a dropped connection and a client timeout still count: they
    are how a hung target answers."""
    lexed = leg.lexed
    if lexed is None:
        raise TypeError("an ad hoc leg runs a statement the guard's text rules passed")
    row = await registrations.leg_row(leg.registration)
    if leg.estimate_only and lexed.leading not in _ESTIMATED:
        return EngineAnswer.estimated(
            Estimate.unestimated(estimate_ceiling(None, row.limits)), upstream_calls=0
        )
    started = time.monotonic()
    # The statements sent before the one running: the plan's, then the estimate's.
    before = 0
    found: Estimate | None = None
    try:
        if lexed.leading in _PLANNED:
            if (stopped := await _plan_verdict(row, ctx, lexed)) is not None:
                return stopped
            before = 1
        if lexed.leading in _ESTIMATED:
            found, over = await estimate(row, ctx, lexed.body, {}, None)
            before = 2
            if over:
                return _over_ceiling(None, found, sent=before)
        answer = await _after_estimate(
            row, ctx, leg, lexed.statement, None, found=found, before=before, started=started
        )
    except LegFailure as e:
        e.sent_before = before
        if e.code is not None or (isinstance(e, _Cancelled) and e.confirmed):
            e.breaker = False
        raise
    except upstream_budget.Unavailable as e:
        raise _unanswered(before) from e
    if answer.stats is not None and answer.stats.cancel_confirmed:
        return replace(answer, breaker=False)
    return answer
