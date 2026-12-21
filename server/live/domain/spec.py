"""A live source's spec: the named operations a namespace admin sends, checked, put in one
canonical form whose digest the admin approves, and bound to a call's parameters.

`parse_spec` is the ClickHouse engine's parser. It checks the shape first (`LiveSpecIn`),
then what no shape states: one body per operation, one `SELECT` or `WITH` statement, each
placeholder a declared parameter of a fitting type, each parameter used, bounds within
the live source's limits and golden parameters that bind. Each refusal names a field path
and a fixed rule, never a value. `canonical` is the one form a digest, a stored row and a
diff read, and `parse_spec(canonical(s)) == s`.

`bind` turns a call's parameters into the values a statement binds: JSON types taken as
they are (the string "5" is no int), relative times resolved against one `now`, and each
datetime range given and within its widest span (`range_refusal`). `completeness` says
whether an answered window ends inside the operation's ingestion lag.

The statement checks are textual: the target's database user is the boundary of what a
statement may do, and these checks only keep a spec to the form the engine runs.
"""

from __future__ import annotations

import math
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, ClassVar, Final, Literal

from pydantic import Field, StrictBool, StrictFloat, StrictInt, StrictStr
from pydantic import ValidationError as ShapeError

from server.core.content_tag import CONTENT
from server.core.input_bounds import ClosedModel
from server.live.domain import sqltext
from server.live.domain.digests import params_digest, spec_digest
from server.live.domain.guard import GuardRefusal
from server.live.domain.model import (
    ADHOC_OPERATION,
    OBJECT_PATTERN,
    OBJECTS_MAX,
    OPERATION_PATTERN,
    Limits,
    Operation,
    OpKind,
    Param,
    ParamType,
    Spec,
)

# ---- the shape an admin sends

_Ident = Annotated[str, Field(pattern=OPERATION_PATTERN)]
_ParamName = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")]
_Qualified = Annotated[str, Field(pattern=OBJECT_PATTERN)]
_Audience = Annotated[str, Field(pattern=r"^(role:(writer|admin)|subject:\S{1,256})$")]
_ColumnName = Annotated[str, Field(min_length=1, max_length=256)]
_Scalar = StrictStr | StrictInt | StrictFloat | StrictBool

# The most operations one spec holds.
# not a setting: the spec's stored rows and its diff are sized for it
OPERATIONS_MAX: Final = 64


class LiveParamIn(ClosedModel):
    """One typed parameter of an operation."""

    name: _ParamName
    type: ParamType
    required: bool = False
    # Bounds of an int, float or duration (seconds).
    min: float | None = None
    max: float | None = None
    # Bounds of a string, or of each string of an array.
    max_length: int | None = Field(default=None, ge=1, le=65_536)
    # Matched against the whole value.
    pattern: str | None = Field(default=None, max_length=256)
    # An enum's values.
    values: list[Annotated[str, Field(max_length=128)]] = Field(
        default_factory=list, max_length=256
    )
    # On the first datetime of a pair: the widest span between the two, in seconds.
    max_range_s: float | None = Field(default=None, gt=0)
    # The other datetime of a range.
    pair: _ParamName | None = None
    # Narrowing it shrinks what the operation reads.
    narrows: bool = False
    description: Annotated[str, CONTENT] = Field(default="", max_length=300)


class LiveColumnIn(ClosedModel):
    """One column an operation answers, its type as the target reports it."""

    name: Annotated[str, Field(min_length=1, max_length=256)]
    type: Annotated[str, Field(min_length=1, max_length=256)]


class LiveOperationIn(ClosedModel):
    id: _Ident
    kind: OpKind = "query"
    title: str = Field(min_length=1, max_length=120)
    # As long as a source card's description.
    description: str = Field(min_length=1, max_length=500)
    tags: list[str] = Field(default_factory=list, max_length=8)
    sql: str | None = Field(default=None, max_length=65_536)
    view: _Qualified | None = None
    endpoint: str | None = Field(default=None, max_length=256)
    params: list[LiveParamIn] = Field(default_factory=list, max_length=32)
    columns: list[LiveColumnIn] = Field(min_length=1, max_length=256)
    golden_params: dict[_ParamName, _Scalar | list[_Scalar]] = Field(
        default_factory=dict, max_length=32, fail_fast=True
    )
    ingestion_lag_s: float = Field(default=0.0, ge=0, le=86_400)
    estimate_max_rows: int | None = Field(default=None, ge=1)
    cache_ttl_s: float | None = Field(default=None, ge=0, le=86_400)
    audience: list[_Audience] = Field(default_factory=list, max_length=32)
    cluster_reads: bool = False


class CardOverrideIn(ClosedModel):
    """One allowed table's card text."""

    description: str | None = Field(default=None, max_length=500)
    columns: dict[_ColumnName, Annotated[str, Field(max_length=300)]] = Field(
        default_factory=dict, max_length=1000, fail_fast=True
    )


class LiveSpecIn(ClosedModel):
    # The live source card's text.
    description: str | None = Field(default=None, max_length=500)
    # Card text for allowed tables, one entry for each at most.
    cards: dict[_Qualified, CardOverrideIn] = Field(
        default_factory=dict, max_length=OBJECTS_MAX, fail_fast=True
    )
    operations: list[LiveOperationIn] = Field(min_length=1, max_length=OPERATIONS_MAX)


# ---- refusals

SpecRule = Literal[
    "shape",
    "duplicate_id",
    "reserved_id",
    "placeholder_undeclared",
    "param_unused",
    "optional_not_nullable",
    "placeholder_type",
    "pair",
    "pattern",
    "body",
    "body_unserved",
    "statement",
    "golden_params",
    "limit",
    "audience",
    "attest",
]


@dataclass(frozen=True, slots=True)
class SpecRefusal:
    # Where: "operations[2].params[0].pair".
    field: str
    rule: SpecRule
    # Fixed words or an identifier the spec names, never a parameter value.
    detail: str
    # The id of the operation it is in: the index of `field` counts the operations in the
    # order of the form parsed, which a stored spec holds by id. "" outside an operation
    # and for a shape refusal.
    operation: str = ""


# One sentence per rule, naming the field and the detail.
_SENTENCES: Final[Mapping[SpecRule, str]] = {
    "shape": "{field}: the spec's shape refuses this value ({detail}).",
    "duplicate_id": "{field}: {detail} is named twice.",
    "reserved_id": "{field}: {detail} names ad hoc statements; give the operation another id.",
    "placeholder_undeclared": "{field}: the placeholder {detail} names no declared parameter.",
    "param_unused": "{field}: the parameter {detail} is in no placeholder of the statement.",
    "optional_not_nullable": (
        "{field}: the parameter {detail} is optional, so its placeholders are Nullable(...) "
        "and bound to NULL when it is left out."
    ),
    "placeholder_type": "{field}: a placeholder of {detail} has a type its parameter cannot bind.",
    "pair": (
        "{field}: {detail} must name another datetime parameter that names it back, with "
        "max_range_s on the first of the two only."
    ),
    "pattern": "{field}: the pattern of {detail} does not compile.",
    "body": "{field}: an operation runs exactly one of sql, view and endpoint ({detail}).",
    "body_unserved": "{field}: an endpoint operation is not served; use sql or view.",
    "statement": (
        "{field}: the statement must be one SELECT or WITH statement with no SETTINGS or "
        "FORMAT clause ({detail})."
    ),
    "golden_params": "{field}: the golden parameter {detail} does not bind.",
    "limit": "{field}: {detail} passes what the live source allows.",
    "audience": "{field}: the audience names {detail} twice.",
    "attest": "{field}: a ClickHouse source takes no {detail}.",
}
_PATH_CHARS: Final = 256


def sentence(r: SpecRefusal) -> str:
    """The refusal as one fixed sentence naming its field and detail."""
    return _SENTENCES[r.rule].format(field=r.field, detail=r.detail)


def _path(loc: Sequence[int | str]) -> str:
    """A pydantic error location as a field path: `operations[2].params[0].pair`."""
    out = ""
    for part in loc:
        out += f"[{part}]" if isinstance(part, int) else (f".{part}" if out else str(part))
    return out[:_PATH_CHARS]


# ---- the statement and its placeholders

# What a statement fault says for each rule of the text check it shares with ad hoc SQL.
_STATEMENT_FAULTS: Final[Mapping[str, str]] = {
    "multiple_statements": "more than one statement",
    "settings_clause": "a SETTINGS clause",
    "format_clause": "a FORMAT clause",
}
_PLACEHOLDER = re.compile(r"\{([a-z][a-z0-9_]{0,63}):([A-Za-z][A-Za-z0-9]*(?:\([^{}]*\))?)\}")
_NULLABLE = re.compile(r"Nullable\((.*)\)")
_INT = r"U?Int(?:8|16|32|64)"
# The placeholder types each parameter type binds.
_FITS: Final[Mapping[str, re.Pattern[str]]] = {
    "string": re.compile(r"String"),
    "enum": re.compile(r"String"),
    "int": re.compile(_INT),
    "float": re.compile(r"Float(?:32|64)"),
    "bool": re.compile(r"Bool|UInt8"),
    "datetime": re.compile(r"DateTime(?:\('[^']*'\))?|DateTime64\(\d+(?:,\s*'[^']*')?\)"),
    "duration": re.compile(r"U?Int(?:32|64)|Float64"),
    "array_string": re.compile(r"Array\(String\)"),
    "array_int": re.compile(r"Array\(U?Int(?:32|64)\)"),
}
# The placeholder type of each parameter of a view call.
_VIEW_TYPES: Final[Mapping[str, str]] = {
    "string": "String",
    "enum": "String",
    "int": "Int64",
    "float": "Float64",
    "bool": "Bool",
    "datetime": "DateTime64(3)",
    "duration": "Float64",
    "array_string": "Array(String)",
    "array_int": "Array(Int64)",
}
# An array is never Nullable in ClickHouse: an optional array left out binds [].
_ARRAYS: Final = frozenset({"array_string", "array_int"})
_BODIES: Final = ("sql", "view", "endpoint")


def _view_type(p: Param) -> str:
    t = _VIEW_TYPES[p.type]
    return t if p.required or p.type in _ARRAYS else f"Nullable({t})"


def statement_of(op: Operation) -> str:
    """The statement an operation runs: its `sql` without one trailing `;`, or a call of
    its view with each parameter in declared order."""
    if (sql := op.body.get("sql")) is not None:
        text = sql.rstrip()
        return text[:-1] if text.endswith(";") else text
    view = op.body["view"]
    if not op.params:
        return f"SELECT * FROM {view}"
    args = ", ".join(f"{p.name} = {{{p.name}:{_view_type(p)}}}" for p in op.params)
    return f"SELECT * FROM {view}({args})"


def _statement_fault(sql: str) -> str | None:
    """Why `sql` is not one SELECT or WITH statement the engine runs as it is, read as the
    target reads it (`sqltext`, without the refusals only ad hoc SQL meets), so a `;` or
    a keyword inside a string, quoted name or comment is not the statement's own; None
    when it is."""
    found = sqltext.one_statement(sql, sqltext.lex(sql, strict=False))
    if isinstance(found, GuardRefusal):
        return _STATEMENT_FAULTS.get(found.rule) or f"{found.subject} at character {found.pos}"
    tokens, end = found
    # `statement_of` trims only a `;` that ends the text: one left before a comment
    # would end the statement a check wraps.
    if sql[end + 1 :].strip():
        return "a comment after the closing ;"
    if sqltext.query_form(tokens) is None:
        return "not SELECT or WITH"
    refusal = sqltext.clause_refusal(tokens)
    return None if refusal is None else _STATEMENT_FAULTS[refusal.rule]


def _placeholder_refusals(op: Operation, at: str) -> list[SpecRefusal]:
    """Each placeholder names a declared parameter of a type it binds, an optional one's
    is Nullable(...), and each parameter is in one. A placeholder is a query parameter
    the target reads (`sqltext`), never text inside a string or comment; a statement it
    cannot read has its statement fault alone."""
    tokens = sqltext.lex(statement_of(op), strict=False)
    if isinstance(tokens, GuardRefusal):
        return []
    where = f"{at}.sql" if "sql" in op.body else f"{at}.view"
    declared = {p.name: p for p in op.params}
    found: list[SpecRefusal] = []
    used: set[str] = set()
    for t in tokens:
        if t.kind != "param" or (placeholder := _PLACEHOLDER.fullmatch(t.text)) is None:
            continue
        name, ptype = placeholder.groups()
        p = declared.get(name)
        if p is None:
            found.append(SpecRefusal(where, "placeholder_undeclared", name))
            continue
        used.add(name)
        inner = (m.group(1) if (m := _NULLABLE.fullmatch(ptype)) else None) or ptype
        if (p.type in _ARRAYS and inner != ptype) or not _FITS[p.type].fullmatch(inner):
            found.append(SpecRefusal(where, "placeholder_type", name))
        elif not p.required and p.type not in _ARRAYS and inner == ptype:
            found.append(SpecRefusal(where, "optional_not_nullable", name))
    found += [
        SpecRefusal(f"{at}.params[{j}].name", "param_unused", p.name)
        for j, p in enumerate(op.params)
        if p.name not in used
    ]
    return list(dict.fromkeys(found))


# ---- parameters


def _param_refusals(op: Operation, at: str, limits: Limits) -> list[SpecRefusal]:
    """The rules of each parameter's declaration: bounds only where they apply, a pattern
    that compiles, an enum's values, and a datetime pair that names itself back."""
    declared = {p.name: p for p in op.params}
    found: list[SpecRefusal] = []
    seen: set[str] = set()
    numeric, textual = ("int", "float", "duration"), ("string", "array_string")
    for j, p in enumerate(op.params):
        here = f"{at}.params[{j}]"
        if p.name in seen:
            found.append(SpecRefusal(f"{here}.name", "duplicate_id", p.name))
        seen.add(p.name)
        if (p.min is not None or p.max is not None) and p.type not in numeric:
            found.append(SpecRefusal(here, "shape", f"min and max on a {p.type} parameter"))
        elif p.min is not None and p.max is not None and p.min > p.max:
            found.append(SpecRefusal(here, "shape", "min above max"))
        if (p.max_length is not None or p.pattern is not None) and p.type not in textual:
            found.append(
                SpecRefusal(here, "shape", f"max_length or pattern on a {p.type} parameter")
            )
        if p.pattern is not None:
            try:
                re.compile(p.pattern)
            except re.error:
                found.append(SpecRefusal(f"{here}.pattern", "pattern", p.name))
        if (p.type == "enum") != bool(p.values):
            found.append(SpecRefusal(f"{here}.values", "shape", "values belong to an enum"))
        if p.max_range_s is not None and p.max_range_s > limits.max_range_s:
            found.append(SpecRefusal(f"{here}.max_range_s", "limit", "max_range_s"))
        if p.pair is not None or p.max_range_s is not None:
            other = declared.get(p.pair or "")
            if (
                p.type != "datetime"
                or other is None
                or other is p
                or other.type != "datetime"
                or other.pair != p.name
                or (p.max_range_s is not None and other.max_range_s is not None)
            ):
                found.append(SpecRefusal(f"{here}.pair", "pair", p.name))
    return found


def _pairs(op: Operation) -> Iterator[tuple[Param, Param]]:
    """Each datetime pair once, as (start, end): the start carries `max_range_s`, or is
    the one declared first when neither does."""
    declared = {p.name: p for p in op.params}
    done: set[str] = set()
    for p in op.params:
        other = declared.get(p.pair or "")
        if other is None or p.name in done:
            continue
        done |= {p.name, other.name}
        yield (other, p) if other.max_range_s is not None else (p, other)


def schema_of(p: Param) -> dict[str, Any]:
    """A parameter's declaration, as a refusal of its value names it."""
    return {
        "type": p.type,
        "required": p.required,
        "min": p.min,
        "max": p.max,
        "max_length": p.max_length,
        "pattern": p.pattern,
        "values": list(p.values),
        "pair": p.pair,
        "max_range_s": p.max_range_s,
    }


# ---- binding a call

# A string parameter's length when it declares none.
# not a setting: the statement parameters a target's log keeps are bounded by it
STRING_MAX: Final = 4_096
# The values an array parameter holds at most.
# not a setting: the statement parameters a target's log keeps are bounded by it
ARRAY_MAX: Final = 1_000
# A refused value is echoed cut to this length.
_SHOWN_CHARS: Final = 200
_RELATIVE = re.compile(r"now(?:([+-])(\d{1,9})([smhdw]))?")
_DURATION = re.compile(r"(\d{1,9})([smhd])")
_UNIT_S: Final[Mapping[str, int]] = {"s": 1, "m": 60, "h": 3_600, "d": 86_400, "w": 604_800}


@dataclass(frozen=True, slots=True)
class Bound:
    # The values the statement binds, one for each declared parameter; never logged.
    values: dict[str, Any] = field(repr=False)
    # The caller's values with relative times resolved, as a reply echoes them.
    resolved: dict[str, Any] = field(repr=False)
    # params_digest(resolved)
    digest: str


@dataclass(frozen=True, slots=True)
class ParamRefusal:
    reason: ClassVar[Literal["param_invalid"]] = "param_invalid"
    param: str
    # The parameter's declaration; None for a name the operation does not declare.
    schema: dict[str, Any] | None
    # The caller's own value, a string cut to 200 characters.
    value: Any = field(repr=False)


@dataclass(frozen=True, slots=True)
class RangeRefusal:
    """A datetime range a call may not read: its start left out, or a span wider than the
    lower of its `max_range_s` and the live source's."""

    reason: ClassVar[Literal["required_filter_missing"]] = "required_filter_missing"
    # The range's start and end parameters.
    param: str
    pair: str
    max_range_s: float
    # The span asked, in seconds; None when the start was left out.
    requested_s: float | None


def resolve_time(value: str, now: datetime) -> datetime | None:
    """`now`, `now-<n><s|m|h|d|w>` or `now+<n><unit>` against `now`, or an ISO 8601 time
    with `Z` or an offset, in UTC; None for a time with no zone, one that does not parse
    or one that UTC cannot hold."""
    try:
        if m := _RELATIVE.fullmatch(value.strip()):
            sign, n, unit = m.groups()
            delta = timedelta(seconds=int(n) * _UNIT_S[unit]) if sign else timedelta()
            at = now - delta if sign == "-" else now + delta
        else:
            at = datetime.fromisoformat(value)
            if at.tzinfo is None:
                return None
        return at.astimezone(UTC)
    except (ValueError, OverflowError):
        return None


def _number(value: Any) -> bool:
    # A JSON integer of any size is a number: a float of one could overflow.
    return type(value) is int or (type(value) is float and math.isfinite(value))


def _within(p: Param, n: float) -> bool:
    return (p.min is None or n >= p.min) and (p.max is None or n <= p.max)


def _text(p: Param, value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) <= (p.max_length or STRING_MAX)
        and (p.pattern is None or re.fullmatch(p.pattern, value) is not None)
    )


def _seconds(value: Any) -> int | None:
    """A duration in whole seconds: a whole number of seconds, or `<n><s|m|h|d>`. It
    binds as an integer, which an integer placeholder takes as a Float64 one does."""
    if type(value) is int or (type(value) is float and value.is_integer()):
        return int(value) if value >= 0 else None
    if isinstance(value, str) and (m := _DURATION.fullmatch(value)):
        return int(m.group(1)) * _UNIT_S[m.group(2)]
    return None


_INVALID: Final = object()


def _value(p: Param, raw: Any, now: datetime) -> Any:
    """The value `raw` binds as for `p`, or `_INVALID`. JSON types are taken as they
    are: an int is a JSON integer, a bool true or false."""
    ok = False
    match p.type:
        case "int":
            ok = type(raw) is int and _within(p, raw)
        case "float":
            ok = _number(raw) and _within(p, raw)
        case "bool":
            ok = type(raw) is bool
        case "string":
            ok = _text(p, raw)
        case "enum":
            ok = isinstance(raw, str) and raw in p.values
        case "datetime":
            at = resolve_time(raw, now) if isinstance(raw, str) else None
            return _INVALID if at is None else at
        case "duration":
            seconds = _seconds(raw)
            return seconds if seconds is not None and _within(p, seconds) else _INVALID
        case "array_string":
            ok = isinstance(raw, list) and len(raw) <= ARRAY_MAX and all(_text(p, v) for v in raw)
        case "array_int":
            ok = isinstance(raw, list) and len(raw) <= ARRAY_MAX
            ok = ok and all(type(v) is int for v in raw)
    return raw if ok else _INVALID


def _shown(value: Any) -> Any:
    return value[:_SHOWN_CHARS] if isinstance(value, str) else value


def _iso(at: datetime) -> str:
    return at.isoformat().replace("+00:00", "Z")


def bind(
    op: Operation, params: Mapping[str, Any], now: datetime, *, limits: Limits
) -> Bound | ParamRefusal | RangeRefusal:
    """`params` bound to `op`'s declared parameters, or the first refusal: an unknown
    name, a missing required parameter or a value its type refuses is `param_invalid`,
    as is a range whose end precedes its start; a range the call may not read is
    `range_refusal`'s. An optional parameter left out (or null) binds NULL, or [] for an
    array. A datetime binds as an aware UTC time."""
    declared = {p.name: p for p in op.params}
    if unknown := next((n for n in params if n not in declared), None):
        return ParamRefusal(unknown, None, _shown(params[unknown]))
    values: dict[str, Any] = {}
    resolved: dict[str, Any] = {}
    for p in op.params:
        raw = params.get(p.name)
        if raw is None:
            if p.required:
                return ParamRefusal(p.name, schema_of(p), None)
            values[p.name] = [] if p.type in _ARRAYS else None
            continue
        value = _value(p, raw, now)
        if value is _INVALID:
            return ParamRefusal(p.name, schema_of(p), _shown(raw))
        values[p.name] = value
        resolved[p.name] = _iso(value) if p.type == "datetime" else raw
    for start, end in _pairs(op):
        begins, ends = values.get(start.name), values.get(end.name)
        if begins is not None and ends is not None and ends < begins:
            return ParamRefusal(end.name, schema_of(end), _shown(params[end.name]))
    if refused := range_refusal(op, values, limits, now):
        return refused
    return Bound(values, resolved, params_digest(resolved))


def range_refusal(
    op: Operation, values: Mapping[str, Any], limits: Limits, now: datetime
) -> RangeRefusal | None:
    """The first datetime range of `op` that `values` may not read: one whose start is
    left out, or whose span, to its end or to `now` when the end is left out, is wider
    than the lower of the pair's `max_range_s` and the live source's `max_range_s`."""
    for start, end in _pairs(op):
        widest = min(start.max_range_s or math.inf, limits.max_range_s)
        begins = values.get(start.name)
        if begins is None:
            return RangeRefusal(start.name, end.name, widest, None)
        span = ((values.get(end.name) or now) - begins).total_seconds()
        if span > widest:
            return RangeRefusal(start.name, end.name, widest, span)
    return None


def window_of(op: Operation) -> tuple[Param, Param] | None:
    """The (start, end) of the operation's first datetime range; None with none."""
    return next(_pairs(op), None)


def completeness(
    op: Operation, values: Mapping[str, Any], as_of: datetime
) -> tuple[datetime | None, bool]:
    """(complete through, provisional) of an answer the upstream read at `as_of`: rows up
    to `as_of` less the operation's ingestion lag have all arrived, and the answer is
    provisional when its window ends after that, its end left out or with no window
    reading up to `as_of`. (None, False) for an operation with no ingestion lag."""
    if op.ingestion_lag_s <= 0:
        return None, False
    complete_through = as_of - timedelta(seconds=op.ingestion_lag_s)
    window = window_of(op)
    ends = (values.get(window[1].name) if window else None) or as_of
    return complete_through, ends > complete_through


# ---- parsing a spec


def _param_of(p: LiveParamIn) -> Param:
    return Param(
        name=p.name,
        type=p.type,
        required=p.required,
        min=p.min,
        max=p.max,
        max_length=p.max_length,
        pattern=p.pattern,
        values=tuple(p.values),
        max_range_s=p.max_range_s,
        pair=p.pair,
        narrows=p.narrows,
        description=p.description,
    )


def _operation_of(op: LiveOperationIn) -> Operation:
    return Operation(
        id=op.id,
        kind=op.kind,
        title=op.title,
        description=op.description,
        audience=tuple(op.audience),
        cache_ttl_s=op.cache_ttl_s,
        tags=tuple(op.tags),
        body={b: v for b in _BODIES if (v := getattr(op, b)) is not None},
        params=tuple(_param_of(p) for p in op.params),
        columns=tuple((c.name, c.type) for c in op.columns),
        golden_params=dict(op.golden_params),
        ingestion_lag_s=op.ingestion_lag_s,
        estimate_max_rows=op.estimate_max_rows,
        cluster_reads=op.cluster_reads,
    )


def _spec(shaped: LiveSpecIn, *, namespace: str, source_name: str) -> Spec:
    header = {
        "description": shaped.description,
        "cards": {k: v.model_dump(mode="json") for k, v in sorted(shaped.cards.items())},
    }
    ops = {o.id: _operation_of(o) for o in shaped.operations}
    spec = Spec("", namespace, source_name, ops, header)
    return replace(spec, digest=spec_digest(canonical(spec)))


def _operation_refusals(
    op: Operation, at: str, *, limits: Limits, cluster_reads: bool, now: datetime
) -> list[SpecRefusal]:
    """Every rule of one operation; its golden parameters bind only once the rest hold."""
    bodies = [b for b in _BODIES if b in op.body]
    if len(bodies) != 1:
        return [SpecRefusal(at, "body", ", ".join(bodies) or "none")]
    if "endpoint" in op.body:
        return [SpecRefusal(f"{at}.endpoint", "body_unserved", op.id)]
    found = _param_refusals(op, at, limits)
    if "sql" in op.body and (fault := _statement_fault(op.body["sql"])):
        found.append(SpecRefusal(f"{at}.sql", "statement", fault))
    found += _placeholder_refusals(op, at)
    if op.estimate_max_rows is not None and op.estimate_max_rows > limits.estimate_max_rows:
        found.append(SpecRefusal(f"{at}.estimate_max_rows", "limit", "estimate_max_rows"))
    if op.cluster_reads and not cluster_reads:
        found.append(SpecRefusal(f"{at}.cluster_reads", "limit", "cluster_reads"))
    if dup := next((a for i, a in enumerate(op.audience) if a in op.audience[:i]), None):
        found.append(SpecRefusal(f"{at}.audience", "audience", dup))
    if not found and not isinstance(bound := bind(op, op.golden_params, now, limits=limits), Bound):
        found.append(SpecRefusal(f"{at}.golden_params.{bound.param}", "golden_params", bound.param))
    return found


def parse_spec(
    raw: Mapping[str, Any],
    *,
    namespace: str,
    source_name: str,
    limits: Limits,
    now: datetime,
    cluster_reads: bool = False,
    attest_read_posts: Sequence[str] = (),
) -> Spec | list[SpecRefusal]:
    """The ClickHouse engine's spec parser: the spec, or every refusal. A shape the
    model refuses is one `shape` refusal for each error, at its field path and with its
    error type. `cluster_reads`: whether the live source lets an operation read across
    the cluster. `attest_read_posts` is a mapped engine's option, refused here."""
    try:
        shaped = LiveSpecIn.model_validate(raw)
    except ShapeError as e:
        return [
            SpecRefusal(_path(err["loc"]), "shape", err["type"])
            for err in e.errors(include_url=False, include_input=False, include_context=False)
        ]
    found: list[SpecRefusal] = []
    if attest_read_posts:
        found.append(SpecRefusal("attest_read_posts", "attest", "attest_read_posts"))
    seen: set[str] = set()
    for i, op_in in enumerate(shaped.operations):
        at = f"operations[{i}]"
        mine = [SpecRefusal(f"{at}.id", "duplicate_id", op_in.id)] if op_in.id in seen else []
        if op_in.id == ADHOC_OPERATION:
            mine.append(SpecRefusal(f"{at}.id", "reserved_id", op_in.id))
        seen.add(op_in.id)
        mine += _operation_refusals(
            _operation_of(op_in), at, limits=limits, cluster_reads=cluster_reads, now=now
        )
        found += [replace(r, operation=op_in.id) for r in mine]
    return found or _spec(shaped, namespace=namespace, source_name=source_name)


def stored_spec(raw: Mapping[str, Any], *, namespace: str, source_name: str) -> Spec | None:
    """A spec as its stored rows give it, in canonical form; its digest is recomputed.
    None when the rows no longer hold the spec's shape."""
    try:
        shaped = LiveSpecIn.model_validate(raw)
    except ShapeError:
        return None
    return _spec(shaped, namespace=namespace, source_name=source_name)


def stored_operation(raw: Mapping[str, Any]) -> Operation | None:
    """An operation as its stored definition gives it; None for one that no longer holds
    an operation's shape."""
    try:
        return _operation_of(LiveOperationIn.model_validate(raw))
    except ShapeError:
        return None


# ---- the canonical form


def _canonical_param(p: Param) -> dict[str, Any]:
    return {
        "name": p.name,
        "type": p.type,
        "required": p.required,
        "min": p.min,
        "max": p.max,
        "max_length": p.max_length,
        "pattern": p.pattern,
        "values": list(p.values),
        "max_range_s": p.max_range_s,
        "pair": p.pair,
        "narrows": p.narrows,
        "description": p.description,
    }


def canonical_operation(op: Operation) -> dict[str, Any]:
    """An operation as `LiveOperationIn` dumps it: its stored definition."""
    return {
        "id": op.id,
        "kind": op.kind,
        "title": op.title,
        "description": op.description,
        "tags": list(op.tags),
        **{b: op.body.get(b) for b in _BODIES},
        "params": [_canonical_param(p) for p in op.params],
        "columns": [{"name": n, "type": t} for n, t in op.columns],
        "golden_params": dict(op.golden_params),
        "ingestion_lag_s": op.ingestion_lag_s,
        "estimate_max_rows": op.estimate_max_rows,
        "cache_ttl_s": op.cache_ttl_s,
        "audience": list(op.audience),
        "cluster_reads": op.cluster_reads,
    }


def canonical(spec: Spec) -> dict[str, Any]:
    """The spec as `LiveSpecIn` dumps it: the card texts by table, the operations by id,
    each parameter in declared order. Its digest covers the card texts and every
    operation, so a changed word anywhere is another spec."""
    return {
        "description": spec.header.get("description"),
        "cards": dict(sorted(spec.header.get("cards", {}).items())),
        "operations": [canonical_operation(spec.operations[i]) for i in sorted(spec.operations)],
    }


# ---- what an approval would change

# The keys a person approving reads first: who may run it, then what runs.
_FIRST: Final = ("audience", "sql", "view", "endpoint", "params", "columns")
# What a first spec is compared with.
_NO_SPEC: Final[Mapping[str, Any]] = {"description": None, "cards": {}, "operations": []}


@dataclass(frozen=True, slots=True)
class OpChange:
    id: str
    change: Literal["added", "changed", "removed"]
    # The canonical keys that differ.
    fields: tuple[str, ...]
    # Those keys' values in the active spec, or the whole operation when removed.
    before: dict[str, Any] | None
    # Those keys' values in the new spec, or the whole operation when added.
    after: dict[str, Any] | None
    widens_audience: bool = False


@dataclass(frozen=True, slots=True)
class HeaderChange:
    # "description", "cards"
    fields: tuple[str, ...]
    before: dict[str, Any]
    after: dict[str, Any]


@dataclass(frozen=True, slots=True)
class SpecDiff:
    added: tuple[str, ...]
    changed: tuple[str, ...]
    removed: tuple[str, ...]
    changes: tuple[OpChange, ...]
    header: HeaderChange | None


def audience_widens(old: Sequence[str], new: Sequence[str]) -> bool:
    """Whether `new` may admit someone `old` did not: an empty audience admits every
    reader of the namespace, a writer's role covers an admin's, and any other entry not
    in `old` widens (a subject is never proven covered by a role)."""
    if not old:
        return False
    if not new:
        return True
    return any(e not in old and not (e == "role:admin" and "role:writer" in old) for e in new)


def _changed(op_id: str, old: dict[str, Any], new: dict[str, Any]) -> OpChange:
    keys = [*_FIRST, *(k for k in old if k not in _FIRST)]
    fields = tuple(k for k in keys if old.get(k) != new.get(k))
    return OpChange(
        op_id,
        "changed",
        fields,
        before={k: old.get(k) for k in fields},
        after={k: new.get(k) for k in fields},
        widens_audience=audience_widens(old["audience"], new["audience"]),
    )


def spec_diff(active: Spec | None, new: Spec) -> SpecDiff:
    """What approving `new` changes against the `active` spec (None: no spec, against
    which every operation is added), operation by operation on their canonical forms, and
    in the card texts."""
    before = canonical(active) if active is not None else _NO_SPEC
    after = canonical(new)
    old_ops = {o["id"]: o for o in before["operations"]}
    new_ops = {o["id"]: o for o in after["operations"]}
    changes: list[OpChange] = []
    for op_id in sorted(old_ops.keys() | new_ops.keys()):
        old, cur = old_ops.get(op_id), new_ops.get(op_id)
        if old is None:
            changes.append(OpChange(op_id, "added", tuple(cur or ()), None, cur))
        elif cur is None:
            changes.append(OpChange(op_id, "removed", tuple(old), old, None))
        elif old != cur:
            changes.append(_changed(op_id, old, cur))
    header_fields = tuple(k for k in ("description", "cards") if before[k] != after[k])
    header = (
        HeaderChange(
            header_fields,
            before={k: before[k] for k in header_fields},
            after={k: after[k] for k in header_fields},
        )
        if header_fields
        else None
    )

    def ids(change: str) -> tuple[str, ...]:
        return tuple(c.id for c in changes if c.change == change)

    return SpecDiff(ids("added"), ids("changed"), ids("removed"), tuple(changes), header)
