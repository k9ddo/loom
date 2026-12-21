"""What a live leg's final state means: for its breaker, its metric and the stable words
`knowledge.search` names a live source's outcome with.

One rule (`breaker_verdict`) judges every outcome, returned by a runner or raised: an
upstream that failed or ran out of time counts against the registration's breaker, an
answer counts for it, and an answer the upstream gave this one request (a limit, an
unknown identifier, a denied object) or a leg that never reached the upstream says
nothing of its health, so it frees the probe.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any, Final, Literal

from server.core.read_envelope import LEG_REASONS

# A leg's (state, reason) as `knowledge.search` names a live source's outcome: its
# `LiveSourceOutcome` vocabulary is stable, so a new leg state maps onto its words.
KNOWLEDGE_OUTCOME: Final[Mapping[tuple[str, str | None], tuple[str, str]]] = {
    ("searched", None): ("searched", ""),
    ("partial", "hits"): ("searched", "hits"),
    ("cut_off", "deadline"): ("cut_off", "time"),
    ("cut_off", "hits"): ("cut_off", "hits"),
    ("skipped", "budget"): ("skipped", "limit"),
    ("skipped", "source_limit"): ("skipped", "limit"),
    ("skipped", "owner"): ("skipped", "owner"),
    ("skipped", "kind"): ("skipped", "kind"),
    ("skipped", "not_configured"): ("skipped", "inactive"),
    ("unavailable", "breaker_open"): ("unavailable", ""),
    ("rate_limited", None): ("rate_limited", ""),
    ("unavailable", None): ("unavailable", ""),
    ("unavailable", "upstream_error"): ("unavailable", ""),
    ("unavailable", "reach_unverified"): ("unavailable", ""),
    ("not_found", None): ("not_found", ""),
}

# Upstream error classes that say the upstream is unhealthy; "" is an unclassified error
# (a native client's, a transient network failure).
_BREAKER_CLASSES: Final = frozenset({"", "timeout", "other"})
# The bounds an engine stops a leg at itself, which end an answer, not an outage.
_OWN_BOUNDS: Final = frozenset({"bytes", "hits", "series"})

# The fixed reasons a live call is refused with.
REFUSAL_REASONS: Final = frozenset(
    {
        "unknown_operation",
        "param_invalid",
        "required_filter_missing",
        "estimate_over_budget",
        "sql_disabled",
        "sql_refused",
        "upstream_error",
        "mapping_changed",
        "reply_budget_too_small",
        "registration_refused",
    }
)


# What a target's error says, in fixed words: the class a refusal names, never the
# target's text. `columns_mismatch` is no error code: a statement whose header differs from
# its operation's declared columns (`checks.golden_result`).
UpstreamClass = Literal[
    "unknown_identifier", "access_denied", "timeout", "limit", "columns_mismatch", "other"
]

# ClickHouse's error codes, by their names there. Domain code reads no `server.core.ch*`
# module (the package contract), so the ones `server.core.ch_errors` names as `*_CODE`
# are named here again, and a unit test holds the two equal.
NO_SUCH_COLUMN_IN_TABLE: Final = 16
UNKNOWN_FUNCTION: Final = 46
UNKNOWN_IDENTIFIER: Final = 47
UNKNOWN_TABLE: Final = 60
SYNTAX_ERROR: Final = 62
UNKNOWN_DATABASE: Final = 81
TOO_MANY_ROWS: Final = 158  # not a setting: ClickHouse's error code
TIMEOUT_EXCEEDED: Final = 159  # not a setting: ClickHouse's error code
READONLY: Final = 164
TOO_DEEP_AST: Final = 167
TOO_BIG_AST: Final = 168
QUOTA_EXCEEDED: Final = 201
TOO_MANY_SIMULTANEOUS_QUERIES: Final = 202
SOCKET_TIMEOUT: Final = 209  # not a setting: ClickHouse's error code
MEMORY_LIMIT_EXCEEDED: Final = 241  # not a setting: ClickHouse's error code
TOO_MANY_BYTES: Final = 307
QUERY_WAS_CANCELLED: Final = 394
TOO_MANY_ROWS_OR_BYTES: Final = 396
SETTING_CONSTRAINT_VIOLATION: Final = 452
ACCESS_DENIED: Final = 497
AUTHENTICATION_FAILED: Final = 516
NOTHING_TO_KILL: Final = 785  # not a setting: ClickHouse's error code

_CLASS_BY_CODE: Final[Mapping[int, UpstreamClass]] = {
    **dict.fromkeys(
        (
            NO_SUCH_COLUMN_IN_TABLE,
            UNKNOWN_FUNCTION,
            UNKNOWN_IDENTIFIER,
            UNKNOWN_TABLE,
            UNKNOWN_DATABASE,
        ),
        "unknown_identifier",
    ),
    **dict.fromkeys(
        (READONLY, SETTING_CONSTRAINT_VIOLATION, ACCESS_DENIED, AUTHENTICATION_FAILED),
        "access_denied",
    ),
    **dict.fromkeys((TIMEOUT_EXCEEDED, SOCKET_TIMEOUT, QUERY_WAS_CANCELLED), "timeout"),
    **dict.fromkeys(
        (
            TOO_MANY_ROWS,
            QUOTA_EXCEEDED,
            TOO_MANY_SIMULTANEOUS_QUERIES,
            MEMORY_LIMIT_EXCEEDED,
            TOO_MANY_BYTES,
            TOO_MANY_ROWS_OR_BYTES,
        ),
        "limit",
    ),
}


def upstream_class(code: int | None) -> UpstreamClass:
    """The class of a target's error code; `other` for any code not named, or none."""
    return _CLASS_BY_CODE.get(code, "other") if code is not None else "other"


def knowledge_outcome(state: str, reason: str | None) -> tuple[str, str]:
    """The `(status, reason)` `knowledge.search` names a leg's outcome with;
    `("unavailable", "")` for a state it has no words for."""
    return KNOWLEDGE_OUTCOME.get((state, reason), ("unavailable", ""))


def breaker_verdict(state: str, reason: str | None, cls: str = "") -> Literal["fail", "ok", "none"]:
    """`fail` for an upstream that failed (an `upstream_error` of class "", `timeout` or
    `other`) or a leg cut at its deadline; `ok` for an answer, one an engine stopped at
    its own bound included; `none`, which frees the probe, for every other outcome: a
    refusal, a skip, not found, rate limited, any other unavailable reason and an
    `upstream_error` the upstream gave this one request (`unknown_identifier`,
    `access_denied`, `limit`, `columns_mismatch`)."""
    if state == "unavailable" and reason == "upstream_error":
        return "fail" if cls in _BREAKER_CLASSES else "none"
    if state == "cut_off" and reason == "deadline":
        return "fail"
    if state in ("searched", "partial") or (state == "cut_off" and reason in _OWN_BOUNDS):
        return "ok"
    return "none"


def metric_reason(reason: str | None) -> str:
    """The leg counter's `reason` attribute, from a closed set: the reason when it is a
    leg reason or a refusal reason, "" for none and "other" for anything else."""
    if reason is None:
        return ""
    return reason if reason in LEG_REASONS or reason in REFUSAL_REASONS else "other"


# ---- the fixed sentences of a live call's refusals: each names the live source by its
# registered name and never holds upstream text, so a person reads `rewrite.text` and an
# agent the keys beside it.

REACH_UNVERIFIED: Final = "Loom could not verify your access to this live source right now; retry."
BREAKER_OPEN: Final = (
    "Live source {name} is paused after repeated upstream failures; "
    "retry after {retry_after_s:.0f} s."
)
REGISTRATION_REFUSED: Final = (
    "Live source {name} is not serving: its checks did not pass, are out of date, or its "
    "spec is not approved. A namespace admin sees why in the Live tab under Library → "
    "Sources."
)
TIME_FORMATS: Final = (
    "Times are now, now-1h (s, m, h, d or w) or an ISO 8601 time with Z or an offset."
)
# The same for an address that names nothing and one in a namespace the caller cannot read.
UNKNOWN_OPERATION: Final = "No operation {op} that you can read."
# The suggested addresses, in rank order.
CLOSE_MATCHES: Final = " Close matches: {ops}."
# Suggestions come from the first registrations by namespace and name; the rest are counted.
NOT_SEARCHED: Final = " {n} more live sources you can read were not searched for close matches."
# The same for a handle that names nothing and one another caller stored.
HANDLE_NOT_FOUND: Final = (
    "This result handle is unknown or belongs to another caller; run the live.query call "
    "that made it again."
)
HANDLE_EXPIRED: Final = (
    "This result handle expired at {expired_at}; run the live.query call that made it again."
)
REPLY_BUDGET_TOO_SMALL: Final = (
    "The first row of this call needs {min_reply_chars} characters, more than the reply "
    "budget allows ({bound_by}). Ask for fewer fields, or a larger reply_chars when the "
    "bound is the call's."
)
_JSON_VALUE: Final = " Send it as a JSON number or boolean, not as a string."
# The longest parameter name and identifier a sentence repeats.
_NAME_CHARS: Final = 64
_IDENTIFIER_CHARS: Final = 128


def upstream_error_text(name: str, cls: str, identifier: str | None) -> str:
    """The sentence of an `upstream_error`: its class, and the identifier it concerns when
    that matched one the live source declares (never the target's text)."""
    on = f" on {identifier[:_IDENTIFIER_CHARS]}" if identifier else ""
    return f"Live source {name} answered an error: {cls}{on}."


def _number(value: float) -> str:
    """A bound as a caller sends it: a whole one without a fraction or an exponent, any
    other in full."""
    return str(int(value)) if float(value).is_integer() else str(value)


def _range(schema: Mapping[str, Any]) -> str:
    low, high = schema.get("min"), schema.get("max")
    if low is not None and high is not None:
        return f" from {_number(low)} to {_number(high)}"
    if low is not None:
        return f" of at least {_number(low)}"
    if high is not None:
        return f" of at most {_number(high)}"
    return ""


def _strings(schema: Mapping[str, Any], each: str = "") -> str:
    out = f" of at most {schema['max_length']} characters{each}" if schema.get("max_length") else ""
    if schema.get("pattern"):
        out += f" matching {schema['pattern']}"
    return out


def kind_text(schema: Mapping[str, Any]) -> str:
    """What a parameter takes, in words, from its declaration (`spec.schema_of`)."""
    match schema["type"]:
        case "string":
            return f"a string{_strings(schema)}"
        case "int":
            return f"an integer{_range(schema)}"
        case "float":
            return f"a number{_range(schema)}"
        case "bool":
            return "true or false"
        case "datetime":
            return "a time"
        case "duration":
            return f"a duration in seconds or as <n>s, m, h or d{_range(schema)}"
        case "enum":
            return f"one of {', '.join(schema['values'])}"
        case "array_string":
            return f"a list of strings{_strings(schema, ' each')}"
        case "array_int":
            return "a list of integers"
    return str(schema["type"])


def param_invalid_text(
    param: str, schema: Mapping[str, Any] | None, value: Any, names: Sequence[str]
) -> str:
    """The sentence of a `param_invalid` refusal of `param`: a name the operation does
    not declare (`schema` None, naming the ones it takes from `names`), a required one
    left out (`value` None), or a value that does not fit. A time adds the formats it
    takes, and a number or boolean sent as a string says to send a JSON value."""
    shown = param[:_NAME_CHARS]
    if schema is None:
        takes = ", ".join(names) if names else "no parameters"
        return f"{shown} is not a parameter of this operation; it takes {takes}."
    kind = kind_text(schema)
    if value is None:
        text = f"Parameter {shown} is required; it takes {kind}."
    else:
        text = f"Parameter {shown} takes {kind}; the value sent does not fit."
    if schema["type"] == "datetime":
        text += f" {TIME_FORMATS}"
    elif schema["type"] in ("int", "float", "bool") and isinstance(value, str):
        text += _JSON_VALUE
    return text


_SPAN_UNITS: Final = (("d", 86_400), ("h", 3_600), ("min", 60))


def human_span(seconds: float) -> str:
    """A span written exactly, as a whole number of at least two days, hours or minutes,
    the largest unit that fits, else of seconds ("7 d", "24 h", "90 min", "45 s")."""
    n = math.ceil(seconds)
    unit, size = next(((u, s) for u, s in _SPAN_UNITS if n >= 2 * s and n % s == 0), ("s", 1))
    return f"{n // size} {unit}"


def rough_span(seconds: float) -> str:
    """A span rounded to the largest of days, hours and minutes it holds at least two of,
    else to seconds, with "about" when rounding changed it ("25 h", "about 21 d")."""
    unit, size = next(((u, s) for u, s in _SPAN_UNITS if seconds >= 2 * s), ("s", 1))
    n = round(seconds / size)
    return f"{n} {unit}" if n * size == seconds else f"about {n} {unit}"


def range_text(param: str, pair: str, max_range_s: float, requested_s: float | None) -> str:
    """The sentence of a `required_filter_missing` refusal: a time range whose start was
    left out (`requested_s` None), or one wider than the operation reads at once. The
    limit reads exactly; the span asked, which runs to now when its end is left out,
    reads rounded."""
    start, end, widest = param[:_NAME_CHARS], pair[:_NAME_CHARS], human_span(max_range_s)
    if requested_s is None:
        return (
            f"{start} is required: this operation reads at most {widest} at a time. "
            f"Send {start} and {end}."
        )
    return (
        f"The range from {start} to {end} spans {rough_span(requested_s)}, wider than this "
        f"operation's limit of {widest}. Narrow it and call again."
    )


def _names(params: Sequence[str]) -> str:
    """Parameter names as a sentence lists them: "a", "a and b", "a, b and c"."""
    if not params:
        return "the call's filters"
    shown = [p[:_NAME_CHARS] for p in params]
    return shown[0] if len(shown) == 1 else f"{', '.join(shown[:-1])} and {shown[-1]}"


def estimate_text(
    rows: int | None, ceiling: int, params: Sequence[str], *, of: str = "this operation"
) -> str:
    """The sentence of an `estimate_over_budget` refusal, naming the parameters that narrow
    the call and whose ceiling it is (`of`); `rows` None when the counts are withheld, so
    the sentence names none."""
    narrow = _names(params)
    if rows is None:
        return (
            f"This call would read more rows than {of}'s ceiling of {ceiling:,}. "
            f"Narrow {narrow} and call again."
        )
    return (
        f"This call would read about {rows:,} rows, over {of}'s ceiling of "
        f"{ceiling:,}. Narrow {narrow} and call again."
    )


# The hint of an answered call that read no rows over a time window.
EMPTY_WINDOW: Final = "No rows in this window; check the filters or widen the time range."


def field_invalid_text(field: str, columns: Sequence[str]) -> str:
    """The sentence of a `param_invalid` refusal of `fields`: a name that is no column of
    the operation, and the columns it answers."""
    return (
        f"{field[:_NAME_CHARS]} is not a column of this operation; it answers {', '.join(columns)}."
    )


# ---- ad hoc SQL: why a statement was refused, and the sentence that says so

# The rule an ad hoc statement broke: one the statement's text shows (the first six and
# `syntax`, and a table function, by-name lookup or subquery the text holds), or one the
# target's plan of it shows.
GuardRule = Literal[
    "multiple_statements",
    "leading_keyword",
    "show_target",
    "settings_clause",
    "format_clause",
    "parameter",
    "syntax",
    "table_function",
    "by_name_lookup",
    "subquery",
    "table_not_allowed",
    "table_not_attested",
    "required_filter",
    "unparsed",
    "too_complex",
    "unknown_identifier",
    "access_denied",
]

GUARD_SENTENCES: Final[Mapping[GuardRule, str]] = {
    "multiple_statements": (
        "Send one statement per call; this text holds more than one. Split it into separate calls."
    ),
    "leading_keyword": (
        "Ad hoc SQL runs SELECT, WITH … SELECT, DESCRIBE, SHOW TABLES, SHOW DATABASES, SHOW "
        "COLUMNS, SHOW CREATE and EXPLAIN ESTIMATE only. This statement starts with {subject}."
    ),
    "show_target": (
        "DESCRIBE, SHOW COLUMNS and SHOW CREATE TABLE take one allowed table name here."
    ),
    "settings_clause": (
        "Remove the SETTINGS clause: Loom sets the statement's settings. Quote an identifier "
        "named settings."
    ),
    "format_clause": "Remove the FORMAT clause: Loom chooses the reply format.",
    "parameter": (
        "Ad hoc SQL takes no parameters; write the value in the statement, or use a named "
        "operation."
    ),
    "syntax": (
        "The statement could not be read: {subject} at character {pos}. Fix it and call again."
    ),
    "table_function": (
        "Table functions are not run here; {subject}(…) was found. Use one of the operations "
        "below, or query an allowed table."
    ),
    "by_name_lookup": (
        "{subject} looks up a table, dictionary or setting by name and is not run here. Join "
        "the allowed table instead."
    ),
    "subquery": (
        "A scalar or EXISTS subquery, or an EXPLAIN in brackets, runs while the source plans "
        "the statement, before its plan is checked, so it is not sent. Put a subquery right "
        "after FROM, JOIN or IN, or name it in WITH name AS (…)."
    ),
    "table_not_allowed": "{subject} is not one of this live source's tables. Allowed: {allowed}.",
    "table_not_attested": (
        "EXPLAIN ESTIMATE is answered only for tables an admin attested; {subject} is not. "
        "Send the query itself with estimate_only instead."
    ),
    "required_filter": (
        "Reads of {subject} must filter on {column} in WHERE, PREWHERE or the join condition "
        "of the query that reads it. Add a condition on {column} and call again."
    ),
    "unparsed": "The statement's plan could not be checked. Simplify it and call again.",
    "too_complex": "The statement's plan is too large to check. Split it into smaller statements.",
    "unknown_identifier": (
        "{subject} is not known to the source. The schema of the allowed tables is below."
    ),
    "access_denied": (
        "The source's user may not read what this statement reads. The allowed tables are below."
    ),
}
SQL_DISABLED: Final = (
    "This live source runs named operations only; ad hoc SQL is off. Use one of the "
    "operations below."
)
# Added to an SQL refusal whose operations the caller's audience leaves none of.
NO_OPERATION_OPEN: Final = " No named operation of this live source is open to you."
# The subject of an `unknown_identifier` refusal whose name the source does not declare.
UNDECLARED_NAME: Final = "A name in the statement"
# The rule a target's error code names for an ad hoc statement's plan (`guard_rule`).
GUARD_RULE_BY_CODE: Final[Mapping[int, GuardRule]] = {
    **dict.fromkeys((TOO_MANY_ROWS_OR_BYTES, TOO_DEEP_AST, TOO_BIG_AST), "too_complex"),
    **dict.fromkeys(
        (
            NO_SUCH_COLUMN_IN_TABLE,
            UNKNOWN_FUNCTION,
            UNKNOWN_IDENTIFIER,
            UNKNOWN_TABLE,
            UNKNOWN_DATABASE,
        ),
        "unknown_identifier",
    ),
    ACCESS_DENIED: "access_denied",
    SYNTAX_ERROR: "syntax",
}
# The tables a `table_not_allowed` sentence lists, at most.
_ALLOWED_SHOWN: Final = 10
# The statement's own text a sentence repeats, at most.
_SUBJECT_CHARS: Final = 128


def guard_rule(code: int | None) -> GuardRule | None:
    """The rule a target's error with `code` refuses an ad hoc statement's plan with: the
    code's own (`GUARD_RULE_BY_CODE`), or `unparsed` for a code of no upstream class, the
    statement's own error. None for no code, or for a limit, a denial or a timeout, which
    the leg answers as its `upstream_error`."""
    if code is None:
        return None
    if (rule := GUARD_RULE_BY_CODE.get(code)) is not None:
        return rule
    return None if code in _CLASS_BY_CODE else "unparsed"


def guard_text(
    rule: GuardRule,
    *,
    subject: str = "",
    pos: int = 0,
    column: str = "",
    allowed: Sequence[str] = (),
) -> str:
    """The sentence of an SQL refusal for `rule`: `subject` is the name it concerns, `pos`
    a `syntax` refusal's character, `column` a required filter's and `allowed` the live
    source's tables, ten at most, then how many more."""
    shown = ", ".join(allowed[:_ALLOWED_SHOWN]) or "none"
    if len(allowed) > _ALLOWED_SHOWN:
        shown += f" and {len(allowed) - _ALLOWED_SHOWN} more"
    return GUARD_SENTENCES[rule].format(
        subject=subject[:_SUBJECT_CHARS],
        pos=pos,
        column=column[:_NAME_CHARS],
        allowed=shown,
    )


def adhoc_field_text(field: str) -> str:
    """The sentence of a `param_invalid` refusal of an ad hoc call that sent `params` or
    `fields`."""
    return (
        f"Ad hoc SQL takes no {field}: write the values and columns in the statement, or "
        "use a named operation."
    )
