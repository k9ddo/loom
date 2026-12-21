"""What a client does after an assistant error: one fixed next step and outcome per refusal.

Every error the assistant answers, on `assistant.ask` over HTTP and MCP and on its chat
route, carries `detail.outcome` (what happened, in the vocabulary a client acts on) and
`detail.next_step` (one fixed sentence for the person asking, with only a wait in seconds
filled in). The row decides `category` and `retryable` where it names them. Loom keeps
the one copy of this table: clients show the sentence as sent and never map a code to
words themselves (docs/architecture/assistant.md, "Failures and next steps").
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final, Literal

from server.assistant.domain.limits import MAX_MESSAGE_CHARS
from server.core.errors import ANSWER_BOUNDS, ErrorCategory, default_code

Outcome = Literal[
    "duplicate",
    "rate_limited",
    "too_broad",
    "timeout",
    "error",
    "refused",
    "misconfigured",
    "disabled",
    "too_long",
]


@dataclass(frozen=True)
class OutcomeRow:
    outcome: Outcome
    # The sentence the person asking reads, verbatim; only "{n}" (seconds) is filled in.
    next_step: str
    # Whether asking again unchanged can succeed; None keeps the error's own `retryable`.
    retry_helps: bool | None
    # None keeps the error's own `category`.
    category: ErrorCategory | None


_UNAVAILABLE = "The assistant is unavailable right now; try again in a minute."
ROWS: Final[Mapping[str, OutcomeRow]] = {
    "duplicate": OutcomeRow(
        "duplicate", "This question is already being answered; use that answer.", False, "input"
    ),
    "rate": OutcomeRow(
        "rate_limited", "Too many questions right now; try again in {n} s.", True, "capacity"
    ),
    "daily": OutcomeRow(
        "rate_limited", "Today's answer budget is spent; try again later.", True, "capacity"
    ),
    "slots": OutcomeRow(
        "rate_limited", "The assistant is busy; try again in {n} s.", True, "capacity"
    ),
    "too_broad": OutcomeRow(
        "too_broad",
        "This question needs more reading than one answer allows; narrow it to a source, "
        "channel or date range.",
        False,
        "input",
    ),
    "deadline": OutcomeRow(
        "timeout",
        "This answer took too long; narrow the question or try again.",
        True,
        "dependency",
    ),
    "unchecked": OutcomeRow(
        "error", "The answer's sources could not be checked; ask again.", True, "dependency"
    ),
    "failed": OutcomeRow(
        "error", "A search or the model failed; try again in a minute.", True, "dependency"
    ),
    "unavailable": OutcomeRow("error", _UNAVAILABLE, None, None),
    "refused": OutcomeRow("refused", "You don't have access to these sources.", False, "auth"),
    "audience": OutcomeRow(
        "misconfigured",
        "This conversation is not set up for answers; the team has been told.",
        False,
        "configuration",
    ),
    "disabled": OutcomeRow(
        "disabled", "Answers are switched off right now.", False, "configuration"
    ),
    "misconfigured": OutcomeRow(
        "misconfigured",
        "The assistant is misconfigured; the team has been told.",
        False,
        "configuration",
    ),
    "too_long": OutcomeRow(
        "too_long",
        f"Your message is over {MAX_MESSAGE_CHARS:,} characters; send the relevant part.",
        False,
        "input",
    ),
    "namespaces": OutcomeRow(
        "misconfigured", "The request names too many namespaces.", False, "input"
    ),
    "turn_key": OutcomeRow("misconfigured", "The request's turn key is invalid.", False, "input"),
    "other": OutcomeRow("error", _UNAVAILABLE, None, None),
}

_BY_REASON: Final[Mapping[tuple[str, str], str]] = {
    ("ANSWER_ALREADY_STARTED", "running"): "duplicate",
    ("ANSWER_ALREADY_STARTED", "completed"): "duplicate",
    ("RATE_LIMITED", "daily_cap"): "daily",
    ("OVERLOADED", "answer_slots"): "slots",
    # A bound ran out: the question needs more than one answer may read.
    **{("ASSISTANT_UPSTREAM_FAILED", r): "too_broad" for r in ANSWER_BOUNDS},
    ("ASSISTANT_UPSTREAM_FAILED", "deadline"): "deadline",
    ("ASSISTANT_UPSTREAM_FAILED", "unverified_citation"): "unchecked",
    ("ASSISTANT_UPSTREAM_FAILED", "unknown_name"): "unchecked",
    ("ASSISTANT_UPSTREAM_FAILED", "tool_failed"): "failed",
    ("ASSISTANT_UPSTREAM_FAILED", "model_failed"): "failed",
    # The model asked for a call outside the answer's plan: to the asker, a failed model.
    ("ASSISTANT_UPSTREAM_FAILED", "tool_outside_plan"): "failed",
    ("ASSISTANT_UPSTREAM_FAILED", "provider_refused"): "misconfigured",
    ("BACKEND_UNAVAILABLE", "spend_unread"): "unavailable",
    ("AUTH_INSUFFICIENT", "subject_refused"): "refused",
    **{
        ("AUTH_INSUFFICIENT", r): "misconfigured"
        for r in ("token_expires_soon", "narrowed", "org_wide", "no_read")
    },
    ("VALIDATION_FAILED", "question_too_long"): "too_long",
    ("VALIDATION_FAILED", "namespaces_over_limit"): "namespaces",
    ("VALIDATION_FAILED", "turn_key_invalid"): "turn_key",
}
# Reasons that decide the row whatever the code.
_ANY_CODE: Final[Mapping[str, str]] = {
    "audience_unresolved": "audience",
    "audience_required": "audience",
}
_BY_CODE: Final[Mapping[str, str]] = {
    "ANSWER_ALREADY_STARTED": "duplicate",
    "RATE_LIMITED": "rate",
    "OVERLOADED": "slots",
    "ASSISTANT_UPSTREAM_FAILED": "failed",
    "ASSISTANT_UNAVAILABLE": "unavailable",
    "BACKEND_UNAVAILABLE": "unavailable",
    "SCHEMA_PENDING": "unavailable",
    "MODEL_CALLS_DISABLED": "disabled",
    "ASSISTANT_SELF_CALL": "misconfigured",
    # The 401: the credential itself failed.
    "AUTH_INVALID": "misconfigured",
    "AUTH_INSUFFICIENT": "misconfigured",
    "VALIDATION_FAILED": "misconfigured",
    # MCP's own refusals of a call HTTP refuses with one of the two codes above.
    "NAMESPACE_NOT_ACCESSIBLE": "misconfigured",
    "ORG_MISMATCH": "misconfigured",
    "UNKNOWN_ARGUMENT": "misconfigured",
}
# Every reason the table names: the bounded label set of the refusals counter.
REASONS: Final[frozenset[str]] = frozenset(r for _, r in _BY_REASON) | frozenset(_ANY_CODE)
# The refusals that say an access check could not run carry `retryable: true`: the caller
# may be allowed, so they read as the server's fault, never as a missing grant.
_ACCESS_CODES: Final = frozenset({"AUTH_INSUFFICIENT", "NAMESPACE_NOT_ACCESSIBLE"})


def outcome_row(code: str, reason: str = "") -> OutcomeRow:
    """The row of an error `code` with `reason` ('' for none): the pair's own row, else
    the reason's, else the code's, else the row of any other error."""
    key = _BY_REASON.get((code, reason)) or _ANY_CODE.get(reason) or _BY_CODE.get(code)
    return ROWS[key or "other"]


def next_step(row: OutcomeRow, retry_after_s: Any = None) -> str:
    """`row`'s sentence with "{n}" filled from `retry_after_s` (at least 1 second)."""
    try:
        wait = max(1, int(retry_after_s or 1))
    except (TypeError, ValueError):
        wait = 1
    return row.next_step.replace("{n}", str(wait))


def _listed(detail: Mapping[str, Any]) -> list[Any]:
    errors = detail.get("errors")
    return errors if isinstance(errors, list) else []


def _unverified(code: str, detail: Mapping[str, Any]) -> bool:
    return code in _ACCESS_CODES and detail.get("retryable") is True


def infer_reason(code: str, detail: Mapping[str, Any]) -> str:
    """The reason an error `code` with `detail` implies when its raiser set none, '' for
    none: `question_too_long` for a validation refusal whose listed errors hold the
    question over its length, `no_read` for an access refusal whose check ran."""
    if code == "VALIDATION_FAILED" and any(
        isinstance(e, Mapping)
        and list(e.get("loc") or ()) == ["question"]
        and e.get("type") == "string_too_long"
        for e in _listed(detail)
    ):
        return "question_too_long"
    if code in _ACCESS_CODES and not _unverified(code, detail):
        return "no_read"
    return ""


def annotated(detail: Mapping[str, Any], status: int) -> dict[str, Any]:
    """`detail` with `reason` (only when inferred), `outcome`, `next_step` and, where the
    row decides them, `category` and `retryable`, which override the error's own. A
    detail with no code takes the code its status implies. Idempotent: a second call
    changes nothing."""
    out = dict(detail)
    code = str(out.get("code") or default_code(status))
    if not out.get("reason") and (inferred := infer_reason(code, out)):
        out["reason"] = inferred
    # A check that could not run is the server's fault, not the caller's missing grant.
    if _unverified(code, out):
        row = ROWS["unavailable"]
    else:
        row = outcome_row(code, str(out.get("reason") or ""))
    out["outcome"] = row.outcome
    out["next_step"] = next_step(row, out.get("retry_after_s"))
    if row.retry_helps is not None:
        out["retryable"] = row.retry_helps
    if row.category is not None:
        out["category"] = row.category
    return out
