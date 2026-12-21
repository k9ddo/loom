"""An erasure's `failure_reason` as a requester reads it.

The saga writes `<step>: <Kind>`, `<step>: <CODE>: <message>`, a bare `<Kind>` or
`<CODE>: <message>` outside a step, a residue failure with its counts, or
NONCURRENT_UNEXPIRED_REASON when the only residue is noncurrent versions; recovery
writes `max_attempts (N) exceeded`, then `; last: <reason>`; `loom reconcile` writes
REPLAY_PENDING_REASON while it replays an erasure after a restore. A build from before the
error kind rule stored the driver's text after the kind, and that text can carry a
statement or a server address, so a reason is cut to these shapes wherever it is read.

Pure and I/O-free.
"""

from __future__ import annotations

import json

from server.code.domain.repo_groups import EDIT_OPS, scoped_audit_subject
from server.core.errors import stored_caller_text
from server.memory.domain.copy_rules import (
    RUN_EVENT,
    SOURCE_NAMING_EVENTS,
    scoped_run_subject,
    unnamed_source,
)

# The failure_reason prefix of the recovery worker's terminal row: a saga at
# its attempts budget whose row does not start with it was never abandoned.
ABANDONED_REASON_PREFIX = "max_attempts ("
# The failure_reason of a ClickHouse row `loom reconcile` writes before it replays a
# completed erasure (`server.erasure.app.replay`): the recovery worker never resumes it,
# since the reconcile owns it and a resumed saga's census would count the user's writes
# made after the erasure. A completed run replaces it; one that failed leaves it.
REPLAY_PENDING_REASON = "replay after a restore pending: run loom reconcile again"
# The failure_reason of a namespace erasure whose only residue is the erased originals'
# noncurrent versions in a versioned document bucket that no lifecycle rule expires: no
# step can delete them, so the saga fails until an operator adds the rule.
NONCURRENT_UNEXPIRED_REASON = (
    "Erased originals stay as earlier versions in the document bucket, which has no "
    "noncurrent-version expiry. An operator adds one (loom doctor names it on its "
    "document_bucket_lifecycle line); the next recovery pass then completes this erasure, "
    "or `loom erasure-re-verify --id <this erasure's id> --resume` does once recovery has "
    "stopped retrying it."
)
# The reasons kept whole wherever they are read, alone or as an abandoned saga's last.
_WHOLE_REASONS = frozenset({REPLAY_PENDING_REASON, NONCURRENT_UNEXPIRED_REASON})
# A speaker saga's run that stopped before its budget ran out: the recovery worker
# resumes the row at its next pass, whatever its age.
SPEAKER_HANDED_OFF = "speaker run handed off; the next erasure_recovery pass resumes it"
# What separates an abandoned saga's head from the last reason it failed with.
LAST_REASON_SEP = "; last: "

_RESIDUE_KIND = "ErasureResidueError"
# What a reader gets for a stored reason in none of the shapes: its text is not shown.
UNSHOWN_REASON = "the saga failed; the error is in the server log"


def caller_reason(reason: str) -> str:
    """`reason` cut to the shapes the module docstring names; a reason in none of
    them reads as empty, and an abandoned saga's head is kept whole."""
    if reason in _WHOLE_REASONS:
        return reason
    if reason.startswith(ABANDONED_REASON_PREFIX):
        head, _, last = reason.partition(LAST_REASON_SEP)
        last = _one_reason(last)
        return f"{head}{LAST_REASON_SEP}{last}" if last else head
    return _one_reason(reason)


def shown_reason(reason: str) -> str:
    """`caller_reason` for a reader: a reason it cuts to nothing reads as
    UNSHOWN_REASON, so a failed saga never shows an empty reason."""
    return caller_reason(reason) or (UNSHOWN_REASON if reason else "")


# The subject field of each audit event that carries an erasure's failure reason. A
# build before the error-kind rule wrote the driver's text there.
_REASON_FIELDS = {"erasure.failed": "error", "erasure.abandoned": "last_error"}


def caller_audit_subject(
    event_type: str,
    subject: str,
    *,
    readable_sources: frozenset[str] = frozenset(),
    listed_members: frozenset[str] = frozenset(),
) -> str:
    """An audit row's subject as `audit.list`, `erasure.export` and a snapshot's audit
    tail return it: an erasure's failure reason cut by `shown_reason`, a copy's
    subject by who reads its source, a repository group edit's by which of its
    members `code.repos` lists to the caller, any other subject as stored.

    A copy rule run's subject counts the memories of the rule's source namespace, and
    it, a rule save's and a copy's (`memory.copy_to`, `memory.cross_promote`) name that
    namespace in `from_namespace` (`SOURCE_NAMING_EVENTS`). Each is answered as stored,
    byte for byte, when its source is in `readable_sources`, the source namespaces the
    caller reads, and a save's or a copy's also when it names none. Otherwise the fields
    that name the source are blank (`unnamed_source`) and a run's counts are withheld
    (`scoped_run_subject`); a run subject that is not a JSON object is withheld whole,
    since its source cannot be read from it. A group edit's subject
    names only the members in `listed_members` and counts the others
    (`scoped_audit_subject`). Each default withholds."""
    if event_type in EDIT_OPS:
        return scoped_audit_subject(subject, listed_members)
    if event_type in SOURCE_NAMING_EVENTS:
        return _copy_subject(event_type, subject, readable_sources)
    field = _REASON_FIELDS.get(event_type)
    if field is None:
        return subject
    try:
        parsed = json.loads(subject)
    except ValueError:
        return subject
    if not isinstance(parsed, dict) or not isinstance(parsed.get(field), str):
        return subject
    cut = shown_reason(parsed[field])
    if cut == parsed[field]:
        return subject
    return json.dumps({**parsed, field: cut}, sort_keys=True)


def _copy_subject(event_type: str, subject: str, readable_sources: frozenset[str]) -> str:
    """`caller_audit_subject` of a row of `SOURCE_NAMING_EVENTS`."""
    try:
        parsed = json.loads(subject)
    except ValueError:
        parsed = None
    if not isinstance(parsed, dict):
        return (
            json.dumps(scoped_run_subject({}), sort_keys=True)
            if event_type == RUN_EVENT
            else subject
        )
    source = parsed.get("from_namespace")
    if source in ("", None) and event_type != RUN_EVENT:
        return subject
    if isinstance(source, str) and source in readable_sources:
        return subject
    if event_type == RUN_EVENT:
        parsed = scoped_run_subject(parsed)
    return json.dumps(unnamed_source(parsed), sort_keys=True)


def _one_reason(reason: str) -> str:
    if reason in _WHOLE_REASONS:
        return reason
    step, _, rest = reason.partition(": ")
    if not ("." in step and all(part.isidentifier() for part in step.split("."))):
        step, rest = "", reason
    if step and rest.startswith(f"{_RESIDUE_KIND}: "):
        return reason
    error = stored_caller_text(rest)
    return f"{step}: {error}" if step and error else step or error


__all__ = [
    "ABANDONED_REASON_PREFIX",
    "LAST_REASON_SEP",
    "NONCURRENT_UNEXPIRED_REASON",
    "REPLAY_PENDING_REASON",
    "UNSHOWN_REASON",
    "caller_audit_subject",
    "caller_reason",
    "shown_reason",
]
