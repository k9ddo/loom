"""Audit plane — query `loom.audit_log` scoped to (org, namespace).

The audit log carries a per-row SHA-256 tamper-evident hash (NOT a
hash chain — see `server/observability/audit.py` header for the
rationale). This op surfaces rows for the caller's tenancy with
optional filtering and keyset pagination. Hash re-verification runs
in the `audit_verifier` worker, not here.

Required role: VIEWER — the handler self-scopes (platform/org admins
see org-wide; everyone else only their accessible namespaces).
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated

from pydantic import BaseModel, Field

from server.operations.read_projection import ProjectedRow
from server.operations.reply_shape import ReplyResume

_MAX_LIMIT = 500
_DEFAULT_LIMIT = 50
# As many actors as one page filters on: a principal has two spellings, the bare
# subject an audited op's row holds and the `kind:subject` of a memory write's row.
_MAX_ACTORS = 20  # not a setting: the bound of one bound array of exact values


class AuditListInput(ReplyResume):
    org: str
    # None: every namespace the caller may read; naming one it cannot read gives an empty page.
    namespace: str | None = None
    event_type: str | None = None  # exact match
    actor: list[Annotated[str, Field(min_length=1, max_length=512)]] | None = Field(
        default=None,
        min_length=1,
        max_length=_MAX_ACTORS,
        description="Only rows whose actor is exactly one of these (a subject, or"
        " `human:<subject>` or `process:<subject>` on a memory write's row), at most 20;"
        " unset: every actor.",
    )
    since: datetime | None = None  # only rows ts >= since
    # At most this many rows per page, newest first; 1 to 500.
    limit: int = Field(default=_DEFAULT_LIMIT, ge=1, le=_MAX_LIMIT)
    cursor: str | None = None  # opaque token from prior page
    # The output fields the caller reads (a whitelist
    # resolved against the row model; an unknown name is a 422); unset, every
    # field. Every list operation is projectable.
    fields: list[str] | None = Field(default=None, fail_fast=True)
    document: str | None = Field(
        None,
        min_length=1,
        max_length=2048,
        description="Only the rows about one document: its address, or a Drive or Slack link"
        " to it; needs `namespace` and a namespace admin; default all rows.",
    )
    document_source: str | None = Field(
        None,
        min_length=1,
        max_length=32,
        description="With document_day: only the rows about this source's documents whose"
        " item time (a meeting's start) falls on that UTC day, at most 100 documents; needs"
        " `namespace` and a namespace admin; not with `document`; default none.",
    )
    document_day: date | None = Field(
        None,
        description="The UTC day document_source's documents started on, YYYY-MM-DD; default none.",
    )


class AuditListRow(ProjectedRow):
    ts: datetime
    event_type: str
    org: str
    namespace: str
    actor: str
    # JSON string; caller decides whether to deserialize. An `erasure.failed` `error` or
    # `erasure.abandoned` `last_error` an older build wrote with the driver's text is
    # cut to the step and the error's kind. A `memory.copy_rule.run` row's counts of
    # the rule's source namespace are withheld from a caller who does not read that
    # source, and the subject then carries `source_counts: "withheld"`. `row_hash`
    # covers the stored subject, not the returned one.
    subject: str
    request_id: str
    row_hash: str


class AuditListOutput(BaseModel):
    # The page of audit rows, newest first (ties broken by `request_id`).
    rows: list[AuditListRow]
    # Pass back as `cursor` for the next, older page; None when this page is the last.
    next_cursor: str | None = None
    # With `document`, or `document_source` with `document_day`: the sha256 of each
    # address the rows were matched on, so a client tells which list of an exclusion row
    # (`address_sha256s` or `released_sha256s`) names the document; null otherwise.
    document_sha256s: list[str] | None = None
