"""Wire models of the schema-check ops: what a shared memory or a document of the
namespace declares about a registered source.

A target is `target_kind`, `target_key` and `agent`. It addresses only content the
namespace shares: a target has no `user_id` or `session_id`, so one user's or one
session's memory, and one user's document, is not found. No 2xx answer carries content
or a content hash; an admin reads the hash from `memory.get` or `knowledge.get`, the
reads that enforce access to content, and sends it back as `if_match_sha256`.
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field

from server.knowledge.domain.schema_checks import (
    MAX_OBJECTS,
    Finding,
    Outcome,
    Reason,
    State,
    TargetKind,
)
from server.operations.reply_shape import ReplyResume


class SchemaCheckObject(BaseModel):
    """One column the content depends on."""

    database: str
    table: str
    column: str
    # '' (the column must exist), a type family (`String`, `UInt`, `Int`, `Float`,
    # `DateTime`, `UUID`, `JSON`, `Array(X)`) or an exact type. A `Nullable` or
    # `LowCardinality` wrapper is removed before it is stored.
    type: str = ""


class SchemaCheckFinding(BaseModel):
    """One declared object a run found not as declared."""

    database: str
    table: str
    column: str
    # 'not_granted': the credential may not read the table or the column, or its
    # database is outside the source's allowlist. 'table_missing', 'column_missing':
    # the source holds no such table or column. 'type_changed': the live type does not
    # satisfy the declared one.
    finding: Finding
    # The declared type; '' declares only that the column exists.
    expected: str = ""
    # The column's type on the source, cut to 128 characters; set on 'type_changed'.
    live_type: str = ""


class SchemaCheckLastResult(BaseModel):
    """The target's newest result without its findings, which
    knowledge.schema_checks.get serves."""

    result_id: str
    outcome: Outcome
    # Why the run could not judge; null unless `outcome` is 'unable'.
    reason: Reason | None = None
    checked_at: datetime
    # Whether the run read the content the target holds now.
    of_current_content: bool
    # Whether the run evaluated the definition attached now.
    of_current_definition: bool


class SchemaCheckResult(BaseModel):
    """One run of a schema check: what the source said of the declared objects."""

    result_id: str
    # The definition the run evaluated.
    definition_id: str
    # The name of the registration the definition names.
    source: str
    # An opaque id of the registration the run used: two results with the same id used
    # the same registration. Empty when the run found no live registration.
    source_id: str = ""
    # 'passed': every declared object is granted, present and of its declared type.
    # 'drift': a declared table or column is gone, or a type changed. 'unable': the run
    # could not judge, and `reason` says why.
    outcome: Outcome
    # 'source_unavailable', 'access_refused', 'grants_unreadable', 'timeout' or
    # 'source_removed'; null unless `outcome` is 'unable'.
    reason: Reason | None = None
    checked_at: datetime
    # The principal that ran the check; '<erased>' after its user was erased.
    checked_by: str
    # Whether the run read the content the target holds now.
    of_current_content: bool
    # Whether the run evaluated the definition attached now.
    of_current_definition: bool
    # The version of the content the run read.
    target_version: int
    # `target_version` as a decimal string: a memory version is above 2^53.
    target_version_text: str
    # How many declared objects were as declared.
    ok_count: int
    # The declared objects that were not, sorted by database, table and column.
    findings: list[SchemaCheckFinding] = Field(default_factory=list)


class SchemaCheckSetInput(BaseModel):
    """Attach a schema check to a shared memory or a document: the tables and columns of
    a registered source its content depends on. An empty `objects` detaches the check."""

    org: str
    namespace: str
    # 'memory': a shared memory of the namespace. 'document': a document of the
    # namespace that belongs to no one user.
    target_kind: TargetKind
    # The memory key, or the document's `source_uri`.
    target_key: str
    # The agent of the memory row, part of its address; not read for a document, which
    # is one row whatever agent the call carries.
    agent: str = "-"
    # The `content_sha256` served with the content that was read (memory.get's for a
    # memory, knowledge.get's for a document), required with a non-empty `objects`.
    # Other live content answers 409 with the current hash and writes nothing.
    if_match_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    # The name of a source registered for the namespace with knowledge.query_history.add,
    # of either form; required with a non-empty `objects`.
    source: str = Field(default="", max_length=100)
    # The columns the content depends on, at most 200 in at most 20 tables, each in a
    # database of the source; an empty list detaches the check.
    objects: list[SchemaCheckObject] = Field(max_length=MAX_OBJECTS)


class SchemaCheckItem(BaseModel):
    target_kind: TargetKind
    target_key: str
    agent: str = "-"
    # The registration the check names. The check stores the name alone.
    source: str
    # The declaration as it is stored: sorted by database, table and column.
    objects: list[SchemaCheckObject]
    definition_id: str
    # The principal that wrote the definition; '<erased>' after its user was erased.
    defined_by: str
    defined_at: datetime
    # Whether the definition was written for the content the target holds now; false
    # for a `missing` target.
    of_current_content: bool
    # 'missing': the target holds no content a check can bind (it was deleted or
    # superseded, it is one user's, it is a document stored without a content hash, or
    # it is a memory whose hash is withheld). 'out_of_date': the content changed since
    # the definition was written. 'passed', 'drift', 'unable': the outcome of the newest
    # result, when that run read the current content under this definition.
    # 'never_run': no such result.
    state: State
    # The target's newest result, whatever content and definition it was run for; null
    # for a target that was never run.
    last_result: SchemaCheckLastResult | None = None


class SchemaCheckSummary(BaseModel):
    """An attached check as the list serves it: the item without `objects` and
    `defined_by`, which knowledge.schema_checks.get serves."""

    target_kind: TargetKind
    target_key: str
    agent: str = "-"
    source: str
    definition_id: str
    defined_at: datetime
    of_current_content: bool
    state: State
    # The target's newest result, without findings; null for a target never run.
    last_result: SchemaCheckLastResult | None = None


class SchemaCheckSetOutput(BaseModel):
    # False when the stored check already says what was sent, or a detach found no
    # check: nothing was written.
    changed: bool
    # The attached check; null after a detach.
    item: SchemaCheckItem | None = None


class SchemaCheckGetInput(ReplyResume):
    """The schema check attached to a shared memory or a document, with its state."""

    org: str
    namespace: str
    # 'memory': a shared memory of the namespace. 'document': a document of the
    # namespace that belongs to no one user.
    target_kind: TargetKind
    # The memory key, or the document's `source_uri`.
    target_key: str
    # The agent of the memory row; not read for a document.
    agent: str = "-"
    # Only results checked before this time; omitted reads from the newest. Send the
    # `next_before` of the page before.
    before: datetime | None = None
    # Results in one answer, 1 to 100; default 20.
    limit: int = Field(default=20, ge=1, le=100)


class SchemaCheckGetOutput(BaseModel):
    # False for a target with no attached check, a detached one included.
    found: bool
    # The attached check with its declared objects and its state; null when `found`
    # is false.
    item: SchemaCheckItem | None = None
    # The target's results, newest first, each with its findings; empty when `found`
    # is false.
    results: list[SchemaCheckResult] = Field(default_factory=list)
    # The `before` of the next page; null when no older result exists.
    next_before: datetime | None = None


class SchemaCheckRunInput(BaseModel):
    """Run the schema check attached to a shared memory or a document against its
    source now. The answer is the result: a run that finds drift is a successful
    call."""

    org: str
    namespace: str
    # 'memory': a shared memory of the namespace. 'document': a document of the
    # namespace that belongs to no one user.
    target_kind: TargetKind
    # The memory key, or the document's `source_uri`.
    target_key: str
    # The agent of the memory row; not read for a document.
    agent: str = "-"


class SchemaCheckRunOutput(BaseModel):
    # The attached check, its state now this result's outcome.
    item: SchemaCheckItem
    # What the run saw. It is stored before it is answered.
    result: SchemaCheckResult


class SchemaCheckListInput(ReplyResume):
    """Every schema check attached in the namespace, ordered by target, each with its
    state. The list is whole: a namespace holds at most 500 checks."""

    org: str
    namespace: str
    # Only checks in one of these states; empty lists every state.
    state: list[State] = Field(default_factory=list, fail_fast=True)


class SchemaCheckCounts(BaseModel):
    """Counts over every attached check of the namespace, whatever the `state` filter."""

    total: int = 0
    # Checks per state; a state with no check is left out.
    by_state: dict[str, int] = Field(default_factory=dict)


class SchemaCheckListOutput(BaseModel):
    # The attached checks whose state is in `state`, ordered by target kind, key and
    # agent.
    items: list[SchemaCheckSummary] = Field(default_factory=list)
    # How many checks are attached and how many are in each state, whatever `state`
    # keeps.
    counts: SchemaCheckCounts = Field(default_factory=SchemaCheckCounts)
