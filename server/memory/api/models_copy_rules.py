"""Wire models for a namespace's copy rules: `memory.copy_rule.set`, `list`, `delete`
and `run`. Handlers are in server/memory/app/copy_rules.py."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

from server.memory.domain.copy_rules import RULE_ID_PATTERN, CopyRuleConditions
from server.operations.reply_shape import ReplyResume


class CopyRuleSchedule(BaseModel):
    # The rule may run unattended every this many hours, 1 to 720.
    every_hours: int
    # The rule's revision its owner previewed and consented to.
    revision: int
    # When the owner's consent to this interval and revision was stored (UTC).
    consented_at: datetime
    # True while the rule is enabled and at `revision`; a paused rule keeps its
    # schedule, not live, and a rule at a later revision has none.
    live: bool


class CopyRuleLastRun(BaseModel):
    # The rule's revision the run evaluated.
    revision: int
    # What started the run: `schedule`, `request` for one run asked for, or `manual`
    # for the owner's own.
    trigger: str
    # When the run started and ended (UTC).
    started_at: datetime
    finished_at: datetime
    # `ran`: the run evaluated the rule and proposed what its bound allowed; `waiting`:
    # the rule held its bound of undecided proposals and nothing was proposed; `refused`:
    # the run was not allowed; `failed`: the run failed and is tried again an hour after
    # its start.
    outcome: str
    # Why the run ended as `outcome`: blank for `ran`, `deferred` for `waiting`, and a
    # code for `refused` or `failed`. Null for a caller who neither owns the rule nor
    # reads its source.
    reason: str | None = None
    # Proposals the run wrote.
    applied: int
    # Memories whose write failed.
    failed: int
    # The rule's undecided proposals the destination held when the run ended.
    pending: int


class CopyRule(BaseModel):
    # The rule's id within its namespace.
    rule_id: str
    # The namespace of the same org the rule reads; fixed for the rule's life. "" for a
    # source the caller does not read.
    from_namespace: str
    # The stored conditions, every one of which a copied memory meets.
    conditions: dict[str, Any]
    # False while the rule is paused.
    enabled: bool
    # Counted from 1; rises by one each time the conditions change, so a revision
    # number names one set of conditions for the life of the id.
    revision: int
    # The subject of the person who saved the rule.
    owner: str
    # When the rule was saved first, anew after a delete, and when it last changed (UTC).
    created_at: datetime
    updated_at: datetime
    # False when the stored conditions hold one this build does not know: the rule
    # is listed as stored and selects nothing here.
    readable: bool = True
    # The schedule the owner consented to; null when the rule has none.
    schedule: CopyRuleSchedule | None = None
    # The `source_trace` every proposal of the rule at this revision carries:
    # `copy_rule:<rule_id>@<revision>`.
    executed_as: str = ""
    # The rule's newest run of any kind; null when it never ran. `memory.copy_rule.list`
    # answers it, and the answer of `memory.copy_rule.set` leaves it null.
    last_run: CopyRuleLastRun | None = None
    # When the rule is next due to run unattended (UTC), a time in the past meaning it
    # is due; null when its schedule is not live. `memory.copy_rule.list` answers it,
    # and the answer of `memory.copy_rule.set` leaves it null.
    next_due: datetime | None = None


class MemoryCopyRuleSetInput(BaseModel):
    """Save a copy rule in the namespace it writes into, or consent to its schedule; a
    field left out stores its default, except `schedule_hours`, which keeps the schedule."""

    org: str
    # The destination: the namespace that keeps the rule.
    namespace: str
    # Lowercase letters, digits, `_` and `-`, at most 64 characters, starting with a
    # letter or a digit.
    rule_id: str = Field(pattern=RULE_ID_PATTERN)
    # The namespace of the same org to read; the caller must be able to read it, and a
    # saved rule keeps it.
    from_namespace: str = Field(min_length=1)
    # What the rule selects: every condition given must hold, and one of `memory_type`,
    # `key_prefix`, `tags_all`, `tags_any`, `pinned` or `verified` is given;
    # `updated_within_days` and `agent` only narrow it.
    conditions: CopyRuleConditions
    # A rule is saved paused unless this is true.
    enabled: bool = False
    # Hours between unattended runs, 1 to 720, sent with `schedule_revision`; 0 turns the
    # schedule off, and left out keeps the stored one unless the save changes the conditions.
    schedule_hours: int | None = Field(default=None, ge=0, le=720)
    # The rule's revision the caller previewed and consents to run unattended; required
    # with `schedule_hours` of 1 to 720 and refused without it. A revision the rule is
    # not at, or one this save creates, answers 409.
    schedule_revision: int | None = Field(default=None, ge=1)

    @model_validator(mode="after")
    def _consents(self) -> MemoryCopyRuleSetInput:
        sets = bool(self.schedule_hours)
        if sets and self.schedule_revision is None:
            raise ValueError(
                "a schedule names the revision it consents to: preview the rule and "
                "send `schedule_revision`"
            )
        if self.schedule_revision is not None and not sets:
            raise ValueError("`schedule_revision` is sent with `schedule_hours` of 1 to 720")
        return self


class MemoryCopyRuleSetOutput(BaseModel):
    # The rule as stored after the call.
    rule: CopyRule
    # True when this call stored a new revision: a new rule, or changed conditions.
    revised: bool


class MemoryCopyRuleListInput(ReplyResume):
    """List the namespace's copy rules by id, or the one named."""

    org: str
    namespace: str
    # Read this rule alone; an id the namespace does not hold answers an empty list.
    rule_id: str | None = None


class MemoryCopyRuleListOutput(BaseModel):
    # The namespace's live rules ordered by `rule_id`, or the one named; empty when the
    # namespace holds none.
    rules: list[CopyRule] = Field(default_factory=list)
    # False while this deployment refuses scheduled and requested runs of copy rules
    # (`LOOM_COPY_RULE_RUNS_ENABLED`); consents are stored either way.
    unattended_runs_enabled: bool = True


class MemoryCopyRuleDeleteInput(BaseModel):
    """Delete a copy rule. No memory is deleted."""

    org: str
    namespace: str
    # The rule to delete; an id the namespace never held answers 404.
    rule_id: str


class MemoryCopyRuleDeleteOutput(BaseModel):
    # The id the call named.
    rule_id: str
    # False when the rule was deleted already.
    deleted: bool


class CopyRuleRow(BaseModel):
    # The source memory's key.
    memory_key: str
    # The agent label the source memory is filed under; blank for a
    # `stopped_matching` row.
    agent: str
    # The session the source memory is filed under; `-` for none, blank for a
    # `stopped_matching` row.
    session_id: str
    # The source memory's id in the source namespace.
    memory_id: str
    # The source memory's content hash; blank for a memory graded `high` and for a
    # `stopped_matching` row, whose source was not read.
    content_sha256: str
    # `would_apply`: a run would propose the memory; `applied`: this run proposed it;
    # `noop`: the destination holds this memory's copy, or the rule holds its bound of
    # undecided proposals, and the run leaves it as it is; `refused`: a run does not
    # copy it; `failed`: the write failed and the next run tries it again.
    status: Literal["would_apply", "applied", "noop", "refused", "failed"]
    # Why the memory is `noop` (`pending`, `diverged`, `deferred`, `stopped_matching`),
    # `refused` (`collision`, `removed`, `rejected`, `pending_review`, `not_served`,
    # `sensitive`, `redacted`, `type_not_copied`, `is_a_copy`, `changed`, `blacklisted`,
    # `held`) or `failed` (the error's code in lower case); blank for `would_apply` and
    # `applied`.
    reason: str = ""
    # The id of this memory's copy in the destination, a deleted one included; blank
    # when the destination holds none.
    target_memory_id: str = ""


class MemoryCopyRuleRunInput(BaseModel):
    """Preview a copy rule memory by memory, or with `dry_run: false` propose each new match
    for review."""

    org: str
    # The destination: the namespace that keeps the rule.
    namespace: str
    # The rule to evaluate; an id the namespace does not hold, or a deleted rule,
    # answers 404.
    rule_id: str
    # The most rows in the answer, 1 to 1000, default 100; the counts cover every
    # memory evaluated, whatever the limit.
    limit: int = Field(default=100, ge=1, le=1000)
    # True, the default, previews and writes nothing; false writes each new match as a
    # proposal. The rule's owner sends it with `revision`, for an enabled rule; a
    # service account that writes the namespace sends it for a rule whose schedule is
    # live and due.
    dry_run: bool = True
    # The rule's revision the caller previewed: required of the owner when `dry_run` is
    # false, optional for a service account, and a run of a rule that changed since
    # answers 409. A preview does not read it.
    revision: int | None = Field(default=None, ge=1)


class MemoryCopyRuleRunOutput(BaseModel):
    # The rule evaluated.
    rule_id: str
    # The revision of the rule's conditions that was evaluated.
    revision: int
    # The namespace the rule reads; "" in a service account's run when the account does
    # not read it.
    from_namespace: str
    # The sha256 of the stored conditions that were evaluated.
    conditions_sha256: str
    # `served`, or `withheld` for a service account's run when the account does not
    # read the rule's source: `matched`, `would_apply`, `noop`, `refused`,
    # `already_copied`, `truncated` and `reasons` are then null, `reason` is null, and
    # `rows` holds the proposals written alone, `agent` and `session_id` blank.
    source_counts: Literal["served", "withheld"] = "served"
    # Source memories the conditions select that the run reads, at most 1000.
    # `would_apply`, `applied`, `failed`, `noop`, `refused` and `already_copied` add up
    # to it plus the copies that `reasons` counts as `stopped_matching`.
    matched: int | None
    # Memories a run would propose; 0 in the answer of a run that wrote.
    would_apply: int | None
    # Memories whose copy the destination holds, or that wait for room under the
    # rule's bound of 25 undecided proposals, and that a run leaves as they are.
    noop: int | None
    # Memories a run does not copy.
    refused: int | None
    # Memories whose copy the destination already holds with the same content, in any
    # status but `proposed` or `rejected`; counted here and left out of `rows`.
    already_copied: int | None
    # True when more than 1000 memories matched: the first 1000 by key, agent and
    # session were evaluated. The owner's run answers 422 instead, and a service
    # account's run is recorded `refused`.
    truncated: bool | None
    # How many memories each `reason` names.
    reasons: dict[str, int] | None = Field(default_factory=dict)
    # The evaluated memories that are not already copied, ordered by key, agent and
    # session, then the copies whose source stopped matching, by key; at most `limit`.
    rows: list[CopyRuleRow] = Field(default_factory=list)
    # False when the call wrote proposals; true for a preview.
    dry_run: bool = True
    # Proposals this call wrote.
    applied: int = 0
    # Memories whose write failed; the next run tries them again.
    failed: int = 0
    # The rule's undecided proposals the destination held when the call read it; a
    # run's `applied` are not among them.
    pending: int = 0
    # What a service account's run was recorded as: `ran`, `waiting` (the rule held its
    # bound of undecided proposals and nothing was proposed), `refused` or `failed`.
    # Null for a preview and for the owner's run.
    outcome: str | None = None
    # Why the run ended as `outcome`: blank for `ran`, `deferred` for `waiting`, a code
    # for `refused` or `failed`. Null for a preview, for the owner's run and where
    # `source_counts` is `withheld`.
    reason: str | None = None
