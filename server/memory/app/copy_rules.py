"""memory.copy_rule.set / list / delete / run.

A copy rule is stored in the namespace it writes into, so that namespace's role checks
govern it and its administrators can list and delete it. It names a source namespace of
the same org, typed conditions and the person who owns it, and is paused until enabled.
Saving and deleting run under one deployment-wide claim a namespace, so the ceiling on
live rules holds and two saves of one id are ordered: the second sees the first's row.

`run` evaluates a rule memory by memory. It reads the rule, the source memories the
conditions select, the destination's rows at their keys and the copies the rule's runs
proposed. A preview writes nothing. A run writes each new match as a proposal under the
owner's name (`copy_ops.copy_one`), up to the rule's bound of undecided proposals, so
the destination's review decides every copy, and the owner accepts their own only where
its review rule is off, on their own call (`reviewers.reviews_own`). On a
single-user server only this machine reaches, the one user saves and runs rules
(`server.auth.single_user.single_user_subject`) and, with no second person, decides the
copies too (`reviewers.Reviewer.single_user`). Runs of one rule write one at a time,
under a claim on the rule.

Two callers run a rule. Its owner, signed in, runs the revision they previewed. A
service account that writes the destination asks for a run of a rule whose schedule is
live (`copy_rule_unattended.run_unattended`): the run is made on the owner's standing,
and the account's own reach of the source decides only what the answer shows it.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections import Counter
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from contextvars import ContextVar
from datetime import datetime
from typing import Any, NamedTuple

from fastapi import HTTPException

import server.memory.store as memory_repo
from server.auth.authz import row_in_scope, scope_refusal
from server.auth.context import current_auth
from server.auth.machines import fleet_at
from server.auth.single_user import acting_subject, single_user_subject
from server.core import leases, org_quota, pg
from server.core.ch import get_client
from server.core.datetimes import as_aware_utc, naive_utc_now
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    LoomServerError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.listed_names import quoted_name, quoted_scope
from server.core.logging_config import request_id_var
from server.identity.app.namespace import refuse_unwritable_name
from server.identity.app.request_scope import request_scope
from server.identity.app.restricted_access import named_namespaces, note_restricted_access
from server.identity.app.reviewers import person
from server.identity.domain.read_scope import ReadFilters
from server.memory.api.models_copy_rules import (
    CopyRule,
    CopyRuleLastRun,
    CopyRuleRow,
    CopyRuleSchedule,
    MemoryCopyRuleDeleteInput,
    MemoryCopyRuleDeleteOutput,
    MemoryCopyRuleListInput,
    MemoryCopyRuleListOutput,
    MemoryCopyRuleRunInput,
    MemoryCopyRuleRunOutput,
    MemoryCopyRuleSetInput,
    MemoryCopyRuleSetOutput,
)
from server.memory.app.apply import _REFUSED_STATUS
from server.memory.app.copy_ops import copy_one
from server.memory.app.copy_rule_standing import standing
from server.memory.app.provenance import acting_actor
from server.memory.app.search import pg_validation
from server.memory.domain.copy_outcome import Outcome, destination_outcome, source_exclusion
from server.memory.domain.copy_rules import (
    MAX_CANDIDATES,
    MAX_PENDING,
    MAX_RULES,
    RUN_SUBJECT_WITHHELD,
    STOPPED_LISTED,
    CopyRuleConditions,
    canonical,
    counted_run,
    matches,
    next_due,
    schedule_live,
    scoped_run_subject,
    served_since,
    served_to_enough,
    stored_conditions,
)
from server.memory.domain.delete_marks import copy_rule_trace
from server.memory.domain.sensitivity import HIGH
from server.memory.domain.trust import hash_is_set
from server.memory.store import copy_rule_runs as run_repo
from server.memory.store import copy_rules as repo
from server.memory.store import pg_held, receipt_reads
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)

# The migration that made loom.memory_copy_rules: a build below it has no erasure step
# for a rule, so none is stored while such a build can run an erasure.
COPY_RULES_MIGRATION = 134  # tests/unit/test_copy_rule_ops.py ties it to the file
# The migration that made loom.memory_copy_rule_runs: a build below it has no erasure
# step for a run row, so a writer of the table checks `fleet_at` with it first.
COPY_RULE_RUNS_MIGRATION = 161  # tests/unit/test_copy_rule_ops.py ties it to the file


def _claim(org: str, namespace: str) -> str:
    return "copy-rules:" + json.dumps([org, namespace])


_BUSY = "another change to this namespace's copy rules is being saved; retry shortly"

# A run's claim on its rule. The evaluation and at most `MAX_PENDING` proposals, four
# statements each, end within the share of the TTL a claim's work gets (48 s), and one
# statement within 18 s.
# not a setting: it follows from the bound of proposals one run writes
RUN_CLAIM_TTL_S = 120


# The refusal of a rule that holds `served_to` while read receipts are off: its save,
# its preview and its run. The dashboard places it on the field by these words.
USAGE_UNAVAILABLE = (
    "a served_to condition needs read receipts, which are turned off on this deployment"
)


def _refuse_without_receipts(conditions: CopyRuleConditions) -> None:
    """Refuse `conditions` that hold `served_to` while read receipts are off, before a
    save stores them or an evaluation reads a memory: with no receipt recorded the
    condition would read as one nothing matches."""
    if conditions.served_to is not None and not settings.read_receipts_enabled:
        raise ValidationError(USAGE_UNAVAILABLE, reason="usage_unavailable")


def _run_claim(org: str, namespace: str, rule_id: str) -> str:
    return "copy-rule-run:" + json.dumps([org, namespace, rule_id])


def _run_busy() -> OverloadedError:
    return OverloadedError("another run of this copy rule is writing; retry shortly")


def run_outcome(output: MemoryCopyRuleRunOutput) -> tuple[str, str]:
    """The outcome and reason of a run that evaluated its rule: `waiting` when the rule's
    bound deferred every match and nothing was proposed, else `ran`."""
    if not output.applied and (output.reasons or {}).get("deferred"):
        return "waiting", "deferred"
    return "ran", ""


async def store_run(
    stored: dict[str, Any],
    output: MemoryCopyRuleRunOutput,
    *,
    trigger: str,
    started_at: datetime,
    outcome: str,
    reason: str,
) -> None:
    """Insert the row of a run of the rule `stored` into `loom.memory_copy_rule_runs`,
    where it replaces the rule's previous run. The caller holds the rule's run claim."""
    org, namespace, rule_id = str(stored["org"]), str(stored["namespace"]), str(stored["rule_id"])
    await run_repo.insert(
        run_repo.run_row(
            org=org,
            namespace=namespace,
            rule_id=rule_id,
            from_namespace=str(stored["from_namespace"]),
            revision=int(stored["revision"]),
            trigger=trigger,
            started_at=started_at,
            finished_at=naive_utc_now(),
            outcome=outcome,
            reason=reason,
            applied=output.applied,
            failed=output.failed,
            # After the run: the proposals it found undecided and the ones it wrote.
            pending=output.pending + output.applied,
            version=await run_repo.next_run_version(org, namespace, rule_id),
        )
    )


# The whole audit subject of the run this request made, which `run_audit_subject`
# prefers to the answer: an answer may withhold the source's counts from its caller,
# and the stored row holds them for the readers of the source. It lives for one request.
_RUN_SUBJECT: ContextVar[dict[str, Any] | None] = ContextVar("copy_rule_run_subject", default=None)


async def handle_copy_rule_set(input: MemoryCopyRuleSetInput) -> MemoryCopyRuleSetOutput:
    """Store the rule, or replace the caller's own, with the schedule the save leaves
    (`_schedule_left`). A refusal stores nothing. Conditions that hold `served_to` are
    not stored while read receipts are off; a save that leaves a stored rule's
    conditions as they are is not refused for them."""
    if input.from_namespace == input.namespace:
        raise ValidationError("a copy rule reads another namespace than the one it writes into")
    refuse_unwritable_name(input.namespace)
    if input.from_namespace != "*":  # rows stored under `*` may be copied out
        refuse_unwritable_name(input.from_namespace)
    owner = _rule_person()
    if not owner:
        raise AuthInsufficientError("a person saves a copy rule")
    if not await fleet_at(get_client(), COPY_RULES_MIGRATION):
        raise OverloadedError(
            "not every replica serves copy rules yet; retry once the rollout is done",
            retry_after_s=30,
        )
    # The same answer whether the source exists or not.
    if not await row_in_scope(input.org, input.from_namespace, Role.VIEWER):
        raise await scope_refusal(
            f"{quoted_name(owner)} cannot read "
            f"{quoted_scope(input.org, input.from_namespace)}; cannot copy from it",
            Role.VIEWER,
            input.org,
            input.from_namespace,
        )
    conditions = canonical(input.conditions)
    # A save is three reads and one insert, four reads for a new rule, which also counts
    # the namespace's live rules; a consent adds the reads of the owner's standing. The
    # TTL is margin for a slow insert.
    async with leases.holding(_claim(input.org, input.namespace), ttl_s=30, wait_s=5.0) as held:
        if not held:
            raise OverloadedError(_BUSY)
        stored = await repo.find(input.org, input.namespace, input.rule_id)
        now = naive_utc_now()
        if stored is not None and stored["tombstoned_at"] is None:
            if stored["owner"] != owner:
                raise AuthInsufficientError("another person owns this copy rule")
            if stored["from_namespace"] != input.from_namespace:
                raise PreconditionFailedError("a rule keeps its source: delete it and save another")
            revised = stored["conditions"] != conditions
            if revised:
                # A pause, a resume or a schedule change stores no conditions and passes,
                # so the owner can stop the recorded runs of a rule nothing can evaluate.
                _refuse_without_receipts(input.conditions)
            revision, created_at = int(stored["revision"]) + int(revised), stored["created_at"]
            kept = _Schedule() if revised else _stored_schedule(stored)
            schedule = _schedule_left(input, kept, revised=revised, revision=revision, now=now)
            if not revised and bool(stored["enabled"]) == input.enabled and schedule == kept:
                return MemoryCopyRuleSetOutput(rule=_view(stored), revised=False)
        else:
            _refuse_without_receipts(input.conditions)
            if await repo.live_count(input.org, input.namespace) >= MAX_RULES:
                raise PreconditionFailedError(
                    f"a namespace holds at most {MAX_RULES} copy rules: delete one first"
                )
            # Above a deleted rule's revision: a number names one body for the id's life.
            revised, kept = True, _Schedule()
            revision, created_at = (int(stored["revision"]) if stored else 0) + 1, now
            schedule = _schedule_left(input, kept, revised=revised, revision=revision, now=now)
        if schedule.hours and schedule != kept:
            # A new consent time: a pause, a resume or the same consent again stores none.
            await _refuse_without_standing(input, owner, now)
        await repo.insert(
            repo.rule_row(
                org=input.org,
                namespace=input.namespace,
                rule_id=input.rule_id,
                revision=revision,
                owner=owner,
                enabled=input.enabled,
                from_namespace=input.from_namespace,
                conditions=conditions,
                created_at=created_at,
                updated_at=now,
                tombstoned_at=None,
                version=await repo.next_rule_version(input.org, input.namespace, input.rule_id),
                schedule_hours=schedule.hours,
                schedule_revision=schedule.revision,
                schedule_consented_at=schedule.consented_at,
            )
        )
        saved = await repo.find(input.org, input.namespace, input.rule_id)
    if saved is None or saved["tombstoned_at"] is not None:
        raise OverloadedError("the rule was removed while it was being saved; save it again")
    return MemoryCopyRuleSetOutput(rule=_view(saved), revised=revised)


async def _refuse_without_standing(
    input: MemoryCopyRuleSetInput, owner: str, now: datetime
) -> None:
    """Refuse a consent stored at `now` unless `owner` may leave the rule to run with
    nobody present (`standing`). Each refusal names its cause as `reason`."""
    org, source, destination = input.org, input.from_namespace, input.namespace
    if not settings.auth_actually_required():
        # `standing` answers `unverified` here too, but no retry changes this one.
        raise PreconditionFailedError(
            "a schedule needs a deployment that requires sign-in: nothing vouches for its "
            "owner here",
            reason="unverified",
        )
    reason = await standing(org, owner, source, destination, now)
    if reason == "ok":
        return
    if reason == "restricted":
        raise ValidationError("a scheduled run never reads a restricted namespace", reason=reason)
    if reason == "owner_lost_access":
        raise AuthInsufficientError(
            # No apostrophe of its own before the last name: the ledger row's quoted-span
            # rule would pair one with the quote of a name.
            f"a scheduled run reads with the grants of its owner: {quoted_name(owner)} needs "
            f"a viewer grant on {quoted_scope(org, source)} and a writer grant on "
            f"{quoted_scope(org, destination)}; access from the claims of a token or a role "
            "is not enough",
            reason=reason,
        )
    if reason == "owner_revoked":
        raise AuthInsufficientError(
            "the owner's sign-in is revoked or deactivated: a schedule cannot be consented to",
            reason=reason,
        )
    unchecked = BackendUnavailableError(
        "the owner's access could not be checked: nothing was stored"
    )
    unchecked.extra["reason"] = reason
    raise unchecked


class _Schedule(NamedTuple):
    """The three schedule columns of a rule row; the defaults are no schedule."""

    hours: int = 0
    revision: int = 0
    consented_at: datetime | None = None


def _stored_schedule(row: dict[str, Any]) -> _Schedule:
    return _Schedule(
        int(row["schedule_hours"]), int(row["schedule_revision"]), row["schedule_consented_at"]
    )


def _schedule_left(
    input: MemoryCopyRuleSetInput, kept: _Schedule, *, revised: bool, revision: int, now: datetime
) -> _Schedule:
    """The schedule a save leaves on a rule that it leaves at `revision`. `kept` is the
    stored schedule of a live rule whose conditions the save does not change, and none
    otherwise. A consent is stored only for a revision that existed before the call: a
    save that stores a new revision carries none, so the owner saves the revision,
    previews it, then consents to it."""
    if input.schedule_hours is None:
        return kept
    if input.schedule_hours == 0:
        return _Schedule()
    if revised:
        # The refusal stores nothing, so the revision it names does not exist yet.
        raise PreconditionFailedError(
            f"revision {revision} is not stored: save the rule without a schedule, "
            f"preview revision {revision}, then consent to it"
        )
    if input.schedule_revision != revision:
        raise PreconditionFailedError(
            f"the rule is at revision {revision}: preview that revision and consent to it"
        )
    # The same consent sent again keeps the time it was given.
    same = (kept.hours, kept.revision) == (input.schedule_hours, revision)
    return (
        kept
        if same and kept.consented_at is not None
        else _Schedule(input.schedule_hours, revision, now)
    )


async def handle_copy_rule_list(input: MemoryCopyRuleListInput) -> MemoryCopyRuleListOutput:
    """The namespace's live rules by id, or the one named, each with its last
    run and when it is next due. One read of the run rows serves the call,
    by the ids listed, and a namespace with no rule makes none. A run read that fails
    fails the call: a rule whose run state could not be read is never answered as one
    that never ran."""
    if input.rule_id is None:
        rows = await repo.list_live(input.org, input.namespace, MAX_RULES)
    else:
        row = await repo.find(input.org, input.namespace, input.rule_id)
        rows = [row] if row is not None and row["tombstoned_at"] is None else []
    enabled = settings.copy_rule_runs_enabled
    if not rows:
        return MemoryCopyRuleListOutput(unattended_runs_enabled=enabled)
    ids = [str(row["rule_id"]) for row in rows]
    stored = {
        str(run["rule_id"]): run
        for run in await run_repo.for_namespace(input.org, input.namespace, ids)
    }
    runs = [counted_run(stored.get(str(row["rule_id"])), row["created_at"]) for row in rows]
    # One viewer check for each distinct source (`named_namespaces`), which decides both
    # what the source's name and the reason of a rule's last run are told to.
    named = await named_namespaces(
        input.org,
        (str(row["from_namespace"]) for row in rows),
        op="memory.copy_rule.list",
        transport="copy_rule",
    )
    caller = current_auth()
    rules = []
    for row, run in zip(rows, runs, strict=True):
        source = str(row["from_namespace"])
        # A reason can say that the source is restricted or what the owner can no
        # longer reach: it is the owner's and the source's readers' to read.
        own = caller is not None and row["owner"] == caller.subject
        rule = _listed(row, run, reason_served=own or source in named)
        if source not in named:
            rule.from_namespace = ""
        rules.append(rule)
    return MemoryCopyRuleListOutput(rules=rules, unattended_runs_enabled=enabled)


async def handle_copy_rule_delete(input: MemoryCopyRuleDeleteInput) -> MemoryCopyRuleDeleteOutput:
    """Tombstone the rule: its owner may, and so may an administrator of the namespace,
    a service account included, since stopping a feed needs no person."""
    async with leases.holding(_claim(input.org, input.namespace), ttl_s=30, wait_s=5.0) as held:
        if not held:
            raise OverloadedError(_BUSY)
        stored = await repo.find(input.org, input.namespace, input.rule_id)
        if stored is None:
            raise NotFoundError(f"no copy rule {input.rule_id!r} in this namespace")
        if stored["tombstoned_at"] is not None:
            return MemoryCopyRuleDeleteOutput(rule_id=input.rule_id, deleted=False)
        caller = current_auth()
        owns = caller is not None and caller.subject == stored["owner"]
        if not owns and not await row_in_scope(input.org, input.namespace, Role.ADMIN):
            raise await scope_refusal(
                "a copy rule is deleted by its owner or an administrator of the namespace",
                Role.ADMIN,
                input.org,
                input.namespace,
            )
        version = await repo.next_rule_version(input.org, input.namespace, input.rule_id)
        await repo.insert(repo.tombstoned(stored, at=naive_utc_now(), version=version))
    return MemoryCopyRuleDeleteOutput(rule_id=input.rule_id, deleted=True)


async def handle_copy_rule_run(input: MemoryCopyRuleRunInput) -> MemoryCopyRuleRunOutput:
    """Evaluate the rule and answer what a run would propose; with `dry_run: false`,
    propose each new match. A preview evaluates a paused rule as an enabled one. Four
    reads: the rule, the source memories its conditions select, the destination's rows
    at their keys and the copies the rule's runs proposed. A service account's run is
    `_run_on_request`."""
    _RUN_SUBJECT.set(None)
    stored = await repo.find(input.org, input.namespace, input.rule_id)
    if stored is None or stored["tombstoned_at"] is not None:
        raise NotFoundError(f"no copy rule {input.rule_id!r} in this namespace")
    caller = current_auth()
    if not input.dry_run and caller is not None and caller.subject and caller.is_service_account:
        return await _run_on_request(stored, input, caller.subject)
    text = str(stored["conditions"])
    body, readable = stored_conditions(text)
    if not readable:
        # Never the conditions this build does know: they would select more.
        raise ValidationError(
            f"this server cannot evaluate the conditions of copy rule {input.rule_id!r}; "
            "a newer server saved it"
        )
    if not input.dry_run:
        _admit_run(stored, input)
    conditions = CopyRuleConditions.model_validate(body)
    source = str(stored["from_namespace"])
    # On every call: the grant that let the owner save the rule may be gone, and the
    # caller need not be the owner.
    if not await row_in_scope(input.org, source, Role.VIEWER):
        # The source is named only to a reader of it.
        raise await scope_refusal(
            f"the caller cannot read the source of copy rule {input.rule_id!r}",
            Role.VIEWER,
            input.org,
            source,
        )
    await note_restricted_access(
        caller, op="memory.copy_rule.run", org=input.org, namespace=source, transport="op"
    )
    # Runs of one rule write one at a time: each counts the undecided proposals after
    # the run before it wrote, so two runs at once cannot both fill the rule's bound. A
    # second run does not wait. A preview writes nothing and takes no claim.
    claim = (
        nullcontext(True)
        if input.dry_run
        else leases.holding(
            _run_claim(input.org, input.namespace, input.rule_id), ttl_s=RUN_CLAIM_TTL_S
        )
    )
    now = naive_utc_now()
    async with claim as held:
        if not held:
            raise _run_busy()
        out = await evaluated(
            stored,
            conditions,
            dry_run=input.dry_run,
            scope=request_scope(),
            actor=acting_actor(),
            audit_actor=acting_subject(),
            trigger="manual",
            now=now,
            ch=get_client(),
        )
        # The owner's run is recorded as the rule's last run, the same row a scheduled or
        # requested run stores.
        if not input.dry_run and await fleet_at(get_client(), COPY_RULE_RUNS_MIGRATION):
            outcome, reason = run_outcome(out)
            try:
                await store_run(
                    stored, out, trigger="manual", started_at=now, outcome=outcome, reason=reason
                )
            except Exception as e:  # noqa: BLE001 — the run's proposals are written; its record must not fail the answer
                log.warning(
                    "copy rule %s: the owner's run was not recorded: %s",
                    input.rule_id,
                    type(e).__name__,
                )
    if not input.dry_run:
        _RUN_SUBJECT.set(_whole_subject(out, stored, "manual"))
    return out.model_copy(update={"rows": _listed_rows(out.rows, input.limit)})


async def _run_on_request(
    stored: dict[str, Any], input: MemoryCopyRuleRunInput, requester: str
) -> MemoryCopyRuleRunOutput:
    """The run a service account asks for, of a rule whose owner consented to a
    schedule. The account is what started the run and no authority for it: the run
    reads and proposes on the owner's standing (`run_unattended`), and is refused
    unless the rule's schedule is live and due. A run that was made answers 200
    whatever it was recorded as. The account's own reach of the source decides what the
    answer shows: without it the source's counts, the reason and every row but the
    proposals written are withheld (`_withheld`)."""
    from server.memory.app.copy_rule_unattended import run_unattended  # it imports this module

    revision = int(stored["revision"])
    if input.revision is not None and input.revision != revision:
        raise PreconditionFailedError(f"the rule changed: preview revision {revision} and run that")
    if not settings.copy_rule_runs_enabled:
        raise PreconditionFailedError(
            "scheduled and requested runs of copy rules are turned off on this deployment"
        )
    if not await fleet_at(get_client(), COPY_RULE_RUNS_MIGRATION):
        raise OverloadedError(
            "not every replica records copy rule runs yet; retry once the rollout is done",
            retry_after_s=30,
        )
    run = await run_unattended(stored, trigger="request", requester=requester, now=naive_utc_now())
    if run.state == "not_scheduled":
        raise AuthInsufficientError(
            f"copy rule {input.rule_id!r} has no live schedule: its owner consents to one "
            "before a service account runs it"
        )
    if run.state == "not_due" and run.next_due is not None:
        due = as_aware_utc(run.next_due).isoformat()
        raise PreconditionFailedError(
            f"copy rule {input.rule_id!r} is not due before {due}", next_due=due
        )
    if run.output is None or run.rule is None:
        raise _run_busy()
    whole = run.output
    # The rule read under the claim: the one that ran, whatever `stored` held.
    _RUN_SUBJECT.set(_whole_subject(whole, run.rule, "request"))
    # The run is made and recorded: this check decides what the answer shows, not
    # whether it is given, and one that cannot be made withholds.
    source = whole.from_namespace
    if source not in await named_namespaces(
        input.org, [source], op="memory.copy_rule.run", transport="op"
    ):
        return _withheld(whole)
    return whole.model_copy(update={"rows": _listed_rows(whole.rows, input.limit)})


def _listed_rows(rows: Sequence[CopyRuleRow], limit: int) -> list[CopyRuleRow]:
    """The first `limit` of `rows`, and every proposal written past them: a run's
    answer names each one, whatever the limit."""
    return [row for n, row in enumerate(rows) if n < limit or row.status == "applied"]


def _withheld(whole: MemoryCopyRuleRunOutput) -> MemoryCopyRuleRunOutput:
    """`whole` for a caller who does not read the rule's source: what the run did in
    the destination. The source's name is blank, the counts over the source and the
    reason are null, and the rows are the proposals written, each of which the
    destination holds, without the agent and session the source files the memory under."""
    rows = [
        row.model_copy(update={"agent": "", "session_id": ""})
        for row in whole.rows
        if row.status == "applied"
    ]
    hidden: dict[str, Any] = dict.fromkeys(RUN_SUBJECT_WITHHELD)
    return whole.model_copy(
        update={
            **hidden,
            "from_namespace": "",
            "source_counts": "withheld",
            "rows": rows,
            "reason": None,
        }
    )


async def evaluated(
    stored: Mapping[str, Any],
    conditions: CopyRuleConditions,
    *,
    dry_run: bool,
    scope: ReadFilters,
    actor: str,
    audit_actor: str,
    trigger: str,
    now: datetime,
    ch: Any,
) -> MemoryCopyRuleRunOutput:
    """The one evaluation every preview and run of the rule `stored` makes, and, unless
    `dry_run`, its proposals: the answer whole, every row listed. A run's caller holds
    the rule's claim. The caller names who the run is for and nothing here reads the
    request: the source is read in `scope`, each proposal is stored under `actor`, and
    each proposal's audit row is written under `audit_actor` with `trigger`."""
    org, namespace = str(stored["org"]), str(stored["namespace"])
    rule_id, source = str(stored["rule_id"]), str(stored["from_namespace"])
    judged = await _evaluate(
        org, namespace, rule_id, source, conditions, dry_run=dry_run, scope=scope, now=now, ch=ch
    )
    outcomes = judged.outcomes
    if not dry_run:
        # Each proposal is a new key in the destination: a run past the org's memories
        # limit is refused whole before the first, not cut off partway.
        proposals = sum(1 for o in outcomes if o.status == "would_apply")
        await org_quota.refuse(org, org_quota.MEMORIES, proposals, read=True)
        origin = copy_rule_trace(rule_id, int(stored["revision"]))
        outcomes = [
            await _propose(
                row,
                outcome,
                namespace=namespace,
                origin=origin,
                selects=lambda src: matches(conditions, src, now),
                scope=scope,
                actor=actor,
                audit_actor=audit_actor,
                trigger=trigger,
                now=now,
                ch=ch,
            )
            if outcome.status == "would_apply"
            else outcome
            for row, outcome in zip(judged.rows, outcomes, strict=True)
        ]
    counts = Counter(outcome.status for outcome in outcomes)
    reasons = Counter(o.reason for o in outcomes if o.reason)
    if judged.stopped:
        reasons["stopped_matching"] = judged.stopped
    listed = [
        _row(row, outcome)
        for row, outcome in zip(judged.rows, outcomes, strict=True)
        if outcome.status != "already_copied"
    ] + [_stopped_row(*copy) for copy in judged.stopped_rows]
    return MemoryCopyRuleRunOutput(
        rule_id=rule_id,
        revision=int(stored["revision"]),
        from_namespace=source,
        conditions_sha256=conditions_sha256(stored),
        matched=len(judged.rows),
        would_apply=counts["would_apply"],
        noop=counts["noop"] + judged.stopped,
        refused=counts["refused"],
        already_copied=counts["already_copied"],
        truncated=judged.truncated,
        reasons=dict(reasons),
        rows=listed,
        dry_run=dry_run,
        applied=counts["applied"],
        failed=counts["failed"],
        pending=judged.pending,
    )


def conditions_sha256(stored: Mapping[str, Any]) -> str:
    """The hash an answer and an audit row name the stored conditions of a rule by."""
    return hashlib.sha256(str(stored["conditions"]).encode()).hexdigest()


def _rule_person() -> str:
    """The person who saves or runs a rule: a person's token's subject, else the single
    user of a single-user server only this machine reaches; '' for neither."""
    owner = person()
    return owner.subject if owner is not None else single_user_subject()


def _admit_run(stored: dict[str, Any], input: MemoryCopyRuleRunInput) -> None:
    """Refuse a run that writes, before a memory is read: the caller is the person who
    owns the rule, names the revision the rule is at, and the rule is enabled."""
    caller = _rule_person()
    if not caller:
        raise AuthInsufficientError("a person runs a copy rule")
    if caller != stored["owner"]:
        raise AuthInsufficientError("only its owner runs a copy rule")
    revision = int(stored["revision"])
    if input.revision is None:
        raise ValidationError(
            "a run names the revision it previewed: preview the rule and send its `revision`"
        )
    if input.revision != revision:
        raise PreconditionFailedError(f"the rule changed: preview revision {revision} and run that")
    if not stored["enabled"]:
        raise PreconditionFailedError("the rule is paused")


class _Evaluation(NamedTuple):
    # The source memories evaluated and each one's outcome, in candidate order.
    rows: list[Any]
    outcomes: list[Outcome]
    truncated: bool
    # The rule's undecided proposals in the destination.
    pending: int
    # The rule's accepted copies whose source memory is not among `rows`: how many,
    # and the first of them as (memory_key, memory_id, source memory id).
    stopped: int
    stopped_rows: list[tuple[str, str, str]]


async def _evaluate(
    org: str,
    namespace: str,
    rule_id: str,
    source: str,
    conditions: CopyRuleConditions,
    *,
    dry_run: bool,
    scope: ReadFilters,
    now: datetime,
    ch: Any,
) -> _Evaluation:
    """The one evaluation a preview and a run share, reading the source in `scope`. A
    run that would cover only a part of what the rule selects is refused before the
    destination is read. A rule that holds `served_to` is refused before any statement
    while read receipts are off, and otherwise keeps the candidates whose current
    content enough readers besides the writer were served (`_served`)."""
    _refuse_without_receipts(conditions)

    def still(_: Any, head: Any) -> bool:
        return head.tombstoned_at is None and matches(conditions, head, now)

    # Under the Postgres authority ClickHouse holds what both namespaces committed, or
    # the call fails: no answer comes from a projection that is behind, and a run's
    # bound is exact for what is published.
    async with pg_validation.published_reads(org, [source, namespace]):
        read = await repo.candidates(
            org,
            source,
            conditions,
            now=now,
            scope=scope,
            limit=MAX_CANDIDATES + 1,
            ch=ch,
        )
        rows = (await memory_repo.current_heads(read, still))[:MAX_CANDIDATES]
        truncated = len(read) > MAX_CANDIDATES
        if truncated and not dry_run:
            raise ValidationError(
                f"copy rule {rule_id!r} selects more than {MAX_CANDIDATES} memories: "
                "narrow its conditions",
                reason="rule_too_wide",
            )
        rows = await _served(org, source, conditions, rows, now=now, ch=ch)
        excluded = [source_exclusion(row, now=now) for row in rows]
        keys = [row.memory_key for row, why in zip(rows, excluded, strict=True) if why is None]
        existing = await memory_repo.rows_at_keys(org, namespace, keys, ch=ch)
        # A write held to a key takes it as that write committed would, under any identity.
        waiting = (
            {str(w["memory_key"]) for w in await pg_held.writes_held_to(org, namespace, keys)}
            if pg.enabled()
            else set()
        )
        mine = await repo.copies(
            org,
            namespace,
            rule_id,
            source,
            [str(row.memory_id) for row in rows],
            listed=STOPPED_LISTED,
            ch=ch,
        )
    # A source past the first 1000 is not known to have stopped matching.
    stopped = (0, []) if truncated else (mine["stopped"], mine["stopped_rows"])
    outcomes = _bounded(_outcomes(rows, excluded, existing, waiting), MAX_PENDING - mine["pending"])
    return _Evaluation(rows, outcomes, truncated, mine["pending"], *stopped)


async def _served(
    org: str,
    source: str,
    conditions: CopyRuleConditions,
    rows: list[Any],
    *,
    now: datetime,
    ch: Any,
) -> list[Any]:
    """The candidates `rows` that meet the rule's `served_to`, in their order: one keyed
    read of the source's receipts names the readers of each candidate's key and current
    content hash, and a candidate whose readers besides its writer are too few is
    dropped. A rule without the condition reads nothing and keeps every row."""
    since = served_since(conditions, now)
    if since is None:
        return rows
    pairs = sorted({(row.memory_key, row.content_sha256) for row in rows})
    readers = await receipt_reads.readers_by_key(org, source, pairs, since=since, ch=ch)
    return [
        row
        for row in rows
        if served_to_enough(
            conditions, row, readers.get((row.memory_key, row.content_sha256), frozenset())
        )
    ]


def _bounded(outcomes: list[Outcome], room: int) -> list[Outcome]:
    """`outcomes` with every new match after the first `room` deferred, in candidate
    order: a rule holds at most `MAX_PENDING` undecided proposals."""
    out: list[Outcome] = []
    for outcome in outcomes:
        if outcome.status == "would_apply":
            if room <= 0:
                outcome = Outcome("noop", "deferred", outcome.target_memory_id)
            room -= 1
        out.append(outcome)
    return out


async def _propose(row: Any, judged: Outcome, **write: Any) -> Outcome:
    """`row` proposed (`copy_ops.copy_one`). A refusal or a failure of its write is the
    row's outcome and never fails the run: a 403, 409, 422 or 423 is `refused` with a
    code, and anything else is `failed` with the error's code, for the next run to try
    again."""
    try:
        outcome = await copy_one(row, **write)
        return outcome._replace(
            target_memory_id=outcome.target_memory_id or judged.target_memory_id
        )
    except HTTPException as e:
        detail: dict[str, Any] = e.detail if isinstance(e.detail, dict) else {}
        status, code, why = e.status_code, str(detail.get("code") or ""), ""
    except LoomServerError as e:
        status, code, why = e.status_code, e.code, str(e.extra.get("reason") or "")
    except Exception:  # one row's failure must not fail the run
        log.exception("memory.copy_rule.run: the copy of %s failed", row.memory_key)
        status, code, why = 500, "INTERNAL_ERROR", ""
    # An error that names no code is reported by its HTTP status.
    code = code or str(status)
    if status not in _REFUSED_STATUS:
        log.warning(
            "memory.copy_rule.run: the copy of %s failed with %s (request %s)",
            row.memory_key,
            code,
            request_id_var.get() or "-",
        )
        return Outcome("failed", code.lower(), judged.target_memory_id)
    # A deleted value's refusal is the removal it records; a 423 is a lock on the key.
    reason = "removed" if why == "forgotten" else "held" if status == 423 else code.lower()
    return Outcome("refused", reason, judged.target_memory_id)


def _outcomes(
    rows: list[Any],
    excluded: Sequence[str | None],
    existing: list[dict[str, Any]],
    waiting: set[str],
) -> list[Outcome]:
    """Each candidate's outcome, in candidate order, against `existing`, the destination's
    rows at the candidates' keys. A run that would write to a key in `waiting` (a write is
    held to it) collides, as with a live row there. Of two candidates with one key the
    first a run would write keeps the key, and every later one collides with it."""
    at_key: dict[str, list[dict[str, Any]]] = {}
    for r in existing:
        at_key.setdefault(str(r["memory_key"]), []).append(r)
    taken: set[str] = set()
    outcomes: list[Outcome] = []
    for row, why in zip(rows, excluded, strict=True):
        if why is not None:
            outcomes.append(Outcome("refused", why, ""))
            continue
        outcome = destination_outcome(row, at_key.get(row.memory_key, []))
        if row.memory_key in taken or (
            outcome.status == "would_apply" and row.memory_key in waiting
        ):
            outcome = Outcome("refused", "collision", outcome.target_memory_id)
        elif outcome.status == "would_apply":
            taken.add(row.memory_key)
        outcomes.append(outcome)
    return outcomes


def _row(row: Any, outcome: Outcome) -> CopyRuleRow:
    assert outcome.status != "already_copied"  # counted, never listed
    # A `high` memory's hash is withheld, as a proposals listing withholds it.
    shown = row.sensitivity != HIGH and hash_is_set(row.content_sha256)
    return CopyRuleRow(
        memory_key=row.memory_key,
        agent=row.agent,
        session_id=row.session_id,
        memory_id=str(row.memory_id),
        content_sha256=row.content_sha256 if shown else "",
        status=outcome.status,
        reason=outcome.reason,
        target_memory_id=outcome.target_memory_id,
    )


def _stopped_row(memory_key: str, memory_id: str, source_id: str) -> CopyRuleRow:
    """A copy this rule proposed whose source memory the rule no longer selects. The
    source was not read, so the row names it by id alone."""
    return CopyRuleRow(
        memory_key=memory_key,
        agent="",
        session_id="",
        memory_id=source_id,
        content_sha256="",
        status="noop",
        reason="stopped_matching",
        target_memory_id=memory_id,
    )


_SUBJECT_FIELDS = (
    "rule_id",
    "revision",
    "conditions_sha256",
    "from_namespace",
    "dry_run",
    "matched",
    "would_apply",
    "applied",
    "failed",
    "noop",
    "refused",
    "already_copied",
    "pending",
    "truncated",
    "reasons",
)


def _answer_subject(response: Mapping[str, Any]) -> dict[str, Any]:
    receipt = ("memory_key", "target_memory_id", "content_sha256")
    applied = [
        {name: row[name] for name in receipt}
        for row in response["rows"]
        if row["status"] == "applied"
    ]
    return {**{name: response[name] for name in _SUBJECT_FIELDS}, "applied_rows": applied}


def _whole_subject(
    whole: MemoryCopyRuleRunOutput, stored: Mapping[str, Any], trigger: str
) -> dict[str, Any]:
    """The audit subject of a run that was made, from its whole answer: the subject of
    `run_audit_subject`, and what started the run (`manual`, `request` or `schedule`),
    the trace its proposals carry and the owner on whose authority it ran."""
    return {
        **_answer_subject(whole.model_dump(mode="json")),
        "trigger": trigger,
        "executed_as": copy_rule_trace(str(stored["rule_id"]), int(stored["revision"])),
        "authorized_by": str(stored["owner"]),
    }


def run_audit_subject(input: MemoryCopyRuleRunInput, response: dict[str, Any]) -> dict[str, Any]:
    """What a call's audit row records: the rule, the revision and hash of the
    conditions evaluated, the source, whether the call wrote, and the counts. A preview
    names no memory. A run names each proposal it wrote by the source's key, the copy's
    id and the content hash copied, and holds no memory text: `loom.audit_log` outlives
    the memories.

    The row of a run is whole whoever asked for it: the subject the handler kept for
    this request, not the answer, which may withhold the source's counts from its
    caller. With none kept the subject is built from the answer, and from an answer
    that withheld them it holds the fields every reader of the destination reads."""
    kept = _RUN_SUBJECT.get()
    if kept is not None:
        return kept
    subject = _answer_subject(response)
    if response.get("source_counts") == "withheld":
        return {k: v for k, v in scoped_run_subject(subject).items() if k != "source_counts"}
    return subject


def _view(row: dict[str, Any]) -> CopyRule:
    conditions, readable = stored_conditions(str(row["conditions"]))
    stored = _stored_schedule(row)
    # Hours without a consent time are no schedule.
    schedule = (
        CopyRuleSchedule(
            every_hours=stored.hours,
            revision=stored.revision,
            consented_at=stored.consented_at,
            live=schedule_live(row),
        )
        if stored.hours > 0 and stored.consented_at is not None
        else None
    )
    return CopyRule(
        rule_id=str(row["rule_id"]),
        from_namespace=str(row["from_namespace"]),
        conditions=conditions,
        enabled=bool(row["enabled"]),
        revision=int(row["revision"]),
        owner=str(row["owner"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        readable=readable,
        schedule=schedule,
        executed_as=copy_rule_trace(str(row["rule_id"]), int(row["revision"])),
    )


def _listed(row: dict[str, Any], run: Mapping[str, Any] | None, *, reason_served: bool) -> CopyRule:
    """`row` as the list answers it: with `run`, its last run, and when it
    is next due. Every viewer of the destination reads the run's outcome, times and
    counts, which are the destination's; the reason only when `reason_served`."""
    last = (
        None
        if run is None
        else CopyRuleLastRun(
            revision=int(run["revision"]),
            trigger=str(run["trigger"]),
            started_at=run["started_at"],
            finished_at=run["finished_at"],
            outcome=str(run["outcome"]),
            reason=str(run["reason"]) if reason_served else None,
            applied=int(run["applied"]),
            failed=int(run["failed"]),
            pending=int(run["pending"]),
        )
    )
    due = next_due(
        live=schedule_live(row),
        every_hours=int(row["schedule_hours"]),
        consented_at=row["schedule_consented_at"],
        last_started_at=run["started_at"] if run is not None else None,
        last_outcome=str(run["outcome"]) if run is not None else "",
    )
    return _view(row).model_copy(update={"last_run": last, "next_due": due})
