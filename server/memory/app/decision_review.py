"""Review records of decisions, written and converged (docs/architecture/memory-architecture.md,
"Decision reviews"). The records in `loom.decision_reviews` are the truth of a decision's
confirmation and of a person's mark; the decision's status, its lineage edges and
`loom.memory.verified_by` follow them. `verified_by` is written only here
(`sync_projection`) or by memory.verify from `on_verify`'s plan.

`decision.review` confirms; corrects (the reviewer's version first, then a `correct`
record that confirms it); marks wrong (a `reject` record, then the decision rejected at
the content marked); or withdraws the caller's own confirmation or mark, a withdrawn mark
reopening the decision, as does a namespace admin's withdraw of another person's mark.
Each runs under the decision's review lease, then `converge` writes what still differs:
the status `review_state.expected_status` asks (a standing mark beats a later extractor
write; any other write after the deciding record, such as another path's Contract after
a withdraw, wins), the edges `review_state.edge_moves` names, then the attestation.
`memory.verify` and `stewardship.review` of a decision write their record under the
same lease, then the attestation the records project.

A write that fails after its record stands is finished by a retry (a repeat, which writes
no record) or by the review leg of the decision_cascade worker: it converges every
decision with a record since its cursor, and every decision with a reject record each
BACKFILL_EVERY_S (the reject sweep), each write leaving a `decision.review.reconcile`
audit row, and stores an upgrade record for each attestation no record explains.

Records and the leg are written only once every replica runs the build that reads them
(`review_fleet_ready`)."""

from __future__ import annotations

import asyncio
import itertools
import logging
import re
import time
import uuid
from collections import defaultdict
from collections.abc import AsyncIterator, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, NamedTuple

from fastapi import HTTPException

from server.auth import aliases, machines
from server.auth.authz import row_reach
from server.auth.fail_closed import note_answered_unverified
from server.core import ch, governance_journal, leases, org_registry, request_work
from server.core.ch import own_write_reads
from server.core.datetimes import as_aware_utc, parse_iso_dt, to_naive_utc, utc_now
from server.core.errors import (
    AuthInsufficientError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.hashing import served_content_sha256
from server.core.pg_lease import PublicationPending
from server.erasure.app import ledger_reads
from server.erasure.domain.scopes import ERASED, may_cover
from server.identity.app.policy_gate import gate_row
from server.knowledge.app import discussion_reads
from server.knowledge.app.discussion_reads import ItemFacts
from server.memory.api.models_decision import (
    CorrectFields,
    DecisionReviewInput,
    DecisionReviewOutput,
)
from server.memory.app import decisions as svc
from server.memory.app.decision import DecisionChangedError, NoActiveDecisionError, rewrite_decision
from server.memory.app.decision_trust import (
    caller_aliases,
    cited_facts,
    fallback_origins,
    is_mined,
    own_edge,
    review_offer,
    row_facts,
    skipped,
)
from server.memory.app.id_namespace import live_head_by_id, namespace_for_id, refuse_wildcard_row
from server.memory.app.log_once import LogOnce
from server.memory.app.provenance import deciding_actor
from server.memory.domain import trust
from server.memory.domain.lineage import LineageEdge, MemoryKey, parse_citation
from server.memory.domain.lock import assert_unlocked
from server.memory.domain.review_copy import CHANGED, ERROR_COPY, refusal_text
from server.memory.domain.review_state import (
    ADMIN_REQUIRED,
    AS_ADMIN,
    CORRECTABLE_FIELDS,
    DECISION_REVIEW_MIGRATION,
    FIELDS,
    HASH,
    HASHED_ACTIONS,
    KEY_CHANGE,
    MARKED_WRONG,
    NO_CHANGE,
    NOT_A_DECISION,
    NOTHING_TO_WITHDRAW,
    PERSON_REQUIRED,
    REASON,
    REVIEW_HISTORY_FULL,
    WRITER_REQUIRED,
    Confirmation,
    Projection,
    ReviewRecord,
    RowFacts,
    adopted,
    attestation_agrees,
    deciding_record,
    derive_confirmation,
    edge_moves,
    expected_status,
    kind_of,
    next_at,
    next_second,
    own_reject,
    own_standing,
    projection,
    reject_reason_text,
    reopens,
    repeat_of,
    standing_reject,
    stands_at,
)
from server.memory.domain.sensitivity import ATTRIBUTE_TAG_PREFIX, SENSITIVITY_TAG_PREFIX
from server.memory.store import decision_reviews as store
from server.memory.store import decision_sources
from server.memory.store.lifecycle import reject_by_identity, reopen_by_id
from server.memory.store.pg_memory import AdmissionContendedError, HeadMoved
from server.memory.store.reads import heads_by_ids
from server.memory.store.records import live_writer_record
from server.memory.store.rows import MemoryRow
from server.observability import audit, degradations
from server.operations.base import Role
from server.workers import pass_context
from server.workers.status import set_worker_identity

log = logging.getLogger(__name__)

WORKER: Final = "decision_cascade"
REVIEW_LEASE_TTL_S: Final = 15  # not a setting: one review's reads and writes
FLEET_READY_CACHE_S: Final = 60  # not a setting: a true fleet answer is kept this long
RECONCILE_ACTOR: Final = "process:loom-review-reconcile"
PROJECTION_ATTEMPTS: Final = 3  # not a setting: re-reads of a head that moved
BACKFILL_ROWS: Final = 500  # not a setting: one statement's page per namespace per pass
BACKFILL_EVERY_S: Final = 6 * 3600  # not a setting: the backfill's period once it found none
RECONCILE_MARGIN_S: Final = 120  # not a setting: the review lease's TTL plus clock skew
PENDING_MAX: Final = 500  # not a setting: rows the leg could not repair, read again next pass
# What this build's leg repairs; a stored state naming fewer steps is read as no cursor.
CONVERGES: Final = ("status", "edges", "projection")
_VERIFY: Final = "memory.verify"
_STEWARD: Final = "stewardship.review"
_REVIEW: Final = "decision.review"
_ROLLOUT: Final = "not every replica records decision reviews yet; retry once the rollout is done"
_NOT_FOUND: Final = "no decision with that id"
_NO_RECORD: Final = "the decision has no live record to correct; read it again"
# The tags the server works out again on every write.
_SERVER_LABELS: Final = (SENSITIVITY_TAG_PREFIX, ATTRIBUTE_TAG_PREFIX)
_SHA256: Final = re.compile(r"[0-9a-f]{64}")
# The confirmation states under which a decision's check flags read as checked.
_CHECKED: Final = ("confirmed", "corrected")
_BUSY: Final = "another review of this decision is being saved; retry"
_LAPSED: Final = "the review's hold lapsed; retry it"
_CHANGED: Final = "the decision changed since it was read; read it again and review what it says"

_ready_until = 0.0
_logged = LogOnce()


class VerifyPlan(NamedTuple):
    """What memory.verify writes for a decision: the projection, and whether to write it
    (False only for a revoke that wrote no record while the stored attestation agrees)."""

    projection: Projection
    write: bool


class LegCounts(NamedTuple):
    reconciled: int = 0
    backfilled: int = 0


class ProjectionBehind(Exception):
    """The attestation still differs from what the records project: a retry of the action
    or the review leg writes it."""


# Inside `via`, the `repeat` of the op whose own records already stand while memory.verify
# writes their projection; None outside it.
_VIA_REPEAT: ContextVar[bool | None] = ContextVar("decision_review_via", default=None)


@contextmanager
def via(*, repeat: bool) -> Iterator[None]:
    """While set, `on_verify` inserts no record: the op (stewardship.review) wrote its
    own, and memory.verify writes only their projection. `repeat`: the op found its
    actor's confirmation standing and wrote none, so the projection moves `verified_at`
    past every record as a repeat's does; otherwise it takes the op's new record's time."""
    token = _VIA_REPEAT.set(repeat)
    try:
        yield
    finally:
        _VIA_REPEAT.reset(token)


async def review_fleet_ready() -> bool:
    """Every live replica runs a build that reads review records; a true answer is kept
    FLEET_READY_CACHE_S, a false one never."""
    global _ready_until
    if time.monotonic() < _ready_until:
        return True
    ready = await machines.fleet_at(ch.get_client(), DECISION_REVIEW_MIGRATION)
    if ready:
        _ready_until = time.monotonic() + FLEET_READY_CACHE_S
    return ready


@asynccontextmanager
async def review_lease(org: str, memory_id: str, *, wait_s: float = 5.0) -> AsyncIterator[None]:
    """Hold the decision's review lease for the block: one review's reads, record and
    writes at a time. Busy, unavailable or lapsed answers 503 OVERLOADED; a lapsed hold
    may leave the record standing, and the retry takes the repeat path. A lease failure
    of the block's own writes goes up as it is: a lease store outage is no contention."""
    name = f"decision_review:{org}:{memory_id}"
    held = False
    try:
        async with leases.cluster_lease(name, ttl_s=REVIEW_LEASE_TTL_S, wait_s=wait_s):
            held = True
            yield
    except (leases.LeaseBusy, leases.LeaseUnavailable) as e:
        if held:
            raise
        retry = 1 if isinstance(e, leases.LeaseBusy) else 2
        raise OverloadedError(_BUSY, retry_after_s=retry) from e
    except leases.LeaseLost as e:
        if e.args != (name,):
            raise
        raise OverloadedError(_LAPSED, retry_after_s=2) from e


def _now() -> datetime:
    return utc_now()


def _second(at: datetime | None) -> datetime | None:
    """A projection time as `loom.memory.verified_at` stores it: naive UTC, whole seconds."""
    return None if at is None else to_naive_utc(at.replace(microsecond=0))


def _identity(row: MemoryRow) -> dict[str, Any]:
    return {
        "namespace": row.namespace,
        "agent": row.agent,
        "user_id": row.user_id,
        "session_id": row.session_id,
        "memory_key": row.memory_key,
    }


def _new_record(
    row: MemoryRow,
    records: Sequence[ReviewRecord],
    *,
    action: str,
    via_op: str,
    actor: str,
    sha: str,
    participant: bool = False,
    note: str = "",
    withdraws: str = "",
    sha_after: str = "",
    fields: tuple[str, ...] = (),
    reason: str = "",
) -> ReviewRecord:
    """A record of `action` on content `sha` (a correction's: leaving `sha_after`), timed
    after every record and after the head's attestation."""
    ats = [r.at for r in records]
    if row.verified_at is not None:
        # A steward's repeat dates `verified_at` to the next whole second: a record older
        # than it would make `adopted` read it as an older build's confirmation.
        ats.append(as_aware_utc(row.verified_at))
    newest = max(ats, default=None)
    return ReviewRecord(
        review_id=uuid.uuid4().hex,
        memory_id=str(row.memory_id),
        action=action,
        via=via_op,
        actor=actor if actor == ERASED else trust.fold_principal(actor),
        at=next_at(_now(), newest),
        participant=participant,
        sha256_before=sha,
        sha256_after=sha_after or sha,
        fields=fields,
        reason=reason,
        note=note,
        withdraws=withdraws,
    )


def _stored_row(row: MemoryRow, r: ReviewRecord) -> dict[str, Any]:
    return store.record_row(
        row.org,
        _identity(row),
        r.memory_id,
        at=r.at,
        review_id=r.review_id,
        action=r.action,
        via=r.via,
        actor=r.actor,
        participant=r.participant,
        sha_before=r.sha256_before,
        sha_after=r.sha256_after,
        fields=r.fields,
        reason=r.reason,
        note=r.note,
        withdraws=r.withdraws,
    )


def _decision_records(read: store.RecordsRead, memory_id: str) -> list[ReviewRecord]:
    """The decision's records; a decision past the record limit refuses the review before
    anything is written."""
    try:
        return read.get(memory_id)
    except store.RecordsTooMany as e:
        raise ValidationError(ERROR_COPY[REVIEW_HISTORY_FULL], reason=REVIEW_HISTORY_FULL) from e


async def _records(row: MemoryRow) -> list[ReviewRecord]:
    """The row's records, read where its last record was written."""
    with own_write_reads():
        read = await store.records_of(row.org, [(row.namespace, str(row.memory_id))])
    return _decision_records(read, str(row.memory_id))


async def _spellings(org: str, subject: str) -> list[str]:
    return await aliases.spellings(org, subject) if subject else []


async def _erasure_reaching(
    org: str, namespace: str, actor: str, *, users_since: int, namespaces_since: int
) -> Literal["user", "namespace", "unreadable"] | None:
    """Which erasure an upgrade record by `actor` in `namespace` meets: a namespace erasure
    running since `namespaces_since`, else a user erasure of the actor in the ledger since
    `users_since`; "unreadable" when the ledger or the directory cannot be read."""
    margin = ledger_reads.LEDGER_CLOCK_MARGIN_S
    subject = trust.subject_of(actor) if actor.startswith(trust.HUMAN_PREFIX) else ""
    try:
        users, others, spellings = await asyncio.gather(
            ledger_reads.unfinished_reaching(org, namespace, None, users_since, margin),
            ledger_reads.unfinished_reaching(org, namespace, None, namespaces_since, margin),
            _spellings(org, subject),
        )
    except Exception as e:  # noqa: BLE001 — an unread ledger refuses the store
        log.warning("decision reviews: erasure ledger unread: %s", type(e).__name__)
        return "unreadable"
    if any(
        r["scope_type"] != "user_id"
        and may_cover(str(r["scope_type"]), str(r["scope_value"]), namespace)
        for r in others
    ):
        return "namespace"
    names = {s.casefold() for s in spellings}
    if any(
        r["scope_type"] == "user_id" and str(r["scope_value"]).casefold() in names for r in users
    ):
        return "user"
    return None


def _refused(on_unread: Literal["skip", "refuse"]) -> None:
    if on_unread == "refuse":
        raise OverloadedError(
            "a namespace erasure is running, or the erasure ledger could not be read; retry",
            retry_after_s=2,
        )


async def persist_adopted(
    org: str,
    namespace: str,
    row: MemoryRow,
    record: ReviewRecord,
    *,
    on_unread: Literal["skip", "refuse"],
) -> ReviewRecord | None:
    """Store the upgrade record `adopted` built for an attestation no record explains,
    unless an erasure forbids it, and answer the record as stored: by `<erased>` when a
    user erasure of its actor is in the ledger (one completed by a build without
    `verified_by.scrub` left the name in `verified_by` until the re-verify repair rewrites
    it); nothing while a namespace erasure runs or the ledger cannot be read (`refuse`:
    503, `skip`: None). The ledger is read again after the insert, so an erasure that
    began meanwhile deletes or scrubs what was stored."""
    started = int(time.time())
    hit = await _erasure_reaching(
        org, namespace, record.actor, users_since=0, namespaces_since=started
    )
    if hit in ("namespace", "unreadable"):
        _refused(on_unread)
        return None
    stored = replace(record, actor=ERASED) if hit == "user" else record
    await store.insert_records([_stored_row(row, stored)])
    again = await _erasure_reaching(
        org, namespace, record.actor, users_since=started, namespaces_since=started
    )
    if again is None or (again == "user" and stored.actor == ERASED):
        return stored
    with governance_journal.not_journalled("erasure.fence"):
        await store.delete_by_review_ids(org, namespace, record.memory_id, [record.review_id])
    if again != "user":
        _refused(on_unread)
        return None
    stored = replace(record, actor=ERASED)
    await store.insert_records([_stored_row(row, stored)])
    return stored


def _unstored(
    records: Sequence[ReviewRecord], folded: Sequence[ReviewRecord]
) -> ReviewRecord | None:
    """The upgrade record `adopted` added to `records`, or None."""
    known = {r.review_id for r in records}
    return next((r for r in folded if r.review_id not in known), None)


async def _adopted_stored(row: MemoryRow, facts: RowFacts) -> list[ReviewRecord]:
    """The row's records, adopted, with the upgrade record stored first (`_store_adopted`)."""
    return adopted(await _store_adopted(row, facts, await _records(row)), facts)


async def _store_adopted(
    row: MemoryRow, facts: RowFacts, records: list[ReviewRecord]
) -> list[ReviewRecord]:
    """`records`, the row's stored records, with the upgrade record of an attestation no
    record explains stored and added: a review never writes over a confirmation it does
    not hold as a record. An erasure that forbids storing it refuses the review (503)."""
    extra = _unstored(records, adopted(records, facts))
    if extra is None:
        return records
    stored = await persist_adopted(row.org, row.namespace, row, extra, on_unread="refuse")
    return [*records, stored] if stored is not None else records


async def on_verify(row: MemoryRow, *, actor: str, revoke: bool, sha: str) -> VerifyPlan:
    """memory.verify of a decision, under its review lease: the record the call makes, if
    any, and the projection memory.verify writes. An attestation by an actor whose
    confirmation already stands at this content writes no record and still moves
    `verified_at` past every record (what clears an out-of-date mark); a revoke writes
    `cleared` only when a confirmation or a process check stands at this content. Under
    `via` the op's own records stand already and none is written. `row` is the head read
    under the lease."""
    facts = row_facts(row, current_sha256=sha)
    records = await _adopted_stored(row, facts)
    repeat = None if revoke else repeat_of(records, actor=actor, current_sha256=sha)
    new: ReviewRecord | None = None
    via_repeat = _VIA_REPEAT.get()
    if via_repeat is not None:
        if not via_repeat:
            repeat = None  # the confirm the op just wrote is what `repeat_of` found
    else:
        if revoke and stands_at(records, sha):
            new = _new_record(row, records, action="cleared", via_op=_VERIFY, actor=actor, sha=sha)
        elif repeat is None and not revoke:
            action = "process_checked" if actor.startswith(trust.PROCESS_PREFIX) else "confirm"
            new = _new_record(row, records, action=action, via_op=_VERIFY, actor=actor, sha=sha)
        if new is not None:
            await store.insert_records([_stored_row(row, new)])
    after = [*records, new] if new is not None else records
    proj = projection(after, current_sha256=sha, head_actor=facts.head_actor)
    if repeat is not None and proj.actor and repeat.action in kind_of(proj.actor):
        proj = Projection(proj.actor, next_second(_now(), max(r.at for r in after)))
    write = not revoke or new is not None or not attestation_agrees(facts, after, proj)
    return VerifyPlan(proj, write)


async def on_stewardship(row: MemoryRow, *, result: str, actor: str) -> bool:
    """stewardship.review of a decision, under its own review lease, released before the
    memory.verify that follows takes it: `confirmed` records a confirm (none for the
    steward's repeat); `correction_requested` clears a standing confirmation or process
    check; `needs_evidence` clears one and records the request unless one stands. Where
    no verify follows (a result other than `confirmed` on `row`'s columns that attest
    nothing) it writes the projection itself. The records fold the head read under the
    lease; one gone or holding other content than `row`, the content the steward
    reviewed, refuses (409) before anything is written. True for the steward's repeat of
    a confirmation (`via`'s `repeat`)."""
    async with review_lease(row.org, str(row.memory_id)):
        sha = trust.row_content_sha256(row)
        head = await _head(row.org, row.namespace, str(row.memory_id))
        live = trust.row_content_sha256(head) if head is not None else ""
        if head is None or live != sha:
            raise PreconditionFailedError(
                _CHANGED,
                # A refusal leaves no audit row, so it carries no hash of a `high` row.
                current_sha256="" if head is None or head.sensitivity == "high" else live,
            )
        facts = row_facts(head, current_sha256=sha)
        records = await _adopted_stored(head, facts)
        new: list[ReviewRecord] = []
        repeat = False

        def record(action: str) -> None:
            new.append(
                _new_record(
                    head, [*records, *new], action=action, via_op=_STEWARD, actor=actor, sha=sha
                )
            )

        if result == "confirmed":
            repeat = repeat_of(records, actor=actor, current_sha256=sha) is not None
            if not repeat:
                record("confirm")
        else:
            if stands_at(records, sha):
                record("cleared")
            folded = derive_confirmation(
                [*records, *new], current_sha256=sha, head_actor=facts.head_actor
            )
            if result == "needs_evidence" and not folded.needs_evidence:
                record("needs_evidence")
        await store.insert_records([_stored_row(head, r) for r in new])
        # `row`'s columns, as the caller's choice of whether a verify follows reads them.
        if result != "confirmed" and not trust.attests(row.verified_by, row.verified_sha256, sha):
            await _project_now(head, actor=actor, cause=result)
        return repeat


async def _project_now(row: MemoryRow, *, actor: str, cause: str) -> None:
    """The projection a stewardship result no memory.verify follows: from the records and
    head read again; one still behind is left to the leg."""
    try:
        head, records = await _reread(row.org, row.namespace, str(row.memory_id))
        if head is not None:
            await sync_projection(head, records, cause=cause, caller=actor)
    except Exception as e:  # noqa: BLE001 — the record stands; the leg finishes the rest
        log.warning("stewardship.review: projection of %s behind: %s", row.memory_id, e)
        degradations.partial("stewardship.review", "followup_behind", e)


async def _head(org: str, namespace: str, memory_id: str) -> MemoryRow | None:
    """The decision's head, read where its last write went: under the review lease, the
    version another review wrote while this one waited for it."""
    with own_write_reads():
        heads = await heads_by_ids(org, namespace, [memory_id], strong=True)
    return heads.get(memory_id)


async def _reread(
    org: str, namespace: str, memory_id: str
) -> tuple[MemoryRow | None, list[ReviewRecord]]:
    """The decision's head and records, read where their last writes went."""
    with own_write_reads():
        head, read = await asyncio.gather(
            _head(org, namespace, memory_id), store.records_of(org, [(namespace, memory_id)])
        )
    return head, read.get(memory_id)


async def sync_projection(
    row: MemoryRow, records: Sequence[ReviewRecord], *, cause: str, caller: str
) -> int | None:
    """Rewrite the attestation columns to what `adopted(records, row)` projects, when they
    disagree; the version written, None when nothing was (the columns agree, or the head
    is gone). An upgrade record (an attestation a build
    without decision reviews wrote after every record) is stored before any rewrite, which
    would otherwise erase the only trace of that confirmation. A head that moved is read
    again, at most PROJECTION_ATTEMPTS times; a memory deletion's fence raises at once."""
    from server.memory.app.verify import write_attestation

    for _ in range(PROJECTION_ATTEMPTS):
        facts = row_facts(row)
        folded = adopted(records, facts)
        proj = projection(folded, current_sha256=facts.current_sha256, head_actor=facts.head_actor)
        if attestation_agrees(facts, folded, proj):
            return None
        if (extra := _unstored(records, folded)) is not None:
            stored = await persist_adopted(row.org, row.namespace, row, extra, on_unread="skip")
            if stored is None:
                raise ProjectionBehind("an attestation no record explains could not be stored")
            records = [*records, stored]
            folded = adopted(records, facts)
            proj = projection(
                folded, current_sha256=facts.current_sha256, head_actor=facts.head_actor
            )
            if attestation_agrees(facts, folded, proj):
                return None
        try:
            version = await write_attestation(
                row, actor=proj.actor, verified_at=_second(proj.at), sha=facts.current_sha256
            )
        except (HeadMoved, AdmissionContendedError, OverloadedError):
            head, records = await _reread(row.org, row.namespace, str(row.memory_id))
            if head is None:
                return None
            row = head
            continue
        await audit.emit(
            "decision.review.projection",
            org=row.org,
            namespace=row.namespace,
            actor=caller,
            subject={
                "memory_id": str(row.memory_id),
                "cause": cause,
                "projected_actor": proj.actor,
            },
        )
        return version
    raise ProjectionBehind(f"the attestation of {row.memory_id} moved {PROJECTION_ATTEMPTS} times")


# ---------------------------------------------------------------------------------------
# decision.review


class _ReviewReads(NamedTuple):
    """What a review decides on, read under the decision's review lease."""

    head: MemoryRow | None  # gone or past its expiry: None
    records: store.RecordsRead
    edges: list[LineageEdge]  # every edge of a mined decision's key, any state
    cite: tuple[str, list[str]] | None  # its citation: (doc_namespace, candidate uris)
    document: ItemFacts | None  # the cited document's facts, for the participant match
    aliases: list[str]  # the caller's lower-cased spellings
    may_write: bool | None  # the caller's write grant on the namespace; None: unread
    may_admin: bool | None  # the caller's admin grant on the namespace; None: unread

    @property
    def edge(self) -> LineageEdge | None:
        """The row's own edge that speaks for it, for a mined decision."""
        return own_edge(str(self.head.memory_id), self.edges) if self.head is not None else None


async def handle_decision_review(input: DecisionReviewInput) -> DecisionReviewOutput:
    """Confirm, correct or mark wrong a decision, or withdraw your own confirmation or
    mark. The records are the source of truth; the status, the edges and `verified_by`
    follow them, written through the memory write path. The action runs under the
    decision's review lease, so two reviews of one decision are ordered, and decides on
    the head read under it."""
    if not await review_fleet_ready():
        raise OverloadedError(_ROLLOUT, retry_after_s=30)
    row = await _reviewed_row(input.org, input.memory_id)
    await gate_row("decision.review")
    if row.memory_type != "decision":
        message = ERROR_COPY[NOT_A_DECISION].format(memory_type=row.memory_type)
        raise ValidationError(message, reason=NOT_A_DECISION)
    actor = trust.fold_principal(deciding_actor())
    if not actor:
        reason = PERSON_REQUIRED
        raise AuthInsufficientError(
            refusal_text(input.action, reason, origin="recorded"), reason=reason
        )
    if input.action in HASHED_ACTIONS:
        _check_hash(row, input.if_match_sha256)  # refused early; decided under the lease
        _check_lock(row, input.action)
    if input.fields is not None and input.action != "correct":
        raise ValidationError(ERROR_COPY[FIELDS], reason=FIELDS, field="fields")
    if input.reason and input.action != "reject":
        raise ValidationError(ERROR_COPY[REASON], reason=REASON, field="reason")
    async with review_lease(row.org, str(row.memory_id)):
        return await _review(input, row, actor)


def _not_found(memory_id: str) -> NotFoundError:
    """The refusal for a decision that is not there. It is the refusal for an id no
    namespace holds, so the call's ledger row names no namespace the lookup noted
    (`request_work.drop_row_namespace`)."""
    request_work.drop_row_namespace()
    return NotFoundError(_NOT_FOUND, memory_id=memory_id)


async def _reviewed_row(org: str, memory_id: str) -> MemoryRow:
    """The row `memory_id` names, in the one namespace holding it that the caller
    reads: a row the caller cannot read answers as a missing one. It answers nothing the
    row holds: the rules of the row's namespace judge the call before its type is named."""
    ns = await namespace_for_id(org, memory_id, Role.VIEWER, strong=True)
    row = await live_head_by_id(org, ns, memory_id) if ns is not None else None
    if row is None:
        raise _not_found(memory_id)
    refuse_wildcard_row(row.namespace)
    return row


def _changed(row: MemoryRow | None) -> PreconditionFailedError:
    """The 409 of a review of other content than the decision holds. A refusal leaves no
    audit row, so it carries no hash of a `high` row."""
    sha = "" if row is None or row.sensitivity == "high" else served_content_sha256(row.value)
    return PreconditionFailedError(CHANGED, current_sha256=sha)


def _check_hash(row: MemoryRow, if_match: str) -> str:
    """The row's content hash, which `if_match` must name: 422 for a malformed hash, 409
    for one of another content."""
    if not _SHA256.fullmatch(if_match):
        raise ValidationError(ERROR_COPY[HASH], reason=HASH, field="if_match_sha256")
    sha = served_content_sha256(row.value)
    if sha != if_match:
        raise _changed(row)
    return sha


def _check_lock(row: MemoryRow, action: str) -> None:
    """A mark of an active decision is a Contract: a lock refusing a delete refuses it
    (423) before any record."""
    if action == "reject" and row.status != "rejected":
        assert_unlocked(row, "delete", op=_REVIEW)


def _note_unread_grant(action: str, why: str, reads: _ReviewReads) -> None:
    """Count the refusal `why` of `action` as the server's when a grant that could not be
    read decided it: the write grant decides a confirm's refusal and a writer_required,
    the admin grant an admin_required and the reopen of a mark another person made."""
    if why == ADMIN_REQUIRED or (why == MARKED_WRONG and action == "withdraw"):
        unread = reads.may_admin is None
    elif why == MARKED_WRONG:
        unread = False  # only a withdraw reopens a decision marked wrong
    else:
        unread = (action == "confirm" or why == WRITER_REQUIRED) and reads.may_write is None
    if unread:
        note_answered_unverified()


async def _review(input: DecisionReviewInput, row: MemoryRow, actor: str) -> DecisionReviewOutput:
    """The review under the lease: decide on the head and records read now, record the
    action (none for a repeat), converge the status, edges and attestation, and answer: a
    correction whose version's publication is pending answers that instead."""
    reads = await _review_reads(row)
    head = reads.head
    if head is None:
        raise _not_found(input.memory_id)
    action = input.action
    if action in HASHED_ACTIONS:
        sha = _check_hash(head, input.if_match_sha256)
        _check_lock(head, action)
    else:
        sha = served_content_sha256(head.value)
    facts = row_facts(head, current_sha256=sha)
    stored = _decision_records(reads.records, str(head.memory_id))
    stored = await _store_adopted(head, facts, stored)
    records = adopted(stored, facts)
    origin = await _origin(head, reads)
    offer = review_offer(
        caller=actor,
        aliases=reads.aliases,
        can_write=bool(reads.may_write),
        is_admin=bool(reads.may_admin),
        origin=origin,
        facts=reads.document,
        row=facts,
        records=records,
    )
    reason = offer.refusals.get(action)
    if reason == PERSON_REQUIRED:
        raise AuthInsufficientError(refusal_text(action, reason, origin=origin), reason=reason)
    record = _repeated(action, records, actor, facts, offer.actions)
    changed = record is None
    after: MemoryRow | None = head
    pending: PublicationPending | None = None
    if record is not None:
        if action == "reject":
            after = await _reject_again(head, record, sha, may_write=reads.may_write, origin=origin)
    else:
        if reason:  # after the repeats: a retry is not refused by what changed since
            _note_unread_grant(action, reason, reads)
            raise AuthInsufficientError(
                refusal_text(action, reason, origin=origin, participant=offer.participant),
                reason=reason,
            )
        if action not in offer.actions:
            why = MARKED_WRONG if head.status == "rejected" else NOTHING_TO_WITHDRAW
            _note_unread_grant(action, why, reads)
            raise ValidationError(ERROR_COPY[why], reason=why)
        record, after, pending = await _dispatch(
            input, head, records, actor, sha, offer.participant
        )
        stored = [*stored, record]
    if after is not None:
        await _converge(after, stored, reads.edges, caller=actor, cause=action)
    if pending is not None:
        raise pending  # committed and converged; ClickHouse does not hold the version yet
    before = derive_confirmation(records, current_sha256=sha, head_actor=facts.head_actor)
    out = await _answer(after or head, stored, record, changed=changed, sha=sha, action=action)
    flags = len(reads.edge.check_flags) if reads.edge is not None and origin == "meeting" else 0
    if before.state not in _CHECKED and out.confirmation.state in _CHECKED:
        out.check_flags_reviewed = flags
    return out


async def _review_reads(row: MemoryRow) -> _ReviewReads:
    """The head, the records, the edges of a mined decision's key, the cited document's
    facts, the caller's spellings and whether they may write and administer the decision's
    namespace, side by side, each read where the decision's last write went. A document in
    a namespace the caller cannot read is read for its participant emails only. A grant
    that could not be read is no grant, and marks only a refusal it decided as the
    server's (`_note_unread_grant`)."""
    org, ns, mid = row.org, row.namespace, str(row.memory_id)
    key = _key_of(row)
    mined = is_mined(row)
    cite = parse_citation(row.source_resource_id or "") if mined else None
    with own_write_reads():
        head, read, edges, docs, spellings, (may_write, may_admin) = await asyncio.gather(
            live_head_by_id(org, ns, mid),
            store.records_of(org, [(ns, mid)]),
            decision_sources.edges_of_decisions(org, [key]) if mined else skipped({}),
            discussion_reads.item_facts(org, cite[0], cite[1]) if cite else skipped({}),
            caller_aliases(org, deciding_actor()),
            asyncio.gather(row_reach(org, ns, Role.WRITER), row_reach(org, ns, Role.ADMIN)),
        )
    key_edges = edges.get(key, [])
    by_address = {(cite[0], uri): f for uri, f in docs.items()} if cite else {}
    document = cited_facts(own_edge(mid, key_edges), cite, by_address)
    return _ReviewReads(head, read, key_edges, cite, document, spellings, may_write, may_admin)


def _key_of(row: MemoryRow) -> MemoryKey:
    return (row.namespace, row.agent, row.user_id, row.session_id, row.memory_key)


async def _origin(head: MemoryRow, reads: _ReviewReads) -> str:
    """Where the decision came from: its edge's origin, else for a mined decision the one
    its cited document's head gives, else `recorded`."""
    if reads.edge is not None:
        return reads.edge.origin
    if not is_mined(head):
        return "recorded"
    mid = str(head.memory_id)
    return (await fallback_origins(head.org, {mid: reads.cite})).get(mid, "document")


def _repeated(
    action: str,
    records: Sequence[ReviewRecord],
    actor: str,
    facts: RowFacts,
    offered: Collection[str],
) -> ReviewRecord | None:
    """The caller's record a repeat of `action` finds standing, which it writes no record
    over: their confirmation (a process's check) at this content for a confirm; their
    standing mark of this content for a reject; for a withdraw with nothing of theirs left
    to undo, their newest record when it is a withdraw. On a rejected decision that
    withdraw must have reopened it, and for a caller `offered` a withdraw (a namespace
    admin) `converge` must still finish that reopen: a rejection since is a new one, which
    their withdraw reopens with a record of its own. Another caller's repeat answers as
    it is: another path's reject after their withdraw wins."""
    sha = facts.current_sha256
    if action == "confirm":
        return repeat_of(records, actor=actor, current_sha256=sha)
    if action == "reject":
        mine = own_reject(records, actor)
        return mine if mine is not None and mine.sha256_before == sha else None
    if action != "withdraw":
        return None  # a correction's retry meets the content it wrote (409)
    rejected = facts.status == "rejected"
    if rejected and standing_reject(records) is not None:
        return None  # a mark to withdraw
    if not rejected and own_standing(records, actor) is not None:
        return None  # a confirmation to withdraw
    last = next((r for r in reversed(records) if r.actor == actor), None)
    if last is None or last.action != "withdraw":
        return None
    if rejected and not reopens(last, records):
        return None
    if rejected and "withdraw" in offered and expected_status(records, facts) != "active":
        return None  # rejected again since their reopen
    return last


async def _dispatch(
    input: DecisionReviewInput,
    head: MemoryRow,
    records: Sequence[ReviewRecord],
    actor: str,
    sha: str,
    participant: bool,
) -> tuple[ReviewRecord, MemoryRow | None, PublicationPending | None]:
    """Record the caller's action and make its own write: a correction's version, a mark's
    status, a reopen's status. The record written, the head to converge (None for one gone
    since) and a correction's pending publication, raised once the head converged."""
    if input.action == "correct":
        return await _correct(input, head, records, actor, sha, participant)
    if input.action == "reject":
        record = _new_record(
            head,
            records,
            action="reject",
            via_op=_REVIEW,
            actor=actor,
            sha=sha,
            participant=participant,
            reason=input.reason,
            note=input.note,
        )
        await store.insert_records([_stored_row(head, record)])
        after = await _write_reject(head, [*records, record], record, sha, undo=True)
        return record, after, None
    record = _review_record(input, head, records, actor, sha, participant=participant)
    await store.insert_records([_stored_row(head, record)])
    if record.action == "withdraw" and head.status == "rejected":
        # Written here, not left to `converge`: a mark's own status write may share the
        # withdraw's second, which `expected_status` cannot order by time alone.
        return record, await _reopen(head), None
    return record, head, None


def _review_record(
    input: DecisionReviewInput,
    head: MemoryRow,
    records: Sequence[ReviewRecord],
    actor: str,
    sha: str,
    *,
    participant: bool,
) -> ReviewRecord:
    """The record of a confirm (a process's check) or a withdraw: of the caller's standing
    confirmation, or on a rejected decision of the standing mark, the caller's own or, as
    a namespace admin, another person's or one no record explains."""
    withdraws = ""
    fields: tuple[str, ...] = ()
    if input.action == "confirm":
        action = "process_checked" if actor.startswith(trust.PROCESS_PREFIX) else "confirm"
    elif head.status == "rejected":
        action, target = "withdraw", standing_reject(records)
        withdraws = target.review_id if target is not None else ""
        if target is None or target.actor != actor:
            fields = (AS_ADMIN,)
    else:
        action, mine = "withdraw", own_standing(records, actor)
        withdraws = mine.review_id if mine is not None else ""
    return _new_record(
        head,
        records,
        action=action,
        via_op=_REVIEW,
        actor=actor,
        sha=sha,
        participant=participant,
        note=input.note,
        withdraws=withdraws,
        fields=fields,
    )


def corrected_fields(fields: CorrectFields | None, current: Mapping[str, Any]) -> dict[str, Any]:
    """The fields a correction changes in the decision's record `current`: the outcome,
    reasoning and alternatives given that differ once stripped (a blank one changes
    nothing). A category or scenario that differs is refused (`key_change`): the key stays,
    and a new key is a new decision. Nothing changed is refused (`no_change`)."""
    given = fields or CorrectFields()
    for name in ("category", "scenario"):
        value = getattr(given, name)
        if value is not None and value.strip() != str(current.get(name) or "").strip():
            raise ValidationError(ERROR_COPY[KEY_CHANGE], reason=KEY_CHANGE)
    changed: dict[str, Any] = {}
    for name in ("outcome", "reasoning"):
        value = (getattr(given, name) or "").strip()
        if value and value != str(current.get(name) or "").strip():
            changed[name] = value
    if given.alternatives is not None:
        alternatives = svc.clean_alternatives(given.alternatives)
        if alternatives != svc.clean_alternatives(current.get("alternatives") or []):
            changed["alternatives"] = alternatives
    if not changed:
        raise ValidationError(ERROR_COPY[NO_CHANGE], reason=NO_CHANGE)
    return changed


async def _correct(
    input: DecisionReviewInput,
    head: MemoryRow,
    records: Sequence[ReviewRecord],
    actor: str,
    sha: str,
    participant: bool,
) -> tuple[ReviewRecord, MemoryRow, PublicationPending | None]:
    """A reviewer's correction: the decision's record and row written again with the
    fields changed, under the same key, by the reviewer (which freezes the row against the
    extractor), only over the content they read; then their `correct` record, which
    confirms the new content. The version comes first: its hash is what the record
    confirms. Under Postgres a 'high' row's version may be committed and its publication
    pending (`WrittenDecision.pending`): the record is written all the same, and the pending
    returned for the caller to raise once the head converged."""
    mid = str(head.memory_id)
    writer = await live_writer_record(head.org, head.namespace, head.memory_key)
    if writer is None or (writer.agent, writer.user_id, writer.session_id) != (
        head.agent,
        head.user_id,
        head.session_id,
    ):
        raise await _correction_refused(head, no_record=True)
    current = svc.parse_record_json(writer.record_json)
    changed = corrected_fields(input.fields, current)
    payload = current | changed
    payload["alternatives"] = svc.clean_alternatives(payload.get("alternatives") or [])
    payload["made_at"] = writer.created_at.isoformat()
    # The row's tags without the server's labels, which the write works out again.
    tags = [t for t in head.tags if not t.startswith(_SERVER_LABELS)]
    try:
        written = await rewrite_decision(head, writer, payload, tags=tags, if_match_sha256=sha)
    except NoActiveDecisionError:
        # The writer's record was retired since the read above.
        raise await _correction_refused(head, no_record=True) from None
    except DecisionChangedError:
        # Another record of the key since the read above.
        raise await _correction_refused(head, no_record=False) from None
    except HTTPException as e:
        # memory.set's hash mismatch, its fence finding the key deleted since the read, or
        # a row found deleted once its record was written.
        if not isinstance(e.detail, dict) or e.detail.get("code") != "PRECONDITION_FAILED":
            raise
        raise await _correction_refused(head, no_record=False) from None
    new = await _head(head.org, head.namespace, mid)
    if new is None:
        raise _not_found(mid)
    record = _new_record(
        new,
        records,
        action="correct",
        via_op=_REVIEW,
        actor=actor,
        sha=sha,
        sha_after=served_content_sha256(new.value),
        fields=tuple(f for f in CORRECTABLE_FIELDS if f in changed),
        participant=participant,
        note=input.note,
    )
    await store.insert_records([_stored_row(new, record)])
    return record, new, written.pending


async def _correction_refused(
    head: MemoryRow, *, no_record: bool
) -> NotFoundError | PreconditionFailedError:
    """The refusal of a correction its record read or its write turned down, decided on
    its head read again: a decision deleted since `head` was read answers as one that is
    not there, whenever the delete landed; a live one whose writer has no live record
    (`no_record`) answers `_NO_RECORD`, and any other the 409 with its current hash."""
    mid = str(head.memory_id)
    now = await _head(head.org, head.namespace, mid)
    if now is None:
        return _not_found(mid)
    if no_record:
        return NotFoundError(_NO_RECORD, memory_id=mid)
    return _changed(now)


async def _write_reject(
    head: MemoryRow,
    records: Sequence[ReviewRecord],
    record: ReviewRecord,
    sha: str,
    *,
    undo: bool,
) -> MemoryRow | None:
    """The status of the mark `record`: the decision rejected at the content it marked,
    then its head read again, which `converge` decides on (None: gone since). With `undo`
    (the mark's first attempt), a definitive refusal (a lock since, the row gone or its
    content moved) first records the mark as withdrawn by its maker, not applied."""
    mid = str(head.memory_id)
    try:
        written = await reject_by_identity(
            head.org,
            head.namespace,
            head.agent,
            head.user_id,
            head.memory_key,
            reject_reason_text(record.review_id),
            skip=lambda h: str(h.memory_id) != mid or served_content_sha256(h.value) != sha,
        )
    except HTTPException as e:
        if undo and e.status_code == 423:
            await _not_applied(head, records, record, "locked")
        raise
    fresh = await _head(head.org, head.namespace, mid)
    if written:
        return fresh
    if undo:
        await _not_applied(head, records, record, "gone" if fresh is None else "changed")
    if fresh is None:
        raise _not_found(mid)
    raise _changed(fresh)


async def _not_applied(
    head: MemoryRow, records: Sequence[ReviewRecord], record: ReviewRecord, why: str
) -> None:
    """Withdraw a mark its status write could not apply, in its maker's name: an impossible
    action leaves no standing record."""
    undo = _new_record(
        head,
        records,
        action="withdraw",
        via_op=_REVIEW,
        actor=record.actor,
        sha=record.sha256_before,
        note=f"not applied: {why}",
        withdraws=record.review_id,
    )
    await store.insert_records([_stored_row(head, undo)])


async def _reject_again(
    head: MemoryRow,
    record: ReviewRecord,
    sha: str,
    *,
    may_write: bool | None,
    origin: str,
) -> MemoryRow | None:
    """The rejecter's retry of a mark that stands: on a decision still active (a first
    attempt whose status write failed, even in the second of the write before it, which
    `expected_status` leaves), the status written as the first attempt would have; the
    head to converge. Only a writer marks: one who lost the grant since is refused."""
    if not may_write:
        if may_write is None:
            note_answered_unverified()
        reason = WRITER_REQUIRED
        raise AuthInsufficientError(refusal_text("reject", reason, origin=origin), reason=reason)
    if head.status == "rejected":
        return head
    return await _write_reject(head, [record], record, sha, undo=False)


class Converged(NamedTuple):
    """What `converge` wrote."""

    status: str = ""  # the status written; '' for none
    edges: int = 0  # the edges rewritten
    projection: int | None = None  # the attestation version written


class ReviewBehind(Exception):
    """An edge write was cut short twice: the review leg finishes it."""


def _status_move(records: Sequence[ReviewRecord], facts: RowFacts) -> str:
    """The status to write: `rejected` on an active decision, `active` on a rejected one,
    when the records ask it (`expected_status`); '' when the status agrees."""
    want = expected_status(records, facts)
    if (want, facts.status) in (("rejected", "active"), ("active", "rejected")):
        return str(want)
    return ""


async def converge(
    row: MemoryRow,
    records: Sequence[ReviewRecord],
    edges: Sequence[LineageEdge],
    *,
    caller: str,
    cause: str,
) -> Converged:
    """Bring the status, the edges and the attestation of the decision `row` in line with
    its records, in that order, writing only what differs; called under its review lease
    with the records and `edges` (its key's, as read) read where their last writes went.
    A status written is read back before the edges are judged. The review leg's writes
    (`caller` RECONCILE_ACTOR) each leave a `decision.review.reconcile` audit row."""
    facts = row_facts(row)
    folded = adopted(records, facts)
    standing = standing_reject(folded)
    status = _status_move(folded, facts)
    if status:
        head = await _write_status(row, standing)
        if head is None:
            return Converged()
        if head.status == status:
            unapplied = "reject_unapplied" if status == "rejected" else "reopen_unapplied"
            await _reconciled(head, caller, status, deciding_record(folded), unapplied)
        else:
            status = ""  # the write's guard left a head that moved since the read
        row, facts = head, row_facts(head)
    moved, behind = await _move_edges(row, facts, standing, edges)
    if moved:
        state = "refused" if standing is not None else "live"
        await _reconciled(row, caller, facts.status, standing, f"edges_{state}")
    written = await sync_projection(row, records, cause=cause, caller=caller)
    if behind:
        raise ReviewBehind(f"the edges of {row.memory_id} moved while they were written")
    return Converged(status, moved, written)


async def _write_status(row: MemoryRow, standing: ReviewRecord | None) -> MemoryRow | None:
    """Reject the decision at the content `row` holds for the standing reject, or reopen it
    when none stands (`expected_status` asks `rejected` only with one, `active` only
    without); its head read again."""
    if standing is None:
        return await _reopen(row)
    mid = str(row.memory_id)
    sha = served_content_sha256(row.value)
    await reject_by_identity(
        row.org,
        row.namespace,
        row.agent,
        row.user_id,
        row.memory_key,
        reject_reason_text(standing.review_id),
        skip=lambda h: (
            str(h.memory_id) != mid
            or served_content_sha256(h.value) != sha
            or h.status == "rejected"
        ),
    )
    return await _head(row.org, row.namespace, mid)


async def _reopen(row: MemoryRow) -> MemoryRow | None:
    """Set the rejected decision `row` back to active; its head read again."""
    await reopen_by_id(row.org, row.namespace, str(row.memory_id))
    return await _head(row.org, row.namespace, str(row.memory_id))


async def _move_edges(
    row: MemoryRow, facts: RowFacts, standing: ReviewRecord | None, edges: Sequence[LineageEdge]
) -> tuple[int, bool]:
    """The edges `edge_moves` names, rewritten over the versions read; an answer cut short
    (another write landed on an edge) reads them again and decides again once. The edges
    rewritten, and whether the second answer was cut short too."""
    target, moved = edge_moves(facts, standing, edges)
    if not moved:
        return 0, False
    written = await decision_sources.set_edge_state(moved, state=target)
    if written == len(moved):
        return written, False
    with own_write_reads():
        again = await decision_sources.edges_of_decisions(row.org, [_key_of(row)])
    target, moved = edge_moves(facts, standing, again.get(_key_of(row), []))
    if not moved:
        return written, False
    more = await decision_sources.set_edge_state(moved, state=target)
    return written + more, more != len(moved)


async def _reconciled(
    row: MemoryRow, caller: str, status: str, record: ReviewRecord | None, cause: str
) -> None:
    """The review leg's audit row of one status or edge write; none for a person's
    review, whose own audit row names it."""
    if caller != RECONCILE_ACTOR:
        return
    await audit.emit(
        "decision.review.reconcile",
        org=row.org,
        namespace=row.namespace,
        actor=RECONCILE_ACTOR,
        subject={
            "memory_id": str(row.memory_id),
            "status": status,
            "review_id": record.review_id if record is not None else "",
            "cause": cause,
        },
    )


async def _converge(
    head: MemoryRow,
    records: Sequence[ReviewRecord],
    edges: Sequence[LineageEdge],
    *,
    caller: str,
    cause: str,
) -> None:
    """`converge` at the end of every action and repeat; a write still behind is the
    review leg's to finish."""
    try:
        await converge(head, records, edges, caller=caller, cause=cause)
    except Exception as e:  # noqa: BLE001 — the record stands; the leg finishes the rest
        log.warning("decision.review: writes of %s behind: %s", head.memory_id, e)
        degradations.partial(_REVIEW, "followup_behind", e)


async def _answer(
    head: MemoryRow,
    records: Sequence[ReviewRecord],
    record: ReviewRecord,
    *,
    changed: bool,
    sha: str,
    action: str,
) -> DecisionReviewOutput:
    """The answer, from the head and records read again: the review may have written
    versions. `records` answer when the read finds the decision past the record limit."""
    try:
        fresh, read = await _reread(head.org, head.namespace, str(head.memory_id))
    except store.RecordsTooMany:
        fresh, read = None, list(records)
    now = fresh or head
    now_sha = served_content_sha256(now.value)
    facts = row_facts(now, current_sha256=now_sha)
    confirmation: Confirmation = derive_confirmation(
        adopted(read, facts), current_sha256=now_sha, head_actor=facts.head_actor
    )
    status = str(now.status or "active")
    withdraw = action == "withdraw"
    return DecisionReviewOutput(
        changed=changed,
        memory_id=str(now.memory_id),
        namespace=now.namespace,
        version=int(now.version or 0),
        content_sha256=now_sha,
        status=status,
        confirmation=confirmation,
        review_id=record.review_id,
        actor=record.actor,
        sha256_before=sha,
        participant=record.participant,
        reopened=withdraw and status == "active" and reopens(record, [*records, *read]),
        as_admin=withdraw and AS_ADMIN in record.fields,
    )


def review_audit_subject(inp: DecisionReviewInput, out: dict[str, Any]) -> dict[str, Any]:
    """What a review's audit row records: ids, hashes, the action and whether the caller
    took part, and whether a withdraw reopened the decision, as a namespace admin; never
    the reason, the note or a field's text, which `loom.audit_log` would keep past an
    erasure."""
    subject = {
        "memory_id": str(out["memory_id"]),
        "action": inp.action,
        "via": _REVIEW,
        "participant": bool(out["participant"]),
        "sha256_before": str(out["sha256_before"]),
        "sha256_after": str(out["content_sha256"]),
        "review_id": str(out["review_id"]),
        "changed": bool(out["changed"]),
    }
    for flag in ("reopened", "as_admin"):
        if out.get(flag):
            subject[flag] = True
    return subject


# ---------------------------------------------------------------------------------------
# The review leg of the decision_cascade worker


def _iso(at: datetime) -> str:
    return at.astimezone(UTC).isoformat()


def _when(raw: Any) -> datetime | None:
    at = parse_iso_dt(raw) if isinstance(raw, str) else None
    return None if at is None else at if at.tzinfo else at.replace(tzinfo=UTC)


def _pair(raw: Any) -> tuple[str, str] | None:
    if isinstance(raw, list) and len(raw) == 2 and all(isinstance(p, str) for p in raw):
        return (raw[0], raw[1])
    return None


def _usable(state: Mapping[str, Any]) -> dict[str, Any]:
    """The stored state, read as no cursor when it names fewer repairs than this build
    makes: a build that repaired less may have passed a row this one repairs."""
    out = dict(state)
    if not set(CONVERGES) <= set(out.get("converges") or ()):
        for key in ("reconciled_through", "after", "run_started_at"):
            out.pop(key, None)
    out["converges"] = list(CONVERGES)
    return out


def _once_a_day(what: str, memory_id: str) -> bool:
    return _logged.first((what, memory_id, utc_now().date()))


async def review_records_leg(org: str, refused: Collection[str], *, stop_at: float) -> LegCounts:
    """One org's review leg, stopping at `stop_at` (monotonic): converge the status, edges
    and attestation of every decision with a record written since the stored cursor;
    then, when due, of every decision with a reject record (a build without the
    extractor's guards may have revived one with no new record), and store an upgrade
    record for each attested decision that has none. Runs only on a fleet that reads
    review records, whatever decision_cascade_enabled says."""
    if not org_registry.takes_work(org, refused):
        return LegCounts()
    set_worker_identity(WORKER, org=org, namespace="")
    if not await review_fleet_ready():
        return LegCounts()
    state = _usable(await store.leg_state(org))
    reconciled = await _reconcile(org, state, stop_at)
    if _due(state, "rejects_completed_at") and time.monotonic() < stop_at:
        reconciled += await _reject_sweep(org, state, stop_at)
    backfilled = 0
    if _due(state, "backfill_completed_at") and time.monotonic() < stop_at:
        backfilled = await _backfill(org, state, stop_at)
    return LegCounts(reconciled, backfilled)


def _due(state: Mapping[str, Any], completed: str) -> bool:
    """A periodic run whose last completion `state[completed]` is BACKFILL_EVERY_S old, or
    that never completed."""
    done = _when(state.get(completed))
    return done is None or _now() - done >= timedelta(seconds=BACKFILL_EVERY_S)


def _pending(pairs: Iterable[Sequence[str]]) -> list[list[str]]:
    """The pairs still to repair, each once, in order, cut one past PENDING_MAX: an
    overflow holds `reconciled_through` back."""
    unique = dict.fromkeys((ns, mid) for ns, mid in pairs)
    return [list(p) for p in itertools.islice(unique, PENDING_MAX + 1)]


async def _reconcile(org: str, state: dict[str, Any], stop_at: float) -> int:
    """Pending rows first, then the decisions with a record since `reconciled_through`, a
    keyset page at a time from `after`; the state is stored after each page and on stop.
    A pass that examined no row, resumed no run and left the pending rows as they were
    stores nothing and keeps the older `reconciled_through`, which the `at` minmax index
    reads from cheaply."""
    stored_pending = state.get("pending") or []
    resumed = bool(state.get("after"))
    pending = [p for raw in stored_pending if (p := _pair(raw)) is not None]
    repaired, left = await _repair_pairs(org, pending[:PENDING_MAX])
    state["pending"] = _pending(left)
    since = _when(state.get("reconciled_through")) or datetime(1970, 1, 1, tzinfo=UTC)
    if not resumed:
        state["run_started_at"] = _iso(_now())
    after = _pair(state.get("after"))
    examined_any = False

    async def save() -> None:
        if examined_any or resumed or state["pending"] != stored_pending:
            await store.save_leg_state(org, state)

    while True:
        pass_context.check_stop()
        if time.monotonic() >= stop_at:
            await save()
            return repaired
        page = await store.reviewed_since(
            org, to_naive_utc(since), after=after, limit=BACKFILL_ROWS + 1
        )
        examined = page[:BACKFILL_ROWS]
        fixed, left = await _repair_pairs(org, examined)
        repaired += fixed
        state["pending"] = _pending([*state["pending"], *left])
        if examined:
            examined_any = True
            after = examined[-1]
            state["after"] = list(after)
        if len(page) <= BACKFILL_ROWS:
            break
        await store.save_leg_state(org, state)
    started = _when(state.pop("run_started_at", None)) or _now()
    state.pop("after", None)
    if len(state["pending"]) <= PENDING_MAX:
        state["reconciled_through"] = _iso(started - timedelta(seconds=RECONCILE_MARGIN_S))
    state["pending"] = state["pending"][:PENDING_MAX]
    await save()
    return repaired


async def _reject_sweep(org: str, state: dict[str, Any], stop_at: float) -> int:
    """Every decision with a reject record, a keyset page at a time from `rejects_after`,
    through the same check and repair as a reviewed one: a marked-wrong decision a build
    without the extractor's guards revived is rejected again with no new record. The
    state is stored after each page; the end clears the keyset and stores
    `rejects_completed_at`, which holds the next sweep back BACKFILL_EVERY_S."""
    after = _pair(state.get("rejects_after"))
    repaired = 0
    while True:
        pass_context.check_stop()
        if time.monotonic() >= stop_at:
            return repaired
        page = await store.decisions_with_rejects(org, after=after, limit=BACKFILL_ROWS + 1)
        examined = page[:BACKFILL_ROWS]
        fixed, left = await _repair_pairs(org, examined)
        repaired += fixed
        state["pending"] = _pending([*(state.get("pending") or []), *left])[:PENDING_MAX]
        if len(page) <= BACKFILL_ROWS:
            break
        after = examined[-1]
        state["rejects_after"] = list(after)
        await store.save_leg_state(org, state)
    state.pop("rejects_after", None)
    state["rejects_completed_at"] = _iso(_now())
    await store.save_leg_state(org, state)
    return repaired


def _disagrees(
    head: MemoryRow, records: Sequence[ReviewRecord], edges: Sequence[LineageEdge]
) -> bool:
    """The status, an edge or the attestation of `head` differs from what its records ask:
    what `converge` would write."""
    facts = row_facts(head)
    folded = adopted(records, facts)
    if _status_move(folded, facts):
        return True
    if edge_moves(facts, standing_reject(folded), edges)[1]:
        return True
    proj = projection(folded, current_sha256=facts.current_sha256, head_actor=facts.head_actor)
    return not attestation_agrees(facts, folded, proj)


async def _key_edges(org: str, heads: Iterable[MemoryRow]) -> dict[MemoryKey, list[LineageEdge]]:
    """The edges of the mined decisions among `heads`, by key."""
    keys = [_key_of(h) for h in heads if is_mined(h)]
    return await decision_sources.edges_of_decisions(org, keys) if keys else {}


async def _repair_pairs(
    org: str, pairs: Sequence[tuple[str, str]]
) -> tuple[int, list[tuple[str, str]]]:
    """Check each decision and repair one whose status, edges or attestation disagree with
    its records; the repairs made and the pairs still to repair. Read one namespace at a
    time."""
    by_ns: dict[str, list[str]] = defaultdict(list)
    for ns, mid in pairs:
        by_ns[ns].append(mid)
    repaired = 0
    left: list[tuple[str, str]] = []
    for ns, ids in by_ns.items():
        heads, read = await asyncio.gather(
            heads_by_ids(org, ns, ids, strong=True), store.records_of(org, [(ns, i) for i in ids])
        )
        edges = await _key_edges(org, heads.values())
        for mid in ids:
            head = heads.get(mid)
            if head is None:
                continue  # a gone head needs nothing
            if read.unread(mid):
                if _once_a_day("over_cap", mid):
                    log.warning("decision review leg: %s holds too many records to fold", mid)
                continue
            if not _disagrees(head, read.get(mid), edges.get(_key_of(head), [])):
                continue
            try:
                repaired += await _repair(org, ns, mid)
            except Exception as e:  # noqa: BLE001 — one row's repair must not stop the org's
                if _once_a_day("pending", mid):
                    log.warning("decision review leg: %s kept pending: %s", mid, type(e).__name__)
                left.append((ns, mid))
    return repaired, left


async def _repair(org: str, namespace: str, memory_id: str) -> int:
    """One decision's status, edges and projection converged under its review lease, never
    waited for: 1 when anything was written, 0 when the row read under the lease needed
    nothing (gone, or a review since wrote it). An edge write cut short twice raises, and
    the row stays pending."""
    async with review_lease(org, memory_id, wait_s=0):
        head, records = await _reread(org, namespace, memory_id)
        if head is None:
            return 0
        with own_write_reads():
            edges = await _key_edges(org, [head])
        done = await converge(
            head, records, edges.get(_key_of(head), []), caller=RECONCILE_ACTOR, cause="reconcile"
        )
    if done.projection is not None:
        await audit.emit(
            "decision.review.reconcile",
            org=org,
            namespace=namespace,
            actor=RECONCILE_ACTOR,
            subject={
                "memory_id": memory_id,
                "review_id": records[-1].review_id if records else "",
                "cause": "projection",
            },
        )
    return int(bool(done.status or done.edges or done.projection is not None))


async def _backfill(org: str, state: dict[str, Any], stop_at: float) -> int:
    """An upgrade record for each attested decision of the org that has none; the records
    stored. A run that finds no candidate stores its completion time."""
    stored = found = 0
    for ns in await store.namespaces_with_attested_decisions(org):
        pass_context.check_stop()
        if time.monotonic() >= stop_at:
            return stored
        candidates = await store.attested_without_records(org, ns, limit=BACKFILL_ROWS)
        found += len(candidates)
        for c in candidates:
            stored += await _backfill_one(org, ns, str(c["mid"]))
    if not found:
        state["backfill_completed_at"] = _iso(_now())
        await store.save_leg_state(org, state)
    return stored


async def _backfill_one(org: str, namespace: str, memory_id: str) -> int:
    """The upgrade record of one decision that still has none and still attests: 1 when
    stored. Its id is the attestation's, so running it twice stores one record."""
    try:
        async with review_lease(org, memory_id, wait_s=0):
            head, records = await _reread(org, namespace, memory_id)
            if head is None or records:
                return 0
            folded = adopted([], row_facts(head))
            if not folded:
                return 0
            stored = await persist_adopted(org, namespace, head, folded[0], on_unread="skip")
            return int(stored is not None)
    except OverloadedError:
        return 0  # another review holds the decision: the next run tries again


__all__ = [
    "CONVERGES",
    "RECONCILE_ACTOR",
    "Converged",
    "LegCounts",
    "ProjectionBehind",
    "ReviewBehind",
    "VerifyPlan",
    "converge",
    "corrected_fields",
    "handle_decision_review",
    "on_stewardship",
    "on_verify",
    "persist_adopted",
    "review_fleet_ready",
    "review_audit_subject",
    "review_lease",
    "review_records_leg",
    "sync_projection",
    "via",
]
