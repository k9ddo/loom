"""code.paths_ingest / code.paths_status: how another Loom instance (the indexer
instance) ships the index of an entry this deployment does not index itself.

A shipment is uploaded in parts under one batch id. Part 0 carries the header and starts
the batch; every later part carries a slice of the body alone. A stored header and a
stored part never change: the same content again is accepted, other content is refused,
so a batch, once uploaded, stands still.

A namespace's batches are started one at a time, under a lease, each created a second
or more after the one before, so they are taken in that order. A part is stored under
a lease of its own, so two uploads of one part end as one stored part.

What an org stages is gated where a batch starts: a namespace holds at most
`WAITING_BATCHES_MAX` batches that wait to be applied, and a new batch is refused while the
parts of the org's waiting batches hold `code_paths_org_waiting_max_bytes`
(`_require_org_room`). A batch waits while every part of it is stored or its sender still
uploads it (`_waiting_window`). One its sender left stops waiting once `UPLOAD_IDLE` has
passed, and the next batch started in its namespace ends it and deletes its parts
(`_drop_left_batches`). A started batch is never refused a part for room, so it can be
finished while its sender keeps uploading it.

Under the Postgres authority a batch is a `code_paths` job (`pg_paths_jobs`): a start
holds the namespace's advisory lock in the transaction that asks both bounds, ends the
namespace's left jobs and creates the job, and a part is stored under the job's upload
lease and recorded under its row lock (`_ingest_job`). No start or part lease is taken
there.

The org and the namespace of every row written here are the ones the transport
authorized the caller as a writer on. Nothing reads either from the header or a payload.
"""

from __future__ import annotations

import hashlib
import logging
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any
from urllib.parse import quote

from server.code.api.models_paths import (
    CodePathsIngestInput,
    CodePathsIngestOutput,
    CodePathsStatusInput,
    CodePathsStatusOutput,
)
from server.code.app.common import require_code_intel, resolve_code_identity
from server.code.app.index import erasing, tier_health
from server.code.app.ingest import JOB_STATUS, lease_ended, shown_batch_error
from server.code.app.spans import set_code_span_attributes
from server.code.domain.extract.extractor_stamp import LANGUAGE_FAMILIES, STAGES
from server.code.domain.index import path_snapshot
from server.code.domain.index.blame_range import sha_text
from server.code.domain.index.compiler_tiers import state_value
from server.code.domain.index.path_snapshot import PathsHeader
from server.code.domain.index.repos import RepoConfig, externally_indexed, repo_for_namespace
from server.code.store.index import CodeRepo, pg_paths_jobs, scip_objects, upload_jobs
from server.code.store.index.paths_staging import PathsBatch
from server.core import errors, leases, pg, pg_lease, rmt_carry
from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import NotFoundError, OverloadedError, ValidationError
from server.core.listed_names import quoted_scope
from server.settings import settings

logger = logging.getLogger(__name__)

# How many missing part numbers `code.paths_status` lists.
MISSING_PARTS_SHOWN = 1000
# The lease a batch is started under. A dead holder's lease expires, and so does one kept
# after a request whose insert was not answered (`_leased`): starts of the namespace wait
# that long.
_START_LEASE_TTL_S = 30  # not a setting: the lease protocol between replicas
# The lease a part is stored under. A statement under a lease is bounded by a share of the
# lease's time, and a part is megabytes. A namespace's purge waits this long for a part
# upload that began before its erasure (`erasing._holder`).
PART_LEASE_TTL_S = 60  # not a setting: the lease protocol between replicas
# How many days after it was started a batch takes parts. Less than the seven days a stored
# part lasts, so no batch is completed over parts that have expired. And far inside the
# thirty days of its row: a part that passed its checks lands while that row is there, where
# a namespace's purge finds it (`erasing._holder`).
PARTS_WINDOW_DAYS = 6  # not a setting: it follows from the staging tables' two TTLs
# How many waiting batches a namespace holds before a start is refused. A sender keeps one
# batch in flight and waits until it is applied; the second is room for a batch it
# abandoned, which stops counting once `UPLOAD_IDLE` has passed.
WAITING_BATCHES_MAX = 2  # not a setting: what one sender needs, and no more
# How long a batch that lacks a part waits for its sender. A sender uploads a batch's parts
# one after another, each in seconds, and no part of a started batch is refused for room: a
# batch that took no part for this long was left (its sender lost the parts it cut). Its
# sender can still finish it until the namespace starts another batch, and it waits again
# from its next part.
UPLOAD_IDLE = timedelta(hours=1)  # not a setting: far longer than a part's upload
# How long a refused start waits before its retry: a waiting batch leaves the count once it
# is applied, about an apply pass, or `UPLOAD_IDLE` after its last part when its sender left
# it, and the setting is read at each call.
_WAITING_RETRY_S = 60  # not a setting: about an apply pass


def start_lease_name(org: str, ns: str) -> str:
    return f"code_paths_start:{quote(org, safe='')}/{quote(ns, safe='')}"


def part_lease_name(org: str, ns: str, batch_id: str, seq: int) -> str:
    """The lease of one part of one batch. The batch id is written one way, so both
    spellings of a UUID that an upload may send name the same part."""
    where = f"{quote(org, safe='')}/{quote(ns, safe='')}"
    return f"code_paths_part:{where}/{uuid.UUID(batch_id)}/{seq}"


@asynccontextmanager
async def _leased(name: str, ttl_s: float, *, busy: str, unavailable: str) -> AsyncIterator[None]:
    """Run the block under the lease `name`. A lease another upload holds answers
    `busy`, and one the lease store cannot give answers `unavailable`, each with a
    one-second retry: the block writes nothing without its lease.

    A lease has no fencing: an insert the block sent still lands after the request is
    cancelled or loses the reply. Released then, the lease would let the next upload
    read before that insert and write beside it. `settle_writes` keeps the lease until
    it expires in that case, by when the insert has landed or can no longer land. It
    also bounds every insert of the block by the lease's end: a request held up past
    its lease inserts nothing, which is what lets a namespace's purge wait for a lease
    and no longer (`erasing._holder`)."""
    try:
        async with leases.holding(name, ttl_s=ttl_s, settle_writes=True) as held:
            if not held:
                raise OverloadedError(busy, retry_after_s=1)
            yield
    except leases.LeaseUnavailable as e:
        logger.warning("code.paths_ingest lease %s: %s", name, e.__cause__ or e)
        raise OverloadedError(unavailable, retry_after_s=1) from e


def _entry(org: str, ns: str) -> RepoConfig:
    """The namespace's entry, which must be one another Loom instance indexes."""
    cfg = repo_for_namespace(org, ns)
    if cfg is None:
        raise NotFoundError(
            f"{quoted_scope(org, ns)} has no repository entry; code.repos lists the indexed "
            "namespaces"
        )
    if not externally_indexed(cfg):
        raise ValidationError(
            f"{quoted_scope(org, ns)} is indexed by this deployment; it takes no shipped index",
            code="INDEXED_HERE",
        )
    return cfg


async def _require_taking_shipments(org: str, ns: str) -> None:
    """The deployment takes shipments and the namespace is not being erased. An erasure
    ledger that cannot be read refuses."""
    if not settings.code_paths_apply_enabled:
        raise ValidationError(
            "this deployment applies no shipped index (LOOM_CODE_PATHS_APPLY_ENABLED); "
            "ask the operator",
            code="SHIPMENTS_OFF",
        )
    if await erasing.being_erased(org, ns):
        raise errors.ErasureRunningError(
            f"{quoted_scope(org, ns)} is being erased; ship to it after that"
        )


async def _require_not_erased_since(org: str, ns: str, began: int) -> None:
    """Refuse when an erasure that may reach the namespace has not finished, or has
    finished since `began`, the second this upload began. It is asked under the lease a
    row is stored under, right before the insert: an upload held up between its first
    check and its lease then writes nothing once an erasure was recorded in between,
    whether that erasure still runs or is complete."""
    if await erasing.being_erased(org, ns, began):
        raise errors.ErasureRunningError(
            f"{quoted_scope(org, ns)} is being erased, or was erased since this upload began; "
            "ship to it after that"
        )


async def _record_refusal(repo: CodeRepo, cfg: RepoConfig, message: str, began: int) -> None:
    """Record a refused header on the entry's ingest tier: the one refusal that writes a
    row, so that this deployment's operator reads why the index stopped moving. The row
    is a state row of the namespace, so it is written as a batch row is: under the
    namespace's start lease, which bounds the insert and which the namespace's purge
    waits for, and after the erasure ledger is asked since the second the upload began.
    An erasure found there is the upload's answer, and nothing is written.

    The refusal itself does not wait for the lease. When another upload holds it, or the
    lease store does not answer, the record is skipped: the next upload of the shipment
    writes it. Under the Postgres authority too: there no start takes the lease, but this
    row belongs to no job whose lease an erasure's fence would wait out."""
    name = start_lease_name(cfg.org, cfg.namespace)
    try:
        async with leases.holding(name, ttl_s=_START_LEASE_TTL_S, settle_writes=True) as held:
            if held:
                await _require_not_erased_since(cfg.org, cfg.namespace, began)
                failure = tier_health.ToolOutputError(message, kind="shipment")
                await tier_health.record(repo, cfg.org, cfg.namespace, "ingest", failure)
    except leases.LeaseUnavailable as e:
        logger.warning("code.paths_ingest lease %s: %s; no record", name, e.__cause__ or e)


async def _fitting_header(
    repo: CodeRepo, cfg: RepoConfig, input: CodePathsIngestInput, began: int
) -> PathsHeader | None:
    """Part 0's header, which must fit the entry; None for a later part, which carries
    none. A header that does not fit is refused whole and recorded on the entry's ingest
    tier (`_record_refusal`)."""
    if input.seq != 0:
        if input.header is not None:
            raise ValidationError("only part 0 of a batch carries its header")
        return None
    if input.header is None:
        raise ValidationError("part 0 of a batch carries its header")
    if why := path_snapshot.mismatch(input.header, cfg):
        message = path_snapshot.refusal(why)
        await _record_refusal(repo, cfg, message, began)
        raise ValidationError(message, code="INDEXER_MISMATCH")
    return input.header


async def _created_at(repo: CodeRepo, org: str, ns: str) -> datetime:
    """When a batch that starts now is created: after every batch the namespace holds,
    whatever this replica's clock, so that a namespace's batches are taken in the order
    they were started. The caller holds the namespace's start lease, and the read is
    sequentially consistent: a batch another replica started a moment ago counts."""
    now = naive_utc_now().replace(microsecond=0)
    with sequential_reads():
        newest = await repo.newest_paths_batch_at(org, ns)
    return now if newest is None else max(now, newest + timedelta(seconds=1))


def _waiting_window() -> dict[str, datetime]:
    """What makes a batch wait, as of now, for both bounds (`paths_staging._WAITING`):
    started inside the parts window, and either complete or given a part (or started) within
    `UPLOAD_IDLE`."""
    now = naive_utc_now()
    return {
        "started_after": now - timedelta(days=PARTS_WINDOW_DAYS),
        "touched_after": now - UPLOAD_IDLE,
    }


async def _require_room_to_start(repo: CodeRepo, org: str, ns: str) -> None:
    """Refuse a new batch while the namespace holds `WAITING_BATCHES_MAX` batches that
    wait to be applied (`_check_namespace_room`). Asked under the start lease, so two
    starts cannot both pass it."""
    with sequential_reads():
        waiting = await repo.waiting_paths_batches(
            org, ns, WAITING_BATCHES_MAX, **_waiting_window()
        )
    _check_namespace_room(org, ns, waiting)


def _check_namespace_room(org: str, ns: str, waiting: list[str]) -> None:
    """Refuse when `waiting`, the namespace's batches that wait to be applied, already
    number `WAITING_BATCHES_MAX`. Under either authority."""
    if len(waiting) >= WAITING_BATCHES_MAX:
        raise OverloadedError(
            f"{quoted_scope(org, ns)} holds {len(waiting)} shipments not applied yet "
            f"({', '.join(waiting)}); finish one of them, or start this one once one is "
            "applied, or an hour after the last part of one you cannot finish",
            retry_after_s=_WAITING_RETRY_S,
        )


async def _require_org_room(repo: CodeRepo, org: str, size: int) -> None:
    """Refuse a new batch whose part 0 would take the parts of the org's waiting batches
    past `code_paths_org_waiting_max_bytes` (`_check_org_room`). A gate on starts, not a
    bound on what is stored: asked once, when part 0 starts the batch, its later parts are
    never refused for room, so it can be finished, and its bytes leave the count once it is
    applied or left. Starts in other namespaces at the same moment, under other leases, each
    pass on what is stored."""
    with sequential_reads():
        waiting = await repo.waiting_paths_bytes(org, **_waiting_window())
    _check_org_room(waiting, size)


def _check_org_room(waiting: int, size: int) -> None:
    """Refuse a part 0 of `size` bytes when `waiting + size` would exceed
    `code_paths_org_waiting_max_bytes`, `waiting` being what the parts of the org's waiting
    batches hold. Under either authority."""
    cap = settings.code_paths_org_waiting_max_bytes
    if waiting + size > cap:
        raise OverloadedError(
            f"this org's shipments that wait to be applied hold {waiting} bytes, and this "
            f"one's part 0 would take them past {cap} (LOOM_CODE_PATHS_ORG_WAITING_MAX_BYTES); "
            "start it once a shipment is applied, or an hour after the last part of one its "
            "sender left",
            retry_after_s=_WAITING_RETRY_S,
        )


async def _drop_left_batches(repo: CodeRepo, org: str, ns: str, batch_id: str) -> None:
    """End the namespace's batches their senders left, as `batch_id` starts there: each is
    marked failed and its parts are deleted. A sender that lost the parts it cut cannot
    finish its batch, so starting over is how it frees their room, and no other namespace
    holds them. A left batch lacks a part, so the apply never takes it. Asked under the
    start lease, so a part another replica stored a moment ago keeps its batch waiting."""
    with sequential_reads():
        left = await repo.left_paths_batches(org, ns, **_waiting_window())
    await repo.drop_paths_batches(org, ns, left, _left_error(batch_id))


def _left_error(batch_id: str) -> str:
    """The error a left batch is failed with when `batch_id` starts in its namespace."""
    # In `caller_text`'s shape, which code.paths_status shows: its text, not its code, says
    # that a newer batch ended it.
    return errors.caller_text(
        ValidationError(
            f"the batch was left short of a part, and batch {batch_id} started after it; its "
            "parts are deleted"
        )
    )


async def _start(
    repo: CodeRepo, org: str, ns: str, batch_id: str, header: PathsHeader, size: int, began: int
) -> PathsBatch | None:
    """Start the batch under the namespace's start lease: None once this call wrote its
    row, else the row another upload of its part 0 wrote meanwhile. A namespace's
    batches are ordered by creation time, to the second: two starts that read the
    newest time together would share one, and a delta could then be taken before the
    batch it follows. Nothing starts without the lease (`_leased`), in a namespace that
    holds its most waiting batches (`_require_room_to_start`), in an org whose waiting
    batches hold too many bytes (`_require_org_room`), or in a namespace erased since the
    upload began (`_require_not_erased_since`). A start ends the namespace's left batches
    (`_drop_left_batches`). `size` is the bytes of part 0."""
    async with _leased(
        start_lease_name(org, ns),
        _START_LEASE_TTL_S,
        busy="another shipment of this namespace is being started; retry",
        unavailable="the lease a shipment of this namespace starts under is not available; retry",
    ):
        with sequential_reads():
            batch = await repo.get_paths_batch(org, ns, batch_id)
        if batch is None:
            await _require_room_to_start(repo, org, ns)
            await _require_org_room(repo, org, size)
            await _require_not_erased_since(org, ns, began)
            await _drop_left_batches(repo, org, ns, batch_id)
            await repo.insert_paths_batch(
                org,
                ns,
                batch_id,
                header=header.canonical(),
                commit_sha=header.commit_sha,
                base_sha=header.base_sha,
                complete=header.complete,
                total_parts=header.total_parts,
                created_at=await _created_at(repo, org, ns),
            )
        return batch


async def _batch_of(
    repo: CodeRepo,
    org: str,
    ns: str,
    input: CodePathsIngestInput,
    header: PathsHeader | None,
    began: int,
) -> tuple[int, str]:
    """(part count, status) of the batch this part belongs to. Part 0 starts it, or
    finds it started with the same header; any other part needs it started and a number
    inside it. `began` is the second the upload began."""
    batch_id = input.batch_id
    with sequential_reads():
        batch = await repo.get_paths_batch(org, ns, batch_id)
    if batch is None and header is not None:
        size = len(input.payload.encode("utf-8"))
        batch = await _start(repo, org, ns, batch_id, header, size, began)
        if batch is None:
            return header.total_parts, "pending"
    if batch is None:
        raise ValidationError(
            f"upload part 0 of batch {batch_id}, which carries its header, before part {input.seq}",
            code="BATCH_NOT_STARTED",
        )
    if header is not None and str(batch["header"]) != header.canonical():
        raise ValidationError(
            f"batch {batch_id} was started with another header; start a new batch",
            code="BATCH_CONFLICT",
        )
    total = int(batch["total_parts"])
    if input.seq >= total:
        raise ValidationError(f"seq {input.seq} outside [0, {total})")
    return total, str(batch["status"])


async def _stored(
    repo: CodeRepo, org: str, ns: str, input: CodePathsIngestInput, payload_hash: str
) -> bool:
    """Whether the part is stored with this content. Other content under its number is
    refused: a stored part never changes."""
    batch_id, seq = input.batch_id, input.seq
    with sequential_reads():
        stored = await repo.paths_part_hash(org, ns, batch_id, seq)
    if stored and stored != payload_hash:
        raise ValidationError(
            f"part {seq} of batch {batch_id} was uploaded with other content; start a new batch",
            code="BATCH_CONFLICT",
        )
    return bool(stored)


async def _require_taking_parts(repo: CodeRepo, org: str, ns: str, batch_id: str, seq: int) -> None:
    """Refuse a part that its batch no longer takes, on the batch row as it is under the
    part's lease, right before the insert.

    A batch whose apply has begun takes none: its row has a cursor, written before any
    part of it is read. A batch is taken once every part of it is stored, so a part that
    is missing after that has expired: a stored part lasts seven days, the batch row and
    its cursor thirty. No hash is left to hold an upload of that number to, and the
    bytes that are gone may already have been read.

    Nor does a batch settled since the part's first check, a batch started more than
    `PARTS_WINDOW_DAYS` days ago, or one whose row is gone. So a part is stored only
    beside a batch row that has weeks left: the row is there when the part lands, and a
    namespace that holds no batch row has no part on its way."""
    with sequential_reads():
        batch = await repo.get_paths_batch(org, ns, batch_id)
    if batch is None:
        raise ValidationError(
            f"batch {batch_id} is no longer stored; start a new batch", code="BATCH_CONFLICT"
        )
    if (status := str(batch["status"])) != "pending":  # the answer of the first check
        raise ValidationError(f"batch {batch_id} is already {status}", code="BATCH_CONFLICT")
    if batch["cursor"]:
        raise ValidationError(
            f"batch {batch_id} is being applied and part {seq} of it is no longer stored; "
            "start a new batch",
            code="BATCH_CONFLICT",
        )
    if naive_utc_now() - batch["created_at"] > timedelta(days=PARTS_WINDOW_DAYS):
        raise ValidationError(
            f"batch {batch_id} was started more than {PARTS_WINDOW_DAYS} days ago and takes "
            "no further part; start a new batch",
            code="BATCH_CONFLICT",
        )


async def _store_part(
    repo: CodeRepo, org: str, ns: str, input: CodePathsIngestInput, status: str, began: int
) -> None:
    """Store the part unless it is stored: the same content again writes nothing, other
    content is refused, and a settled batch takes no part it lacks. A missing part is
    stored under its own lease, where its hash is read once more: two uploads of one
    part that both found it missing would both insert it, and a reader of the newer of
    two rows could then read another part than the one it counted. Under that lease,
    too, no part is stored in a namespace erased since the upload began
    (`_require_not_erased_since`), or for a batch that is being applied or is past the
    days in which it takes parts (`_require_taking_parts`)."""
    batch_id, seq = input.batch_id, input.seq
    payload_hash = hashlib.sha256(input.payload.encode("utf-8")).hexdigest()
    if await _stored(repo, org, ns, input, payload_hash):
        return
    if status != "pending":
        raise ValidationError(f"batch {batch_id} is already {status}", code="BATCH_CONFLICT")
    async with _leased(
        part_lease_name(org, ns, batch_id, seq),
        PART_LEASE_TTL_S,
        busy="another upload of this part is being stored; retry",
        unavailable="the lease this part is stored under is not available; retry",
    ):
        if not await _stored(repo, org, ns, input, payload_hash):
            await _require_not_erased_since(org, ns, began)  # an erasure is the answer first
            await _require_taking_parts(repo, org, ns, batch_id, seq)
            await repo.insert_paths_part(org, ns, batch_id, seq, input.payload, payload_hash)


async def handle_code_paths_ingest(input: CodePathsIngestInput) -> CodePathsIngestOutput:
    """Accept one part of an index that another Loom instance built and ships for an entry."""
    require_code_intel()
    began = int(time.time())  # before the first erasure check: the leases' checks ask since it
    org, ns = resolve_code_identity(input.org, input.namespace)
    cfg = _entry(org, ns)
    await _require_taking_shipments(org, ns)
    if why := path_snapshot.part_problem(input.payload):
        raise ValidationError(why)
    repo = CodeRepo()
    header = await _fitting_header(repo, cfg, input, began)
    if pg.enabled():
        return await _ingest_job(repo, org, ns, input, header, began)
    total, status = await _batch_of(repo, org, ns, input, header, began)
    await _store_part(repo, org, ns, input, status, began)
    with sequential_reads():
        received = len(await repo.paths_parts_received(org, ns, input.batch_id))
    return CodePathsIngestOutput(
        batch_id=input.batch_id,
        parts_received=received,
        total_parts=total,
        complete=received >= total,
    )


def _batch_gone(batch_id: str) -> NotFoundError:
    return NotFoundError(f"paths batch {batch_id} takes no parts: an erasure has cancelled it")


def _part_check(
    batch_id: str, seq: int, payload_hash: str, header: PathsHeader | None
) -> pg_paths_jobs.Check:
    """The refusals a part meets under the Postgres authority, asked under the job's row
    lock when the upload leases the job and again when it records the part; the check
    answers whether the part is recorded with this content already. They are the ones
    `_batch_of`, `_stored` and `_require_taking_parts` make under the ClickHouse
    authority: a part 0 of another header, a number outside the batch, other content
    under a recorded number, and a batch that is settled, taken by the apply or started
    more than `PARTS_WINDOW_DAYS` days ago."""

    def check(found: pg_paths_jobs.Found) -> bool:
        if header is not None and found.header != header.canonical():
            raise ValidationError(
                f"batch {batch_id} was started with another header; start a new batch",
                code="BATCH_CONFLICT",
            )
        if seq >= found.total_parts:
            raise ValidationError(f"seq {seq} outside [0, {found.total_parts})")
        if found.recorded == payload_hash:
            return True
        if found.recorded:
            raise ValidationError(
                f"part {seq} of batch {batch_id} was uploaded with other content; "
                "start a new batch",
                code="BATCH_CONFLICT",
            )
        if (status := JOB_STATUS[found.state]) != "pending":
            raise ValidationError(f"batch {batch_id} is already {status}", code="BATCH_CONFLICT")
        if found.taken or found.state != "ready":
            raise ValidationError(
                f"batch {batch_id} is being applied and takes no part; start a new batch",
                code="BATCH_CONFLICT",
            )
        if found.age_s > PARTS_WINDOW_DAYS * 86400:
            raise ValidationError(
                f"batch {batch_id} was started more than {PARTS_WINDOW_DAYS} days ago and "
                "takes no further part; start a new batch",
                code="BATCH_CONFLICT",
            )
        return False

    return check


async def _begin_job_part(
    repo: CodeRepo,
    org: str,
    ns: str,
    input: CodePathsIngestInput,
    header: PathsHeader | None,
    check: pg_paths_jobs.Check,
    size: int,
) -> pg_paths_jobs.Begun:
    """Step one of `_ingest_job`: the job leased for the part and held to `check`,
    started by part 0 of `size` bytes when missing, where the bounds on what waits to be
    applied are asked. A start ends the namespace's left jobs, and their parts are then
    deleted where each was placed, the ClickHouse delete not waited on."""

    def room(waiting: list[str], org_waiting: int) -> None:
        _check_namespace_room(org, ns, waiting)
        _check_org_room(org_waiting, size)

    parts_at = None
    if header is not None and settings.document_object_store == "s3":
        # refused here when the key of its last possible part does not fit
        parts_at = scip_objects.new_placement(org, ns, path_snapshot.MAX_PARTS)
    limits = pg_paths_jobs.Limits(
        waiting=WAITING_BATCHES_MAX,
        window_s=PARTS_WINDOW_DAYS * 86400.0,
        idle_s=UPLOAD_IDLE.total_seconds(),
    )
    begun = await pg_paths_jobs.begin_part(
        org,
        ns,
        input.batch_id,
        input.seq,
        header,
        check,
        room=room,
        limits=limits,
        left_error=_left_error(input.batch_id),
        parts_at=parts_at,
    )
    if begun is None:
        raise ValidationError(
            f"upload part 0 of batch {input.batch_id}, which carries its header, before part "
            f"{input.seq}",
            code="BATCH_NOT_STARTED",
        )
    if begun.state == "cancelled":
        raise _batch_gone(input.batch_id)
    in_clickhouse = [j.batch_id for j in begun.left if j.parts_in == "clickhouse"]
    if in_clickhouse:
        await repo.delete_paths_parts(org, ns, in_clickhouse)
    await scip_objects.delete_job_parts(j.parts_at for j in begun.left if j.parts_in == "bucket")
    return begun


async def _ingest_job(
    repo: CodeRepo,
    org: str,
    ns: str,
    input: CodePathsIngestInput,
    header: PathsHeader | None,
    began: int,
) -> CodePathsIngestOutput:
    """Under the Postgres authority the batch is a `code_paths` job (`pg_paths_jobs`): the
    job is leased for the part (started by part 0), the part is stored under that lease
    where the job was placed, and the job records it."""
    batch_id, seq = input.batch_id, input.seq
    data = input.payload.encode("utf-8")
    payload_hash = hashlib.sha256(data).hexdigest()
    check = _part_check(batch_id, seq, payload_hash, header)
    started = time.monotonic()
    begun = await _begin_job_part(repo, org, ns, input, header, check, len(data))
    if begun.stored:
        received, total = begun.received, begun.total_parts
        return CodePathsIngestOutput(
            batch_id=batch_id,
            parts_received=received,
            total_parts=total,
            complete=received >= total,
        )
    # An erasure's fence waits out this lease, so a part stored within it lands first.
    ends_at = pg_lease.lease_deadline(upload_jobs.UPLOAD_LEASE_S, started)
    put_id = None
    with rmt_carry.under_lease(ends_at):
        try:
            await _require_not_erased_since(org, ns, began)  # an erasure is the answer first
            if time.monotonic() >= ends_at:
                raise lease_ended()
        except Exception:
            await pg_paths_jobs.drop_unrecorded(org, begun)
            raise
        if begun.parts_in == "bucket":
            put_id = await scip_objects.put(
                begun.parts_at, seq, input.payload, payload_hash, ends_at=ends_at
            )
            if put_id is None:
                raise lease_ended()
        else:
            await repo.insert_paths_part(org, ns, batch_id, seq, input.payload, payload_hash)
    # Held to the check again: a concurrent upload may have recorded the part meanwhile.
    recorded = await pg_paths_jobs.record_part(
        org, ns, batch_id, seq, payload_hash, len(data), check, put_id=put_id
    )
    if recorded is None:
        raise _batch_gone(batch_id)
    received, total = recorded
    return CodePathsIngestOutput(
        batch_id=batch_id, parts_received=received, total_parts=total, complete=received >= total
    )


def _header_paths(header: str) -> int:
    """How many path records a stored header says its batch holds."""
    try:
        return PathsHeader.model_validate_json(header).paths
    except ValueError:
        return 0


async def _shown_batch(repo: CodeRepo, org: str, ns: str, batch_id: str) -> dict[str, Any] | None:
    """What `code.paths_status` shows of the batch, or with `batch_id` '' of the batch the
    namespace started last: its row and its stored parts. None for none."""
    if batch_id:
        batch = await repo.get_paths_batch(org, ns, batch_id)
    else:
        batch = await repo.newest_paths_batch(org, ns)
    if batch is None:
        return None
    found_id = str(batch["batch_id"])
    received = set(await repo.paths_parts_received(org, ns, found_id))
    total = int(batch["total_parts"])
    missing = [seq for seq in range(total) if seq not in received]
    return {
        "batch_id": batch_id or found_id,
        "status": str(batch["status"]),
        "parts_received": len(received),
        "total_parts": total,
        "missing_parts": missing[:MISSING_PARTS_SHOWN],
        "paths": _header_paths(str(batch["header"])),
        "paths_applied": int(batch["paths_applied"]),
        # A stored error may hold driver text (a statement, an address): the kind.
        "error": shown_batch_error(str(batch["error"] or "")),
        "commit_sha": sha_text(batch["commit_sha"]),
        "applied_at": str(batch["applied_at"] or ""),
    }


async def _shown_job(org: str, ns: str, batch_id: str) -> dict[str, Any] | None:
    """`_shown_batch` under the Postgres authority: the batch's job, its header row and
    the part numbers it has not recorded."""
    found = await pg_paths_jobs.status(org, ns, batch_id, missing_shown=MISSING_PARTS_SHOWN)
    if found is None:
        return None
    status = JOB_STATUS[found.state]
    applied_at = ""
    if status == "applied" and found.finished_at is not None:
        applied_at = str(to_naive_utc(found.finished_at).replace(microsecond=0))
    return {
        "batch_id": batch_id or found.batch_id,
        "status": status,
        "parts_received": int(found.payload["received"]),
        "total_parts": int(found.payload["total_parts"]),
        "missing_parts": found.missing,
        "paths": _header_paths(found.header),
        "paths_applied": int(found.payload.get("paths_applied") or 0),
        "error": shown_batch_error(found.error if status == "failed" else ""),
        "commit_sha": sha_text(found.payload["commit_sha"]),
        "applied_at": applied_at,
    }


async def handle_code_paths_status(input: CodePathsStatusInput) -> CodePathsStatusOutput:
    """Report a shipped index: a batch's parts and how far it is applied, and, asked
    with no batch id, the entry it ships to and its newest batch."""
    require_code_intel()
    org, ns = resolve_code_identity(input.org, input.namespace)
    repo = CodeRepo()
    cfg = repo_for_namespace(org, ns) if input.batch_id else _entry(org, ns)
    if pg.enabled():
        shown = await _shown_job(org, ns, input.batch_id)
    else:
        shown = await _shown_batch(repo, org, ns, input.batch_id)
    if shown is None and input.batch_id:
        raise NotFoundError(f"paths batch not found: {input.batch_id}")
    state = await repo.all_state(org, ns)
    out = CodePathsStatusOutput(
        format_version=path_snapshot.FORMAT_VERSION,
        shape=path_snapshot.shape_of(cfg) if cfg is not None and externally_indexed(cfg) else {},
        git_head=state_value(state, "git_head"),
        extractor_stamp=state_value(state, "extractor_stamp"),
        stage_stamps={s: state_value(state, f"extractor_stamp_{s}") for s in STAGES},
        language_stamps={
            f: state_value(state, f"extractor_stamp_lang_{f}") for f in LANGUAGE_FAMILIES
        },
    )
    if shown is None:
        set_code_span_attributes(route="none", results=0)
        return out
    set_code_span_attributes(route=shown["status"], results=shown["parts_received"])
    return out.model_copy(update=shown)
