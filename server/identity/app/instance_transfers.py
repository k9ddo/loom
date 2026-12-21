"""Handlers of the `instance.*` operations. They queue exports, imports and absorbs, which the
`instance_transfers` worker runs (`server.cli.instance_jobs`), and move a stored bundle's
parts in and out. Only a token that wields `platform_admin` reaches them, with auth on: a
bundle holds whole orgs. Under the Postgres authority a transfer is a job
(`server.identity.store.pg_transfers`) and no handler reads the ledger: the boot carries
into jobs what a ClickHouse-only build left there (`server.identity.app.transfers_boot`)."""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
from typing import Any

from server.auth import authz, machines, tenancy
from server.core import ch, hosts, leases, pg
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import (
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.hashing import valid_unicode
from server.core.lite_command import lite_flags
from server.core.secrets_at_rest import seal
from server.identity.api.models_instance import (
    BUNDLE_PART_BYTES,
    BundleGetPartInput,
    BundlePart,
    BundlePutPartInput,
    InstanceAbsorbInput,
    InstanceExportInput,
    InstanceImportInput,
    Transfer,
    TransferDeleteInput,
    TransferGetInput,
    TransferListInput,
    TransferListOutput,
)
from server.identity.domain import absorb_source, deployment_versions
from server.identity.domain.deployment_shapes import CLICKHOUSE, POSTGRES
from server.identity.domain.instance_map import load_map, named_orgs, org_refusal, quoted
from server.identity.store import instance_transfers as store
from server.identity.store import pg_transfers
from server.memory.app.provenance import writer_actor
from server.settings import settings

# The kinds of transfer that store a bundle.
BUNDLES = ("export", "upload")
# The migration that adds the transfer tables; an older replica's erasure saga has no step
# for them, so no bundle is stored while one serves in any deployment kind.
TRANSFERS_MIGRATION = 156  # tests/unit/test_instance_transfers.py ties it to the file
# The migration that adds an absorb's columns: a replica that predates it would run an
# absorb as an upload, so none is queued or run while one serves.
ABSORB_MIGRATION = 318  # tests/unit/test_instance_absorb_op.py ties it to the file


def lease_name(transfer_id: str) -> str:
    """The claim the worker holds while it runs a ledger transfer, and a delete while it
    ends it."""
    return f"instance-transfer:{transfer_id}"


def _admin() -> str:
    """The requesting platform admin's actor: a token that wields `platform_admin`
    (`AuthorizationClaims.wielded_roles`); refused for anyone else, and with auth off."""
    authz.require_platform_admin(
        "instance transfers need a token that wields platform_admin, on a server with auth on"
    )
    return writer_actor()


def status_of(row: dict[str, Any]) -> str:
    """The row's status, `expired` for a stored bundle past its `expires_at`: its parts are
    gone, or going, by TTL."""
    if row["status"] == "ready" and to_naive_utc(row["expires_at"]) <= naive_utc_now():
        return "expired"
    return str(row["status"])


def transfer(row: dict[str, Any]) -> Transfer:
    """The wire form of a row: an absorb's source without its sealed credentials."""
    result = json.loads(row["result"] or "{}")
    source = json.loads(row["source"]) if row.get("source") else None
    shown = {k: v for k, v in row.items() if k != "sealed"}
    return Transfer.model_validate(
        {**shown, "status": status_of(row), "result": result, "source": source}
    )


async def read(transfer_id: str) -> dict[str, Any] | None:
    """The transfer: its job under the Postgres authority, else its ledger row's latest
    version."""
    if pg.enabled():
        return await pg_transfers.get(transfer_id)
    return await store.get(transfer_id)


async def _fail(row: dict[str, Any], error: str) -> None:
    """Fail a transfer no run holds; its caller drops its bundle."""
    if pg.enabled():
        await pg_transfers.fail(row["id"], error)
    else:
        await store.write(store.next_row(row, status="failed", error=error))


async def _get(transfer_id: str) -> dict[str, Any]:
    row = await read(transfer_id)
    if row is None or row["status"] == "deleted":
        raise NotFoundError(f"no transfer {transfer_id!r}")
    return row


def _upload_failed(row: dict[str, Any]) -> PreconditionFailedError:
    # Failed by the idle check, the retention check or the worker's check of the bundle.
    return PreconditionFailedError(f"transfer {row['id']} failed: {row['error']}; upload it again")


async def _stored(transfer_id: str) -> dict[str, Any]:
    """A transfer whose bundle is stored: a ready export or upload, not expired."""
    row = await _get(transfer_id)
    status = status_of(row)
    if row["kind"] not in BUNDLES or status != "ready":
        again = "; export or upload it again" if status == "expired" else ""
        raise PreconditionFailedError(
            f"transfer {transfer_id} is a {status} {row['kind']}, not a stored bundle{again}"
        )
    return row


async def refuse_erased(row: dict[str, Any]) -> None:
    """Drop a stored bundle when an erasure of its orgs was requested since the transfer
    began: it may hold what the erasure deletes. A build that predates the erasure step
    that drops bundles, or an upload whose orgs were not read yet, leaves one behind."""
    if not row["orgs"] or not (erased := await store.erased_since(row["orgs"], row["created_at"])):
        return
    await store.drop_parts(row["id"])
    error = f"erasures of its orgs were requested since the transfer began ({', '.join(erased)})"
    # A job under a run is left to the run, which fails it on the refusal raised here.
    await _fail(row, error)
    raise PreconditionFailedError(f"transfer {row['id']}: {error}; export or upload it again")


async def fleet_ready() -> bool:
    """Whether every live replica runs the migration whose erasure step drops bundles."""
    return await machines.fleet_at(ch.get_client(), TRANSFERS_MIGRATION)


async def require_rollout() -> None:
    if not await fleet_ready():
        raise OverloadedError(
            "not every replica serves instance transfers yet; retry once the rollout is done",
            retry_after_s=30,
        )


def _new_row(kind: str, status: str, actor: str, **fields: Any) -> dict[str, Any]:
    return store.new_row(kind, status, actor, settings.instance_bundle_retention_hours, **fields)


async def _queue(row: dict[str, Any], *, delay_s: float = 0) -> dict[str, Any]:
    """Write a new transfer: a job due `delay_s` from now under the Postgres authority, else
    the ledger's first version. Returns it as written."""
    if pg.enabled():
        return await pg_transfers.add(row, delay_s=delay_s)
    await store.write(row)
    return row


async def handle_export(inp: InstanceExportInput) -> Transfer:
    """Queue an export of whole orgs, or of some of their namespaces, into a stored bundle."""
    actor = _admin()
    await require_rollout()
    orgs = sorted(set(inp.orgs))
    for org in orgs:  # outside cell mode, every name is held
        if reason := org_refusal(org):
            raise ValidationError(f"{quoted(org)}: {reason}")
    if bad := [n for n in inp.namespaces or () if not valid_unicode(n)]:  # no insert encodes it
        raise ValidationError(f"namespaces {quoted(bad[0])}: holds a lone surrogate")
    if missing := [o for o in orgs if not await tenancy.is_held(o)]:
        raise ValidationError(f"this cell does not hold {', '.join(map(quoted, missing))}")
    # A bundle stored now must hold none of what a recent erasure deleted, and the export
    # fails at its end for one requested within the clock margin before it; one not
    # completed may yet find the export by the org index and blank it: wait them out.
    if erased := await store.erased_since(orgs, naive_utc_now(), unfinished=True):
        raise OverloadedError(
            f"erasures in orgs the export names have not completed or were just requested "
            f"({', '.join(erased)}); export once each completes and is a few minutes old "
            "(loom erasure-re-verify lists the failed ones; --resume runs them again)",
            retry_after_s=300,
        )
    row = _new_row(
        "export", "queued", actor, orgs=orgs, namespaces=sorted(set(inp.namespaces or ()))
    )
    # The row, then its orgs: a refusal its run records can name their rows (a document's
    # address, a memory's key), and an erasure of one finds the export, and blanks it, only
    # through the org index.
    row = await _queue(row)
    await store.index_orgs(row["id"], orgs, row["expires_at"])
    return transfer(row)


async def handle_import(inp: InstanceImportInput) -> Transfer:
    """Queue an import of a stored bundle: a plan, or with `apply` the plan `expect_plan` names."""
    actor = _admin()
    # A map that does not parse is refused here (422). PyYAML parses one near the size cap
    # for about a second: off the event loop.
    rules = await asyncio.to_thread(load_map, inp.map_yaml)
    await require_rollout()  # a replica on N-1 has no erasure step for its map and plan
    bundle = await _stored(inp.bundle_id)
    await refuse_erased(bundle)
    named = await asyncio.to_thread(named_orgs, bundle["orgs"], rules)
    # The worker ends an import an erasure of these was requested for since it was queued,
    # counting the clock margin before it, and one not completed may yet find the import by
    # the org index and blank it: both are waited out.
    if erased := await store.erased_since(named, naive_utc_now(), unfinished=True):
        raise OverloadedError(
            f"erasures in orgs the import names have not completed or were just requested "
            f"({', '.join(erased)}); import once each completes and is a few minutes old "
            "(loom erasure-re-verify lists the failed ones; --resume runs them again)",
            retry_after_s=300,
        )
    row = _new_row(
        "import",
        "queued",
        actor,
        orgs=bundle["orgs"],
        bundle_id=inp.bundle_id,
        map_yaml=inp.map_yaml,
        apply=inp.apply,
        expect_plan=inp.expect_plan,
    )
    # The row, then the orgs the map names (the source orgs, those its entries name and the
    # target orgs they land in), whose subjects the map and the plan name: an erasure of one
    # ends every transfer the org index names, or fails its census on one named after its read.
    row = await _queue(row)
    await store.index_orgs(row["id"], named, row["expires_at"])
    return transfer(row)


async def absorb_ready() -> bool:
    """Whether every live replica runs the migration that adds an absorb's columns."""
    return await machines.fleet_at(ch.get_client(), ABSORB_MIGRATION)


def absorb_egress_refusal(clickhouse: str, postgres: str | None) -> str:
    """The outbound host gate's refusal of the source's ClickHouse or Postgres host
    (`hosts.egress_check`), or "": the worker that runs an absorb's pass opens both."""
    for field, address in (("from_clickhouse", clickhouse), ("from_postgres", postgres)):
        if address and (refused := hosts.egress_check(absorb_source.host(address))):
            return f"{field}: {refused}"
    return ""


async def handle_absorb(inp: InstanceAbsorbInput) -> Transfer:
    """Queue an absorb of another deployment's orgs: a plan, or with `apply` a pass that
    copies them, while it serves (`live`) or, with it stopped, the last one. The worker
    runs it with the engine `loom instance absorb` runs; its credentials stay sealed in the
    transfer until the pass ends."""
    actor = _admin()
    if settings.storage == "chdb":
        flags = lite_flags(settings.chdb_path)
        postgres = bool(inp.from_postgres)
        raise ValidationError(deployment_versions.absorb_on_lite(flags, postgres=postgres))
    if settings.cell:
        raise ValidationError("a cell of a cells deployment places orgs with `loom cell`")
    try:
        ch_url, ch_password = absorb_source.clickhouse(inp.from_clickhouse)
        pg_dsn, pg_password = (
            absorb_source.postgres(inp.from_postgres) if inp.from_postgres else ("", "")
        )
    except absorb_source.BadAddress as e:
        raise ValidationError(str(e)) from None
    if pg.enabled() and not pg_dsn:
        raise ValidationError(f"from_postgres: {deployment_versions.NAME_THE_POSTGRES}")
    if pg_dsn and not pg.enabled():
        raise ValidationError(
            "from_postgres: " + str(deployment_versions.shape_refusal(POSTGRES, CLICKHOUSE))
        )
    orgs = sorted(set(inp.orgs))
    for org in orgs:
        if reason := org_refusal(org):
            raise ValidationError(f"{quoted(org)}: {reason}")
    # The worker checks again before it connects, so report mode tells a host once, there.
    if settings.outbound_hosts_mode == "enforce" and (
        refused := absorb_egress_refusal(ch_url, pg_dsn)
    ):
        raise ValidationError(refused)
    if not await absorb_ready():
        raise OverloadedError(
            "not every replica serves absorbs yet; retry once the rollout is done",
            retry_after_s=30,
        )
    secrets = {
        "clickhouse": ch_password or inp.clickhouse_password,
        "postgres": pg_password or inp.postgres_password,
        "source_root": inp.source_secret,
    }
    source = {"clickhouse": ch_url, "postgres": pg_dsn, "live": inp.live}
    row = _new_row(
        "absorb",
        "queued",
        actor,
        orgs=orgs,
        apply=inp.apply,
        source=json.dumps(source),
        sealed=seal(absorb_source.SEALED_PURPOSE, json.dumps(secrets)),
    )
    # The row, then its orgs: an erasure of one finds the absorb, and ends it, by the org
    # index. An absorb of every org the source holds names them once its run reads them.
    row = await _queue(row)
    if orgs:
        await store.index_orgs(row["id"], orgs, row["expires_at"])
    return transfer(row)


async def handle_get(inp: TransferGetInput) -> Transfer:
    """One transfer, with its map and its result."""
    _admin()
    return transfer(await _get(inp.transfer_id))


async def handle_list(inp: TransferListInput) -> TransferListOutput:
    """The newest transfers first, without their maps and results (`instance.transfer.get`)."""
    _admin()
    if pg.enabled():
        rows = await pg_transfers.recent(inp.limit)
    else:
        rows = await store.recent(inp.limit)
    return TransferListOutput(transfers=[transfer(r) for r in rows])


async def handle_delete(inp: TransferDeleteInput) -> Transfer:
    """Drop a transfer's stored bundle, map and result; its row stays, as `deleted`, until
    its TTL."""
    _admin()
    running = PreconditionFailedError(
        f"transfer {inp.transfer_id} is running: delete it once it ends"
    )
    # A job is deleted under its row lock, which a claim takes too, and refused while a run
    # holds it under a lease that has not passed.
    if pg.enabled():
        try:
            gone = await pg_transfers.delete(inp.transfer_id)
        except pg_transfers.TransferRunning:
            raise running from None
        if gone is None:
            raise NotFoundError(f"no transfer {inp.transfer_id!r}")
        await store.drop_parts(gone["id"])
        return transfer(gone)
    # Under the worker's claim, which a run takes before it writes `running` and renews
    # while it runs: no run starts between the read and the write, so a queued import
    # deleted is never applied, and a `running` row read here is a run cut off (its
    # process died), deleted as a queued one is, so no pass runs it again.
    async with leases.holding(lease_name(inp.transfer_id), ttl_s=120.0, wait_s=2.0) as held:
        if not held:
            raise running
        row = await store.get(inp.transfer_id)
        if row is None:
            raise NotFoundError(f"no transfer {inp.transfer_id!r}")
        if row["status"] != "deleted":  # deleted already: a retry finishes the drops
            # Deleted first: a part stored after the drop finds it and drops itself.
            row = store.next_row(row, status="deleted", map_yaml="", result="", error="", sealed="")
            await store.write(row)
        await store.drop_older_versions(row["id"])
        await store.drop_parts(row["id"])
    return transfer(row)


async def handle_put_part(inp: BundlePutPartInput) -> Transfer:
    """Store one part of a bundle's tar; part 0 with no `transfer_id` starts an upload, and
    the last part queues it for the worker's check."""
    actor = _admin()
    try:
        data = base64.b64decode(inp.data_b64, validate=True)
    except binascii.Error:
        raise ValidationError("data_b64 is not base64") from None
    if not data or len(data) > BUNDLE_PART_BYTES:
        raise ValidationError(f"a part holds 1 to {BUNDLE_PART_BYTES} bytes, not {len(data)}")
    if not inp.transfer_id:
        if inp.seq != 0:
            raise ValidationError("a new upload starts at part 0")
        await require_rollout()
        # First: the parts of an upload are found through its row. A new upload's job is due
        # for the idle check an hour from now; each part counted moves that an hour on.
        idle_s = store.UPLOAD_IDLE.total_seconds()
        row = await _queue(_new_row("upload", "receiving", actor), delay_s=idle_s)
    else:
        row = await _get(inp.transfer_id)
        if row["kind"] == "upload" and row["status"] == "failed":
            raise _upload_failed(row)  # its failure, not the failed row as if stored
        ended = row["kind"] == "upload" and row["status"] != "receiving"
        if ended and inp.last and inp.seq == row["parts"] - 1:
            return transfer(row)  # the last part again, its answer lost
        if row["kind"] != "upload" or row["status"] != "receiving":
            raise PreconditionFailedError(
                f"transfer {inp.transfer_id} is a {row['status']} {row['kind']}, "
                "not an upload taking parts"
            )
        if inp.seq > row["parts"]:
            raise ValidationError(f"part {inp.seq} skips part {row['parts']}")
        if to_naive_utc(row["expires_at"]) <= naive_utc_now():  # TTL drops its parts
            error = (
                "the upload ran past the retention from its first part "
                "(LOOM_INSTANCE_BUNDLE_RETENTION_HOURS)"
            )
            await _fail(row, error)
            await store.drop_parts(row["id"])
            raise PreconditionFailedError(f"transfer {row['id']}: {error}; upload it again")
    await store.put_part(row["id"], inp.seq, data, row["expires_at"])
    if pg.enabled():
        added = await pg_transfers.add_part(row["id"], inp.seq, last=inp.last, sha256=inp.sha256)
        if added is not None:
            return transfer(added)
        current = await _ended_upload(row["id"], await read(row["id"]))
        if current["status"] == "receiving":  # the idle check took it since the read
            await store.drop_parts(row["id"])
            raise PreconditionFailedError(
                f"transfer {row['id']}: the upload is being ended, as it took no part for an "
                "hour; upload it again"
            )
        raise PreconditionFailedError(
            f"transfer {row['id']} is a {current['status']} upload, not an upload taking parts"
        )
    # The last part queues the upload for the worker's check, once every part is stored.
    last = {"status": "queued", "sha256": inp.sha256} if inp.last else {}
    # Versioned by how far the upload got from the row read, not by the clock as
    # `store.next_row` is: a part slow to land, or retried, loses to every row a later part
    # wrote, and two parts read from one row tie only when they write the same one, even
    # the row read itself (a tie keeps the last insert).
    parts = max(int(row["parts"]), inp.seq + 1)
    gained = 2 * (parts - int(row["parts"])) + int(inp.last)
    version = int(row["version"]) + gained
    row = {**row, **last, "parts": parts, "version": version, "updated_at": naive_utc_now()}
    await store.write(row)
    await _ended_upload(row["id"], await store.get(row["id"]))
    return transfer(row)


async def _ended_upload(transfer_id: str, current: dict[str, Any] | None) -> dict[str, Any]:
    """`current`, the upload read after a part was stored; one that ended meanwhile has its
    parts dropped, and the part is refused."""
    if current is None or current["status"] in ("deleted", "failed"):
        await store.drop_parts(transfer_id)
        if current is not None and current["status"] == "failed":
            raise _upload_failed(current)
        raise NotFoundError(f"no transfer {transfer_id!r}")
    return current


async def handle_get_part(inp: BundleGetPartInput) -> BundlePart:
    """One part of a stored bundle's tar, base64."""
    _admin()
    row = await _stored(inp.transfer_id)
    if inp.seq >= row["parts"]:
        raise NotFoundError(f"transfer {inp.transfer_id} has parts 0 to {row['parts'] - 1}")
    await refuse_erased(row)
    if not (data := await store.part(row["id"], inp.seq)):
        raise NotFoundError(f"part {inp.seq} of transfer {inp.transfer_id} is gone")
    return BundlePart(
        transfer_id=row["id"],
        seq=inp.seq,
        parts=row["parts"],
        data_b64=base64.b64encode(data).decode("ascii"),
    )
