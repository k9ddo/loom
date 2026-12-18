"""The `instance.*` operations: a platform admin's exports, uploads, imports and absorbs of
whole orgs, which the transfer worker runs. Wire models are in models_instance.py."""

from __future__ import annotations

from typing import Any

from server.identity.api.models_instance import (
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
from server.identity.app import instance_transfers as h
from server.operations.base import Operation, Role


def _export_subject(inp: InstanceExportInput, response: Any) -> dict[str, Any]:
    return {"transfer_id": response["id"], "orgs": inp.orgs, "namespaces": inp.namespaces}


def _import_subject(inp: InstanceImportInput, response: Any) -> dict[str, Any]:
    """The map file stays out: `loom.audit_log` outlives erasures, and it names subjects."""
    return {
        "transfer_id": response["id"],
        "bundle_id": inp.bundle_id,
        "apply": inp.apply,
        "expect_plan": inp.expect_plan,
    }


def _absorb_subject(inp: InstanceAbsorbInput, response: Any) -> dict[str, Any]:
    """The source's addresses as the transfer keeps them: no password, nor its root secret."""
    return {
        "transfer_id": response["id"],
        "orgs": inp.orgs,
        "source": response["source"],
        "apply": inp.apply,
    }


def _part_subject(inp: BundleGetPartInput | BundlePutPartInput, response: Any) -> dict[str, Any]:
    """An upload's first part names no transfer: it is the one the part started."""
    return {"transfer_id": inp.transfer_id or response["id"], "seq": inp.seq}


def _op(name: str, inp: Any, out: Any, handler: Any, **kw: Any) -> Operation:
    # Every one is a platform admin's, on no namespace; the handler refuses any other token.
    # Each acts on the deployment, so a token with a role map, at most admin on a namespace,
    # is refused for its role rather than for naming no namespace.
    return Operation(
        name=name,
        input_model=inp,
        output_model=out,
        handler=handler,
        required_role=Role.PLATFORM_ADMIN,
        skip_namespace_authz=True,
        deployment_scoped=True,
        maturity="experimental",
        **kw,
    )


# Their answers name other orgs' rows (a map, a plan, a bundle's bytes): the replay cache,
# filed under the admin's org, keeps none of them (`replays`), so an erasure of those orgs
# leaves no copy. A resent export, import or absorb starts another transfer.
OPERATIONS: list[Operation] = [
    _op(
        "instance.export",
        InstanceExportInput,
        Transfer,
        h.handle_export,
        idempotent=False,
        replays=False,
        audit=True,
        audit_subject=_export_subject,
    ),
    _op(
        "instance.import",
        InstanceImportInput,
        Transfer,
        h.handle_import,
        idempotent=False,
        replays=False,
        audit=True,
        audit_subject=_import_subject,
    ),
    _op(
        "instance.absorb",
        InstanceAbsorbInput,
        Transfer,
        h.handle_absorb,
        idempotent=False,
        replays=False,
        audit=True,
        audit_subject=_absorb_subject,
        # Two passwords and a root secret: no diagnostic keeps them, whatever capture says.
        retains_no_payload=True,
    ),
    # The rest change nothing a replay must reproduce.
    _op(
        "instance.transfer.get",
        TransferGetInput,
        Transfer,
        h.handle_get,
        idempotent=True,
        replays=False,
    ),
    _op(
        "instance.transfer.list",
        TransferListInput,
        TransferListOutput,
        h.handle_list,
        idempotent=True,
        replays=False,
    ),
    _op(
        "instance.transfer.delete",
        TransferDeleteInput,
        Transfer,
        h.handle_delete,
        idempotent=True,
        replays=False,
        audit=True,
    ),
    # A resent part replaces its copy, and a resent last part of an upload that ended
    # answers with the transfer, or with its error once it failed: a client resends either
    # after a 5xx. A resent first part of a new upload starts another: the one it left stops
    # taking parts and is dropped, or, when that part was its last, is stored too, a bundle
    # of one part kept for its retention.
    _op(
        "instance.bundle.put_part",
        BundlePutPartInput,
        Transfer,
        h.handle_put_part,
        idempotent=True,
        replays=False,
        retains_no_payload=True,
        # Each part stores another deployment's password hashes and high memories: who
        # sent it is recorded.
        audit=True,
        audit_subject=_part_subject,
    ),
    _op(
        "instance.bundle.get_part",
        BundleGetPartInput,
        BundlePart,
        h.handle_get_part,
        idempotent=True,
        replays=False,
        retains_no_payload=True,
        # Each part serves password hashes and high memories: who read it is recorded.
        audit=True,
        audit_subject=_part_subject,
    ),
]
