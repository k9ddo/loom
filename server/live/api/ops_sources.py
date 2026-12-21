"""A namespace admin's live source registration and its spec; no credential is
returned."""

from typing import Final

from server.live.api.models_sources import (
    APPROVE_COMMAND,
    LiveSourceAddInput,
    LiveSourceApproveInput,
    LiveSourceCheckInput,
    LiveSourceListInput,
    LiveSourceListOutput,
    LiveSourceRemoveInput,
    LiveSourceRemoveOutput,
    LiveSourceRotateInput,
    LiveSourceRow,
    LiveSourceSetSpecInput,
    LiveSourceSetSpecOutput,
)
from server.live.app.sources import (
    approve_audit_subject,
    audit_subject,
    handle_add,
    handle_approve,
    handle_check,
    handle_list,
    handle_remove,
    handle_rotate,
    handle_set_spec,
    set_spec_audit_subject,
)
from server.operations.base import Operation, Role

# The HTTP role refusal of an approval names the command the MCP refusal names.
APPROVE_INSTEAD: Final = (
    "A namespace admin approves the spec by its digest over HTTP or an SDK, or through "
    f"{APPROVE_COMMAND}."
)

live_source_add = Operation(
    name="live.source.add",
    maturity="experimental",
    input_model=LiveSourceAddInput,
    output_model=LiveSourceRow,
    handler=handle_add,
    idempotent=False,
    writes=True,
    required_role=Role.ADMIN,
    audit=True,
    audit_subject=audit_subject,
    # The checklist runs within `sources.CHECKLIST_S` (40 s), below this.
    client_timeout_s=60,
)
live_source_rotate = Operation(
    name="live.source.rotate",
    maturity="experimental",
    input_model=LiveSourceRotateInput,
    output_model=LiveSourceRow,
    handler=handle_rotate,
    idempotent=False,
    writes=True,
    required_role=Role.ADMIN,
    audit=True,
    audit_subject=audit_subject,
    client_timeout_s=60,
)
live_source_remove = Operation(
    name="live.source.remove",
    maturity="experimental",
    input_model=LiveSourceRemoveInput,
    output_model=LiveSourceRemoveOutput,
    handler=handle_remove,
    idempotent=False,
    writes=True,
    destructive=True,
    required_role=Role.ADMIN,
    audit=True,
    audit_subject=audit_subject,
    # An applied remove retires the source's schema cards inline, one per allowed table.
    client_timeout_s=180,
)
live_source_list = Operation(
    name="live.source.list",
    maturity="experimental",
    input_model=LiveSourceListInput,
    output_model=LiveSourceListOutput,
    handler=handle_list,
    idempotent=True,
    required_role=Role.VIEWER,
)
live_source_check = Operation(
    name="live.source.check",
    maturity="experimental",
    input_model=LiveSourceCheckInput,
    output_model=LiveSourceRow,
    handler=handle_check,
    idempotent=False,
    # It writes the verdict: the check state, the items and when they ran.
    writes=True,
    required_role=Role.ADMIN,
    audit=True,
    audit_subject=audit_subject,
    client_timeout_s=60,
)
live_source_set_spec = Operation(
    name="live.source.set_spec",
    maturity="experimental",
    input_model=LiveSourceSetSpecInput,
    output_model=LiveSourceSetSpecOutput,
    handler=handle_set_spec,
    # The same spec set again stores the same pending digest.
    idempotent=True,
    writes=True,
    required_role=Role.ADMIN,
    audit=True,
    audit_subject=set_spec_audit_subject,
)
live_source_approve = Operation(
    name="live.source.approve",
    maturity="experimental",
    input_model=LiveSourceApproveInput,
    output_model=LiveSourceRow,
    handler=handle_approve,
    idempotent=False,
    writes=True,
    required_role=Role.ADMIN,
    audit=True,
    audit_subject=approve_audit_subject,
    refused_instead=APPROVE_INSTEAD,
    # The golden check runs within `sources.APPROVE_CHECK_S` (60 s), below this.
    client_timeout_s=90,
)
OPERATIONS = [
    live_source_add,
    live_source_rotate,
    live_source_remove,
    live_source_list,
    live_source_check,
    live_source_set_spec,
    live_source_approve,
]
