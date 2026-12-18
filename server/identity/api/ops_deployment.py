"""The `deployment.*` operations: a platform admin's view of the deployment's stores and
moves. Wire models are in models_deployment.py."""

from __future__ import annotations

from server.identity.api.models_deployment import DeploymentStatusInput, DeploymentStatusOutput
from server.identity.app.deployment_status import handle_deployment_status
from server.operations.base import Operation, Role

deployment_status = Operation(
    name="deployment.status",
    maturity="experimental",
    input_model=DeploymentStatusInput,
    output_model=DeploymentStatusOutput,
    handler=handle_deployment_status,
    idempotent=True,
    # A platform admin's, on no namespace: with auth on the handler refuses any other
    # token; with auth off it serves, as the admin routes do. It reads the deployment's own
    # facts, so a token with a role map, at most admin on a namespace, is refused for its
    # role rather than for naming no namespace.
    required_role=Role.PLATFORM_ADMIN,
    audit=False,
    skip_namespace_authz=True,
    deployment_scoped=True,
)

OPERATIONS: list[Operation] = [deployment_status]
