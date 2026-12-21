"""The `knowledge.source.list_org` declaration; its wire models are in
`models_source_health`. It skips the namespace gate: its handler admits an org admin of
the org alone and reads the namespaces the caller's org-wide scope admits."""

from __future__ import annotations

from server.knowledge.api.models_source_health import SourceListOrgInput, SourceListOrgOutput
from server.knowledge.app.source_health import handle_knowledge_source_list_org
from server.operations.base import Operation, Role

# No replay: a page is a read under the caller's scope now, and a stored one would outlive a
# grant revoked since. Nothing is written, so nothing is audited.
knowledge_source_list_org = Operation(
    name="knowledge.source.list_org",
    maturity="experimental",
    input_model=SourceListOrgInput,
    output_model=SourceListOrgOutput,
    handler=handle_knowledge_source_list_org,
    idempotent=True,
    required_role=Role.ORG_ADMIN,
    audit=False,
    replays=False,
    skip_namespace_authz=True,
)

OPERATIONS: list[Operation] = [knowledge_source_list_org]
