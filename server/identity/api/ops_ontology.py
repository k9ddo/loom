"""Team vocabulary operations beside the registry's register and list
(`ops_namespace.py`): the confirmation of a possibly stale entry, and the try of what a
prompt or a file read delivers to agents."""

from __future__ import annotations

from server.identity.api.models_ontology_confirm import (
    NamespaceConfirmOntologyInput,
    NamespaceConfirmOntologyOutput,
)
from server.identity.api.models_ontology_try import (
    NamespaceTryOntologyInput,
    NamespaceTryOntologyOutput,
)
from server.identity.app.namespace_ontology_confirm import (
    confirm_audit_subject,
    handle_namespace_confirm_ontology,
)
from server.identity.app.namespace_ontology_try import handle_namespace_try_ontology
from server.operations.base import Operation, Role

namespace_confirm_ontology = Operation(
    name="namespace.confirm_ontology",
    maturity="experimental",
    input_model=NamespaceConfirmOntologyInput,
    output_model=NamespaceConfirmOntologyOutput,
    handler=handle_namespace_confirm_ontology,
    idempotent=True,
    required_role=Role.ADMIN,
    audit=True,
    audit_subject=confirm_audit_subject,
)

namespace_try_ontology = Operation(
    name="namespace.try_ontology",
    maturity="experimental",
    input_model=NamespaceTryOntologyInput,
    output_model=NamespaceTryOntologyOutput,
    handler=handle_namespace_try_ontology,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    # the coding-agent plugins send a prompt's text
    session_content=True,
)

OPERATIONS: list[Operation] = [namespace_confirm_ontology, namespace_try_ontology]
