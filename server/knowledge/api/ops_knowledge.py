"""The `knowledge.*` operation declarations; their wire models are in `models_knowledge`."""

from __future__ import annotations

from server.knowledge.api.models_inspect import KnowledgeInspectInput, KnowledgeInspectOutput
from server.knowledge.api.models_knowledge import (
    GET_NARROW,
    KnowledgeAddInput,
    KnowledgeAddOutput,
    KnowledgeBulkAddInput,
    KnowledgeBulkAddOutput,
    KnowledgeBulkDeleteInput,
    KnowledgeBulkDeleteOutput,
    KnowledgeDatasetApproveInput,
    KnowledgeDatasetApproveOutput,
    KnowledgeDatasetGetInput,
    KnowledgeDatasetGetOutput,
    KnowledgeDedupListInput,
    KnowledgeDedupListOutput,
    KnowledgeDedupResolveInput,
    KnowledgeDedupResolveOutput,
    KnowledgeDeleteInput,
    KnowledgeDeleteOutput,
    KnowledgeFormatsInput,
    KnowledgeFormatsOutput,
    KnowledgeGetInput,
    KnowledgeGetOutput,
    KnowledgeIngestCancelInput,
    KnowledgeIngestCancelOutput,
    KnowledgeIngestInput,
    KnowledgeIngestOutput,
    KnowledgeIngestRetryInput,
    KnowledgeIngestRetryOutput,
    KnowledgeIngestStatusInput,
    KnowledgeIngestStatusOutput,
    KnowledgeListInput,
    KnowledgeListOutput,
    KnowledgeMoveInput,
    KnowledgeMoveOutput,
    KnowledgeOutlineInput,
    KnowledgeOutlineOutput,
    KnowledgeReadsInput,
    KnowledgeReadsOutput,
    KnowledgeRestoreInput,
    KnowledgeRestoreOutput,
    KnowledgeSearchInput,
    KnowledgeSearchOutput,
    KnowledgeSynthesizeInput,
    KnowledgeSynthesizeOutput,
    KnowledgeUpdateMetadataInput,
    KnowledgeUpdateMetadataOutput,
    KnowledgeUpsertInput,
    KnowledgeUpsertOutput,
)
from server.knowledge.api.models_query import KnowledgeQueryInput, KnowledgeQueryOutput
from server.knowledge.app.datasets import (
    handle_knowledge_dataset_approve,
    handle_knowledge_dataset_get,
)
from server.knowledge.app.dedup import handle_knowledge_dedup_list, handle_knowledge_dedup_resolve
from server.knowledge.app.document_reads import handle_knowledge_outline, list_resume
from server.knowledge.app.ingest import (
    handle_knowledge_formats,
    handle_knowledge_ingest,
    handle_knowledge_ingest_cancel,
    handle_knowledge_ingest_retry,
    handle_knowledge_ingest_status,
)
from server.knowledge.app.inspect import handle_knowledge_inspect
from server.knowledge.app.move import handle_knowledge_move
from server.knowledge.app.query import handle_knowledge_query
from server.knowledge.app.read_receipts import (
    receipted_knowledge_get,
    receipted_knowledge_list,
    receipted_knowledge_search,
)
from server.knowledge.app.reads import handle_knowledge_reads
from server.knowledge.app.restore import handle_knowledge_restore
from server.knowledge.app.synthesize import handle_knowledge_synthesize
from server.knowledge.app.writes import (
    handle_knowledge_add,
    handle_knowledge_bulk_add,
    handle_knowledge_bulk_delete,
    handle_knowledge_delete,
    handle_knowledge_update_metadata,
    handle_knowledge_upsert,
)
from server.operations.base import PUBLISHER_WAIT_TIMEOUT_S, Operation, Role
from server.operations.reply_shape import ReplyShape

knowledge_add = Operation(
    name="knowledge.add",
    input_model=KnowledgeAddInput,
    output_model=KnowledgeAddOutput,
    handler=handle_knowledge_add,
    idempotent=True,  # on (org, namespace, source_uri); see handler
    required_role=Role.WRITER,
    audit=False,
)

knowledge_upsert = Operation(
    name="knowledge.upsert",
    maturity="experimental",
    input_model=KnowledgeUpsertInput,
    output_model=KnowledgeUpsertOutput,
    handler=handle_knowledge_upsert,
    idempotent=True,
    required_role=Role.WRITER,
    audit=False,
)

knowledge_search = Operation(
    name="knowledge.search",
    session_content=True,
    input_model=KnowledgeSearchInput,
    output_model=KnowledgeSearchOutput,
    handler=receipted_knowledge_search,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    reply_shape=ReplyShape(kind="items", paths=("results",), narrow=("top_k",)),
)

knowledge_delete = Operation(
    name="knowledge.delete",
    maturity="experimental",
    input_model=KnowledgeDeleteInput,
    output_model=KnowledgeDeleteOutput,
    handler=handle_knowledge_delete,
    idempotent=True,  # re-deleting an already-deleted doc is a no-op
    required_role=Role.WRITER,
    audit=True,
)

knowledge_move = Operation(
    name="knowledge.move",
    maturity="experimental",
    input_model=KnowledgeMoveInput,
    output_model=KnowledgeMoveOutput,
    handler=handle_knowledge_move,
    idempotent=True,  # a moved document is gone from where it was: a retry finds nothing
    required_role=Role.WRITER,
    audit=True,
    client_timeout_s=PUBLISHER_WAIT_TIMEOUT_S,  # taking back an overtaken or failed copy
)

knowledge_restore = Operation(
    name="knowledge.restore",
    maturity="experimental",
    input_model=KnowledgeRestoreInput,
    output_model=KnowledgeRestoreOutput,
    handler=handle_knowledge_restore,
    idempotent=True,  # a second call finds the document live and restores nothing
    required_role=Role.WRITER,
    audit=False,  # the handler writes its own row, before its first write
    client_timeout_s=PUBLISHER_WAIT_TIMEOUT_S,  # taking back a restore a purging erasure overlapped
)

knowledge_update_metadata = Operation(
    name="knowledge.update_metadata",
    maturity="experimental",
    input_model=KnowledgeUpdateMetadataInput,
    output_model=KnowledgeUpdateMetadataOutput,
    handler=handle_knowledge_update_metadata,
    idempotent=True,  # re-applying the same edit is a no-op
    required_role=Role.WRITER,
    audit=True,
)

knowledge_list = Operation(
    name="knowledge.list",
    input_model=KnowledgeListInput,
    output_model=KnowledgeListOutput,
    handler=receipted_knowledge_list,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    reply_shape=ReplyShape(
        kind="items",
        paths=("rows",),
        narrow=("limit",),
        resume=list_resume,
        resume_field=("next_cursor", "cursor"),
    ),
)

knowledge_bulk_delete = Operation(
    name="knowledge.bulk_delete",
    maturity="experimental",
    input_model=KnowledgeBulkDeleteInput,
    output_model=KnowledgeBulkDeleteOutput,
    handler=handle_knowledge_bulk_delete,
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
    criticality="batch",
)

knowledge_bulk_add = Operation(
    name="knowledge.bulk_add",
    input_model=KnowledgeBulkAddInput,
    output_model=KnowledgeBulkAddOutput,
    handler=handle_knowledge_bulk_add,
    idempotent=True,
    required_role=Role.WRITER,
    audit=False,
    criticality="batch",
)

knowledge_get = Operation(
    name="knowledge.get",
    # The fetch an agent looks for beside `loom_search`.
    mcp_tool="loom_fetch",
    input_model=KnowledgeGetInput,
    output_model=KnowledgeGetOutput,
    handler=receipted_knowledge_get,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    # The handler pages the text itself, with `cut.next` reading on. A cut the transport
    # still makes of it leaves out what describes the span the page held.
    reply_shape=ReplyShape(
        kind="self",
        paths=("content",),
        span="range",
        narrow=GET_NARROW,
        derived=(("content", ("range", "hidden_passages", "bidi_controls")),),
    ),
)


# One primary-key range read of agent_events per call.
knowledge_reads = Operation(
    name="knowledge.reads",
    input_model=KnowledgeReadsInput,
    output_model=KnowledgeReadsOutput,
    handler=handle_knowledge_reads,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    maturity="experimental",
)


knowledge_dedup_list = Operation(
    name="knowledge.dedup_list",
    maturity="experimental",
    input_model=KnowledgeDedupListInput,
    output_model=KnowledgeDedupListOutput,
    handler=handle_knowledge_dedup_list,
    idempotent=True,
    required_role=Role.ADMIN,
    audit=False,
)

knowledge_synthesize = Operation(
    name="knowledge.synthesize",
    maturity="experimental",
    input_model=KnowledgeSynthesizeInput,
    output_model=KnowledgeSynthesizeOutput,
    handler=handle_knowledge_synthesize,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=True,
)

knowledge_outline = Operation(
    name="knowledge.outline",
    maturity="experimental",
    input_model=KnowledgeOutlineInput,
    output_model=KnowledgeOutlineOutput,
    handler=handle_knowledge_outline,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

knowledge_dedup_resolve = Operation(
    name="knowledge.dedup_resolve",
    maturity="experimental",
    input_model=KnowledgeDedupResolveInput,
    output_model=KnowledgeDedupResolveOutput,
    handler=handle_knowledge_dedup_resolve,
    idempotent=True,
    required_role=Role.ADMIN,
    audit=True,
)


# Extraction of an uploaded file (POST /v1/knowledge.upload) by the extractor
# service, and its publication, as a job.
knowledge_ingest = Operation(
    name="knowledge.ingest",
    input_model=KnowledgeIngestInput,
    output_model=KnowledgeIngestOutput,
    handler=handle_knowledge_ingest,
    idempotent=False,  # each call queues a job, which publishes a revision
    required_role=Role.WRITER,
    audit=False,
    maturity="experimental",
)

knowledge_ingest_status = Operation(
    name="knowledge.ingest_status",
    input_model=KnowledgeIngestStatusInput,
    output_model=KnowledgeIngestStatusOutput,
    handler=handle_knowledge_ingest_status,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    maturity="experimental",
)

knowledge_ingest_cancel = Operation(
    name="knowledge.ingest_cancel",
    input_model=KnowledgeIngestCancelInput,
    output_model=KnowledgeIngestCancelOutput,
    handler=handle_knowledge_ingest_cancel,
    idempotent=True,
    required_role=Role.WRITER,
    audit=False,
    maturity="experimental",
)

knowledge_ingest_retry = Operation(
    name="knowledge.ingest_retry",
    input_model=KnowledgeIngestRetryInput,
    output_model=KnowledgeIngestRetryOutput,
    handler=handle_knowledge_ingest_retry,
    idempotent=True,  # a second call finds the job pending and queues nothing
    required_role=Role.ADMIN,
    audit=True,
    maturity="experimental",
)

knowledge_formats = Operation(
    name="knowledge.formats",
    input_model=KnowledgeFormatsInput,
    output_model=KnowledgeFormatsOutput,
    handler=handle_knowledge_formats,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    maturity="experimental",
)

knowledge_dataset_get = Operation(
    name="knowledge.dataset_get",
    input_model=KnowledgeDatasetGetInput,
    output_model=KnowledgeDatasetGetOutput,
    handler=handle_knowledge_dataset_get,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    maturity="experimental",
)

knowledge_dataset_approve = Operation(
    name="knowledge.dataset_approve",
    input_model=KnowledgeDatasetApproveInput,
    output_model=KnowledgeDatasetApproveOutput,
    handler=handle_knowledge_dataset_approve,
    idempotent=False,  # a retype moves the snapshot a retry names
    required_role=Role.WRITER,
    audit=True,
    maturity="experimental",
)

knowledge_query = Operation(
    name="knowledge.query",
    input_model=KnowledgeQueryInput,
    output_model=KnowledgeQueryOutput,
    handler=handle_knowledge_query,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    maturity="experimental",
)

knowledge_inspect = Operation(
    name="knowledge.inspect",
    maturity="experimental",
    input_model=KnowledgeInspectInput,
    output_model=KnowledgeInspectOutput,
    handler=handle_knowledge_inspect,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

OPERATIONS: list[Operation] = [
    knowledge_add,
    knowledge_reads,
    knowledge_upsert,
    knowledge_search,
    knowledge_delete,
    knowledge_restore,
    knowledge_move,
    knowledge_update_metadata,
    knowledge_list,
    knowledge_get,
    knowledge_outline,
    knowledge_inspect,
    knowledge_synthesize,
    knowledge_bulk_add,
    knowledge_bulk_delete,
    knowledge_dedup_list,
    knowledge_dedup_resolve,
    knowledge_ingest,
    knowledge_ingest_status,
    knowledge_ingest_cancel,
    knowledge_ingest_retry,
    knowledge_formats,
    knowledge_dataset_get,
    knowledge_dataset_approve,
    knowledge_query,
]
