"""Which ops are shed before interactive ones when a process nears its request limit
(`Operation.criticality`): the list is pinned, so a new op is interactive unless it
declares a class here too."""

from __future__ import annotations

from server.operations import registry
from server.operations.base import Operation

BATCH = {
    "code.paths_ingest",
    "code.scip_ingest",
    "conversation.import",
    "knowledge.bulk_add",
    "knowledge.bulk_delete",
    "memory.bulk_set",
    "memory.import",
    "memory.import_curated",
    "memory.import_evidence",
    "memory.reindex",
}
BACKGROUND = {
    "knowledge.source.worker.claim",
    "knowledge.source.worker.commit",
    "knowledge.source.worker.put",
    "knowledge.source.worker.renew",
    "knowledge.source.worker.stored",
    "memory.set_from_messages",
    "observe.record",
}


def _of(criticality: str) -> set[str]:
    return {op.name for op in registry.ALL_OPERATIONS if op.criticality == criticality}


def test_the_ops_shed_before_interactive_ones_are_the_pinned_list() -> None:
    assert _of("batch") == BATCH
    assert _of("background") == BACKGROUND


def test_an_op_is_interactive_unless_it_declares_a_class() -> None:
    assert Operation.__dataclass_fields__["criticality"].default == "interactive"
    # One uploaded file a person waits on; its extraction runs later in the ingest worker.
    assert registry.criticality("knowledge.ingest") == "interactive"
    # One watermark row an admin moves; the ingest worker walks the commits later.
    assert registry.criticality("code.reindex") == "interactive"
    assert registry.criticality("memory.search") == "interactive"


def test_the_registry_reads_a_class_by_name() -> None:
    assert registry.criticality("knowledge.bulk_add") == "batch"
    assert registry.criticality("knowledge.source.worker.put") == "background"
    assert registry.criticality("no.such_op") == "interactive"
    assert registry.criticality("") == "interactive"
