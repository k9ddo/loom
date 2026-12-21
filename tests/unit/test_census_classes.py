"""server/operations/content.py `CENSUS`: every op that answers content has a census
class, and its input takes `include_per_item` unless it renders a block."""

from __future__ import annotations

from server.core.per_item_scope import FIELD, CensusClass
from server.operations.content import CENSUS, census_class
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME


def test_every_op_that_answers_content_has_a_class() -> None:
    unclassified = sorted(
        op.name for op in ALL_OPERATIONS if op.returns_content and census_class(op) is None
    )
    assert unclassified == []


def test_the_census_names_registered_ops_only() -> None:
    assert sorted(set(CENSUS) - set(OPERATIONS_BY_NAME)) == []


def test_the_named_classes() -> None:
    by_class = {cls: sorted(n for n, c in CENSUS.items() if c is cls) for cls in CensusClass}
    assert by_class[CensusClass.BULK] == [
        "memory.bulk_get",
        "memory.export_evidence",
        "memory.keys",
        "memory.list",
        "namespace.snapshot",
    ]
    assert by_class[CensusClass.RECALL] == ["context.pack", "memory.for_file", "session.brief_get"]
    assert by_class[CensusClass.RENDERED] == ["decision.pr_block", "memory.instructions_plan"]
    assert {"memory.changes", "task.counts", "decision.precedents", "memory.history"} <= set(
        by_class[CensusClass.READ]
    )


def test_an_ops_census_class_is_its_census_entry() -> None:
    for op in ALL_OPERATIONS:
        assert op.census_class is CENSUS.get(op.name), op.name


def test_the_field_is_on_every_classified_input_but_a_rendered_ones() -> None:
    takes = {
        op.name
        for op in ALL_OPERATIONS
        if op.input_model is not None and FIELD in op.input_model.model_fields
    }
    wanted = {name for name, cls in CENSUS.items() if cls is not CensusClass.RENDERED}
    assert sorted(takes - wanted) == [] and sorted(wanted - takes) == []
