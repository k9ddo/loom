"""`knowledge.catalog`'s declaration: a stable read at the viewer floor, in the knowledge
read bucket, with its latency budget, called by the dashboard's Catalogue tab."""

from __future__ import annotations

from server.core.ratelimit import op_class_for
from server.operations.base import Role
from server.operations.dashboard import NOT_IN_DASHBOARD
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings.catalog import OP_BUDGETS_P99_MS


def test_the_catalog_is_a_stable_viewer_read() -> None:
    op = OPERATIONS_BY_NAME["knowledge.catalog"]
    assert op.read_only is True
    assert op.maturity == "stable"
    assert op.required_role == Role.VIEWER


def test_the_catalog_is_a_knowledge_read_with_its_budget() -> None:
    assert op_class_for("knowledge.catalog") == "knowledge.read"
    assert OP_BUDGETS_P99_MS["knowledge.catalog"] == 500
    assert "knowledge.catalog" not in NOT_IN_DASHBOARD
