"""The per-item scope a handler a test runs in this process reads under, for the unit and
integration suites, which import the fixture into their conftests.

The op endpoint binds each request's own scope (`server.core.per_item_scope`), and
nothing outside one serves per-item content. A test that calls a handler directly
serves mirrored copies as a read op's request does; a test of another scope, or of a
path no request binds, binds its own.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest


@pytest.fixture(autouse=True)
def handlers_run_as_a_read() -> Iterator[None]:
    from server.core import per_item_scope

    per_item_scope.bind(
        per_item_scope.PerItemScope(per_item_scope.Items.ADMITTED, per_item_scope.Rows.ADMITTED)
    )
    yield
    per_item_scope.clear()
