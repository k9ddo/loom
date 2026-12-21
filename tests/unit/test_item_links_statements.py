"""`item_links.statements`: whole owners packed in order into the inserts of one link or
alias write, each owner's new versions before its tombstones, so one owner's swap lands
in one part and one view block. A source's retraction forms its parts at its own
bounds, not the server's million rows."""

from __future__ import annotations

from typing import Any

from server.knowledge.app.item_links_write import SOURCE_ASSERTERS
from server.knowledge.domain.item_links import STATEMENT_BYTES_MAX, statements
from server.knowledge.store.item_links import (
    RETRACT_BLOCK_BYTES,
    RETRACT_BLOCK_ROWS,
    retract_source_rows,
)


def rows(owner: str, n: int, *, kind: str, text: int = 0) -> list[dict[str, Any]]:
    return [{"owner_uri": owner, "kind": kind, "n": i, "to_address": "x" * text} for i in range(n)]


def item(owner: str, inserts: int, tombstones: int, *, text: int = 0):
    return (
        rows(owner, inserts, kind="insert", text=text),
        rows(owner, tombstones, kind="tombstone", text=text),
    )


def owners(statement: list[dict[str, Any]]) -> list[str]:
    return list(dict.fromkeys(r["owner_uri"] for r in statement))


def test_an_item_never_spans_two_statements() -> None:
    packed = statements(
        [item("a", 2, 1), item("b", 3, 0), item("c", 2, 2)], rows_max=5, bytes_max=1 << 30
    )
    assert [owners(s) for s in packed] == [["a"], ["b"], ["c"]]
    assert [len(s) for s in packed] == [3, 3, 4]


def test_whole_items_share_a_statement_under_the_bounds() -> None:
    packed = statements(
        [item("a", 1, 1), item("b", 1, 0), item("c", 4, 0)], rows_max=5, bytes_max=1 << 30
    )
    assert [owners(s) for s in packed] == [["a", "b"], ["c"]]


def test_new_versions_come_before_tombstones() -> None:
    packed = statements([item("a", 2, 2), item("b", 1, 3)], rows_max=100, bytes_max=1 << 30)
    for statement in packed:
        for owner in owners(statement):
            kinds = [r["kind"] for r in statement if r["owner_uri"] == owner]
            assert kinds == sorted(kinds, key=lambda k: k == "tombstone")


def test_byte_bound_starts_a_new_statement() -> None:
    big = STATEMENT_BYTES_MAX // 2 + 1
    packed = statements(
        [item("a", 1, 0, text=big), item("b", 1, 0, text=big)],
        rows_max=100,
        bytes_max=STATEMENT_BYTES_MAX,
    )
    assert [owners(s) for s in packed] == [["a"], ["b"]]


def test_an_item_over_the_bound_is_one_statement() -> None:
    packed = statements([item("a", 6, 2), item("b", 1, 0)], rows_max=5, bytes_max=1 << 30)
    assert [(owners(s), len(s)) for s in packed] == [(["a"], 8), (["b"], 1)]


def test_items_with_nothing_to_write_send_nothing() -> None:
    assert statements([item("a", 0, 0)], rows_max=5, bytes_max=1 << 30) == []


async def test_a_source_retraction_forms_parts_at_its_block_bounds_with_no_token() -> None:
    """Each statement selects only what is still live, so it is sent with no
    deduplication token: a retry after a cut attempt writes the rest."""
    sent: list[Any] = []

    class Client:
        async def execute(
            self, sql: str, params: Any = None, *, settings: Any = None, dedup: bool = True
        ) -> int:
            sent.append((settings, dedup))
            return 0

    await retract_source_rows(
        "acme", "pub", "docs", SOURCE_ASSERTERS, actor="ops@example.com", now_ns=1, ch=Client()
    )
    bounds = {
        "min_insert_block_size_rows": RETRACT_BLOCK_ROWS,
        "min_insert_block_size_bytes": RETRACT_BLOCK_BYTES,
    }
    assert sent == [(bounds, False)] * 4
