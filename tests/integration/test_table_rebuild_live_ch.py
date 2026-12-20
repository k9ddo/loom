"""The rebuild tools' bound copy-back INSERT on a real ClickHouse."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

import pytest

from server.core.ch_names import NamedClient
from server.core.schema import table_rebuild as tr
from tests.integration._resources import ch_client_from_env


@pytest.fixture
def ch() -> Iterator[Any]:
    client = ch_client_from_env()
    try:
        yield NamedClient(client)
    finally:
        client.close()


def test_a_part_of_long_non_ascii_keys_copies_back_its_rows(ch: Any) -> None:
    """Two keys whose UTF-8 fills most of one form field. In a URL each byte of a CJK
    character is percent-encoded to three, past the server's 128 KiB field limit, so the
    INSERT only lands when its parameter travels in the request body."""
    name = f"trb_it_{uuid.uuid4().hex[:8]}"
    src, dst = f"{name}_src", f"{name}_dst"
    for t in (src, dst):
        ch.command(
            f"CREATE TABLE loom.{t} (org String, k String, n UInt64) "
            "ENGINE = MergeTree ORDER BY (org, k)"
        )
    try:
        keys = [("o", "語" * 10_912), ("o", "字" * 10_912)]
        rows = [(org, k, n) for n, (org, k) in enumerate(keys)]
        ch.insert(f"loom.{src}", [list(r) for r in rows], column_names=["org", "k", "n"])
        key = ["org", "k"]
        parts = tr.keys_in(key, tr.column_types(tr.columns(ch, src), key), keys)
        assert len(parts) == 1
        for cond, params in parts:
            tr.insert_bound(ch, tr.copy_sql(src, dst, ["org", "k", "n"], cond), params, {})
        got = ch.query(f"SELECT org, k, n FROM loom.{dst} ORDER BY n").result_rows
        assert [tuple(r) for r in got] == rows
    finally:
        for t in (src, dst):
            ch.command(f"DROP TABLE IF EXISTS loom.{t} SYNC")
