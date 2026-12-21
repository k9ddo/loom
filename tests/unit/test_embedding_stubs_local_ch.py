"""The embedding stub read's two statements on `clickhouse local`, against the table as
schema.sql defines it. With merges stopped, the stub versions of keys filled,
tombstoned, poisoned, spent or held since wait beside older stubs that are due: each key
is judged by its newest row before the window's limit, so the due stubs come back, a held
stub does not, and an older tombstoned row hides no newer live stub. The fakes elsewhere
stand in for these reads; here they run (`tests/integration/test_embedding_dim_index.py`
runs them on a live ClickHouse)."""

from __future__ import annotations

import asyncio
import re

import pytest

from server.memory import store as memory_repo
from tests.unit import clickhouse_local

pytestmark = pytest.mark.skipif(
    clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed"
)

_NO_MERGES = "SYSTEM STOP MERGES loom.memory_embeddings"
_COLUMNS = (
    "org, namespace, agent, user_id, session_id, memory_key, memory_type, scope, "
    "embedding_model, embedding_dim, created_at, version"
)
_ROW = "'o', 'ns', 'agent', '-', '-'"


def _table() -> str:
    """The table without the vector columns' quantized codec, which refuses the empty
    vector these rows take by default."""
    return re.sub(r"\s*CODEC\(Quantized\([^)]*\)\)", "", clickhouse_local.ddl("memory_embeddings"))


def test_each_key_is_judged_by_its_newest_row_before_the_limit() -> None:
    waiting, filled = 25, 400
    local = clickhouse_local.LocalCH(
        _table(),
        _NO_MERGES,
        # One write queues 425 stubs at versions 1 to 425 in key order.
        f"INSERT INTO loom.memory_embeddings ({_COLUMNS}) SELECT {_ROW}, "
        "concat('k', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', 0, "
        f"now(), number + 1 FROM numbers({waiting + filled})",
        # The worker fills the newest 400, one version above, in a part of its own.
        f"INSERT INTO loom.memory_embeddings ({_COLUMNS}) SELECT {_ROW}, "
        "concat('k', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', 768, "
        f"now(), number + 2 FROM numbers({waiting}, {filled})",
        # A stub whose calls are held until an hour from now.
        f"INSERT INTO loom.memory_embeddings ({_COLUMNS}, embed_retry_at) VALUES "
        f"({_ROW}, 'h0000000', 'fact', 'shared', 'm', 0, now(), 1000, "
        "now64(3) + INTERVAL 1 HOUR)",
        # A high write's tombstoned fence below a live stub of the same key.
        f"INSERT INTO loom.memory_embeddings ({_COLUMNS}, tombstoned_at) VALUES "
        f"({_ROW}, 'f0000000', 'fact', 'shared', 'm', 0, now(), 10, now())",
        f"INSERT INTO loom.memory_embeddings ({_COLUMNS}) VALUES "
        f"({_ROW}, 'f0000000', 'fact', 'shared', 'm', 0, now(), 20)",
    )
    rows = asyncio.run(
        memory_repo.find_embedding_stubs(
            batch_size=100, max_attempts=5, ch=local, exclude_orgs=frozenset()
        )
    )
    expected = ["f0000000"] + [f"k{n:07d}" for n in range(waiting)]
    assert sorted(r["memory_key"] for r in rows) == expected


def test_a_key_whose_newest_row_is_tombstoned_poisoned_spent_or_held_takes_no_slot() -> None:
    """A tombstone, a poison mark, attempts at the limit (a lowered max_attempts leaves
    them without the mark) and a hold each write a newer row of a due stub's key, and the
    due row stays a holder until a merge. Each kind's keys outnumber the window
    (batch x 4) at versions above the stubs that wait, and none takes a slot from them."""
    batch, waiting, crowd = 5, 5, 21
    # Each kind: its first version, and the column and value its rewrite sets.
    kinds = {
        "p": (100, "embed_failed_at", "now()"),
        "a": (200, "embed_attempts", "5"),
        "r": (300, "embed_retry_at", "now64(3) + INTERVAL 1 HOUR"),
        "t": (400, "tombstoned_at", "now()"),
    }
    key = "concat({kind!r}, leftPad(toString(number), 7, '0'))"
    inserts = [
        f"INSERT INTO loom.memory_embeddings ({_COLUMNS}) SELECT {_ROW}, "
        f"{key.format(kind='w')}, 'fact', 'shared', 'm', 0, now(), number + 1 "
        f"FROM numbers({waiting})"
    ]
    for kind, (first, column, value) in kinds.items():
        inserts += [
            f"INSERT INTO loom.memory_embeddings ({_COLUMNS}) SELECT {_ROW}, "
            f"{key.format(kind=kind)}, 'fact', 'shared', 'm', 0, now(), {first} + 2 * number "
            f"FROM numbers({crowd})",
            f"INSERT INTO loom.memory_embeddings ({_COLUMNS}, {column}) SELECT {_ROW}, "
            f"{key.format(kind=kind)}, 'fact', 'shared', 'm', 0, now(), {first} + 2 * number "
            f"+ 1, {value} FROM numbers({crowd})",
        ]
    local = clickhouse_local.LocalCH(_table(), _NO_MERGES, *inserts)
    rows = asyncio.run(
        memory_repo.find_embedding_stubs(
            batch_size=batch, max_attempts=5, ch=local, exclude_orgs=frozenset()
        )
    )
    assert sorted(r["memory_key"] for r in rows) == [f"w{n:07d}" for n in range(waiting)]
