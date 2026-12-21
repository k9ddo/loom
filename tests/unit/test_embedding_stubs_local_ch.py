"""The embedding stub read's two statements on `clickhouse local`, against the table as
schema.sql defines it. With merges stopped, the stub versions of keys the worker has
filled wait beside the stubs one write queued, newer than them: each key is judged by
its newest row before the batch's limit, so the waiting stubs come back, a held stub
does not, and an older tombstoned row hides no newer live stub. The fakes elsewhere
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
