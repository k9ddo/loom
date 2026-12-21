"""How a read uses its table's primary key, from `EXPLAIN indexes = 1`: the key columns
its condition holds and the granules it selects of those there are. The link tests assert
with it that a keyed read reads its keys' granules, not the namespace's."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any, NamedTuple

_GRANULES = re.compile(r"Granules: (\d+)/(\d+)")
# The index sections `EXPLAIN indexes = 1` may print after the primary key's.
_AFTER_KEY = frozenset({"Skip", "MinMax", "Partition"})


class KeyRead(NamedTuple):
    keys: list[str]  # the primary key columns the condition holds, in key order
    selected: int  # granules the key selects
    total: int  # granules there are


def key_read(client: Any, sql: str, params: dict[str, Any]) -> KeyRead:
    """How `sql`, bound to `params`, reads through its table's primary key."""
    plan = [
        str(r[0]) for r in client.query(f"EXPLAIN indexes = 1 {sql}", parameters=params).result_rows
    ]
    at = next(i for i, line in enumerate(plan) if line.strip() == "PrimaryKey")
    block = plan[at + 1 :]
    end = next((i for i, line in enumerate(block) if line.strip() in _AFTER_KEY), len(block))
    block = block[:end]
    keys_at = next(i for i, line in enumerate(block) if line.strip() == "Keys:")
    keys = []
    for line in block[keys_at + 1 :]:
        if ":" in line:
            break
        keys.append(line.strip())
    [(selected, total)] = [
        tuple(map(int, m.groups())) for line in block if (m := _GRANULES.search(line))
    ]
    return KeyRead(keys, selected, total)


def assert_key_read(
    client: Any, sql: str, params: dict[str, Any], *, key: Sequence[str], granules_max: int
) -> KeyRead:
    """`key_read`, asserting that the condition holds the key's leading columns `key` and
    that it selects at most `granules_max` granules."""
    read = key_read(client, sql, params)
    assert read.keys[: len(key)] == list(key), read.keys
    assert read.selected <= granules_max, read
    return read
