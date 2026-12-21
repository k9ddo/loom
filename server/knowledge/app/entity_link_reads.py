"""The link-store reads that resolve entity addresses (`server.memory.app.entity_read`).
It imports no link reader, so a link reader may import the entity reads."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from server.knowledge.store import item_links as store


@dataclass(frozen=True, slots=True)
class AliasRow:
    alias_key: int
    namespace: str
    alias_address: str
    canonical_address: str
    owner_uri: str
    reason: str


async def entity_alias_rows(
    org: str, alias_keys: Sequence[int], readable: Sequence[str]
) -> list[AliasRow]:
    """The live aliases of entity addresses under `alias_keys`, in the `readable`
    namespaces only, bound into the read: a row of a namespace the caller cannot read is
    never read, counted or able to fill the read's limit. No read for an empty set."""
    rows = await store.entity_aliases_by_key(org, alias_keys, readable)
    return [
        AliasRow(
            int(r["alias_key"]),
            str(r["namespace"]),
            str(r["alias_address"]),
            str(r["canonical_address"]),
            str(r["owner_uri"]),
            str(r["reason"]),
        )
        for r in rows
    ]
