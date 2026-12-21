"""The deployment's entity hash key: drawn once, sealed, loaded into each process
(docs/architecture/entity-identity.md#the-entity-hash-key).

Every entry point that hashes an entity value awaits `ensure()` first; a loaded key
costs one check. A row that opens with neither root refuses and never draws a new key,
which would orphan every stored hash: `loom secrets reseal` with the previous secret set
fixes it."""

from __future__ import annotations

import asyncio
import secrets
from typing import Final

from server.core import keyed_hash, leases
from server.core.ch import statement_timeout
from server.core.secrets_at_rest import seal, unseal
from server.memory.store import entity_key as store

KEY_PURPOSE: Final = "entity.hash_key"  # one purpose's ciphertext opens no other
DRAW_LEASE: Final = "entity.hash_key"
_lock = asyncio.Lock()


async def ensure() -> None:
    """Load the entity hash key into this process, drawing it under its cluster lease
    when no replica has. EntityKeyUnavailable while another replica holds the lease, or
    when the stored row opens with neither root secret; LeaseUnavailable when the lease
    store does not answer."""
    if keyed_hash.entity_key_loaded():
        return
    async with _lock:
        if not keyed_hash.entity_key_loaded():
            keyed_hash.set_entity_key(await _load_or_draw())


async def _load_or_draw() -> bytes:
    sealed = await store.sealed_key()
    if sealed is None:
        try:
            async with leases.cluster_lease(DRAW_LEASE, ttl_s=30, wait_s=10):
                with statement_timeout(leases.statement_bound(30)):
                    sealed = await store.sealed_key()
                    if sealed is None:
                        drawn = secrets.token_hex(keyed_hash.ENTITY_KEY_BYTES)
                        await store.insert_key(seal(KEY_PURPOSE, drawn))
                        sealed = await store.sealed_key()
        except leases.LeaseBusy:
            raise keyed_hash.EntityKeyUnavailable(
                "the entity hash key is being drawn; retry", retry_after_s=5
            ) from None
    opened = unseal(KEY_PURPOSE, sealed or "")
    if len(opened) != 2 * keyed_hash.ENTITY_KEY_BYTES:
        raise keyed_hash.EntityKeyUnavailable(
            "the entity hash key does not open with LOOM_JWT_SECRET; set "
            "LOOM_JWT_SECRET_PREVIOUS to the secret it was sealed under and run "
            "`loom secrets reseal`",
            retry_after_s=60,
        )
    return bytes.fromhex(opened)
