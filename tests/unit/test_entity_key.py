"""The entity hash key: drawn once under its cluster lease and stored sealed, loaded into
each process before any entity value is hashed, refused and never redrawn when the
stored row opens with neither root secret, resealed under the same lease, and loaded at
boot without stopping it."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server import boot
from server.cli import secrets as cli_secrets
from server.core import keyed_hash, leases
from server.core.secrets_at_rest import seal
from server.memory.app import entity_key
from server.memory.store import entity_key as store


class KeyTable:
    """loom.entity_hash_key: the sealed row, and the statements and leases seen."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, sealed: str | None = None) -> None:
        self.sealed = sealed
        self.reads = 0
        self.inserted: list[str] = []
        self.leases: list[str] = []
        self.busy = False

        async def sealed_key(**_: Any) -> str | None:
            self.reads += 1
            return self.sealed

        async def insert_key(value: str, **_: Any) -> None:
            assert self.leases, "the key was written outside its lease"
            self.inserted.append(value)
            self.sealed = value

        @contextlib.asynccontextmanager
        async def cluster_lease(name: str, **_: Any) -> AsyncIterator[None]:
            if self.busy:
                raise leases.LeaseBusy(name, "replica-b")
            self.leases.append(name)
            yield None

        monkeypatch.setattr(store, "sealed_key", sealed_key)
        monkeypatch.setattr(store, "insert_key", insert_key)
        monkeypatch.setattr(leases, "cluster_lease", cluster_lease)


@pytest.fixture(autouse=True)
def unloaded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(keyed_hash, "_entity_key", None)


async def test_the_first_caller_draws_the_key_under_its_lease_and_the_next_one_reuses_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = KeyTable(monkeypatch)
    await entity_key.ensure()
    assert table.leases == [entity_key.DRAW_LEASE] and len(table.inserted) == 1
    drawn = keyed_hash.match_key("acme", "ticket", "BILL")
    reads = table.reads
    await entity_key.ensure()
    assert table.reads == reads, "a loaded key costs no read"
    # Another process loads the stored key and hashes alike.
    monkeypatch.setattr(keyed_hash, "_entity_key", None)
    await entity_key.ensure()
    assert keyed_hash.match_key("acme", "ticket", "BILL") == drawn
    assert len(table.inserted) == 1


async def test_a_stored_key_is_loaded_without_the_lease(monkeypatch: pytest.MonkeyPatch) -> None:
    table = KeyTable(monkeypatch, seal(entity_key.KEY_PURPOSE, "ab" * 32))
    await entity_key.ensure()
    assert table.leases == [] and table.inserted == []
    assert keyed_hash._entity_key == bytes.fromhex("ab" * 32)


async def test_a_key_another_replica_is_drawing_answers_a_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = KeyTable(monkeypatch)
    table.busy = True
    with pytest.raises(keyed_hash.EntityKeyUnavailable) as busy:
        await entity_key.ensure()
    assert busy.value.status_code == 503 and busy.value.extra["retry_after_s"] == 5
    assert not keyed_hash.entity_key_loaded()


async def test_a_key_sealed_under_another_root_is_refused_and_never_redrawn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = KeyTable(monkeypatch, "gAAAA-sealed-under-another-root")
    with pytest.raises(keyed_hash.EntityKeyUnavailable) as refused:
        await entity_key.ensure()
    assert "loom secrets reseal" in refused.value.message
    assert table.inserted == [] and table.leases == []
    assert not keyed_hash.entity_key_loaded()


def test_nothing_is_hashed_before_the_key_loads() -> None:
    with pytest.raises(keyed_hash.EntityKeyUnavailable):
        keyed_hash.match_key("acme", "ticket", "BILL")
    with pytest.raises(ValueError):
        keyed_hash.set_entity_key(b"short")


def test_a_person_key_is_drawn_from_a_person_hash_only(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(keyed_hash, "_entity_key", b"k" * keyed_hash.ENTITY_KEY_BYTES)
    with pytest.raises(ValueError):
        keyed_hash.person_key("ada@example.com")
    h = "0" * 64
    assert keyed_hash.person_key(h) != keyed_hash.entity_keyed(keyed_hash.MATCH_LABEL, h)
    assert keyed_hash.contact_keys([h, h]) == [keyed_hash.person_key(h)]


async def test_boot_logs_a_key_that_does_not_load_and_serves_on(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    table = KeyTable(monkeypatch)
    table.busy = True
    with caplog.at_level(logging.WARNING):
        assert await boot.load_entity_key() is False
    assert "entity hash key did not load" in caplog.text
    table.busy = False
    assert await boot.load_entity_key() is True


def test_the_reseal_rewrites_the_key_row_under_the_drawing_lease() -> None:
    sealed = {table: purpose for table, _col, _path, purpose, _x in cli_secrets.SEALED}
    assert sealed["loom.entity_hash_key"] == entity_key.KEY_PURPOSE
    assert cli_secrets._KEYS["loom.entity_hash_key"] == ("id",)
    assert cli_secrets._LEASED["loom.entity_hash_key"] is cli_secrets._entity_key_lease


async def test_the_reseal_lease_is_the_drawing_lease(monkeypatch: pytest.MonkeyPatch) -> None:
    table = KeyTable(monkeypatch)
    async with cli_secrets._entity_key_lease(None):
        pass
    assert table.leases == [entity_key.DRAW_LEASE]
