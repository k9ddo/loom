"""Resolving entity addresses: an address's own key or a record's declared alias reaches
its record exactly, a lookup alias reaches it as verified, several records tie and none
leaves it unresolved; only namespaces of the kind the caller may read are bound into
the reads, one whose grant cannot be checked is left out and noted, and a record
describes itself with the records joined to it by a verified key."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.knowledge.app import entity_link_reads
from server.knowledge.domain.addresses import canonical, key
from server.knowledge.domain.item_links import AliasReason
from server.knowledge.store import item_links as link_store
from server.memory.app import entity_read
from server.memory.domain.entity_kinds import EntityRecord
from server.memory.store import entity_records as store
from server.observability import degradations
from tests.unit.ch_fake import RecordingCH

T0 = datetime(2026, 5, 1, 12, 0, 0)


def _record(ns: str, k: str, *, match: Sequence[str] = (), seen: int = 0) -> EntityRecord:
    t = T0 + timedelta(seconds=seen)
    return EntityRecord(
        namespace=ns,
        kind="service",
        key=k,
        origin="catalog:repos/list",
        partition="",
        names=(k.title(),),
        name_keys=(),
        aliases=(),
        match_keys=tuple(match),
        attributes={},
        state="live",
        retired_at=None,
        first_seen=t,
        last_seen=t,
        version=1,
    )


class World:
    """Records and alias rows by namespace, the caller's reach, and every read made."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.records: list[EntityRecord] = []
        self.aliases: list[entity_link_reads.AliasRow] = []
        self.kinds: dict[str, tuple[str, ...]] = {"service": ("eng", "ops", "secret")}
        self.reach: dict[str, bool | None] = {"eng": True, "ops": True, "secret": False}
        self.alias_reads: list[list[str]] = []
        self.key_reads: list[list[tuple[str, str, str]]] = []

        async def row_reach(org: str, ns: str, role: Any) -> bool | None:
            return self.reach.get(ns, False)

        async def kind_namespaces(org: str, kind: str) -> tuple[str, ...]:
            return self.kinds.get(kind, ())

        async def alias_rows(
            org: str, keys: Sequence[int], readable: Sequence[str]
        ) -> list[entity_link_reads.AliasRow]:
            self.alias_reads.append(list(readable))
            return [a for a in self.aliases if a.alias_key in keys and a.namespace in readable]

        async def by_keys(
            org: str, refs: Sequence[tuple[str, str, str]], *, history_days: int
        ) -> list[EntityRecord]:
            self.key_reads.append(list(refs))
            return [r for r in self.records if (r.namespace, r.kind, r.key) in set(refs)]

        async def by_match_keys(
            org: str, namespaces: Sequence[str], kind: str, mks: Sequence[str], **kw: Any
        ) -> list[EntityRecord]:
            return [
                r
                for r in self.records
                if r.namespace in namespaces and r.kind == kind and set(mks) & set(r.match_keys)
            ][: kw["limit"]]

        monkeypatch.setattr(entity_read, "row_reach", row_reach)
        monkeypatch.setattr(entity_read, "kind_namespaces", kind_namespaces)
        monkeypatch.setattr(entity_read, "entity_alias_rows", alias_rows)
        monkeypatch.setattr(store, "by_keys", by_keys)
        monkeypatch.setattr(store, "by_match_keys", by_match_keys)

    def alias(self, ns: str, alias: str, target: str, reason: str) -> None:
        a = canonical(alias)
        self.aliases.append(
            entity_link_reads.AliasRow(key("acme", a), ns, a, target, target, reason)
        )


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    return World(monkeypatch)


async def test_an_address_resolves_by_its_key_a_declared_alias_or_a_lookup_alias(
    world: World,
) -> None:
    world.records += [_record("eng", "billing"), _record("eng", "search")]
    world.alias(
        "eng", "entity:service/payments", "entity:service/billing", AliasReason.EXTERNAL_KEY
    )
    world.alias("eng", "entity:service/SRCH", "entity:service/search", AliasReason.LOOKUP_FORM)
    got = await entity_read.resolve(
        "acme",
        [
            "entity:service/billing",
            "entity:service/payments",
            "entity:service/SRCH",
            "entity:service/nothing",
            "https://example.com/not-an-entity",
        ],
    )
    assert got == {
        "entity:service/billing": entity_read.Resolution(
            ("entity:service/billing",), "strong", "exact"
        ),
        "entity:service/payments": entity_read.Resolution(
            ("entity:service/billing",), "strong", "exact"
        ),
        "entity:service/SRCH": entity_read.Resolution(
            ("entity:service/search",), "strong", "verified"
        ),
        "entity:service/nothing": entity_read.UNRESOLVED,
    }


async def test_two_records_one_address_reaches_tie_as_leads(world: World) -> None:
    world.records += [_record("eng", "billing"), _record("ops", "billing-api")]
    world.alias(
        "ops", "entity:service/billing", "entity:service/billing-api", AliasReason.LOOKUP_FORM
    )
    got = await entity_read.resolve("acme", ["entity:service/billing"])
    assert got["entity:service/billing"] == entity_read.Resolution(
        ("entity:service/billing", "entity:service/billing-api"), "lead", "tied"
    )


async def test_a_namespace_the_caller_cannot_read_is_never_bound(world: World) -> None:
    world.records += [_record("secret", "billing")]
    world.alias("secret", "entity:service/pay", "entity:service/billing", AliasReason.EXTERNAL_KEY)
    got = await entity_read.resolve("acme", ["entity:service/billing", "entity:service/pay"])
    assert set(got.values()) == {entity_read.UNRESOLVED}
    assert world.alias_reads == [["eng", "ops"]]
    assert all(ns != "secret" for refs in world.key_reads for ns, _k, _key in refs)


async def test_a_grant_that_cannot_be_checked_is_left_out_and_noted(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    noted: list[tuple[str, str]] = []
    monkeypatch.setattr(degradations, "partial", lambda plane, what: noted.append((plane, what)))
    world.reach["ops"] = None
    world.records += [_record("ops", "billing")]
    got = await entity_read.resolve("acme", ["entity:service/billing"])
    assert got["entity:service/billing"] == entity_read.UNRESOLVED
    assert noted == [("identity", "entity_reach_unverified")]


async def test_a_resolve_past_its_bound_is_refused(world: World) -> None:
    with pytest.raises(ValueError):
        await entity_read.resolve("acme", ["entity:service/a"] * (entity_read.MAX_ADDRESSES + 1))


async def test_a_record_describes_itself_with_the_records_its_keys_join(world: World) -> None:
    world.records += [
        _record("eng", "billing", match=["ticket:aa"], seen=5),
        _record("eng", "billing-v2", match=["ticket:aa"]),
        _record("eng", "search", match=["ticket:bb"]),
        _record("ops", "billing", seen=1),
    ]
    view = await entity_read.describe("acme", "entity:service/billing")
    assert view is not None
    assert (view.namespace, view.joined) == ("eng", ("entity:service/billing-v2",))
    pinned = await entity_read.describe("acme", "entity:service/billing", namespace="ops")
    assert pinned is not None and (pinned.namespace, pinned.joined) == ("ops", ())
    assert await entity_read.describe("acme", "entity:service/billing", namespace="secret") is None
    assert await entity_read.describe("acme", "not an address") is None
    joined = await entity_read.joined("acme", ["entity:service/billing", "entity:service/x"])
    assert joined == {
        "entity:service/billing": ["entity:service/billing-v2"],
        "entity:service/x": [],
    }


async def test_the_alias_read_binds_the_readable_namespaces_and_live_entity_rows() -> None:
    ch = RecordingCH().on("FROM loom.address_aliases FINAL", [])
    await link_store.entity_aliases_by_key("acme", [3, 1, 3], ["ops", "eng"], ch=ch)  # type: ignore[arg-type]
    (stmt,) = ch.statements("FROM loom.address_aliases FINAL")
    assert stmt.params == {"org": "acme", "keys": [1, 3], "readable": ["eng", "ops"]}
    sql = " ".join(stmt.sql.split())
    assert "namespace IN {readable:Array(String)} AND removed = 0" in sql
    assert "startsWith(canonical_address, 'entity:')" in sql
    assert f"LIMIT {link_store.ENTITY_ALIASES_MAX}" in sql
    assert await link_store.entity_aliases_by_key("acme", [], ["eng"], ch=ch) == []  # type: ignore[arg-type]
    assert await link_store.entity_aliases_by_key("acme", [1], [], ch=ch) == []  # type: ignore[arg-type]
    assert len(ch.calls) == 1
