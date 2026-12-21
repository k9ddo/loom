"""Entity record statements and writes: every read takes FINAL and one history window
text, the owners read decides, the row builder fills every column; a write waits for the
fleet and the link writers, refuses what no record of the kind can be, refuses a key
another origin owns live, stores only new or changed records with their aliases first,
and keeps a record's first sighting."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

import pytest

from server.auth import machines
from server.core import keyed_hash
from server.core.errors import OverloadedError, ValidationError
from server.knowledge.app import item_links_write
from server.knowledge.domain.item_links import AliasAssertion, AliasReason
from server.memory.app import entity_key
from server.memory.app import entity_records as app
from server.memory.domain import entity_kinds as ek
from server.memory.domain.entity_kinds import ENTITY_RECORDS_MIGRATION, EntitySpec
from server.memory.store import entity_records as store
from tests.unit.ch_fake import RecordingCH

T0 = datetime(2026, 5, 1, 12, 0, 0)
SERVICE = EntitySpec(
    key_pattern="[a-z][a-z0-9-]{1,62}",
    names=["title"],
    match_keys=[{"name": "ticket"}],  # type: ignore[list-item]
    identity_attributes=["tier"],
)
ORIGIN = "catalog:repos/list"


@pytest.fixture(autouse=True)
def entity_hash_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(keyed_hash, "_entity_key", b"k" * keyed_hash.ENTITY_KEY_BYTES)


def _record(key: str, **fields: Any) -> ek.RecordInput:
    return ek.record_input("acme", "service", SERVICE, key=key, **fields)


# ---- statements ----


def test_the_row_builder_fills_every_column() -> None:
    row = store.record_row(
        "acme",
        "eng",
        "service",
        ORIGIN,
        _record("billing", names=["Billing"], match_values={"ticket": ["BILL"]}),
        actor="sa:catalog",
        source_class="external",
        first_seen=T0,
        now=T0,
        version=7,
        digest="d",
    )
    assert tuple(row) == store.COLUMNS
    assert (row["user_id"], row["session_id"], row["agent"]) == ("-", "-", "-")
    assert row["state"] == "live" and row["retired_at"] is None


async def test_the_owners_read_decides_in_order_on_the_sort_key() -> None:
    ch = RecordingCH().on(
        "SELECT key, origin",
        [
            {
                "key": "billing",
                "origin": ORIGIN,
                "state": "live",
                "digest": "d",
                "first_seen": T0,
                "version": 3,
            }
        ],
    )
    got = await store.owners("acme", "eng", "service", ["billing", "billing"], ch=ch)  # type: ignore[arg-type]
    assert got == {"billing": store.Owner(ORIGIN, "live", "d", T0, 3)}
    (stmt,) = ch.statements("SELECT key, origin")
    assert "FROM loom.entity_records FINAL" in stmt.sql
    assert stmt.params == {"org": "acme", "ns": "eng", "kind": "service", "keys": ["billing"]}


async def test_every_served_read_applies_the_history_window() -> None:
    ch = RecordingCH().on("FROM loom.entity_records FINAL", [])
    await store.by_keys("acme", [("eng", "service", "billing")], history_days=30, ch=ch)  # type: ignore[arg-type]
    await store.by_match_keys(
        "acme",
        ["eng"],
        "service",
        ["ticket:ab"],
        history_days=30,
        limit=9,
        ch=ch,  # type: ignore[arg-type]
    )
    by_keys, by_match = ch.statements("FROM loom.entity_records FINAL")
    for stmt in (by_keys, by_match):
        assert store.LIVE_WINDOW in stmt.sql and stmt.params["history_days"] == 30
    assert "(namespace, kind, key) IN" in by_keys.sql
    assert f"LIMIT {store.BY_KEYS_LIMIT}" in by_keys.sql
    assert "hasAny(match_keys, {mks:Array(String)})" in by_match.sql
    assert by_match.params["limit"] == 9


async def test_a_read_with_nothing_to_find_sends_no_statement() -> None:
    ch = RecordingCH()
    assert await store.by_keys("acme", [], history_days=30, ch=ch) == []  # type: ignore[arg-type]
    assert (
        await store.by_match_keys("acme", [], "service", ["k"], history_days=1, limit=1, ch=ch)
        == []
    )  # type: ignore[arg-type]
    assert ch.calls == []


# ---- writes ----


class Records:
    """loom.entity_records as the writer sees it: the newest row per key, and every alias
    assertion and insert in order."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.events: list[tuple[str, Any]] = []
        self.fleet = True
        self.links = True
        self.kinds: dict[str, EntitySpec] = {"service": SERVICE}
        self.ensured = 0
        self.sources: list[str] = []

        async def fleet_at_cached(migration: int) -> bool:
            assert migration == ENTITY_RECORDS_MIGRATION
            return self.fleet

        async def links_open() -> bool:
            return self.links

        async def ensure() -> None:
            self.ensured += 1

        async def entity_kind(org: str, ns: str, kind: str) -> EntitySpec | None:
            return self.kinds.get(kind)

        async def owners(
            org: str, ns: str, kind: str, keys: Sequence[str], **_: Any
        ) -> dict[str, store.Owner]:
            return {
                k: store.Owner(r["origin"], r["state"], r["digest"], r["first_seen"], r["version"])
                for k, r in self.rows.items()
                if k in keys
            }

        async def insert(rows: Sequence[dict[str, Any]], **_: Any) -> None:
            self.events.append(("insert", [r["key"] for r in rows]))
            for r in rows:
                self.rows[r["key"]] = r

        async def assert_aliases(
            org: str,
            ns: str,
            owned: Mapping[str, Sequence[AliasAssertion]],
            **kw: Any,
        ) -> dict[str, Any]:
            self.events.append(("aliases", dict(owned)))
            self.sources.append(kw["source_name"])
            assert kw["reasons"] == {AliasReason.EXTERNAL_KEY, AliasReason.LOOKUP_FORM}
            return {}

        monkeypatch.setattr(machines, "fleet_at_cached", fleet_at_cached)
        monkeypatch.setattr(item_links_write, "links_open", links_open)
        monkeypatch.setattr(item_links_write, "assert_aliases", assert_aliases)
        monkeypatch.setattr(entity_key, "ensure", ensure)
        monkeypatch.setattr(app, "entity_kind", entity_kind)
        monkeypatch.setattr(store, "owners", owners)
        monkeypatch.setattr(store, "insert", insert)

    def put(
        self,
        rows: Sequence[ek.RecordInput],
        *,
        origin: str = ORIGIN,
        ns: str = "eng",
        kind: str = "service",
    ) -> Any:
        return app.put_records(
            "acme", ns, kind, origin, rows, actor="sa:catalog", source_class="external"
        )


@pytest.fixture
def records(monkeypatch: pytest.MonkeyPatch) -> Records:
    return Records(monkeypatch)


@pytest.mark.parametrize("closed", ["fleet", "links"])
async def test_a_write_waits_for_the_fleet_and_the_link_writers(
    records: Records, closed: str
) -> None:
    setattr(records, closed, False)
    with pytest.raises(OverloadedError) as waiting:
        await records.put([_record("billing")])
    assert waiting.value.extra == {"retry_after_s": 30, "reason": "rollout_incomplete"}
    assert records.events == [] and records.ensured == 0


@pytest.mark.parametrize(
    ("call", "reason"),
    [
        ({"ns": "acl-0123456789abcdef01234567"}, "namespace_kind"),
        ({"ns": "crs-0123456789abcdef01234567"}, "namespace_kind"),
        ({"kind": "host"}, "kind_unknown"),
        ({"kind": "person"}, "kind_needs_person_erasure"),
        ({"origin": "manual"}, "origin_invalid"),
    ],
)
async def test_a_write_no_record_of_the_kind_can_take_is_refused(
    records: Records, call: dict[str, Any], reason: str
) -> None:
    records.kinds["person"] = EntitySpec(
        key_pattern=".+",
        match_keys=[{"name": "email", "contact": True}],  # type: ignore[list-item]
        person=True,
    )
    with pytest.raises(ValidationError) as refused:
        await records.put([_record("billing")], **call)
    assert refused.value.extra["reason"] == reason
    assert records.events == []


async def test_a_write_past_the_row_limit_is_refused(
    records: Records, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(app, "PUT_ROWS_MAX", 1)
    with pytest.raises(ValidationError) as refused:
        await records.put([_record("billing"), _record("search")])
    assert refused.value.extra["reason"] == "limit"


async def test_new_records_are_written_with_their_aliases_first(records: Records) -> None:
    out = await records.put(
        [
            _record(
                "billing", aliases=["entity:service/payments"], match_values={"ticket": ["BILL"]}
            ),
            _record("search"),
        ]
    )
    assert (out.written, out.unchanged, out.refused) == (2, 0, {})
    (kind, owned), insert = records.events
    assert kind == "aliases" and insert == ("insert", ["billing", "search"])
    assert records.sources == [ORIGIN] and records.ensured == 1
    assert owned["entity:service/billing"] == [
        AliasAssertion(
            "entity:service/payments", "entity:service/billing", AliasReason.EXTERNAL_KEY
        ),
        AliasAssertion("entity:service/BILL", "entity:service/billing", AliasReason.LOOKUP_FORM),
    ]
    assert owned["entity:service/search"] == []
    row = records.rows["billing"]
    assert (row["origin"], row["actor"], row["source_class"]) == (ORIGIN, "sa:catalog", "external")
    assert row["first_seen"] == row["last_seen"]


async def test_an_unchanged_record_is_left_and_a_changed_one_keeps_its_first_sighting(
    records: Records,
) -> None:
    await records.put([_record("billing", names=["Billing"])])
    first = dict(records.rows["billing"])
    records.events.clear()
    out = await records.put([_record("billing", names=["Billing"])])
    assert (out.written, out.unchanged) == (0, 1) and records.events == []
    out = await records.put([_record("billing", names=["Billing v2"])])
    assert out.written == 1
    row = records.rows["billing"]
    assert row["first_seen"] == first["first_seen"]
    assert row["version"] > first["version"] and row["digest"] != first["digest"]


async def test_a_key_another_origin_owns_live_is_refused_and_a_retired_one_taken_over(
    records: Records,
) -> None:
    await records.put([_record("billing"), _record("search")], origin="stream:directory")
    records.rows["search"] = records.rows["search"] | {"state": "retired"}
    out = await records.put([_record("billing"), _record("search")])
    assert out.refused_foreign_origin == ("billing",)
    assert out.refused == {"foreign_origin": 1}
    assert out.written == 1 and records.rows["search"]["origin"] == ORIGIN
    assert records.rows["billing"]["origin"] == "stream:directory"


async def test_a_key_given_twice_in_one_write_is_counted_once(records: Records) -> None:
    out = await records.put([_record("billing"), _record("billing", names=["Other"])])
    assert out.written == 1 and out.refused == {"duplicate_key": 1}
    assert records.rows["billing"]["names"] == []


async def test_a_large_write_asserts_and_inserts_chunk_by_chunk(
    records: Records, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(app, "CHUNK_RECORDS", 2)
    await records.put([_record(k) for k in ("aa", "bb", "cc")])
    assert [kind for kind, _ in records.events] == ["aliases", "insert", "aliases", "insert"]


async def test_values_holding_a_contact_are_dropped_and_counted(records: Records) -> None:
    out = await records.put(
        [_record("billing", names=["ops@example.com"], match_values={"ticket": ["a@example.com"]})]
    )
    assert out.dropped == {"contact": 2}
    assert "example.com" not in repr(records.rows["billing"])
