"""Entity kinds and the records of a kind, pure: the spec checks, a stored spec read back,
the record a write stores (no contact in clear, only declared attributes, match values
as keyed hashes with lookup aliases), the digest that decides whether a record changed,
the tie rule, and the refusal of an entity address where only names are decided."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.core import keyed_hash
from server.core.errors import ValidationError
from server.erasure.domain.person_hash import person_hash
from server.memory.domain import entity_kinds as ek
from server.memory.domain.entity_kinds import EntityRecord, EntitySpec, RecordRefused

SERVICE = EntitySpec(
    key_pattern="[a-z][a-z0-9-]{1,62}",
    names=["title"],
    match_keys=[{"name": "repo_url"}, {"name": "ticket"}],  # type: ignore[list-item]
    context=["team"],
    identity_attributes=["tier"],
    tie_rule={"context": "team", "window_s": 600},  # type: ignore[arg-type]
)
PERSON = EntitySpec(
    key_pattern=".+",
    match_keys=[{"name": "email", "contact": True}],  # type: ignore[list-item]
    person=True,
)


@pytest.fixture(autouse=True)
def entity_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(keyed_hash, "_entity_key", b"k" * keyed_hash.ENTITY_KEY_BYTES)


def _reasons(spec: dict[str, Any]) -> list[tuple[str, str]]:
    return [(r.field, r.reason) for r in ek.validate_spec(EntitySpec(**spec))]


def test_a_valid_spec_has_no_refusal() -> None:
    assert ek.validate_spec(SERVICE) == []
    assert ek.validate_spec(PERSON) == []


@pytest.mark.parametrize(
    ("spec", "refusal"),
    [
        ({"key_pattern": "a(?=b)"}, ("entity.key_pattern", "key_pattern_invalid")),
        ({"key_pattern": ".+", "names": ["Title"]}, ("entity.names[0]", "field_name_invalid")),
        (
            {"key_pattern": ".+", "names": ["title"], "context": ["title"]},
            ("entity.context[0]", "duplicate_name"),
        ),
        (
            {
                "key_pattern": ".+",
                "person": True,
                "match_keys": [{"name": "email", "contact": True}],
                "identity_attributes": ["email"],
            },
            ("entity.match_keys[0]", "contact_attribute"),
        ),
        (
            {"key_pattern": ".+", "match_keys": [{"name": "email", "contact": True}]},
            ("entity.match_keys[0]", "contact_needs_person_kind"),
        ),
        (
            {"key_pattern": ".+", "tie_rule": {"context": "team"}},
            ("entity.tie_rule.context", "tie_context_undeclared"),
        ),
        ({"key_pattern": ".+", "person": True}, ("entity.person", "person_needs_contact_key")),
    ],
)
def test_each_spec_refusal_names_its_field(spec: dict[str, Any], refusal: tuple[str, str]) -> None:
    assert refusal in _reasons(spec)


def test_a_key_pattern_refusal_quotes_the_engine_reason() -> None:
    (refusal,) = ek.validate_spec(EntitySpec(key_pattern="(?<=x)y"))
    assert refusal.message.startswith("key_pattern is not a valid RE2 pattern")


def test_a_stored_spec_reads_back_and_ignores_a_later_field() -> None:
    raw = json.loads(SERVICE.model_dump_json())
    assert ek.stored_spec(json.dumps(raw)) == SERVICE
    assert ek.stored_spec(json.dumps(raw | {"added_later": [1]})) == SERVICE
    assert ek.stored_spec("") is None
    assert ek.stored_spec("[1]") is None
    assert ek.stored_spec("{not json") is None
    assert ek.stored_spec(json.dumps({"key_pattern": 7})) is None


def test_a_record_keeps_declared_values_and_hashes_its_match_values() -> None:
    r = ek.record_input(
        "acme",
        "service",
        SERVICE,
        key=" billing ",
        names=["Billing", "Billing", "ops@example.com"],
        aliases=["entity:service/payments"],
        match_values={"repo_url": ["https://git.example.com/acme/billing"], "ticket": ["BILL\t7"]},
        attributes={"team": "payments", "tier": "1"},
        partition="eu",
    )
    assert r.key == "billing"
    assert r.names == ("Billing",)
    assert r.aliases == ("entity:service/payments",)
    assert r.attributes == (("team", "payments"), ("tier", "1"))
    assert r.dropped == {"contact": 1, "address_invalid": 1}
    assert sorted(r.match_keys) == sorted(
        [
            keyed_hash.match_key("acme", "repo_url", "https://git.example.com/acme/billing"),
            keyed_hash.match_key("acme", "ticket", "BILL\t7"),
        ]
    )
    # A value an address can hold becomes the lookup alias of its address; a tab cannot.
    assert r.lookup_aliases == ("entity:service/https://git.example.com/acme/billing",)
    assert "BILL" not in "".join(r.match_keys) and "example" not in "".join(r.match_keys)
    assert r.name_keys and r.person_keys == ()


def test_a_match_value_hashes_alike_whatever_its_case() -> None:
    a = keyed_hash.match_key("acme", "ticket", " BILL ")
    assert a == keyed_hash.match_key("acme", "ticket", "bill")
    assert a != keyed_hash.match_key("other", "ticket", "bill")
    assert a.startswith("ticket:") and len(a) == len("ticket:") + 64


def test_a_contact_value_is_kept_only_as_its_person_key() -> None:
    r = ek.record_input(
        "acme", "person", PERSON, key="ada", match_values={"email": ["Ada@Example.com"]}
    )
    h = person_hash("acme", "email", "Ada@Example.com")
    assert r.keep_out_hashes == (h,)
    assert r.person_keys == (keyed_hash.person_key(h),)
    assert r.match_keys == (keyed_hash.contact_match_key("email", h),)
    assert r.lookup_aliases == ()
    assert "example.com" not in json.dumps([r.match_keys, r.person_keys, r.attributes])


@pytest.mark.parametrize(
    ("fields", "refusal"),
    [
        ({"key": ""}, ("key_invalid", "key")),
        ({"key": "Billing"}, ("key_invalid", "key")),
        ({"key": "ops@example.com"}, ("contact_in_clear", "key")),
        ({"partition": "x" * 129}, ("limit", "partition")),
        ({"partition": "ops@example.com"}, ("contact_in_clear", "partition")),
        ({"attributes": {"owner": "x"}}, ("attribute_undeclared", "attributes.owner")),
        ({"attributes": {"tier": "ops@example.com"}}, ("contact_in_clear", "attributes.tier")),
        ({"match_values": {"sku": ["1"]}}, ("match_key_undeclared", "match_values.sku")),
        ({"names": ["n"] * 17}, ("limit", "names")),
        ({"aliases": ["entity:host/a"]}, ("alias_invalid", "aliases")),
    ],
)
def test_a_record_outside_the_spec_is_refused(
    fields: dict[str, Any], refusal: tuple[str, str]
) -> None:
    with pytest.raises(RecordRefused) as refused:
        ek.record_input("acme", "service", SERVICE, **({"key": "billing"} | fields))
    assert (refused.value.reason, refused.value.field) == refusal


def test_the_digest_moves_with_identity_content_only() -> None:
    def record(**fields: Any) -> ek.RecordInput:
        return ek.record_input("acme", "service", SERVICE, key="billing", **fields)

    base = ek.digest(record(names=["Billing"]))
    assert base == ek.digest(record(names=["Billing", "ops@example.com"]))
    assert base != ek.digest(record(names=["Billing v2"]))
    assert base != ek.digest(record(names=["Billing"], attributes={"tier": "2"}))
    # A value changed only in case keeps its match key but not its lookup alias.
    one = record(match_values={"ticket": ["BILL"]})
    two = record(match_values={"ticket": ["bill"]})
    assert one.match_keys == two.match_keys and ek.digest(one) != ek.digest(two)
    assert len(base) == 16


def _record(key: str, *, team: str = "", seen: int = 0) -> EntityRecord:
    t = datetime(2026, 5, 1) + timedelta(seconds=seen)
    return EntityRecord(
        namespace="eng",
        kind="service",
        key=key,
        origin="catalog:repos/list",
        partition="",
        names=(),
        name_keys=(),
        aliases=(),
        match_keys=(),
        attributes={"team": team} if team else {},
        state="live",
        retired_at=None,
        first_seen=t,
        last_seen=t,
        version=1,
    )


def test_a_tie_is_broken_by_context_then_by_recency() -> None:
    a, b = _record("a", team="payments", seen=0), _record("b", team="search", seen=10)
    assert ek.tie_break([a, b], SERVICE, {"team": "search"}).chosen == b
    assert ek.tie_break([a, b], SERVICE, {"team": "search"}).rule == "context:team"
    old, new = _record("a", seen=0), _record("b", seen=601)
    assert ek.tie_break([old, new], SERVICE, {}).chosen == new
    close = _record("c", seen=600)
    assert ek.tie_break([old, close], SERVICE, {}).chosen is None


def test_an_address_round_trips_and_a_foreign_one_is_none() -> None:
    assert ek.address_of("service", "billing") == "entity:service/billing"
    ref = ek.parse_address("entity:service/billing")
    assert ref is not None and (ref.kind, ref.key) == ("service", "billing")
    assert ek.parse_address("https://example.com/x") is None
    assert ek.parse_address("entity:/billing") is None


@pytest.mark.parametrize("value", ["entity:service/billing", " ENTITY:service/x"])
def test_an_entity_address_where_names_are_decided_is_refused(value: str) -> None:
    with pytest.raises(ValidationError) as refused:
        ek.refuse_entity_addresses(entity="billing", other=value)
    assert refused.value.extra == {"reason": "entity_address_unsupported", "field": "other"}
    ek.refuse_entity_addresses(entity="billing service", other=None)
