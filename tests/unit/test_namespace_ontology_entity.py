"""An entity kind is namespace data: `namespace.register_ontology` stores an entity type's
spec once every live replica runs the entity records migration, keeps it when a register
leaves it out, clears it on null, refuses it on another kind or with every refusal of the
spec checks, and the ontology snapshot serves it as the namespace's entity kinds."""

from __future__ import annotations

import json
import logging
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import context as auth_ctx
from server.auth import machines
from server.core.errors import OverloadedError, ValidationError
from server.identity.api.models_namespace_catalog import (
    NamespaceListOntologyInput,
    NamespaceRegisterOntologyInput,
)
from server.identity.app import namespace_ontology as onto
from server.memory.domain.entity_kinds import ENTITY_RECORDS_MIGRATION, EntitySpec
from tests.unit.ch_fake import RecordingCH
from tests.unit.test_namespace_ontology import T0, Ontology, RefRows

SPEC: dict[str, Any] = {
    "key_pattern": "[a-z][a-z0-9-]{1,62}",
    "names": ["title"],
    "match_keys": [{"name": "repo_url"}],
    "context": ["team"],
    "identity_attributes": ["tier"],
    "tie_rule": {"context": "team", "window_s": 0},
}


class EntityOntology(Ontology):
    """The ontology table, with the read of an entity kind's namespaces routed first."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.ch = RecordingCH()
        self.ch.on("AND entity_spec != ''", self._kind_namespaces)
        self.ch.on("AND name = {name:String}", self._entry)
        self.ch.on("leftUTF8(description", self._snapshot)
        self.ch.on("FROM loom.namespace_ontology FINAL", self._entries)
        self.ch.install(monkeypatch, "server.identity.app.namespace_ontology")

    def _kind_namespaces(self, _sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        names = sorted(
            r["namespace"]
            for r in self.final()
            if r["org"] == params["org"]
            and (r["kind"], r["name"], r["status"]) == ("entity_type", params["kind"], "accepted")
            and r["entity_spec"]
        )
        return [{"namespace": n} for n in names[: params["limit"]]]


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> EntityOntology:
    onto._ontology_cache.clear()
    onto._kind_namespaces.clear()
    return EntityOntology(monkeypatch)


@pytest.fixture
def fleet(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    asked: list[int] = []

    async def fleet_at(_ch: Any, migration: int) -> bool:
        asked.append(migration)
        return True

    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    return asked


@pytest.fixture(autouse=True)
def clock(monkeypatch: pytest.MonkeyPatch) -> list[datetime]:
    now = [T0]
    monkeypatch.setattr(onto, "naive_utc_now_seconds", lambda: now[0])
    return now


@pytest.fixture(autouse=True)
def ref_rows(monkeypatch: pytest.MonkeyPatch) -> RefRows:
    return RefRows(monkeypatch)


@pytest.fixture(autouse=True)
def admin(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        auth_ctx, "current_auth", lambda: SimpleNamespace(subject="admin@example.com")
    )


def _register(namespace: str = "eng", **fields: Any) -> Any:
    body = {"org": "acme", "namespace": namespace, "kind": "entity_type", **fields}
    return onto.handle_namespace_register_ontology(NamespaceRegisterOntologyInput(**body))


async def test_a_spec_is_stored_after_the_fleet_gate_and_served_as_an_entity_kind(
    table: EntityOntology, fleet: list[int]
) -> None:
    await _register(name="service", entity=SPEC)
    assert ENTITY_RECORDS_MIGRATION in fleet
    (row,) = table.final()
    assert json.loads(row["entity_spec"]) == EntitySpec(**SPEC).model_dump(mode="json")
    spec = await onto.entity_kind("acme", "eng", "service")
    assert spec == EntitySpec(**SPEC)
    assert await onto.entity_kind("acme", "eng", "team") is None
    listed = await onto.handle_namespace_list_ontology(
        NamespaceListOntologyInput(org="acme", namespace="eng", kind="entity_type")
    )
    (entry,) = [e for e in listed.entries if e.name == "service"]
    assert entry.entity == EntitySpec(**SPEC)


async def test_a_register_without_the_field_keeps_the_spec_and_null_clears_it(
    table: EntityOntology, fleet: list[int], clock: list[datetime]
) -> None:
    await _register(name="service", entity=SPEC)
    stored = table.final()[0]["entity_spec"]
    clock[0] = T0.replace(minute=1)
    await _register(name="service", description="A deployable service.")
    assert table.final()[0]["entity_spec"] == stored
    clock[0] = T0.replace(minute=2)
    await _register(name="service", entity=None)
    assert table.final()[0]["entity_spec"] == ""
    onto._ontology_cache.clear()
    assert await onto.entity_kind("acme", "eng", "service") is None


async def test_a_spec_waits_for_the_fleet_and_a_register_without_one_is_served(
    table: EntityOntology, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def behind(_ch: Any, migration: int) -> bool:
        return migration != ENTITY_RECORDS_MIGRATION

    monkeypatch.setattr(machines, "fleet_at", behind)
    with pytest.raises(OverloadedError) as waiting:
        await _register(name="service", entity=SPEC)
    assert waiting.value.extra["reason"] == "rollout_incomplete"
    assert waiting.value.extra["retry_after_s"] == 30
    assert table.ch.inserted("namespace_ontology") == []
    out = await _register(name="service")
    assert out.registered and table.final()[0]["entity_spec"] == ""


async def test_a_spec_on_a_relation_is_refused_before_the_fleet_is_asked(
    table: EntityOntology, fleet: list[int]
) -> None:
    with pytest.raises(ValidationError) as refused:
        await _register(kind="relation_verb", name="owns", entity=SPEC)
    assert (refused.value.extra["reason"], refused.value.extra["field"]) == (
        "field_not_allowed",
        "entity",
    )
    assert table.ch.inserted("namespace_ontology") == [] and fleet == []


async def test_a_kind_name_no_address_can_hold_is_refused(
    table: EntityOntology, fleet: list[int]
) -> None:
    with pytest.raises(ValidationError) as refused:
        await _register(name="Web Service", entity=SPEC)
    assert (refused.value.extra["reason"], refused.value.extra["field"]) == (
        "kind_name_invalid",
        "name",
    )
    assert table.ch.inserted("namespace_ontology") == []


async def test_every_refusal_of_a_spec_is_answered_at_once(
    table: EntityOntology, fleet: list[int]
) -> None:
    bad = {
        "key_pattern": "(?<=x)y",
        "names": ["title", "title"],
        "match_keys": [{"name": "owner_email", "contact": True}],
        "identity_attributes": ["owner_email"],
        "tie_rule": {"context": "region"},
    }
    with pytest.raises(ValidationError) as refused:
        await _register(name="service", entity=bad)
    reasons = [(r["field"], r["reason"]) for r in refused.value.extra["refusals"]]
    assert reasons[0] == ("entity.key_pattern", "key_pattern_invalid")
    assert refused.value.extra["reason"] == "key_pattern_invalid"
    assert {r for _f, r in reasons} >= {
        "duplicate_name",
        "contact_attribute",
        "contact_needs_person_kind",
        "tie_context_undeclared",
    }
    assert table.ch.inserted("namespace_ontology") == [] and fleet == []


async def test_a_spec_this_build_cannot_read_leaves_its_kind_out(
    table: EntityOntology, fleet: list[int], caplog: pytest.LogCaptureFixture
) -> None:
    await _register(name="service", entity=SPEC)
    await _register(name="host", entity=SPEC)
    rows = table.ch.inserted("namespace_ontology")
    rows[-1]["entity_spec"] = json.dumps({"key_pattern": 7})
    onto._ontology_cache.clear()
    with caplog.at_level(logging.WARNING, logger=onto.log.name):
        kinds = await onto.load_entity_kinds("acme", "eng")
    assert set(kinds) == {"service"}
    assert "host" in caplog.text


async def test_the_namespaces_of_a_kind_are_cached_and_a_register_drops_them(
    table: EntityOntology, fleet: list[int], clock: list[datetime]
) -> None:
    await _register(name="service", entity=SPEC)
    assert await onto.kind_namespaces("acme", "service") == ("eng",)
    await _register(namespace="ops", name="service", entity=SPEC)
    assert await onto.kind_namespaces("acme", "service") == ("eng", "ops")
    reads = len(table.ch.statements("AND entity_spec != ''"))
    assert await onto.kind_namespaces("acme", "service") == ("eng", "ops")
    assert len(table.ch.statements("AND entity_spec != ''")) == reads


def test_the_audit_keeps_a_digest_of_the_spec_never_its_patterns() -> None:
    spec = EntitySpec(**SPEC).model_dump(mode="json")
    term = NamespaceRegisterOntologyInput(
        org="acme", namespace="eng", kind="entity_type", name="service"
    )
    subject = onto.register_audit_subject(
        term, {"previous": {"status": "accepted"}, "entry": {"status": "accepted", "entity": spec}}
    )
    assert subject["before"]["entity_sha256"] == ""
    assert len(subject["after"]["entity_sha256"]) == 64
    assert SPEC["key_pattern"] not in json.dumps(subject)
