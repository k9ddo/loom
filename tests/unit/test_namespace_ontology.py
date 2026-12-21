"""namespace.register_ontology and namespace.list_ontology over the relation registry:
the relation fields wait for the fleet, keep their stored values when left out, pass the
registry's checks and limits, reach `load_relations` at once, and are audited before and
after; the list merges the seed under the namespace's entries and serves each code ref
with the state of its live row, and a register hands its rows to the refs writer when
its refs or its acceptance changed."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import authz, machines
from server.auth import context as auth_ctx
from server.core.ch import sequential_reads_active
from server.core.errors import OverloadedError, ValidationError
from server.identity.api.models_namespace_catalog import (
    NamespaceListOntologyInput,
    NamespaceRegisterOntologyInput,
)
from server.identity.app import code_refs, ontology_refs
from server.identity.app import namespace_ontology as onto
from server.identity.domain import relations
from server.identity.domain.vocabulary import (
    CODE_REFS_MIGRATION,
    DESCRIPTION_CHARS,
    VOCABULARY_MIGRATION,
)
from server.identity.store import ontology as store
from server.operations.base import Role
from server.settings import settings
from tests.unit.ch_fake import RecordingCH
from tests.unit.ontology_refs_fake import RefsTable
from tests.unit.ontology_refs_fake import row as ref_row
from tests.unit.test_cli_curator import _wired
from tests.unit.test_cli_ontology import REGISTER
from tests.unit.test_cli_ontology import Server as CliServer
from tests.unit.test_cli_ontology import _run as _cli

_KEY = ("org", "namespace", "kind", "name")
T0 = datetime(2026, 5, 1, 12, 0, 0)


class Ontology:
    """loom.namespace_ontology over RecordingCH: each key answers its newest
    `updated_at`, the later insert on a tie, as FINAL does."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.ch = RecordingCH()
        self.ch.on("AND name = {name:String}", self._entry)
        self.ch.on("leftUTF8(description", self._snapshot)
        self.ch.on("FROM loom.namespace_ontology FINAL", self._entries)
        self.ch.install(monkeypatch, "server.identity.app.namespace_ontology")

    def final(self) -> list[dict[str, Any]]:
        newest: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in self.ch.inserted("namespace_ontology"):
            key = tuple(row[k] for k in _KEY)
            if key not in newest or row["updated_at"] >= newest[key]["updated_at"]:
                newest[key] = row
        return sorted(newest.values(), key=lambda r: (r["kind"], r["name"]))

    def _scoped(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            r for r in self.final() if (r["org"], r["namespace"]) == (params["org"], params["ns"])
        ]

    def _entry(self, _sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            r
            for r in self._scoped(params)
            if (r["kind"], r["name"]) == (params["kind"], params["name"])
        ]

    def _snapshot(self, _sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            r
            | {
                "description": r["description"][: params["chars"]]
                if r["kind"] == "entity_type"
                else ""
            }
            for r in self._scoped(params)
            if r["status"] == "accepted" or r["kind"] == "relation_verb"
        ]

    def _entries(self, _sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            r
            for r in self._scoped(params)
            if params.get("kind", r["kind"]) == r["kind"]
            and (r["kind"] == "relation_verb" or params.get("status", r["status"]) == r["status"])
        ]


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> Ontology:
    onto._ontology_cache.clear()
    return Ontology(monkeypatch)


@pytest.fixture
def fleet(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The migrations the gates were asked about, cached or not; every live replica runs
    this build."""
    asked: list[int] = []

    async def fleet_at(_ch: Any, migration: int) -> bool:
        asked.append(migration)
        return True

    async def fleet_at_cached(migration: int) -> bool:
        return await fleet_at(None, migration)

    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    monkeypatch.setattr(machines, "fleet_at_cached", fleet_at_cached)
    return asked


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[datetime]:
    now = [T0]
    monkeypatch.setattr(onto, "naive_utc_now_seconds", lambda: now[0])
    return now


class RefRows(RefsTable):
    """loom.ontology_code_refs as the registry's handlers read it, no row until a test
    puts one, and each call of the refs writer a register makes: the entry, the refs it
    resolved and the code namespaces it names."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        super().__init__(monkeypatch)
        self.writes: list[tuple[str, list[str], list[str]]] = []
        monkeypatch.setattr(ontology_refs, "write_entry_rows", self._write)

    async def _write(
        self, org: str, ns: str, kind: str, name: str, *, resolved: Any, affected: Any, **_: Any
    ) -> None:
        assert (org, ns) == ("acme", "eng")
        self.writes.append((f"{kind}/{name}", [r.stored for r in resolved], sorted(affected)))


@pytest.fixture(autouse=True)
def ref_rows(monkeypatch: pytest.MonkeyPatch) -> RefRows:
    return RefRows(monkeypatch)


@pytest.fixture(autouse=True)
def admin(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        auth_ctx, "current_auth", lambda: SimpleNamespace(subject="admin@example.com")
    )


def _register(**fields: Any) -> Any:
    body = {"org": "acme", "namespace": "eng", "kind": "relation_verb", **fields}
    return onto.handle_namespace_register_ontology(NamespaceRegisterOntologyInput(**body))


async def _list(**fields: Any) -> list[Any]:
    body = {"org": "acme", "namespace": "eng", **fields}
    return (await onto.handle_namespace_list_ontology(NamespaceListOntologyInput(**body))).entries


async def test_a_relation_field_on_another_kind_is_refused(
    table: Ontology, fleet: list[int]
) -> None:
    with pytest.raises(ValidationError) as refused:
        await _register(kind="entity_type", name="service", inverse="x")
    assert refused.value.extra["reason"] == "relation_fields_on_kind"
    assert table.ch.inserted("namespace_ontology") == [] and fleet == []


async def test_before_the_fleet_runs_the_registry_a_relation_field_waits(
    table: Ontology, clock: list[datetime], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def behind(_ch: Any, migration: int) -> bool:
        assert migration == relations.RELATION_REGISTRY_MIGRATION
        return False

    monkeypatch.setattr(machines, "fleet_at", behind)
    with pytest.raises(OverloadedError) as waiting:
        await _register(name="fixes", inverse="fixed_by")
    assert (waiting.value.status_code, waiting.value.message) == (503, machines.ROLLOUT_INCOMPLETE)
    assert waiting.value.extra["retry_after_s"] == 30
    assert waiting.value.extra["reason"] == "rollout_incomplete"
    assert table.ch.inserted("namespace_ontology") == []
    # A registration without relation fields is still served.
    out = await _register(kind="entity_type", name="service")
    assert out.registered and len(table.final()) == 1


async def test_a_registration_stores_every_relation_field(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    out = await _register(
        name="fixes",
        description="A change resolves an issue.",
        inverse="fixed_by",
        direction="item:change->item:issue",
        authority_class="strong",
        from_types=["item:change", "item:change"],
        to_types=["item:issue"],
        attributes=[{"name": "sev", "type": "enum", "enum": ["low", "high"], "required": True}],
        aliases=["closes"],
    )
    assert fleet == [relations.RELATION_REGISTRY_MIGRATION]
    [row] = table.ch.inserted("namespace_ontology")
    assert row == {
        "org": "acme",
        "namespace": "eng",
        "kind": "relation_verb",
        "name": "fixes",
        "status": "accepted",
        "description": "A change resolves an issue.",
        "cardinality": "",
        "created_by": "admin@example.com",
        "created_at": T0,
        "updated_at": T0,
        "inverse": "fixed_by",
        "direction": "item:change->item:issue",
        "authority_class": "strong",
        "from_types": ["item:change"],
        "to_types": ["item:issue"],
        "attributes": '[{"name":"sev","type":"enum","enum":["low","high"],"required":true}]',
        "aliases": ["closes"],
        "usage_notes": "",
        "code_refs": [],
        "transitive": 0,
        "ever_accepted": 1,
        "entity_spec": "",
    }
    assert out.previous is not None and out.previous.origin == "seed"
    assert (out.previous.inverse, out.previous.created_by) == ("fixed_by", "")
    assert out.entry is not None
    assert out.entry.origin == "namespace" and out.entry.aliases == ["closes"]
    assert out.entry.attributes[0].model_dump() == {
        "name": "sev",
        "type": "enum",
        "enum": ["low", "high"],
        "required": True,
    }


async def test_fields_left_out_keep_their_stored_values(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _register(
        name="closes", inverse="closed_by", from_types=["item:change"], aliases=["shuts"]
    )
    clock[0] = T0 + timedelta(minutes=5)
    out = await _register(name="closes", description="now described")
    [row] = table.final()
    assert (row["inverse"], row["from_types"], row["aliases"]) == (
        "closed_by",
        ["item:change"],
        ["shuts"],
    )
    assert (row["description"], row["created_at"], row["updated_at"]) == (
        "now described",
        T0,
        T0 + timedelta(minutes=5),
    )
    assert out.previous is not None and out.previous.description == ""
    assert fleet == [relations.RELATION_REGISTRY_MIGRATION]  # the second call sent none


async def test_a_relation_field_on_a_seed_name_copies_the_seeds_other_fields(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _register(name="fixes", direction="item:change->item:issue")
    [row] = table.final()
    assert (row["inverse"], row["direction"], row["from_types"], row["to_types"]) == (
        "fixed_by",
        "item:change->item:issue",
        ["item"],
        ["item"],
    )
    # Without one, an entry of a seed name stays at the defaults and follows the seed.
    await _register(name="mentions", description="ours")
    [mentions] = [r for r in table.final() if r["name"] == "mentions"]
    assert (mentions["authority_class"], mentions["from_types"]) == ("", [])
    # Every field sent at its default follows the seed again.
    defaults = {"inverse": "", "direction": "", "authority_class": "", "from_types": []}
    defaults |= {"to_types": [], "attributes": [], "aliases": []}
    out = await _register(name="fixes", **defaults)
    assert table.final()[0]["direction"] == ""
    assert out.entry is not None and out.entry.inverse == "fixed_by"


async def test_a_second_change_in_the_same_second_still_wins(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _register(name="closes", inverse="closed_by")
    await _register(name="closes", inverse="shut_by")
    rows = table.ch.inserted("namespace_ontology")
    assert [r["updated_at"] for r in rows] == [T0, T0 + timedelta(seconds=1)]
    assert table.final()[0]["inverse"] == "shut_by"


async def test_a_bad_definition_is_refused_with_its_text(table: Ontology, fleet: list[int]) -> None:
    with pytest.raises(ValidationError) as refused:
        await _register(name="triggers", aliases=["sets_off", "causes"])
    assert (
        refused.value.message
        == "Not registered: causes is already a spelling of the relation caused_by."
    )
    assert (refused.value.extra["reason"], refused.value.extra["field"]) == (
        "relation_alias_conflict",
        "aliases[1]",
    )
    with pytest.raises(ValidationError) as refused:
        await _register(name="closes", to_types=["item", "thing"])
    assert refused.value.message == (
        "Not registered: to_types[1] is not an endpoint type (item, item:<kind>, entity or "
        "entity:<kind>): thing."
    )
    # A repeated value stays in the list the checks read, so the path is the request's.
    with pytest.raises(ValidationError) as refused:
        await _register(name="closes", aliases=["shuts", "shuts", "Bad"])
    assert refused.value.extra["field"] == "aliases[2]"
    assert table.ch.inserted("namespace_ontology") == []


@pytest.mark.parametrize("status", ["accepted", "pending", "tombstoned"])
async def test_a_memory_verb_of_an_inverse_spelling_leaves_the_relation_editable(
    table: Ontology, fleet: list[int], clock: list[datetime], status: str
) -> None:
    await _register(name="fixed_by", status=status)
    ix = await onto.load_relations("acme", "eng")
    assert ix.spellings["fixed_by"] == ("fixes", True)
    out = await _register(name="fixes", inverse="fixed_by", direction="item:change->item:issue")
    assert out.registered
    ix = await onto.load_relations("acme", "eng")
    assert ix.spellings["fixed_by"] == ("fixes", True)
    assert ix.relations["fixes"].direction == ("item:change", "item:issue")


async def test_a_memory_verb_keeps_registering_without_relation_fields(
    table: Ontology, fleet: list[int]
) -> None:
    out = await _register(name="manag_by", cardinality="one")
    assert out.registered and out.previous is None and fleet == []
    assert table.final()[0]["attributes"] == "[]"


async def test_more_attributes_than_the_setting_are_refused(
    table: Ontology, fleet: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "knowledge_relation_attributes_max", 2)
    attributes = [{"name": f"a{i}", "type": "keyword"} for i in range(3)]
    with pytest.raises(ValidationError) as refused:
        await _register(name="closes", attributes=attributes)
    assert refused.value.extra["reason"] == "relation_attributes_max"
    assert refused.value.message == (
        "Not registered: 3 attributes is more than knowledge_relation_attributes_max (2)."
    )
    assert (await _register(name="closes", attributes=attributes[:2])).registered


async def test_a_relation_stored_past_a_lowered_attribute_limit_is_still_retired_and_accepted(
    table: Ontology, fleet: list[int], clock: list[datetime], monkeypatch: pytest.MonkeyPatch
) -> None:
    attributes = [{"name": f"a{i}", "type": "keyword"} for i in range(3)]
    await _register(name="rates", inverse="rated_by", attributes=attributes)
    monkeypatch.setattr(settings, "knowledge_relation_attributes_max", 2)
    for status in ("tombstoned", "accepted"):
        clock[0] += timedelta(seconds=5)
        await _register(name="rates", status=status)
        [row] = table.final()
        assert (row["status"], len(json.loads(row["attributes"]))) == (status, 3)
    # An edit of another field keeps the stored attributes too.
    assert (await _register(name="rates", inverse="rated_in")).registered
    # Sending the attributes holds them to the limit.
    with pytest.raises(ValidationError) as refused:
        await _register(name="rates", attributes=attributes)
    assert refused.value.extra["reason"] == "relation_attributes_max"


async def test_a_new_relation_past_the_limit_is_refused_but_an_edit_or_retire_is_not(
    table: Ontology, fleet: list[int], clock: list[datetime], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "knowledge_relations_max", 16)
    for i in range(15):
        await _register(name=f"verb_{i}")
    await _register(name="closes", inverse="closed_by")
    with pytest.raises(ValidationError) as refused:
        await _register(name="opens")
    assert refused.value.extra == {"reason": "relations_max", "count": 16, "limit": 16}
    assert refused.value.message.startswith("Not registered: the namespace holds 16 relations")
    clock[0] += timedelta(seconds=5)
    await _register(name="closes", description="edited")
    await _register(name="closes", status="tombstoned")
    assert (await _register(name="opens")).registered
    # Restoring the retired one would make 17 live.
    with pytest.raises(ValidationError):
        await _register(name="closes")


async def test_a_register_reaches_load_relations_at_once(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    before = await onto.load_relations("acme", "eng")
    assert "shuts" not in before.spellings and before.get("fixes") == relations.seed_entry("fixes")
    await _register(name="closes", aliases=["shuts"])
    after = await onto.load_relations("acme", "eng")
    assert after.spellings["shuts"] == ("closes", False)


async def test_a_snapshot_read_under_way_across_a_register_is_not_kept(
    table: Ontology, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read answers its own caller, and the next read sees the registration."""
    read = store.read_snapshot
    registered = False

    async def register_after_first(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        nonlocal registered
        rows = await read(*args, **kwargs)
        if not registered:
            registered = True  # the register's own snapshot read comes back through here
            await _register(name="works_at", cardinality="one")
        return rows

    monkeypatch.setattr(store, "read_snapshot", register_after_first)
    assert await onto.load_ontology("acme", "eng") == ()
    assert await onto.load_relation_cardinality("acme", "eng") == {"work_at": "one"}


async def test_the_read_after_a_register_sees_an_insert_another_replica_holds(
    table: Ontology, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ClickHouse replica the insert has not reached yet answers it only to a
    sequentially consistent read."""
    read = store.read_snapshot

    async def lagging(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        rows = await read(*args, **kwargs)
        return rows if sequential_reads_active() else []

    monkeypatch.setattr(store, "read_snapshot", lagging)
    await _register(name="works_at", cardinality="one")
    assert await onto.load_relation_cardinality("acme", "eng") == {"work_at": "one"}


def _stored(name: str, **fields: Any) -> dict[str, Any]:
    """A relation_verb row as a later build may have stored it."""
    return {
        "org": "acme",
        "namespace": "eng",
        "kind": "relation_verb",
        "name": name,
        "status": "accepted",
        "description": "",
        "cardinality": "",
        "created_by": "admin@example.com",
        "created_at": T0,
        "updated_at": T0,
        "inverse": "",
        "direction": "",
        "authority_class": "",
        "from_types": [],
        "to_types": [],
        "attributes": "[]",
        "aliases": [],
        **fields,
    }


async def test_an_entry_this_build_cannot_read_refuses_links_under_its_seed_spellings(
    table: Ontology,
) -> None:
    row = _stored("fixes", status="tombstoned", authority_class="absolute")
    await table.ch.insert("loom.namespace_ontology", [row])
    ix = await onto.load_relations("acme", "eng")
    for spelling in ("fixes", "fixed_by"):
        assert relations.normalise(ix, spelling, "item", "item", "a", "b") == relations.Refusal(
            "relation_unknown", "relation", spelling
        )


async def test_an_entry_this_build_cannot_read_is_replaced_only_with_all_seven_fields(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    colour = json.dumps([{"name": "sev", "type": "colour"}])
    await table.ch.insert("loom.namespace_ontology", [_stored("rates", attributes=colour)])
    six = {"inverse": "rated_by", "direction": "", "authority_class": "", "from_types": []}
    six |= {"to_types": [], "aliases": []}
    for fields in ({}, six):
        with pytest.raises(ValidationError) as refused:
            await _register(name="rates", status="tombstoned", **fields)
        assert refused.value.extra["reason"] == "relation_unreadable"
        assert refused.value.message == (
            "Not registered: the stored relation fields of rates are in a form this server "
            "cannot read; send all seven relation fields to replace them."
        )
    assert len(table.ch.inserted("namespace_ontology")) == 1
    attributes = [{"name": "sev", "type": "keyword"}]
    out = await _register(name="rates", status="tombstoned", attributes=attributes, **six)
    [row] = table.final()
    assert (row["status"], row["inverse"], row["attributes"]) == (
        "tombstoned",
        "rated_by",
        '[{"name":"sev","type":"keyword"}]',
    )
    assert out.previous is not None and out.previous.attributes == []


async def test_load_ontology_never_holds_seed_relations(table: Ontology, fleet: list[int]) -> None:
    await _register(kind="entity_type", name="service", description="x" * 300)
    await _register(name="works_at", cardinality="one")
    await _register(name="closed", status="tombstoned")
    entries = await onto.load_ontology("acme", "eng")
    assert entries == (
        onto.OntologyEntry("entity_type", "service", "x" * DESCRIPTION_CHARS, ""),
        onto.OntologyEntry("relation_verb", "works_at", "", "one"),
    )
    index = await onto.load_relations("acme", "eng")
    assert index.get("closed") is not None and index.get("mentions") is not None


async def test_the_list_merges_the_seed_under_the_namespace(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _register(name="fixes", inverse="fixed_by", direction="item:change->item:issue")
    await _register(name="backport_of", status="tombstoned")
    await _register(name="mentions", description="ours")
    await _register(kind="entity_type", name="service")
    listed = {(e.kind, e.name): e for e in await _list(status=None)}
    seed = {d.name for d in relations.seed()}
    assert {n for k, n in listed if k == "relation_verb"} == seed
    assert listed[("relation_verb", "fixes")].origin == "namespace"
    assert listed[("relation_verb", "fixes")].direction == "item:change->item:issue"
    blocks = listed[("relation_verb", "blocks")]
    assert (blocks.origin, blocks.created_by, blocks.updated_at) == (
        "seed",
        "",
        datetime(1970, 1, 1),
    )
    # A namespace entry of a seed name with no relation fields serves the seed's.
    mentions = listed[("relation_verb", "mentions")]
    assert (mentions.origin, mentions.authority_class, mentions.description) == (
        "namespace",
        "lead",
        "ours",
    )
    accepted = await _list()
    assert ("relation_verb", "backport_of") not in {(e.kind, e.name) for e in accepted}
    retired = await _list(status="tombstoned")
    assert [(e.name, e.origin) for e in retired] == [("backport_of", "namespace")]
    assert {e.name for e in await _list(origin="seed")} == seed - {
        "fixes",
        "backport_of",
        "mentions",
    }
    assert [e.name for e in await _list(origin="namespace", kind="relation_verb")] == [
        "fixes",
        "mentions",
    ]
    assert [e.name for e in await _list(kind="entity_type")] == ["service"]
    assert await _list(origin="seed", kind="entity_type") == []
    names = [(e.kind, e.name) for e in await _list(status=None)]
    assert names == sorted(names)


def test_the_audit_subject_holds_before_and_after_without_free_text() -> None:
    previous = {
        "kind": "relation_verb",
        "name": "fixes",
        "status": "accepted",
        "description": "seed text",
        "created_by": "",
        "origin": "seed",
        "inverse": "fixed_by",
        "attributes": [],
    }
    entry = previous | {
        "description": "Ours, with a note.",
        "created_by": "admin@example.com",
        "origin": "namespace",
        "aliases": ["closes"],
        "attributes": [{"name": "sev", "type": "enum", "enum": ["low", "high"], "required": True}],
    }
    subject = onto.register_audit_subject(
        NamespaceRegisterOntologyInput(
            org="acme", namespace="eng", kind="relation_verb", name="fixes"
        ),
        {"previous": previous, "entry": entry},
    )
    assert (subject["kind"], subject["name"], subject["before"]["origin"]) == (
        "relation_verb",
        "fixes",
        "seed",
    )
    after = subject["after"]
    assert after["attributes"] == [["sev", "enum", True, 2]] and after["aliases"] == ["closes"]
    assert after["description_chars"] == len("Ours, with a note.")
    assert len(after["description_sha256"]) == 64 and len(after["attributes_sha256"]) == 64
    text = repr(subject)
    assert "admin@example.com" not in text and "Ours, with" not in text and "high" not in text
    assert "created_by" not in after and "updated_at" not in after
    assert (
        onto.register_audit_subject(
            NamespaceRegisterOntologyInput(
                org="acme", namespace="eng", kind="entity_type", name="svc"
            ),
            {"previous": None, "entry": entry},
        )["before"]
        is None
    )


# The team vocabulary fields: usage notes, code refs, an entity type's aliases and a
# relation's transitive flag.

READ = "aaaaaaaaaa"  # a repository the caller reads
HIDDEN = "bbbbbbbbbb"  # one it cannot


class Refs:
    """The code registry and the resolver as the register reads them: each sent ref is
    resolved by its text, `<owner/name>:<path>[#<symbol>]` or the id form."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.names = {READ: "acme/billing", HIDDEN: "acme/secret"}
        self.readable = {READ}
        self.resolved: list[tuple[list[str], dict[str, str]]] = []
        self.checked: list[str] = []  # each repository id whose readability was asked
        monkeypatch.setattr(onto, "repositories_by_id", self._by_id)
        monkeypatch.setattr(ontology_refs, "repositories_by_id", self._by_id)
        monkeypatch.setattr(code_refs, "readable_repo_ids", self._readable)
        monkeypatch.setattr(code_refs, "resolve_refs", self._resolve)

    def _by_id(self, _org: str) -> dict[str, Any]:
        return {
            rid: SimpleNamespace(name=name, code_namespace=f"code-{rid}")
            for rid, name in self.names.items()
        }

    async def _readable(self, _org: str, ids: Any) -> frozenset[str]:
        ids = list(ids)
        self.checked += ids
        return frozenset(i for i in ids if i in self.readable)

    async def _resolve(
        self, _org: str, _ns: str, texts: list[str], *, stored: dict[str, str]
    ) -> list[Any]:
        self.resolved.append((list(texts), dict(stored)))
        ids = {name: rid for rid, name in self.names.items()}
        out = []
        for text in texts:
            repo, _, rest = text.partition(":")
            rid = ids.get(repo, repo)
            out.append(SimpleNamespace(stored=f"{rid}:{rest}", repo_id=rid))
        return out


@pytest.fixture
def refs(monkeypatch: pytest.MonkeyPatch) -> Refs:
    return Refs(monkeypatch)


def _entity(**fields: Any) -> Any:
    return _register(kind="entity_type", **fields)


async def test_a_vocabulary_field_waits_for_the_fleet_only_when_sent(
    table: Ontology, clock: list[datetime], refs: Refs, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[int] = []

    async def behind(_ch: Any, migration: int) -> bool:
        asked.append(migration)
        return False

    monkeypatch.setattr(machines, "fleet_at", behind)
    fields: dict[str, Any]
    for fields in (
        {"usage_notes": "x"},
        {"code_refs": []},
        {"aliases": ["client"]},
    ):
        with pytest.raises(OverloadedError) as waiting:
            await _entity(name="customer", **fields)
        assert waiting.value.extra["reason"] == "rollout_incomplete"
    with pytest.raises(OverloadedError):
        await _register(name="depends_on", transitive=True)
    assert asked == [VOCABULARY_MIGRATION] * 4
    assert table.ch.inserted("namespace_ontology") == []
    # A write without one is served, and asks nothing.
    await _entity(name="customer", description="A paying account.")
    assert len(table.final()) == 1 and len(asked) == 4


async def test_a_code_refs_write_waits_for_the_code_refs_gate(
    table: Ontology,
    fleet: list[int],
    clock: list[datetime],
    refs: Refs,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cached: list[int] = []

    async def behind(migration: int) -> bool:
        cached.append(migration)
        return False

    monkeypatch.setattr(machines, "fleet_at_cached", behind)
    with pytest.raises(OverloadedError) as waiting:
        await _entity(name="customer", code_refs=[])
    assert waiting.value.extra["reason"] == "rollout_incomplete"
    # The refs table's migration is the later one: only a build with it writes the rows.
    assert CODE_REFS_MIGRATION > VOCABULARY_MIGRATION
    assert cached == [CODE_REFS_MIGRATION] and table.ch.inserted("namespace_ontology") == []
    assert refs.resolved == []
    # Other vocabulary fields pass the uncached gate alone.
    await _entity(name="customer", usage_notes="Excludes test accounts.")
    assert cached == [CODE_REFS_MIGRATION] and len(table.final()) == 1


@pytest.mark.parametrize("kind", ["entity_type", "relation_verb", "attribute"])
async def test_the_vocabulary_fields_are_stored_and_kept_by_a_status_only_write(
    table: Ontology, fleet: list[int], clock: list[datetime], refs: Refs, kind: str
) -> None:
    fields: dict[str, Any] = {
        "usage_notes": "Excludes test accounts (is_test).",
        "code_refs": ["acme/billing:models/customer.py#Customer", "acme/billing:models/a.py"],
    }
    if kind == "relation_verb":
        fields["transitive"] = True
    if kind != "attribute":
        fields["aliases"] = ["client"]
    out = await _register(kind=kind, name="customer", **fields)
    assert out.entry is not None
    assert (out.entry.usage_notes, out.entry.transitive) == (
        fields["usage_notes"],
        kind == "relation_verb",
    )
    assert out.entry.code_refs == fields["code_refs"]
    assert out.entry.code_refs_declared == [
        f"{READ}:models/customer.py#Customer",
        f"{READ}:models/a.py",
    ]
    for status in ("tombstoned", "accepted"):
        clock[0] += timedelta(seconds=5)
        await _register(kind=kind, name="customer", status=status)
        [row] = table.final()
        assert row["usage_notes"] == fields["usage_notes"]
        assert row["code_refs"] == [f"{READ}:models/customer.py#Customer", f"{READ}:models/a.py"]
        assert row["transitive"] == (kind == "relation_verb")
        assert row["aliases"] == fields.get("aliases", [])
    # One resolution: the status writes sent no refs.
    assert len(refs.resolved) == 1
    # "" clears the notes, [] the refs, and a sent flag replaces the stored one.
    clock[0] += timedelta(seconds=5)
    cleared: dict[str, Any] = {"usage_notes": "", "code_refs": []}
    if kind == "relation_verb":
        cleared["transitive"] = False
    await _register(kind=kind, name="customer", **cleared)
    [row] = table.final()
    assert (row["usage_notes"], row["code_refs"], row["transitive"]) == ("", [], 0)


async def test_a_field_the_kind_does_not_take_is_refused_with_its_text(
    table: Ontology, fleet: list[int]
) -> None:
    cases: list[tuple[dict[str, Any], str, str]] = [
        (
            {"kind": "entity_type", "name": "customer", "transitive": True},
            "transitive_on_kind",
            "Not registered: transitive applies to a relation only; entity type customer is "
            "not one.",
        ),
        (
            {"kind": "attribute", "name": "plan", "aliases": ["tier"]},
            "aliases_on_attribute",
            "Not registered: an attribute takes no aliases; register another spelling as an "
            "attribute of its own.",
        ),
        (
            {"kind": "entity_type", "name": "customer", "inverse": "x"},
            "relation_fields_on_kind",
            "Not registered: inverse, direction, authority_class, from_types, to_types and "
            "attributes apply to a relation only.",
        ),
    ]
    for fields, reason, text in cases:
        with pytest.raises(ValidationError) as refused:
            await _register(**fields)
        assert (refused.value.extra["reason"], refused.value.message) == (reason, text)
    assert table.ch.inserted("namespace_ontology") == [] and fleet == []


async def test_an_entity_types_aliases_are_listed_and_found_by_the_names_filter(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _entity(name="customer", aliases=["client", "Account Holder"])
    [entry] = await _list(kind="entity_type")
    assert entry.aliases == ["client", "Account Holder"]
    for name in ("Customers", "clients", "account_holders", "AccountHolder"):
        assert [e.name for e in await _list(names=[name])] == ["customer"]
    assert await _list(names=["custmer"]) == []


async def test_the_names_filter_keeps_every_entry_that_folds_alike(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _entity(name="customers", status="tombstoned")
    await _entity(name="customer")
    # A relation of the name and the seed relations the filter leaves out.
    listed = await _list(names=["Customer"], status=None)
    assert [(e.kind, e.name, e.status) for e in listed] == [
        ("entity_type", "customer", "accepted"),
        ("entity_type", "customers", "tombstoned"),
    ]
    assert [e.name for e in await _list(names=["blocks"], status=None)] == ["blocks"]


async def test_the_names_filter_checks_only_the_repositories_of_the_terms_it_keeps(
    table: Ontology, fleet: list[int], clock: list[datetime], refs: Refs
) -> None:
    await _entity(name="customer", code_refs=["acme/billing:models/customer.py"])
    await _entity(name="invoice", code_refs=["acme/secret:models/invoice.py"])
    refs.checked.clear()
    [entry] = await _list(names=["Customers"])
    assert entry.code_refs == ["acme/billing:models/customer.py"]
    assert refs.checked == [READ]
    # Without the filter every term's repositories are checked.
    refs.checked.clear()
    assert [e.name for e in await _list(kind="entity_type")] == ["customer", "invoice"]
    assert sorted(refs.checked) == [READ, HIDDEN]


async def test_ever_accepted_decides_what_a_retired_entry_restores_as(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    async def write(status: str) -> Any:
        clock[0] += timedelta(seconds=5)
        out = await _entity(name="invoice", status=status)
        return out.entry, table.final()[0]["ever_accepted"]

    entry, ever = await write("pending")
    assert ever == 0 and not entry.rejected
    entry, ever = await write("tombstoned")
    assert ever == 0 and entry.rejected  # a pending entry retired: rejected
    entry, ever = await write("accepted")
    assert ever == 1 and not entry.rejected
    for status in ("pending", "tombstoned"):
        entry, ever = await write(status)
        assert ever == 1 and not entry.rejected  # once accepted, retired, never rejected
    # A new entry written retired was never accepted.
    out = await _entity(name="draft", status="tombstoned")
    assert out.entry is not None and out.entry.rejected


async def test_a_row_written_before_the_column_restores_as_accepted(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    row = _stored("draft", kind="entity_type", status="pending")
    await table.ch.insert("loom.namespace_ontology", [row])
    clock[0] = T0 + timedelta(minutes=1)
    out = await _entity(name="draft", status="tombstoned")
    assert out.entry is not None and not out.entry.rejected
    assert table.final()[0]["ever_accepted"] == 1


async def test_a_seed_relation_retired_was_accepted(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    # The namespace stores no `blocks`: the seed relation of the name, accepted, answered.
    out = await _register(name="blocks", status="tombstoned")
    assert out.previous is not None and out.previous.origin == "seed"
    assert out.entry is not None and not out.entry.rejected
    assert table.final()[0]["ever_accepted"] == 1
    [listed] = await _list(names=["blocks"], status=None)
    assert (listed.status, listed.origin, listed.rejected) == ("tombstoned", "namespace", False)
    # A relation of no seed's name, retired as it is first stored, was never accepted.
    out = await _register(name="unblocks", status="tombstoned")
    assert out.entry is not None and out.entry.rejected


def test_the_cli_restores_a_retired_seed_relation_as_accepted(
    table: Ontology,
    clock: list[datetime],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    asyncio.run(_register(name="blocks", status="tombstoned"))
    [served] = asyncio.run(_list(names=["blocks"], status=None))
    cli_server = _wired(monkeypatch, tmp_path, CliServer(served.model_dump(mode="json")))
    # Retired, not rejected: a rejected term would come back pending.
    code, _, err = _cli(capsys, "retire", "blocks", "--kind", "relation_verb")
    assert (code, err) == (0, "loom ontology retire: blocks is retired; nothing to retire\n")
    code, out, _ = _cli(capsys, "restore", "blocks", "--kind", "relation_verb", "--apply")
    assert (code, out) == (0, "Restored blocks.\n")
    assert cli_server.bodies(REGISTER)[-1]["status"] == "accepted"


async def test_a_draft_that_folds_as_an_accepted_name_is_rejected_and_checked_once_accepted(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _entity(name="customer", aliases=["client"])
    snapshots = len(table.ch.statements("leftUTF8(description"))
    for name in ("Customers", "clients"):
        out = await _entity(name=name, status="tombstoned")
        assert out.entry is not None and out.entry.rejected
    # A write that stores an entry retired reads no other entry: it checks no name.
    assert len(table.ch.statements("leftUTF8(description")) == snapshots
    # Brought back pending, the name is not checked; accepted, it is.
    clock[0] += timedelta(minutes=1)
    await _entity(name="Customers", status="pending")
    for name, reason in (("Customers", "name_taken"), ("clients", "alias_taken")):
        with pytest.raises(ValidationError) as refused:
            await _entity(name=name)
        assert (refused.value.extra["reason"], refused.value.extra["other"]) == (
            reason,
            "customer",
        )


async def test_a_new_name_that_folds_as_an_accepted_one_is_refused(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _entity(name="customer")
    for kind in ("entity_type", "relation_verb"):
        with pytest.raises(ValidationError) as refused:
            await _register(kind=kind, name="Customers")
        assert refused.value.message == (
            "Not registered: Customers matches the same words as entity type customer; edit "
            "customer instead, or retire it first: in Structure, or with `loom ontology set "
            "customer --kind entity_type --namespace eng` or `loom ontology retire customer "
            "--kind entity_type --namespace eng`."
        )
        assert refused.value.extra == {
            "reason": "name_taken",
            "field": "name",
            "other_kind": "entity_type",
            "other": "customer",
        }
    # A status-only write of an entry that folds alike, and a new name beside a pending or
    # retired one, are not refused.
    await table.ch.insert(
        "loom.namespace_ontology", [_stored("Customer", kind="entity_type", ever_accepted=1)]
    )
    clock[0] += timedelta(minutes=1)
    assert (await _entity(name="Customer", status="tombstoned")).registered
    await _entity(name="customer", status="pending")
    assert (await _entity(name="customers")).registered


async def test_an_alias_that_folds_as_another_terms_name_or_alias_is_refused(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _entity(name="order", aliases=["purchase order"])
    await _register(name="closes", aliases=["shuts"])
    with pytest.raises(ValidationError) as refused:
        await _entity(name="invoice", aliases=["bill", "Orders"])
    assert refused.value.message == (
        "Not registered: alias Orders is already the name of entity type order."
    )
    assert refused.value.extra == {
        "reason": "alias_taken",
        "field": "aliases[1]",
        "other_kind": "entity_type",
        "other": "order",
    }
    with pytest.raises(ValidationError) as refused:
        await _entity(name="invoice", aliases=["shut"])
    assert refused.value.message == (
        "Not registered: alias shut is already an alias of relation closes."
    )
    with pytest.raises(ValidationError) as refused:
        await _entity(name="Purchase-Orders")
    assert refused.value.message == (
        "Not registered: Purchase-Orders is already an alias of entity type order; edit order "
        "instead, or remove that alias from it first: in Structure, or with `loom ontology set "
        "order --kind entity_type --namespace eng` (add `--remove-alias 'purchase order'` to "
        "remove it)."
    )
    assert (refused.value.extra["reason"], refused.value.extra["field"]) == ("alias_taken", "name")
    # The term's own aliases sent again are not another's.
    assert (await _entity(name="order", aliases=["purchase order", "PO"])).registered


async def test_a_new_or_changed_description_over_the_cap_is_refused(
    table: Ontology, fleet: list[int]
) -> None:
    with pytest.raises(ValidationError) as refused:
        await _entity(name="customer", description="x" * 4001)
    assert refused.value.message == (
        "Not registered: a description holds at most 4000 characters; this one has 4001."
    )
    assert refused.value.extra == {"reason": "description_too_long", "count": 4001}
    assert (await _entity(name="customer", description="x" * 4000)).registered


async def test_retiring_an_entry_whose_stored_description_is_over_the_cap(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    long = "y" * 6000
    row = _stored("customer", kind="entity_type", description=long, ever_accepted=1)
    await table.ch.insert("loom.namespace_ontology", [row])
    for status in ("tombstoned", "accepted", "pending", "accepted"):
        clock[0] += timedelta(minutes=1)
        assert (await _entity(name="customer", description=long, status=status)).registered
    with pytest.raises(ValidationError) as refused:
        await _entity(name="customer", description=long + "z")
    assert refused.value.extra["reason"] == "description_too_long"


async def test_refs_the_writer_cannot_read_are_kept_and_counted(
    table: Ontology, fleet: list[int], clock: list[datetime], refs: Refs, ref_rows: RefRows
) -> None:
    hidden = f"{HIDDEN}:src/secret.py#Secret"
    row = _stored("customer", kind="entity_type", code_refs=[f"{READ}:a.py", hidden])
    await table.ch.insert("loom.namespace_ontology", [row])
    [entry] = await _list(kind="entity_type")
    assert (entry.code_refs, entry.code_refs_declared, entry.code_refs_hidden) == (
        ["acme/billing:a.py"],
        [f"{READ}:a.py"],
        1,
    )
    assert "secret" not in entry.model_dump_json()
    # A write replaces the refs it can read and keeps the others; a stored ref sent back is
    # handed to the resolver with the state of its live row ('' with none), which keeps
    # one that is not Missing unread.
    ref_rows.put(ref_row(f"{READ}:a.py", shown_state="changed"))
    clock[0] += timedelta(minutes=1)
    out = await _entity(name="customer", code_refs=[f"{READ}:a.py", "acme/billing:b.py"])
    assert refs.resolved[-1] == (
        [f"{READ}:a.py", "acme/billing:b.py"],
        {f"{READ}:a.py": "changed", hidden: ""},
    )
    assert table.final()[0]["code_refs"] == [f"{READ}:a.py", f"{READ}:b.py", hidden]
    assert out.entry is not None and out.entry.code_refs_hidden == 1
    # Clearing the refs it can read keeps the hidden one.
    clock[0] += timedelta(minutes=1)
    await _entity(name="customer", code_refs=[])
    assert table.final()[0]["code_refs"] == [hidden]
    # The count holds the hidden refs too.
    clock[0] += timedelta(minutes=1)
    with pytest.raises(ValidationError) as refused:
        await _entity(name="customer", code_refs=[f"acme/billing:{i}.py" for i in range(8)])
    assert refused.value.message == (
        "Not registered: at most 8 code refs; this term would hold 9, 1 of them in "
        "repositories you cannot read."
    )
    assert refused.value.extra == {"reason": "code_refs_max", "count": 9, "hidden": 1}


async def test_an_unread_registry_lists_every_ref_as_hidden(
    table: Ontology, fleet: list[int], refs: Refs, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.code.domain.index.repos import RegistryUnread

    row = _stored("customer", kind="entity_type", code_refs=[f"{READ}:a.py"])
    await table.ch.insert("loom.namespace_ontology", [row])

    def unread(_org: str) -> dict[str, Any]:
        raise RegistryUnread("down")

    monkeypatch.setattr(onto, "repositories_by_id", unread)
    [entry] = await _list(kind="entity_type")
    assert (entry.code_refs, entry.code_refs_hidden) == ([], 1)


async def test_a_grant_read_that_failed_lists_its_ref_as_hidden_and_says_so(
    table: Ontology, fleet: list[int], refs: Refs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ref may be one the caller reads: a client that sends the list back must know
    it is short, as when the registry is unread."""
    from server.auth import fail_closed
    from server.core import request_work
    from server.observability import degradations

    row = _stored("customer", kind="entity_type", code_refs=[f"{READ}:a.py"])
    await table.ch.insert("loom.namespace_ontology", [row])

    async def unverified(_org: str, _ids: Any) -> frozenset[str]:
        fail_closed.note_answered_unverified()
        return frozenset()

    monkeypatch.setattr(code_refs, "readable_repo_ids", unverified)
    degradations.begin()
    with request_work.bind(request_work.begin()):
        [entry] = await _list(kind="entity_type")
    assert (entry.code_refs, entry.code_refs_hidden) == ([], 1)
    assert degradations.current() == ["identity: repo_gate_unverified"]


async def test_the_audit_digests_the_refs_without_naming_them(
    table: Ontology, fleet: list[int], clock: list[datetime], refs: Refs
) -> None:
    hidden = f"{HIDDEN}:src/secret.py"
    row = _stored("customer", kind="entity_type", code_refs=[f"{READ}:a.py", hidden])
    await table.ch.insert("loom.namespace_ontology", [row])
    clock[0] += timedelta(minutes=1)
    input = NamespaceRegisterOntologyInput(
        org="acme", namespace="eng", kind="entity_type", name="customer", usage_notes="Notes."
    )
    out = await onto.handle_namespace_register_ontology(input)
    subject = onto.register_audit_subject(input, out.model_dump())
    before, after = subject["before"], subject["after"]
    assert before["code_refs_sha256"] == after["code_refs_sha256"]
    assert (after["code_refs_count"], after["usage_notes_chars"]) == (2, len("Notes."))
    assert before["usage_notes_sha256"] != after["usage_notes_sha256"]
    text = repr(subject)
    assert "a.py" not in text and "secret" not in text and "Notes." not in text


async def test_load_transitive_names_the_accepted_transitive_relations(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    await _register(name="depends_on", transitive=True, inverse="needed_by")
    await _register(name="part_of", transitive=True, status="pending")
    await _register(name="blocks")
    assert await onto.load_transitive("acme", "eng") == frozenset({"depend_on"})
    # The other readers of the snapshot answer as before.
    assert await onto.load_ontology("acme", "eng") == (
        onto.OntologyEntry("relation_verb", "blocks", "", ""),
        onto.OntologyEntry("relation_verb", "depends_on", "", ""),
    )
    index = await onto.load_relations("acme", "eng")
    assert index.relations["depends_on"].transitive and not index.relations["blocks"].transitive
    # A relation field sent later keeps the flag.
    clock[0] += timedelta(minutes=1)
    await _register(name="depends_on", inverse="required_by")
    assert table.final()[1]["transitive"] == 1


async def test_transitive_alone_leaves_a_seed_name_on_the_seeds_relation_fields(
    table: Ontology, fleet: list[int], clock: list[datetime]
) -> None:
    assert not relations.RelationDef("x", transitive=True).has_relation_fields()
    await _register(name="parent_of", transitive=True)
    served = (await onto.load_relations("acme", "eng")).relations["parent_of"]
    seed = relations.seed_entry("parent_of")
    assert seed is not None and served.transitive
    assert (served.inverse, served.from_types) == (seed.inverse, seed.from_types)
    [listed] = [e for e in await _list(kind="relation_verb") if e.name == "parent_of"]
    assert listed.transitive and listed.inverse == seed.inverse


async def test_a_register_hands_its_rows_to_the_writer_only_when_its_refs_or_acceptance_change(
    table: Ontology, fleet: list[int], clock: list[datetime], refs: Refs, ref_rows: RefRows
) -> None:
    """Fails when a register that changes no row takes the repositories' leases, or when
    one whose refs or acceptance changed leaves out a code namespace a row lives in."""
    customer = f"{READ}:models/customer.py#Customer"
    await _entity(name="customer", code_refs=["acme/billing:models/customer.py#Customer"])
    assert ref_rows.writes == [("entity_type/customer", [customer], [f"code-{READ}"])]
    # Notes, aliases, the same status and the same refs sent back change no row.
    fields: dict[str, Any]
    for fields in (
        {"usage_notes": "The payer."},
        {"aliases": ["client"]},
        {"status": "accepted"},
        {"code_refs": [customer]},
    ):
        clock[0] += timedelta(seconds=5)
        await _entity(name="customer", **fields)
    assert len(ref_rows.writes) == 1
    # Retired: the rows follow, in the code namespace of each ref and of each live row.
    ref_rows.put(ref_row(customer, code_namespace="code-old"))
    clock[0] += timedelta(seconds=5)
    await _entity(name="customer", status="tombstoned")
    assert ref_rows.writes[-1] == ("entity_type/customer", [], [f"code-{READ}", "code-old"])
    # An entry that stores no ref, before or after, has no row to write.
    await _entity(name="invoice", usage_notes="A bill.")
    assert len(ref_rows.writes) == 2


class Lister:
    """Whether the lister is an admin of the namespace, and each time the list asked."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.admin = False
        self.asked: list[tuple[str, str, Role, bool]] = []
        monkeypatch.setattr(authz, "row_in_scope", self._row_in_scope)

    async def _row_in_scope(self, org: str, ns: str, role: Role, *, hides_answer: bool) -> bool:
        self.asked.append((org, ns, role, hides_answer))
        return self.admin


@pytest.fixture
def lister(monkeypatch: pytest.MonkeyPatch) -> Lister:
    return Lister(monkeypatch)


async def test_the_list_serves_each_ref_with_the_state_of_its_live_row(
    table: Ontology, refs: Refs, ref_rows: RefRows, lister: Lister
) -> None:
    """Fails when a ref reads another state than its live row's, when what changed is
    served for a ref that is not stale, when a reader who is not an admin is told a ref
    is unresolved, or when a ref in a repository the reader cannot read is named."""
    members = f"{READ}:models/customer.py#Customer"
    head = f"{READ}:models/customer.py#save"
    renamed = f"{READ}:models/a.py#load"
    unfound = f"{READ}:models/b.py#B"
    waiting = f"{READ}:models/c.py"
    secret = f"{HIDDEN}:src/secret.py#Secret"
    stored = [members, head, renamed, unfound, waiting, secret]
    row = _stored("customer", kind="entity_type", code_refs=stored)
    await table.ch.insert("loom.namespace_ontology", [row])
    ref_rows.put(
        ref_row(
            members,
            shown_state="changed",
            change_kind="members",
            last_change_commit="1" * 40,
            baseline_signature="class Customer:",
            checked_signature="class Customer:",
            members_before=["plan: str"],
            members_now=["tier: str"],
            confirmed_by="ann@example.com",
            confirmed_at=T0,
            confirmed_note="still the payer",
        ),
        ref_row(
            head,
            shown_state="changed",
            change_kind="signature",
            last_change_commit="2" * 40,
            baseline_signature="def save(self):",
            checked_signature="def save(self, force):",
        ),
        ref_row(renamed, shown_state="renamed", qualified_name="models.a::load_all"),
        ref_row(unfound, shown_state="unresolved"),
        ref_row(secret, shown_state="changed", code_namespace=f"code-{HIDDEN}"),
        # a row of a ref the entry no longer stores flags nothing
        ref_row(f"{READ}:models/old.py", shown_state="missing"),
    )
    [entry] = await _list(kind="entity_type")
    served = {r.declared: r for r in entry.refs}
    assert [r.declared for r in entry.refs] == stored[:-1]
    assert {d: r.state for d, r in served.items()} == {
        members: "changed",
        head: "changed",
        renamed: "renamed",
        unfound: "current",  # only an admin is told
        waiting: "pending",  # no row yet
    }
    assert (served[members].change, served[members].commit) == ("members", "1" * 40)
    assert (served[members].members_before, served[members].members_now) == (
        ["plan: str"],
        ["tier: str"],
    )
    assert (served[members].confirmed_by, served[members].confirmed_note) == (
        "ann@example.com",
        "still the payer",
    )
    assert (served[head].change, served[head].signature_before, served[head].signature_now) == (
        "signature",
        "def save(self):",
        "def save(self, force):",
    )
    assert served[renamed].now == "acme/billing:models/a.py#models.a::load_all"
    assert (served[unfound].change, served[unfound].commit, served[unfound].now) == ("", "", "")
    assert (entry.possibly_stale, entry.stale_hidden, entry.code_refs_hidden) == (True, True, 1)
    assert "secret" not in entry.model_dump_json()
    assert lister.asked == [("acme", "eng", Role.ADMIN, False)]
    lister.admin = True
    [entry] = await _list(kind="entity_type")
    assert [r.state for r in entry.refs if r.declared == unfound] == ["unresolved"]


async def test_a_list_with_no_unresolved_ref_asks_no_role_and_a_retired_entry_flags_nothing(
    table: Ontology, refs: Refs, ref_rows: RefRows, lister: Lister
) -> None:
    """Fails when the list asks for the reader's role with no unresolved ref to word, or
    when an entry that is not accepted is served states or flagged."""
    ref = f"{READ}:models/customer.py#Customer"
    await table.ch.insert(
        "loom.namespace_ontology",
        [
            _stored("customer", kind="entity_type", code_refs=[ref]),
            _stored("invoice", kind="entity_type", status="tombstoned", code_refs=[ref]),
        ],
    )
    ref_rows.put(ref_row(ref, shown_state="changed"))
    ref_rows.put(ref_row(ref, name="invoice", shown_state="missing"))
    customer, invoice = await _list(kind="entity_type", status=None)
    assert (customer.possibly_stale, [r.state for r in customer.refs]) == (True, ["changed"])
    assert (invoice.possibly_stale, invoice.refs) == (False, [])
    assert lister.asked == []


async def _listed(**fields: Any) -> Any:
    body = {"org": "acme", "namespace": "eng", **fields}
    return await onto.handle_namespace_list_ontology(NamespaceListOntologyInput(**body))


async def test_the_list_says_which_entries_agents_are_told(
    table: Ontology, fleet: list[int], clock: list[datetime], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 250)
    monkeypatch.setattr(settings, "vocabulary_entries_max", 5000)
    await _entity(name="customer", usage_notes="Excludes test accounts.")
    await _entity(name="invoice", usage_notes="Totals exclude tax.")
    await _entity(name="draft", usage_notes="Not yet.", status="pending")
    await _entity(name="plain", description="No notes, no refs.")
    out = await _listed(status=None, kind=None, origin="namespace")
    told = {e.name: e.delivered for e in out.entries}
    assert told == {"customer": True, "invoice": True, "draft": False, "plain": False}
    accepted = await _listed(origin="namespace")
    assert accepted.delivery is not None
    assert accepted.delivery.model_dump() == {"enabled": True, "deliverable": 2, "capped": 0}
    # past the cap, in kind and name order: the later one is not told
    monkeypatch.setattr(settings, "vocabulary_entries_max", 1)
    capped = await _listed(origin="namespace")
    assert {e.name: e.delivered for e in capped.entries} == {
        "customer": True,
        "invoice": False,
        "plain": False,
    }
    assert capped.delivery is not None and capped.delivery.capped == 1
    # a list of some entries checks no cap and says nothing of the namespace's delivery
    some = await _listed(kind="entity_type")
    assert some.delivery is None and all(e.delivered for e in some.entries if e.usage_notes)
    # delivery off: no entry is told
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 0)
    off = await _listed(origin="namespace")
    assert off.delivery is not None and off.delivery.enabled is False
    assert not any(e.delivered for e in off.entries)
