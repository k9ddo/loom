"""`server.knowledge.app.item_links_write`: explicit declarations, the document write's
derive, the alias-only route, retraction on deletion and on a source's removal, the
sync's catch-up and a move, over an in-memory store that keeps every version as the
tables do and answers the newest version of each key, as the store's reads do."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

import pytest

from server.auth.machines import ROLLOUT_INCOMPLETE
from server.core import rmt_carry
from server.core.errors import OverloadedError
from server.core.paths import MIGRATIONS_DIR
from server.knowledge.app import anchoring, item_links_write
from server.knowledge.app.document_effects import WriteContext
from server.knowledge.app.item_links_write import (
    EVERY_ASSERTER,
    SOURCE_ASSERTERS,
    assert_aliases,
    assert_links,
    carry_on_move,
    catch_up,
    on_wave,
    retract_source,
    unsourced,
)
from server.knowledge.app.item_links_write import links_open as gate_of_the_build
from server.knowledge.app.item_links_write import may_hold_rows as rows_of_the_build
from server.knowledge.domain.addresses import key
from server.knowledge.domain.item_links import (
    _SOURCE_KINDS,
    LINK_STORE_MIGRATION,
    LINK_WRITE_MIGRATION,
    AliasAssertion,
    AliasReason,
    Authority,
    Basis,
    Contribution,
    Contributor,
    DeriveInput,
    ItemRef,
    LinkAssertion,
    LiveAlias,
    LiveRow,
    Writer,
    asserter_kind,
    owns,
)
from server.knowledge.domain.sources import MIRRORED_ACCESS, SYNC_WORKER_ACTOR, KnowledgeSource
from server.knowledge.store import item_links as store
from server.knowledge.store.documents import DocumentRow
from server.knowledge.store.item_links import DerivationRecord
from server.settings import settings
from tests.fixtures.links.relation_seed_world import world

ORG, NS = "acme", "pub"
NOW = datetime(2026, 12, 1, 12, 0)
PERSON = Writer(actor="ada@example.com", source_class="user", user_id="ada@example.com")
SID = "0b6f3a52-9c1e-4d7a-8e21-5f4c3b2a1d09"


class Store:
    """Every version every insert wrote, by table, and each insert in order; an insert
    into a table named in `fail` raises at the call `fail` counts down to."""

    def __init__(self) -> None:
        self.links: list[dict[str, Any]] = []
        self.aliases: list[dict[str, Any]] = []
        self.records: list[dict[str, Any]] = []
        self.calls: list[tuple[str, list[dict[str, Any]]]] = []
        self.fail: dict[str, int] = {}

    def install(self, monkeypatch: pytest.MonkeyPatch) -> Store:
        for name in (
            "live_owned",
            "live_aliases",
            "derivation_records",
            "retract_source_rows",
            "insert_links",
            "insert_aliases",
            "insert_derivations",
        ):
            monkeypatch.setattr(store, name, getattr(self, name))
        return self

    def _insert(self, table: str, into: list[dict[str, Any]], rows: list[dict[str, Any]]) -> None:
        if table in self.fail:
            self.fail[table] -= 1
            if self.fail[table] == 0:
                raise ConnectionError("store unavailable")
        self.calls.append((table, rows))
        into.extend(dict(r) for r in rows)

    async def insert_links(self, rows: list[dict[str, Any]], **_: Any) -> None:
        self._insert("links", self.links, rows)

    async def insert_aliases(self, rows: list[dict[str, Any]], **_: Any) -> None:
        self._insert("aliases", self.aliases, rows)

    async def insert_derivations(self, rows: list[dict[str, Any]], **_: Any) -> None:
        self._insert("records", self.records, rows)

    @staticmethod
    def _newest(rows: list[dict[str, Any]], key_of: Any) -> dict[Any, dict[str, Any]]:
        out: dict[Any, dict[str, Any]] = {}
        for r in rows:
            k = key_of(r)
            if k not in out or r["version"] >= out[k]["version"]:
                out[k] = r
        return out

    def newest_links(self) -> dict[Any, dict[str, Any]]:
        return self._newest(
            self.links,
            lambda r: (
                r["org"],
                r["namespace"],
                r["owner_uri"],
                r["asserter"],
                r["relation"],
                r["to_key"],
                r["from_key"],
            ),
        )

    def newest_aliases(self) -> dict[Any, dict[str, Any]]:
        return self._newest(
            self.aliases,
            lambda r: (
                r["org"],
                r["namespace"],
                r["owner_uri"],
                r["alias_key"],
                r["canonical_address"],
            ),
        )

    def newest_records(self) -> dict[Any, dict[str, Any]]:
        return self._newest(self.records, lambda r: (r["org"], r["namespace"], r["source_uri"]))

    async def live_owned(self, org: str, namespace: str, owners: Sequence[str], **_: Any):
        out: dict[str, dict[Any, LiveRow]] = {}
        for r in self.newest_links().values():
            if (r["org"], r["namespace"]) == (org, namespace) and r["owner_uri"] in owners:
                row = LiveRow(**{f: r[f] for f in LiveRow._fields})
                out.setdefault(r["owner_uri"], {})[row.key] = row
        return out

    async def live_aliases(self, org: str, namespace: str, owners: Sequence[str], **_: Any):
        out: dict[str, dict[Any, LiveAlias]] = {}
        for r in self.newest_aliases().values():
            if (r["org"], r["namespace"]) == (org, namespace) and r["owner_uri"] in owners:
                row = LiveAlias(**{f: r[f] for f in LiveAlias._fields})
                out.setdefault(r["owner_uri"], {})[row.key] = row
        return out

    async def derivation_records(self, org: str, namespace: str, uris: Sequence[str], **_: Any):
        return {
            r["source_uri"]: DerivationRecord(**{f: r[f] for f in DerivationRecord._fields})
            for r in self.newest_records().values()
            if (r["org"], r["namespace"]) == (org, namespace) and r["source_uri"] in uris
        }

    async def retract_source_rows(
        self,
        org: str,
        namespace: str,
        source_name: str,
        prefixes: Sequence[str],
        *,
        actor: str,
        now_ns: int,
        **_: Any,
    ) -> int:
        """The four statements as the store runs them, each reading what the ones before
        it left (their SQL is checked on clickhouse-local in
        test_item_links_store_sql.py); one writing no row is not recorded."""
        owners = {
            r["source_uri"]
            for r in self.newest_records().values()
            if (r["org"], r["namespace"], r["source_name"]) == (org, namespace, source_name)
            and r["state"] in ("pending", "current")
        }

        def held(r: dict[str, Any]) -> bool:
            return (r["org"], r["namespace"]) == (org, namespace) and r["owner_uri"] in owners

        def gone(r: dict[str, Any]) -> dict[str, Any]:
            passed = max(r["version"] + 1, now_ns)
            return {**r, "removed": 1, "removed_at": NOW, "actor": actor, "version": passed}

        def records(state: str, *, of: tuple[str, ...]) -> list[dict[str, Any]]:
            return [
                {**r, "state": state, "actor": actor, "version": max(r["version"] + 1, now_ns)}
                for r in self.newest_records().values()
                if (r["org"], r["namespace"]) == (org, namespace)
                and r["source_uri"] in owners
                and r["state"] in of
            ]

        statements = (
            ("records", self.records, lambda: records("pending", of=("current",))),
            (
                "links",
                self.links,
                lambda: [
                    gone(r)
                    for r in self.newest_links().values()
                    if held(r) and not r["removed"] and owns(r["asserter"], tuple(prefixes))
                ],
            ),
            (
                "aliases",
                self.aliases,
                lambda: [
                    gone(r) for r in self.newest_aliases().values() if held(r) and not r["removed"]
                ],
            ),
            ("records", self.records, lambda: records("retracted", of=("pending",))),
        )
        written = 0
        for table, into, rows_of in statements:
            if rows := rows_of():
                self._insert(table, into, rows)
                written += len(rows)
        return written

    # What a reader sees.

    def live(self, owner: str, namespace: str = NS) -> dict[tuple[str, str, str], dict[str, Any]]:
        """The owner's live links by (asserter, relation, to_address)."""
        return {
            (r["asserter"], r["relation"], r["to_address"]): r
            for r in self.newest_links().values()
            if (r["namespace"], r["owner_uri"]) == (namespace, owner) and not r["removed"]
        }

    def live_alias_reasons(self, owner: str, namespace: str = NS) -> dict[str, str]:
        """The owner's live aliases: alias address -> reason."""
        return {
            r["alias_address"]: r["reason"]
            for r in self.newest_aliases().values()
            if (r["namespace"], r["owner_uri"]) == (namespace, owner) and not r["removed"]
        }

    def record(self, uri: str, namespace: str = NS) -> dict[str, Any] | None:
        return self.newest_records().get((ORG, namespace, uri))

    def tables(self) -> list[str]:
        return [table for table, _ in self.calls]

    def mark(self) -> int:
        return len(self.calls)

    def since(self, mark: int) -> list[str]:
        return [table for table, _ in self.calls[mark:]]


@pytest.fixture
def links(monkeypatch: pytest.MonkeyPatch) -> Store:
    """An open gate, the fixture registry, an active source, and the in-memory store."""

    async def opened() -> bool:
        return True

    async def registry(org: str, namespace: str) -> Any:
        return world()

    async def active(org: str, namespace: str, name: str, **_: Any) -> Any:
        return object()

    monkeypatch.setattr(item_links_write, "links_open", opened)
    monkeypatch.setattr(item_links_write, "may_hold_rows", opened)
    monkeypatch.setattr(item_links_write, "load_relations", registry)
    monkeypatch.setattr(item_links_write.sources_store, "get_source", active)
    monkeypatch.setattr(item_links_write, "writer_actor", lambda: "ops@example.com")
    return Store().install(monkeypatch)


def doc(
    uri: str,
    *,
    namespace: str = NS,
    actor: str = SYNC_WORKER_ACTOR,
    tags: Sequence[str] = ("source:docs",),
    refs: Sequence[str] = (),
    revision: int = 1,
    content: str = "text",
    deleted: bool = False,
) -> DocumentRow:
    return DocumentRow(
        org=ORG,
        namespace=namespace,
        source_uri=uri,
        doc_id=f"id:{uri}",
        title="Title",
        content=content,
        tags=list(tags),
        metadata=json.dumps({"refs": list(refs)}),
        version=revision,
        ingested_at=NOW,
        superseded_at=NOW if deleted else None,
        actor=actor,
        source_class="derived",
        revision=revision,
        content_sha256=f"sha-{revision}",
        agent="sync",
        user_id="ada@example.com",
        session_id="s1",
    )


def stored(row: DocumentRow, prior: DocumentRow | None = None) -> WriteContext:
    return WriteContext(row.org, row.namespace, row.source_uri, "test", row.actor, prior, row)


def deleted(prior: DocumentRow, actor: str = "ops@example.com") -> WriteContext:
    return WriteContext.deleted(prior, route="test", actor=actor)


def refs_of(i: DeriveInput) -> Contribution:
    return Contribution(
        links=tuple(
            LinkAssertion(
                "references", i.owner_address, to, Basis.DECLARED, Authority.LEAD, "field:refs"
            )
            for to in i.metadata.get("refs", [])
        )
    )


REFS = Contributor("links", ("field:",), refs_of)


@pytest.fixture
def contributing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(item_links_write, "_CONTRIBUTORS", (REFS,))


def assertion(
    to: str, *, relation: str = "references", asserter: str = "person:ada", **kw: Any
) -> LinkAssertion:
    fields = {
        "relation": relation,
        "from_address": "kb://docs/a.md",
        "to_address": to,
        "basis": Basis.DECLARED,
        "authority": Authority.LEAD,
        "asserter": asserter,
    } | kw
    return LinkAssertion(**fields)


A = ItemRef(ORG, NS, "kb://docs/a.md", revision=1)


async def declare(item: ItemRef, *assertions: LinkAssertion, asserters: Any = "person:ada"):
    return await assert_links(item, assertions, asserters=asserters, writer=PERSON)


# ---- the registry, the attributes and the settle ----


async def test_unregistered_relation_is_refused_and_counted(links: Store) -> None:
    counts = await declare(A, assertion("kb://docs/b.md", relation="frobs"))
    assert (counts.refused, counts.written) == ({"relation_unknown": 1}, 0)
    assert links.links == []


async def test_upstream_spelling_is_stored_under_its_name(links: Store) -> None:
    await declare(A, assertion("kb://docs/b.md", relation="Blocked by"))
    [row] = links.live(A.owner_uri).values()
    assert (row["relation"], row["from_address"], row["to_address"]) == (
        "blocks",
        "kb://docs/b.md",
        "kb://docs/a.md",
    )


async def test_retired_relation_stops_new_links(
    links: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    await declare(A, assertion("kb://docs/bug.md", relation="fixes"))

    async def retired(org: str, namespace: str) -> Any:
        return world(retired=("fixes",))

    monkeypatch.setattr(item_links_write, "load_relations", retired)
    counts = await declare(A, assertion("kb://docs/bug-2.md", relation="fixes"))
    assert counts.refused == {"relation_retired": 1}
    # a stored link of a retired relation stays until its owner retracts
    assert list(links.live(A.owner_uri)) == [("person:ada", "fixes", "kb://docs/bug.md")]


async def test_entity_end_refused_by_endpoint_types(links: Store) -> None:
    counts = await declare(A, assertion("entity:error_code/62"))
    assert counts.refused == {"endpoint_type": 1}


async def test_attribute_outside_its_type_is_refused_not_stored(links: Store) -> None:
    counts = await declare(
        A, assertion("kb://docs/b.md", relation="tracks", attributes={"weight": "soon"})
    )
    assert (counts.invalid, counts.reasons) == (1, {"attribute_type": 1})
    assert links.links == []
    ok = await declare(
        A, assertion("kb://docs/b.md", relation="tracks", attributes={"weight": "2.50"})
    )
    assert ok.written == 1
    assert [r["attributes"] for r in links.live(A.owner_uri).values()] == [{"weight": "2.5"}]


async def test_a_self_link_and_an_asserter_outside_the_class_are_counted(links: Store) -> None:
    counts = await declare(
        A,
        assertion("kb://docs/a.md"),
        assertion("kb://docs/b.md", asserter="person:bo"),
        assertion("   "),
    )
    assert counts.refused == {"self_link": 1}
    assert (counts.invalid, dict(counts.reasons)) == (
        2,
        {"self_link": 1, "asserter_invalid": 1, "address_invalid": 1},
    )


async def test_an_asserter_of_no_known_kind_is_refused_though_the_class_owns_it(
    links: Store,
) -> None:
    counts = await declare(A, assertion("kb://docs/b.md", asserter="rule:x"), asserters="rule:")
    assert (counts.written, counts.invalid, dict(counts.reasons)) == (
        0,
        1,
        {"asserter_invalid": 1},
    )
    assert links.links == []


async def test_settle_runs_once_for_every_assertion(links: Store) -> None:
    await declare(
        A,
        assertion("kb://docs/1.md", relation="tracks"),
        assertion(
            "kb://docs/2.md", relation="mentions", authority=Authority.STRONG, authority_rule="t1"
        ),
        assertion("kb://docs/3.md", authority=Authority.STRONG, authority_rule="t1"),
        assertion("kb://docs/4.md", relation="tracks", basis=Basis.STATED),
        assertion("kb://docs/5.md", relation="tracks", ceiling="lead"),
    )
    settled = {
        to: (r["authority"], r["authority_rule"])
        for (_, _, to), r in links.live(A.owner_uri).items()
    }
    assert settled == {
        "kb://docs/1.md": ("strong", "relation:tracks"),
        "kb://docs/2.md": ("lead", ""),
        "kb://docs/3.md": ("strong", "t1"),
        "kb://docs/4.md": ("lead", ""),
        "kb://docs/5.md": ("lead", ""),
    }


# ---- an explicit declaration ----


async def test_a_declaration_replaces_only_its_class(links: Store) -> None:
    await declare(A, assertion("kb://docs/b.md"), assertion("kb://docs/c.md"))
    await assert_links(
        A, [assertion("kb://docs/x.md", asserter="person:bo")], asserters="person:bo", writer=PERSON
    )
    counts = await declare(A, assertion("kb://docs/b.md"))
    assert (counts.written, counts.retracted) == (0, 1)
    assert sorted(to for _, _, to in links.live(A.owner_uri)) == [
        "kb://docs/b.md",
        "kb://docs/x.md",
    ]
    mark = links.mark()
    assert (await declare(A, assertion("kb://docs/b.md"))).written == 0
    assert links.since(mark) == []  # an unchanged set writes nothing


async def test_declared_link_loses_signature_parameters(
    links: Store, monkeypatch: pytest.MonkeyPatch, contributing: None
) -> None:
    signed = "https://files.example/a/report.pdf?v=2&X-Store-Signature=abc&X-Store-Credential=k1&token=t9"
    counts = await declare(A, assertion(signed))
    [row] = links.live(A.owner_uri).values()
    plain = "https://files.example/a/report.pdf?v=2"
    assert (row["to_address"], row["to_key"]) == (plain, key(ORG, plain))
    assert not any(
        secret in json.dumps(r, default=str) for r in links.links for secret in ("abc", "k1", "t9")
    )
    assert counts.reasons == {"signature_stripped": 1}
    await on_wave([stored(doc("kb://docs/d.md", refs=[signed]))])
    assert links.record("kb://docs/d.md")["counts"] == {"signature_stripped": 1}


async def test_signed_and_unsigned_forms_are_one_link(links: Store) -> None:
    counts = await declare(
        A,
        assertion("https://files.example/a.pdf?sig=abc"),
        assertion("https://files.example/a.pdf"),
    )
    assert counts.written == 1


async def test_alias_address_loses_signature_parameters(links: Store) -> None:
    owner = "kb://docs/a.md"
    counts = await assert_aliases(
        ORG,
        NS,
        {
            owner: [
                AliasAssertion(
                    "https://files.example/old?access_token=s3cr3t&p=1", owner, AliasReason.MOVED
                )
            ]
        },
        writer=PERSON,
        reasons=frozenset({AliasReason.MOVED}),
    )
    [row] = links.aliases
    assert (row["alias_address"], row["alias_key"], row["canonical_address"]) == (
        "https://files.example/old?p=1",
        key(ORG, "https://files.example/old?p=1"),
        owner,
    )
    assert counts[owner].reasons == {"signature_stripped": 1}


async def test_cap_keeps_room_for_the_other_classes(
    links: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "knowledge_links_per_item_max", 100)
    await assert_links(
        A,
        [assertion(f"kb://docs/p{n}.md", asserter="person:bo") for n in range(40)],
        asserters="person:bo",
        writer=PERSON,
    )
    counts = await declare(A, *(assertion(f"kb://docs/{n}.md") for n in range(70)))
    assert (counts.written, counts.capped) == (60, 10)


# ---- the gate ----


async def test_before_the_gate_derive_writes_nothing_and_assert_refuses(
    links: Store, monkeypatch: pytest.MonkeyPatch, contributing: None
) -> None:
    async def closed() -> bool:
        return False

    monkeypatch.setattr(item_links_write, "links_open", closed)
    monkeypatch.setattr(item_links_write, "may_hold_rows", closed)
    await on_wave([stored(doc("kb://docs/d.md", refs=["kb://docs/b.md"]))])
    await on_wave([deleted(doc("kb://docs/e.md"))])
    with pytest.raises(OverloadedError) as refused:
        await declare(A, assertion("kb://docs/b.md"))
    assert refused.value.extra == {"retry_after_s": 30, "reason": "rollout_incomplete"}
    assert str(refused.value) == ROLLOUT_INCOMPLETE
    assert links.calls == []
    assert (
        await retract_source(
            KnowledgeSource(org=ORG, namespace=NS, name="docs", kind="web", source_id=SID)
        )
        == 0
    )


async def test_gate_is_the_writer_marker(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[int] = []

    async def fleet(migration: int) -> bool:
        asked.append(migration)
        return False

    monkeypatch.setattr(item_links_write, "fleet_at_cached", fleet)
    assert await gate_of_the_build() is False
    assert asked == [LINK_WRITE_MIGRATION]
    assert LINK_WRITE_MIGRATION > LINK_STORE_MIGRATION
    [marker] = MIGRATIONS_DIR.glob("*_item_link_writers.sql")
    assert marker.name == f"{LINK_WRITE_MIGRATION:03d}_item_link_writers.sql"
    statements = [
        line
        for line in marker.read_text().splitlines()
        if line.strip() and not line.startswith("--")
    ]
    assert statements == []


async def test_gate_read_error_counts_as_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.auth import machines

    async def unread(ch: Any, migration: int) -> None:
        return None  # what `fleet_state` answers when the heartbeats cannot be read

    machines._fleet.clear()
    monkeypatch.setattr(machines, "fleet_state", unread)
    assert await gate_of_the_build() is False


@pytest.mark.parametrize(
    ("cached", "fresh", "expected"),
    [(True, False, True), (False, True, True), (False, None, True), (False, False, False)],
)
async def test_rows_may_exist_unless_a_fresh_read_shows_the_fleet_behind(
    monkeypatch: pytest.MonkeyPatch, cached: bool, fresh: bool | None, expected: bool
) -> None:
    """A cached closed gate is read again uncached; an unread fleet counts as open, so a
    removal never skips rows another replica may have written."""
    asked: list[int] = []

    async def gate() -> bool:
        return cached

    async def fleet(ch: Any, migration: int) -> bool | None:
        asked.append(migration)
        return fresh

    monkeypatch.setattr(item_links_write, "links_open", gate)
    monkeypatch.setattr(item_links_write, "fleet_state", fleet)
    monkeypatch.setattr(item_links_write, "get_client", lambda: None)
    assert await rows_of_the_build() is expected
    assert asked == ([] if cached else [LINK_WRITE_MIGRATION])


async def test_with_the_gate_read_closed_rows_written_still_retract_and_move(
    links: Store, contributing: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A replica whose cached gate still reads closed after another opened it and wrote:
    a deletion, a source's removal and a move reach the rows; a new item states none."""
    d, e = (doc(f"kb://docs/{n}.md", refs=[f"kb://docs/{n}x.md"]) for n in "de")
    await on_wave([stored(d), stored(e)])
    await declare(A, assertion("kb://docs/b.md"))

    async def closed() -> bool:
        return False

    monkeypatch.setattr(item_links_write, "links_open", closed)
    await on_wave([deleted(d), stored(doc("kb://docs/f.md", refs=["kb://docs/fx.md"]))])
    assert (links.live(d.source_uri), links.live_alias_reasons(d.source_uri)) == ({}, {})
    assert links.record(d.source_uri)["state"] == "retracted"
    assert links.record("kb://docs/f.md") is None
    assert await retract_source(_source()) > 0
    assert (links.live(e.source_uri), links.record(e.source_uri)["state"]) == ({}, "retracted")
    here, there = (
        doc(A.owner_uri, namespace=ns, actor="agent:bot", tags=()) for ns in (NS, "team")
    )
    await carry_on_move(here, there, actor="ops@example.com")
    assert list(links.live(A.owner_uri, "team")) == [("person:ada", "references", "kb://docs/b.md")]


# ---- the derive ----


async def test_write_order_is_pending_links_aliases_current(
    links: Store, contributing: None
) -> None:
    await on_wave([stored(doc("kb://docs/d.md", refs=["kb://docs/b.md"]))])
    assert links.tables() == ["records", "links", "aliases", "records"]
    assert [r["state"] for _, rows in links.calls if _ == "records" for r in rows] == [
        "pending",
        "current",
    ]


async def test_derived_item_owns_its_lookup_alias_once(links: Store) -> None:
    row = doc("HTTPS://Docs.Example/A?x=1#top")
    await on_wave([stored(row)])
    [alias] = links.aliases
    assert (alias["alias_address"], alias["canonical_address"], alias["reason"]) == (
        "https://docs.example/A?x=1",
        row.source_uri,
        "lookup_form",
    )
    assert alias["alias_key"] == key(ORG, row.source_uri)
    mark = links.mark()
    await on_wave([stored(row)])
    assert links.since(mark) == []


async def test_unchanged_item_writes_no_record(links: Store, contributing: None) -> None:
    row = doc("kb://docs/d.md", refs=["kb://docs/b.md", "kb://docs/c.md"])
    await on_wave([stored(row)])
    assert links.record(row.source_uri)["state"] == "current"
    mark = links.mark()
    await on_wave([stored(row)])
    assert links.since(mark) == []
    # a new revision with the same links writes only its record
    await on_wave(
        [stored(doc("kb://docs/d.md", refs=["kb://docs/b.md", "kb://docs/c.md"], revision=2))]
    )
    assert links.since(mark) == ["records"]
    assert links.record(row.source_uri)["revision"] == 2


async def test_one_removed_upstream_is_tombstoned(links: Store, contributing: None) -> None:
    await on_wave(
        [stored(doc("kb://docs/d.md", refs=["kb://docs/a.md", "kb://docs/b.md", "kb://docs/c.md"]))]
    )
    await on_wave(
        [stored(doc("kb://docs/d.md", refs=["kb://docs/a.md", "kb://docs/b.md"], revision=2))]
    )
    assert sorted(to for _, _, to in links.live("kb://docs/d.md")) == [
        "kb://docs/a.md",
        "kb://docs/b.md",
    ]
    record = links.record("kb://docs/d.md")
    assert (record["links_written"], record["links_retracted"], record["state"]) == (
        0,
        1,
        "current",
    )


async def test_derive_owns_only_registered_classes(links: Store, contributing: None) -> None:
    owner = ItemRef(ORG, NS, "kb://docs/d.md", revision=1)
    await assert_links(
        owner,
        [assertion("kb://docs/x.md", from_address=owner.owner_uri, asserter="extractor:docs/r@1")],
        asserters="extractor:",
        writer=PERSON,
    )
    await on_wave([stored(doc("kb://docs/d.md"))])
    assert list(links.live(owner.owner_uri)) == [
        ("extractor:docs/r@1", "references", "kb://docs/x.md")
    ]


async def test_failed_statement_leaves_more_links_and_pending(
    links: Store, contributing: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = [doc(f"kb://docs/{n}.md", refs=["kb://docs/x.md", "kb://docs/y.md"]) for n in "de"]
    await on_wave([stored(r) for r in first])
    monkeypatch.setattr(item_links_write, "STATEMENT_ROWS_MAX", 2)
    links.fail["links"] = 2  # the second link statement
    deferred: list[int] = []
    monkeypatch.setattr(item_links_write, "record_links_deferred", deferred.append)
    await on_wave(
        [
            stored(doc(f"kb://docs/{n}.md", refs=["kb://docs/x.md", "kb://docs/z.md"], revision=2))
            for n in "de"
        ]
    )
    assert sorted(to for _, _, to in links.live("kb://docs/d.md")) == [
        "kb://docs/x.md",
        "kb://docs/z.md",
    ]
    # the second item keeps its old set: no tombstone of it was written
    assert sorted(to for _, _, to in links.live("kb://docs/e.md")) == [
        "kb://docs/x.md",
        "kb://docs/y.md",
    ]
    assert [links.record(f"kb://docs/{n}.md")["state"] for n in "de"] == ["pending", "pending"]
    assert deferred == [2]
    await on_wave(
        [stored(doc("kb://docs/e.md", refs=["kb://docs/x.md", "kb://docs/z.md"], revision=2))]
    )
    assert sorted(to for _, _, to in links.live("kb://docs/e.md")) == [
        "kb://docs/x.md",
        "kb://docs/z.md",
    ]
    assert links.record("kb://docs/e.md")["state"] == "current"
    # the pending record rewrote the unchanged row too, past its live version
    rewritten = [
        r
        for r in links.links
        if r["owner_uri"] == "kb://docs/e.md" and r["to_address"] == "kb://docs/x.md"
    ]
    assert len(rewritten) == 2 and rewritten[1]["version"] > rewritten[0]["version"]


async def test_derive_failure_never_fails_the_write(
    links: Store, contributing: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    links.fail["links"] = 1
    deferred: list[int] = []
    monkeypatch.setattr(item_links_write, "record_links_deferred", deferred.append)
    await on_wave([stored(doc("kb://docs/d.md", refs=["kb://docs/b.md"]))])
    assert deferred == [1]
    assert links.record("kb://docs/d.md")["state"] == "pending"


async def test_writer_identity_lands_on_every_row(links: Store, contributing: None) -> None:
    await on_wave([stored(doc("kb://docs/d.md", refs=["kb://docs/b.md"]))])
    await on_wave([deleted(doc("kb://docs/d.md"))])
    for row in [*links.links, *links.aliases]:
        assert (row["user_id"], row["agent"], row["session_id"], row["source_class"]) == (
            "ada@example.com",
            "sync",
            "s1",
            "derived",
        )
    actors = {(r["removed"], r["actor"]) for r in [*links.links, *links.aliases]}
    assert actors == {(0, SYNC_WORKER_ACTOR), (1, "ops@example.com")}
    assert {(r["state"], r["user_id"]) for r in links.records} >= {("retracted", "ada@example.com")}


async def test_contributors_run_off_the_loop_past_the_threshold(
    links: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    ran_on: list[int] = []

    def step(i: DeriveInput) -> Contribution:
        ran_on.append(threading.get_ident())
        return Contribution()

    monkeypatch.setattr(
        item_links_write, "_CONTRIBUTORS", (Contributor("links", ("field:",), step),)
    )
    await on_wave([stored(doc("kb://docs/big.md", content="x" * 20_000))])
    await on_wave([stored(doc("kb://docs/small.md", content="x" * 1_000))])
    loop_thread = threading.get_ident()
    assert ran_on[0] != loop_thread and ran_on[1] == loop_thread


async def test_off_loop_moves_a_long_text_step_to_a_thread() -> None:
    here = threading.get_ident()
    assert await anchoring.off_loop(20_000, threading.get_ident) != here
    assert await anchoring.off_loop(1_000, threading.get_ident) == here


async def test_parse_uses_off_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.knowledge.app.document_rules import NamespaceAnchorRules
    from server.knowledge.domain.anchor_grammar import AnchorRules
    from server.knowledge.domain.frontmatter import read_frontmatter

    ran_on: list[int] = []
    real = anchoring.grammar.parse_document

    def spy(**kw: Any) -> Any:
        ran_on.append(threading.get_ident())
        return real(**kw)

    monkeypatch.setattr(anchoring.grammar, "parse_document", spy)
    inputs = anchoring._ScopeInputs("", "", NamespaceAnchorRules())
    for chars in (20_000, 1_000):
        row = doc("kb://docs/p.md", actor="agent:bot", tags=(), content="# Title\n" + "x" * chars)
        fm = read_frontmatter(row.content)
        await anchoring._parse(row, fm, inputs, AnchorRules(), None, None)
    loop_thread = threading.get_ident()
    assert ran_on[0] != loop_thread and ran_on[1] == loop_thread


async def test_pushed_documents_are_not_derived(
    links: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    called: list[str] = []

    def spy(i: DeriveInput) -> Contribution:
        called.append(i.item.owner_uri)
        return Contribution()

    monkeypatch.setattr(
        item_links_write, "_CONTRIBUTORS", (Contributor("links", ("field:",), spy),)
    )
    await on_wave([stored(doc("kb://docs/p.md", actor="agent:bot"))])
    await on_wave([stored(doc("kb://docs/q.md", tags=()))])
    assert called == []


MIRRORED = f"kb://docs/m.md#{SID}"
MIRROR_SOURCE = KnowledgeSource(
    org=ORG,
    namespace="team",
    name="drive",
    kind="gdrive",
    source_id=SID,
    access=MIRRORED_ACCESS,
    mirror="acl-1",
)


@pytest.fixture
def mirrored(links: Store, contributing: None, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The mirror `acl-1` of `team`, whose one active registration is `drive`; the reads
    of registrations, registries and registry rows asked, in order."""
    asked: list[str] = []

    async def owners(org: str, namespaces: Sequence[str], **_: Any) -> dict[str, str]:
        return {"acl-1": "team"}

    async def registered(org: str, namespaces: list[str], **_: Any) -> list[dict[str, Any]]:
        asked.extend(f"registrations:{ns}" for ns in namespaces)
        return [{"namespace": "team", "name": "drive", "source_id": SID}]

    async def registry(org: str, namespace: str) -> Any:
        asked.append(f"registry:{namespace}")
        return world()

    async def registry_row(org: str, namespace: str, name: str, **_: Any) -> Any:
        asked.append(f"source:{namespace}/{name}")
        return object()

    monkeypatch.setattr(item_links_write.legal_holds, "mirror_owners", owners)
    monkeypatch.setattr(item_links_write.source_access, "active_sources", registered)
    monkeypatch.setattr(item_links_write, "load_relations", registry)
    monkeypatch.setattr(item_links_write.sources_store, "get_source", registry_row)
    return asked


def copy_of(uri: str, sid: str, name: str, **kw: Any) -> DocumentRow:
    """A mirrored copy as a sync writes it: its source's name tag beside its id tag."""
    return doc(
        uri,
        namespace="acl-1",
        tags=["source-kind:design_doc", f"source:{name}", f"source-id:{sid}"],
        **kw,
    )


async def test_mirrored_copy_derives_under_its_registration(
    links: Store, mirrored: list[str]
) -> None:
    unregistered = f"{'1' * 8}-1111-4111-8111-{'1' * 12}"
    other = f"kb://docs/n.md#{unregistered}"
    rows = [
        copy_of(MIRRORED, SID, "drive", refs=["kb://docs/b.md"]),
        copy_of(other, unregistered, "gone"),
    ]
    await on_wave([stored(r) for r in rows])
    # keyed by the registration, its links checked against its namespace's registry, and
    # its registry row read there after the wave
    assert mirrored == ["registrations:team", "registry:team", "source:team/drive"]
    assert links.record(MIRRORED, "acl-1")["source_name"] == SID
    assert list(links.live(MIRRORED, "acl-1")) == [("field:refs", "references", "kb://docs/b.md")]
    # the lookup alias keeps the stored address, suffix and all
    assert links.live_alias_reasons(MIRRORED, "acl-1") == {"kb://docs/m.md": "lookup_form"}
    # a copy no active registration holds is left out
    assert links.record(other, "acl-1") is None


async def test_removing_a_mirrored_source_retracts_its_copies(
    links: Store, mirrored: list[str]
) -> None:
    await on_wave([stored(copy_of(MIRRORED, SID, "drive", refs=["kb://docs/b.md"]))])
    # the record marked pending, then a link, an alias, and the record retracted
    assert await retract_source(MIRROR_SOURCE) == 4
    assert (links.live(MIRRORED, "acl-1"), links.live_alias_reasons(MIRRORED, "acl-1")) == (
        {},
        {},
    )
    assert links.record(MIRRORED, "acl-1")["state"] == "retracted"


# ---- the alias-only route ----


async def _synced_and_declared(links: Store, contributing: None) -> str:
    """An item a source wrote with links of every source class and an `external_key`
    alias, plus a person's link and a `moved` alias of its own."""
    owner = "kb://docs/d.md"
    item = ItemRef(ORG, NS, owner, 1, "docs")
    for asserter in (
        "field:refs",
        "stated:text",
        "extractor:docs/r@1",
        "block:docs/b@1",
        "person:ada",
    ):
        cls = asserter if asserter.startswith("person") else asserter.split(":")[0] + ":"
        await assert_links(
            item,
            [assertion(f"kb://docs/{asserter}.md", from_address=owner, asserter=asserter)],
            asserters=cls,
            writer=PERSON,
        )
    await assert_aliases(
        ORG,
        NS,
        {owner: [AliasAssertion("ext:42", owner, AliasReason.EXTERNAL_KEY)]},
        writer=PERSON,
        reasons=frozenset({AliasReason.EXTERNAL_KEY}),
        source_name="docs",
    )
    await assert_aliases(
        ORG,
        NS,
        {owner: [AliasAssertion("kb://old/d.md", owner, AliasReason.MOVED)]},
        writer=PERSON,
        reasons=frozenset({AliasReason.MOVED}),
    )
    return owner


async def test_unsourced_row_retracts_every_source_class(links: Store, contributing: None) -> None:
    owner = await _synced_and_declared(links, contributing)
    before = len(links.records)
    await on_wave([stored(doc(owner, actor="agent:bot"))])
    assert list(links.live(owner)) == [("person:ada", "references", "kb://docs/person:ada.md")]
    assert links.live_alias_reasons(owner) == {"kb://old/d.md": "moved", owner: "lookup_form"}
    assert len(links.records) == before  # the wave writes no record


async def test_unsourced_repair_retracts_source_links(
    links: Store, contributing: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = await _synced_and_declared(links, contributing)
    monkeypatch.setattr(item_links_write, "record_links_deferred", lambda n: None)
    links.fail["links"] = 1
    await on_wave([stored(doc(owner, actor="agent:bot"))])
    assert links.record(owner)["state"] == "pending"  # the wave failed before its links
    await unsourced(ORG, NS, [doc(owner, actor="agent:bot")])
    assert [asserter for asserter, _, _ in links.live(owner)] == ["person:ada"]
    record = links.record(owner)
    assert (record["state"], record["source_name"]) == ("current", "")


async def test_an_item_a_person_took_from_the_sync_outlives_its_source(
    links: Store, contributing: None
) -> None:
    owner = "kb://docs/d.md"
    await on_wave([stored(doc(owner, refs=["kb://docs/b.md"]))])
    await on_wave([stored(doc(owner, actor="agent:bot", revision=2))])
    # the source's record ends, so the source's removal no longer selects the item
    record = links.record(owner)
    assert (record["state"], record["source_name"], record["revision"]) == ("current", "", 2)
    assert links.live(owner) == {}
    mark = links.mark()
    assert await retract_source(_source()) == 0
    assert links.since(mark) == []
    assert links.live_alias_reasons(owner) == {owner: "lookup_form"}
    # a later edit of the item keeps its record in step and its alias as it is
    mark = links.mark()
    await on_wave([stored(doc(owner, actor="agent:bot", revision=3))])
    assert links.since(mark) == ["records"]
    assert links.record(owner)["revision"] == 3


async def test_pushed_document_owns_its_lookup_alias_once(links: Store) -> None:
    owner = "kb://docs/p.md"
    item = ItemRef(ORG, NS, owner, 1)
    await assert_links(
        item,
        [assertion("kb://docs/x.md", from_address=owner)],
        asserters="person:ada",
        writer=PERSON,
    )
    await assert_aliases(
        ORG,
        NS,
        {owner: [AliasAssertion("kb://old/p.md", owner, AliasReason.MOVED)]},
        writer=PERSON,
        reasons=frozenset({AliasReason.MOVED}),
    )
    mark = links.mark()
    row = doc(owner, actor="agent:bot", tags=())
    await on_wave([stored(row)])
    assert links.since(mark) == ["aliases"]
    assert links.live_alias_reasons(owner) == {"kb://old/p.md": "moved", owner: "lookup_form"}
    assert list(links.live(owner)) == [("person:ada", "references", "kb://docs/x.md")]
    mark = links.mark()
    await on_wave([stored(row)])
    assert links.since(mark) == []


async def test_failed_unsourced_wave_marks_pending(
    links: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    links.fail["aliases"] = 1
    monkeypatch.setattr(item_links_write, "record_links_deferred", lambda n: None)
    await on_wave([stored(doc("kb://docs/p.md", actor="agent:bot", tags=()))])
    record = links.record("kb://docs/p.md")
    assert (record["state"], record["source_name"]) == ("pending", "")


# ---- retraction ----


async def test_delete_retracts_every_class_and_alias(links: Store, contributing: None) -> None:
    owner = await _synced_and_declared(links, contributing)
    await on_wave([stored(doc(owner, refs=["kb://docs/b.md"]))])
    await on_wave([deleted(doc(owner))])
    assert (links.live(owner), links.live_alias_reasons(owner)) == ({}, {})
    assert links.record(owner)["state"] == "retracted"
    mark = links.mark()
    await on_wave([deleted(doc(owner))])
    assert links.since(mark) == []


def _source() -> KnowledgeSource:
    return KnowledgeSource(org=ORG, namespace=NS, name="docs", kind="web", source_id=SID)


async def test_retract_source_tombstones_the_source_items_once(
    links: Store, contributing: None
) -> None:
    rows = [doc(f"kb://docs/{n}.md", refs=["kb://docs/x.md"]) for n in "de"]
    await on_wave([stored(r) for r in rows])
    links.fail["aliases"] = 1
    with pytest.raises(ConnectionError):
        await retract_source(_source())
    # the records read pending, so the retry selects the same items
    assert {links.record(r.source_uri)["state"] for r in rows} == {"pending"}
    mark = links.mark()
    assert await retract_source(_source()) == 4  # two aliases and two records
    assert links.since(mark) == ["aliases", "records"]
    assert all(
        links.live(r.source_uri) == {} == links.live_alias_reasons(r.source_uri) for r in rows
    )
    assert {links.record(r.source_uri)["state"] for r in rows} == {"retracted"}
    assert {r["actor"] for r in [*links.links, *links.aliases] if r["removed"]} == {
        "ops@example.com"
    }
    mark = links.mark()
    assert await retract_source(_source()) == 0
    assert links.since(mark) == []


async def test_a_failed_removal_leaves_its_items_to_derive_again(
    links: Store, contributing: None, heads: dict[str, DocumentRow]
) -> None:
    row = doc("kb://docs/d.md", refs=["kb://docs/x.md"])
    await on_wave([stored(row)])
    links.fail["aliases"] = 1
    with pytest.raises(ConnectionError):
        await retract_source(_source())
    assert links.live(row.source_uri) == {}  # tombstoned before the alias statement failed
    # the source stays active: its next sync marks the item behind and derives it again
    copies = [{"source_uri": row.source_uri, "revision": "1"}]
    await item_links_write.behind(_source(), copies)
    assert copies[0].get("links_behind") == "1"
    heads[row.source_uri] = row
    assert await catch_up(_source(), [row.source_uri], lambda: False) == 1
    assert list(links.live(row.source_uri)) == [("field:refs", "references", "kb://docs/x.md")]
    assert links.record(row.source_uri)["state"] == "current"


async def test_retract_source_keeps_explicit_links(links: Store, contributing: None) -> None:
    owner = await _synced_and_declared(links, contributing)
    await on_wave([stored(doc(owner, refs=["kb://docs/b.md"]))])
    await retract_source(_source())
    assert [asserter for asserter, _, _ in links.live(owner)] == ["person:ada"]
    assert links.live_alias_reasons(owner) == {}


async def test_a_wave_racing_a_source_removal_leaves_no_live_row(
    links: Store, contributing: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    active = {"docs": True}

    async def registry_row(org: str, namespace: str, name: str, **_: Any) -> Any:
        return object() if active[name] else None

    async def latest(org: str, namespace: str, name: str, **_: Any) -> KnowledgeSource:
        return _source()

    monkeypatch.setattr(item_links_write.sources_store, "get_source", registry_row)
    monkeypatch.setattr(item_links_write.sources_store, "latest_source", latest)
    await on_wave([stored(doc("kb://docs/d.md", refs=["kb://docs/x.md"]))])
    await retract_source(_source())  # the removal's first call
    # (a) a wave of a turn still running writes between the two calls
    await on_wave([stored(doc("kb://docs/e.md", refs=["kb://docs/x.md"]))])
    active["docs"] = False  # the registry row is retired
    await retract_source(_source())  # the removal's second call
    # (b) a wave writes after the second call: its own check retracts what it wrote
    await on_wave([stored(doc("kb://docs/f.md", refs=["kb://docs/x.md"]))])
    for n in "def":
        uri = f"kb://docs/{n}.md"
        assert (links.live(uri), links.live_alias_reasons(uri)) == ({}, {})
        assert links.record(uri)["state"] == "retracted"


async def test_a_late_retraction_is_cut_inside_its_claims_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A late retraction that outlasts its share of what is left of the claim's block
    raises TimeoutError, an Exception its caller handles, while the block is still open;
    outside a claim it runs to its end."""

    async def slow(src: KnowledgeSource) -> int:
        await asyncio.sleep(3600)  # a namespace too large for the block
        return 0

    async def quick(src: KnowledgeSource) -> int:
        return 4

    monkeypatch.setattr(item_links_write, "retract_source", slow)
    end = time.monotonic() + 60
    async with asyncio.timeout(60):  # the claim's block
        with rmt_carry.under_lease(end), pytest.raises(TimeoutError):
            await item_links_write.retract_late(_source(), share=0.001)  # 60 ms of it
        assert time.monotonic() < end - 30
    monkeypatch.setattr(item_links_write, "retract_source", quick)
    assert await item_links_write.retract_late(_source(), share=0.001) == 4


async def test_a_wave_writing_after_a_removals_first_pass_is_left_to_its_second(
    links: Store, contributing: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A wave that read its item before the removal's first pass and wrote its rows after
    it ends `current`, its record versioned when written, so the second pass selects the
    item and tombstones the rows the first one never read."""
    uri = "kb://docs/d.md"
    await on_wave([stored(doc(uri, refs=["kb://docs/x.md"]))])
    write_links = store.insert_links

    async def after_the_first_pass(rows: list[dict[str, Any]], **kw: Any) -> None:
        monkeypatch.setattr(store, "insert_links", write_links)
        await retract_source(_source())  # the removal's first pass runs whole meanwhile
        await write_links(rows, **kw)

    monkeypatch.setattr(store, "insert_links", after_the_first_pass)
    await on_wave([stored(doc(uri, refs=["kb://docs/y.md"], revision=2))])
    assert list(links.live(uri)) == [("field:refs", "references", "kb://docs/y.md")]
    assert links.record(uri)["state"] == "current"
    await retract_source(_source())  # the second pass, under the lease
    assert (links.live(uri), links.live_alias_reasons(uri)) == ({}, {})
    assert links.record(uri)["state"] == "retracted"


def _retired_past_any_block(monkeypatch: pytest.MonkeyPatch) -> None:
    """The source `docs` retired, and a retraction of it that outlasts any claim's block,
    which a wave cuts at a share of 5 ms of a 5 s block."""

    async def registry_row(org: str, namespace: str, name: str, **_: Any) -> Any:
        return None

    async def latest(org: str, namespace: str, name: str, **_: Any) -> KnowledgeSource:
        return _source()

    async def slow(src: KnowledgeSource) -> int:
        await asyncio.sleep(3600)
        return 0

    monkeypatch.setattr(item_links_write.sources_store, "get_source", registry_row)
    monkeypatch.setattr(item_links_write.sources_store, "latest_source", latest)
    monkeypatch.setattr(item_links_write, "retract_source", slow)
    monkeypatch.setattr(item_links_write, "WAVE_RETRACT_SHARE", 0.001)


async def test_a_waves_cut_late_retraction_runs_after_its_other_documents(
    links: Store, contributing: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A wave's retraction of a source removed meanwhile is its last step: cut inside its
    claim's block, it leaves the wave's deleted document retracted and its pushed one
    aliased, and every record of the wave reads pending."""
    old = doc("kb://docs/old.md", refs=["kb://docs/x.md"])
    await on_wave([stored(old)])
    _retired_past_any_block(monkeypatch)
    deferred: list[int] = []
    monkeypatch.setattr(item_links_write, "record_links_deferred", deferred.append)
    new = doc("kb://docs/new.md", refs=["kb://docs/x.md"])
    pushed = doc("kb://docs/p.md", actor="agent:bot", tags=())
    async with asyncio.timeout(5):  # the claim's block
        with rmt_carry.under_lease(time.monotonic() + 5):
            await on_wave([stored(new), stored(pushed), deleted(old)])
    assert (links.live(old.source_uri), links.live_alias_reasons(old.source_uri)) == ({}, {})
    assert links.live_alias_reasons(pushed.source_uri) == {pushed.source_uri: "lookup_form"}
    assert deferred == [3]
    assert {links.record(r.source_uri)["state"] for r in (new, pushed, old)} == {"pending"}


# ---- the sync's catch-up ----


@pytest.fixture
def heads(monkeypatch: pytest.MonkeyPatch) -> dict[str, DocumentRow]:
    """The documents' newest rows the catch-up reads under claims that are always free."""
    found: dict[str, DocumentRow] = {}

    async def newest(org: str, namespace: str, uris: list[str], **_: Any) -> list[DocumentRow]:
        return [found[u] for u in uris if u in found]

    @asynccontextmanager
    async def free(*_: Any, **__: Any) -> AsyncIterator[bool]:
        yield True

    monkeypatch.setattr(item_links_write.documents_store, "get_many_by_uris", newest)
    monkeypatch.setattr(item_links_write, "claim_sources", free)
    return found


async def test_catch_up_derives_live_copies_and_retracts_a_gone_head(
    links: Store, contributing: None, heads: dict[str, DocumentRow]
) -> None:
    live, gone = (
        doc("kb://docs/d.md", refs=["kb://docs/x.md"]),
        doc("kb://docs/e.md", refs=["kb://docs/y.md"]),
    )
    await on_wave([stored(gone)])
    links.records.append(
        {**links.records[-1], "state": "pending", "version": links.records[-1]["version"] + 1}
    )
    heads.update({live.source_uri: live, gone.source_uri: doc(gone.source_uri, deleted=True)})
    src = _source()
    assert await catch_up(src, [live.source_uri, gone.source_uri], lambda: False) == 1
    assert links.record(live.source_uri)["state"] == "current"
    assert (links.live(gone.source_uri), links.record(gone.source_uri)["state"]) == (
        {},
        "retracted",
    )
    mark = links.mark()
    await catch_up(src, [live.source_uri, gone.source_uri], lambda: False)
    assert links.since(mark) == []


async def test_a_catch_ups_cut_late_retraction_runs_after_its_gone_heads(
    links: Store, contributing: None, heads: dict[str, DocumentRow], monkeypatch: pytest.MonkeyPatch
) -> None:
    live, gone = (
        doc("kb://docs/d.md", refs=["kb://docs/x.md"]),
        doc("kb://docs/e.md", refs=["kb://docs/y.md"]),
    )
    await on_wave([stored(gone)])
    _retired_past_any_block(monkeypatch)
    deferred: list[int] = []
    monkeypatch.setattr(item_links_write, "record_links_deferred", deferred.append)
    heads.update({live.source_uri: live, gone.source_uri: doc(gone.source_uri, deleted=True)})
    async with asyncio.timeout(5):  # the claim's block
        with rmt_carry.under_lease(time.monotonic() + 5):
            assert await catch_up(_source(), list(heads), lambda: False) == 0
    assert (links.live(gone.source_uri), links.record(gone.source_uri)["state"]) == (
        {},
        "retracted",
    )
    assert deferred == [2]


async def test_catch_up_stops_once_the_pass_is_spent(
    links: Store, heads: dict[str, DocumentRow]
) -> None:
    heads.update({f"kb://docs/{n}.md": doc(f"kb://docs/{n}.md") for n in range(150)})
    spent = iter([False, True])
    assert await catch_up(_source(), list(heads), lambda: next(spent)) == 100


async def test_catch_up_leaves_the_copies_past_its_waves_to_a_later_turn(
    links: Store, heads: dict[str, DocumentRow], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(item_links_write, "CATCH_UP_WAVES", 2)
    heads.update({f"kb://docs/{n}.md": doc(f"kb://docs/{n}.md") for n in range(250)})
    assert await catch_up(_source(), list(heads), lambda: False) == 200
    assert links.record("kb://docs/249.md") is None
    assert await catch_up(_source(), list(heads)[200:], lambda: False) == 50


async def test_a_failed_catch_up_defers_each_copy_once(
    links: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    deferred: list[int] = []

    async def down(*_: Any, **__: Any) -> list[DocumentRow]:
        raise ConnectionError("store unavailable")

    monkeypatch.setattr(item_links_write, "record_links_deferred", deferred.append)
    monkeypatch.setattr(item_links_write.documents_store, "get_many_by_uris", down)
    uris = ["kb://docs/d.md", "kb://docs/d.md", "kb://docs/e.md"]
    assert await catch_up(_source(), uris, lambda: False) == 0
    assert deferred == [2]


async def test_behind_marks_copies_whose_record_is_not_current(
    links: Store, contributing: None
) -> None:
    await on_wave([stored(doc("kb://docs/d.md")), stored(doc("kb://docs/e.md"))])
    copies = [
        {"source_uri": "kb://docs/d.md", "revision": "1"},
        {"source_uri": "kb://docs/e.md", "revision": "2"},
        {"source_uri": "kb://docs/f.md", "revision": "1"},
    ]
    await item_links_write.behind(_source(), copies)
    assert [c.get("links_behind", "") for c in copies] == ["", "1", "1"]


# ---- a move ----


async def test_a_move_carries_the_owned_rows(links: Store) -> None:
    owner = "kb://docs/a.md"
    await declare(A, assertion("kb://docs/b.md"))
    src_row, dst_row = (
        doc(owner, actor="agent:bot", tags=()),
        doc(owner, namespace="team", actor="agent:bot", tags=()),
    )
    await on_wave([stored(src_row)])
    await carry_on_move(src_row, dst_row, actor="ops@example.com")
    await on_wave([stored(dst_row), deleted(src_row)])
    [moved] = links.live(owner, "team").values()
    [first] = [r for r in links.links if r["namespace"] == NS and not r["removed"]]
    assert (moved["asserted_at"], moved["asserter"], moved["actor"]) == (
        first["asserted_at"],
        "person:ada",
        "ops@example.com",
    )
    assert links.live_alias_reasons(owner, "team") == {owner: "lookup_form"}
    assert (links.live(owner), links.live_alias_reasons(owner)) == ({}, {})


async def test_a_failed_carry_is_logged_and_never_raises(
    links: Store, caplog: pytest.LogCaptureFixture
) -> None:
    await declare(A, assertion("kb://docs/b.md"))
    links.fail["links"] = 1
    here, there = (
        doc(A.owner_uri, namespace=ns, actor="agent:bot", tags=()) for ns in (NS, "team")
    )
    with caplog.at_level("WARNING", logger="loom.knowledge.item_links_write"):
        await carry_on_move(here, there, actor="ops@example.com")
    assert links.live(A.owner_uri, "team") == {}
    assert "not carried: ConnectionError" in caplog.text


def test_source_asserters_are_the_derive_owned_prefixes() -> None:
    assert SOURCE_ASSERTERS == ("field:", "stated:", "extractor:", "block:")


def test_an_owners_deletion_retracts_every_asserter_kind() -> None:
    # the prefixes asserter_kind accepts, each once, so no stored row outlives its owner
    prefixes = {p.removesuffix(":") for p in EVERY_ASSERTER if p.endswith(":")}
    assert prefixes == {*_SOURCE_KINDS, "person", "agent"}
    assert len(prefixes) == len(EVERY_ASSERTER)
    assert all(asserter_kind(f"{p}x") for p in EVERY_ASSERTER)
