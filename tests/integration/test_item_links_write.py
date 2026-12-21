"""The link writer against a ClickHouse server, through its store calls in this process
(`tests/integration/_in_process.py`), with the gate open and the relation registry the
unit tests use: a reader during a rewrite of an item's set sees the old set or the new
one; a deleted document's rows go both ways and its purge leaves none of them, while a
link another item owns toward it stays; a namespace's erasure leaves no residue of the
rows the writer stored; a source's removal tombstones its items' rows and a second one
writes none; an item a person's edit took from the sync keeps its lookup alias when the
source goes; one org's write never reads or tombstones another's rows; the owned reads
are keyed by owner; a declared link is stored without its signature parameters.

A defect these fail on: a rewrite that splits an item over two statements; a tombstone
that misses an end row; a census entry or a purge that misses a table the writer fills;
a retraction statement that selects nothing, or selects again what it retracted, or
selects an item the source no longer wrote; a read or a statement scoped by namespace
alone; a read that scans the namespace instead of the owners' granules; a signature
stored or keyed. Skips without LOOM_CH_HOST."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import Iterator, Mapping, Sequence
from typing import Any

import pytest

from server.core.datetimes import naive_utc_now_ms
from server.erasure.store import census, steps_item_links
from server.knowledge.app import item_links_write
from server.knowledge.app.document_effects import WriteContext
from server.knowledge.app.item_links_write import assert_links, on_wave, retract_source
from server.knowledge.domain.addresses import key
from server.knowledge.domain.item_links import (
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
    WriteCounts,
    Writer,
)
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR, KnowledgeSource
from server.knowledge.store import document_purge
from server.knowledge.store import item_links as store
from server.knowledge.store.documents import DocumentRow
from server.knowledge.store.item_links import alias_row, link_row
from server.memory.domain.provenance import pipeline_actor_var
from tests.fixtures.links.relation_seed_world import world as relation_world
from tests.integration._in_process import stores
from tests.integration._resources import unique_org

pytestmark = pytest.mark.usefixtures("ch_target_required")

NS = "pub"
PERSON = Writer(actor="ada@example.com", source_class="user", user_id="ada@example.com")
REMOVER = "ops@example.com"
# The tables whose rows an item owns, and the column naming the owner.
OWNED = (
    ("loom.item_links", "owner_uri"),
    ("loom.item_link_ends", "owner_uri"),
    ("loom.address_aliases", "owner_uri"),
    ("loom.address_alias_owners", "owner_uri"),
    ("loom.item_derivations", "source_uri"),
)


def _refs(i: DeriveInput) -> Contribution:
    return Contribution(
        links=tuple(
            LinkAssertion(
                "references", i.owner_address, to, Basis.DECLARED, Authority.LEAD, "field:refs"
            )
            for to in i.metadata.get("refs", [])
        )
    )


@pytest.fixture
def writers(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The gate open, the unit tests' registry, a contributor stating each `refs` entry
    of a source item's metadata, and the remover as the writing principal."""

    async def opened() -> bool:
        return True

    async def registry(org: str, namespace: str) -> Any:
        return relation_world()

    monkeypatch.setattr(item_links_write, "links_open", opened)
    monkeypatch.setattr(item_links_write, "may_hold_rows", opened)
    monkeypatch.setattr(item_links_write, "load_relations", registry)
    monkeypatch.setattr(
        item_links_write, "_CONTRIBUTORS", (Contributor("links", ("field:",), _refs),)
    )
    token = pipeline_actor_var.set(REMOVER)
    yield
    pipeline_actor_var.reset(token)


def _row(org: str, uri: str, *, ns: str = NS, refs: Sequence[str] = ()) -> DocumentRow:
    """A row the source `docs` synced."""
    return DocumentRow(
        org=org,
        namespace=ns,
        source_uri=uri,
        doc_id=f"id-{uuid.uuid4().hex[:8]}",
        title="Title",
        content="text",
        tags=["source:docs"],
        metadata=json.dumps({"refs": list(refs)}),
        version=1,
        ingested_at=naive_utc_now_ms(),
        actor=SYNC_WORKER_ACTOR,
        source_class="derived",
        revision=1,
        content_sha256="sha-1",
        agent="sync",
        user_id="ada@example.com",
        session_id="s1",
    )


def _stored(row: DocumentRow) -> WriteContext:
    return WriteContext(row.org, row.namespace, row.source_uri, "test", row.actor, None, row)


async def _declare(org: str, owner: str, *to: str, ns: str = NS) -> WriteCounts:
    """A person's links from `owner` to each of `to`: the whole set of their class."""
    links = [
        LinkAssertion("references", owner, t, Basis.DECLARED, Authority.LEAD, "person:ada")
        for t in to
    ]
    return await assert_links(
        ItemRef(org, ns, owner, 1), links, asserters="person:ada", writer=PERSON
    )


def _count(ch_client: Any, table: str, where: str, params: dict[str, Any]) -> int:
    return int(
        ch_client.query(
            f"SELECT count() FROM {table} WHERE org = {{org:String}} AND {where}",
            parameters=params,
        ).result_rows[0][0]
    )


def _live(rows: Mapping[Any, LiveRow | LiveAlias]) -> set[str]:
    """The live rows' addresses: a link's target, an alias's own address."""
    return {
        r.to_address if isinstance(r, LiveRow) else r.alias_address
        for r in rows.values()
        if not r.removed
    }


async def test_reader_during_a_resync_sees_three_or_two(writers: None, ch_client: Any) -> None:
    org, owner = unique_org("linkread"), "kb://docs/r.md"
    three = [f"kb://docs/t{n}.md" for n in range(3)]
    seen: list[int] = []
    done = asyncio.Event()
    params = {"org": org, "end": key(org, owner)}

    def live_ends() -> int:
        return int(
            ch_client.query(
                "SELECT count() FROM loom.item_link_ends FINAL WHERE org = {org:String} "
                "AND end_key = {end:UInt64} AND direction = 'out' AND removed = 0",
                parameters=params,
            ).result_rows[0][0]
        )

    async def reader() -> None:
        while not done.is_set():
            seen.append(await asyncio.to_thread(live_ends))

    async with stores():
        await _declare(org, owner, *three)
        task = asyncio.create_task(reader())
        try:
            for _ in range(5):
                await _declare(org, owner, *three[:2])
                await _declare(org, owner, *three)
        finally:
            done.set()
            await task
    assert seen and set(seen) <= {2, 3}, seen


async def test_a_deleted_documents_rows_go_both_ways_and_its_purge_leaves_none(
    writers: None, ch_client: Any
) -> None:
    org = unique_org("linkpurge")
    d, e = "kb://docs/d.md", "kb://docs/e.md"
    row = _row(org, d, refs=["kb://docs/x.md"])
    async with stores():
        await on_wave([_stored(row)])  # a link out of d, its lookup alias, its record
        await _declare(org, d, "kb://docs/y.md")  # a person's link out of d
        await _declare(org, e, d)  # e's link toward d, which e owns
        await on_wave([WriteContext.deleted(row, route="test", actor=REMOVER)])
        owned = await store.live_owned(org, NS, [d, e])
        aliases = await store.live_aliases(org, NS, [d])
        record = (await store.derivation_records(org, NS, [d]))[d]
        await document_purge.purge_documents(
            org,
            NS,
            [d],
            removed_doc_ids={d: {row.doc_id}},
            removed_at={d: naive_utc_now_ms()},
            vectors="now",
        )
    assert _live(owned[d]) == set() and _live(aliases[d]) == set()
    assert _live(owned[e]) == {d}
    assert record.state == "retracted"
    params = {"org": org, "u": d}
    for table, owner in OWNED:
        assert _count(ch_client, table, f"{owner} = {{u:String}}", params) == 0, table
    toward = {"org": org, "u": e}
    assert _count(ch_client, "loom.item_link_ends", "owner_uri = {u:String}", toward) == 2


async def test_a_namespace_erasure_leaves_no_link_residue(writers: None) -> None:
    org = unique_org("linkns")
    ns = f"ns-{uuid.uuid4().hex[:6]}"
    tables = {table for table, _ in OWNED}
    async with stores():
        await on_wave([_stored(_row(org, "kb://docs/d.md", ns=ns, refs=["kb://docs/x.md"]))])
        await _declare(org, "kb://docs/e.md", "kb://docs/x.md", "kb://docs/y.md", ns=ns)
        await _declare(org, "kb://docs/e.md", "kb://docs/x.md", ns=ns)  # and a tombstone
        before = await census.residue_census(org, "namespace", ns)
        await steps_item_links.delete_links_by_namespace(org, ns)
        await steps_item_links.delete_facets_by_namespace(org, ns)
        await steps_item_links.delete_audits_by_namespace(org, ns)
        after = await census.residue_census(org, "namespace", ns)
    assert {t for t, n in before.items() if n} >= tables
    assert {t: n for t, n in after.items() if t in tables and n} == {}


async def test_a_source_removal_retracts_its_items_rows_and_a_second_writes_none(
    writers: None,
) -> None:
    org = unique_org("linkremove")
    rows = [_row(org, f"kb://docs/{n}.md", refs=["kb://docs/x.md"]) for n in "ab"]
    uris = [r.source_uri for r in rows]
    src = KnowledgeSource(
        org=org, namespace=NS, name="docs", kind="web", source_id=str(uuid.uuid4())
    )
    async with stores():
        await on_wave([_stored(r) for r in rows])
        await _declare(org, uris[0], "kb://docs/y.md")  # a declarer's link stays
        first = await retract_source(src)
        second = await retract_source(src)
        owned = await store.live_owned(org, NS, uris)
        aliases = await store.live_aliases(org, NS, uris)
        records = await store.derivation_records(org, NS, uris)
    assert first > 0 and second == 0
    assert [_live(owned[u]) for u in uris] == [{"kb://docs/y.md"}, set()]
    assert all(_live(aliases[u]) == set() for u in uris)
    assert {r.state for r in records.values()} == {"retracted"}
    gone = [r for u in uris for r in owned[u].values() if r.removed]
    assert {(r.actor, r.user_id) for r in gone} == {(REMOVER, "ada@example.com")}


async def test_an_item_a_person_edited_keeps_its_lookup_alias_past_its_source(
    writers: None,
) -> None:
    org, uri = unique_org("linkedit"), "kb://docs/e.md"
    synced = _row(org, uri, refs=["kb://docs/x.md"])
    edited = synced.model_copy(
        update={
            "actor": PERSON.actor,
            "source_class": "user",
            "revision": 2,
            "content_sha256": "sha-2",
        }
    )
    src = KnowledgeSource(
        org=org, namespace=NS, name="docs", kind="web", source_id=str(uuid.uuid4())
    )
    async with stores():
        await on_wave([_stored(synced)])
        await on_wave([_stored(edited)])  # the sync's link goes, its record ends
        removed = await retract_source(src)
        owned = await store.live_owned(org, NS, [uri])
        aliases = await store.live_aliases(org, NS, [uri])
        record = (await store.derivation_records(org, NS, [uri]))[uri]
    assert removed == 0
    assert _live(owned[uri]) == set() and _live(aliases[uri]) == {uri}
    assert (record.state, record.source_name, record.revision) == ("current", "", 2)


async def test_one_orgs_write_never_reads_or_tombstones_anothers_rows(
    writers: None, ch_client: Any
) -> None:
    a, b = unique_org("linkorga"), unique_org("linkorgb")
    owner = "kb://docs/same.md"
    async with stores():
        for org in (a, b):
            await _declare(org, owner, "kb://docs/x.md", "kb://docs/y.md")
        counts = await _declare(a, owner, "kb://docs/x.md")
        in_a = await store.live_owned(a, NS, [owner])
        in_b = await store.live_owned(b, NS, [owner])
    assert counts.retracted == 1
    assert _live(in_a[owner]) == {"kb://docs/x.md"}
    assert _live(in_b[owner]) == {"kb://docs/x.md", "kb://docs/y.md"}
    assert {r.from_key for r in in_b[owner].values()} == {key(b, owner)}
    params = {"org": b, "u": owner}
    assert _count(ch_client, "loom.item_links", "owner_uri = {u:String}", params) == 2


_GRANULES = re.compile(r"Granules: (\d+)/(\d+)")


def _primary_key_read(
    ch_client: Any, sql: str, params: dict[str, Any]
) -> tuple[list[str], int, int]:
    """The primary key columns `sql`'s read conditions on, and the granules it selects of
    the granules there are (`EXPLAIN indexes = 1`)."""
    plan = [
        str(r[0])
        for r in ch_client.query(f"EXPLAIN indexes = 1 {sql}", parameters=params).result_rows
    ]
    at = next(i for i, line in enumerate(plan) if line.strip() == "PrimaryKey")
    block = plan[at + 1 :]
    end = next(
        (i for i, line in enumerate(block) if line.strip() in ("Skip", "MinMax", "Partition")),
        len(block),
    )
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
    return keys, selected, total


async def test_owned_reads_are_keyed_by_owner(ch_client: Any) -> None:
    """Over a namespace of 20,000 items, ten owners' links and aliases are read from their
    own granules: the key condition holds `owner_uri`, and the granules read follow the
    owners asked, not the namespace."""
    org, ns = unique_org("linkkeyed"), f"ns-{uuid.uuid4().hex[:6]}"
    owners = [f"kb://docs/{n:05d}.md" for n in range(20_000)]
    writer, at = PERSON, naive_utc_now_ms()
    links = [
        link_row(
            ItemRef(org, ns, o, 1),
            LinkAssertion(
                "references", o, f"kb://docs/t{t}.md", Basis.DECLARED, Authority.LEAD, "person:ada"
            ),
            writer,
            asserted_at=at,
            version=1,
        )
        for o in owners
        for t in range(5)
    ]
    aliases = [
        alias_row(
            ItemRef(org, ns, o, 1),
            writer,
            alias_address=f"{o}{suffix}",
            canonical_address=o,
            reason=AliasReason.MOVED,
            asserted_at=at,
            version=1,
        )
        for o in owners
        for suffix in (".old", ".older")
    ]
    for table, rows in (("loom.item_links", links), ("loom.address_aliases", aliases)):
        ch_client.insert(table, [list(r.values()) for r in rows], column_names=list(rows[0]))
    asked = owners[::2_000]
    params = {"org": org, "ns": ns, "owners": asked}
    for sql in (store._LIVE_OWNED, store._LIVE_ALIASES):
        keys, selected, total = _primary_key_read(ch_client, sql, params)
        assert keys[:3] == ["org", "namespace", "owner_uri"], keys
        assert total >= 20 and selected <= 2 * len(asked), (selected, total)


async def test_a_declared_link_is_stored_without_its_signature(
    writers: None, ch_client: Any
) -> None:
    org, owner = unique_org("linksig"), "kb://docs/s.md"
    signed = "https://files.example/a/report.pdf?v=2&X-Store-Signature=abc&X-Store-Credential=k1&token=t9"
    plain = "https://files.example/a/report.pdf?v=2"
    async with stores():
        counts = await assert_links(
            ItemRef(org, NS, owner, 1),
            [
                LinkAssertion(
                    "references", owner, signed, Basis.DECLARED, Authority.LEAD, "person:ada"
                )
            ],
            asserters="person:ada",
            writer=PERSON,
        )
    assert counts.reasons == {"signature_stripped": 1}
    params = {"org": org, "u": owner}
    stored = ch_client.query(
        "SELECT to_address, to_key FROM loom.item_links WHERE org = {org:String} "
        "AND owner_uri = {u:String}",
        parameters=params,
    ).result_rows
    assert stored == [(plain, key(org, plain))]
    ends = ch_client.query(
        "SELECT end_address, other_address FROM loom.item_link_ends WHERE org = {org:String} "
        "AND owner_uri = {u:String}",
        parameters=params,
    ).result_rows
    assert sorted(ends) == sorted([(owner, plain), (plain, owner)])
    assert not any(s in json.dumps([stored, ends]) for s in ("abc", "k1", "t9"))
