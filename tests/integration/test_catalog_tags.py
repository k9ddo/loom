"""Card tags against a running server and a real ClickHouse: an admin tags two of three
sources through `knowledge.source.update`, and the governance worker's catalogue leg,
run in-process, gives every copy of those two the tag, document row and chunks, with
nothing embedded; `knowledge.search` filtered on the tag finds those two and not the
third; the tag taken off a card leaves its copies; a copy written again without its tags,
as an older build writes it, gets them back at the owner's next full check; and no tag
of one namespace's card reaches a source of the same name in another. Then the other
copy sets: a worker source's copies, which keep the worker's own tags and their owner's
permission list; a chat source's copies, re-tagged when a channel is renamed; a
repository set's documents; and a mirrored source's copies in its mirror, brought at the
end of its sync turn with their permission lists kept. The copies are written in-process
as their writers write them."""

from __future__ import annotations

import contextlib
import copy
import dataclasses
import json
import os
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from tests.integration._resources import unique_org

ORG = unique_org("cat-tags")
TAG = "family:issues"
SOURCES = ("board-calls", "team-calls", "town-halls")
TAGGED = SOURCES[:2]


def _post(url: str, token: str, op: str, body: dict[str, Any]) -> httpx.Response:
    return httpx.post(
        f"{url}/v1/{op}", json=body, headers={"Authorization": f"Bearer {token}"}, timeout=60
    )


def _seed(ch_client: Any, ns: str, name: str) -> None:
    """A shared recording source, as an add stores it (an add needs a reachable store)."""
    config = {"provider": "zoom", "ids": ["84512345678"]}
    row = [ORG, ns, name, str(uuid.uuid4()), "recording", json.dumps(config), "not-sealed"]
    ch_client.insert(
        "loom.knowledge_sources",
        [[*row, "ana", True, "shared"]],
        column_names=[
            "org",
            "namespace",
            "name",
            "source_id",
            "kind",
            "config_json",
            "credential_enc",
            "created_by",
            "active",
            "credential_mode",
        ],
    )


def _uris(ns: str, name: str) -> list[str]:
    return [f"https://acme.zoom.us/rec/{ns}/{name}/{n}" for n in range(2)]


async def _write(ns: str, name: str, uri: str, text: str) -> None:
    """One transcript as a recording turn writes it."""
    from server.knowledge.app import source_sync
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
    from server.knowledge.store import sources as store
    from server.memory.domain.provenance import pipeline_actor

    src = await store.get_source(ORG, ns, name)
    assert src is not None
    at = datetime(2026, 3, 9, 15, 0, tzinfo=UTC)
    item = {"id": uri.rsplit("/", 1)[-1], "name": uri, "modifiedTime": at.isoformat()}
    with pipeline_actor(SYNC_WORKER_ACTOR):
        written = await source_sync.write_document(
            src,
            item,
            uri,
            text,
            ingested_format="transcript",
            extra_metadata={"source_item_type": "meeting_transcript"},
            source_date=at.isoformat(),
        )
    assert written


async def _heads(ns: str, uris: list[str]) -> dict[str, Any]:
    from server.core.ch import sequential_reads
    from server.knowledge.store import documents

    with sequential_reads():
        rows = await documents.get_many_by_uris(ORG, ns, uris)
    assert sorted(d.source_uri for d in rows) == sorted(uris)
    return {d.source_uri: d for d in rows}


def _chunk_tags(ch_client: Any, ns: str, uri: str, version: int) -> list[list[str]]:
    """The tags of each chunk the document's version holds."""
    found = ch_client.query(
        "SELECT tags FROM loom.chunks WHERE org = {org:String} AND namespace = {ns:String}"
        " AND source_uri = {uri:String} AND doc_version = {v:UInt64} ORDER BY chunk_idx",
        parameters={"org": ORG, "ns": ns, "uri": uri, "v": version},
    )
    return [list(r[0]) for r in found.result_rows]


async def _carries(ch_client: Any, ns: str, name: str, *, tagged: bool) -> None:
    """Every copy of the source, its row and each of its head's chunks, carries TAG or
    none does."""
    for uri, head in (await _heads(ns, _uris(ns, name))).items():
        assert (TAG in head.tags) is tagged, (uri, head.tags)
        chunks = _chunk_tags(ch_client, ns, uri, head.version)
        assert chunks, (uri, head.version)
        assert all((TAG in tags) is tagged for tags in chunks), (uri, chunks)


class _Leg:
    """The catalogue leg run in-process over this test's org alone (another test's
    owners on the same store are its own), with a failure it notes failing the test and
    the embedder refusing every call for a copy while it runs."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from server.embedding import get_embedder
        from server.knowledge.app import catalog_leg, catalog_section
        from server.knowledge.app.source_governance import PassReads
        from server.settings import settings

        self.leg = catalog_leg
        self.reads = PassReads
        self.failures: list[str] = []
        self.monkeypatch = monkeypatch
        self.embedder = get_embedder()
        self.extra: list[Any] = []  # owners of sources written in-process, not registered
        every, registered = catalog_leg.owners, catalog_leg.source_store.get_source

        async def ours(reads: Any) -> list[Any]:
            return [o for o in await every(reads) if o.org == ORG] + self.extra

        async def registration(org: str, namespace: str, name: str) -> Any:
            """An in-process owner's source as a visit reads it again; any other's stored."""
            at = (org, namespace, name)
            held = (o.source for o in self.extra if (o.org, o.namespace, o.card_key) == at)
            return next(held, None) or await registered(org, namespace, name)

        every_probed = catalog_leg.probe_sources

        async def ours_probed(reads: Any, refused: Any) -> list[Any]:
            return [s for s in await every_probed(reads, refused) if s.org == ORG]

        every_indexed = catalog_leg.catalog_store.indexed_namespaces

        async def ours_indexed() -> list[tuple[str, str]]:
            return [p for p in await every_indexed() if p[0] == ORG]

        monkeypatch.setattr(catalog_leg, "owners", ours)
        monkeypatch.setattr(catalog_leg, "probe_sources", ours_probed)
        monkeypatch.setattr(catalog_leg.catalog_store, "indexed_namespaces", ours_indexed)
        # The index lane embeds the cards' lines, never a copy: it keeps an embedder the
        # refusal of `unembedded` does not reach.
        lines = copy.copy(self.embedder)
        monkeypatch.setattr(catalog_section, "get_embedder", lambda: lines)
        monkeypatch.setattr(catalog_leg.source_store, "get_source", registration)
        # A card edited a moment ago is scanned at once: no other process caches it.
        monkeypatch.setattr(settings, "runtime_overrides_refresh_seconds", 0)
        monkeypatch.setattr(
            catalog_leg.pass_context,
            "note_failure",
            lambda e, what: self.failures.append(f"{what}: {e!r}"),
        )

    async def run(self) -> Any:
        with self.unembedded():
            tally = await self.leg.run_once(
                refresh_stop_at=time.monotonic() + 300,
                stop_at=time.monotonic() + 300,
                reads=self.reads(),
            )
        assert self.failures == []
        return tally

    @contextlib.contextmanager
    def unembedded(self) -> Iterator[None]:
        async def refused(*_: Any, **__: Any) -> Any:
            raise AssertionError("a retag embedded a text")

        with self.monkeypatch.context() as m:
            m.setattr(self.embedder, "embed", refused)
            m.setattr(self.embedder, "embed_many", refused)
            yield


def _hit_sources(url: str, token: str, ns: str, tags: list[str]) -> set[str]:
    body = {"org": ORG, "namespace": ns, "query": "the quarterly roadmap", "top_k": 20}
    found = _post(url, token, "knowledge.search", {**body, "tags": tags})
    assert found.status_code == 200, found.text[:300]
    return {hit["source_uri"].split("/")[-2] for hit in found.json()["results"]}


def _pending(url: str, token: str, ns: str) -> dict[str, Any]:
    listed = _post(url, token, "knowledge.source.list", {"org": ORG, "namespace": ns})
    assert listed.status_code == 200, listed.text[:300]
    return {s["name"]: (s.get("card") or {}).get("tags_pending") for s in listed.json()["sources"]}


@pytest.fixture
def spaces(ch_client: Any) -> Iterator[tuple[str, str]]:
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    ns, other = (f"ct-{uuid.uuid4().hex[:8]}" for _ in range(2))
    for name in SOURCES:
        _seed(ch_client, ns, name)
    _seed(ch_client, other, SOURCES[0])
    yield ns, other


@pytest.mark.asyncio
async def test_card_tags_reach_every_copy_without_embedding_and_leave_with_the_card(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    monkeypatch: pytest.MonkeyPatch,
    spaces: tuple[str, str],
) -> None:
    """Fails when a tagged source's copy, row or chunk, lacks the card's tag after a pass,
    when the retag embeds, when the search filter misses a tagged source or finds the
    untagged one, when a removed tag stays, when a copy an older build wrote without its
    tags is not given them at the next full check, or when a tag crosses namespaces."""
    from server.core.ch import get_client
    from server.knowledge.domain import card_tags
    from server.settings import settings

    ns, other = spaces
    url = control_plane_url
    admin = mint_test_token(org=ORG, namespaces=[ns, other], roles=["admin"], subject="ana")
    await get_client().connect()
    for space, names in ((ns, SOURCES), (other, SOURCES[:1])):
        for name in names:
            for n, uri in enumerate(_uris(space, name)):
                await _write(space, name, uri, f"Speaker 1: the quarterly roadmap, part {n}.")
    leg = _Leg(monkeypatch)
    await leg.run()  # the copies' first check: nothing to rewrite yet

    for name in TAGGED:
        wrote = _post(
            url,
            admin,
            "knowledge.source.update",
            {"org": ORG, "namespace": ns, "name": name, "tags": [TAG]},
        )
        assert wrote.status_code == 200, wrote.text[:300]
    assert {n: p for n, p in _pending(url, admin, ns).items() if n in SOURCES} == {
        "board-calls": True,
        "team-calls": True,
        "town-halls": False,
    }
    tally = await leg.run()
    assert tally.rewritten >= 4 and tally.pending == 0, tally
    for name in SOURCES:
        await _carries(ch_client, ns, name, tagged=name in TAGGED)
    await _carries(ch_client, other, SOURCES[0], tagged=False)
    assert set(_pending(url, admin, ns).values()) <= {False}
    assert _hit_sources(url, admin, ns, [TAG]) == set(TAGGED)
    assert _hit_sources(url, admin, ns, []) == set(SOURCES)

    # Taken off one card: its copies lose the tag, the other's keep it.
    cleared = _post(
        url,
        admin,
        "knowledge.source.update",
        {"org": ORG, "namespace": ns, "name": TAGGED[0], "tags": []},
    )
    assert cleared.status_code == 200, cleared.text[:300]
    await leg.run()
    await _carries(ch_client, ns, TAGGED[0], tagged=False)
    await _carries(ch_client, ns, TAGGED[1], tagged=True)
    assert _hit_sources(url, admin, ns, [TAG]) == {TAGGED[1]}

    # An older build writes a copy again without the card's tags or a stamp: the owner is
    # not due until its next full check, which gives the copy its tags back.
    uri = _uris(ns, TAGGED[1])[0]
    with monkeypatch.context() as m:
        m.setattr(
            card_tags,
            "stamp",
            lambda w, tags, *, uri, metadata, channel_name="": (list(tags), dict(metadata)),
        )
        await _write(ns, TAGGED[1], uri, "Speaker 1: the quarterly roadmap, revised.")
    assert TAG not in (await _heads(ns, [uri]))[uri].tags
    await leg.run()
    assert TAG not in (await _heads(ns, [uri]))[uri].tags
    monkeypatch.setattr(settings, "knowledge_source_sync_full_interval_seconds", 0)
    await leg.run()
    await _carries(ch_client, ns, TAGGED[1], tagged=True)


# ---- the other copy sets


def _source(ns: str, name: str, **over: Any) -> Any:
    """A source as the registry holds it, for an owner the leg is handed in-process."""
    from server.knowledge.domain.sources import KnowledgeSource

    fields = {"org": ORG, "namespace": ns, "name": name, "source_id": str(uuid.uuid4())}
    return KnowledgeSource(**(fields | over))


async def _tag_card(ns: str, key: str, source_id: str, tags: list[str]) -> None:
    """The card of `key` written with `tags`, as `knowledge.source.update` writes it."""
    from server.knowledge.store import catalog as catalog_store

    version = await catalog_store.card_next_version(ORG, ns, key, source_id)
    await catalog_store.write_card(
        catalog_store.card_row(
            None,
            ORG,
            ns,
            key,
            source_id=source_id,
            changes={"tags": tags},
            actor="ana",
            version=version,
        )
    )


async def _upsert(ns: str, uri: str, tags: list[str], actor: str) -> None:
    """A copy as a worker's put into its namespace or a repository set's write stores it:
    with no access list, which only a mirror holds."""
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
    from server.knowledge.app import writes
    from server.memory.domain.provenance import pipeline_actor

    body = KnowledgeUpsertInput(
        org=ORG,
        namespace=ns,
        source_uri=uri,
        title=uri.rsplit("/", 1)[-1],
        content="The quarterly roadmap, as the team wrote it.",
        tags=tags,
        source_class="imported",
    )
    with pipeline_actor(actor):
        await writes.handle_knowledge_upsert(body, duplicate_hints=False)


def _readable_by(head: Any, subject: str) -> bool:
    from server.knowledge.domain import access_list

    stored = access_list.from_json(head.access_json)
    return access_list.allows(
        stored, subject=subject, emails=frozenset({subject}), canonical_owner=stored.owner
    )


async def _carry(ch_client: Any, ns: str, uris: list[str], *tags: str, absent: str = "") -> None:
    """Every copy at `uris`, row and chunks, carries `tags` and not `absent`."""
    for uri, head in (await _heads(ns, uris)).items():
        chunks = _chunk_tags(ch_client, ns, uri, head.version)
        assert chunks, (uri, head.version)
        for found in (head.tags, *chunks):
            assert set(tags) <= set(found) and absent not in found, (uri, found)


@pytest.mark.asyncio
async def test_card_tags_reach_worker_chat_repository_and_mirrored_copies(
    ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a worker copy loses its own tag or gains an access list, when a
    renamed channel's copies keep the old name, when a repository set's documents lack
    its card's tag or its owed second scan does not run, or when a mirrored copy is not
    retagged at the end of its turn or loses the list its readers read it by."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    from server.code.domain.index.repo_documents import KIND_TAG
    from server.core.ch import get_client
    from server.knowledge.app import catalog_leg, catalog_tags, source_sync
    from server.knowledge.domain import access_list
    from server.knowledge.domain.sources import (
        MIRRORED_ACCESS,
        REPO_DOCUMENTS_ACTOR,
        SYNC_WORKER_ACTOR,
    )
    from server.knowledge.store import sources as store
    from server.memory.domain.provenance import pipeline_actor

    ns = f"ct-{uuid.uuid4().hex[:8]}"
    await get_client().connect()
    leg = _Leg(monkeypatch)

    # A worker source's copies in its namespace: its own `label:x` stays, and no list.
    worker = _source(ns, "wiki", kind="pages", credential_mode="worker")
    worker_uris = [f"https://wiki.example.com/{ns}/page-{n}" for n in range(2)]
    for uri in worker_uris:
        tags = ["source-kind:design_doc", f"source:{worker.name}", "label:x"]
        await _upsert(ns, uri, tags, SYNC_WORKER_ACTOR)
    # A chat source's copies, written while the channel is `general`.
    chat = _source(ns, "team-chat", kind="slack")
    chat_uris = [f"slack://T0123ABCD/C0123ABCD/170000000{n}.000100" for n in range(2)]
    for uri in chat_uris:
        item = {
            "id": uri,
            "name": "A thread",
            "modifiedTime": "2026-03-09T15:00:00+00:00",
            "createdTime": "2026-03-09T15:00:00+00:00",
            "item_type": "slack_thread",
            "channel_name": "general",
        }
        with pipeline_actor(SYNC_WORKER_ACTOR):
            assert await source_sync.write_document(
                chat, item, uri, "Ana: the quarterly roadmap.", ingested_format="slack"
            )
    await _carry(ch_client, ns, chat_uris, "channel:general")
    # A repository set's documents.
    repo_uris = [f"https://git.example.com/acme/app/{ns}/doc-{n}.md" for n in range(2)]
    for uri in repo_uris:
        await _upsert(ns, uri, [KIND_TAG, "repo:r1"], REPO_DOCUMENTS_ACTOR)

    for src in (worker, chat):
        owner = catalog_tags.source_owner(src)
        assert owner is not None
        leg.extra.append(owner)
        await _tag_card(ns, src.name, src.source_id, [TAG])
    await _tag_card(ns, "repo:r1", "", [TAG])
    await store.write_state(
        ORG,
        ns,
        chat.name,
        source_id=chat.source_id,
        state_value="",
        detail={"slack_channels": {"C0123ABCD": {"name": "Incidents"}}},
    )
    tally = await leg.run()
    # The repository set's writers hold no lease the visit takes: one more scan is owed.
    assert tally.pending == 1 and tally.rewritten >= 6, tally
    owed = await leg.run()
    assert owed.pending == 0 and owed.rewritten == 0, owed

    await _carry(ch_client, ns, worker_uris, TAG, "label:x")
    for head in (await _heads(ns, worker_uris)).values():
        assert head.access_json == ""
    await _carry(ch_client, ns, chat_uris, TAG, "channel:incidents", absent="channel:general")
    await _carry(ch_client, ns, repo_uris, TAG, KIND_TAG, "repo:r1")

    # A mirrored source's copies, in its mirror, brought by its turn's end.
    mirror = "acl-" + uuid.uuid4().hex[:24]
    shared = access_list.AccessList(emails=("ana@example.com",))
    mirrored = _source(ns, "board-decks", kind="gdrive", access=MIRRORED_ACCESS, mirror=mirror)
    mirror_uris = [f"https://docs.example.com/{ns}/deck-{n}" for n in range(2)]
    for uri in mirror_uris:
        item = {"id": uri, "name": "Deck", "modifiedTime": "2026-03-09T15:00:00+00:00"}
        with pipeline_actor(SYNC_WORKER_ACTOR):
            assert await source_sync.write_document(
                mirrored,
                item,
                uri,
                "The board deck.",
                ingested_format="markdown",
                permissions=shared,
            )
    await _tag_card(ns, mirrored.name, mirrored.source_id, [TAG])
    with leg.unembedded():
        await catalog_leg.in_turn(
            dataclasses.replace(mirrored, mirror=mirror), pass_end=time.monotonic() + 300
        )
    assert leg.failures == []
    await _carry(ch_client, mirror, mirror_uris, TAG, f"source-id:{mirrored.source_id}")
    for head in (await _heads(mirror, mirror_uris)).values():
        assert access_list.from_json(head.access_json) == shared
        assert _readable_by(head, "ana@example.com") and not _readable_by(head, "bo@example.com")
