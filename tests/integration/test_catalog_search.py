# ruff: noqa: F811 — the fixtures are imported and named in signatures
"""`search.query`'s `catalog` section and `knowledge.get` of a card's `catalog://` address,
on the test's own ClickHouse, through the real HTTP router in this process on a server that
requires a token (`tests/integration/_archived.py`), after one refresh of the namespace's
index: every source is the first hit of a search for its name, and its hit's `next` fetches
its card with the description, mode, quality tier and facets; every indexed line is at most
300 characters. A mirrored source's private item has no line and no hit, and its card
shows the item to each reader as the item's access lists allow; an address is read only in
the namespace the request names, and no document write takes one. Against the running
server, a namespace's erasure deletes its lines and completes."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from tests.integration import _in_process
from tests.integration._archived import post, served, token  # noqa: F401 — fixture reuse
from tests.integration._resources import unique_org
from tests.integration.test_catalog import _Mirrored, _person

# Each native kind, with a description of two sentences.
SOURCES = (
    ("zq-chat", "slack", "Holds the support team's chat. Dates are when a thread was updated."),
    ("zq-pages", "notion", "The product team's specs and meeting notes. Owned by product."),
    ("zq-drive", "gdrive", "Signed contracts and their amendments. Scans are searchable."),
    ("zq-issues", "linear", "The platform team's issue tracker. Closed issues stay listed."),
    ("zq-calls", "recording", "Recorded customer calls with transcripts. Kept for a year."),
)
PRIVATE_ITEM = "Plans for the next quarter, by owner."


async def _source(org: str, ns: str, name: str, kind: str, description: str) -> None:
    """An active source of `ns` with a card that holds `description`."""
    from server.knowledge.app import catalog_admin
    from server.knowledge.domain.sources import KnowledgeSource
    from server.knowledge.store import sources

    src = KnowledgeSource(
        org=org,
        namespace=ns,
        name=name,
        kind=kind,
        source_id=str(uuid.uuid4()),
        created_at=datetime.now(UTC).replace(microsecond=0),
        active=True,
    )
    await sources.insert_source(src)
    await catalog_admin.insert_add_card(src, {"description": description})


def _lines(ch_client: Any, org: str, ns: str) -> list[tuple[str, str, str]]:
    """The namespace's stored index rows: their key, name and line."""
    rows = ch_client.query(
        "SELECT card_key, name, line FROM loom.knowledge_catalog_index FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String} AND NOT removed",
        parameters={"org": org, "ns": ns},
    ).result_rows
    return [(str(key), str(name), str(line)) for key, name, line in rows]


async def _search(client: Any, bearer: str, org: str, ns: str, query: str) -> list[dict[str, Any]]:
    r = await post(client, bearer, "search.query", {"org": org, "namespace": ns, "query": query})
    assert r.status_code == 200, r.text[:300]
    return list(r.json()["catalog"]["results"])


async def _get(client: Any, bearer: str, org: str, ns: str, uri: str) -> Any:
    return await post(
        client, bearer, "knowledge.get", {"org": org, "namespace": ns, "source_uri": uri}
    )


async def test_every_source_is_the_first_hit_for_its_name_and_its_next_fetches_its_card(
    served: Any, mint_test_token: Any, ch_client: Any
) -> None:
    from server.knowledge.app import catalog_section
    from server.knowledge.domain import kinds

    org, ns = unique_org("catalog-search"), "support"
    for name, kind, description in SOURCES:
        await _source(org, ns, name, kind, description)
    assert await catalog_section.refresh_index(org, ns)
    stored = _lines(ch_client, org, ns)
    assert sorted(key for key, _, _ in stored) == sorted(name for name, _, _ in SOURCES)
    assert all(0 < len(line) <= 300 for _, _, line in stored), stored
    viewer = token(mint_test_token, org, [ns], "viewer")

    for name, kind, description in SOURCES:
        first = (await _search(served, viewer, org, ns, name))[0]
        assert (first["type"], first["name"], first["kind"]) == ("source", name, kind)
        assert first["description"] == description.split(". ")[0] + "."
        assert first["evidence"] == "discovery" and first["mode"]
        assert first["next"]["op"] == "knowledge.get"
        assert first["next"]["arguments"] == {
            "source_uri": f"catalog://{ns}/{name}",
            "namespace": ns,
        }

        r = await post(served, viewer, "knowledge.get", {"org": org, **first["next"]["arguments"]})
        assert r.status_code == 200, r.text[:300]
        card = r.json()
        assert card["found"] is True and card["format"] == "markdown"
        assert card["title"] == f"{name} ({kind})"
        content = card["content"]
        assert content.startswith(f"# {name}\n") and description in content
        assert "\n- Mode: " in content and "\n- Quality tier: " in content
        spec = kinds.spec(kind)
        assert spec is not None
        for prefix in spec.facet_prefixes:
            assert f"\n- `{prefix}`" in content, (name, prefix)


async def test_a_mirrored_sources_private_item_is_no_hit_and_its_card_follows_the_lists(
    served: Any, mint_test_token: Any, ch_client: Any
) -> None:
    """Member m's access list admits the private item `plans`; namespace admin a and viewer
    n are on no list. The item has no index line, so no search finds it, and the card the
    address fetches shows it to m with its description, to a by name alone, and not to n."""
    from server.knowledge.app import catalog_admin, catalog_section
    from server.knowledge.store import sources

    org, ns = unique_org("catalog-search-mirror"), "team"
    member = f"member-{uuid.uuid4().hex[:6]}"
    fixture = _Mirrored(org, ns, member)
    await fixture.install()
    src = await sources.get_source(org, ns, "private")
    assert src is not None
    await catalog_admin.insert_add_card(src, {"item_descriptions": {"channel:p": PRIVATE_ITEM}})
    assert await catalog_section.refresh_index(org, ns)

    stored = _lines(ch_client, org, ns)
    assert [key for key, _, _ in stored] == ["private"]
    assert not any("plans" in name or "plans" in line for _, name, line in stored)
    assert not any(PRIVATE_ITEM in line for _, _, line in stored)

    m = _person(org, ns, member, "viewer")
    a = _person(org, ns, "admin-a", "admin")
    n = _person(org, ns, "viewer-n", "viewer")
    for reader in (m, a, n):
        hits = await _search(served, reader, org, ns, "plans")
        assert not any(hit["type"] == "item" for hit in hits), hits

    uri = f"catalog://{ns}/private"
    seen = {}
    for label, reader in (("m", m), ("a", a), ("n", n)):
        r = await _get(served, reader, org, ns, uri)
        assert r.status_code == 200 and r.json()["found"] is True, r.text[:300]
        seen[label] = r.json()["content"]
    assert "- plans (`channel:p`)" in seen["m"] and PRIVATE_ITEM in seen["m"]
    assert "- plans (`channel:p`)" in seen["a"] and PRIVATE_ITEM not in seen["a"]
    assert "plans" not in seen["n"] and PRIVATE_ITEM not in seen["n"]

    # A token of another org reads nothing of the namespace.
    foreign = token(mint_test_token, unique_org("catalog-search-foreign"), [ns], "viewer")
    r = await _get(served, foreign, org, ns, uri)
    assert r.status_code == 403 and "plans" not in r.text, r.text[:300]


async def test_an_address_is_read_only_in_the_namespace_the_request_names(
    served: Any, mint_test_token: Any
) -> None:
    """A viewer of namespace A asks for the card of B's source: under namespace A the
    address is a missing document, and under namespace B, which it does not reach, the
    answer is the one for a document address of B."""
    from server.knowledge.app import catalog_section

    org, tag = unique_org("catalog-search-scope"), uuid.uuid4().hex[:6]
    ns_a, ns_b = f"scope-a-{tag}", f"scope-b-{tag}"
    name, kind, description = SOURCES[0]
    await _source(org, ns_b, name, kind, description)
    assert await catalog_section.refresh_index(org, ns_b)
    viewer_a = token(mint_test_token, org, [ns_a], "viewer")
    uri = f"catalog://{ns_b}/{name}"

    under_a = await _get(served, viewer_a, org, ns_a, uri)
    assert under_a.status_code == 200, under_a.text[:300]
    assert under_a.json()["found"] is False and description not in under_a.text
    assert await _search(served, viewer_a, org, ns_a, name) == []

    under_b = await _get(served, viewer_a, org, ns_b, uri)
    document = await _get(served, viewer_a, org, ns_b, "doc://absent")
    assert under_b.status_code == document.status_code != 200
    assert under_b.json()["detail"]["code"] == document.json()["detail"]["code"]
    assert description not in under_b.text


async def test_no_document_is_written_at_a_card_address(served: Any, mint_test_token: Any) -> None:
    """A writer's `knowledge.add`, `.upsert` and `.bulk_add` at a `catalog://` address are
    refused with 422 and store nothing, so no document hides behind a card's address."""
    org, ns = unique_org("catalog-search-reserved"), "support"
    writer = token(mint_test_token, org, [ns], "writer")
    uri = f"catalog://{ns}/handbook"
    entry = {"source_uri": uri, "content": "Refunds take five days."}
    for op, body in (
        ("knowledge.add", entry),
        ("knowledge.upsert", entry),
        ("knowledge.bulk_add", {"entries": [entry]}),
    ):
        r = await post(served, writer, op, {"org": org, "namespace": ns, **body})
        assert r.status_code == 422, (op, r.text[:300])
        assert r.json()["detail"]["code"] == "VALIDATION_FAILED" and "catalog://" in r.text
    listed = await post(served, writer, "knowledge.list", {"org": org, "namespace": ns})
    assert listed.status_code == 200 and uri not in listed.text, listed.text[:300]


def test_a_namespace_erasure_deletes_its_index_lines(
    control_plane_url: str, mint_test_token: Any, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Lines written beside the running server; its namespace erasure deletes them in its
    own step, counts none left, and completes."""
    from server.auth import machines
    from server.knowledge.app import catalog_section

    async def every_replica_current(ch: Any, migration: int) -> bool | None:
        return True  # this process sends no heartbeat

    monkeypatch.setattr(machines, "fleet_state", every_replica_current)
    org, ns = unique_org("catalog-search-erase"), "support"

    async def indexed() -> bool:
        for name, kind, description in SOURCES:
            await _source(org, ns, name, kind, description)
        return await catalog_section.refresh_index(org, ns)

    assert _in_process.run(indexed)
    assert len(_lines(ch_client, org, ns)) == len(SOURCES)

    admin = mint_test_token(org=org, namespaces=["*"], roles=["org_admin", "admin", "writer"])
    r = httpx.post(
        f"{control_plane_url}/v1/erasure.request",
        json={
            "org": org,
            "scope_type": "namespace",
            "scope_value": ns,
            "requester": "ops@example.com",
        },
        headers={"Authorization": f"Bearer {admin}"},
        timeout=300,
    )
    assert r.status_code == 200, r.text[:500]
    out = r.json()
    assert out["status"] == "completed", out
    [step] = [s for s in out["steps"] if s["step"] == "knowledge_catalog_index.delete"]
    assert int(step["rows_affected"]) == len(SOURCES)
    assert out["census"]["loom.knowledge_catalog_index"] == 0
    count = ch_client.query(
        "SELECT count() FROM loom.knowledge_catalog_index"
        " WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org, "ns": ns},
    ).result_rows
    assert count == [(0,)]
