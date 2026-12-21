"""A catalogue card's address, `catalog://<namespace>/<card>`, and `knowledge.get` of one:
the address round-trips any name, only Loom's own spelling parses, the address of a card
the reader is not shown answers as a missing document, any other address of the scheme
reads the document stored there, a field of a document's past, drafts, turns or hidden
text is refused, and no document write takes an address of the scheme."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pydantic
import pytest

from server.core.errors import ValidationError
from server.knowledge.api.models_catalog import (
    CatalogCard,
    CatalogItem,
    ModeView,
    RungView,
)
from server.knowledge.api.models_knowledge import (
    KnowledgeAddInput,
    KnowledgeBulkAddInput,
    KnowledgeGetInput,
    KnowledgeIngestInput,
    KnowledgeUpsertInput,
)
from server.knowledge.app import catalog, catalog_fetch, document_reads, source_access
from server.knowledge.domain.catalog_card import card_uri, parse_card_uri
from server.knowledge.store import documents

ORG, NS = "acme", "support"


@pytest.mark.parametrize(
    ("namespace", "card"),
    [
        ("support", "handbook"),
        ("support", "team/notes"),
        ("support", "repo:example/api"),
        ("support", "100% done"),
        ("a b", "ünïcode name"),
    ],
)
def test_an_address_round_trips_any_name(namespace: str, card: str) -> None:
    uri = card_uri(namespace, card)
    assert uri.startswith("catalog://") and uri.count("/") == 3
    assert parse_card_uri(uri) == (namespace, card)


@pytest.mark.parametrize(
    "uri",
    [
        "catalog://",
        "catalog://support",
        "catalog://support/",
        "catalog:///handbook",
        "catalog://support/team/notes",  # a '/' in the card is spelled %2F
        "catalog://support/team%2fnotes",  # not the spelling Loom serves
        "catalog://support/%ZZ",
        "catalog://support/%C3%28",  # not UTF-8
        "doc://support/handbook",
        "handbook",
    ],
)
def test_an_address_in_any_other_spelling_does_not_parse(uri: str) -> None:
    assert parse_card_uri(uri) is None


def _card(**over: Any) -> CatalogCard:
    rung = RungView(name="rolling", days=28)
    fields: dict[str, Any] = {
        "name": "handbook",
        "namespace": NS,
        "kind": "gdrive",
        "engine": "native",
        "owner": "namespace",
        "state": "current",
        "description": "Policies and how-to pages for the support team.",
        "facet_prefixes": ["folder:", "author:"],
        "mode": ModeView(
            computed=rung,
            capability_ceiling=RungView(name="index"),
            terms_ceiling=RungView(name="cache", ttl_s=600),
        ),
        "quality_tier": "rolling",
        "items": [
            CatalogItem(key="folder:1", name="Refunds", visibility="full", description="How.")
        ],
    }
    return CatalogCard(**(fields | over))


@pytest.fixture
def cards(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, str]]:
    """`catalog.full_card` answering the one card `handbook`, each call recorded."""
    asked: list[tuple[str, str, str]] = []

    async def full_card(org: str, namespace: str, card: str) -> CatalogCard | None:
        asked.append((org, namespace, card))
        return _card() if card == "handbook" else None

    monkeypatch.setattr(catalog, "full_card", full_card)
    return asked


def _get(uri: str, **over: Any) -> KnowledgeGetInput:
    return KnowledgeGetInput(org=ORG, namespace=NS, source_uri=uri, **over)


async def test_the_card_of_an_address_is_served_as_markdown(cards: list[Any]) -> None:
    out = await document_reads.handle_knowledge_get(_get(card_uri(NS, "handbook")))
    assert out.found and out.format == "markdown" and out.title == "handbook (gdrive)"
    assert out.metadata == {"card_type": "source", "namespace": NS}
    assert out.complete and out.content == catalog_fetch.render_card(_card())
    content = out.content or ""
    assert "Policies and how-to pages for the support team." in content
    assert "- Mode: rolling(28) (ceilings: capability index, terms cache(600s))" in content
    assert "- Quality tier: rolling" in content
    assert "- `folder:`" in content and "- `author:`" in content
    assert "- Refunds (`folder:1`): How." in content
    assert cards == [(ORG, NS, "handbook")]


async def test_a_card_the_reader_is_not_shown_answers_as_a_missing_document(
    cards: list[Any],
) -> None:
    uri = card_uri(NS, "absent")  # a card the reader is not shown, or none at all
    out = await document_reads.handle_knowledge_get(_get(uri))
    assert (
        out.model_dump()
        == catalog_fetch.KnowledgeGetOutput(found=False, source_uri=uri).model_dump()
    )
    assert cards == [(ORG, NS, "absent")]


@pytest.mark.parametrize(
    "uri",
    [
        card_uri("finance", "handbook"),  # a card of another namespace than the request's
        "catalog://support/team/notes",  # not Loom's spelling of a card's address
        "catalog://support",
    ],
)
async def test_an_address_that_names_no_card_of_the_namespace_reads_its_document(
    cards: list[Any], monkeypatch: pytest.MonkeyPatch, uri: str
) -> None:
    """Fails when a document an earlier build stored at a `catalog://` address that names
    no card of its namespace cannot be read in full, or when such a read asks for a card."""
    row = documents.DocumentRow(
        org=ORG,
        namespace=NS,
        source_uri=uri,
        doc_id="22222222-2222-4222-8222-222222222222",
        content="The notes the team kept before the catalogue.",
        title="Team notes",
        version=4,
        revision=1,
        content_sha256="a" * 64,
        ingested_at=datetime(2025, 1, 1, tzinfo=UTC),
    )

    async def own(org: str, namespace: str, source_uri: str, **_: Any) -> Any:
        return row if (org, namespace, source_uri) == (ORG, NS, uri) else None

    monkeypatch.setattr(
        source_access, "prepare", AsyncMock(return_value=SimpleNamespace(marked=False))
    )
    monkeypatch.setattr(documents, "get_one", AsyncMock(side_effect=own))
    out = await document_reads.handle_knowledge_get(_get(uri))
    assert out.found and out.complete and out.title == "Team notes"
    assert out.content == row.content
    assert cards == []


@pytest.mark.parametrize(
    "over",
    [
        {"include_superseded": True},
        {"known_as_of": datetime(2026, 1, 1, tzinfo=UTC)},
        {"revision": 2},
        {"draft": "mine"},
        {"draft_id": "0" * 36},
        {"include_turns": True},
        {"turns_cursor": "t"},
        {"include_hidden": True},
    ],
)
async def test_a_field_of_a_documents_past_drafts_turns_or_hidden_text_is_refused(
    cards: list[Any], over: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError) as refused:
        await document_reads.handle_knowledge_get(_get(card_uri(NS, "handbook"), **over))
    assert refused.value.message == catalog_fetch.CARD_FIELDS_REFUSED
    assert cards == []  # refused before any read


async def test_a_long_card_pages_by_chars(cards: list[Any]) -> None:
    out = await document_reads.handle_knowledge_get(
        _get(card_uri(NS, "handbook"), chars={"start": 0, "end": 20})
    )
    assert out.found and out.content == catalog_fetch.render_card(_card())[:20]
    assert not out.complete


@pytest.mark.parametrize(
    "write",
    [
        lambda uri: KnowledgeAddInput(org=ORG, namespace=NS, source_uri=uri, content="x"),
        lambda uri: KnowledgeUpsertInput(org=ORG, namespace=NS, source_uri=uri, content="x"),
        lambda uri: KnowledgeIngestInput(org=ORG, namespace=NS, source_uri=uri, upload_id="u"),
        lambda uri: KnowledgeBulkAddInput(
            org=ORG, namespace=NS, entries=[{"source_uri": uri, "content": "x"}]
        ),
    ],
)
def test_no_document_write_takes_a_card_address(write: Any) -> None:
    """Fails when a document can be stored at an address `knowledge.get` reads as a card's,
    where no read would find it again."""
    with pytest.raises(pydantic.ValidationError, match="catalog:// address names a catalogue card"):
        write(card_uri(NS, "handbook"))
    write("doc://handbook/catalog://")  # the scheme elsewhere in an address is plain text
