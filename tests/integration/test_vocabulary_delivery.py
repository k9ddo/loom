"""Team vocabulary delivered over HTTP against the real table: a register's term reaches
the next pack's `vocabulary` section, the startup index and manifest, and
namespace.try_ontology at once; a namespace with no term an agent is told gets the pack
it got before; a token narrowed to one user reads the same lines; and a promoted
definition that names a term by an alias replaces its line."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import httpx

from tests.integration._eventually import term_leg_joined
from tests.integration._payloads import _post
from tests.integration._resources import unique_org

NOTES = "Totals exclude tax."
LINE = f"invoice — A bill sent to a customer. Notes: {NOTES}"


class _Namespace:
    def __init__(self, url: str, mint: Any) -> None:
        tag = uuid.uuid4().hex[:8]
        self.url, self.org, self.ns = url, unique_org("vocab-delivery"), f"vocab-{tag}"
        self.admin = mint(
            org=self.org, namespaces=[self.ns], roles=["admin", "writer"], subject=f"ada-{tag}"
        )

    def ask(self, op: str, token: str | None = None, **body: Any) -> httpx.Response:
        scope = {"org": self.org, "namespace": self.ns}
        return _post(self.url, token or self.admin, op, {**scope, **body})

    def ok(self, op: str, token: str | None = None, **body: Any) -> dict[str, Any]:
        r = self.ask(op, token, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        out: dict[str, Any] = r.json()
        return out

    def pack(self, token: str | None = None, **body: Any) -> dict[str, Any]:
        return self.ok("context.pack", token, agent="a", **body)


def test_a_registered_term_is_delivered_by_the_next_pack_and_try(
    control_plane_url: str, mint_test_token: Any
) -> None:
    space = _Namespace(control_plane_url, mint_test_token)
    query = "why is the invoice total off"
    before = space.pack(query=query)
    assert "vocabulary" not in before["sections"] and "vocabulary" not in before["section_meta"]
    # a pending term and one without notes or refs are not delivered
    space.ok("namespace.register_ontology", kind="entity_type", name="refund", status="pending")
    space.ok("namespace.register_ontology", kind="entity_type", name="ledger")
    assert "vocabulary" not in space.pack(query="a refund in the ledger")["section_meta"]

    space.ok(
        "namespace.register_ontology",
        kind="entity_type",
        name="invoice",
        description="A bill sent to a customer.",
        usage_notes=NOTES,
    )
    listed = space.ok("namespace.list_ontology")
    types = {e["name"]: e["delivered"] for e in listed["entries"] if e["kind"] == "entity_type"}
    assert types == {"invoice": True, "ledger": False}
    assert listed["delivery"] == {"enabled": True, "deliverable": 1, "capped": 0}

    after = space.pack(query=query)
    assert LINE in after["sections"]["vocabulary"]
    meta = after["section_meta"]["vocabulary"]
    assert (meta["served_ids"], meta["matched"], meta["complete"]) == (
        ["entity_type/invoice"],
        1,
        True,
    )
    assert "<vocabulary>" in after["rendered"]

    startup = space.pack(mode="startup", vocabulary_manifest=True)
    assert "invoice" in startup["sections"]["vocabulary"]
    assert "vocabulary" in startup["stable_sections"]
    manifest = startup["vocabulary_manifest"]
    assert [(e["id"], e["line"]) for e in manifest["entries"]] == [("entity_type/invoice", LINE)]
    assert manifest["complete"] and manifest["prompt_tokens"] == 250
    assert space.pack(mode="startup").get("vocabulary_manifest") is None

    tried = space.ok("namespace.try_ontology", prompt="Why is the invoice total off?")
    assert [(m["id"], m["why"], m["line"]) for m in tried["matched"]] == [
        ("entity_type/invoice", "name", LINE)
    ]
    assert tried["text"].endswith(f"\n- {LINE}") and tried["entries"] == 1
    held = space.ok("namespace.try_ontology", prompt="the invoice", seen=["entity_type/invoice"])
    assert held["matched"] == [] and held["text"] == ""
    preview = space.ok(
        "namespace.try_ontology",
        entry={"kind": "entity_type", "name": "ledger", "usage_notes": "x"},
    )["preview"]
    assert (preview["line"], preview["delivered"]) == ("ledger. Notes: x.", True)
    # the preview wrote nothing
    assert (
        space.ok("namespace.list_ontology", kind="entity_type", names=["ledger"])["entries"][0][
            "usage_notes"
        ]
        == ""
    )


def test_a_request_that_asks_for_vocabulary_is_told_when_there_is_none(
    control_plane_url: str, mint_test_token: Any
) -> None:
    space = _Namespace(control_plane_url, mint_test_token)
    plain = space.pack(query="an invoice", include_vocabulary=False)
    same = space.pack(query="an invoice")
    assert same["sections"] == plain["sections"] and "vocabulary" not in same["section_meta"]
    asked = space.pack(query="an invoice", include_vocabulary=True)
    assert asked["section_meta"]["vocabulary"]["none"] is True
    startup = space.pack(mode="startup", vocabulary_manifest=True)
    assert startup.get("vocabulary_manifest") is None
    assert "vocabulary" not in startup["section_meta"]
    tried = space.ok("namespace.try_ontology", prompt="an invoice")
    assert (tried["enabled"], tried["entries"], tried["text"]) == (True, 0, "")
    refused = space.ask(
        "namespace.try_ontology", prompt="x", entry={"kind": "entity_type", "name": "invoice"}
    )
    assert refused.status_code == 422
    assert refused.json()["detail"]["reason"] == "try_entry_with_prompt"


def test_a_token_narrowed_to_one_user_reads_the_same_lines(
    control_plane_url: str, mint_test_token: Any
) -> None:
    space = _Namespace(control_plane_url, mint_test_token)
    space.ok("namespace.register_ontology", kind="entity_type", name="invoice", usage_notes=NOTES)
    narrowed = mint_test_token(
        org=space.org,
        namespaces=[space.ns],
        roles=["viewer"],
        read_scope="own_user",
        read_user_id="u-1",
    )
    tried = space.ok("namespace.try_ontology", narrowed, prompt="the invoice")
    assert [m["line"] for m in tried["matched"]] == [f"invoice. Notes: {NOTES}"]
    pack = space.pack(narrowed, query="the invoice", user_id="u-1")
    assert pack["section_meta"]["vocabulary"]["served_ids"] == ["entity_type/invoice"]


def test_a_governed_definition_that_names_a_term_by_an_alias_replaces_its_line(
    control_plane_url: str, mint_test_token: Any
) -> None:
    """A term without code refs gives way to the promoted definition the pack prints, met
    through the alias the definition holds: the pack prints one of them."""
    space = _Namespace(control_plane_url, mint_test_token)
    space.ok(
        "namespace.register_ontology",
        kind="entity_type",
        name="invoice",
        description="A bill sent to a customer.",
        usage_notes=NOTES,
    )
    body = "A request for payment, net of tax."
    row = {"agent": "-", "memory_key": "definition/bill"}
    value = {"term": "bill", "aliases": ["invoice"], "body": body}
    space.ok("memory.set", **row, value=value, memory_type="definition")
    sha = space.ok("memory.get", **row)["content_sha256"]
    space.ok("memory.promote", **row, approved_sha256=sha)

    async def pack() -> dict[str, Any]:
        return space.pack(query="why is the invoice total off")

    out = asyncio.run(term_leg_joined(pack))
    assert body in out["sections"]["memories"]
    assert "vocabulary" not in out["sections"] and LINE not in out["rendered"]
    meta = out["section_meta"]["vocabulary"]
    assert (meta["served_ids"], meta["matched"]) == ([], 1)
    assert meta["shadowed"] == [
        {"id": "entity_type/invoice", "by": f"memory:{space.ns}/definition/bill", "line": LINE}
    ]
