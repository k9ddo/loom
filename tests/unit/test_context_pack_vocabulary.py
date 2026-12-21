"""The context.pack "Team vocabulary" section: the entries a prompt names at their lines,
the startup index and manifest, the meta a request that asked for vocabulary always gets,
a pack byte-identical when the namespace delivers nothing, and R3.8 between a governed
definition and the vocabulary line of the same term (docs/features/team-vocabulary.md)."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace as NS
from typing import Any

import pytest

from server.identity.api.models_ontology_try import NamespaceTryOntologyInput
from server.identity.app import vocabulary as voc
from server.identity.app.namespace_ontology_try import handle_namespace_try_ontology
from server.identity.domain import vocabulary_render as render
from server.identity.store import ontology as store
from server.identity.store import ontology_refs as refs_store
from server.memory.api.models_context import ContextPackInput, ContextPackOutput
from server.memory.app import context_pack
from server.memory.app.context_pack import handle_context_pack
from server.memory.domain.context_layout import escape_data
from server.memory.domain.excerpt import build_excerpt
from server.settings import settings
from tests.unit.test_context_pack_decisions import _FACT, _dead_other_sections, _search_stub

REPO = "aaaaaaaaaa"
INVOICE = "invoice — A bill sent to a customer. Notes: Totals exclude tax."
INVOICE_LINE = f"{INVOICE} Code: acme/billing:models/invoice.py#Invoice"
CUSTOMER_LINE = "customer. Notes: Excludes test accounts."


def _row(name: str, **fields: Any) -> dict[str, Any]:
    return {
        "kind": "entity_type",
        "name": name,
        "status": "accepted",
        "aliases": [],
        "transitive": False,
        "usage_notes": "",
        "code_refs": [],
        "description": "",
        **fields,
    }


ROWS = [
    _row("customer", usage_notes="Excludes test accounts."),
    _row(
        "invoice",
        description="A bill sent to a customer.",
        usage_notes="Totals exclude tax.",
        code_refs=[f"{REPO}:models/invoice.py#Invoice"],
    ),
]


class Vocabulary:
    """The vocabulary cache's two reads and the caller's readable repositories; `present`
    None fails the presence read, and `delay` holds the presence answer that many
    seconds."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.present: bool | None = True
        self.rows: list[dict[str, Any]] = list(ROWS)
        self.build_error: Exception | None = None
        self.delay = 0.0
        monkeypatch.setattr(store, "any_vocabulary", self._any)
        monkeypatch.setattr(store, "read_vocabulary", self._read)
        self.states: list[dict[str, Any]] = []  # the refs' live rows
        monkeypatch.setattr(refs_store, "delivery_states", self._states)
        monkeypatch.setattr(voc, "repositories_by_id", lambda org: {REPO: NS(name="acme/billing")})

        async def readable(org: str, ids: Any) -> frozenset[str]:
            return frozenset(ids) & self.readable

        self.readable = frozenset({REPO})  # the repositories the caller may read
        monkeypatch.setattr(voc, "readable_repo_ids", readable)

    async def _any(self, org: str, namespace: str) -> bool:
        await asyncio.sleep(self.delay)
        if self.present is None:
            raise RuntimeError("ClickHouse is down")
        return self.present

    async def _read(self, org: str, namespace: str, *, chars: int, cap: int) -> list[Any]:
        if self.build_error is not None:
            raise self.build_error
        return [{**r, "total": len(self.rows)} for r in self.rows[:cap]]

    async def _states(self, org: str, namespace: str) -> list[dict[str, Any]]:
        return self.states


@pytest.fixture
def vocab(monkeypatch: pytest.MonkeyPatch) -> Vocabulary:
    _dead_other_sections(monkeypatch)
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 250)
    # The plan's bound and the memories' wait are wall time on the pack's loop, which the
    # other sections' first imports in a test can hold for seconds.
    monkeypatch.setattr(context_pack, "_VOCABULARY_PLAN_S", 60.0)
    monkeypatch.setattr(context_pack, "_VOCABULARY_WAIT_S", 60.0)
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search_stub([_FACT]))
    return Vocabulary(monkeypatch)


def _pack(**fields: Any) -> ContextPackOutput:
    body = {"org": "o", "namespace": "ns", "agent": "a", "query": "how is an invoice paid"}
    return asyncio.run(handle_context_pack(ContextPackInput(**(body | fields))))


def _governed(term: str, rank: float = 5.0, aliases: tuple[str, ...] = (), **fields: Any) -> Any:
    """A governed definition hit as the pack's search serves it: its excerpt ends in its
    key (`build_excerpt`)."""
    key = f"definition/{term}"
    value = json.dumps(
        {"term": term, "aliases": list(aliases), "definition": f"{term} as the team defines it"}
    )
    return NS(
        **{
            **vars(_FACT),
            "memory_key": key,
            "content_excerpt": build_excerpt(value, memory_key=key),
            "rank_score": rank,
            "memory_type": "definition",
            "governed": True,
            **fields,
        }
    )


def test_a_prompt_that_names_a_term_gets_its_line(vocab: Vocabulary) -> None:
    out = _pack()
    assert out.sections["vocabulary"] == escape_data(render.joined([INVOICE_LINE]))
    meta = out.section_meta["vocabulary"]
    assert meta["served_ids"] == ["entity_type/invoice"]
    assert (meta["shadowed"], meta["matched"], meta["complete"]) == ([], 1, True)
    assert meta["citations"] == ["vocabulary:entity_type/invoice"]
    assert "capped" not in meta and "stale_count" not in meta
    # after mentor, ahead of the memories
    assert out.rendered.index("<vocabulary>") < out.rendered.index("<memories>")
    assert out.vocabulary_manifest is None


def test_a_changed_ref_is_served_at_its_current_place_with_the_stale_marker(
    vocab: Vocabulary,
) -> None:
    """Fails when the pack's line ignores the ref's live row: the code at its declared
    place, and no word that it changed since the term was accepted."""
    vocab.states = [
        {
            "kind": "entity_type",
            "name": "invoice",
            "declared": f"{REPO}:models/invoice.py#Invoice",
            "path": "models/bills.py",
            "qualified_name": "Invoice",
            "shown_state": "changed",
            "change_kind": "signature",
            "confirmed_at": None,
        }
    ]
    line = (
        f"{INVOICE} Code: acme/billing:models/bills.py#Invoice [possibly stale: Invoice's "
        "signature changed since this was accepted; read the code before relying on it]"
    )
    assert _pack().sections["vocabulary"] == escape_data(render.joined([line]))


def test_vocabulary_query_is_matched_in_place_of_the_query(vocab: Vocabulary) -> None:
    out = _pack(vocabulary_query="which customer pays")
    assert out.section_meta["vocabulary"]["served_ids"] == ["entity_type/customer"]
    assert out.sections["vocabulary"] == escape_data(render.joined([CUSTOMER_LINE]))


def test_a_namespace_that_delivers_nothing_gets_a_byte_identical_pack(
    vocab: Vocabulary,
) -> None:
    off = _pack(include_vocabulary=False)
    for present in (False, None):  # no deliverable entry; a presence read that failed
        vocab.present = present
        voc._present.clear()
        out = _pack()
        assert out.model_dump_json() == off.model_dump_json()
        assert "vocabulary" not in out.section_meta
    vocab.present, vocab.rows = True, [_row("plain")]  # an entry without notes or refs
    voc._present.clear()
    assert _pack().model_dump_json() == off.model_dump_json()


def test_the_setting_at_zero_turns_the_section_off_whatever_the_request(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    off = _pack(include_vocabulary=False)
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 0)
    out = _pack(section_token_budgets={"vocabulary": 200})
    assert out.model_dump_json() == off.model_dump_json()
    explicit = _pack(include_vocabulary=True)
    assert "vocabulary" not in explicit.sections
    assert explicit.section_meta["vocabulary"]["none"] is True


def test_a_request_that_asked_for_vocabulary_always_gets_a_meta(vocab: Vocabulary) -> None:
    vocab.present = False
    none = _pack(include_vocabulary=True).section_meta["vocabulary"]
    assert none == {
        "served_ids": [],
        "shadowed": [],
        "matched": 0,
        "complete": True,
        "none": True,
    }
    # a startup that asks for the manifest learns nothing of a namespace without one
    startup = _pack(mode="startup", query="", vocabulary_manifest=True)
    assert "vocabulary" not in startup.section_meta and startup.vocabulary_manifest is None
    # a presence read that failed: the plugin is told the server could not decide
    vocab.present = None
    voc._present.clear()
    assert _pack(include_vocabulary=True).section_meta["vocabulary"] == {"dropped": True}
    startup = _pack(mode="startup", query="", vocabulary_manifest=True)
    assert startup.section_meta["vocabulary"] == {"dropped": True}
    assert _pack().section_meta.get("vocabulary") is None


def test_a_failed_build_of_a_namespace_with_vocabulary_is_noted(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    noted: list[str] = []
    monkeypatch.setattr(
        context_pack.degradations,
        "partial",
        lambda provider, effect, reason="": noted.append(effect),
    )
    vocab.build_error = RuntimeError("ClickHouse is down")
    out = _pack()
    assert out.section_meta["vocabulary"] == {"dropped": True}
    assert "vocabulary" not in out.sections and "vocabulary_dropped" in noted
    # a presence read that failed is no note: a namespace without vocabulary stays as it was
    noted.clear()
    vocab.present = None
    voc._present.clear()
    _pack()
    assert "vocabulary_dropped" not in noted


def test_a_match_the_session_holds_is_not_served_again_and_the_meta_says_so(
    vocab: Vocabulary,
) -> None:
    out = _pack(include_vocabulary=True, vocabulary_seen=["entity_type/invoice"])
    assert "vocabulary" not in out.sections
    meta = out.section_meta["vocabulary"]
    assert (meta["served_ids"], meta["matched"], meta["complete"]) == ([], 1, True)


def test_only_sections_and_include_vocabulary_decide_whether_it_is_served(
    vocab: Vocabulary,
) -> None:
    alone = _pack(only_sections=["vocabulary"])
    assert list(alone.sections) == ["vocabulary"]
    assert "vocabulary" not in _pack(only_sections=["memories"]).sections
    added = _pack(only_sections=["memories"], include_vocabulary=True)
    assert set(added.sections) == {"memories", "vocabulary"}
    assert (
        "vocabulary" not in _pack(only_sections=["vocabulary"], include_vocabulary=False).sections
    )


def test_the_section_renders_within_a_callers_budget_of_at_least_80_tokens(
    vocab: Vocabulary,
) -> None:
    refs = [f"{REPO}:server/billing/models/invoice{i}.py#InvoiceRecord" for i in range(3)]
    vocab.rows = [_row("invoice", usage_notes="Totals exclude tax.", code_refs=refs)]
    whole = _pack()
    assert (
        "Code: acme/billing:server/billing/models/invoice0.py#InvoiceRecord"
        in (whole.sections["vocabulary"])
    )
    tight = _pack(section_token_budgets={"vocabulary": 40})  # read as 80
    body = tight.sections["vocabulary"]
    assert "Code: 3 refs; read them with loom_op" in body
    assert 40 < render.shown_tokens(body) <= 80


def test_a_setting_under_80_gives_the_pack_try_and_the_manifest_one_budget(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 50)
    vocab.rows = [_row("ledger", usage_notes="Posted nightly. " * 8)]
    query = "why is the ledger off"
    out = _pack(query=query)
    tried = asyncio.run(
        handle_namespace_try_ontology(
            NamespaceTryOntologyInput(org="o", namespace="ns", prompt=query)
        )
    )
    assert out.sections["vocabulary"] == escape_data(tried.text)
    assert 50 < tried.tokens <= tried.budget_tokens == 80
    started = _pack(mode="startup", query="", vocabulary_manifest=True)
    assert started.vocabulary_manifest is not None
    assert started.vocabulary_manifest.prompt_tokens == 80


def test_a_pack_counts_its_presence_read_once(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    _pack()  # warms the cache
    counted: list[tuple[str, str]] = []
    monkeypatch.setattr(voc.metrics, "record_vocabulary_read", lambda r, o: counted.append((r, o)))
    _pack()
    assert counted == [("presence", "hit"), ("build", "hit")]


def test_a_reviewed_only_pack_serves_the_vocabulary(vocab: Vocabulary) -> None:
    out = _pack(reviewed_only=True)
    assert out.section_meta["vocabulary"]["served_ids"] == ["entity_type/invoice"]
    assert "vocabulary" not in out.rendered.rsplit("\n", 1)[-1]


def test_the_startup_index_is_stable_and_the_manifest_comes_only_when_asked(
    vocab: Vocabulary,
) -> None:
    out = _pack(mode="startup", query="")
    body, complete = render.index_body(voc.cached("o", "ns"), tokens=render.INDEX_TOKENS)  # type: ignore[arg-type]
    assert out.sections["vocabulary"] == escape_data(body) and complete
    assert out.section_meta["vocabulary"]["served_ids"] == []
    assert "vocabulary" in out.stable_sections
    assert out.vocabulary_manifest is None
    asked = _pack(mode="startup", query="", vocabulary_manifest=True)
    assert asked.vocabulary_manifest is not None
    assert [e.id for e in asked.vocabulary_manifest.entries] == [
        "entity_type/customer",
        "entity_type/invoice",
    ]
    assert asked.sections["vocabulary"] == out.sections["vocabulary"]


def _searching(monkeypatch: pytest.MonkeyPatch, *hits: Any) -> None:
    monkeypatch.setattr(
        "server.memory.app.search.handle_memory_search", _search_stub([*hits, _FACT])
    )


def test_a_governed_definition_of_a_term_served_with_its_refs_is_left_out(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    _searching(monkeypatch, _governed("invoice"))
    out = _pack()
    assert out.section_meta["vocabulary"]["served_ids"] == ["entity_type/invoice"]
    assert "definition/invoice" not in out.sections["memories"]
    assert "deploys are Tue/Thu" in out.sections["memories"]
    # the term held by the session shadows it too, as written in another form
    vocab.rows = [
        _row("sales order", usage_notes="One per checkout.", code_refs=[f"{REPO}:orders.py"])
    ]
    voc.forget("o", "ns")
    _searching(monkeypatch, _governed("SalesOrder"))
    held = _pack(query="a sales order", vocabulary_seen=["entity_type/sales order"])
    assert "definition/SalesOrder" not in held.sections["memories"]
    assert "vocabulary" not in held.sections


def test_a_governed_definition_meets_a_term_by_any_name_it_holds(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    # a term with refs leaves out a definition that names it by an alias
    _searching(monkeypatch, _governed("bill", aliases=("invoice",)))
    out = _pack()
    assert out.section_meta["vocabulary"]["served_ids"] == ["entity_type/invoice"]
    assert "definition/bill" not in out.sections["memories"]
    # a term without refs gives way to a printed definition that names it by an alias
    _searching(monkeypatch, _governed("patron", aliases=("customer",)))
    out = _pack(query="which customer pays")
    assert "definition/patron" in out.sections["memories"]
    assert "vocabulary" not in out.sections
    assert out.section_meta["vocabulary"]["shadowed"] == [
        {"id": "entity_type/customer", "by": "memory:ns/definition/patron", "line": CUSTOMER_LINE}
    ]


def test_a_term_without_refs_gives_way_to_its_printed_governed_definition(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    _searching(monkeypatch, _governed("customer"))
    out = _pack(query="which customer pays")
    assert "definition/customer" in out.sections["memories"]
    assert "vocabulary" not in out.sections  # the meta is written without a body
    assert out.section_meta["vocabulary"] == {
        "served_ids": [],
        "shadowed": [
            {
                "id": "entity_type/customer",
                "by": "memory:ns/definition/customer",
                "line": CUSTOMER_LINE,
            }
        ],
        "matched": 1,
        "complete": True,
    }


def test_a_term_whose_refs_the_reader_cannot_read_gives_way_to_its_governed_definition(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    vocab.readable = frozenset()
    _searching(monkeypatch, _governed("invoice"))
    out = _pack()
    assert "definition/invoice" in out.sections["memories"]
    assert "vocabulary" not in out.sections
    assert out.section_meta["vocabulary"]["shadowed"] == [
        {
            "id": "entity_type/invoice",
            "by": "memory:ns/definition/invoice",
            "line": escape_data(INVOICE),
        }
    ]


def test_a_governed_definition_the_budget_cuts_gives_its_line_back(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pack's cut keeps the first governed definition's citation and drops the one
    that shadowed `customer`: the line comes back, and the budget grows by exactly it."""
    long = json.dumps({"term": "account", "definition": "word " * 200})
    _searching(
        monkeypatch,
        _governed(
            "account",
            rank=6.0,
            content_excerpt=build_excerpt(long, memory_key="definition/account"),
        ),
        _governed("customer"),
    )
    whole = _pack(query="which customer pays")
    assert whole.section_meta["vocabulary"]["shadowed"]
    out = _pack(query="which customer pays", token_budget=200)
    assert out.truncated and "definition/customer" not in out.rendered
    body = escape_data(render.joined([CUSTOMER_LINE]))
    assert out.sections["vocabulary"] == body
    assert f"<vocabulary>\n{body}\n</vocabulary>" in out.rendered
    meta = out.section_meta["vocabulary"]
    assert (meta["served_ids"], meta["shadowed"]) == (["entity_type/customer"], [])
    assert meta["citations"] == ["vocabulary:entity_type/customer"]
    assert meta["added_chars"] == len(body) + len("<vocabulary>\n\n</vocabulary>") + 2
    # the meta `put` writes, though the section was empty before the line came back
    assert (meta["source_count"], meta["char_count"], meta["truncated"]) == (1, len(body), False)
    [block] = [b for b in out.blocks if b.section == "vocabulary"]
    assert block.source_count == 1
    # every section ahead of the memories is whole, the memories cut where they were
    assert out.rendered.index("<vocabulary>") < out.rendered.index("definition/account")


def test_a_plan_slower_than_the_memories_wait_shadows_nothing_and_still_renders(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(context_pack, "_VOCABULARY_WAIT_S", 0.05)
    vocab.delay = 0.5
    _searching(monkeypatch, _governed("invoice"))
    out = _pack()
    assert "definition/invoice" in out.sections["memories"]
    assert out.section_meta["vocabulary"]["served_ids"] == ["entity_type/invoice"]
