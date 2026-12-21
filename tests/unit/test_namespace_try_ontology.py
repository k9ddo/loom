# ruff: noqa: F811 — the table and refs fixtures are imported and named in signatures
"""namespace.try_ontology: the block a prompt, then a read of a file, would give an agent,
with what the prompt names but does not deliver and why; and with `entry` the line of
one term as an edit would leave it, checked as a register checks it and saved nowhere."""

from __future__ import annotations

from types import SimpleNamespace as NS
from typing import Any

import pytest

from server.code.app.repo_scope import Repository
from server.core.errors import BackendUnavailableError, ValidationError
from server.identity.api.models_ontology_try import (
    NamespaceTryOntologyInput,
    NamespaceTryOntologyOutput,
)
from server.identity.app import code_refs
from server.identity.app import namespace_ontology_try as try_op
from server.identity.app import vocabulary as voc
from server.identity.domain import vocabulary_render as render
from server.identity.store import ontology as store
from server.identity.store import ontology_refs as refs_store
from server.settings import settings
from tests.unit.ontology_refs_fake import row
from tests.unit.test_namespace_ontology import (  # noqa: F401 — the fixtures
    READ,
    Ontology,
    RefRows,
    Refs,
    _stored,
    admin,
    ref_rows,
    refs,
    table,
)

OTHER = "cccccccccc"  # a second repository the caller reads
BILLING = Repository(READ, "acme/billing", "cns")
INVOICE_LINE = (
    "invoice — A bill sent to a customer. Notes: Totals exclude tax. "
    "Code: acme/billing:models/invoice.py#Invoice"
)


def _row(name: str, kind: str = "entity_type", **fields: Any) -> dict[str, Any]:
    return {
        "kind": kind,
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
    _row("customer", aliases=["buyer", "client"], usage_notes="Excludes test accounts."),
    _row(
        "invoice",
        description="A bill sent to a customer.",
        usage_notes="Totals exclude tax.",
        code_refs=[f"{READ}:models/invoice.py#Invoice"],
    ),
    _row("order", usage_notes="One per checkout.", code_refs=[f"{READ}:models/invoice.py"]),
]


class Vocabulary:
    """The vocabulary cache's two reads, and the repositories the caller reads; `present`
    None fails the presence read."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.present: bool | None = True
        self.rows: list[dict[str, Any]] = list(ROWS)
        self.reads = 0
        self.namespace_repositories = [BILLING]
        monkeypatch.setattr(settings, "vocabulary_section_tokens", 250)
        monkeypatch.setattr(store, "any_vocabulary", self._any)
        monkeypatch.setattr(store, "read_vocabulary", self._read)
        self.states: list[dict[str, Any]] = []  # the refs' live rows
        monkeypatch.setattr(refs_store, "delivery_states", self._states)
        monkeypatch.setattr(voc, "repositories_by_id", lambda org: {READ: BILLING})
        monkeypatch.setattr(voc, "readable_repo_ids", self._readable)
        monkeypatch.setattr(code_refs, "readable_repo_ids", self._readable)
        monkeypatch.setattr(code_refs, "namespace_repositories", self._namespace_repositories)
        monkeypatch.setattr(code_refs, "repositories_by_id", lambda org: {READ: BILLING})
        monkeypatch.setattr(code_refs, "readable_repository", self._readable_repository)

    async def _any(self, org: str, namespace: str) -> bool:
        self.reads += 1
        if self.present is None:
            raise RuntimeError("ClickHouse is down")
        return self.present

    async def _read(self, org: str, namespace: str, *, chars: int, cap: int) -> list[Any]:
        self.reads += 1
        return [{**r, "total": len(self.rows)} for r in self.rows[:cap]]

    async def _states(self, org: str, namespace: str) -> list[dict[str, Any]]:
        return self.states

    async def _readable(self, org: str, ids: Any) -> frozenset[str]:
        return frozenset(i for i in ids if i in (READ, OTHER))

    async def _namespace_repositories(self, org: str, namespace: str) -> list[Repository]:
        return self.namespace_repositories

    async def _readable_repository(self, org: str, *, repo: str, namespace: str) -> Any:
        return NS(repository=BILLING) if repo in ("acme/billing", f"repo:{READ}") else None


@pytest.fixture
def vocab(monkeypatch: pytest.MonkeyPatch) -> Vocabulary:
    return Vocabulary(monkeypatch)


async def _try(**fields: Any) -> NamespaceTryOntologyOutput:
    body = {"org": "acme", "namespace": "eng", **fields}
    return await try_op.handle_namespace_try_ontology(NamespaceTryOntologyInput(**body))


async def test_a_prompt_gets_the_block_an_agent_reads(vocab: Vocabulary) -> None:
    out = await _try(prompt="How is an invoice sent to a buyer?")
    assert [(m.id, m.name, m.why) for m in out.matched] == [
        ("entity_type/invoice", "invoice", "name"),
        ("entity_type/customer", "customer", "alias:buyer"),
    ]
    lines = [INVOICE_LINE, "customer. Notes: Excludes test accounts."]
    assert [m.line for m in out.matched] == lines
    assert out.text == render.joined(lines) and out.tokens == render.shown_tokens(out.text)
    assert [m.tokens for m in out.matched] == [render.shown_tokens(t) for t in lines]
    assert (out.enabled, out.entries, out.capped, out.budget_tokens) == (True, 3, 0, 250)
    assert out.skipped == [] and out.preview is None and out.file_matched == []


async def test_what_a_prompt_names_but_does_not_deliver_is_listed_with_why(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `order` alone is one common word: prose does not match it
    guarded = await _try(prompt="put the order in")
    assert guarded.matched == [] and guarded.text == ""
    [skip] = guarded.skipped
    assert (skip.id, skip.reason, skip.why, skip.code_only) == (
        "entity_type/order",
        "common_word_guard",
        "name",
        True,
    )
    assert [m.id for m in (await _try(prompt="put the `order` in")).matched] == [
        "entity_type/order"
    ]
    # `client` is one: the term matches by its other names, and the skip says so
    [alias] = (await _try(prompt="a client asks")).skipped
    assert (alias.id, alias.reason, alias.why, alias.code_only) == (
        "entity_type/customer",
        "common_word_guard",
        "alias:client",
        False,
    )
    # past the five a prompt delivers, then a line the budget does not hold
    vocab.rows = [_row(f"term{i}", usage_notes="Notes.") for i in range(7)]
    voc.forget("acme", "eng")
    many = await _try(prompt=" ".join(f"term{i}" for i in range(7)))
    assert [m.id for m in many.matched] == [f"entity_type/term{i}" for i in range(5)]
    assert [(s.id, s.reason) for s in many.skipped] == [
        ("entity_type/term5", "entry_cap"),
        ("entity_type/term6", "entry_cap"),
    ]
    vocab.rows = [_row("ledger", usage_notes="x" * 300), _row("refund", usage_notes="Partial.")]
    voc.forget("acme", "eng")
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 80)
    tight = await _try(prompt="a ledger refund")
    assert [m.id for m in tight.matched] == ["entity_type/refund"]
    assert [(s.id, s.reason) for s in tight.skipped] == [("entity_type/ledger", "over_budget")]
    assert tight.budget_tokens == 80 and tight.tokens <= 80


async def test_a_setting_under_80_tries_within_the_80_tokens_a_pack_gives_the_section(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 50)
    vocab.rows = [_row("ledger", usage_notes="Posted nightly. " * 8)]
    out = await _try(prompt="why is the ledger off")
    assert out.budget_tokens == 80 and [m.id for m in out.matched] == ["entity_type/ledger"]
    assert 50 < out.tokens <= 80 and out.skipped == []


async def test_a_term_the_session_holds_is_neither_delivered_nor_skipped(
    vocab: Vocabulary,
) -> None:
    out = await _try(
        prompt="the invoice of a buyer and the order",
        seen=["entity_type/invoice", "entity_type/order"],
    )
    assert [m.id for m in out.matched] == ["entity_type/customer"] and out.skipped == []


async def test_a_file_read_gets_the_lines_of_the_terms_whose_refs_point_at_it(
    vocab: Vocabulary,
) -> None:
    out = await _try(prompt="an invoice", file_path="/models/./invoice.py")
    assert [m.id for m in out.matched] == ["entity_type/invoice"]
    # the prompt's block delivered `invoice`; the file adds `order`, without a Code part
    assert [(m.id, m.why, m.line) for m in out.file_matched] == [
        ("entity_type/order", "file", "order. Notes: One per checkout.")
    ]
    assert out.file_text == render.joined(["order. Notes: One per checkout."])
    assert out.file_tokens == render.shown_tokens(out.file_text)
    alone = await _try(file_path="models/invoice.py", repo="acme/billing")
    assert [m.id for m in alone.file_matched] == ["entity_type/invoice", "entity_type/order"]
    assert alone.matched == [] and alone.text == ""
    assert "Code:" not in alone.file_text


async def test_a_file_needs_one_repository_the_caller_reads(vocab: Vocabulary) -> None:
    vocab.namespace_repositories = [BILLING, Repository(OTHER, "acme/web", "cns")]
    with pytest.raises(ValidationError) as refused:
        await _try(file_path="models/invoice.py")
    assert refused.value.extra["reason"] == "ref_repository_required"
    assert refused.value.extra["field"] == "file_path"
    assert refused.value.message == (
        "No repository named for 'models/invoice.py', and this namespace does not have "
        "exactly one you can read; choose one: 'acme/billing', 'acme/web'."
    )
    vocab.namespace_repositories = []
    with pytest.raises(ValidationError) as none:
        await _try(file_path="models/invoice.py")
    assert none.value.message.endswith("you can read; choose one.")
    with pytest.raises(ValidationError) as unknown:
        await _try(file_path="models/invoice.py", repo="acme/secret")
    assert (unknown.value.extra["reason"], unknown.value.extra["field"]) == (
        "ref_repository_unknown",
        "repo",
    )
    assert unknown.value.message == (
        "No repository 'acme/secret' that you can read; choose another."
    )


async def test_delivery_off_answers_without_a_read(
    vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 0)
    out = await _try(prompt="an invoice")
    assert out == NamespaceTryOntologyOutput(enabled=False) and vocab.reads == 0


async def test_a_namespace_without_vocabulary_delivers_nothing(vocab: Vocabulary) -> None:
    vocab.present = False
    out = await _try(prompt="an invoice")
    assert out == NamespaceTryOntologyOutput(enabled=True, budget_tokens=250)


async def test_an_unread_vocabulary_is_a_503_never_an_empty_block(vocab: Vocabulary) -> None:
    vocab.present = None
    with pytest.raises(BackendUnavailableError) as unread:
        await _try(prompt="an invoice")
    assert unread.value.extra["reason"] == "vocabulary_unread"


async def test_the_entry_cap_is_counted(vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "vocabulary_entries_max", 2)
    out = await _try(prompt="the order")
    assert (out.entries, out.capped) == (2, 1)
    assert out.matched == [] and out.skipped == []  # `order` is past the cap


# The preview of one entry: rendered from the request over the stored row, never saved.


@pytest.fixture
def stored(table: Ontology, refs: Refs, vocab: Vocabulary) -> Ontology:
    return table


async def _preview(**entry: Any) -> Any:
    out = await _try(entry={"kind": "entity_type", "name": "invoice", **entry})
    assert out.matched == [] and out.text == ""
    return out


async def test_a_preview_renders_the_edit_over_the_stored_entry(stored: Ontology) -> None:
    await stored.ch.insert(
        "loom.namespace_ontology",
        [_stored("invoice", kind="entity_type", description="A bill sent to a customer.")],
    )
    out = await _preview(
        usage_notes="Totals exclude tax.", code_refs=["acme/billing:models/invoice.py#Invoice"]
    )
    p = out.preview
    assert p is not None and (out.enabled, out.budget_tokens) == (True, 250)
    assert (p.line, p.code, p.tokens) == (INVOICE_LINE, "full", render.shown_tokens(INVOICE_LINE))
    file_line = "invoice — A bill sent to a customer. Notes: Totals exclude tax."
    assert (p.file_line, p.file_tokens) == (file_line, render.shown_tokens(file_line))
    assert (p.delivered, p.why, p.code_only) == (True, "", False)
    assert p.code_refs == ["acme/billing:models/invoice.py#Invoice"]
    assert p.code_refs_declared == [f"{READ}:models/invoice.py#Invoice"]
    assert stored.ch.inserted("namespace_ontology") == [stored.final()[0]]  # nothing written


async def test_a_preview_shows_a_kept_ref_as_its_live_row_reads_it(
    stored: Ontology, ref_rows: RefRows
) -> None:
    """Fails when the preview of an edit to a term whose code changed shows the declared
    place and no marker, a line agents are not given."""
    declared = f"{READ}:models/invoice.py#Invoice"
    await stored.ch.insert(
        "loom.namespace_ontology",
        [
            _stored(
                "invoice",
                kind="entity_type",
                description="A bill sent to a customer.",
                code_refs=[declared],
            )
        ],
    )
    changed = {"path": "models/bills.py", "shown_state": "changed", "change_kind": "members"}
    ref_rows.put(row(declared, kind="entity_type", name="invoice", **changed))
    p = (await _preview(usage_notes="Totals exclude tax.")).preview
    assert p is not None and p.line == (
        "invoice — A bill sent to a customer. Notes: Totals exclude tax. Code: "
        "acme/billing:models/bills.py#Invoice [possibly stale: Invoice changed since this "
        "was accepted; read the code before relying on it]"
    )


async def test_a_preview_gives_the_code_part_as_the_budget_holds_it(
    stored: Ontology, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent = [f"acme/billing:server/billing/models/invoice{i}.py#InvoiceRecord" for i in range(3)]
    notes = "Totals exclude tax, shipping and refunds."
    assert (await _preview(usage_notes=notes, code_refs=sent)).preview.code == "full"
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 80)
    p = (await _preview(usage_notes=notes, code_refs=sent)).preview
    assert p.code == "count" and "Code: 3 refs; read them with loom_op" in p.line
    none = (await _preview(usage_notes="Notes.")).preview
    assert none.code == "none" and "Code:" not in none.line


# Refs whose count form is shorter than the full one.
LONG_REFS = [f"server/billing/models/invoice{i}.py#InvoiceRecord" for i in range(3)]


async def test_a_preview_takes_the_code_form_the_prompt_block_prints(
    stored: Ontology, vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A block of 4B+1 shown characters is over B tokens, though `tokens_of` floors it to
    B: the preview gives the count form, as the block a prompt gets does."""
    sent = [f"acme/billing:{r}" for r in LONG_REFS]
    full = (await _preview(usage_notes="x", code_refs=sent)).preview.line
    notes = "x" * (80 * 4 + 1 - render.shown_chars(render.joined([full])) + 1)
    p = (await _preview(usage_notes=notes, code_refs=sent)).preview
    assert p.code == "full" and render.shown_chars(render.joined([p.line])) == 80 * 4 + 1
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 80)
    p = (await _preview(usage_notes=notes, code_refs=sent)).preview
    assert (p.code, p.delivered) == ("count", True)
    vocab.rows = [_row("invoice", usage_notes=notes, code_refs=[f"{READ}:{r}" for r in LONG_REFS])]
    [served] = (await _try(prompt="an invoice")).matched
    assert served.line == p.line and served.tokens == p.tokens


async def test_a_preview_whose_line_fits_in_no_form_is_over_budget(
    stored: Ontology, vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 80)
    sent = [f"acme/billing:{r}" for r in LONG_REFS]
    p = (await _preview(usage_notes="x" * 300, code_refs=sent)).preview
    assert (p.delivered, p.why, p.code) == (False, "over_budget", "full")
    assert "Code: acme/billing:server/billing/models/invoice0.py#InvoiceRecord" in p.line
    vocab.rows = [
        _row("invoice", usage_notes="x" * 300, code_refs=[f"{READ}:{r}" for r in LONG_REFS])
    ]
    tried = await _try(prompt="an invoice")
    assert [(s.id, s.reason) for s in tried.skipped] == [("entity_type/invoice", "over_budget")]


@pytest.mark.parametrize(
    ("entry", "why"),
    [
        ({"usage_notes": "x", "status": "pending"}, "pending"),
        ({"usage_notes": "x", "status": "tombstoned"}, "retired"),
        ({"description": "A bill."}, "no_notes_or_refs"),
    ],
)
async def test_a_preview_says_why_agents_would_not_be_told(
    stored: Ontology, entry: dict[str, Any], why: str
) -> None:
    p = (await _preview(**entry)).preview
    assert (p.delivered, p.why) == (False, why)


async def test_a_preview_with_delivery_off_or_past_the_cap_is_not_delivered(
    stored: Ontology, vocab: Vocabulary, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "vocabulary_entries_max", 2)
    # no build held: the cap is not checked
    assert (await _preview(name="zebra", usage_notes="x")).preview.delivered is True
    await _try(prompt="warm the cache")
    assert voc.cached("acme", "eng").last_id == "entity_type/invoice"
    p = (await _preview(name="zebra", usage_notes="x")).preview
    assert (p.delivered, p.why) == (False, "over_cap")
    assert (await _preview(name="account", usage_notes="x")).preview.delivered is True
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 0)
    off = await _preview(usage_notes="x")
    assert (off.enabled, off.preview.delivered, off.preview.why) == (False, False, "delivery_off")


async def test_a_preview_says_when_only_code_matches_the_term(stored: Ontology) -> None:
    alone = (await _preview(name="order", usage_notes="x")).preview
    assert alone.code_only is True
    named = (await _preview(name="order", usage_notes="x", aliases=["purchase order"])).preview
    assert named.code_only is False


async def test_a_preview_is_checked_as_a_register_and_sent_alone(stored: Ontology) -> None:
    with pytest.raises(ValidationError) as both:
        await _try(prompt="an invoice", entry={"kind": "entity_type", "name": "invoice"})
    assert both.value.extra["reason"] == "try_entry_with_prompt"
    assert both.value.message == (
        "Send entry alone: a preview of one term takes no prompt or file_path."
    )
    with pytest.raises(ValidationError) as misplaced:
        await _try(entry={"kind": "attribute", "name": "region", "aliases": ["area"]})
    assert misplaced.value.extra["reason"] == "aliases_on_attribute"
    await stored.ch.insert(
        "loom.namespace_ontology",
        [_stored("customer", kind="entity_type", usage_notes="x", aliases=["client"])],
    )
    with pytest.raises(ValidationError) as folded:
        await _preview(aliases=["clients"])
    assert folded.value.extra["reason"] == "alias_taken"
    assert stored.ch.inserted("namespace_ontology") == stored.final()
