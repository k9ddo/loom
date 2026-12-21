"""The text agents read of a team vocabulary (`vocabulary_render`): one term's line, the
startup index, a prompt's and a file's blocks, and the plugin manifest, each held to its
budget as the pack counts it, after `escape_data`."""

from __future__ import annotations

import dataclasses
import json
from typing import Any

import pytest

from server.identity.domain import vocabulary_render as render
from server.identity.domain.vocabulary_compile import (
    CompiledVocabulary,
    VocabEntry,
    compile_entry,
    compile_vocabulary,
)
from server.identity.domain.vocabulary_match import Match
from server.memory.domain.context_layout import escape_data

REPO = "aaaaaaaaaa"
OTHER = "bbbbbbbbbb"
NAMES = {REPO: "acme/billing", OTHER: "acme/secret"}
READER = render.ReaderView(frozenset({REPO}), admin=False)
HEAD = (
    "Team vocabulary\n"
    "Terms defined by this namespace's admins. Where the code disagrees, the code wins."
)
LOOKUP = 'loom_op {"op": "namespace.list_ontology", "arguments": {"names": ["%s"]}}'
CUSTOMER_REF = f"{REPO}:models/customer.py#Customer"


def _row(name: str, kind: str = "entity_type", **fields: Any) -> dict[str, Any]:
    return {
        "kind": kind,
        "name": name,
        "status": "accepted",
        "aliases": [],
        "description": "",
        "usage_notes": "",
        "code_refs": [],
        "transitive": False,
        **fields,
    }


def _entry(name: str = "customer", *, states: Any = (), **fields: Any) -> VocabEntry:
    return compile_entry(_row(name, **fields), states, repo_names=NAMES)


def _state(declared: str, shown_state: str, **fields: Any) -> dict[str, Any]:
    return {
        "kind": "entity_type",
        "name": "customer",
        "declared": declared,
        "shown_state": shown_state,
        **fields,
    }


def _vocabulary(*rows: dict[str, Any]) -> CompiledVocabulary:
    v = compile_vocabulary(list(rows), (), repo_names=NAMES, entries_max=1_000)
    assert v is not None
    return v


def test_the_line_of_the_prd_example() -> None:
    entry = _entry(
        description="a paying account",
        usage_notes=(
            "excludes test accounts (is_test); the active-customer count is "
            "billing.active_customers()"
        ),
        code_refs=[CUSTOMER_REF],
    )
    assert render.line(entry, READER, code="full") == (
        "customer — a paying account. Notes: excludes test accounts (is_test); the "
        "active-customer count is billing.active_customers(). Code: "
        "acme/billing:models/customer.py#Customer"
    )


@pytest.mark.parametrize(
    ("fields", "line"),
    [
        # a stop after a text without one, and none after one that has it
        (
            {"description": "a paying account", "usage_notes": "x"},
            "customer — a paying account. Notes: x.",
        ),
        (
            {"description": "a paying account.", "usage_notes": "x."},
            "customer — a paying account. Notes: x.",
        ),
        ({"description": "pays!", "usage_notes": "why?"}, "customer — pays! Notes: why?"),
        ({"description": "one of:", "usage_notes": "x"}, "customer — one of: Notes: x."),
        ({"description": "cut…", "usage_notes": "x"}, "customer — cut… Notes: x."),
        # no description: the stop follows the name
        ({"usage_notes": "excludes test accounts"}, "customer. Notes: excludes test accounts."),
        (
            {"code_refs": [CUSTOMER_REF]},
            "customer. Code: acme/billing:models/customer.py#Customer",
        ),
        # whitespace in the notes folds, as in the description
        ({"usage_notes": "two\n  lines"}, "customer. Notes: two lines."),
    ],
)
def test_line_stops(fields: dict[str, Any], line: str) -> None:
    assert render.line(_entry(**fields), READER, code="full") == line


def test_a_relation_prints_its_kind_and_flag_and_an_entity_type_does_not() -> None:
    verb = _entry("depends_on", kind="relation_verb", transitive=True, usage_notes="one way")
    assert render.line(verb, READER, code="full") == (
        "depends_on (relation, transitive). Notes: one way."
    )
    plain = _entry("owns", kind="relation_verb", description="holds")
    assert render.line(plain, READER, code="full") == "owns (relation) — holds."


def test_a_long_description_keeps_its_cut_mark_and_takes_no_stop() -> None:
    entry = _entry(description="a paying account, " * 20, usage_notes="x")
    line = render.line(entry, READER, code="full")
    assert line.startswith("customer — a paying account,") and "… Notes: x." in line
    assert ".… " not in line and "…. " not in line


def test_a_file_line_has_no_code_part() -> None:
    entry = _entry(code_refs=[CUSTOMER_REF])
    assert render.line(entry, READER, code="none") == "customer."
    noted = _entry(usage_notes="excludes test accounts", code_refs=[CUSTOMER_REF])
    assert render.line(noted, READER, code="none") == "customer. Notes: excludes test accounts."


def test_the_code_part_lists_three_readable_refs_and_counts_the_rest() -> None:
    refs = [f"{REPO}:models/m{i}.py#M{i}" for i in range(5)]
    entry = _entry(code_refs=[f"{OTHER}:secret.py", *refs])
    line = render.line(entry, READER, code="full")
    assert line == (
        "customer. Code: acme/billing:models/m0.py#M0, acme/billing:models/m1.py#M1, "
        "acme/billing:models/m2.py#M2, +2 more"
    )
    # a ref the reader cannot read is named nowhere, and alone it leaves no Code part
    assert "secret" not in line
    hidden = _entry(code_refs=[f"{OTHER}:secret.py"], usage_notes="x")
    assert render.line(hidden, READER, code="full") == "customer. Notes: x."


def test_the_count_form_names_the_lookup_with_the_entrys_own_name() -> None:
    one = _entry(code_refs=[CUSTOMER_REF])
    assert render.line(one, READER, code="count") == (
        "customer. Code: 1 ref; read it with " + LOOKUP % "customer"
    )
    two = _entry("Order<T>", code_refs=[CUSTOMER_REF, f"{REPO}:b.py"])
    line = render.line(two, READER, code="count")
    assert line == "Order<T>. Code: 2 refs; read them with " + LOOKUP % "Order\\u003cT\\u003e"
    # as the agent reads it: only the name's own brackets are escaped, never the hint's
    assert escape_data(line) == (
        "Order&lt;T&gt;. Code: 2 refs; read them with " + LOOKUP % "Order\\u003cT\\u003e"
    )
    assert json.loads(render.lookup("Order<T>").removeprefix("loom_op "))["arguments"] == {
        "names": ["Order<T>"]
    }


def test_a_renamed_ref_prints_its_new_place_and_a_pending_one_its_declared_place() -> None:
    renamed = _entry(
        code_refs=[CUSTOMER_REF],
        states=[_state(CUSTOMER_REF, "renamed", path="models/client.py", qualified_name="Client")],
    )
    assert render.line(renamed, READER, code="full") == (
        "customer. Code: acme/billing:models/client.py#Client"
    )
    pending = _entry(code_refs=[CUSTOMER_REF])
    assert render.line(pending, READER, code="full").endswith("models/customer.py#Customer")


@pytest.mark.parametrize(
    ("states", "marker"),
    [
        (
            [_state(CUSTOMER_REF, "changed", change_kind="signature", qualified_name="Customer")],
            "[possibly stale: Customer's signature changed since this was accepted; read the "
            "code before relying on it]",
        ),
        (
            [
                _state(
                    CUSTOMER_REF,
                    "changed",
                    change_kind="members",
                    qualified_name="billing.Customer",
                    confirmed_at="2026-01-01 00:00:00",
                )
            ],
            "[possibly stale: Customer changed since this was last confirmed; read the code "
            "before relying on it]",
        ),
        (
            [_state(CUSTOMER_REF, "missing")],
            "[possibly stale: Customer was removed since this was accepted; read the code "
            "before relying on it]",
        ),
        (
            [
                _state(CUSTOMER_REF, "missing"),
                _state(f"{REPO}:a.py", "missing"),
                _state(f"{REPO}:b.py#B", "changed"),
            ],
            "[possibly stale: Customer was removed since this was accepted, and 2 more refs "
            "changed; read the code before relying on it]",
        ),
        (
            [_state(CUSTOMER_REF, "missing"), _state(f"{REPO}:a.py", "changed")],
            "[possibly stale: Customer was removed since this was accepted, and 1 more ref "
            "changed; read the code before relying on it]",
        ),
        # a stale ref the reader cannot read is marked without being named
        (
            [_state(f"{OTHER}:secret.py#S", "changed")],
            "[possibly stale; read the code before relying on it]",
        ),
    ],
)
def test_the_stale_marker(states: list[dict[str, Any]], marker: str) -> None:
    refs = [CUSTOMER_REF, f"{REPO}:a.py", f"{REPO}:b.py#B", f"{OTHER}:secret.py#S"]
    entry = _entry(code_refs=refs, states=states, usage_notes="x")
    assert render.line(entry, READER, code="none") == f"customer. Notes: x. {marker}"


@pytest.mark.parametrize("state", ["pending", "unresolved", "renamed", "current"])
def test_no_marker_for_a_ref_that_is_not_stale(state: str) -> None:
    entry = _entry(code_refs=[CUSTOMER_REF], states=[_state(CUSTOMER_REF, state)])
    assert "possibly stale" not in render.line(entry, READER, code="full")


@pytest.mark.parametrize("text", ["plain", "a <tag> and >> and <<", "", "<"])
def test_shown_chars_is_the_length_once_escaped(text: str) -> None:
    assert render.shown_chars(text) == len(escape_data(text))


def test_the_index_lists_every_name_and_ends_with_the_lookup() -> None:
    v = _vocabulary(
        _row("customer", aliases=["patron", "client"], usage_notes="x"),
        _row("invoice", usage_notes="x"),
        _row("depends_on", "relation_verb", transitive=True, aliases=["needs"], usage_notes="x"),
        _row("owns", "relation_verb", usage_notes="x"),
    )
    body, complete = render.index_body(v, tokens=100)
    assert complete
    assert body == (
        f"{HEAD}\ncustomer (also: patron, client), invoice, depends_on (relation, transitive; "
        f"also: needs), owns (relation); read one with {LOOKUP % 'NAME'}"
    )
    assert escape_data(body) == body  # the placeholder holds no bracket the pack escapes
    assert render.shown_tokens(body) <= 100


def test_a_cut_index_says_how_many_more() -> None:
    v = _vocabulary(*(_row(f"term_number_{i:02}", usage_notes="x") for i in range(20)))
    body, complete = render.index_body(v, tokens=100)
    assert not complete
    names = ", ".join(f"term_number_{i:02}" for i in range(12))
    assert body == f"{HEAD}\n{names}, and 8 more; read one with {LOOKUP % 'NAME'}"
    assert render.shown_tokens(body) <= 100
    # a budget no name fits counts them all
    body, complete = render.index_body(v, tokens=50)
    assert (body, complete) == (f"{HEAD}\n20 terms; read one with {LOOKUP % 'NAME'}", False)


def test_joined_writes_the_head_and_one_item_a_line() -> None:
    assert render.joined([]) == ""
    assert render.joined(["a.", "b."]) == f"{HEAD}\n- a.\n- b."


def _matches(v: CompiledVocabulary, *names: str) -> list[Match]:
    index = {e.name: i for i, e in enumerate(v.entries)}
    return [Match(index[n], "", 0) for n in names]


def test_a_prompt_block_serves_its_matches_in_order_within_the_budget() -> None:
    v = _vocabulary(
        *(_row(f"t{i}", usage_notes=f"note {i}", code_refs=[f"{REPO}:t{i}.py"]) for i in range(7))
    )
    block = render.prompt_block(
        v,
        _matches(v, "t3", "t0", "t1", "t2", "t4", "t5", "t6"),
        READER,
        tokens=250,
        seen=frozenset({"entity_type/t0"}),
    )
    # the first five the session does not hold, in match order
    assert block.served == tuple(f"entity_type/t{i}" for i in (3, 1, 2, 4, 5))
    assert block.lines == tuple(
        f"t{i}. Notes: note {i}. Code: acme/billing:t{i}.py" for i in (3, 1, 2, 4, 5)
    )
    assert block.text == render.joined(block.lines)
    assert block.tokens == render.shown_tokens(block.text) <= 250
    assert block.left_out == ()


def test_a_line_that_does_not_fit_takes_the_count_form_then_is_left_out() -> None:
    notes = "n" * 280
    refs = [f"{REPO}:models/very/long/path/to/the/module_{i}.py#Symbol{i}" for i in range(3)]
    v = _vocabulary(
        _row("first", usage_notes=notes, code_refs=refs),
        _row("second", usage_notes=notes, code_refs=refs),
    )
    block = render.prompt_block(
        v, _matches(v, "first", "second"), READER, tokens=130, seen=frozenset()
    )
    assert block.served == ("entity_type/first",)
    assert block.lines == (
        f"first. Notes: {notes}. Code: 3 refs; read them with {LOOKUP % 'first'}",
    )
    assert block.left_out == ("entity_type/second",)
    assert render.shown_chars(block.text) <= 130 * 4


def test_prompt_line_takes_the_first_code_form_its_room_holds() -> None:
    refs = [f"{REPO}:models/very/long/path/to/the/module_{i}.py#Symbol{i}" for i in range(3)]
    e = _entry(usage_notes="Notes.", code_refs=refs)
    full, count = (render.line(e, READER, code=c) for c in ("full", "count"))
    room = render.shown_chars(f"\n- {full}")
    assert render.prompt_line(e, READER, room=room) == (full, "full")
    assert render.prompt_line(e, READER, room=room - 1) == (count, "count")
    assert render.prompt_line(e, READER, room=render.shown_chars(f"\n- {count}") - 1) is None
    plain = _entry(usage_notes="Notes.")
    assert render.prompt_line(plain, READER, room=100) == ("customer. Notes: Notes.", "none")


def test_a_name_alias_or_note_with_a_newline_stays_on_its_line() -> None:
    e = _entry("sales\norder", usage_notes="One per\n- checkout.")
    assert render.line(e, READER, code="full") == "sales order. Notes: One per - checkout."
    v = _vocabulary(_row("sales\norder", aliases=["big\n- order"], usage_notes="x"))
    body, _ = render.index_body(v, tokens=100)
    assert body == f"{HEAD}\nsales order (also: big - order); read one with {LOOKUP % 'NAME'}"


def test_a_block_of_brackets_stays_within_its_budget_once_escaped() -> None:
    v = _vocabulary(*(_row(f"t{i}", usage_notes="<" * 60 + ">" * 60) for i in range(3)))
    block = render.prompt_block(
        v, _matches(v, "t0", "t1", "t2"), READER, tokens=250, seen=frozenset()
    )
    assert len(block.served) == 1 and block.left_out == ("entity_type/t1", "entity_type/t2")
    assert len(escape_data(block.text)) <= 250 * 4


def test_a_file_block_serves_three_lines_without_code() -> None:
    rows = [_row(f"t{i}", usage_notes=f"n{i}", code_refs=[f"{REPO}:shared.py"]) for i in range(5)]
    v = _vocabulary(*rows)
    entries = v.by_path[(REPO, "shared.py")]
    block = render.file_block(v, entries, READER, seen=frozenset({"entity_type/t1"}))
    assert block.served == ("entity_type/t0", "entity_type/t2", "entity_type/t3")
    assert block.lines == ("t0. Notes: n0.", "t2. Notes: n2.", "t3. Notes: n3.")
    assert block.text == render.joined(block.lines)


def test_a_file_line_over_its_bound_is_left_out() -> None:
    v = _vocabulary(
        _row("big", usage_notes="n", code_refs=[f"{REPO}:f.py"]),
        _row("small", usage_notes="n", code_refs=[f"{REPO}:f.py"]),
    )
    # notes past every wire cap: a line of more than LINE_TOKENS_MAX
    big = dataclasses.replace(v.entries[0], usage_notes="n" * 900)
    v = dataclasses.replace(v, entries=(big, v.entries[1]))
    block = render.file_block(v, (0, 1), READER, seen=frozenset())
    assert (block.served, block.left_out) == (("entity_type/small",), ("entity_type/big",))


def test_the_manifest_ships_lines_keys_and_readable_paths() -> None:
    v = _vocabulary(
        _row(
            "customer",
            aliases=["patron"],
            usage_notes="x",
            code_refs=[CUSTOMER_REF, f"{OTHER}:s.py"],
        ),
        _row("order", usage_notes="y"),
    )
    data = render.manifest(v, READER)
    assert (data.complete, data.lines_complete, data.paths_complete) == (True, True, True)
    customer, order = data.entries
    assert customer.id == "entity_type/customer" and customer.has_refs
    assert customer.line == "customer. Notes: x. Code: acme/billing:models/customer.py#Customer"
    assert customer.file_line == "customer. Notes: x."
    assert (customer.tokens, customer.file_tokens) == (
        render.shown_tokens(customer.line),
        render.shown_tokens(customer.file_line),
    )
    assert (order.has_refs, order.file_line, order.file_tokens) == (False, "", 0)
    # only the readable ref's file is listed
    assert data.paths == {f"{REPO}:models/customer.py": (0,)}
    assert {
        t: [(k.rest, k.code_only, k.entry, k.alias) for k in keys] for t, keys in data.first.items()
    } == {
        "customer": [((), False, 0, "")],
        "patron": [((), False, 0, "patron")],
        "order": [((), True, 1, "")],
    }


def test_a_term_whose_refs_the_reader_cannot_read_ships_as_one_without_refs() -> None:
    v = _vocabulary(_row("ledger", usage_notes="x", code_refs=[f"{OTHER}:s.py"]))
    (ledger,) = render.manifest(v, READER).entries
    assert (ledger.has_refs, ledger.line, ledger.file_line) == (False, "ledger. Notes: x.", "")
    assert render.readable_refs(v.entries[0], READER) == []
    both = render.ReaderView(frozenset({REPO, OTHER}), admin=False)
    assert render.manifest(v, both).entries[0].has_refs


def test_the_manifest_is_cut_past_each_byte_bound() -> None:
    v = _vocabulary(
        *(
            _row(f"term{i:03}", usage_notes="n" * 50, code_refs=[f"{REPO}:f{i}.py"])
            for i in range(50)
        )
    )
    keys_cut = render.manifest(v, READER, keys_bytes=600)
    assert not keys_cut.complete and keys_cut.lines_complete
    keyed = {k.entry for keys in keys_cut.first.values() for k in keys}
    assert keyed == set(range(max(keyed) + 1)) and max(keyed) < 49
    lines_cut = render.manifest(v, READER, lines_bytes=1_000)
    assert lines_cut.complete and not lines_cut.lines_complete
    assert lines_cut.entries[0].line and not lines_cut.entries[-1].line
    paths_cut = render.manifest(v, READER, paths_bytes=300)
    assert not paths_cut.paths_complete and 0 < len(paths_cut.paths) < 50
    assert not paths_cut.entries[-1].file_line
