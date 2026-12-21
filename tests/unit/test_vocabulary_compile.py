"""A namespace's deliverable vocabulary compiled for matching (`vocabulary_compile`): which
rows it keeps and in what order, the entry cap, each entry's refs at their places and
states, the common-word guard, the path index, and the weight the cache bounds it by."""

from __future__ import annotations

import sys
from collections.abc import Mapping
from dataclasses import fields, is_dataclass
from typing import Any

import pytest

from server.identity.domain.vocabulary_compile import (
    compile_entry,
    compile_vocabulary,
    shown_description,
)
from server.identity.domain.vocabulary_fold import code_only, fold_tokens

REPO = "aaaaaaaaaa"
NAMES = {REPO: "acme/billing"}


def _row(name: str, kind: str = "entity_type", **fields: Any) -> dict[str, Any]:
    return {
        "kind": kind,
        "name": name,
        "status": "accepted",
        "aliases": [],
        "description": "",
        "usage_notes": "notes",
        "code_refs": [],
        "transitive": False,
        **fields,
    }


def test_only_deliverable_rows_compile_in_kind_and_name_order() -> None:
    rows = [
        _row("depends_on", "relation_verb", transitive=True),
        _row("invoice"),
        _row("customer", code_refs=[f"{REPO}:models/customer.py#Customer"], usage_notes=""),
        _row("draft", status="pending"),
        _row("plain", usage_notes=""),
        _row("gone", status="tombstoned"),
    ]
    v = compile_vocabulary(rows, (), repo_names=NAMES, entries_max=100)
    assert v is not None
    assert [e.id for e in v.entries] == [
        "entity_type/customer",
        "entity_type/invoice",
        "relation_verb/depends_on",
    ]
    assert v.by_id["relation_verb/depends_on"].transitive is True
    assert all(v.by_id[e.id] is e for e in v.entries)
    assert (v.capped, v.last_id) == (0, "")


def test_nothing_deliverable_compiles_to_none() -> None:
    rows = [_row("draft", status="pending"), _row("plain", usage_notes="")]
    assert compile_vocabulary(rows, (), repo_names=NAMES, entries_max=100) is None
    assert compile_vocabulary([], (), repo_names=NAMES, entries_max=100) is None


def test_past_the_cap_the_later_entries_are_counted_and_the_last_one_named() -> None:
    rows = [_row(f"term{i:02}") for i in range(12)]
    v = compile_vocabulary(rows, (), repo_names=NAMES, entries_max=10)
    assert v is not None
    assert [e.name for e in v.entries] == [f"term{i:02}" for i in range(10)]
    assert (v.capped, v.last_id) == (2, "entity_type/term09")
    # a read the cap cut short says how many the namespace holds
    v = compile_vocabulary(rows[:10], (), repo_names=NAMES, entries_max=10, total=15)
    assert v is not None and v.capped == 5


def test_each_name_and_alias_is_a_key_once_and_a_one_word_common_key_is_code_only() -> None:
    v = compile_vocabulary(
        [
            _row("order"),
            _row("sales_order", aliases=["SalesOrders", "order book"]),
            _row("user", aliases=["account holder"]),
        ],
        (),
        repo_names=NAMES,
        entries_max=100,
    )
    assert v is not None
    keys = {(k.tokens, k.entry, k.alias) for k in v.keys}
    # `SalesOrders` folds as the name: one key, the name's
    assert keys == {
        (("order",), 0, ""),
        (("sale", "order"), 1, ""),
        (("order", "book"), 1, "order book"),
        (("user",), 2, ""),
        (("account", "holder"), 2, "account holder"),
    }
    assert all(k.code_only == code_only(k.tokens) for k in v.keys)
    assert [k.code_only for k in v.keys if k.tokens == ("order",)] == [True]
    order, sales_order, user = v.entries
    assert order.keys_text == frozenset({"order"})
    assert sales_order.keys_text == frozenset({"sale_order", "order_book"})
    # guarded: every name and alias one common word
    assert (order.code_only, sales_order.code_only, user.code_only) == (True, False, False)


def test_an_alias_of_two_words_clears_the_guard_of_a_common_word() -> None:
    plain = compile_entry(_row("order"), (), repo_names=NAMES)
    aliased = compile_entry(_row("order", aliases=["purchase order"]), (), repo_names=NAMES)
    common_alias = compile_entry(_row("order", aliases=["request"]), (), repo_names=NAMES)
    business = compile_entry(_row("customer"), (), repo_names=NAMES)
    assert (plain.code_only, aliased.code_only, common_alias.code_only) == (True, False, True)
    assert business.code_only is False


def test_a_followed_ref_keeps_its_declared_symbol_while_that_still_names_the_code() -> None:
    """Fails when a line shows the index's qualified name (`models.customer::Customer`)
    for code that only moved file, or the old name for code that was renamed."""
    moved, renamed = f"{REPO}:models/customer.py#Customer", f"{REPO}:models/customer.py#save"
    rows = [_row("customer", code_refs=[moved, renamed])]

    def state(declared: str, path: str, qualified: str, shown: str) -> dict[str, Any]:
        return {
            "kind": "entity_type",
            "name": "customer",
            "declared": declared,
            "path": path,
            "qualified_name": qualified,
            "shown_state": shown,
        }

    states = [
        state(moved, "models/accounts.py", "models.accounts::Customer", "current"),
        state(renamed, "models/customer.py", "models.customer::Customer.save_all", "renamed"),
    ]
    v = compile_vocabulary(rows, states, repo_names=NAMES, entries_max=100)
    assert v is not None
    assert [(r.path, r.symbol) for r in v.entries[0].refs] == [
        ("models/accounts.py", "Customer"),
        ("models/customer.py", "models.customer::Customer.save_all"),
    ]


def test_a_ref_reads_pending_at_its_declared_place_until_it_has_a_state_row() -> None:
    stored = f"{REPO}:models/customer.py#Customer"
    gone = f"{REPO}:models/old.py#Old"
    rows = [_row("customer", code_refs=[stored, f"{REPO}:docs/customer.md"])]
    states = [
        {
            "kind": "entity_type",
            "name": "customer",
            "declared": stored,
            "path": "models/client.py",
            "qualified_name": "Client",
            "shown_state": "changed",
            "change_kind": "signature",
            "confirmed_at": "2026-01-01 00:00:00",
        },
        # a row of a ref the entry no longer stores counts for nothing
        {"kind": "entity_type", "name": "customer", "declared": gone, "shown_state": "missing"},
    ]
    v = compile_vocabulary(rows, states, repo_names=NAMES, entries_max=100)
    assert v is not None
    followed, file_ref = v.entries[0].refs
    assert (followed.repo_name, followed.path, followed.symbol) == (
        "acme/billing",
        "models/client.py",
        "Client",
    )
    assert (followed.declared_path, followed.declared_symbol) == ("models/customer.py", "Customer")
    assert (followed.shown_state, followed.change_kind, followed.confirmed) == (
        "changed",
        "signature",
        True,
    )
    assert (file_ref.path, file_ref.symbol, file_ref.shown_state) == (
        "docs/customer.md",
        "",
        "pending",
    )
    # every place a ref points at, current and declared, finds the entry
    assert v.by_path == {
        (REPO, "models/client.py"): (0,),
        (REPO, "models/customer.py"): (0,),
        (REPO, "docs/customer.md"): (0,),
    }


def test_a_build_holds_the_repositories_its_refs_name_and_its_stale_entry_count() -> None:
    other = "bbbbbbbbbb"
    rows = [
        _row("customer", code_refs=[f"{REPO}:a.py", f"{other}:b.py"]),
        _row("invoice", code_refs=[f"{REPO}:c.py", f"{REPO}:d.py"]),
        _row("ledger"),
    ]
    states = [
        {
            "kind": "entity_type",
            "name": "customer",
            "declared": f"{REPO}:a.py",
            "shown_state": "renamed",
        },
        {
            "kind": "entity_type",
            "name": "invoice",
            "declared": f"{REPO}:c.py",
            "shown_state": "changed",
        },
        {
            "kind": "entity_type",
            "name": "invoice",
            "declared": f"{REPO}:d.py",
            "shown_state": "missing",
        },
    ]
    v = compile_vocabulary(rows, states, repo_names=NAMES, entries_max=100)
    assert v is not None and v.repo_ids == {REPO, other}
    # an entry counts once however many of its refs changed, and a rename marks nothing
    assert v.stale_count == 1
    plain = compile_vocabulary([_row("ledger")], (), repo_names=NAMES, entries_max=100)
    assert plain is not None and (plain.repo_ids, plain.stale_count) == (frozenset(), 0)


def test_a_repository_the_registry_does_not_name_leaves_the_name_empty() -> None:
    entry = compile_entry(_row("customer", code_refs=["zzzzzzzzzz:a.py"]), (), repo_names=NAMES)
    assert (entry.refs[0].repo_id, entry.refs[0].repo_name) == ("zzzzzzzzzz", "")


@pytest.mark.parametrize(
    ("text", "shown"),
    [
        ("A paying account.", "A paying account."),
        ("  a   paying\naccount ", "a paying account"),
        ("x" * 160, "x" * 160),
    ],
)
def test_a_short_description_is_shown_whole(text: str, shown: str) -> None:
    assert shown_description(text) == shown


def test_a_long_description_is_cut_at_a_word_and_marked() -> None:
    text = "a paying account, excluding test accounts " * 5
    shown = shown_description(text)
    clause = "a paying account, excluding test accounts "
    assert shown == clause * 3 + "a paying account, excluding test…"
    # the cut falls between two words, and the mark is within the 160 every budget counts
    assert len(shown) <= 160 and text[len(shown) - 1] == " "
    one_word = "y" * 400
    assert shown_description(one_word) == "y" * 159 + "…"


def _graph_size(root: object) -> int:
    """`sys.getsizeof` summed over every object reachable from `root`, each once."""
    seen: set[int] = set()
    stack = [root]
    total = 0
    while stack:
        obj = stack.pop()
        if id(obj) in seen:
            continue
        seen.add(id(obj))
        total += sys.getsizeof(obj)
        if is_dataclass(obj) and not isinstance(obj, type):
            stack.extend(getattr(obj, f.name) for f in fields(obj))
        elif isinstance(obj, Mapping):
            stack.extend(obj.keys())
            stack.extend(obj.values())
        elif isinstance(obj, tuple | list | frozenset | set):
            stack.extend(obj)
        elif hasattr(obj, "__slots__") and not isinstance(obj, str | int | bool):
            stack.extend(getattr(obj, name) for name in obj.__slots__)
    return total


@pytest.mark.parametrize("n", [200, 5000])
def test_the_weight_is_within_a_factor_of_two_of_the_measured_size(n: int) -> None:
    rows = [
        _row(
            f"term_{i}_name",
            aliases=[f"alias {i} one", f"alias {i} two"],
            description=f"what term {i} means in this team's code, written by an admin",
            usage_notes=f"term {i} excludes test rows; filter on is_test = 0 when counting",
            code_refs=[f"{REPO}:models/term_{i}.py#Term{i}", f"{REPO}:docs/term_{i}.md"],
        )
        for i in range(n)
    ]
    v = compile_vocabulary(rows, (), repo_names=NAMES, entries_max=20_000)
    assert v is not None
    measured = _graph_size(v)
    assert measured / 2 <= v.weight <= measured * 2, (v.weight, measured)


def test_fold_tokens_of_a_key_are_the_names_fold() -> None:
    v = compile_vocabulary([_row("HTTPRoute")], (), repo_names=NAMES, entries_max=100)
    assert v is not None and v.keys[0].tokens == fold_tokens("HTTPRoute") == ("http", "route")
