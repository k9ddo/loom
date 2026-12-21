"""Which vocabulary terms a text names (`vocabulary_match`): the fixture the coding-agent
plugins also read, with the first-token index the manifest ships built by the server's
compile, and the cut a long text gets.

The fixture's cases are written by hand; only each vocabulary's `first` index is derived.
Regenerate it after a change to the fold, the common words or the compile:
``LOOM_UPDATE_VOCABULARY_FIXTURE=1 python -m pytest tests/unit/test_vocabulary_match.py``,
then format the file (`make format`)."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest

from server.identity.domain import vocabulary_fold as fold
from server.identity.domain.vocabulary_compile import CompiledVocabulary, compile_vocabulary
from server.identity.domain.vocabulary_match import (
    MATCH_TEXT_CHARS,
    Matcher,
    MatchKey,
    match_text,
    words,
)

FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "integrations/claude-code-plugin/tests/fixtures/vocabulary-match.json"
)
DOC = json.loads(FIXTURE.read_text(encoding="utf-8"))


def _compiled(name: str) -> CompiledVocabulary:
    rows = [
        {
            "kind": e["id"].partition("/")[0],
            "name": e["id"].partition("/")[2],
            "aliases": e["aliases"],
            "status": "accepted",
            "usage_notes": "n",
            "code_refs": [],
        }
        for e in DOC["vocabularies"][name]["entries"]
    ]
    v = compile_vocabulary(rows, (), repo_names={}, entries_max=20_000)
    assert v is not None
    return v


VOCABULARIES = {name: _compiled(name) for name in DOC["vocabularies"]}


def _first(v: CompiledVocabulary) -> dict[str, list[dict[str, Any]]]:
    """`Matcher.by_first` as the manifest ships it (`VocabularyKey`)."""
    return {
        token: [
            {
                "rest": list(k.tokens[1:]),
                "code_only": k.code_only,
                "entry": k.entry,
                "alias": k.alias,
            }
            for k in keys
        ]
        for token, keys in v.matcher.by_first.items()
    }


def test_the_fixture_is_this_fold_and_common_word_list() -> None:
    assert DOC["fold_version"] == fold.FOLD_VERSION
    assert DOC["common_words_version"] == fold.COMMON_WORDS_VERSION
    assert len(DOC["cases"]) >= 100


@pytest.mark.parametrize("name", sorted(DOC["vocabularies"]))
def test_each_vocabulary_ships_the_first_token_index_the_compile_builds(name: str) -> None:
    v = VOCABULARIES[name]
    written = DOC["vocabularies"][name]
    # the entries in compile order, which the index's `entry` numbers count
    assert [e.id for e in v.entries] == [e["id"] for e in written["entries"]]
    if os.environ.get("LOOM_UPDATE_VOCABULARY_FIXTURE") == "1":
        written["first"] = _first(v)
        FIXTURE.write_text(json.dumps(DOC, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    assert written["first"] == _first(v), (
        "the fixture's first-token index differs from the compile; regenerate it with "
        "LOOM_UPDATE_VOCABULARY_FIXTURE=1"
    )


@pytest.mark.parametrize("case", DOC["cases"], ids=lambda c: c["name"])
def test_each_fixture_text_names_its_terms(case: dict[str, Any]) -> None:
    v = VOCABULARIES[case["vocabulary"]]
    scan = v.matcher.scan(case["text"], limit=case["limit"])
    found = [{"id": v.entries[m.entry].id, "alias": m.alias} for m in scan.found]
    held = [{"id": v.entries[m.entry].id, "alias": m.alias} for m in scan.held]
    assert (found, held) == (case["found"], case["held"])
    assert [m.entry for m in v.matcher.match(case["text"], limit=case["limit"])] == [
        m.entry for m in scan.found
    ]


def test_the_prd_example_and_the_guard_cases_are_in_the_fixture() -> None:
    texts = {c["text"]: c for c in DOC["cases"]}
    customer = texts["why is the customer count off?"]
    assert customer["found"] == [{"id": "entity_type/customer", "alias": ""}]
    order = {"id": "entity_type/order", "alias": ""}
    assert texts["the order is late"]["held"] == [order]
    for code_form in ("why is `order` null", "the Order model", "read order.id first"):
        assert texts[code_form]["found"] == [order]
    assert texts["the order_id column"]["found"] == texts["the order_id column"]["held"] == []
    assert texts["the user signed in"]["held"] == [{"id": "entity_type/user", "alias": ""}]
    assert texts["the purchase order total"]["found"] == [
        {"id": "entity_type/order", "alias": "purchase order"}
    ]


def test_a_match_starts_where_its_word_starts() -> None:
    v = VOCABULARIES["billing"]
    text = "why do the sales orders of a customer"
    starts = {v.entries[m.entry].id: m.start for m in v.matcher.scan(text).found}
    assert starts == {
        "entity_type/sales_order": text.index("sales"),
        "entity_type/customer": text.index("customer"),
    }


def test_a_word_is_code_by_its_form_and_capital_away_from_a_sentence_start() -> None:
    ws = words("Order and `order_id`, then x.order(), the Order")
    assert [(w.tokens, w.code, w.capital) for w in ws] == [
        (("order",), False, False),
        (("and",), False, False),
        (("order", "id"), True, False),
        (("then",), False, False),
        (("x",), True, False),
        (("order",), True, False),
        (("the",), False, False),
        (("order",), False, True),
    ]


def test_keys_of_one_first_token_are_tried_longest_first() -> None:
    keys = [
        MatchKey(("order",), True, 0, ""),
        MatchKey(("order", "line", "item"), False, 2, ""),
        MatchKey(("order", "line"), False, 1, ""),
    ]
    assert [k.entry for k in Matcher(keys).by_first["order"]] == [2, 1, 0]


def test_match_text_reads_the_first_characters_and_drops_a_word_the_cut_splits() -> None:
    assert match_text("short text") == "short text"
    exact = "a" * MATCH_TEXT_CHARS
    assert match_text(exact) == exact
    # the cut falls inside `customer`: the word goes, so it cannot match a shorter key
    text = "x " * ((MATCH_TEXT_CHARS - 4) // 2) + "customer and more"
    cut = match_text(text)
    assert len(cut) <= MATCH_TEXT_CHARS
    assert cut.endswith("x ") and "cust" not in cut
    # a cut that falls between words keeps every word before it
    spaced = "y" * (MATCH_TEXT_CHARS - 1) + " customer"
    assert match_text(spaced) == "y" * (MATCH_TEXT_CHARS - 1) + " "
