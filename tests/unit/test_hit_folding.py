"""The copies among a search's hits: the rules that fold them, the copy kept and where it
is served, the link form they compare, and one hit per document."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from server.knowledge.domain.hit_folding import (
    Document,
    FoldItem,
    Group,
    canonical_link,
    collapse_per_document,
    fold,
)

OLD = datetime(2026, 1, 1, tzinfo=UTC)
NEW = datetime(2026, 6, 1, tzinfo=UTC)


def _item(
    position: int,
    uri: str,
    *,
    chunk: int = 0,
    digest: str | None = None,
    link: str = "",
    replaced_by: Document | None = None,
    authority: int = 0,
    fresh_at: datetime | None = None,
    namespace: str = "team",
) -> FoldItem:
    return FoldItem(
        position=position,
        document=(namespace, uri),
        chunk=chunk,
        digest=digest if digest is not None else f"text-{position}",
        link=link,
        replaced_by=replaced_by,
        authority=authority,
        fresh_at=fresh_at,
    )


def test_hits_with_one_text_fold_into_the_first() -> None:
    # Fails when an equal text at two addresses is served twice, or a third copy forms
    # its own group.
    groups = fold(
        [
            _item(0, "a", digest="same"),
            _item(1, "b"),
            _item(2, "c", digest="same"),
            _item(3, "d", digest="same", namespace="other"),
        ]
    )
    assert groups == [Group(keeper=0, at=0, others=((2, "same_text"), (3, "same_text")))]


def test_one_link_at_one_chunk_of_two_documents_folds() -> None:
    link = "https://wiki.example.com/page"
    groups = fold([_item(0, "a", link=link), _item(1, "b", link=link)])
    assert groups == [Group(keeper=0, at=0, others=((1, "same_link"),))]


@pytest.mark.parametrize(
    "items",
    [
        # Two chunks of one page at its source are two passages.
        [
            _item(0, "a", link="https://x.example.com/p"),
            _item(1, "b", chunk=1, link="https://x.example.com/p"),
        ],
        # One chunk of one document twice, such as two of its versions, shares the link:
        # the rule joins two documents only.
        [
            _item(0, "a", link="https://x.example.com/p"),
            _item(1, "a", link="https://x.example.com/p"),
        ],
        # No link equals no other.
        [_item(0, "a"), _item(1, "b")],
        # Nor does no text: a chunk with none is no copy of another.
        [_item(0, "a", digest=""), _item(1, "b", digest="")],
    ],
    ids=["another-chunk", "one-document", "no-link", "no-text"],
)
def test_hits_that_are_no_copies_stay(items: list[FoldItem]) -> None:
    # Fails when a link alone folds distinct passages, or an empty link or text matches
    # another.
    assert fold(items) == []


def test_a_replaced_document_joins_its_replacement_which_is_kept() -> None:
    # Fails when the outdated copy is served ahead of the document that replaces it, or
    # the replacement is served below the old copy's place.
    groups = fold(
        [
            _item(0, "old", replaced_by=("team", "new"), authority=3, fresh_at=NEW),
            _item(1, "other"),
            _item(2, "new"),
        ]
    )
    assert groups == [Group(keeper=2, at=0, others=((0, "replaced"),))]


def test_a_copy_of_the_replaced_passage_is_replaced_too() -> None:
    # Fails when a copy of the outdated text at another address, of a higher grade or
    # fresher, is kept over the document that replaces it, or is named as anything but
    # outdated.
    groups = fold(
        [
            _item(0, "old", digest="x", replaced_by=("team", "new")),
            _item(1, "mirror", digest="x", authority=3, fresh_at=NEW),
            _item(2, "new"),
        ]
    )
    assert groups == [Group(keeper=2, at=0, others=((0, "replaced"), (1, "replaced")))]


def test_a_copy_of_the_replacement_is_kept_by_its_grade() -> None:
    # The replacement's own copies compete as copies do, by grade; the old one is out.
    groups = fold(
        [
            _item(0, "old", replaced_by=("team", "new")),
            _item(1, "new", digest="y"),
            _item(2, "mirror", digest="y", authority=3),
        ]
    )
    assert groups == [Group(keeper=2, at=0, others=((0, "replaced"), (1, "same_text")))]


def test_a_replacement_with_the_old_text_is_kept_over_it() -> None:
    groups = fold(
        [
            _item(0, "old", digest="x", replaced_by=("team", "new"), authority=3),
            _item(1, "new", digest="x"),
        ]
    )
    assert groups == [Group(keeper=1, at=0, others=((0, "same_text"),))]


def test_a_passage_joins_one_replacer() -> None:
    # Two copies of one text, each replaced by its own document: the passage folds into
    # the first copy's replacer, and the other replacer, no copy of it, stays its own hit.
    groups = fold(
        [
            _item(0, "old-a", digest="x", replaced_by=("team", "new-a")),
            _item(1, "old-b", digest="x", replaced_by=("team", "new-b")),
            _item(2, "new-b"),
            _item(3, "new-a"),
        ]
    )
    assert groups == [Group(keeper=3, at=0, others=((0, "replaced"), (1, "replaced")))]


def test_a_chain_of_replacements_keeps_its_last() -> None:
    groups = fold(
        [
            _item(0, "v1", replaced_by=("team", "v2")),
            _item(1, "v2", replaced_by=("team", "v3")),
            _item(2, "v3"),
        ]
    )
    assert groups == [Group(keeper=2, at=0, others=((0, "replaced"), (1, "replaced")))]


def test_a_replacer_outside_the_hits_folds_nothing() -> None:
    assert fold([_item(0, "old", replaced_by=("team", "gone")), _item(1, "b")]) == []


def test_the_replaced_item_joins_the_first_chunk_of_its_replacement() -> None:
    # The replacing document's later chunk stays its own hit.
    groups = fold(
        [_item(0, "new"), _item(1, "new", chunk=1), _item(2, "old", replaced_by=("team", "new"))]
    )
    assert groups == [Group(keeper=0, at=0, others=((2, "replaced"),))]


@pytest.mark.parametrize(
    ("first", "second", "keeper"),
    [
        ({"authority": 1}, {"authority": 3}, 1),
        ({"authority": 3}, {"authority": 1}, 0),
        ({"fresh_at": OLD}, {"fresh_at": NEW}, 1),
        ({"fresh_at": None}, {"fresh_at": OLD}, 1),
        ({"authority": 2, "fresh_at": OLD}, {"authority": 1, "fresh_at": NEW}, 0),
        ({}, {}, 0),
    ],
    ids=["higher-authority", "first-is-higher", "fresher", "dated", "authority-first", "earlier"],
)
def test_the_kept_copy_is_the_more_authoritative_then_the_fresher_then_the_earlier(
    first: dict[str, Any], second: dict[str, Any], keeper: int
) -> None:
    # Fails when the order of the tie-breaks changes, or an undated copy beats a dated one.
    groups = fold([_item(0, "a", digest="x", **first), _item(1, "b", digest="x", **second)])
    assert [(g.keeper, g.at) for g in groups] == [(keeper, 0)]
    assert groups[0].others == ((1 - keeper, "same_text"),)


def test_each_copy_is_named_with_the_first_rule_that_joined_it() -> None:
    link = "https://wiki.example.com/page"
    groups = fold(
        [
            _item(0, "a", digest="x", link=link),
            _item(1, "b", digest="x", link=link),
            _item(2, "c", link=link),
        ]
    )
    assert groups == [Group(keeper=0, at=0, others=((1, "same_text"), (2, "same_link")))]


def test_groups_are_given_by_their_best_position() -> None:
    groups = fold(
        [
            _item(0, "a", digest="y"),
            _item(1, "b", digest="x"),
            _item(2, "c", digest="x", authority=3),
            _item(3, "d", digest="y"),
        ]
    )
    assert [(g.keeper, g.at) for g in groups] == [(0, 0), (2, 1)]


def test_positions_are_the_items_own() -> None:
    # The renderer leaves some hits out of the fold: positions are the hits', not the
    # items' indexes.
    groups = fold([_item(3, "a", digest="x"), _item(7, "b", digest="x")])
    assert groups == [Group(keeper=3, at=3, others=((7, "same_text"),))]


ISSUE = "https://tracker.example.com/acme/app/issues/7"


@pytest.mark.parametrize(
    ("link", "canonical"),
    [
        (ISSUE, ISSUE),
        (ISSUE + "/", ISSUE),
        (ISSUE + "#issuecomment-1", ISSUE),
        (ISSUE + "/#top", ISSUE),
        (ISSUE + "/?tab=timeline", ISSUE + "?tab=timeline"),
        ("HTTPS://Wiki.Example.COM/Page/", "https://wiki.example.com/Page"),
        ("https://User@Wiki.Example.COM/a", "https://User@wiki.example.com/a"),
        ("https://[not-a-host/issues/7", ""),
        ("", ""),
        (None, ""),
        (7, ""),
    ],
)
def test_a_link_compares_without_case_in_its_host_a_fragment_or_a_trailing_slash(
    link: object, canonical: str
) -> None:
    # Fails when a comment anchor, a trailing slash or a host's case hides the same page,
    # when the path or the user loses its case, or when a link that does not parse raises.
    assert canonical_link(link) == canonical


def test_one_hit_per_document_keeps_the_first_and_counts_the_rest() -> None:
    documents = [("team", "a"), ("team", "b"), ("team", "a"), ("other", "a"), ("team", "a")]
    assert collapse_per_document(documents) == [(0, 2), (1, 0), (3, 0)]


def test_no_documents_keep_nothing() -> None:
    assert collapse_per_document([]) == []
