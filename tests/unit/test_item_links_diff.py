"""`server.knowledge.domain.item_links`' write-side values: the diff that replaces an
owner's live links of one asserter class, its alias form, the per-item cap, and the
address a link end or an alias stores."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

import pytest

from server.knowledge.domain.addresses import key
from server.knowledge.domain.item_links import (
    DERIVE_ALIAS_REASONS,
    AliasAssertion,
    AliasReason,
    Authority,
    Basis,
    ItemRef,
    LinkAssertion,
    LiveAlias,
    LiveRow,
    OwnedKey,
    Writer,
    alias_diff,
    cap,
    diff,
    owned_key,
    stored_address,
)

ORG = "acme"
NOW = datetime(2026, 12, 1, 12, 0)
EARLIER = datetime(2026, 11, 1, 9, 30)
NOW_NS = 1_800_000_000_000_000_000
WRITER = Writer(actor="worker:sync", source_class="derived", agent="sync", user_id="ada")
ITEM = ItemRef(ORG, "pub", "kb://docs/a.md", revision=7, source_name="docs")
EPOCH = datetime(1970, 1, 1)


def link(
    to: str, *, relation: str = "references", asserter: str = "field:refs", **kw: object
) -> LinkAssertion:
    fields: dict[str, object] = {
        "relation": relation,
        "from_address": "kb://docs/a.md",
        "to_address": to,
        "basis": Basis.DECLARED,
        "authority": Authority.LEAD,
        "asserter": asserter,
    } | kw
    return LinkAssertion(**fields)  # type: ignore[arg-type]


def live(a: LinkAssertion, *, version: int = 100, removed: int = 0, revision: int = 3) -> LiveRow:
    """The row a write of `a` by WRITER stored at `version`."""
    return LiveRow(
        asserter=a.asserter,
        relation=a.relation,
        from_address=a.from_address,
        to_address=a.to_address,
        from_key=key(ORG, a.from_address),
        to_key=key(ORG, a.to_address),
        basis=str(a.basis),
        authority=str(a.authority),
        authority_rule=a.authority_rule,
        attributes=dict(a.attributes),
        valid_from=EPOCH,
        valid_to=EPOCH,
        asserted_revision=revision,
        asserted_at=EARLIER,
        removed=removed,
        removed_at=NOW if removed else EPOCH,
        agent=WRITER.agent,
        user_id=WRITER.user_id,
        session_id=WRITER.session_id,
        actor=WRITER.actor,
        source_class=WRITER.source_class,
        version=version,
    )


def table(*rows: LiveRow) -> dict[OwnedKey, LiveRow]:
    return {r.key: r for r in rows}


def keyed(wanted: Sequence[LinkAssertion]) -> dict[OwnedKey, LinkAssertion]:
    """`wanted` by owned key, as the write path checks it."""
    return {owned_key(a, ORG): a for a in wanted}


def run(
    rows: dict[OwnedKey, LiveRow],
    wanted: Sequence[LinkAssertion],
    *,
    asserters: str | tuple[str, ...] = "field:",
    retired: frozenset[str] = frozenset(),
    rewrite: bool = False,
):
    return diff(
        rows,
        keyed(wanted),
        writer=WRITER,
        asserters=asserters,
        retired=retired,
        rewrite=rewrite,
        now=NOW,
        now_ns=NOW_NS,
    )


A, B, C, D = (link(f"kb://docs/{n}.md") for n in "bcde")


def test_one_removed_upstream_leaves_two_live() -> None:
    d = run(table(live(A), live(B), live(C)), [A, B])
    assert d.inserts == ()
    assert [(t.to_address, t.removed, t.removed_at, t.version) for t in d.tombstones] == [
        (C.to_address, 1, NOW, NOW_NS)
    ]
    # the tombstone keeps both ends, so the view removes both end rows
    gone = d.tombstones[0]
    assert (gone.from_key, gone.to_key) == (key(ORG, C.from_address), key(ORG, C.to_address))


def test_unchanged_set_writes_nothing_at_any_revision() -> None:
    d = run(table(live(A, revision=3), live(B, revision=3), live(C, revision=3)), [A, B, C])
    assert (d.inserts, d.tombstones) == ((), ())


def test_changed_attribute_rewrites_and_keeps_asserted_at() -> None:
    changed = link(A.to_address, attributes={"state": "open"})
    d = run(table(live(A), live(B)), [changed, B])
    [w] = d.inserts
    assert (w.assertion, w.asserted_at, w.version) == (changed, EARLIER, NOW_NS)
    assert (w.key, w.ends) == (live(A).key, (live(A).from_key, live(A).to_key))
    assert d.tombstones == ()


def test_a_new_writer_identity_rewrites_the_row() -> None:
    d = diff(
        table(live(A)),
        keyed([A]),
        writer=Writer(actor="person:bo", source_class="user"),
        asserters="field:",
        retired=frozenset(),
        rewrite=False,
        now=NOW,
        now_ns=NOW_NS,
    )
    assert [w.assertion for w in d.inserts] == [A]


def test_other_asserter_classes_are_untouched() -> None:
    alice = link("kb://docs/x.md", asserter="person:alice")
    d = run(table(live(A), live(alice)), [A])
    assert (d.inserts, d.tombstones) == ((), ())


def test_retired_relation_row_is_kept() -> None:
    fixes = link("kb://docs/bug.md", relation="fixes")
    d = run(table(live(A), live(fixes)), [A], retired=frozenset({"fixes"}))
    assert d.tombstones == ()


def test_tombstone_version_passes_a_future_live_version() -> None:
    d = run(table(live(A, version=NOW_NS + 50)), [])
    assert [t.version for t in d.tombstones] == [NOW_NS + 51]


def test_reinsert_passes_a_future_tombstone() -> None:
    d = run(table(live(A, version=NOW_NS + 1, removed=1)), [A])
    [w] = d.inserts
    assert (w.version, w.asserted_at) == (NOW_NS + 2, NOW)


def test_pending_record_rewrites_equal_rows() -> None:
    rows = table(*(live(a, version=NOW_NS + 5) for a in (A, B, C)))
    assert run(rows, [A, B, C]).inserts == ()
    d = run(rows, [A, B, C], rewrite=True)
    assert [(w.assertion, w.version, w.asserted_at) for w in d.inserts] == [
        (a, NOW_NS + 6, EARLIER) for a in (A, B, C)
    ]


def test_pending_record_resends_owned_tombstones() -> None:
    rows = table(live(A), live(D, version=NOW_NS + 9, removed=1))
    assert run(rows, [A]).tombstones == ()
    [again] = run(rows, [A], rewrite=True).tombstones
    assert (again.removed, again.version) == (1, NOW_NS + 10)
    assert (again.from_address, again.to_address) == (D.from_address, D.to_address)


def test_cap_keeps_strong_first_then_rule_order() -> None:
    wanted = [
        link(f"kb://docs/{n}.md", authority=Authority.STRONG if n % 7 == 0 else Authority.LEAD)
        for n in range(2_100)
    ]
    strong = [a for a in wanted if a.authority == Authority.STRONG]
    capped_keys, capped = cap(keyed(wanted), 2_000)
    kept = list(capped_keys.values())
    assert (len(kept), capped) == (2_000, 100)
    assert all(k == owned_key(a, ORG) for k, a in capped_keys.items())
    assert kept[: len(strong)] == strong
    assert (
        kept[len(strong) :]
        == [a for a in wanted if a.authority == Authority.LEAD][: 2_000 - len(strong)]
    )
    assert cap(keyed(wanted), 0) == ({}, 2_100)


def alias(address: str, reason: AliasReason, *, version: int = 100, removed: int = 0) -> LiveAlias:
    return LiveAlias(
        alias_key=key(ORG, address),
        canonical_address=ITEM.owner_uri,
        alias_address=address,
        reason=str(reason),
        source_name=ITEM.source_name,
        asserted_revision=3,
        asserted_at=EARLIER,
        removed=removed,
        removed_at=EPOCH,
        agent=WRITER.agent,
        user_id=WRITER.user_id,
        session_id=WRITER.session_id,
        actor=WRITER.actor,
        source_class=WRITER.source_class,
        version=version,
    )


def run_aliases(rows: Sequence[LiveAlias], wanted: Sequence[AliasAssertion], **kw: object):
    return alias_diff(
        {r.key: r for r in rows},
        wanted,
        org=ORG,
        item=ITEM,
        writer=WRITER,
        reasons=DERIVE_ALIAS_REASONS,
        rewrite=bool(kw.get("rewrite", False)),
        now=NOW,
        now_ns=NOW_NS,
    )


LOOKUP = AliasAssertion(ITEM.owner_uri, ITEM.owner_uri, AliasReason.LOOKUP_FORM)


def test_alias_diff_owns_only_its_reasons() -> None:
    moved = alias("kb://old/a.md", AliasReason.MOVED)
    external = alias("ext:42", AliasReason.EXTERNAL_KEY)
    d = run_aliases([moved, external, alias(ITEM.owner_uri, AliasReason.LOOKUP_FORM)], [LOOKUP])
    assert d.inserts == ()
    assert [(t.alias_address, t.removed) for t in d.tombstones] == [("ext:42", 1)]


def test_alias_diff_writes_a_lookup_alias_once() -> None:
    [w] = run_aliases([], [LOOKUP]).inserts
    assert (w.assertion, w.version, w.asserted_at) == (LOOKUP, NOW_NS, NOW)
    assert run_aliases([alias(ITEM.owner_uri, AliasReason.LOOKUP_FORM)], [LOOKUP]).inserts == ()


def test_alias_reinsert_passes_a_future_tombstone() -> None:
    gone = alias(ITEM.owner_uri, AliasReason.LOOKUP_FORM, version=NOW_NS + 1, removed=1)
    [w] = run_aliases([gone], [LOOKUP]).inserts
    assert w.version == NOW_NS + 2


def test_a_pending_record_rewrites_equal_aliases() -> None:
    [w] = run_aliases(
        [alias(ITEM.owner_uri, AliasReason.LOOKUP_FORM)], [LOOKUP], rewrite=True
    ).inserts
    assert (w.version, w.asserted_at) == (NOW_NS, EARLIER)


@pytest.mark.parametrize(
    ("raw", "stored", "stripped"),
    [
        (
            "https://files.example/a/report.pdf?v=2&X-Store-Signature=abc&X-Store-Credential=k1&token=t9",
            "https://files.example/a/report.pdf?v=2",
            True,
        ),
        ("HTTPS://Files.Example/a?v=2#top", "https://files.example/a?v=2", False),
        ("notes/what?.md", "notes/what?.md", False),
        ("entity:error_code/62", "entity:error_code/62", False),
    ],
)
def test_stored_address_strips_signature_parameters_of_web_addresses_only(
    raw: str, stored: str, stripped: bool
) -> None:
    assert stored_address(raw) == (stored, stripped)


def test_signed_and_unsigned_forms_key_one_link() -> None:
    signed, _ = stored_address("https://files.example/a.pdf?sig=abc")
    plain, _ = stored_address("https://files.example/a.pdf")
    assert owned_key(link(signed), ORG) == owned_key(link(plain), ORG)


def test_an_address_that_is_no_address_is_refused() -> None:
    with pytest.raises(ValueError, match="address_invalid"):
        stored_address("   ")
