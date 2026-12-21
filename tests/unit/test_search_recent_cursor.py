"""The cursor of a `knowledge.search` ordered by date, without a ClickHouse server: the
pages cover the result once, what a cursor holds, what is refused, the line the order
statement gains, and where a page ends after the head check, a second live version, a
write between two pages and a pass over mirrored copies. The statements run on
clickhouse-local against the real `loom.chunks` where the binary is installed.
"""

from __future__ import annotations

import asyncio
import base64
import json
import re
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import errors
from server.core.cursor_envelope import filters_digest
from server.core.datetimes import parse_iso_dt
from server.knowledge.api.models_knowledge import KnowledgeSearchOutput
from server.knowledge.app import knowledge_search as ks
from server.knowledge.app import pg_serving, source_access, source_search, source_search_passes
from server.knowledge.app import search as search_app
from server.knowledge.app.search import answered_before, recent_page
from server.knowledge.app.source_access import Admitted
from server.knowledge.domain import search_cursor
from server.knowledge.domain.search_cursor import PageEdge, cut_page
from server.knowledge.domain.serving import Serving
from server.knowledge.store import pg_documents
from server.settings import settings
from tests.unit.ch_fake import RecordingCH
from tests.unit.clickhouse_local import LocalCH, ddl
from tests.unit.test_search_order_recent import (
    CUT,
    MIRROR,
    MODEL,
    SID,
    _chunk,
    _Embedder,
    _input,
    _keyed,
    _page_row,
    _q,
    needs_clickhouse,
)

_BOUND = "({c_at:DateTime}, {c_ns:String}, {c_uri:String}, {c_version:UInt64})"
KEYSET = f"(dated_at, namespace, source_uri, doc_version) < {_BOUND}"
ANSWERED = f"(dated_at, namespace, source_uri, doc_version) >= {_BOUND}"
# The read of answered documents, by the line that bounds it to the page's addresses.
ADDRESSES = "(namespace, source_uri) IN {addresses:Array(Tuple(String, String))}"
DIGEST = "f" * 64
_BOUND_OF = {
    "dated_at": "c_at",
    "namespace": "c_ns",
    "source_uri": "c_uri",
    "doc_version": "c_version",
}


def _place(row: dict[str, Any]) -> tuple[datetime, str, str, int]:
    at = parse_iso_dt(row["dated_at"])
    assert at is not None
    return (at, row["namespace"], row["source_uri"], row["doc_version"])


def _compared(sql: str, params: dict[str, Any], sign: str) -> Any:
    """Whether the statement keeps a row, as a function of the row: the columns it
    compares and the position it binds are read from its own text, so the corpus keeps
    what ClickHouse would. None when the statement holds no such comparison."""
    found = re.search(r"\(([a-z_, ]+)\) " + re.escape(sign) + r" \(\{c_at:DateTime\}", sql)
    if found is None:
        return None
    columns = found.group(1).split(", ")
    bound = tuple(params[_BOUND_OF[column]] for column in columns)

    def keeps(row: dict[str, Any]) -> bool:
        place = dict(zip(_BOUND_OF, _place(row), strict=True))
        key = tuple(place[column] for column in columns)
        return key < bound if sign == "<" else key >= bound

    return keeps


class _Corpus:
    """Chunk rows that answer the order statement and the read of answered documents as
    ClickHouse does: under the request's namespaces, after or before the bound
    position, in the statement's order and cut at its limit. `rows` may change between
    two pages."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def order(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        rows = [r for r in self.rows if r["namespace"] in params["nss"]]
        if (after := _compared(sql, params, "<")) is not None:
            rows = [r for r in rows if after(r)]
        rows.sort(key=lambda r: (_place(r), -r["chunk_idx"]), reverse=True)
        return rows[: params["page_k"]]

    def answered(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        at_or_before = _compared(sql, params, ">=")
        assert at_or_before is not None
        wanted = {tuple(address) for address in params["addresses"]}
        cut = re.search(r"LIMIT 1 BY ([a-z_, ]+)\n", sql)
        assert cut is not None
        columns = cut.group(1).split(", ")  # the statement's own one-row-per cut
        first: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in self.rows:
            address = (row["namespace"], row["source_uri"])
            if address in wanted and at_or_before(row):
                first.setdefault(tuple(row[column] for column in columns), row)
        return list(first.values())[: params["limit"]]


def _paged(monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, Any]]) -> tuple[RecordingCH, Any]:
    """The handler over `rows` (`_Corpus`), reading the namespaces `n` and `m`."""

    async def fan_out(*_a: Any, **_k: Any) -> tuple[list[str], list[str]]:
        return ["n", "m"], []

    async def named(org: str, namespace: str, names: list[str]) -> list[str]:
        return list(dict.fromkeys([namespace, *names]))

    corpus = _Corpus(rows)
    ch = RecordingCH(strict=False)
    ch.on(CUT, corpus.order)
    ch.on(ADDRESSES, corpus.answered)
    ch.on("IN {keys:Array(Tuple(String, String, UInt32, UInt64, UInt64))}", _keyed)
    ch.install(monkeypatch)
    monkeypatch.setattr(search_app, "_default_client", lambda: ch)
    monkeypatch.setattr(ks, "get_embedder", _Embedder)
    monkeypatch.setattr(ks, "readable_namespaces", named)
    monkeypatch.setattr(ks, "namespaces_to_search", fan_out)
    monkeypatch.setattr(ks.gaps_app, "record_miss", lambda **_k: None)
    return ch, corpus


async def _pages(top_k: int, **fields: Any) -> list[list[tuple[str, str]]]:
    """Every page of the search, read by following `next_cursor` to its end."""
    pages: list[list[tuple[str, str]]] = []
    cursor = None
    for _ in range(200):
        out = await ks.handle_knowledge_search(
            _input(namespaces=[], top_k=top_k, cursor=cursor, **fields)
        )
        pages.append([(h.namespace, h.source_uri) for h in out.results])
        cursor = out.next_cursor
        if cursor is None:
            return pages
    raise AssertionError("the search never answered a null next_cursor")


def _fields(cursor: str) -> dict[str, Any]:
    return dict(json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))))


def _cursor(**fields: Any) -> str:
    raw = json.dumps(fields, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


async def test_pages_cover_the_result_once_with_equal_dates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Forty documents share one date across two namespaces and are read in pages of
    seven: fails on a document served twice, on one never served, on a page out of the
    statement's order, or when a later page reads a row at or before its position."""
    rows = [_page_row(f"doc-{n:02d}", 9, ns="nm"[n % 2]) for n in range(40)]
    ch, _corpus = _paged(monkeypatch, rows)
    pages = await _pages(7)
    served = [address for page in pages for address in page]
    assert len(served) == len(set(served)) == 40
    assert served == sorted(served, reverse=True)  # one date: namespace, then address
    assert [len(page) for page in pages] == [7, 7, 7, 7, 7, 5]
    # Each later page's statement starts after the hit that ended the page before.
    later = ch.statements(CUT)[1:]
    assert [(s.params["c_ns"], s.params["c_uri"]) for s in later] == [p[-1] for p in pages[:-1]]
    assert {s.params["c_version"] for s in later} == {1}
    assert all(KEYSET in s.sql for s in later) and KEYSET not in ch.statements(CUT)[0].sql


async def test_a_cursor_from_other_filters_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """A cursor made for one query and one set of filters is refused beside any other,
    before a read, and served beside the same ones in another order and with another
    page size: fails when a changed filter continues from a position in another
    result, or an unchanged request is refused."""
    ch, _corpus = _paged(monkeypatch, [_page_row(f"doc-{n}", 9 - n) for n in range(6)])
    made_with = {"tags": ["a", "b"], "since_seconds": 600, "uri_prefix": ["doc"]}
    first = await ks.handle_knowledge_search(_input(namespaces=[], top_k=1, **made_with))
    assert first.next_cursor
    ch.calls.clear()
    changed: list[dict[str, Any]] = [
        {"query": "lighthouse keeper"},
        {"tags": ["a"]},
        {"tags_every": True},
        {"exclude_tags": ["c"]},
        {"since_seconds": 601},
        {"since": "2024-03-01T00:00:00+00:00"},
        {"until": "2024-03-30T00:00:00+00:00"},
        {"uri_prefix": ["other"]},
        {"source_classes": ["asserted"]},
        {"session_ids": ["s"]},
        {"formats": ["markdown"]},
        {"block_types": ["paragraph"]},
        {"namespaces": ["m"]},
        {"namespace_scope": "this"},
        {"namespace": "m"},
    ]
    for change in changed:
        request = {"namespaces": [], "top_k": 1, **made_with, **change}
        with pytest.raises(errors.CursorFiltersChangedError) as refused:
            await ks.handle_knowledge_search(_input(cursor=first.next_cursor, **request))
        assert refused.value.code == "CURSOR_FILTERS_CHANGED" and refused.value.status_code == 422
        assert refused.value.message.startswith("Send the filters the cursor was made with")
    assert ch.calls == []
    same = {"tags": ["b", "a", "a"], "since_seconds": 600, "uri_prefix": ["doc"]}
    out = await ks.handle_knowledge_search(
        _input(namespaces=[], top_k=3, query="Pilot  HARBOUR", cursor=first.next_cursor, **same)
    )
    assert [h.source_uri for h in out.results] == ["doc-1", "doc-2", "doc-3"]


async def test_a_cursor_without_recent_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a cursor beside relevance order is ignored and a ranked first page is
    served as the continuation, or when relevance order answers a `next_cursor`."""
    ch, _corpus = _paged(monkeypatch, [_page_row("a", 9), _page_row("b", 8)])
    first = await ks.handle_knowledge_search(_input(namespaces=[], top_k=1))
    ch.calls.clear()
    for fields in ({"order": "relevance"}, {"order": "relevance", "search_mode": "hybrid"}):
        with pytest.raises(errors.CursorNeedsOrderRecentError) as refused:
            await ks.handle_knowledge_search(_input(cursor=first.next_cursor, **fields))
        assert refused.value.code == "CURSOR_NEEDS_ORDER_RECENT"
        assert refused.value.status_code == 422
        assert refused.value.message.startswith('Set order to "recent" to page a search.')
    assert ch.calls == []
    assert ks._page(_input(order="relevance", top_k=1), [object(), object()], PageEdge())[1] is None  # type: ignore[list-item]


async def test_an_undecodable_cursor_is_refused_not_served_as_a_first_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Text that is no cursor, a cursor with a field missing, added or of another type,
    one whose document version is absent, negative, not a whole number or past what the
    column holds, an empty one and one past the size bound are each refused with
    CURSOR_INVALID, and a cursor of another version with CURSOR_VERSION_UNKNOWN, before
    any read: fails when one is answered with the first page, or when a position that
    names no row is read as the document's."""
    ch, _corpus = _paged(monkeypatch, [_page_row("a", 9)])
    good = {"v": 1, "at": 1710000000, "ns": "n", "uri": "a", "dv": 1, "f": DIGEST}
    invalid = [
        "",
        "not base64 !",
        base64.urlsafe_b64encode(b"\xff\xfe").decode(),
        _cursor(),
        base64.urlsafe_b64encode(b"[1]").decode(),
        _cursor(**{k: v for k, v in good.items() if k != "uri"}),
        _cursor(**{k: v for k, v in good.items() if k != "dv"}),
        _cursor(**{**good, "dv": -1}),
        _cursor(**{**good, "dv": 1.5}),
        _cursor(**{**good, "dv": "1"}),
        _cursor(**{**good, "dv": True}),
        _cursor(**{**good, "dv": None}),
        _cursor(**{**good, "dv": 2**64}),
        _cursor(**good, scope=["n", "m"]),
        _cursor(**{**good, "at": "2024-03-09"}),
        _cursor(**{**good, "at": True}),
        _cursor(**{**good, "at": -1}),
        _cursor(**{**good, "at": 2**32}),
        _cursor(**{**good, "ns": 7}),
        _cursor(**{**good, "f": None}),
        _cursor(**{**good, "v": "1"}),
        _cursor(**{**good, "uri": "u" * search_cursor.MAX_CURSOR_CHARS}),
    ]
    for cursor in invalid:
        with pytest.raises(errors.CursorInvalidError) as refused:
            await ks.handle_knowledge_search(_input(cursor=cursor))
        assert refused.value.code == "CURSOR_INVALID" and refused.value.status_code == 422
        assert refused.value.message.startswith("Start again without a cursor.")
    for version in (0, 2, 99):
        with pytest.raises(errors.CursorVersionUnknownError) as unknown:
            await ks.handle_knowledge_search(_input(cursor=_cursor(**{**good, "v": version})))
        assert unknown.value.code == "CURSOR_VERSION_UNKNOWN" and unknown.value.status_code == 422
        assert unknown.value.message.startswith("Start again without a cursor.")
    assert ch.calls == []
    # The size bound is checked before the text is decoded.
    with pytest.raises(errors.CursorInvalidError):
        search_cursor.decode("A" * (search_cursor.MAX_CURSOR_CHARS + 1), DIGEST)
    # The largest version the column holds is a position.
    last = (datetime(2024, 3, 9, 9), "n", "a", 2**64 - 1)
    assert search_cursor.decode(search_cursor.encode(last, DIGEST), DIGEST) == last


async def test_the_cursor_holds_no_namespace_list(monkeypatch: pytest.MonkeyPatch) -> None:
    """The cursor is a position and a digest. One that names a position in a namespace
    the request does not read is taken as a bound only: the statement still reads the
    token's namespaces and none of that namespace's rows. Fails when the cursor carries
    the namespaces it was issued for, or a position widens what a page reads."""
    rows = [
        _page_row("b", 9, ns="m"),
        _page_row("a", 8),
        _page_row("secret", 7, ns="other"),
        _page_row("c", 6),
    ]
    ch, _corpus = _paged(monkeypatch, rows)
    first = await ks.handle_knowledge_search(_input(namespaces=[], top_k=1))
    assert first.next_cursor is not None
    fields = _fields(first.next_cursor)
    assert set(fields) == {"v", "at", "ns", "uri", "dv", "f"}
    assert (fields["v"], fields["ns"], fields["uri"], fields["dv"]) == (1, "m", "b", 1)
    assert fields["at"] == int(datetime(2024, 3, 9, 9, tzinfo=UTC).timestamp())
    assert len(fields["f"]) == 64
    # A forged position inside a namespace the caller does not read.
    forged = _cursor(**{**fields, "ns": "other", "uri": "secret", "at": fields["at"] - 86400})
    ch.calls.clear()
    out = await ks.handle_knowledge_search(_input(namespaces=[], top_k=5, cursor=forged))
    [order] = ch.statements(CUT)
    assert order.params["nss"] == ["n", "m"]
    assert (order.params["c_ns"], order.params["c_uri"]) == ("other", "secret")
    assert [(h.namespace, h.source_uri) for h in out.results] == [("n", "a"), ("n", "c")]


async def test_a_short_page_has_no_next_cursor(monkeypatch: pytest.MonkeyPatch) -> None:
    """A page that holds the last document answers a null `next_cursor`, and a cursor
    past the last document answers an empty page and a null one, recorded as no missed
    search: fails when a client is sent on to an empty page it need not read, or told
    to stop while a document remains."""
    missed: list[Any] = []
    ch, _corpus = _paged(monkeypatch, [_page_row(f"doc-{n}", 9 - n) for n in range(3)])
    monkeypatch.setattr(settings, "knowledge_gaps_enabled", True)
    monkeypatch.setattr(ks.gaps_app, "record_miss", lambda **kw: missed.append(kw))
    whole = await ks.handle_knowledge_search(_input(namespaces=[], top_k=5))
    assert len(whole.results) == 3 and whole.next_cursor is None
    # The last page names the key with a null; an answer that is not paged has no key.
    assert whole.model_dump()["next_cursor"] is None
    ranked = KnowledgeSearchOutput(results=[], embedding_model=MODEL)
    assert "next_cursor" not in ranked.model_dump()
    assert "next_cursor" not in ranked.model_dump_json()
    exact = await ks.handle_knowledge_search(_input(namespaces=[], top_k=3))
    assert len(exact.results) == 3 and exact.next_cursor is None
    two = await ks.handle_knowledge_search(_input(namespaces=[], top_k=2))
    assert [h.source_uri for h in two.results] == ["doc-0", "doc-1"] and two.next_cursor
    last = await ks.handle_knowledge_search(_input(namespaces=[], top_k=2, cursor=two.next_cursor))
    assert [h.source_uri for h in last.results] == ["doc-2"] and last.next_cursor is None
    past = search_cursor.encode((datetime(2000, 1, 1), "", "", 0), _fields(two.next_cursor)["f"])
    empty = await ks.handle_knowledge_search(_input(namespaces=[], top_k=2, cursor=past))
    assert empty.results == [] and empty.next_cursor is None
    assert missed == []
    assert KEYSET in ch.statements(CUT)[-1].sql


async def test_a_page_cut_short_by_the_head_check_still_has_a_next_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the head serves none of the newest twelve documents'
    rows, so a page of two is read six rows deep, holds no hit, and still continues;
    the documents behind them are then each served once. Fails when a page the head
    check emptied or shortened answers a null `next_cursor` and the rest is never read,
    or when the next page starts past a row that was not read."""
    rows = [_page_row(f"doc-{n:02d}", 28 - n) for n in range(20)]

    async def stale(org: str, chunks: list[Any]) -> list[bool]:
        return [int(c.source_uri[-2:]) < 12 for c in chunks]

    _ch, _corpus = _paged(monkeypatch, rows)
    monkeypatch.setattr(pg_serving.pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_serving, "stale", stale)
    first = await ks.handle_knowledge_search(_input(namespaces=[], top_k=2))
    assert first.results == [] and first.next_cursor is not None
    # The twelve rows read were all dropped: the position is the last row read.
    assert (_fields(first.next_cursor)["uri"], _fields(first.next_cursor)["dv"]) == ("doc-11", 1)
    pages = await _pages(2)
    served = [uri for page in pages for _ns, uri in page]
    assert served == [f"doc-{n:02d}" for n in range(12, 20)]
    assert pages[0] == [] and all(len(page) == 2 for page in pages[1:])


async def test_a_document_with_two_live_versions_answers_on_one_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Document `twice` holds two live versions dated either side of a page edge. It
    answers once, at its newer date, and the page that reads its older version leaves
    it out, after reading only that page's addresses before the position. Under the
    Postgres authority, where the head serves the older version alone, it answers at
    the older date. Fails when the document answers on two pages, or on none."""
    rows = [
        _page_row("twice", 20, version=2),
        _page_row("b", 15),
        _page_row("c", 12),
        _page_row("twice", 10, version=1),
        _page_row("d", 5),
    ]
    ch, _corpus = _paged(monkeypatch, rows)
    assert await _pages(2) == [
        [("n", "twice"), ("n", "b")],
        [("n", "c"), ("n", "d")],
    ]
    [check] = ch.statements(ANSWERED)[-1:]
    assert sorted(map(tuple, check.params["addresses"])) == [("n", "c"), ("n", "d"), ("n", "twice")]
    # A first page reads no answered document: it has no position.
    ch.calls.clear()
    await ks.handle_knowledge_search(_input(namespaces=[], top_k=2))
    assert ch.statements(ANSWERED) == []

    async def stale(org: str, chunks: list[Any]) -> list[bool]:
        return [c.source_uri == "twice" and c.doc_version == 2 for c in chunks]

    monkeypatch.setattr(pg_serving.pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_serving, "stale", stale)
    assert await _pages(2) == [
        [("n", "b"), ("n", "c")],
        [("n", "twice"), ("n", "d")],
    ]


@pytest.mark.parametrize("refused_first", [True, False])
async def test_a_document_answered_before_is_left_out_beside_a_version_its_head_refuses(
    monkeypatch: pytest.MonkeyPatch, refused_first: bool
) -> None:
    """Under the Postgres authority the head of `twice` is at revision 7 and records no
    chunks of it, so it serves every live version written as revision 7 and refuses the
    one written as revision 5. The first page answers `twice` at its version dated the
    20th. At or before the position the document holds that version and the refused
    one, and after it another served version, dated the 5th. The later page leaves the
    document out whichever of the two rows the corpus holds first. Fails when the read
    of answered documents keeps one row per document and the head check judges the
    refused version alone, so `twice` answers on two pages."""
    served = _page_row("twice", 20, version=3) | {"revision": 7}
    refused = _page_row("twice", 18, version=2) | {"revision": 5}
    rows = [
        *((refused, served) if refused_first else (served, refused)),
        _page_row("b", 15),
        _page_row("c", 12),
        _page_row("twice", 5, version=1) | {"revision": 7},
        _page_row("d", 3),
    ]
    head = Serving(deleted=False, revision=7, chunks_revision=None, chunks_version=None)

    async def heads(org: str, addresses: list[tuple[str, str]]) -> dict[tuple[str, str], Serving]:
        return {address: head for address in addresses if address == ("n", "twice")}

    _ch, _corpus = _paged(monkeypatch, rows)
    monkeypatch.setattr(pg_serving.pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", heads)
    assert await _pages(2) == [
        [("n", "twice"), ("n", "b")],
        [("n", "c"), ("n", "d")],
    ]


async def test_a_version_past_the_limit_of_a_page_with_no_hit_is_read_on_the_next(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the head serves none of five newer documents and, of
    `twice`, only the older of two live versions that share one date. A page of one is
    read six rows deep and stops at its limit on the refused version of `twice`: it
    holds no hit and continues from that row. The next page reads the served version,
    which sorts after the row, and answers `twice`; the read of answered documents
    returns the refused version alone. Fails when the position names the document and
    not the row, so the next page starts past the served version, or when the read of
    answered documents returns the unread version and the page drops `twice` as
    answered: either way `twice` is on no page."""
    rows = [
        *(_page_row(f"gone-{n}", 20 - n) for n in range(5)),
        _page_row("twice", 10, version=2),
        _page_row("twice", 10, version=1),
        _page_row("e", 5),
    ]

    async def stale(org: str, chunks: list[Any]) -> list[bool]:
        return [
            c.source_uri.startswith("gone") or (c.source_uri, c.doc_version) == ("twice", 2)
            for c in chunks
        ]

    ch, _corpus = _paged(monkeypatch, rows)
    monkeypatch.setattr(pg_serving.pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_serving, "stale", stale)
    assert await _pages(1) == [[], [("n", "twice")], [("n", "e")]]
    first = await ks.handle_knowledge_search(_input(namespaces=[], top_k=1))
    assert first.next_cursor is not None
    fields = _fields(first.next_cursor)
    assert (fields["uri"], fields["dv"]) == ("twice", 2)
    assert [s.params["c_version"] for s in ch.statements(ANSWERED)] == [2, 1]


async def test_a_document_served_at_a_page_edge_is_left_out_at_its_other_version_of_that_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`twice` holds two live versions of one date. The order statement of the first
    page stops at its limit between them, and the page's last hit is `twice` at the
    newer one. The next page reads the older version, which sorts after the position,
    and leaves `twice` out: the read of answered documents returns the version served.
    Fails when `twice` answers on both pages."""
    rows = [
        *(_page_row("a", 16 + version, version=version) for version in (4, 3, 2, 1)),
        *(_page_row("b", 11 + version, version=version) for version in (4, 3, 2, 1)),
        _page_row("twice", 10, version=2),
        _page_row("twice", 10, version=1),
        _page_row("e", 5),
    ]
    ch, _corpus = _paged(monkeypatch, rows)
    assert await _pages(3) == [[("n", "a"), ("n", "b"), ("n", "twice")], [("n", "e")]]
    # The next page starts after the row served, not after its document.
    [second] = ch.statements(CUT)[1:]
    assert (second.params["c_uri"], second.params["c_version"]) == ("twice", 2)
    [check] = ch.statements(ANSWERED)
    assert sorted(map(tuple, check.params["addresses"])) == [("n", "e"), ("n", "twice")]
    assert check.params["c_version"] == 2


async def test_a_document_whose_newer_version_is_dated_earlier_answers_on_one_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`twice` holds two live versions and the one written last is dated earlier. One
    read holds both, and the page ends between them: `twice` answers at its version
    dated latest, on the first page. Fails when the read drops that version for the one
    written last, whose place is past the page: the next page then reads the dropped
    version as an answer already given, and `twice` is on no page."""
    rows = [
        _page_row("twice", 20, version=1),
        _page_row("b", 15),
        _page_row("c", 12),
        _page_row("twice", 10, version=2),
        _page_row("e", 5),
    ]
    _paged(monkeypatch, rows)
    pages = await _pages(2)
    assert pages == [[("n", "twice"), ("n", "b")], [("n", "c"), ("n", "e")]]


async def test_more_refused_versions_of_one_date_than_a_page_reads_do_not_stop_the_paging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority `many` holds fourteen live versions of one date and
    its head serves none. A page of one reads six rows, so two pages hold no hit, each
    continuing from the last version it read, and the third serves the document behind
    them and ends the result. Fails when a page with no hit answers the cursor it was
    read with, so a client reads the same page for ever, or skips the document behind
    the versions."""
    rows = [*(_page_row("many", 10, version=v) for v in range(14, 0, -1)), _page_row("e", 5)]

    async def stale(org: str, chunks: list[Any]) -> list[bool]:
        return [c.source_uri == "many" for c in chunks]

    _ch, _corpus = _paged(monkeypatch, rows)
    monkeypatch.setattr(pg_serving.pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_serving, "stale", stale)
    pages, versions, cursor = [], [], None
    for _ in range(5):
        out = await ks.handle_knowledge_search(_input(namespaces=[], top_k=1, cursor=cursor))
        pages.append([h.source_uri for h in out.results])
        cursor = out.next_cursor
        if cursor is None:
            break
        versions.append((_fields(cursor)["uri"], _fields(cursor)["dv"]))
    assert pages == [[], [], ["e"]]
    assert versions == [("many", 9), ("many", 3)]


async def test_a_document_rewritten_or_deleted_between_two_pages_is_not_served_twice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Between two pages a served document is rewritten with a newer date, an unserved
    one is deleted and a new one is written before the position. The second page holds
    the documents that sort after the position at that time, each once: fails when the
    rewritten document answers again, the deleted one is served, or a document older
    than the cursor is left out."""
    rows = [_page_row(f"doc-{n}", 20 - n) for n in range(6)]
    _ch, corpus = _paged(monkeypatch, rows)
    first = await ks.handle_knowledge_search(_input(namespaces=[], top_k=2))
    assert [h.source_uri for h in first.results] == ["doc-0", "doc-1"]
    corpus.rows = [
        _page_row("doc-1", 27, version=2),  # rewritten: now newer than the position
        _page_row("new", 26),  # written before the position
        *(row for row in rows if row["source_uri"] not in ("doc-1", "doc-3")),  # doc-3 deleted
    ]
    rest = []
    cursor = first.next_cursor
    while cursor is not None:
        out = await ks.handle_knowledge_search(_input(namespaces=[], top_k=2, cursor=cursor))
        rest.extend(h.source_uri for h in out.results)
        cursor = out.next_cursor
    assert rest == ["doc-2", "doc-4", "doc-5"]


async def test_the_order_statement_gains_one_comparison_on_its_sort_keys() -> None:
    """A later page's order statement holds one tuple comparison on the four columns it
    orders its rows by, with the position bound, and the first page's holds none; the
    read of answered documents compares the same four columns, is bounded by the page's
    addresses and keeps one row per version and revision, eight for each address at
    most. Fails when the position is applied after the statement or formatted into its
    text, when either statement compares the document and not the row, or when the read
    keeps one row per document, so a version the head refuses can stand for a document
    it serves."""
    after = (datetime(2024, 3, 9, 9), "ns", "it's", 4)
    ch = RecordingCH().on(CUT, [])
    assert (await recent_page(_q(after=after), ch=ch)).cut_at is None
    assert (await recent_page(_q(), ch=ch)).hits == []
    later, first = ch.calls
    assert later.sql.count(KEYSET) == 1 and KEYSET not in first.sql
    # The position is the first PREWHERE condition, ahead of the text columns.
    assert later.sql.index("PREWHERE") < later.sql.index(KEYSET) < later.sql.index("hasAnyTokens")
    assert later.sql.replace(KEYSET + " AND ", "") == first.sql
    bound = ("c_at", "c_ns", "c_uri", "c_version")
    assert tuple(later.params[name] for name in bound) == after
    assert "it's" not in later.sql and not set(bound) & set(first.params)
    answered = RecordingCH().on(ANSWERED, [])
    assert (
        await answered_before(_q(after=after), [("ns", "b"), ("ns", "a"), ("ns", "b")], ch=answered)
        == []
    )
    [check] = answered.calls
    assert ADDRESSES in check.sql and check.sql.count(ANSWERED) == 1
    assert tuple(check.params[name] for name in bound) == after
    assert check.params["addresses"] == [("ns", "a"), ("ns", "b")] and check.params["limit"] == 16
    assert "LIMIT 1 BY namespace, source_uri, doc_version, revision\n" in check.sql
    assert await answered_before(_q(), [("ns", "a")], ch=RecordingCH()) == []  # no position


def test_a_page_serves_only_what_no_unread_copy_can_precede() -> None:
    """The pass over mirrored copies filled its pool at a copy dated the 10th, so copies
    of that second and older may be unread: the page stops before them and continues
    from its last hit, and a page with nothing newer still moves on. Fails when a hit
    is served that an unread copy could precede, or a cut pass ends the paging."""

    def at(day: int) -> datetime:
        return datetime(2024, 3, day, 9)

    hits = [
        (at(20), "n", "e", 1),
        (at(15), "n", "d", 1),
        (at(10), "n", "c", 7),
        (at(5), "n", "b", 1),
    ]
    ordinary = PageEdge(more=True, resume=(at(5), "n", "b", 1))
    edge = ordinary.with_mirrored(at(10), cut=False)
    # Before every copy of the 10th, whatever its namespace, address and version.
    before_the_10th = (at(10).replace(second=1), "", "", 0)
    assert edge == PageEdge(True, before_the_10th, at(10))
    assert cut_page(hits, 3, edge, lambda h: h) == (hits[:2], hits[1])
    assert cut_page(hits[2:], 3, edge, lambda h: h) == (hits[2:], hits[3])
    assert cut_page([], 3, edge, lambda h: h) == ([], before_the_10th)
    # No pass was cut: the page is the first three, and the list's end ends the paging.
    whole = PageEdge().with_mirrored(None, cut=False)
    assert cut_page(hits, 3, whole, lambda h: h) == (hits[:3], hits[2])
    assert cut_page(hits, 4, whole, lambda h: h) == (hits, None)
    assert cut_page(hits, 4, PageEdge().with_mirrored(None, cut=True), lambda h: h)[1] == hits[3]
    # The ordinary pass was cut and served nothing: its last row read is the position.
    assert cut_page([], 3, ordinary, lambda h: h) == ([], (at(5), "n", "b", 1))


def test_a_copy_older_than_the_ordinary_stop_waits_for_its_page() -> None:
    """The order statement stopped at its limit on the 10th and a mirrored copy dated
    the 3rd matches: the documents between them are unread, so the page holds the hit of
    the 20th alone, and a page with nothing at or after the stop is empty and continues
    from the stop. The same holds when the mirrored pass filled its pool on the 5th and
    a copy of the 7th is older than the stop. Fails when a hit older than the stop is
    served and the cursor moves past documents that were never read."""

    def at(day: int) -> datetime:
        return datetime(2024, 3, day, 9)

    newer, copy = (at(20), "n", "e", 1), (at(3), "docs", "copy", 1)
    stop = (at(10), "n", "c", 2)
    ordinary = PageEdge(more=True, resume=stop)
    edge = ordinary.with_mirrored(None, cut=False)
    assert cut_page([newer, copy], 3, edge, lambda h: h) == ([newer], newer)
    assert cut_page([copy], 3, edge, lambda h: h) == ([], stop)
    # The row the statement stopped at was read: its hit is served.
    assert cut_page([newer, stop, copy], 3, edge, lambda h: h) == ([newer, stop], stop)
    both = ordinary.with_mirrored(at(5), cut=False)
    assert both == PageEdge(True, stop, at(5))
    between = (at(7), "docs", "copy", 1)
    assert cut_page([newer, between], 3, both, lambda h: h) == ([newer], newer)
    assert cut_page([between], 3, both, lambda h: h) == ([], stop)


async def test_the_mirrored_pass_continues_after_the_position(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a later page the stream over a mirror's copies is bounded by the position's
    date in its statement, and a copy of that second counts only when the address it
    is served under sorts after the position's; a pool that fills names its last copy.
    `pier` holds three copies dated in the position's second, at the position's
    address: none counts, the one of an older version included, since a mirror row's
    version says nothing of what the page before answered at that address. Fails when
    a copy at or before the position's address fills the pool again, a copy after it
    is dropped, or a filled pool reads as the end."""
    opened: list[tuple[str, dict[str, Any]]] = []
    copies = (
        ("zeta", 9, 1),
        ("pier", 9, 3),
        ("pier", 9, 2),
        ("pier", 9, 1),
        ("alpha", 9, 1),
        ("older", 8, 1),
        ("oldest", 7, 1),
    )
    stream = [
        {
            **_page_row(f"{uri}#{SID}", day, version=version, ns=MIRROR),
            "distance": 1.0,
            "lexical": 0.0,
            "matched": [],
        }
        for uri, day, version in copies
    ]

    @asynccontextmanager
    async def candidates(sql: str, params: dict[str, Any]) -> Any:
        opened.append((sql, params))

        async def rows() -> Any:
            for row in stream:
                yield row

        yield rows()

    async def check(batch: list[dict[str, Any]], *, chunks: bool) -> list[Admitted]:
        return [Admitted("docs", row, {"version": 1}) for row in batch]

    monkeypatch.setattr(source_search.store, "candidates", candidates)
    monkeypatch.setattr(source_search.pg, "enabled", lambda: False)
    plan: Any = SimpleNamespace(
        org="o",
        discovery_sources={(MIRROR, SID): "ns"},
        discovery_reader=None,
        failed=False,
        unread=False,
        check=check,
        discoverable=lambda _item: True,
    )
    # The page before ended at version 2 of `docs`/`pier`, dated the 9th.
    after = (datetime(2024, 3, 9, 9), "docs", "pier", 2)
    filled: dict[Any, Admitted] = {}
    pool = await source_search.collect_leg(plan, _q(after=after), "recent", limit=3, filled=filled)
    assert [
        (item.candidate["source_uri"].split("#")[0], item.candidate["doc_version"]) for item in pool
    ] == [("alpha", 1), ("older", 1), ("oldest", 1)]
    assert filled["recent"] is pool[-1]
    [(sql, bound)] = opened
    assert "dated_at <= {c_at:DateTime}" in sql and bound["c_at"] == after[0]
    assert KEYSET not in sql and "c_ns" not in bound
    # A stream that ends before the pool fills names no last copy, and a first page
    # has no bound.
    filled.clear()
    assert len(await source_search.collect_leg(plan, _q(), "recent", limit=9, filled=filled)) == 5
    assert filled == {} and "c_at" not in opened[-1][1]


class _Proofs:
    """In place of `SearchProofs`: every admitted copy stays admitted for the request."""

    invalid = False

    def __init__(self, _plan: Any, _model: str, items: tuple[Admitted, ...]) -> None:
        self.mirrored = bool(items)

    async def check(self) -> None:
        return None

    def fresh(self) -> bool:
        return True


def _mirrored(
    monkeypatch: pytest.MonkeyPatch, ch: RecordingCH, copies: list[dict[str, Any]]
) -> None:
    """Beside `_paged` and its `ch`: namespace `n` mirrors one source, and the reader is
    admitted to each of `copies`, rows of the mirror's namespace. Their stream answers
    as the mirrored statement does: newest first, and on a later page the rows dated at
    or before the position's second."""

    @asynccontextmanager
    async def candidates(sql: str, params: dict[str, Any]) -> Any:
        bound = params.get("c_at")
        kept = [row for row in copies if bound is None or _place(row)[0] <= bound]
        kept.sort(key=_place, reverse=True)

        async def rows() -> Any:
            for row in kept:
                yield {**row, "distance": 1.0, "lexical": 0.0, "matched": []}

        yield rows()

    async def check(batch: list[dict[str, Any]], *, chunks: bool = False) -> list[Admitted]:
        return [Admitted("n", row, {"version": 1}) for row in batch]

    plan = SimpleNamespace(
        org="o",
        marked=True,
        discovery_sources={(MIRROR, SID): "n"},
        stale_sources={},
        left_out_sources={},
        searched_sources={(MIRROR, SID): "n"},
        discovery_reader=None,
        failed=False,
        unread=False,
        check=check,
        current=lambda _item: True,
        discoverable=lambda _item: True,
        counting=nullcontext,
    )

    async def prepare(
        org: str, namespaces: list[str], *, keeps_stale: bool = False, counts_left_out: bool = False
    ) -> Any:
        return plan

    monkeypatch.setattr(source_access, "prepare", prepare)
    monkeypatch.setattr(source_search_passes, "SearchProofs", _Proofs)
    monkeypatch.setattr(source_search.store, "candidates", candidates)
    monkeypatch.setattr(source_search.store, "get_client", lambda: ch)  # the keyed read
    monkeypatch.setattr(source_search.pg, "enabled", lambda: False)


def _copy_row(uri: str, day: int, *, version: int = 1) -> dict[str, Any]:
    """A mirrored copy's row at `version`, every version written as revision 1."""
    return _page_row(f"{uri}#{SID}", day, version=version, ns=MIRROR) | {"revision": 1}


@pytest.mark.parametrize(
    ("stored", "copies", "version"),
    [
        # The copy holds two live versions of one date and is the page's last hit.
        ([], [_copy_row("pier", 10, version=3), _copy_row("pier", 10, version=2)], 2**64 - 1),
        # A stored document at the copy's address and date is the page's last hit.
        ([_page_row("pier", 10, version=5)], [_copy_row("pier", 10)], 5),
    ],
)
async def test_a_copy_at_the_address_a_page_ended_at_is_on_no_later_page(
    monkeypatch: pytest.MonkeyPatch,
    stored: list[dict[str, Any]],
    copies: list[dict[str, Any]],
    version: int,
) -> None:
    """Namespace `n` mirrors a source. The first page ends at `n`/`pier`, dated the 10th:
    at a copy that holds two live versions of that date, or at a stored document that
    shadows a copy of that date whose mirror version is lower than its own. The next
    page serves `pier` under no version, and serves the copy `dock` of the same second,
    which sorts after the position. A served copy's position holds the largest version,
    so every row of its address and second is at or after it. Fails when a copy is
    placed by its mirror row's version, which is on no counter a position's version is
    compared with: `pier` then answers on both pages."""
    ch, _corpus = _paged(monkeypatch, [_page_row("a", 20), *stored, _page_row("e", 5)])
    _mirrored(monkeypatch, ch, [*copies, _copy_row("dock", 10)])
    assert await _pages(2) == [[("n", "a"), ("n", "pier")], [("n", "dock"), ("n", "e")]]
    first = await ks.handle_knowledge_search(_input(namespaces=[], top_k=2))
    assert first.next_cursor is not None
    fields = _fields(first.next_cursor)
    assert (fields["ns"], fields["uri"], fields["dv"]) == ("n", "pier", version)


def test_the_digest_is_of_the_filters_in_a_canonical_form() -> None:
    """The digest is SHA-256 over the filters with lists as sets and times in UTC, and
    names neither the page size nor the live sources, so a later page may change the
    one and leave out the others. Fails when a reordered list or the same instant under
    another offset reads as a changed filter, or `top_k` or `live_sources` does."""
    base = _input(tags=["a", "b"], since="2024-03-01T10:00:00+02:00", since_seconds=60)
    same = _input(
        tags=["b", "a"],
        since="2024-03-01T08:00:00+00:00",
        since_seconds=60,
        top_k=50,
        live_sources=[{"namespace": "n", "name": "drive"}],
        collapse_sections=False,
    )
    assert ks._cursor_digest(base) == ks._cursor_digest(same)
    assert len(ks._cursor_digest(base)) == 64
    assert ks._cursor_digest(base) != ks._cursor_digest(_input(tags=["a", "b"], since_seconds=60))
    assert filters_digest({"a": [1, 2]}) != filters_digest({"a": [12]})
    # A position round-trips through the text, whatever its address holds.
    position = (datetime(2024, 3, 9, 9), "n", "docs/é|  #1", 3)
    assert search_cursor.decode(search_cursor.encode(position, DIGEST), DIGEST) == position


@needs_clickhouse
def test_the_position_bounds_the_statement_on_the_real_table() -> None:
    """The two statements run on clickhouse-local: a later page returns the rows that
    sort after the position, by date, then namespace, then address, then version, and
    none at or before it; the read of answered documents returns, for the page's
    documents, one row for each matching live version at or before the position,
    whatever its chunks number. `ns`/`b` holds two live versions dated in the position's
    second and the position is its newer one: the later page returns the older, and the
    read of answered documents the newer alone. Fails when the comparison orders the
    four keys otherwise than the statement's ORDER BY, when either statement places a
    document's versions of one date together, or when the read returns one version of a
    document that holds two there."""
    setup = [
        "SET enable_quantized_codec = 1",
        ddl("chunks"),
        ddl("chunk_supersessions"),
        _chunk("a", 9),
        _chunk("b", 9),
        _chunk("b", 9, version=2),
        _chunk("c", 9),
        _chunk("b", 9, namespace="aa"),
        _chunk("newer", 12),
        _chunk("older", 3),
        _chunk("twice", 20, version=2),
        _chunk("twice", 15, version=3),
        _chunk("twice", 15, version=3, idx=1),
        _chunk("twice", 5, version=1),
        _chunk("off-topic", 4, content="The keeper trims the lamp."),
    ]
    nss = ("aa", "ns")
    after = (datetime(2024, 3, 9, 9), "ns", "b", 2)
    page = asyncio.run(recent_page(_q(namespaces=nss, after=after), ch=LocalCH(*setup)))
    assert [(h.namespace, h.source_uri, h.doc_version) for h in page.hits] == [
        ("ns", "b", 1),
        ("ns", "a", 1),
        ("aa", "b", 1),
        ("ns", "twice", 1),
        ("ns", "older", 1),
    ]
    assert page.cut_at is None
    cut = asyncio.run(recent_page(_q(namespaces=nss, after=after, top_k=2), ch=LocalCH(*setup)))
    assert cut.cut_at == (datetime(2024, 3, 9, 9), "ns", "a", 1)
    addresses = [(h.namespace, h.source_uri) for h in page.hits]
    answered = asyncio.run(
        answered_before(_q(namespaces=nss, after=after), addresses, ch=LocalCH(*setup))
    )
    assert sorted((h.namespace, h.source_uri, h.doc_version, h.revision) for h in answered) == [
        ("ns", "b", 2, 2),
        ("ns", "twice", 2, 2),
        ("ns", "twice", 3, 3),
    ]
    assert MODEL  # the fixture's rows are of the query's model
