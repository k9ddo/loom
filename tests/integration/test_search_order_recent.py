"""`order: "recent"` on knowledge.search against a running server and its ClickHouse:
the documents that hold a word of the query come back newest first by their date, one
hit per document, the date range narrows the same page, a vector leg, a reranker and
span narrowing are served off and named, and while documents are rewritten with new
dates no page holds one address twice or is out of order."""

from __future__ import annotations

import asyncio
import base64
import json
from datetime import datetime
from typing import Any

import httpx
import pytest

from tests.integration._resources import past_rate_limit, unique_org

pytestmark = pytest.mark.usefixtures("ch_target_required")

NS = "docs"

# Every chunk row of the org, live or retired: the revision it was written as and the
# date the order statement sorts by.
_CHUNK_DATES = (
    "SELECT DISTINCT source_uri, JSONExtractUInt(chunk_metadata, 'revision'), dated_at"
    " FROM loom.chunks WHERE org = {org:String} AND namespace = {ns:String}"
)


async def _post(c: httpx.AsyncClient, op: str, org: str, **body: Any) -> httpx.Response:
    return await c.post(f"/v1/{op}", json={"org": org, "namespace": NS, **body})


async def _op(c: httpx.AsyncClient, op: str, org: str, **body: Any) -> dict[str, Any]:
    r = await _post(c, op, org, **body)
    assert r.status_code == 200, r.text
    return dict(r.json())


def _day(n: int) -> str:
    return f"2024-03-{n:02d}T09:00:00+00:00"


def _keep_every_version_live(ch_client: Any, org: str, uri: str) -> None:
    """Take back the retirement of the earlier versions of `uri`: every write that
    stores a new version retires them, and two live versions are what a write in
    flight, or an add of a build one release behind, leaves."""
    ch_client.command(
        "DELETE FROM loom.chunk_supersessions WHERE org = {org:String} AND "
        "namespace = {ns:String} AND source_uri = {uri:String} "
        "SETTINGS lightweight_deletes_sync = 2",
        parameters={"org": org, "ns": NS, "uri": uri},
    )


def _entry(uri: str, at: str | None, text: str = "") -> dict[str, Any]:
    """A document of two sections that both hold the word `harbour`, dated `at` by its
    source (None: by its write time)."""
    content = text or (
        f"# Arrival\n\nThe harbour pilot boards vessel {uri} at the outer buoy.\n\n"
        f"# Berth\n\nThe harbour master assigns vessel {uri} a berth on the north quay."
    )
    entry: dict[str, Any] = {"source_uri": uri, "title": uri, "content": content}
    if at is not None:
        entry["source_modified_at"] = at
    return entry


async def _write(c: httpx.AsyncClient, org: str, entries: list[dict[str, Any]]) -> None:
    """Add `entries`, sent again after a rate limit: these tests are about the order of
    the reads, not the pace of the writes."""
    r = await past_rate_limit(
        lambda: _post(c, "knowledge.bulk_add", org, entries=entries, replace=True)
    )
    assert r.status_code == 200, r.text
    answer = r.json()
    assert "ignored_args" not in answer, answer["ignored_args"]


async def _recent(c: httpx.AsyncClient, org: str, **body: Any) -> list[dict[str, Any]]:
    answer = await _op(
        c,
        "knowledge.search",
        org,
        **{
            "query": "harbour",
            "search_mode": "lexical",
            "order": "recent",
            "namespace_scope": "this",
            **body,
        },
    )
    assert "ignored_args" not in answer, answer["ignored_args"]
    return list(answer["results"])


def _dated(hit: dict[str, Any]) -> datetime:
    """The date the hit was ordered by: its source date, else its write time."""
    return datetime.fromisoformat(hit["source_modified_at"] or hit["ingested_at"])


@pytest.mark.asyncio
async def test_recent_returns_the_newest_matching_documents_one_hit_each(
    control_plane_url: str,
) -> None:
    """Fails when the page is the newest of the most relevant instead of the newest that
    match, when a document with two matching chunks answers twice, when a document that
    lacks the word is returned, when a hit carries a score, or when the date range does
    not narrow the same page."""
    org = unique_org("order-recent")
    # Twelve dated documents hold the word; the oldest repeats it, so BM25 ranks it first.
    dated = {f"vessel-{n:02d}": _day(n) for n in range(1, 13)}
    wordy = "harbour " * 40 + "pilots log every harbour movement in the harbour ledger."
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await _write(
            c,
            org,
            [
                *(
                    _entry(uri, at, wordy if uri == "vessel-01" else "")
                    for uri, at in dated.items()
                ),
                _entry("undated", None),
                _entry("off-topic", _day(28), "The lighthouse keeper trims the lamp at dusk."),
            ],
        )
        hits = await _recent(c, org, top_k=5)
        # The undated document was written now, after every March date.
        assert [h["source_uri"] for h in hits] == [
            "undated",
            "vessel-12",
            "vessel-11",
            "vessel-10",
            "vessel-09",
        ]
        for hit in hits:
            assert (hit["score"], hit["lexical_score"], hit["similarity"]) == (0, 0, 0)
            assert hit["source"] == "knowledge_recent"
            assert "harbour" in hit["content"].lower()
            # The first matching chunk of the document, with its document's fields.
            assert hit["chunk_idx"] == 0 and hit["title"] == hit["source_uri"]
        assert _dated(hits[1]) == datetime.fromisoformat(_day(12))

        # The whole match set, each document once, in date order.
        everything = await _recent(c, org, top_k=50)
        assert [h["source_uri"] for h in everything] == [
            "undated",
            *(f"vessel-{n:02d}" for n in range(12, 0, -1)),
        ]
        # Relevance order puts the wordy oldest document first: the two orders differ.
        relevant = await _recent(c, org, top_k=5, order="relevance", rerank="none")
        assert relevant[0]["source_uri"] == "vessel-01"

        # The date range narrows the page before the limit.
        ranged = await _recent(c, org, top_k=3, since=_day(3), until=_day(8))
        assert [h["source_uri"] for h in ranged] == ["vessel-08", "vessel-07", "vessel-06"]
        # No match: an empty page.
        assert await _recent(c, org, query="zeppelin") == []


@pytest.mark.asyncio
async def test_recent_serves_a_vector_leg_and_a_reranker_off_and_names_them(
    control_plane_url: str,
) -> None:
    """A search ordered by date sent with the default hybrid mode, a reranker or span
    narrowing answers 200 in date order by words alone, each option named in `applied`,
    and one with no word to match is refused with its code: fails when an option is
    refused, served silently, or a search with no word answers."""
    org = unique_org("order-recent-clamped")
    reason = "order_recent"
    clamped = (
        ({"search_mode": "hybrid"}, {"field": "search_mode", "served": "lexical"}),
        ({"rerank": "builtin:cohere"}, {"field": "rerank", "served": "none"}),
        ({"narrow_spans": True}, {"field": "narrow_spans", "served": False}),
    )
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await _write(c, org, [_entry("vessel-01", _day(1)), _entry("vessel-02", _day(2))])
        for body, entry in clamped:
            request = {"query": "harbour", "search_mode": "lexical", "order": "recent", **body}
            answer = await _op(c, "knowledge.search", org, namespace_scope="this", **request)
            assert [h["source_uri"] for h in answer["results"]] == ["vessel-02", "vessel-01"]
            named = {a["field"]: a for a in answer.get("applied", [])}
            assert named[entry["field"]]["served"] == entry["served"], answer.get("applied")
            assert named[entry["field"]]["reason"] == reason
        # The default mode is hybrid: `order` alone is served by words, not refused.
        alone = await _op(c, "knowledge.search", org, query="harbour", order="recent")
        assert {a["field"] for a in alone.get("applied", [])} >= {"search_mode"}
        r = await _post(
            c, "knowledge.search", org, query="? !", search_mode="lexical", order="recent"
        )
        assert r.status_code == 422, r.text
        detail = r.json()["detail"]
        assert detail["code"] == "ORDER_RECENT_NEEDS_A_WORD"
        assert detail["message"].startswith("Put a word"), detail


@pytest.mark.asyncio
async def test_a_search_during_rewrites_serves_each_document_once_newest_first(
    control_plane_url: str, ch_client: Any
) -> None:
    """Ten documents are rewritten four times, each write giving every document a new
    date, while eight searches ordered by date start one after another beside the
    writes. Each hit names the revision its chunk was written as, and that chunk's date
    is read back from the table, since a hit's `source_modified_at` is its live
    document's and may be a later write's: fails when a page holds one address twice or
    is out of order by the dates of the chunks it serves."""
    org = unique_org("order-recent-rewrite")
    uris = [f"vessel-{i:02d}" for i in range(10)]

    def entries(round_: int) -> list[dict[str, Any]]:
        """Each round moves every document to another day, in another order."""
        return [_entry(uri, _day(1 + (i * 7 + round_ * 3) % 27)) for i, uri in enumerate(uris)]

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as c:
        await _write(c, org, entries(0))

        async def rewrite() -> None:
            for round_ in range(1, 5):
                await _write(c, org, entries(round_))

        async def search(nth: int) -> list[dict[str, Any]]:
            await asyncio.sleep(nth * 0.15)
            return await _recent(c, org, top_k=10)

        answers = await asyncio.gather(rewrite(), *(search(nth) for nth in range(8)))
        settled = await _recent(c, org, top_k=10)

    dates = {
        (uri, int(revision)): at.replace(tzinfo=None)
        for uri, revision, at in ch_client.query(
            _CHUNK_DATES, parameters={"org": org, "ns": NS}
        ).result_rows
    }
    assert len(dates) == 10 * 5, "every write of every document left its own chunk rows"
    pages = [*answers[1:], settled]
    assert any(pages[:-1]), "the searches beside the writes returned hits"
    for page in pages:
        addresses = [(hit["namespace"], hit["source_uri"]) for hit in page]
        assert len(addresses) == len(set(addresses)), addresses
        keys = [
            (dates[(hit["source_uri"], hit["revision"])], hit["namespace"], hit["source_uri"])
            for hit in page
        ]
        assert keys == sorted(keys, reverse=True), keys
    # After the last round every document answers once, by its last date.
    last = {e["source_uri"]: e["source_modified_at"] for e in entries(4)}
    assert {h["source_uri"]: _dated(h).isoformat() for h in settled} == last


async def _page(c: httpx.AsyncClient, org: str, **body: Any) -> dict[str, Any]:
    """One page of a search ordered by date: the whole answer, with its `next_cursor`."""
    request = {
        "query": "harbour",
        "search_mode": "lexical",
        "order": "recent",
        "namespace_scope": "this",
        **body,
    }
    answer = await _op(c, "knowledge.search", org, **request)
    assert "ignored_args" not in answer, answer["ignored_args"]
    return answer


async def _all_pages(c: httpx.AsyncClient, org: str, **body: Any) -> list[list[dict[str, Any]]]:
    """Every page, read by following `next_cursor` until it is null."""
    pages: list[list[dict[str, Any]]] = []
    cursor = None
    for _ in range(100):
        answer = await _page(c, org, **body, **({"cursor": cursor} if cursor else {}))
        pages.append(list(answer["results"]))
        cursor = answer["next_cursor"]
        if cursor is None:
            return pages
    raise AssertionError("the search never answered a null next_cursor")


@pytest.mark.asyncio
async def test_pages_follow_the_cursor_across_namespaces_and_live_versions(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fourteen documents in two namespaces, nine of them sharing one date, one written
    twice with both versions live and dated either side of a page edge, are read in
    pages of three. Fails when a document answers on two pages or on none, when the
    pages are out of the order by date, namespace and address, when the last page
    carries a cursor, or when a cursor made for two namespaces is taken with one."""
    org = unique_org("order-recent-pages")
    other = "annex"
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await _write(c, org, [_entry(f"tie-{n}", _day(10)) for n in range(5)])
        await _write(c, org, [_entry(f"dated-{n}", _day(11 + n)) for n in range(4)])
        ties = [_entry(f"tie-{n}", _day(10)) for n in range(5, 9)]
        answer = await _op(
            c, "knowledge.bulk_add", org, namespace=other, entries=ties, replace=True
        )
        assert "ignored_args" not in answer, answer
        for at in (_day(20), _day(2)):
            await _op(c, "knowledge.add", org, **_entry("twice", at))
        _keep_every_version_live(ch_client, org, "twice")
        both = {"namespaces": [other], "top_k": 3}
        pages = await _all_pages(c, org, **both)
        served = [(h["namespace"], h["source_uri"]) for page in pages for h in page]
        assert len(served) == len(set(served)) == 14, served
        assert served[0] == (NS, "twice")
        # Nine documents share the 10th: namespace, then address, both descending.
        assert served[5:] == sorted(served[5:], reverse=True)
        assert [len(page) for page in pages] == [3, 3, 3, 3, 2]
        # One page of the same request holds the same documents in the same order.
        whole = await _page(c, org, namespaces=[other], top_k=50)
        assert [(h["namespace"], h["source_uri"]) for h in whole["results"]] == served
        assert whole["next_cursor"] is None
        # So do pages of five, whose first read holds both versions of `twice` and
        # whose first page ends between them.
        fives = await _all_pages(c, org, namespaces=[other], top_k=5)
        assert [(h["namespace"], h["source_uri"]) for page in fives for h in page] == served

        first = await _page(c, org, **both)
        # The page size may change between pages. The live section is not paged: a
        # later page that names a live source searches it again.
        second = await _page(
            c,
            org,
            namespaces=[other],
            top_k=5,
            cursor=first["next_cursor"],
            live_sources=[{"namespace": NS, "name": "absent"}],
        )
        assert [(h["namespace"], h["source_uri"]) for h in second["results"]] == served[3:8]
        assert len(second["live"]["sources"]) == 1 and second["live"]["results"] == []
        # The namespaces are part of what the cursor was made with.
        refused = await _post(
            c,
            "knowledge.search",
            org,
            query="harbour",
            search_mode="lexical",
            order="recent",
            namespace_scope="this",
            top_k=3,
            cursor=first["next_cursor"],
        )
        assert refused.status_code == 422, refused.text
        assert refused.json()["detail"]["code"] == "CURSOR_FILTERS_CHANGED"


@pytest.mark.asyncio
async def test_two_live_versions_of_one_date_are_two_positions_and_one_answer(
    control_plane_url: str, ch_client: Any
) -> None:
    """`pair` is written twice with one date and both versions stay live, between a
    newer and an older document, and the result is read in pages of one. The cursor
    after `pair` names its newer version; a cursor that names a position before both
    versions reads `pair` again, and one that names the older version reads past it.
    Fails when the position leaves out the version, so a page that starts between the
    two versions cannot be told from one that starts after both, or when `pair`
    answers on two pages."""
    org = unique_org("order-recent-same-date")

    def fields(cursor: str) -> dict[str, Any]:
        return dict(json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))))

    def cursor(**position: Any) -> str:
        return base64.urlsafe_b64encode(json.dumps(position).encode()).decode().rstrip("=")

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await _write(c, org, [_entry("newest", _day(12)), _entry("old", _day(5))])
        for _ in range(2):
            await _op(c, "knowledge.add", org, **_entry("pair", _day(10)))
        _keep_every_version_live(ch_client, org, "pair")
        pages = await _all_pages(c, org, top_k=1)
        assert [[h["source_uri"] for h in page] for page in pages] == [
            ["newest"],
            ["pair"],
            ["old"],
        ]
        first = await _page(c, org, top_k=1)
        second = await _page(c, org, top_k=1, cursor=first["next_cursor"])
        position = fields(second["next_cursor"])
        versions = sorted(
            int(row[0])
            for row in ch_client.query(
                "SELECT DISTINCT doc_version FROM loom.chunks WHERE org = {org:String}"
                " AND namespace = {ns:String} AND source_uri = 'pair'",
                parameters={"org": org, "ns": NS},
            ).result_rows
        )
        assert len(versions) == 2 and (position["uri"], position["dv"]) == ("pair", versions[1])
        # Before both versions: `pair` is unread and answers.
        before = await _page(c, org, top_k=1, cursor=cursor(**{**position, "dv": versions[1] + 1}))
        assert [h["source_uri"] for h in before["results"]] == ["pair"]
        # At the older version: both are read, and the page holds the next document.
        after = await _page(c, org, top_k=1, cursor=cursor(**{**position, "dv": versions[0]}))
        assert [h["source_uri"] for h in after["results"]] == ["old"]


@pytest.mark.asyncio
async def test_cursor_refusals_carry_their_codes_and_serve_no_first_page(
    control_plane_url: str,
) -> None:
    """Fails when a cursor that cannot be read, one of another version, one made for
    other filters or one sent in relevance order is answered with a page."""
    org = unique_org("order-recent-cursor-refused")

    def cursor(**fields: Any) -> str:
        return base64.urlsafe_b64encode(json.dumps(fields).encode()).decode().rstrip("=")

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await _write(c, org, [_entry(f"vessel-{n}", _day(n + 1)) for n in range(3)])
        first = await _page(c, org, top_k=1)
        good = first["next_cursor"]
        assert good
        position = json.loads(base64.urlsafe_b64decode(good + "=" * (-len(good) % 4)))
        assert set(position) == {"v", "at", "ns", "uri", "dv", "f"}
        versionless = {name: value for name, value in position.items() if name != "dv"}
        scoped = {
            "query": "harbour",
            "search_mode": "lexical",
            "order": "recent",
            "namespace_scope": "this",
            "top_k": 1,
        }
        ranked = {"query": "harbour", "namespace_scope": "this", "top_k": 1, "cursor": good}
        refused = [
            ("CURSOR_INVALID", "Start again", {**scoped, "cursor": "not a cursor"}),
            ("CURSOR_INVALID", "Start again", {**scoped, "cursor": ""}),
            ("CURSOR_INVALID", "Start again", {**scoped, "cursor": "A" * 20000}),
            # A position names a row: its document version is a whole number.
            ("CURSOR_INVALID", "Start again", {**scoped, "cursor": cursor(**versionless)}),
            (
                "CURSOR_INVALID",
                "Start again",
                {**scoped, "cursor": cursor(**{**position, "dv": -1})},
            ),
            (
                "CURSOR_VERSION_UNKNOWN",
                "Start again",
                {**scoped, "cursor": cursor(**{**position, "v": 2})},
            ),
            (
                "CURSOR_FILTERS_CHANGED",
                "Send the filters",
                {**scoped, "tags": ["x"], "cursor": good},
            ),
            (
                "CURSOR_FILTERS_CHANGED",
                "Send the filters",
                {**scoped, "query": "berth", "cursor": good},
            ),
            ("CURSOR_NEEDS_ORDER_RECENT", "Set order", ranked),
        ]
        for code, fix, body in refused:
            r = await _post(c, "knowledge.search", org, **body)
            assert r.status_code == 422, (code, r.text)
            detail = r.json()["detail"]
            assert detail["code"] == code and detail["message"].startswith(fix), detail
        # The cursor itself still reads the next page.
        second = await _page(c, org, top_k=1, cursor=good)
        assert [h["source_uri"] for h in second["results"]] == ["vessel-1"]
        # A position in a namespace the request does not read bounds the page and adds
        # none of that namespace's documents.
        await _op(
            c,
            "knowledge.bulk_add",
            org,
            namespace="annex",
            entries=[_entry("hidden", _day(1))],
            replace=True,
        )
        forged = cursor(**{**position, "ns": "annex", "uri": "hidden"})
        page = await _page(c, org, top_k=5, cursor=forged)
        assert {h["namespace"] for h in page["results"]} == {NS}
        # Relevance order answers no cursor.
        answer = await _op(
            c, "knowledge.search", org, query="harbour", namespace_scope="this", rerank="none"
        )
        assert "next_cursor" not in answer


@pytest.mark.asyncio
async def test_paging_while_documents_are_written_repeats_and_skips_nothing(
    control_plane_url: str,
) -> None:
    """Thirty documents are read in pages of four while a writer adds twelve newer ones.
    Fails when a document is served twice, when one of the thirty, each older than
    every cursor, is never served, or when the pages are out of date order."""
    org = unique_org("order-recent-paging")
    seeded = {f"vessel-{i:02d}": _day(1 + i % 20) for i in range(30)}
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as c:
        await _write(c, org, [_entry(uri, at) for uri, at in seeded.items()])

        async def write_newer() -> None:
            for n in range(12):
                at = f"2024-04-{n + 1:02d}T09:00:00+00:00"
                await _write(c, org, [_entry(f"arrival-{n:02d}", at)])

        _, pages = await asyncio.gather(write_newer(), _all_pages(c, org, top_k=4))
    served = [h["source_uri"] for page in pages for h in page]
    assert len(served) == len(set(served)), served
    assert set(seeded) <= set(served), sorted(set(seeded) - set(served))
    keys = [(_dated(h), h["namespace"], h["source_uri"]) for page in pages for h in page]
    assert keys == sorted(keys, reverse=True), keys
