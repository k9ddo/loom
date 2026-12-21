"""memory.search page handles: the ranked tail, parked once."""

from __future__ import annotations

import json
from typing import Any

import pytest

from server.memory.api.models_search import _MemorySearchHit
from server.memory.app import search_pages as sp
from server.memory.app.search import guidance
from server.memory.store.rows import IdentityKey
from tests.unit._memory_search_pkg import patch_handler_name


def _hit(key: str, rank: float, ns: str = "ns", session: str = "") -> _MemorySearchHit:
    hit = _MemorySearchHit(
        memory_key=key,
        memory_type="semantic",
        content_excerpt=f"about {key}",
        distance=1 - rank,
        similarity=rank,
        rank_score=rank,
        namespace=ns,
        session_id=session,
        version=7,
    )
    hit._row_identity = ("writer", "user", session or "-")
    return hit


@pytest.fixture(autouse=True)
def _current_heads(monkeypatch: pytest.MonkeyPatch) -> None:
    async def heads(keys: list[IdentityKey]) -> dict[IdentityKey, dict[str, Any]]:
        return {key: {"version": 7, "status": "active"} for key in keys}

    monkeypatch.setattr(guidance, "guidance_heads", heads)


def _encode(top_k: int, candidates_total: int, tail: list[_MemorySearchHit], **lists: Any) -> str:
    lists = {"namespaces_searched": ["n"], "namespaces_skipped": [], **lists}
    return sp.encode_page(
        query="q", top_k=top_k, candidates_total=candidates_total, tail=tail, **lists
    )


def test_split_tail_counts_distinct_keys_and_ranks_the_remainder() -> None:
    pool = [_hit("a", 0.9), _hit("b", 0.8), _hit("a", 0.7), _hit("c", 0.6), _hit("d", 0.95)]
    final = [_hit("d", 0.95), _hit("a", 0.9)]
    total, tail = sp.split_tail(pool, final)
    assert total == 4  # a, b, c, d — the duplicate a is one memory
    assert [h.memory_key for h in tail] == ["b", "c"]  # best rank first, served keys gone


def test_split_tail_keeps_the_rows_one_key_holds_in_other_sessions() -> None:
    pool = [_hit("a", 0.9, session="s1"), _hit("a", 0.8, session="s2")]
    total, tail = sp.split_tail(pool, [_hit("a", 0.9, session="s1")])
    assert total == 2 and [h.session_id for h in tail] == ["s2"]


def test_split_tail_counts_a_served_hit_the_pool_never_held() -> None:
    # A recency prepend or an anchor hit can reach the block from outside the pool.
    total, tail = sp.split_tail([_hit("a", 0.9)], [_hit("a", 0.9), _hit("z", 0.1)])
    assert total == 2 and tail == []


def test_encode_page_and_handles_round_trip() -> None:
    content = _encode(2, 7, [_hit("b", 0.8), _hit("c", 0.6)])
    payload = json.loads(content)
    assert payload["v"] == sp.PAGE_VERSION and payload["candidates_total"] == 7
    assert [h["memory_key"] for h in payload["hits"]] == ["b", "c"]
    key = sp.page_blob_key(content)
    assert key.startswith("page/") and len(key) == len("page/") + 20
    assert sp.parse_handle(sp.make_handle(key, 4)) == (key, 4)
    assert sp.parse_handle("blob/abc") is None
    assert sp.parse_handle("page/@3") is None
    assert sp.parse_handle("page/abc@x") is None
    assert sp.parse_handle("") is None


class _CH:
    def __init__(self, blob: str | None = None) -> None:
        self.blob = blob
        self.inserts: list[tuple[str, list[dict[str, Any]]]] = []
        self.queries: list[tuple[str, dict[str, Any]]] = []

    async def insert(
        self, table: str, rows: list[dict[str, Any]], settings: dict[str, Any] | None = None
    ) -> None:
        self.inserts.append((table, rows))
        self.settings = settings

    async def query_one(self, sql: str, params: dict[str, Any] | None = None):
        self.queries.append((sql, params or {}))
        return {"content": self.blob} if self.blob is not None else None


@pytest.mark.asyncio
async def test_store_page_writes_a_namespace_scoped_json_blob_with_a_ttl() -> None:
    ch = _CH()
    content = _encode(2, 3, [_hit("b", 0.8)])
    key = await sp.store_page(
        ch,
        org="o",
        namespace="n",
        agent="*",
        user_id="-",
        session_id="-",
        run_id="-",
        content=content,
        ttl_s=60,
    )
    table, rows = ch.inserts[0]
    row = rows[0]
    assert table == "loom.context_blobs" and row["blob_key"] == key
    assert (
        row["content_type"] == "application/json" and row["org"] == "o" and row["namespace"] == "n"
    )
    assert (row["expires_at"] - row["created_at"]).total_seconds() == 60
    # The park is fire-and-forget; the key is known before the row lands.
    assert ch.settings == sp.PARK_INSERT_SETTINGS == {"async_insert": 1, "wait_for_async_insert": 0}
    # Content-addressed: the same tail parks under the same key.
    assert (
        await sp.store_page(
            ch,
            org="o",
            namespace="n",
            agent="*",
            user_id="-",
            session_id="-",
            run_id="-",
            content=content,
        )
        == key
    )


@pytest.mark.asyncio
async def test_a_page_is_kept_for_the_page_ttl_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """A page parked with no `ttl_s` is kept for `search_page_ttl_s`, read on the call."""
    from server.settings import settings

    monkeypatch.setattr(settings, "search_page_ttl_s", 90)
    ch = _CH()
    await sp.store_page(
        ch,
        org="o",
        namespace="n",
        agent="*",
        user_id="-",
        session_id="-",
        run_id="-",
        content=_encode(1, 2, [_hit("b", 0.8)]),
    )
    row = ch.inserts[0][1][0]
    assert (row["expires_at"] - row["created_at"]).total_seconds() == 90
    assert row["summary"] == "memory.search ranked tail"


@pytest.mark.asyncio
async def test_load_page_reads_by_namespace_and_rejects_foreign_shapes() -> None:
    good = _encode(1, 2, [_hit("b", 0.8)])
    ch = _CH(good)
    payload = await sp.load_page(
        ch, org="o", namespace="n", blob_key="page/x", version=sp.PAGE_VERSION, op="memory.search"
    )
    assert payload and payload["candidates_total"] == 2
    sql, params = ch.queries[0]
    assert "expires_at > now()" in sql and params == {"org": "o", "ns": "n", "key": "page/x"}
    assert (
        await sp.load_page(
            _CH(None),
            org="o",
            namespace="n",
            blob_key="page/x",
            version=sp.PAGE_VERSION,
            op="memory.search",
        )
        is None
    )
    assert (
        await sp.load_page(
            _CH("not json"),
            org="o",
            namespace="n",
            blob_key="page/x",
            version=sp.PAGE_VERSION,
            op="memory.search",
        )
        is None
    )
    assert (
        await sp.load_page(
            _CH(json.dumps({"v": 99})),
            org="o",
            namespace="n",
            blob_key="page/x",
            version=sp.PAGE_VERSION,
            op="memory.search",
        )
        is None
    )


@pytest.mark.asyncio
async def test_previous_build_cannot_load_a_parked_governed_definition(monkeypatch) -> None:
    hit = _hit("definition/mrr", 0.9).model_copy(update={"governed": True})
    content = _encode(1, 2, [hit])
    current = await sp.load_page(
        _CH(content),
        org="o",
        namespace="n",
        blob_key="page/x",
        version=sp.PAGE_VERSION,
        op="memory.search",
    )
    assert current and current["hits"][0]["governed"] is True

    # The previous reader has the same loader and accepts only its format version.
    monkeypatch.setattr(sp, "PAGE_VERSION", 1)
    assert (
        await sp.load_page(
            _CH(content),
            org="o",
            namespace="n",
            blob_key="page/x",
            version=sp.PAGE_VERSION,
            op="memory.search",
        )
        is None
    )


@pytest.mark.asyncio
async def test_previous_page_format_expires_through_the_search_handler(monkeypatch) -> None:
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    legacy = json.loads(_encode(1, 2, [_hit("b", 0.8, ns="n")]))
    legacy["v"] = 1
    legacy["hits"][0].pop("governed", None)
    content = json.dumps(legacy)
    _callers_namespaces(monkeypatch, ["n"])
    patch_handler_name(monkeypatch, "get_client", lambda: _CH(content))
    result = await h.handle_memory_search(
        MemorySearchInput(
            org="o",
            namespace="n",
            agent="*",
            query="q",
            top_k=1,
            page=sp.make_handle(sp.page_blob_key(content), 0),
        )
    )
    assert result.results == [] and result.abstain and result.abstain_code == "page_expired"


@pytest.mark.asyncio
async def test_serve_parked_page_slices_and_hands_back_the_next_handle(monkeypatch) -> None:
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    tail = [_hit("b", 0.8, ns="n"), _hit("c", 0.6, ns="n"), _hit("d", 0.5, ns="n")]
    _callers_namespaces(monkeypatch, ["work", "home"])
    content = _encode(2, 5, tail, namespaces_searched=["n", "work"], namespaces_skipped=["home"])
    key = sp.page_blob_key(content)
    ch = _CH(content)
    patch_handler_name(monkeypatch, "get_client", lambda: ch)

    inp = MemorySearchInput(
        org="o", namespace="n", agent="*", query="q", top_k=2, page=sp.make_handle(key, 0)
    )
    out = await h.handle_memory_search(inp)
    assert [r.memory_key for r in out.results] == ["b", "c"]
    assert out.candidates_total == 5 and out.page_offset == 0
    assert out.next_page == sp.make_handle(key, 2) and out.abstain is False
    # Every page says what the first call read and what the cap left out.
    assert out.namespaces_searched == ["n", "work"] and out.namespaces_skipped == ["home"]
    # The blob reader does no new retrieval. Guidance reads the exact authorized heads.
    assert len(ch.queries) == 1 and ch.inserts == []

    out2 = await h.handle_memory_search(inp.model_copy(update={"page": out.next_page}))
    assert (
        [r.memory_key for r in out2.results] == ["d"]
        and out2.next_page == ""
        and out2.page_offset == 2
    )
    assert out2.namespaces_skipped == ["home"]

    # Unknown / expired handle: an empty, clearly labelled page — not a 500.
    gone = await h.handle_memory_search(
        inp.model_copy(update={"page": "page/deadbeefdeadbeefdead@0"})
    )
    ch.blob = None
    gone = await h.handle_memory_search(
        inp.model_copy(update={"page": "page/deadbeefdeadbeefdead@0"})
    )
    assert gone.results == [] and gone.abstain and gone.abstain_code == "page_expired"
    bad = await h.handle_memory_search(inp.model_copy(update={"page": "nonsense"}))
    assert bad.abstain_code == "page_expired"


@pytest.mark.asyncio
async def test_a_page_shapes_its_rows_by_the_tags_parked_with_them(monkeypatch) -> None:
    """A parked row keeps the tags its leg read: the page that serves it applies `bodies`
    and `short_summaries` as the first page did, and serves its rows in their parked rank
    order, `kinds_first` or not."""
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    summary, lesson, plain = (
        _hit("pr/1", 0.8, ns="n"),
        _hit("fp", 0.6, ns="n"),
        _hit("x", 0.5, ns="n"),
    )
    summary.content_excerpt = "PR#1: " + "changes " * 100
    summary._row_tags, lesson._row_tags = ("kind:summary",), ("kind:false_positive",)
    plain.content_excerpt, plain._row_tags = "words " * 100, ()
    content = _encode(3, 3, [summary, lesson, plain])
    assert sp.unparked(json.loads(content)["hits"][0])._row_tags == ("kind:summary",)
    ch = _CH(content)
    patch_handler_name(monkeypatch, "get_client", lambda: ch)
    handle = sp.make_handle(sp.page_blob_key(content), 0)
    base = {"org": "o", "namespace": "n", "agent": "*", "query": "q", "top_k": 3, "page": handle}

    out = await h.handle_memory_search(
        MemorySearchInput(
            **base, bodies="full", short_summaries=True, kinds_first=["false_positive"]
        )
    )
    assert [r.memory_key for r in out.results] == ["pr/1", "fp", "x"]
    assert out.results[0].body_truncated is True and len(out.results[0].content_excerpt) <= 200
    assert out.results[2].content_excerpt == plain.content_excerpt  # `full` keeps it whole
    excerpt = await h.handle_memory_search(MemorySearchInput(**base, bodies="excerpt"))
    assert [len(r.content_excerpt) <= 200 for r in excerpt.results] == [True, True, True]


def test_the_previous_build_reads_a_row_parked_with_its_tags() -> None:
    """The previous build pops the extras it knows and validates the rest, `row_tags`
    among them: the hit model ignores a field it does not declare."""
    hit = _hit("pr/1", 0.8, ns="n")
    hit._row_tags = ("kind:summary",)
    row = json.loads(_encode(1, 1, [hit]))["hits"][0]
    assert row["row_tags"] == ["kind:summary"]
    for known in ("row_identity", "row_chunk", "row_version", "chunk_typed"):
        row.pop(known, None)
    assert _MemorySearchHit.model_validate(row).memory_key == "pr/1"


async def _serve_page(monkeypatch: pytest.MonkeyPatch, content: str, **fields: Any) -> Any:
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    patch_handler_name(monkeypatch, "get_client", lambda: _CH(content))
    handle = sp.make_handle(sp.page_blob_key(content), 0)
    base = {"org": "o", "namespace": "n", "agent": "*", "query": "q", "page": handle}
    return await h.handle_memory_search(MemorySearchInput(**base, **fields))


@pytest.mark.asyncio
async def test_a_row_parked_without_its_tags_keeps_its_stored_excerpt(monkeypatch) -> None:
    """The previous build parks no tags: a constraint it parked cannot be told from any
    other row, so `excerpt` leaves the stored excerpt as it is. A chunk or a digest, which
    no leg stamps tags on, is clipped as on the first page, and `none` blanks every row."""
    constraint, plain = _hit("c", 0.8, ns="n"), _hit("x", 0.5, ns="n")
    chunk, digest = _hit("chunk:s1:0", 0.4, ns="n"), _hit("digest/1", 0.3, ns="n")
    chunk.source, digest.source = "chunk", "summary"
    rows = [constraint, plain, chunk, digest]
    for row in rows:
        row.content_excerpt = "never " * 100
    constraint._row_tags, plain._row_tags = ("constraint",), ()
    page = json.loads(_encode(4, 4, rows))
    page["hits"][0].pop("row_tags")
    content = json.dumps(page)
    out = await _serve_page(monkeypatch, content, top_k=4, bodies="excerpt")
    kept = [r.content_excerpt == "never " * 100 for r in out.results]
    assert kept == [True, False, False, False]
    blank = await _serve_page(monkeypatch, content, top_k=4, bodies="none")
    assert [r.content_excerpt for r in blank.results] == ["", "", "", ""]


@pytest.mark.asyncio
async def test_a_decision_or_constraint_parked_with_its_tags_is_served_whole(monkeypatch) -> None:
    """Under `excerpt` a page serves a decision and a constraint parked with their tags as
    stored, as the first page does, and clips a plain row parked with its tags."""
    decision, constraint = _hit("d", 0.8, ns="n"), _hit("c", 0.7, ns="n")
    plain = _hit("x", 0.5, ns="n")
    rows = [decision, constraint, plain]
    for row in rows:
        row.content_excerpt = "never " * 100
    decision._row_tags, constraint._row_tags, plain._row_tags = ("decision",), ("constraint",), ()
    out = await _serve_page(monkeypatch, _encode(3, 3, rows), top_k=3, bodies="excerpt")
    assert [r.memory_key for r in out.results] == ["d", "c", "x"]
    assert [r.content_excerpt == "never " * 100 for r in out.results] == [True, True, False]


def _callers_namespaces(monkeypatch: pytest.MonkeyPatch, mine: list[str]) -> list[str]:
    """A caller whose fan-out is `mine` now; returns the orgs each read of it
    was made for."""
    import server.auth.fanout as fanout

    reads: list[str] = []

    async def _mine(org: str, *_: object) -> fanout.Fanout:
        reads.append(org)
        return fanout.Fanout(org=org, namespaces=tuple(mine), cap=32)

    monkeypatch.setattr(fanout, "resolve_fanout", _mine)
    return reads


@pytest.mark.asyncio
async def test_a_parked_page_drops_hits_the_caller_can_no_longer_read(monkeypatch) -> None:
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    tail = [_hit("b", 0.8, ns="n"), _hit("c", 0.7, ns="team"), _hit("d", 0.6, ns="home")]
    content = _encode(
        3,
        6,
        tail,
        first_page=[
            _hit("first", 1, ns="n"),
            _hit("revoked", 1, ns="team"),
            _hit("home", 1, ns="home"),
        ],
        namespaces_searched=["n", "team", "home"],
        namespaces_skipped=["team", "far"],
    )
    key = sp.page_blob_key(content)
    patch_handler_name(monkeypatch, "get_client", lambda: _CH(content))
    reads = _callers_namespaces(monkeypatch, ["n", "home"])
    page = MemorySearchInput(
        org="o", namespace="n", agent="*", query="q", top_k=3, page=sp.make_handle(key, 0)
    )
    out = await h.handle_memory_search(page)
    assert [(r.memory_key, r.namespace) for r in out.results] == [("b", "n"), ("d", "home")]
    assert out.candidates_total == 4
    assert out.namespaces_searched == ["n", "home"]
    assert out.namespaces_skipped == [], "neither a lost namespace nor one never readable"
    assert reads == ["o"], "one read of the caller's namespaces per page, however many"


@pytest.mark.asyncio
async def test_a_page_reads_on_past_withheld_hits(monkeypatch) -> None:
    """A page whose rows all came from a namespace the caller lost is not the
    end of the list: the page slices on until it has readable hits."""
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    tail = [_hit("a", 0.9, ns="team"), _hit("b", 0.8, ns="team"), _hit("c", 0.7, ns="n")]
    tail += [_hit("d", 0.6, ns="n")]
    content = _encode(2, 4, tail)
    key = sp.page_blob_key(content)
    patch_handler_name(monkeypatch, "get_client", lambda: _CH(content))
    _callers_namespaces(monkeypatch, ["n"])
    page = MemorySearchInput(
        org="o", namespace="n", agent="*", query="q", top_k=1, page=sp.make_handle(key, 0)
    )
    out = await h.handle_memory_search(page)
    assert [r.memory_key for r in out.results] == ["c"] and not out.abstain
    assert out.next_page == sp.make_handle(key, 3)
    last = await h.handle_memory_search(page.model_copy(update={"page": out.next_page}))
    assert [r.memory_key for r in last.results] == ["d"] and last.next_page == ""


@pytest.mark.asyncio
async def test_a_page_of_the_addressed_namespace_alone_reads_no_fan_out(monkeypatch) -> None:
    """A `this` search's page names only the namespace the transport just
    authorized: serving it reads no grants, so a failing lookup cannot fail it."""
    import server.auth.fanout as fanout
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    content = _encode(1, 2, [_hit("b", 0.8, ns="n"), _hit("c", 0.7, ns="n")])
    key = sp.page_blob_key(content)
    patch_handler_name(monkeypatch, "get_client", lambda: _CH(content))

    async def _down(org: str, *_: object) -> fanout.Fanout:
        raise AssertionError("no fan-out read for an addressed-only page")

    monkeypatch.setattr(fanout, "resolve_fanout", _down)
    page = MemorySearchInput(
        org="o", namespace="n", agent="*", query="q", top_k=2, page=sp.make_handle(key, 0)
    )
    out = await h.handle_memory_search(page)
    assert [r.memory_key for r in out.results] == ["b", "c"]


@pytest.mark.asyncio
async def test_a_page_whose_fan_out_cannot_be_read_serves_the_addressed_namespace(
    monkeypatch,
) -> None:
    """Fails closed: this page serves the addressed namespace's hits only, and
    later pages carry on past the withheld ones."""
    import server.auth.fanout as fanout
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    content = _encode(1, 2, [_hit("b", 0.8, ns="n"), _hit("c", 0.7, ns="team")])
    key = sp.page_blob_key(content)
    patch_handler_name(monkeypatch, "get_client", lambda: _CH(content))

    async def _down(org: str, *_: object) -> fanout.Fanout:
        raise RuntimeError("grants unreadable")

    monkeypatch.setattr(fanout, "resolve_fanout", _down)
    page = MemorySearchInput(
        org="o", namespace="n", agent="*", query="q", top_k=2, page=sp.make_handle(key, 0)
    )
    out = await h.handle_memory_search(page)
    assert [r.memory_key for r in out.results] == ["b"]


@pytest.mark.asyncio
@pytest.mark.parametrize("stored_user", ["user", "other", None])
async def test_narrowed_continuation_keeps_chunks_only_under_the_original_scope(
    monkeypatch, stored_user
):
    from server.identity.domain.read_scope import READ_SCOPE_KEY, ReadFilters
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h
    from server.memory.app.search import output

    chunk = _hit("chunk", 0.9, ns="n")
    chunk.source = "chunk"
    chunk._row_identity = None
    fact = _hit("fact", 0.8, ns="n")
    unbound_fact = _hit("unbound", 0.7, ns="n")
    unbound_fact._row_identity = None
    scope = ReadFilters("own_user", "user", None)
    monkeypatch.setattr(output, "request_scope", lambda: scope)
    monkeypatch.setattr(guidance, "request_scope", lambda: scope)
    if stored_user is not None:
        monkeypatch.setattr(sp, "request_scope", lambda: ReadFilters("own_user", stored_user, None))
    payload = json.loads(_encode(3, 3, [chunk, fact, unbound_fact]))
    if stored_user is None:
        payload.pop(READ_SCOPE_KEY)
    content = json.dumps(payload)
    _callers_namespaces(monkeypatch, ["n"])
    patch_handler_name(monkeypatch, "get_client", lambda: _CH(content))
    result = await h.handle_memory_search(
        MemorySearchInput(
            org="o",
            namespace="n",
            query="q",
            top_k=3,
            page=sp.make_handle(sp.page_blob_key(content), 0),
        )
    )

    expected = ["chunk", "fact"] if stored_user == "user" else ["fact"]
    assert [hit.memory_key for hit in result.results] == expected
    assert result.candidates_total == len(expected)


async def test_a_page_of_a_degraded_search_names_the_rankings_notes(monkeypatch) -> None:
    """The parked tail is what the first call's fallbacks left: each page, served in its own
    request, names them; a search that noted nothing parks no key."""
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h
    from server.observability import degradations

    assert "degraded" not in json.loads(_encode(1, 2, [_hit("b", 0.8, ns="n")]))
    note = "memory.search: lexical_leg_dropped (DatabaseError)"
    content = _encode(1, 2, [_hit("b", 0.8, ns="n")], degraded=[note])
    _callers_namespaces(monkeypatch, ["n"])
    patch_handler_name(monkeypatch, "get_client", lambda: _CH(content))
    degradations.begin()  # another request
    out = await h.handle_memory_search(
        MemorySearchInput(
            org="o",
            namespace="n",
            agent="*",
            query="q",
            top_k=1,
            page=sp.make_handle(sp.page_blob_key(content), 0),
        )
    )
    assert [r.memory_key for r in out.results] == ["b"]
    assert out.degraded == [note]


def test_a_page_without_the_filter_has_no_reviewed_only_key() -> None:
    """A page of a search that did not filter stays byte-equal: the key is written only
    under `reviewed_only`, where every later page reads it."""
    tail = [_hit("b", 0.8, ns="n")]
    plain = json.loads(_encode(1, 2, tail))
    assert "reviewed_only" not in plain and plain["v"] == sp.PAGE_VERSION
    filtered = json.loads(_encode(1, 2, tail, reviewed_only=True))
    assert filtered["reviewed_only"] is True and filtered["v"] == sp.PAGE_VERSION
    # The stamp of the check is not parked: a later page checks each row again.
    tail[0]._reviewed = True
    assert "_reviewed" not in json.dumps(json.loads(_encode(1, 2, tail, reviewed_only=True)))
    assert sp.unparked(filtered["hits"][0])._reviewed is False


def test_stage_not_parked() -> None:
    hit = _hit("k", 0.9)
    hit.said_by, hit.stage = "assistant", "undecided"
    parked = sp.parked_row(hit)
    assert "said_by" not in parked and "stage" not in parked
    # a page reads them again from the tags and heads, as the first page did
    back = sp.unparked(parked)
    assert back is not None and (back.said_by, back.stage) == ("", "")


# ------------------------------------------------------------------ the reply budget's parker


class _Blobs(_CH):
    """A store that serves each page it was given by its key."""

    def __init__(self) -> None:
        super().__init__()
        self.by_key: dict[str, str] = {}

    async def insert(
        self, table: str, rows: list[dict[str, Any]], settings: dict[str, Any] | None = None
    ) -> None:
        await super().insert(table, rows, settings)
        self.by_key.update({row["blob_key"]: row["content"] for row in rows})

    async def query_one(self, sql: str, params: dict[str, Any] | None = None):
        self.queries.append((sql, params or {}))
        content = self.by_key.get((params or {}).get("key", ""))
        return {"content": content} if content is not None else None


def _cut_answer(*keys: str, ns: str = "n") -> Any:
    from server.memory.api.models_search import MemorySearchOutput

    hits = [_hit(key, 1 - i / 10, ns=ns) for i, key in enumerate(keys)]
    for hit in hits:
        hit._row_version = 7
    return MemorySearchOutput(
        results=hits,
        candidates_total=len(hits),
        namespaces_searched=[ns],
        embedding_model="m",
    )


async def _park(monkeypatch, out: Any, kept: int, **fields: Any) -> tuple[Any, _Blobs]:
    from server.memory.api.models_search import MemorySearchInput
    from server.transport.reply_budget import PARKERS

    store = _Blobs()
    monkeypatch.setattr(sp, "get_client", lambda: store)
    patch_handler_name(monkeypatch, "get_client", lambda: store)
    call = {"org": "o", "namespace": "n", "agent": "*", "query": "q", **fields}
    park = PARKERS["memory.search"](out, None, MemorySearchInput(**call))
    dropped = [hit.model_dump() for hit in out.results[kept:]]
    return await park(dropped, kept), store


@pytest.mark.asyncio
async def test_a_budget_cut_parks_the_dropped_hits_with_what_a_page_checks(monkeypatch) -> None:
    out = _cut_answer("a", "b", "c", "d")
    call, store = await _park(monkeypatch, out, 1, top_k=4, reply_chars=900)
    assert call.op == "memory.search" and call.arguments["page"].endswith("@0")
    assert {k: call.arguments[k] for k in ("query", "top_k", "reply_chars")} == {
        "query": "q",
        "top_k": 4,
        "reply_chars": 900,
    }
    page = json.loads(store.inserts[0][1][0]["content"])
    assert page["v"] == sp.PAGE_VERSION and page["top_k"] == 4
    assert [hit["memory_key"] for hit in page["hits"]] == ["b", "c", "d"]
    assert {(tuple(hit["row_identity"]), hit["row_version"]) for hit in page["hits"]} == {
        (("writer", "user", "-"), 7)
    }
    assert page["first_page_scope"] == [
        {"namespace": "n", "row_identity": ["writer", "user", "-"], "source": out.results[0].source}
    ]
    assert "reviewed_only" not in page and page["tag_filter"] is None


@pytest.mark.asyncio
async def test_the_parked_hits_are_served_through_the_cut_next(monkeypatch) -> None:
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    _callers_namespaces(monkeypatch, ["n"])
    call, store = await _park(monkeypatch, _cut_answer("a", "b", "c", "d"), 2, top_k=4)
    out = await h.handle_memory_search(MemorySearchInput(**call.arguments))
    assert [hit.memory_key for hit in out.results] == ["c", "d"]
    assert out.next_page == "" and out._page_filters == (False, None, None)
    assert len(store.inserts) == 1, "a page runs no search and parks nothing of its own"


@pytest.mark.asyncio
async def test_a_parked_hit_the_caller_can_no_longer_read_is_withheld(monkeypatch) -> None:
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search as h

    out = _cut_answer("a", "b", "c")
    out.results[2].namespace = "team"
    call, _ = await _park(monkeypatch, out, 1, top_k=3)
    _callers_namespaces(monkeypatch, ["n"])
    page = await h.handle_memory_search(MemorySearchInput(**call.arguments))
    assert [hit.memory_key for hit in page.results] == ["b"]
    assert page.candidates_total == 2


@pytest.mark.asyncio
async def test_a_cut_with_no_top_k_parks_the_default(monkeypatch) -> None:
    from server.memory.api.models_search import MemorySearchInput

    call, store = await _park(monkeypatch, _cut_answer("a", "b"), 1)
    page = json.loads(store.inserts[0][1][0]["content"])
    assert page["top_k"] == MemorySearchInput.model_fields["top_k"].default
    assert "top_k" not in call.arguments


@pytest.mark.asyncio
async def test_a_page_cut_again_parks_under_the_page_filters(monkeypatch) -> None:
    """The call a `next` makes need not send the filters: a page's own decide, so every
    page of a reviewed-only search checks its rows' reviews again."""
    out = _cut_answer("a", "b", "c")
    window = ["2026-01-01T00:00:00", None]
    out._page_filters = (True, window, [["kind:adr"], "exact_any", []])
    _, store = await _park(monkeypatch, out, 1, top_k=3, page="page/0123456789abcdef0123@0")
    page = json.loads(store.inserts[0][1][0]["content"])
    assert page["reviewed_only"] is True and page["date_window"] == window
    assert page["tag_filter"] == [["kind:adr"], "exact_any", []]


@pytest.mark.asyncio
async def test_a_searched_answer_parks_under_its_own_filters_and_notes(monkeypatch) -> None:
    from server.observability import degradations

    degradations.begin()
    degradations.partial("memory.search", "lexical_leg_dropped", "timeout")
    _, store = await _park(
        monkeypatch, _cut_answer("a", "b"), 1, reviewed_only=True, since="2026-01-01T00:00:00Z"
    )
    page = json.loads(store.inserts[0][1][0]["content"])
    assert page["reviewed_only"] is True and page["date_window"][0].startswith("2026-01-01")
    assert any("lexical_leg_dropped" in note for note in page["degraded"])


@pytest.mark.asyncio
async def test_the_parker_names_no_page_when_it_cannot_serve_one(monkeypatch) -> None:
    out = _cut_answer("a", "b", "c")
    nothing, store = await _park(monkeypatch, out, 3)
    assert nothing is None, "nothing dropped: the answer's own next_page names the rest"
    past, _ = await _park(monkeypatch, out, 1, known_as_of="2026-01-01T00:00:00Z")
    assert past is None, "a page read today cannot serve an answer at another time"
    assert store.inserts == []


def test_the_reply_keeps_every_hit_in_order_over_http_and_mcp() -> None:
    """The parker reads the answer's hits by the kept count: both transports' replies hold
    them all, in the answer's order."""
    from server.transport.lean_results import mcp_op_result

    out = _cut_answer("a", "b", "c")
    body = out.model_dump(mode="json")
    lean = mcp_op_result("memory.search", body, {"query": "q"}, None)
    for reply in (body, lean):
        assert [hit["memory_key"] for hit in reply["results"]] == ["a", "b", "c"]
