"""A `search.query` ordered by date lists past its `top_k`: the knowledge section names
the page of its next documents, a version 4 list that holds the `knowledge.search`
cursor beside any refs a reply budget cut; its page serves those refs, then the
documents after the cursor, and says whether the listing changed since the first page."""

from __future__ import annotations

import dataclasses
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth.context import principal_of, set_current_auth
from server.auth.jwt import AuthInfo
from server.core.errors import LimitExceededError
from server.core.read_envelope import Coverage, LegCoverage, ReplyBudget, bind_budget
from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.knowledge.app import parked_reads
from server.knowledge.app.knowledge_search import SearchRequest
from server.knowledge.app.repo_docs import RepoSearchRequest
from server.knowledge.app.source_access import ReadPlan
from server.knowledge.app.source_filter import SourceSelection
from server.knowledge.domain.sources import KnowledgeSource
from server.knowledge.store import source_candidates
from server.memory.api.models_loom_search import SearchInput, SearchOutput
from server.memory.app import search_pages
from server.memory.app.loom_search import fanout, handler, parked, plan
from server.memory.app.search_pages import PAGE_VERSION
from server.memory.domain.search_types import RecentNote
from server.observability import degradations
from server.operations.base import Role
from tests.unit._search_plan import plan_of

ORG, NS = "acme", "team"
LISTED = datetime(2026, 11, 2, 10, 0, tzinfo=UTC)
CURSOR = "cursor-after-page-one"


def _auth(subject: str = "alice") -> AuthInfo:
    return AuthInfo(
        subject=subject,
        org=ORG,
        namespaces=(NS,),
        roles=(Role.VIEWER,),
        is_service_account=False,
    )


@pytest.fixture(autouse=True)
def _caller() -> Any:
    set_current_auth(_auth())
    yield
    set_current_auth(None)


@pytest.fixture
def blobs(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The lists parked, decoded, in place of the async insert."""
    stored: list[dict[str, Any]] = []

    async def store(ch: Any, **row: Any) -> str:
        stored.append({**row, "blob": json.loads(row["content"])})
        return search_pages.page_blob_key(row["content"])

    monkeypatch.setattr(search_pages, "store_page", store)
    monkeypatch.setattr(parked, "get_client", lambda: object())
    return stored


def _note(cursor: str | None = CURSOR, scope: str = "scope-1") -> RecentNote:
    args = {"org": ORG, "namespace": NS, "query": "", "kinds": ["wiki"], "top_k": 3}
    return RecentNote(cursor, scope, LISTED, args)


def _call(**fields: Any) -> SearchInput:
    return SearchInput(org=ORG, namespace=NS, query="", kinds=["wiki"], **fields)


def _document(ref: str, uri: str) -> dict[str, Any]:
    return {
        "ref": ref,
        "source_uri": uri,
        "chunk_idx": 0,
        "content": "the private text of the passage",
        "namespace": NS,
        "similarity": 0.0,
        "matched_by": [],
    }


async def test_a_listing_with_more_documents_names_the_page_of_the_next(
    blobs: list[dict[str, Any]],
) -> None:
    """Fails when a section whose listing continues names no page, the page is not a
    version 4 list holding the cursor, the scope's digest, when page one was read and the
    first call's arguments, or a listing at its end stores a list."""
    knowledge: dict[str, Any] = {"results": [_document("r1", "doc://a")]}
    await parked.continue_listing(_call(reply_chars=4000), knowledge, _note())
    [row] = blobs
    blob = row["blob"]
    assert (blob["v"], blob["op"]) == (parked.PAGE_VERSION_RECENT, "search.query")
    assert (blob["cursor"], blob["scope"], blob["refs"]) == (CURSOR, "scope-1", [])
    assert datetime.fromisoformat(blob["listed_at"]) == LISTED
    assert blob["args"]["kinds"] == ["wiki"] and blob["principal"] == principal_of(_auth())
    assert (row["org"], row["namespace"]) == (ORG, NS)
    cut = knowledge["cut"]
    assert cut["reason"] == "limit"
    assert cut["next"]["op"] == "search.query"
    handle = cut["next"]["arguments"]["page"]
    assert cut["next"]["arguments"] == {
        "page": handle,
        "org": ORG,
        "namespace": NS,
        "query": "",
        "reply_chars": 4000,
    }
    assert search_pages.parse_handle(handle) == (search_pages.page_blob_key(row["content"]), 0)
    # The call it names is one any build validates.
    SearchInput.model_validate(cut["next"]["arguments"])

    ended: dict[str, Any] = {"results": []}
    await parked.continue_listing(_call(), ended, _note(cursor=None))
    assert "cut" not in ended and len(blobs) == 1


def _listing_answer() -> SearchOutput:
    out = SearchOutput.model_validate(
        {
            "memory": {"results": []},
            "knowledge": {
                "results": [_document("r1", "doc://a"), _document("r2", "doc://b")],
                "cut": {"reason": "limit", "next": {"op": "search.query", "arguments": {}}},
            },
            "conversations": {"results": []},
        }
    )
    out._recent = _note()
    return out


async def test_a_cut_of_a_listing_parks_its_dropped_hits_beside_the_cursor(
    blobs: list[dict[str, Any]],
) -> None:
    """Fails when the parker of a listing asked with nothing dropped names a page (the
    answer names its own), or a cut parks the dropped document without the listing's
    cursor, so the reply would name two continuations or skip the hit."""
    answer = _listing_answer()
    call = _call(reply_chars=900)
    with parked.ref_book(), bind_budget(ReplyBudget(900, "call")):
        parked.note("knowledge", "r2", parked.chunk_ref(NS, "doc://b", 0, 4, 6, None))
        park = parked.parker("search.query")(answer, _auth(), call)
        assert await park([], 0) is None
        assert blobs == []
        next_call = await park([{"ref": "r2"}], 1)
    assert next_call is not None
    [row] = blobs
    blob = row["blob"]
    assert blob["v"] == parked.PAGE_VERSION_RECENT and blob["cursor"] == CURSOR
    [ref] = blob["refs"]
    assert (ref["section"], ref["uri"], ref["doc_version"]) == ("knowledge", "doc://b", 4)
    assert "private text" not in json.dumps(blob)
    assert (blob["kept"], blob["kept_chars"]) == (1, 900)


def _scoped(namespaces: tuple[str, ...] = (NS,), **fields: Any) -> SearchRequest:
    input = KnowledgeSearchInput(
        org=ORG, namespace=NS, query="", order="recent", kinds=["wiki"], **fields
    )
    source = KnowledgeSource(
        org=ORG,
        namespace=NS,
        name="team-wiki",
        kind="wiki",
        source_id="s-1",
        access="namespace",
    )
    selection = SourceSelection((source,), ((NS, "source:team-wiki"),), frozenset({NS}))
    return SearchRequest(input, namespaces, (), sources=selection)


def test_the_scope_digest_names_what_a_listing_reads() -> None:
    """Fails when the digest of a listing's scope is not stable, or does not change with
    the namespaces it reads, the sources selected, or the date basis and window."""
    digest = parked_reads.scope_digest(_scoped())
    assert digest == parked_reads.scope_digest(_scoped()) and len(digest) == 32
    others = [
        _scoped(namespaces=(NS, "other")),
        _scoped(date="created"),
        _scoped(since=LISTED),
        SearchRequest(_scoped().input, (NS,), ()),
    ]
    assert digest not in {parked_reads.scope_digest(o) for o in others}


def test_the_change_check_reads_one_row_written_after_the_listing() -> None:
    """Fails when the check's statement does not bound the write time first, so it reads
    partitions written before the listing, or reads more than one row."""
    sql, params = source_candidates.recent_statement(
        ["org = {org:String}"], {"org": ORG}, page_k=1, written_after=LISTED, list_all=True
    )
    prewhere = sql.split("PREWHERE", 1)[1].split("WHERE", 1)[0].strip()
    assert prewhere == "created_at > {written:DateTime} AND ingested_at > {written:DateTime} AND 1"
    assert params["written"] == LISTED and params["page_k"] == 1


def _blob(refs: list[dict[str, Any]], cursor: str | None = CURSOR) -> dict[str, Any]:
    return {
        "v": parked.PAGE_VERSION_RECENT,
        "op": "search.query",
        "principal": principal_of(_auth()),
        "args": _note().args,
        "refs": refs,
        "cursor": cursor,
        "scope": "scope-1",
        "listed_at": LISTED.isoformat(),
    }


class _Listing:
    """The fresh knowledge search a page runs from its cursor, and what it was asked."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, written: bool = False) -> None:
        self.asked: list[tuple[SearchInput, str | None]] = []
        self.searched = 0
        self.request = RepoSearchRequest(_scoped(), None, "", 0.0)

        async def build(
            input: SearchInput, *, cursor: str | None = None, continued: bool = False, **_k: Any
        ) -> Any:
            assert continued, "a page selects what is left of its sources, never refused"
            self.asked.append((input, cursor))
            return SimpleNamespace(knowledge=(self.request, ReadPlan(ORG)))

        async def search(plan_: Any, deadline: Any) -> tuple[dict[str, Any], Coverage]:
            self.searched += 1
            cov = Coverage(complete=True, summary="")
            cov.legs.append(LegCoverage(leg="knowledge", state="searched", hits=1))
            cov.trimmed["no_created_at"] = 2
            section = {"results": [_document("r9", "doc://z")], "next_cursor": "cursor-two"}
            return {"knowledge": section, fanout.SERVED_APPLIED: []}, cov

        async def written_since(request: Any, read: ReadPlan, listed_at: datetime) -> bool:
            assert listed_at == LISTED and read.org == ORG
            return written

        async def serve(section: str, asked: Any, blob: Any, refs: Any) -> Any:
            assert section == "knowledge"
            return (
                [
                    (i, SimpleNamespace(model_dump=lambda r=ref: _document("p", r["uri"])))
                    for i, ref in refs
                ],
                0,
                [],
            )

        async def narrow(org: str, namespaces: list[str]) -> None:
            return None

        monkeypatch.setattr(plan, "build_plan", build)
        monkeypatch.setattr(fanout, "search_sections", search)
        monkeypatch.setattr(parked_reads, "written_since", written_since)
        monkeypatch.setattr(parked_reads, "scope_digest", lambda request: "scope-1")
        monkeypatch.setattr(parked_reads, "served_note", lambda hits: "")
        monkeypatch.setattr(parked, "_serve_section", serve)
        monkeypatch.setattr(parked, "narrow_to", narrow)


def _ref(uri: str) -> dict[str, Any]:
    return {"section": "knowledge", "ns": NS, "uri": uri, "chunk": 0, "doc_version": 1}


async def test_a_page_serves_its_refs_then_the_documents_after_the_cursor(
    monkeypatch: pytest.MonkeyPatch, blobs: list[dict[str, Any]]
) -> None:
    """Fails when a version 4 page leaves out its parked refs, runs the knowledge section
    from another position or for more than the room the refs left in `top_k`, loses the
    next cursor, or counts the refs and the fresh documents otherwise than served."""
    listing = _Listing(monkeypatch)
    page = await parked.search_query_recent_page(
        _call(page="page/x@0"), ("page/x", 0, _blob([_ref("doc://a"), _ref("doc://b")]))
    )
    assert page is not None
    [(leg, cursor)] = listing.asked
    assert cursor == CURSOR and leg.top_k == 1 and leg.sections == ["knowledge"]
    assert leg.kinds == ["wiki"] and not leg.live
    assert [h["source_uri"] for h in page.knowledge["results"]] == ["doc://a", "doc://b", "doc://z"]
    assert page.set_changed is False
    assert page._recent.cursor == "cursor-two" and page._recent.scope == "scope-1"
    assert page._recent.listed_at == LISTED
    assert page.coverage is not None
    [knowledge] = [leg for leg in page.coverage.legs if leg.leg == "knowledge"]
    assert knowledge.hits == 3
    assert page.coverage.trimmed == {"no_created_at": 2}
    # The next page continues from the fresh cursor, still dated from page one.
    [row] = blobs
    assert row["blob"]["cursor"] == "cursor-two" and row["blob"]["listed_at"] == LISTED.isoformat()
    cut = page.knowledge["cut"]
    assert cut.next is not None and cut.next.arguments["page"].startswith("page/")
    assert "set_changed" in page.model_dump(mode="json")


async def test_a_page_whose_refs_fill_top_k_keeps_the_cursor(
    monkeypatch: pytest.MonkeyPatch, blobs: list[dict[str, Any]]
) -> None:
    """Fails when a page whose refs leave no room runs the search anyway, or names a
    next page that does not start at the same cursor."""
    listing = _Listing(monkeypatch)
    refs = [_ref(f"doc://{n}") for n in "abc"]
    page = await parked.search_query_recent_page(_call(), ("page/x", 0, _blob(refs)))
    assert page is not None and listing.searched == 0
    assert len(page.knowledge["results"]) == 3
    [row] = blobs
    assert row["blob"]["cursor"] == CURSOR and row["blob"]["refs"] == []


async def test_a_page_says_when_its_listing_changed(
    monkeypatch: pytest.MonkeyPatch, blobs: list[dict[str, Any]]
) -> None:
    """Fails when a document written since the first page, or a scope that digests
    otherwise, leaves `set_changed` false."""
    _Listing(monkeypatch, written=True)
    page = await parked.search_query_recent_page(_call(), ("page/x", 0, _blob([])))
    assert page is not None and page.set_changed is True
    _Listing(monkeypatch)
    monkeypatch.setattr(parked_reads, "scope_digest", lambda request: "another")
    page = await parked.search_query_recent_page(_call(), ("page/x", 0, _blob([])))
    assert page is not None and page.set_changed is True


async def test_a_version_4_page_is_read_by_its_principal_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when another caller, or a reader of version 3 pages, serves a version 4
    page, or the handler answers one as expired."""
    _Listing(monkeypatch)
    found = ("page/x", 0, _blob([]))
    set_current_auth(_auth("bob"))
    assert await parked.search_query_recent_page(_call(), found) is None
    set_current_auth(_auth())
    assert await parked.serve_page(op="search.query", found=found) is None
    assert parked.PAGE_VERSION_RECENT in handler._PAGE_VERSIONS
    assert {PAGE_VERSION, parked.PAGE_VERSION_REFS} < handler._PAGE_VERSIONS


def test_a_page_of_a_listing_drops_set_changed_when_unknown() -> None:
    """Fails when an answer that could not tell whether its listing changed carries
    `set_changed: null`."""
    assert "set_changed" not in SearchOutput().model_dump(mode="json")
    assert SearchOutput(set_changed=False).model_dump(mode="json")["set_changed"] is False


async def test_a_listing_s_next_call_reads_its_next_documents(
    monkeypatch: pytest.MonkeyPatch, blobs: list[dict[str, Any]]
) -> None:
    """The call a listing with no query word names in `knowledge.cut.next`, sent back as
    it stands. Fails when the search refuses it for naming no word and no filter (the
    filters are the parked call's), or answers anything but the documents after the
    cursor."""
    listing = _Listing(monkeypatch)
    knowledge: dict[str, Any] = {"results": [_document("r1", "doc://a")]}
    await parked.continue_listing(_call(), knowledge, _note())
    stored = {search_pages.page_blob_key(row["content"]): row["blob"] for row in blobs}

    async def read(_ch: Any, org: str, namespace: str, handle: str, **_k: Any) -> Any:
        assert (org, namespace) == (ORG, NS)
        parsed = search_pages.parse_handle(handle)
        return None if parsed is None else (parsed[0], parsed[1], stored[parsed[0]])

    monkeypatch.setattr(search_pages, "read_page", read)
    arguments = knowledge["cut"]["next"]["arguments"]
    assert arguments["query"] == "" and "kinds" not in arguments
    page = await handler.handle_search(SearchInput.model_validate(arguments))
    assert "abstain_code" not in page.model_dump(mode="json")
    assert [h["source_uri"] for h in page.knowledge["results"]] == ["doc://z"]
    [(leg, cursor)] = listing.asked
    assert cursor == CURSOR and leg.kinds == ["wiki"] and leg.query == ""


async def test_a_cut_reply_of_a_listing_names_one_continuation(
    blobs: list[dict[str, Any]],
) -> None:
    """A listing's reply cut to a budget. Fails when the reply keeps the knowledge
    section's `cut` beside the top-level one, which would skip the dropped hit, or the
    top-level `cut.next` does not read a version 4 list holding the dropped hit's ref
    and the listing's cursor."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.reply_budget import HTTP_MEASURE, fit_reply

    op = OPERATIONS_BY_NAME["search.query"]
    assert op.reply_shape is not None
    answer = _listing_answer()
    # Passages long beside the reply's other fields, so the budget keeps one and no more.
    for hit in answer.knowledge["results"]:
        hit["content"] = "harbour pilot " * 200
    payload = answer.model_dump(mode="json")
    chars = len(json.dumps(payload)) - len(json.dumps(payload["knowledge"]["results"][1])) // 2
    call = _call(reply_chars=chars)
    with parked.ref_book(), bind_budget(ReplyBudget(chars, "call")):
        parked.note("knowledge", "r2", parked.chunk_ref(NS, "doc://b", 0, 4, 6, None))
        fitted = await fit_reply(
            payload,
            ReplyBudget(chars, "call"),
            op=op.name,
            args=call.model_dump(mode="json", exclude_unset=True),
            shape=op.reply_shape,
            measure=HTTP_MEASURE,
            park=parked.parker(op.name)(answer, _auth(), call),
            result=answer,
        )
    out = fitted.payload
    assert [h["source_uri"] for h in out["knowledge"]["results"]] == ["doc://a"]
    assert "cut" not in out["knowledge"]
    page = out["cut"]["next"]["arguments"]["page"]
    [row] = blobs
    assert search_pages.parse_handle(page) == (search_pages.page_blob_key(row["content"]), 0)
    assert row["blob"]["v"] == parked.PAGE_VERSION_RECENT and row["blob"]["cursor"] == CURSOR
    assert [ref["uri"] for ref in row["blob"]["refs"]] == ["doc://b"]


async def test_a_copy_written_since_the_first_page_changes_the_listing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A listing whose namespace wrote nothing since its first page, and whose mirror
    took one copy. Fails when only the namespace's own documents are read, so the
    listing reads as unchanged while a copy enters it; when the mirror's read is not
    bounded by the write time or not ended at the first copy the caller is admitted to;
    or when a mirror that could not be read answers unchanged instead of unknown."""
    statements: list[str] = []
    seen: list[tuple[str, int, datetime | None, tuple[tuple[str, str], ...]]] = []
    copies: list[list[object]] = [[object()]]

    class _CH:
        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            statements.append(sql)
            return []

    async def where(query: Any, ch: Any) -> tuple[list[str], dict[str, Any]]:
        return ["org = {org:String}"], {"org": ORG}

    async def collect(
        plan_: Any, query: Any, leg: str, *, limit: int, written_after: Any = None, **_k: Any
    ) -> list[object]:
        seen.append((leg, limit, written_after, query.source_homes))
        return copies[0]

    monkeypatch.setattr(parked_reads, "get_client", _CH)
    monkeypatch.setattr(parked_reads.search, "_where", where)
    monkeypatch.setattr(parked_reads, "collect_leg", collect)
    monkeypatch.setattr(parked_reads, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    request, read = _scoped(), ReadPlan(ORG)
    assert await parked_reads.written_since(request, read, LISTED) is True
    assert seen == [("recent", 1, LISTED, ((NS, "source:team-wiki"),))]
    assert "created_at > {written:DateTime}" in statements[0]
    copies[0] = []
    assert await parked_reads.written_since(request, read, LISTED) is False
    read.failed = True
    with degradations.scoped() as notes:
        assert await parked_reads.written_since(request, read, LISTED) is None
    assert notes == ["search.query: set_changed_unread (mirror_unread)"]


def test_the_mirror_pass_reads_only_copies_written_after_the_listing() -> None:
    """Fails when the mirror pass's statement for the change check reads copies written
    before the listing."""
    sql, params = source_candidates.statement(
        ["org = {org:String}"],
        {"org": ORG},
        leg="recent",
        access_keys=None,
        list_all=True,
        written_after=LISTED,
    )
    prewhere = sql.split("PREWHERE", 1)[1].split("WHERE", 1)[0]
    assert prewhere.strip().startswith("created_at > {written:DateTime}")
    assert params["written"] == LISTED


async def test_a_cut_listing_that_searched_no_documents_parks_a_version_4_list(
    monkeypatch: pytest.MonkeyPatch, blobs: list[dict[str, Any]]
) -> None:
    """A search by date over conversations alone, with an empty query, cut by its budget.
    Fails when the cut parks a version 3 list, which an older build reads by validating
    the first call, refusing its empty query, instead of answering it as expired; or when
    its page reads documents or says whether the listing changed, which it cannot tell."""
    call = SearchInput(
        org=ORG,
        namespace=NS,
        query="",
        contains="ERR_42",
        sections=["conversations"],
        reply_chars=900,
    )
    built = dataclasses.replace(plan_of(call), order="recent")
    note = await handler._listing(call, built, {"conversations": {"results": []}}, LISTED)
    assert (note.cursor, note.scope, note.listed_at) == (None, "", LISTED)
    turns = [{"ref": f"s1:{n}", "msg_id": f"m{n}", "namespace": NS} for n in (1, 2)]
    answer = SearchOutput.model_validate(
        {
            "memory": {"results": []},
            "knowledge": {"results": []},
            "conversations": {"results": turns},
        }
    )
    answer._recent = note
    with parked.ref_book(), bind_budget(ReplyBudget(900, "call")):
        next_call = await parked.parker("search.query")(answer, _auth(), call)([turns[1]], 1)
    assert next_call is not None
    [row] = blobs
    blob = row["blob"]
    assert (blob["v"], blob["cursor"], blob["scope"]) == (parked.PAGE_VERSION_RECENT, None, "")
    assert [ref["item"] for ref in blob["refs"]] == ["s1:2"]

    async def no_plan(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a page of a listing that searched no documents planned a search")

    async def serve(section: str, asked: Any, blob: Any, refs: Any) -> Any:
        assert section == "conversations"
        return [(i, {"ref": ref["item"], "said": "user"}) for i, ref in refs], 0, []

    monkeypatch.setattr(plan, "build_plan", no_plan)
    monkeypatch.setattr(parked, "_serve_section", serve)
    page = await parked.search_query_recent_page(_call(), ("page/x", 0, blob))
    assert page is not None and page.set_changed is None
    assert [t["ref"] for t in page.conversations["results"]] == ["s1:2"]
    assert "cut" not in page.knowledge and blobs == [row]


async def test_a_page_reads_in_the_order_its_first_call_was_served_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A first call with no word and no filter, which an older build served by relevance.
    Fails when its memory page, its page of parked documents, or a later page of a listing
    runs the order rule again and refuses it midway, or reads in another order."""
    asked = SearchInput(org=ORG, namespace=NS, query="?")
    refs_page = parked._knowledge_input(asked, {"v": parked.PAGE_VERSION_REFS})
    assert refs_page.order == "relevance"
    listing = parked._knowledge_input(_call(), {"v": parked.PAGE_VERSION_RECENT})
    assert listing.order == "recent"

    class _Stop(Exception):
        pass

    served: list[Any] = []

    async def read(op: str, org: str, namespace: str, handle: str) -> Any:
        return ("page/x", 0, {"v": PAGE_VERSION})

    async def build(input: SearchInput, **kw: Any) -> Any:
        served.append(kw["served"])
        raise _Stop

    monkeypatch.setattr(parked, "read_page", read)
    monkeypatch.setattr(handler, "build_plan", build)
    with pytest.raises(_Stop):
        await handler.handle_search(asked.model_copy(update={"page": "page/x@0"}))
    assert served == [plan.ServedOrder("relevance", None, True)]


async def test_a_later_page_of_a_listing_is_not_refused_by_a_lowered_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both limits lowered between two pages of a listing. Fails when the page is refused
    naming fields its call never sent, refuses a source gone since, or is served in
    another order than by date; or when the same call as a first call is served."""
    from server.knowledge.app import knowledge_search
    from server.observability import capture_consent
    from server.settings import settings

    resolved: list[bool] = []

    async def fan_out(org: str, namespace: str, scope: str) -> tuple[list[str], list[str]]:
        return [namespace], []

    async def nothing(*_a: Any, **_k: Any) -> Any:
        return None

    async def resolve(input: Any, *, refuse: bool = True) -> knowledge_search.SearchScope:
        resolved.append(refuse)
        return knowledge_search.SearchScope((NS,), ())

    async def prepare(input: Any, _repo: str, _scope: Any) -> tuple[str, ReadPlan]:
        return "scope", ReadPlan(input.org)

    monkeypatch.setattr(settings, "search_top_k_max", 10)
    monkeypatch.setattr(settings, "search_sources_max", 1)
    monkeypatch.setattr("server.auth.fanout.namespaces_to_search", fan_out)
    monkeypatch.setattr(plan, "repo_namespace_in_scope", lambda org: nothing())
    monkeypatch.setattr(knowledge_search, "resolve_scope", resolve)
    monkeypatch.setattr(plan, "_prepare_knowledge", prepare)
    monkeypatch.setattr(capture_consent, "narrow_to", nothing)
    leg = SearchInput(
        org=ORG, namespace=NS, query="", top_k=50, kinds=["wiki", "drive"], sections=["knowledge"]
    )
    built = await plan.build_plan(leg, cursor=CURSOR, continued=True)
    assert (built.order, built.order_applied, resolved) == ("recent", None, [False])
    with pytest.raises(LimitExceededError):
        await plan.build_plan(leg)
