"""Parked reference lists: the hits a reply budget cut from a relevance search
(`search.query`, `knowledge.search`), kept by reference and served on a later page.

A cut reply's continuation names a page, `page/<sha>@<offset>`, of one parked list: a
version 3 blob in `loom.context_blobs` under the request's org, namespace and identity
(`search_pages.store_page`), bound to the digest of who asked (`principal_of`). A
knowledge, conversation or tracker ref holds the hit's address alone; a memory ref holds
the row a `memory.search` page parks (`search_pages.parked_row`), since a chunk hit and a
hit with no row identity have no key to read again.

A page runs no retrieval. Each ref is read again by its key through its own plane's app,
under the caller's current access and the scope the fresh search would read with: a
document chunk at its parked version (`knowledge.app.parked_reads`), a memory row under
`memory.search`'s own page checks (`output.serve_parked_rows`), a conversation turn by its
ref and a tracker record by its number (`tracker.app.parked_reads`). A ref that fails is
counted `withheld.changed_since_page`; the others are served in parked order. A section
whose read raises is listed `unavailable`, or `refused` when the caller may not read it,
and its refs are not counted. Under a reply budget a page reads its refs in two bounded
windows (`serve_page`), and names the refs after them as the rest of its list. A handle
that is unknown, expired, of another version or another op, or parked for another
principal gets one expired answer, so none tells whether a page exists.

A dumped knowledge hit has lost a mirrored copy's stored address, and a tracker record
the org it was read in. Each render of a document hit or a tracker record notes its
address in the request's ref book (`note`), which the transport binds before the handler
runs (`ref_book`) when the call has a budget, and which a page's own reads leave alone;
the parker reads the book, never a hit's text. What the answer set on a document hit
beside its chunk (what ranked it, its folded siblings, its glossary name, its span) is
parked from the hit as served. A record of a duplicate check is noted with the check's
reading of it, which a page cannot compute again either.

A `search.query` ordered by date lists past its `top_k`: its knowledge section's
`cut.next` names a version 4 blob that holds the `knowledge.search` cursor of the next
documents, the digest of the scope the first page read and when it was read
(`RecentNote`), and the refs of the hits a reply budget cut from the page, if any. Its
page serves those refs as a version 3 page does, then the documents after the cursor up
to `top_k` (`search_query_recent_page`), and says whether the listing changed since the
first page (`set_changed`). A cut of such a page parks its dropped hits beside the next
cursor, so the reply names one continuation. A cut of a search ordered by date that
searched no documents parks a version 4 blob too, with no cursor: an older build, which
reads no version 4 blob, answers it as expired instead of reading a first call it would
refuse, such as one with an empty query.
"""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Callable, Hashable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final, NamedTuple, TypedDict

from pydantic import BaseModel

from server.auth.context import current_auth, principal_of
from server.core.ch import current_query_tag, get_client, query_tag
from server.core.errors import AuthInsufficientError, error_code
from server.core.read_envelope import (
    SERVED_STATES,
    Applied,
    Coverage,
    Cut,
    LegCoverage,
    NextCall,
    coverage_add_leg,
    coverage_withhold,
    current_budget,
    finish_coverage,
)
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import READ_SCOPE_KEY, stored_read_scope
from server.knowledge.api.models_conversations import _ConversationHit
from server.knowledge.api.models_knowledge import KnowledgeSearchInput, KnowledgeSearchOutput
from server.knowledge.app.conversations import read_turns_around
from server.knowledge.app.session_search import excerpt_needles
from server.knowledge.domain.search_order import Order
from server.knowledge.domain.session_refs import parse_ref
from server.memory.api.models_loom_search import SearchInput, SearchOutput
from server.memory.api.models_search import MemorySearchInput
from server.memory.app import search_pages
from server.memory.app.loom_search.fanout import conversation_words, memory_section
from server.memory.app.loom_search.plan import knowledge_input
from server.memory.app.search.output import (
    REFILL_PER_MISSING_HIT,
    parked_rows_output,
    serve_parked_rows,
)
from server.memory.domain.search_types import RecentNote
from server.observability import degradations, metrics
from server.observability.capture_consent import narrow_to
from server.settings import settings
from server.tracker.app import parked_reads as tracker_reads

if TYPE_CHECKING:
    from server.auth.jwt import AuthInfo
    from server.knowledge.app.knowledge_search import SearchRequest
    from server.knowledge.app.source_access import ReadPlan

PAGE_VERSION_REFS: Final = 3
# A listing of a search ordered by date: parked refs and the cursor of the next documents.
PAGE_VERSION_RECENT: Final = 4
# Ends the query tag of each statement a page runs (`_page_tag`).
PAGE_TAG: Final = "search.page"
# The sections whose hits a cut parks, in the order a `search.query` reply serves them.
# Live hits are never parked.
PARKABLE: Final = ("memory", "knowledge", "conversations", "tracker")
# The call arguments a parked list leaves out: the page itself, and the budget, which each
# page call sends again.
_NOT_CONTINUED: Final = frozenset({"page", "reply_chars"})
# The fields of a tracker record that address it in its org.
_TRACKER_KEYS: Final = ("namespace", "kind", "number")
# What a duplicate check read in a record beside the record itself, which a page cannot
# compute again: parked with the record's ref. A linked fix is parked without its title,
# which the page reads again.
_READING: Final = (
    "relation",
    "confidence",
    "why",
    "links",
    "fixed_in",
    "fixed_in_source",
    "backported_to",
)
# The time fields of an answer at another time, whose rows a page, read today, cannot
# serve.
_AT_ANOTHER_TIME: Final = ("as_of", "known_as_of")
# A narrowed document hit's span, parked as offsets in the chunk it narrows.
_SPAN_FIELDS: Final = ("span_start", "span_end", "span_similarity")
# The refs a page reads at first under a budget, at the least: a hit the first answer
# clipped to its budget and the ones after it, so a page does not serve them one at a time.
# not a setting: a floor under the window the budget sizes
FIRST_WINDOW_MIN_REFS: Final = 4


class ParkedRef(TypedDict, total=False):
    section: str  # one of PARKABLE
    ns: str  # the namespace the caller read the hit in
    uri: str  # knowledge: the source_uri served
    stored: list[str]  # knowledge: [namespace, source_uri] of a mirrored copy's row
    chunk: int
    doc_version: int
    revision: int  # knowledge: the revision the chunk was written at
    row: dict[str, Any]  # memory: the hit as `search_pages.parked_row` stores it
    span_at: list[float]  # knowledge: a narrowed hit's `_SPAN_FIELDS`
    ranked_by: str  # knowledge: what ordered the hit in a ranked answer
    siblings_folded: int  # knowledge: the chunks of its section folded into the hit
    glossary_name: str  # knowledge: the definition's name that brought the hit in
    item: str  # conversations: the turn's ref; tracker: the record's number
    msg: str  # conversations: the turn's msg_id ('' for evidence)
    kind: str  # tracker: issue or pr
    org: str  # tracker: the org the record was read in
    verdict: str  # tracker: the verdict of the duplicate check that served the record
    reading: dict[str, Any]  # tracker: that check's reading of the record (`_READING`)
    matched_by: list[str]


@dataclass
class RefBook:
    """The internal address of each hit a request rendered, by section and key."""

    notes: dict[tuple[str, Hashable], ParkedRef] = field(default_factory=dict)


# The book of the request in flight; None outside a call the transport parks for.
_BOOK: ContextVar[RefBook | None] = ContextVar("loom_parked_ref_book", default=None)


@contextmanager
def ref_book() -> Iterator[RefBook]:
    """Bind a fresh ref book for the block. The transport binds one around a call whose
    op parks: a section runs as a child task with a copy of the context, so it notes into
    this one shared book and never binds its own."""
    book = RefBook()
    token = _BOOK.set(book)
    try:
        yield book
    finally:
        _BOOK.reset(token)


@contextmanager
def _unnoted() -> Iterator[None]:
    """No book for the block: a page's reads note nothing, since a cut of the page
    continues in the list it was read from (`park`)."""
    token = _BOOK.set(None)
    try:
        yield
    finally:
        _BOOK.reset(token)


def noting() -> bool:
    """Whether the request has a book to note into: a renderer builds no ref without one."""
    return _BOOK.get() is not None


def note(section: str, key: Hashable, ref: ParkedRef) -> None:
    """Record `ref`, the internal address of the hit `key` of `section`, in the bound book;
    nothing without one."""
    book = _BOOK.get()
    if book is not None:
        book.notes[(section, key)] = ref


def section_ref(section: str, hit: Any) -> Hashable | None:
    """The key a served hit of `section` is noted under: a document hit's `ref`, a tracker
    record's namespace, kind and number; None for a hit of any other section, which needs
    no note."""
    if section == "tracker":
        return _record_key(hit)
    if section != "knowledge":
        return None
    ref = _field(hit, "ref")
    return ref if isinstance(ref, str) and ref else None


def _record_key(record: Mapping[str, Any]) -> tuple[str, str, str] | None:
    """A tracker record's namespace ("" for a record that names none), kind and number;
    None for one with no number."""
    namespace, kind, number = (record.get(k) for k in _TRACKER_KEYS)
    return (str(namespace or ""), str(kind or ""), str(number)) if number else None


def note_records(org: str, section: Mapping[str, Any], namespace: str = "") -> None:
    """Note each record of a tracker section read in `org`: its number and kind in its
    tracker namespace, or in `namespace` when it names none (a duplicate check of one
    tracker answers that tracker's records), under that org. A record of a duplicate
    check's verdict is noted with the verdict and the check's reading of it. Nothing with
    no book bound."""
    if not noting():
        return
    verdict = "" if section.get("mode") == "search" else str(section.get("verdict") or "")
    for record in section.get("results") or []:
        key = _record_key(record)
        if key is None or not (key[0] or namespace):
            continue
        ref = ParkedRef(
            section="tracker", org=org, ns=key[0] or namespace, item=key[2], kind=key[1]
        )
        if verdict:
            ref["verdict"], ref["reading"] = verdict, _reading(record)
        note("tracker", key, ref)


def _reading(record: Mapping[str, Any]) -> dict[str, Any]:
    """The duplicate check's reading of `record` (`_READING`), its linked fixes without
    their titles."""
    reading = {k: record[k] for k in _READING if k in record}
    if "links" in reading:
        reading["links"] = [
            {k: v for k, v in link.items() if k != "title"} for link in reading["links"]
        ]
    return reading


def chunk_ref(
    namespace: str,
    source_uri: str,
    chunk: int,
    doc_version: int,
    revision: int,
    stored_at: tuple[str, str] | None,
) -> ParkedRef:
    """The ref of a document hit served in `namespace` at `source_uri`: its chunk key, and
    for a mirrored copy the row that stores it (`stored_at`). What the answer set on the
    hit is taken from the hit as served when it is parked (`_shown`)."""
    ref = ParkedRef(
        section="knowledge",
        ns=namespace,
        uri=source_uri,
        chunk=int(chunk),
        doc_version=int(doc_version),
        revision=int(revision),
    )
    if stored_at is not None:
        ref["stored"] = list(stored_at)
    return ref


# ------------------------------------------------------------------------------ parking


def _served_items(op: str, result: Any) -> list[tuple[str, Any]]:
    """The items of `result` as the reply serves them, each with its section: a memory hit
    as its search model, any other as the handler answered it. No items of an answer that
    is no output model, such as a stored answer replayed, which parks nothing."""
    if op == "knowledge.search":
        if not isinstance(result, KnowledgeSearchOutput):
            return []
        return [("knowledge", hit) for hit in result.results]
    if not isinstance(result, SearchOutput):
        return []
    rows = (result.memory or {}).get("results") or []
    models = list(result._memory_hits)
    out: list[tuple[str, Any]] = [
        ("memory", models[i] if i < len(models) else None) for i in range(len(rows))
    ]
    for section in PARKABLE[1:]:
        value = getattr(result, section, None) or {}
        out += [(section, hit) for hit in value.get("results") or []]
    return out


def _ref_of(section: str, hit: Any, input: BaseModel, book: RefBook | None) -> ParkedRef | None:
    """The ref a dropped hit parks as; None for one that cannot be read again by key."""
    if hit is None:
        return None
    if section == "memory":
        return ParkedRef(section="memory", row=search_pages.parked_row(hit))
    if section == "conversations":
        if not hit.get("ref"):
            return None
        return ParkedRef(
            section=section,
            ns=str(hit.get("namespace") or getattr(input, "namespace", "")),
            item=str(hit["ref"]),
            msg=str(hit.get("msg_id") or ""),
            matched_by=[str(hit.get("match") or "")],
        )
    key = section_ref(section, hit)
    noted = book.notes.get((section, key)) if book is not None and key is not None else None
    if noted is None:
        return None
    ref = ParkedRef(**noted)
    if section == "knowledge":
        ref.update(_shown(hit))
    return ref


def _shown(hit: Any) -> ParkedRef:
    """What the answer set on a served document hit beside its chunk, which a page cannot
    compute again: how it matched, what ranked it, the chunks of its section folded into
    it, the glossary name that brought it in and the span it was narrowed to, each when
    set. A later pass of the search notes a chunk it reads again, so these come from the
    hit, not the book."""
    shown = ParkedRef(matched_by=[str(m) for m in _field(hit, "matched_by") or ()])
    if ranked_by := _field(hit, "ranked_by"):
        shown["ranked_by"] = str(ranked_by)
    if folded := _field(hit, "siblings_folded"):
        shown["siblings_folded"] = int(folded)
    if glossary_name := _field(hit, "glossary_name"):
        shown["glossary_name"] = str(glossary_name)
    if span := _span(hit):
        shown["span_at"] = span
    return shown


def _span(hit: Any) -> list[float]:
    """A narrowed document hit's span as offsets in its chunk and its similarity, which a
    page cuts from the chunk again; empty for a hit not narrowed."""
    span = [float(_field(hit, name) or 0) for name in _SPAN_FIELDS]
    return span if span[1] > span[0] else []


def _field(hit: Any, name: str) -> Any:
    """The field `name` of a served hit, a dumped one or its model."""
    return hit.get(name) if isinstance(hit, Mapping) else getattr(hit, name, None)


def continued(input: BaseModel) -> dict[str, Any]:
    """The arguments of the call a page continues, as sent: those its pages read with."""
    sent = input.model_dump(mode="json", exclude_unset=True)
    return {k: v for k, v in sent.items() if k not in _NOT_CONTINUED}


def _next(op: str, input: BaseModel, handle: str) -> NextCall:
    """The call that reads the page `handle`: the handle, the budget, and what any build
    validates the call by. The list holds the first call's other arguments."""
    arguments = {
        "page": handle,
        "org": getattr(input, "org", None),
        "namespace": getattr(input, "namespace", None),
        "query": getattr(input, "query", None),
        "reply_chars": getattr(input, "reply_chars", None),
    }
    # A query may be empty: a search ordered by date that names a literal needs no word.
    return NextCall(op=op, arguments={k: v for k, v in arguments.items() if v is not None})


async def park(
    *, op: str, auth: AuthInfo | None, input: BaseModel, result: Any, kept: int, dropped: int
) -> NextCall | None:
    """Park the `dropped` items a cut left out after the first `kept` of `result`, the
    handler's answer to `input`, and return the call that reads them; None when none of
    them can be read again by key, or the answer is at another time, whose rows a page
    read today cannot serve. A page continues in its own list, writing nothing: at the
    first item the cut left out, or with none left out at the first ref the page did not
    read (None when it read the list to its end)."""
    if any(getattr(input, name, None) for name in _AT_ANOTHER_TIME):
        return None
    page: tuple[str, list[int], int | None] | None = getattr(result, "_parked_page", None)
    if page is not None:
        blob_key, at, end = page
        start = at[kept] if dropped else end
        if start is None:
            return None
        return _next(op, input, search_pages.make_handle(blob_key, start))
    refs = _dropped_refs(op, input, result, kept, dropped)
    if not refs:
        return None
    blob = {
        "v": PAGE_VERSION_REFS,
        "op": op,
        "args": continued(input),
        "repo": getattr(result, "_repo_namespace", ""),
        "kept": kept,
        "refs": refs,
    }
    return _next(op, input, await _store(auth, input, blob))


def _dropped_refs(
    op: str, input: BaseModel, result: Any, kept: int, dropped: int
) -> list[ParkedRef] | None:
    """The refs of the `dropped` items a cut left out after the first `kept` of `result`
    that can be read again by key; None when the items are not the answer that was cut."""
    if not dropped:
        return []
    items = _served_items(op, result)
    if len(items) != kept + dropped:
        return None
    book = _BOOK.get()
    return [
        ref
        for section, hit in items[kept:]
        if (ref := _ref_of(section, hit, input, book)) is not None
    ]


async def _store(auth: AuthInfo | None, input: BaseModel, blob: dict[str, Any]) -> str:
    """Store the parked list `blob` under the identity of `input`, the call answered,
    bound to who asked (`principal_of`) and the request's read scope; the handle of its
    first item. The blob holds the call's version (`v`), op, arguments as sent (`args`),
    the repository namespace a code scope added to the documents searched, whose refs a
    page reads as that leg searched them (`repo`, "" for none), and the items the answer
    kept within its budget (`kept`), which size a page's first window (`_first_window`)."""
    content = json.dumps(
        {
            **blob,
            "principal": principal_of(auth),
            READ_SCOPE_KEY: stored_read_scope(request_scope()),
            "kept_chars": current_budget().chars,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    key = await search_pages.store_page(
        get_client(),
        org=str(getattr(input, "org", "")),
        namespace=str(getattr(input, "namespace", "")),
        agent=str(getattr(input, "agent", "") or "*"),
        user_id=str(getattr(input, "user_id", "") or "-"),
        session_id=str(getattr(input, "session_id", "") or "-"),
        run_id="-",
        content=content,
        summary="search parked references",
    )
    return search_pages.make_handle(key, 0)


async def park_recent(
    *,
    auth: AuthInfo | None,
    call: SearchInput,
    note: RecentNote,
    refs: list[ParkedRef],
    kept: int = 0,
) -> NextCall | None:
    """Store one version 4 blob: `refs`, the hits a reply budget cut from a page of the
    listing `note` continues (empty when nothing was cut), and its cursor, digest and
    listed time; the call that reads it, made from `call`, the call answered. None when
    there are neither refs nor a cursor."""
    if not refs and note.cursor is None:
        return None
    blob = {
        "v": PAGE_VERSION_RECENT,
        "op": "search.query",
        "args": note.args,
        "repo": note.repo,
        "kept": kept,
        "refs": refs,
        "cursor": note.cursor,
        "scope": note.scope,
        "listed_at": note.listed_at.isoformat(),
    }
    return _next("search.query", call, await _store(auth, call, blob))


async def continue_listing(call: SearchInput, knowledge: dict[str, Any], note: RecentNote) -> None:
    """Set the knowledge section `knowledge` of a page of the listing `note` continues,
    answering `call`, to name the page of its next documents (`cut`), when any follow.
    Written here, not at a budget cut, so a call with no budget pages too; a cut of the
    reply parks its own blob with the same cursor and leaves this one to expire."""
    next_call = await park_recent(auth=current_auth(), call=call, note=note, refs=[])
    if next_call is not None:
        knowledge["cut"] = Cut(reason="limit", next=next_call).model_dump(exclude_none=True)


def parker(op: str) -> Callable[[Any, AuthInfo | None, BaseModel], Any]:
    """The transport's parker factory for `op`: over the handler's answer, the caller and
    the input the handler ran on. A page of a listing ordered by date (`_recent`) parks
    its dropped hits with the listing's cursor (`park_recent`); asked with nothing dropped
    it names nothing, since the answer names the rest of the listing itself."""

    def factory(result: Any, auth: AuthInfo | None, input: BaseModel) -> Any:
        async def park_dropped(dropped: list[Any], kept: int) -> NextCall | None:
            note = getattr(result, "_recent", None)
            if not isinstance(note, RecentNote) or not isinstance(input, SearchInput):
                return await park(
                    op=op, auth=auth, input=input, result=result, kept=kept, dropped=len(dropped)
                )
            if not dropped and not kept:
                return None
            refs = _dropped_refs(op, input, result, kept, len(dropped))
            if refs is None:
                return None
            return await park_recent(auth=auth, call=input, note=note, refs=refs, kept=kept)

        return park_dropped

    return factory


# ------------------------------------------------------------------------------ serving


# The first call a parked list continues, as its op validates it.
Asked = SearchInput | KnowledgeSearchInput
# What a section's read of its refs gives: each surviving hit with its ref's index, in
# parked order, how many of the refs failed, and the request options it served otherwise
# than the first call sent (the answer's `applied`).
SectionPage = tuple[list[tuple[int, Any]], int, list[Applied]]


@dataclass
class PageAnswer:
    """What a page serves: each section's surviving hits with the index of their ref in
    the list, in parked order, how many of the refs it read failed, the verdict of the
    duplicate check whose records it serves ("" for a general tracker search), the index
    of the first ref it did not read (None when it read the list to its end), the leg of
    each section whose read raised (`_unread_leg`), whose refs are not counted failed,
    and the options its sections served otherwise than sent."""

    blob_key: str
    served: dict[str, list[tuple[int, Any]]]
    failed: int
    verdict: str = ""
    end: int | None = None
    unread: dict[str, LegCoverage] = field(default_factory=dict)
    applied: list[Applied] = field(default_factory=list)

    def hits(self, section: str) -> list[Any]:
        return [hit for _, hit in self.served.get(section, [])]

    def at(self) -> list[int]:
        """The index of each served hit's ref, in the order the reply serves them."""
        return sorted(i for hits in self.served.values() for i, _ in hits)

    def parked_page(self) -> tuple[str, list[int], int | None]:
        """Where a cut of this page continues in its list (`park`)."""
        return self.blob_key, self.at(), self.end


def _page_tag() -> AbstractContextManager[None]:
    """The request's query tag with `search.page` after it, for the statements that read
    a page: still the request's in the query log."""
    return query_tag(f"{current_query_tag()} {PAGE_TAG}".lstrip())


async def read_page(
    op: str, org: str, namespace: str, handle: str
) -> search_pages.ParkedPage | None:
    """The page `handle` names, of any version, for `op`'s reader, which dispatches on it."""
    with _page_tag():
        return await search_pages.read_page(
            get_client(), org, namespace, handle, version=None, op=op
        )


async def serve_page(*, op: str, found: search_pages.ParkedPage | None) -> PageAnswer | None:
    """The page `found` (as read for `op`) served under the caller's current access; None
    for the expired answer: no page, one of another version or op, or one parked for
    another principal. Under a reply budget the page reads its refs in two windows at
    most: about as many as fit its budget (`_first_window`), then
    `REFILL_PER_MISSING_HIT` for each of them that failed, as a `memory.search` page
    refills. The refs after those are left to the next page. With no budget it reads
    every ref."""
    if found is None:
        return None
    blob_key, offset, blob = found
    if (
        blob.get("v") != PAGE_VERSION_REFS
        or blob.get("op") != op
        or blob.get("principal") != principal_of(current_auth())
    ):
        return None
    refs: list[ParkedRef] = list(blob.get("refs") or [])
    asked = _asked(op, blob.get("args") or {})
    # A page carries text from each namespace its refs name, as the search did: the
    # request's capture is narrowed to theirs in each org (`build_plan`).
    for org, namespaces in _namespaces(asked, refs[offset:]).items():
        await narrow_to(org, namespaces)
    verdict = next((str(ref["verdict"]) for ref in refs if ref.get("verdict")), "")
    answer = PageAnswer(blob_key, {}, 0, verdict)
    first = _first_window(blob, len(refs))
    start = offset
    with _page_tag(), _unnoted():
        for refill in (False, True):
            missing = first - len(answer.at())
            if start >= len(refs) or missing <= 0:
                break
            end = min(len(refs), start + (REFILL_PER_MISSING_HIT * missing if refill else first))
            await _serve_window(op, asked, blob, [(i, refs[i]) for i in range(start, end)], answer)
            start = end
    answer.end = start if start < len(refs) else None
    return answer


def _first_window(blob: Mapping[str, Any], total: int) -> int:
    """How many of the `total` refs of `blob` a page reads at first: as many as the first
    answer kept, scaled by the page's budget against the one they were kept within, and
    no fewer than `FIRST_WINDOW_MIN_REFS`; all of them with no budget."""
    chars = current_budget().chars
    if chars is None:
        return total
    kept, within = int(blob.get("kept") or 0), int(blob.get("kept_chars") or 0)
    scaled = math.ceil(kept * chars / within) if within else kept
    return max(FIRST_WINDOW_MIN_REFS, scaled)


async def _serve_window(
    op: str,
    asked: Asked,
    blob: Mapping[str, Any],
    window: list[tuple[int, ParkedRef]],
    answer: PageAnswer,
) -> None:
    """Serve the refs of `window`, each with its index, into `answer`, the sections at
    once. A section whose read raises gets its leg (`_unread_leg`), and is not read again
    in a later window."""
    by_section: dict[str, list[tuple[int, ParkedRef]]] = {}
    for i, ref in window:
        by_section.setdefault(str(ref.get("section") or ""), []).append((i, ref))
    names = [s for s in PARKABLE if s in by_section and s not in answer.unread]
    outcomes = await asyncio.gather(
        *(_serve_section(s, asked, blob, by_section[s]) for s in names),
        return_exceptions=True,
    )
    answer.failed += sum(len(refs) for s, refs in by_section.items() if s not in PARKABLE)
    for name, outcome in zip(names, outcomes, strict=True):
        if isinstance(outcome, Exception):
            answer.unread[name] = _unread_leg(op, name, outcome)
            continue
        if isinstance(outcome, BaseException):
            raise outcome  # a cancellation is not a section that failed
        hits, missed, applied = outcome
        answer.served.setdefault(name, []).extend(hits)
        answer.failed += missed
        answer.applied += [entry for entry in applied if entry not in answer.applied]


def _unread_leg(op: str, section: str, error: Exception) -> LegCoverage:
    """The leg of `section` when its read raised `error`: `refused` when it refused the
    caller, as the search it continues does, with no note; else `unavailable` with the
    error's code, as a search's failed section is, noted in `degraded`."""
    if isinstance(error, AuthInsufficientError):
        return LegCoverage(leg=section, state="refused", reason="not_permitted")
    degradations.partial(op, "page_section_unread", error)
    return LegCoverage(leg=section, state="unavailable", reason=error_code(error))


def _namespaces(asked: Asked, refs: Sequence[ParkedRef]) -> dict[str, list[str]]:
    """The namespaces a page of `refs` reads, by org: the one the search addressed and
    each a ref was served in, in the request's org; a tracker record's in the org it was
    read in."""
    named: dict[str, set[str]] = {asked.org: {asked.namespace}}
    for ref in refs:
        namespace = ref.get("ns") or (ref.get("row") or {}).get("namespace") or ""
        named.setdefault(str(ref.get("org") or asked.org), set()).add(str(namespace))
    return {at: sorted(namespaces - {""}) for at, namespaces in named.items()}


def _asked(op: str, args: Mapping[str, Any]) -> Asked:
    """The first call of a parked list as `op` took it, from the arguments it parked."""
    model = KnowledgeSearchInput if op == "knowledge.search" else SearchInput
    return model.model_validate(args)


async def _serve_section(
    section: str, asked: Asked, blob: Mapping[str, Any], refs: list[tuple[int, ParkedRef]]
) -> SectionPage:
    if section == "knowledge":
        from server.knowledge.app import parked_reads

        return await parked_reads.serve_parked_chunks(
            _knowledge_input(asked, blob), refs, repo_namespace=str(blob.get("repo") or "")
        )
    # Only a `search.query` list parks a hit of another section.
    assert isinstance(asked, SearchInput)
    if section == "memory":
        hits, missed = await _serve_memory(asked, blob, refs)
    elif request_scope().narrowed:
        # As the fresh search: a read scoped below the namespace gets neither.
        hits, missed = [], len(refs)
    elif section == "conversations":
        hits, missed = await _serve_conversations(asked, refs)
    else:
        hits, missed = await tracker_reads.serve_parked_records(refs)
    return hits, missed, []


def _knowledge_input(asked: Asked, blob: Mapping[str, Any]) -> KnowledgeSearchInput:
    """The `knowledge.search` input the fresh search `asked`, parked in `blob`, ran its
    documents with, in the order it was served in: by date for a listing's page, else by
    relevance, the one order a `search.query` that parks a list of another version
    serves its documents in. The order rule is not run again: a first call an older
    build served may hold no word and no filter."""
    if isinstance(asked, KnowledgeSearchInput):
        return asked
    order: Order = "recent" if blob.get("v") == PAGE_VERSION_RECENT else "relevance"
    return knowledge_input(asked, asked.namespace_scope or "all_mine", order=order)


async def _serve_memory(
    asked: SearchInput, blob: Mapping[str, Any], refs: list[tuple[int, ParkedRef]]
) -> tuple[list[tuple[int, Any]], int]:
    rows = [dict(ref.get("row") or {}) for _, ref in refs]
    served, missed = await serve_parked_rows(
        MemorySearchInput(
            org=asked.org,
            namespace=asked.namespace,
            agent="*",
            query=asked.query,
            tags=list(asked.tags),
            tags_every=asked.tags_every,
            exclude_tags=list(asked.exclude_tags),
            recipe=asked.recipe,
            bodies=asked.bodies,
            short_summaries=True,
            reviewed_only=asked.reviewed_only,
        ),
        rows,
        read_scope=blob.get(READ_SCOPE_KEY),
    )
    return [(refs[at][0], hit) for at, hit in served], missed


async def _serve_conversations(
    asked: SearchInput, refs: list[tuple[int, ParkedRef]]
) -> tuple[list[tuple[int, Any]], int]:
    """Each parked turn read again by its ref, as `conversation.get` reads one with no
    window: in the namespace that holds its session, under the caller's reach there. One
    read of the caller's fan-out, reach and labels serves every turn
    (`read_turns_around`). Its excerpt is centred on the first call's words, as the
    search centred it."""
    addressed = asked.namespace
    reads = await read_turns_around(
        asked.org,
        addressed,
        [parse_ref(str(ref.get("item") or "")) for _, ref in refs],
        window=0,
        max_chars=settings.conversation_search_excerpt_chars,
        needles=excerpt_needles(*conversation_words(asked)),
    )
    served: list[tuple[int, Any]] = []
    for (i, ref), read in zip(refs, reads, strict=True):
        turn = next((t for t in read.turns if t.ref == ref.get("item")), None)
        if not read.found or turn is None or (read.namespace or addressed) != ref.get("ns"):
            continue
        served.append(
            (
                i,
                _ConversationHit(
                    ref=turn.ref,
                    thread_id=read.thread_id,
                    msg_id=str(ref.get("msg") or ""),
                    said=turn.said,
                    ts=turn.ts,
                    title=read.title,
                    by=turn.by,
                    content_excerpt=turn.content,
                    namespace="" if read.namespace == addressed else read.namespace,
                    source=read.source or "conversation",
                    match=_match(ref),
                    deletable=read.deletable,
                ).model_dump(),
            )
        )
    return served, len(refs) - len(served)


def _match(ref: ParkedRef) -> Any:
    """How the first answer matched a parked turn (`_ConversationHit.match`)."""
    match = (ref.get("matched_by") or ["lexical"])[0]
    return match if match in ("lexical", "semantic", "both") else "lexical"


def page_coverage(answer: PageAnswer, *, view: Any) -> Coverage:
    """The coverage of a page: one leg per section it read refs of, searched, or as its
    read ended when it raised (`PageAnswer.unread`), and the refs that failed as
    `changed_since_page`."""
    cov = Coverage(complete=True, summary="")
    for section in PARKABLE:
        hits = len(answer.served.get(section, ()))
        if (leg := answer.unread.get(section)) is not None:
            coverage_add_leg(cov, leg.model_copy(update={"hits": hits}))
        elif section in answer.served:
            coverage_add_leg(cov, LegCoverage(leg=section, state="searched", hits=hits))
    coverage_withhold(cov, "changed_since_page", answer.failed)
    empty = not any(answer.served.values())
    return finish_coverage(cov, empty=empty, view=view)


def expired_coverage(leg: str, *, view: Any) -> Coverage:
    """The coverage of the expired answer: its one leg found no page to serve."""
    cov = Coverage(complete=False, summary="")
    coverage_add_leg(cov, LegCoverage(leg=leg, state="not_found", hits=0))
    return finish_coverage(cov, empty=True, view=view)


async def search_query_page(
    input: SearchInput, found: search_pages.ParkedPage
) -> SearchOutput | None:
    """`search.query`'s answer to a version 3 page; None for the expired answer."""
    answer = await serve_page(op="search.query", found=found)
    if answer is None:
        return None
    sections = _page_sections(input, answer)
    coverage = page_coverage(answer, view=input.coverage)
    metrics.record_coverage("search.query", coverage)
    out = SearchOutput.model_validate({**sections, "coverage": coverage, "applied": answer.applied})
    out._memory_hits = answer.hits("memory")
    out._parked_page = answer.parked_page()
    return out


def _page_sections(input: SearchInput, answer: PageAnswer) -> dict[str, Any]:
    """The sections of a `search.query` page that serves `answer`'s hits."""
    from server.knowledge.app import parked_reads

    memory, documents = answer.hits("memory"), answer.hits("knowledge")
    sections: dict[str, Any] = {
        "memory": memory_section(
            parked_rows_output(memory).model_dump(), input.query, input.namespace
        ),
        "knowledge": {
            "results": [hit.model_dump() for hit in documents],
            "code_note": parked_reads.served_note(documents),
        },
        "profile": {},
        "conversations": {"results": answer.hits("conversations")},
    }
    if tracker := answer.hits("tracker"):
        # A duplicate check's records keep its verdict, over the trackers they come from.
        sections["tracker"] = (
            {
                "verdict": tracker_reads.served_verdict(answer.verdict, tracker),
                "namespaces": sorted({record["namespace"] for record in tracker}),
                "results": tracker,
            }
            if answer.verdict
            else {"mode": "search", "results": tracker}
        )
    return sections


async def search_query_recent_page(
    input: SearchInput, found: search_pages.ParkedPage
) -> SearchOutput | None:
    """`search.query`'s answer to a version 4 page, a page of a listing ordered by date;
    None for the expired answer: one of another op, or parked for another principal.

    It serves the parked refs (`_served_refs`), then the documents after the listing's
    cursor (`_listed_on`), and names the page of the next ones when any follow.
    `set_changed` says whether the scope digests otherwise than on the first page or a
    document it lists was written since (`parked_reads.written_since`); absent when that
    cannot be told."""
    blob_key, _, blob = found
    if (
        blob.get("v") != PAGE_VERSION_RECENT
        or blob.get("op") != "search.query"
        or blob.get("principal") != principal_of(current_auth())
    ):
        return None
    args = dict(blob.get("args") or {})
    asked = SearchInput.model_validate(args)
    cursor = blob.get("cursor")
    note = RecentNote(
        cursor if isinstance(cursor, str) else None,
        str(blob.get("scope") or ""),
        datetime.fromisoformat(str(blob.get("listed_at"))),
        args,
        str(blob.get("repo") or ""),
    )
    answer = await _served_refs(asked, blob_key, blob)
    sections = _page_sections(input, answer)
    listed = await _listed_on(asked, answer, note)
    if listed.section is not None:
        sections["knowledge"] = _joined(sections["knowledge"], listed.section)
    applied = [*answer.applied, *(a for a in listed.applied if a not in answer.applied)]
    coverage = _listing_coverage(answer, listed.coverage, view=input.coverage)
    metrics.record_coverage("search.query", coverage)
    if listed.note.cursor is not None:
        await continue_listing(input, sections["knowledge"], listed.note)
    out = SearchOutput.model_validate(
        {**sections, "coverage": coverage, "applied": applied, "set_changed": listed.changed}
    )
    out._memory_hits = answer.hits("memory")
    out._recent = listed.note
    return out


async def _served_refs(asked: SearchInput, blob_key: str, blob: Mapping[str, Any]) -> PageAnswer:
    """The refs of the listing's page `blob` read again as a version 3 page reads them,
    all in one window, and kept in the book, so a cut of this page parks them again
    beside the cursor. No window is needed: they are the hits a reply budget cut from one
    page of the listing, at most the `top_k` of each section a search by date serves
    (knowledge and conversations), and a cut of this page parks the ones it leaves out
    instead of naming where its own list continues, as a version 3 page does."""
    refs: list[ParkedRef] = list(blob.get("refs") or [])
    for org, namespaces in _namespaces(asked, refs).items():
        await narrow_to(org, namespaces)
    answer = PageAnswer(blob_key, {}, 0)
    if refs:
        with _page_tag():
            await _serve_window("search.query", asked, blob, list(enumerate(refs)), answer)
    return answer


class _ListedOn(NamedTuple):
    """What a listing's page read past its cursor (`_listed_on`): the note of where the
    listing continues, the knowledge section it listed and that run's coverage (None
    when it did not run), whether the listing changed since its first page (None when
    that cannot be told), and the options the run served otherwise than sent."""

    note: RecentNote
    section: dict[str, Any] | None = None
    coverage: Coverage | None = None
    changed: bool | None = None
    applied: tuple[Applied, ...] = ()


async def _listed_on(asked: SearchInput, answer: PageAnswer, note: RecentNote) -> _ListedOn:
    """The documents after the cursor of the listing `note` continues, when it has one
    and the refs `answer` served left room in the knowledge section's `top_k`: the
    knowledge section runs from the cursor under the first call's arguments `asked`, over
    the scope the caller reads now, and its cursor is the next page's. When it does not
    run, or fails, the listing keeps its cursor. A source the first call named that is
    gone selects nothing (`build_plan`'s `continued`) and changes the scope's digest.
    Nothing is read for a first call that did not search the knowledge section."""
    from server.knowledge.app.repo_docs import RepoSearchRequest
    from server.memory.app.loom_search.fanout import SERVED_APPLIED, search_sections
    from server.memory.app.loom_search.plan import build_plan
    from server.memory.app.loom_search.sections import BudgetDeadline

    if asked.sections is not None and "knowledge" not in asked.sections:
        return _ListedOn(note)
    room = asked.top_k - len(answer.served.get("knowledge", ()))
    leg = asked.model_copy(update={"top_k": max(room, 1), "sections": ["knowledge"], "live": False})
    plan = await build_plan(leg, cursor=note.cursor, continued=True)
    section: dict[str, Any] | None = None
    coverage: Coverage | None = None
    applied: tuple[Applied, ...] = ()
    if note.cursor is not None and room > 0:
        payload, coverage = await search_sections(plan, BudgetDeadline())
        section = payload["knowledge"]
        if "next_cursor" in section:  # the section served a page in date order
            note = note._replace(cursor=section.pop("next_cursor"))
        applied = tuple(payload.get(SERVED_APPLIED, []))
    changed = None
    if plan.knowledge is not None and isinstance(plan.knowledge[0], RepoSearchRequest):
        changed = await _changed(plan.knowledge[0].base, plan.knowledge[1], note)
    return _ListedOn(note, section, coverage, changed, applied)


def _joined(served: dict[str, Any], listed: dict[str, Any]) -> dict[str, Any]:
    """The knowledge section of a listing's page: the hits its refs served (`served`),
    then those the section `listed` past the cursor, with the section's other fields."""
    joined = {**listed, "results": [*served["results"], *(listed.get("results") or [])]}
    if served["results"] and not listed.get("code_note"):
        joined["code_note"] = served.get("code_note", "")
    return joined


async def _changed(request: SearchRequest, read: ReadPlan, note: RecentNote) -> bool | None:
    """Whether the listing `note` continues changed since its first page, as the search
    `request` reads it now under the source access `read`: its scope digests otherwise,
    or a document it lists was written since; None when that cannot be told, as when the
    first page searched no documents or the check could not read."""
    from server.knowledge.app import parked_reads

    if not note.scope:
        return None  # the first page searched no documents: no scope to compare
    if parked_reads.scope_digest(request) != note.scope:
        return True
    try:
        with _page_tag():
            return await parked_reads.written_since(request, read, note.listed_at)
    except Exception as error:  # noqa: BLE001 — the page is served without the check
        degradations.partial("search.query", "set_changed_unread", error)
        return None


def _listing_coverage(answer: PageAnswer, fresh: Coverage | None, *, view: Any) -> Coverage:
    """The coverage of a listing's page: that of the knowledge section's run past the
    cursor (`fresh`, None when it did not run), its knowledge leg counting the refs'
    hits too, and a leg per other section whose refs it read, as a version 3 page names
    them (`page_coverage`)."""
    if fresh is None:
        return page_coverage(answer, view=view)
    cov = fresh.model_copy(deep=True)
    knowledge = next((leg for leg in cov.legs if leg.leg == "knowledge"), None)
    cov.legs = []
    for section in PARKABLE:
        hits = len(answer.served.get(section, ()))
        if (leg := answer.unread.get(section)) is not None:
            coverage_add_leg(cov, leg.model_copy(update={"hits": hits}))
        elif section == "knowledge" and knowledge is not None:
            served = knowledge.hits if knowledge.state in SERVED_STATES else 0
            coverage_add_leg(cov, knowledge.model_copy(update={"hits": hits + (served or 0)}))
        elif section in answer.served:
            coverage_add_leg(cov, LegCoverage(leg=section, state="searched", hits=hits))
    coverage_withhold(cov, "changed_since_page", answer.failed)
    empty = not any(leg.hits for leg in cov.legs)
    return finish_coverage(cov, empty=empty, view=view)


__all__ = [
    "PAGE_VERSION_RECENT",
    "PAGE_VERSION_REFS",
    "PARKABLE",
    "PageAnswer",
    "ParkedRef",
    "RefBook",
    "chunk_ref",
    "continue_listing",
    "continued",
    "expired_coverage",
    "note",
    "note_records",
    "noting",
    "page_coverage",
    "park",
    "park_recent",
    "parker",
    "read_page",
    "ref_book",
    "search_query_page",
    "search_query_recent_page",
    "section_ref",
    "serve_page",
]
