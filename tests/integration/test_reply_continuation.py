"""Every cut read reply names the call that reads the rest, against a running server:
following `cut.next` as given until a reply names none serves the uncut answer, each item
once and each character of a text once, and no page says its set changed.

An op with no cursor, parker or paging of its own continues by replaying the call from a
position (`reply_offset`): `knowledge.outline` serves its section's text and then its
outline, `skill.get` its `SKILL.md` and then its files, `memory.history` its versions. A
relevance search continues from the hits its cut parked and runs no search
(`memory.search`, `conversation.search`). A read of a document at a past time pages its
text by characters, or the passages of an earlier ingestion a whole passage at a time, at
the same instant. The parked pages of `search.query` and `knowledge.search` are walked in
`test_parked_pages.py`, and the pages of a document read today in `test_knowledge_get.py`.
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from server.core.read_envelope import NextCall
from server.memory.app.search_pages import PAGE_EXPIRED_REASON
from server.transport.next_render import Listing, render_next
from tests.integration._eventually import wait_until
from tests.integration._resources import past_rate_limit_sync, unique_org
from tests.integration._skills import Space, folder

# The most pages a walk follows before the test gives up.
MAX_PAGES = 40
# How long a parked page may take to be readable: a cut parks it by an unwaited insert.
PAGE_WAIT_S = 30.0
# The fields a continuation by position sends, which no caller sets.
RESUME_ARGS = frozenset({"reply_offset", "reply_item_offset", "reply_set"})
# The listing a continuation is followed on over MCP: it routes every read through
# `loom_op`.
TOOLSET = "core"


def _compact(body: Any) -> int:
    return len(json.dumps(body, separators=(",", ":"), ensure_ascii=False))


@dataclass
class Tenant:
    base: str
    org: str
    ns: str
    token: str

    def send(self, op: str, body: dict[str, Any]) -> httpx.Response:
        headers = {"Authorization": f"Bearer {self.token}"}
        payload = {"org": self.org, "namespace": self.ns, **body}
        return past_rate_limit_sync(
            lambda: httpx.post(f"{self.base}/v1/{op}", json=payload, headers=headers, timeout=60)
        )

    def post(self, op: str, **body: Any) -> dict[str, Any]:
        r = self.send(op, body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return dict(r.json())

    def mcp(self, method: str, params: dict[str, Any], budget: int | None = None) -> dict[str, Any]:
        """The result of `method` on a connection of `TOOLSET`, with `budget` as its reply
        budget when given."""
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Mcp-Session-Id": uuid.uuid4().hex,
            "Accept": "application/json, text/event-stream",
        }
        body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        query = {"toolset": TOOLSET} | ({"reply_chars": str(budget)} if budget else {})
        r = past_rate_limit_sync(
            lambda: httpx.post(
                f"{self.base}/mcp", params=query, json=body, headers=headers, timeout=60
            )
        )
        assert r.status_code == 200, r.text[:400]
        assert "error" not in r.json(), r.text[:400]
        return dict(r.json()["result"])


@pytest.fixture
def tenant(control_plane_url: str, mint_test_token: Callable[..., str]) -> Tenant:
    org, ns = unique_org("continued"), f"cont-{uuid.uuid4().hex[:8]}"
    token = mint_test_token(
        org=org, namespaces=[ns], roles=["admin", "writer"], subject="reply-continuation"
    )
    return Tenant(control_plane_url, org, ns, token)


def _budget(
    t: Tenant, op: str, body: dict[str, Any], full: dict[str, Any] | None = None
) -> tuple[dict[str, Any], int]:
    """The uncut answer to `body` (`full` when the test read it already), and a budget
    that cuts it into three pages or more: a third of its size, or the least budget the
    server serves one item in when that is more."""
    full = t.post(op, **body) if full is None else full
    assert not full.get("cut") and not full.get("truncated"), full.get("cut")
    refused = t.send(op, {**body, "reply_chars": 1})
    assert refused.status_code == 422, refused.text[:400]
    detail = refused.json()["detail"]
    assert detail["reason"] == "reply_budget_too_small", detail
    return full, max(int(detail["min_reply_chars"]), _compact(full) // 3)


def _walk(
    t: Tenant,
    op: str,
    body: dict[str, Any],
    budget: int,
    *,
    expired: Callable[[dict[str, Any]], bool] | None = None,
) -> list[dict[str, Any]]:
    """Every page of `body` under `budget`, following each `cut.next` as given until a
    page names none. Each page fits the budget and says no set changed, and every cut
    names its continuation. A page `expired` says is not readable yet is read again: a
    parked list lands by an unwaited insert."""
    pages: list[dict[str, Any]] = []
    arguments = {**body, "reply_chars": budget}

    def readable() -> dict[str, Any] | None:
        page = t.post(op, **arguments)
        return None if expired is not None and expired(page) else page

    for _ in range(MAX_PAGES):
        if pages and expired is not None:
            page = wait_until(readable, max_wait=PAGE_WAIT_S, description=f"{op} page")
        else:
            page = t.post(op, **arguments)
        assert _compact(page) <= budget, (op, _compact(page), budget)
        assert not page.get("set_changed"), (op, len(pages))
        pages.append(page)
        cut = page.get("cut")
        if not cut:
            return pages
        assert cut.get("next"), f"{op}: a cut that names no continuation: {cut}"
        assert cut["next"]["op"] == op, cut["next"]
        arguments = dict(cut["next"]["arguments"])
    pytest.fail(f"{op}: {MAX_PAGES} pages and still cut")


def _joined(pages: list[dict[str, Any]], field: str) -> str:
    return "".join(str(page.get(field) or "") for page in pages)


def _items(pages: list[dict[str, Any]], field: str) -> list[Any]:
    return [item for page in pages for item in page.get(field) or []]


def _outline_document(sections: int) -> str:
    """A guide of `sections` sections under one title: each section is a chunk, so an
    entry of the outline."""
    parts = ["# Guide\n\nHow the rota runs.\n"]
    for n in range(1, sections + 1):
        said = f"The crew of shift {n:02d} opens the north gate and logs the tide. " * 3
        parts.append(f"## Shift {n:02d}\n\n{said}\n")
    return "\n".join(parts)


@pytest.mark.parametrize("section_path", [[], ["Guide"]], ids=["outline", "section"])
def test_a_cut_outline_serves_its_section_text_and_then_each_section_once(
    tenant: Tenant, section_path: list[str]
) -> None:
    """Fails when a `knowledge.outline` cut names no continuation, or when following it
    serves a character of the section's text or an entry of the outline twice or never:
    the text comes first, by characters, then the entries."""
    uri = "doc://guide"
    tenant.post("knowledge.add", source_uri=uri, title="Guide", content=_outline_document(60))
    body = {"source_uri": uri, "section_path": section_path}
    full, budget = _budget(tenant, "knowledge.outline", body)
    assert len(full["sections"]) == 61, len(full["sections"])
    pages = _walk(tenant, "knowledge.outline", body, budget)
    assert len(pages) >= 3, [len(p["sections"]) for p in pages]
    assert _joined(pages, "section_content") == (full["section_content"] or "")
    assert _items(pages, "sections") == full["sections"]
    resumed = pages[0]["cut"]["next"]["arguments"]
    assert RESUME_ARGS - {"reply_item_offset"} <= set(resumed), resumed
    assert resumed["source_uri"] == uri and resumed["section_path"] == section_path


def test_a_cut_skill_serves_its_text_and_then_each_file_once(control_plane_url: str) -> None:
    """Fails when a `skill.get` cut with `include_files` serves a character of its
    `SKILL.md` or a file twice or never."""
    space = Space(control_plane_url, "continued-skill")
    name, reviewer = space.name(), space.person("reviewer@example.test")
    steps = "".join(f"{n}. Check the north gate log for shift {n:03d}.\n" for n in range(120))
    files = [
        *folder(name, body=steps),
        *(
            {"path": f"shift-{n}.md", "text": f"Shift {n} hands over at the gate. " * 30}
            for n in range(3)
        ),
    ]
    saved = space.save(space.token("sa:skill-author"), files, expected_revision=0)
    assert space.publish(reviewer, name, saved).status_code == 200
    reader = Tenant(control_plane_url, space.org, space.ns, space.token("sa:reader", "viewer"))
    body = {"name": name, "include_files": True}
    full, budget = _budget(reader, "skill.get", body)
    assert full["found"] is True and len(full["files"]) >= 3, full.get("files")
    pages = _walk(reader, "skill.get", body, budget)
    assert len(pages) >= 3
    assert _joined(pages, "content") == full["content"]
    assert _items(pages, "files") == full["files"]


def test_a_cut_memory_history_serves_every_version_once(tenant: Tenant) -> None:
    """Fails when a `memory.history` cut names no continuation, or following it serves a
    version twice or never."""
    key = f"rota-{uuid.uuid4().hex[:6]}"
    for n in range(40):
        said = f"The north gate opens at {n:02d} past six on the rota's version {n}. " * 3
        tenant.post("memory.set", agent="a", memory_key=key, value=said)
    body = {"agent": "a", "memory_key": key}
    full, budget = _budget(tenant, "memory.history", body)
    assert len(full["rows"]) == 40, len(full["rows"])
    pages = _walk(tenant, "memory.history", body, budget)
    assert len(pages) >= 3
    assert [row["version"] for row in _items(pages, "rows")] == [
        row["version"] for row in full["rows"]
    ]
    assert _items(pages, "rows") == full["rows"]


def _quiet_instant() -> datetime:
    """An instant in a second no write of the test shares: a retirement is recorded to
    the second."""
    time.sleep(1.05 - time.time() % 1)
    at = datetime.now(UTC)
    time.sleep(1.05 - time.time() % 1)
    return at


@pytest.mark.parametrize("at", ["revision", "known_as_of"])
def test_a_past_time_read_of_the_text_pages_it_at_the_same_instant(tenant: Tenant, at: str) -> None:
    """Fails when `chars` at a past time is refused on a document held then as its text,
    when a page's `cut.next` reads another instant, or when the pages do not join to the
    span asked."""
    uri = "doc://gate-log"
    text = "".join(f"Line {n:05d} of the north gate log.\n" for n in range(1_100))
    tenant.post("knowledge.add", source_uri=uri, title="Gate log", content=text)
    when = {"revision": 1} if at == "revision" else {"known_as_of": _quiet_instant().isoformat()}
    body = {"source_uri": uri, "chars": {"start": 100, "end": 38_100}, **when}
    full, budget = _budget(tenant, "knowledge.get", body)
    assert full["as_recorded"] == "exact" and full["content"] == text[100:38_100]
    pages = _walk(tenant, "knowledge.get", body, budget)
    assert len(pages) >= 3
    assert _joined(pages, "content") == full["content"]
    for page in pages[:-1]:
        arguments = page["cut"]["next"]["arguments"]
        assert {k: arguments.get(k) for k in when} == when, arguments


def test_a_past_time_read_held_as_passages_pages_each_passage_once(tenant: Tenant) -> None:
    """Fails when a read at a past time answered as the passages of an earlier ingestion
    serves a passage twice or never across its pages, or answers `lines` or `chars`."""
    uri = "doc://rota"
    first = _outline_document(30).replace("tide", "ebb")
    tenant.post("knowledge.add", source_uri=uri, title="Rota", content=first)
    _quiet_instant()
    tenant.post("knowledge.upsert", source_uri=uri, title="Rota", content=_outline_document(5))
    body = {"source_uri": uri, "revision": 1}
    full, budget = _budget(tenant, "knowledge.get", body)
    assert full["as_recorded"] == "identified" and len(full["passages"]) == 31
    pages = _walk(tenant, "knowledge.get", body, budget)
    assert len(pages) >= 3
    assert _items(pages, "passages") == full["passages"]
    for ranged in ({"lines": {"start": 1, "end": 3}}, {"chars": {"start": 0, "end": 10}}):
        refused = tenant.send("knowledge.get", {**body, **ranged})
        assert refused.status_code == 422, refused.text[:400]
        assert refused.json()["detail"]["code"] == "PAST_TIME_UNSUPPORTED", refused.text[:400]


def _settled(
    t: Tenant, op: str, body: dict[str, Any], hits: str, key: str, n: int
) -> dict[str, Any]:
    """The answer to `body` once it holds `n` hits and two answers in a row serve the same
    hits by `key` in the same order: a write is searchable once its insert lands."""
    seen: list[list[Any]] = []

    def answer() -> dict[str, Any] | None:
        out = t.post(op, **body)
        seen.append([hit[key] for hit in out[hits]])
        agreed = len(seen) > 1 and seen[-2] == seen[-1]
        return out if agreed and len(seen[-1]) == n else None

    return wait_until(answer, max_wait=30, description=f"{n} {op} hits")


def test_a_cut_memory_search_continues_from_its_parked_hits(tenant: Tenant) -> None:
    """Fails when a `memory.search` cut by its budget names no page of the hits it left
    out, or when following its pages serves a hit twice or never."""
    for n in range(20):
        said = f"budget ledger {n:02d}: " + "budget ledger " * (24 - n) + "copper violet " * 8
        tenant.post("memory.set", agent="a", memory_key=f"ledger-{n:02d}", value=said)
    body = {
        "agent": "a",
        "query": "budget ledger",
        "search_mode": "lexical",
        "namespace_scope": "this",
        "top_k": 20,
    }
    full = _settled(tenant, "memory.search", body, "results", "memory_key", 20)
    order = [hit["memory_key"] for hit in full["results"]]
    _, budget = _budget(tenant, "memory.search", body, full)
    pages = _walk(
        tenant,
        "memory.search",
        body,
        budget,
        expired=lambda out: out.get("abstain_code") == "page_expired",
    )
    assert len(pages) >= 3
    for page in pages[:-1]:
        assert page["cut"]["next"]["arguments"]["page"].startswith("page/")
        assert not RESUME_ARGS & set(page["cut"]["next"]["arguments"])
    assert [hit["memory_key"] for hit in _items(pages, "results")] == order


def test_a_cut_conversation_search_continues_from_its_parked_turns(tenant: Tenant) -> None:
    """Fails when a `conversation.search` cut by its budget names no page of the turns it
    left out, or when following its pages serves a turn twice or never."""
    tenant.post("conversation.set_logging", enabled=True)
    # Two turns a session: a search serves at most two of one session.
    for s in range(8):
        for i in range(2):
            said = f"harbor ledger {s}-{i}: " + "harbor ledger " * (16 - 2 * s - i)
            tenant.post(
                "conversation.append",
                agent="a",
                thread_id=f"thr-{s}",
                msg_id=uuid.uuid4().hex,
                role="user",
                content=said + "lantern quartz meadow " * 6,
            )
    body = {
        "agent": "a",
        "query": "harbor ledger",
        "search_mode": "lexical",
        "namespace_scope": "this",
        "top_k": 20,
    }
    full = _settled(tenant, "conversation.search", body, "hits", "ref", 16)
    order = [hit["ref"] for hit in full["hits"]]
    _, budget = _budget(tenant, "conversation.search", body, full)
    pages = _walk(
        tenant,
        "conversation.search",
        body,
        budget,
        expired=lambda out: out.get("empty_note") == PAGE_EXPIRED_REASON,
    )
    assert len(pages) >= 3
    for page in pages[:-1]:
        assert page["cut"]["next"]["arguments"]["page"].startswith("page/")
    assert [hit["ref"] for hit in _items(pages, "hits")] == order


def test_over_mcp_a_cut_outline_names_a_listed_tool_that_reads_the_rest(tenant: Tenant) -> None:
    """Fails when an MCP reply cut to the connection's `?reply_chars=` names a tool the
    listing does not carry, shows a continuation field in the listing, or when its
    continuations, called as given, serve an entry of the outline twice or never."""
    uri = "doc://guide"
    tenant.post("knowledge.add", source_uri=uri, title="Guide", content=_outline_document(60))
    tools = tenant.mcp("tools/list", {})["tools"]
    for tool in tools:
        properties = (tool.get("inputSchema") or {}).get("properties") or {}
        assert not RESUME_ARGS & set(properties), tool["name"]
    listing = Listing(transport="mcp", tools=frozenset(t["name"] for t in tools), writes=True)
    call = render_next(
        NextCall(op="knowledge.outline", arguments={"source_uri": uri, "namespace": tenant.ns}),
        listing,
    )
    assert call is not None

    def called(call: dict[str, Any], budget: int | None) -> dict[str, Any]:
        params = {"name": call["tool"], "arguments": call["arguments"]}
        result = tenant.mcp("tools/call", params, budget)
        assert result.get("isError") is not True, result
        return dict(result["structuredContent"])

    full = called(call, None)
    assert not full.get("cut"), full.get("cut")
    budget = _compact(full) // 3
    pages: list[dict[str, Any]] = []
    for _ in range(MAX_PAGES):
        assert call["tool"] in listing.tools, call
        page = called(call, budget)
        pages.append(page)
        cut = page.get("cut") or {}
        if not cut:
            break
        assert cut.get("next"), f"a cut that names no continuation: {cut}"
        call = cut["next"]
    else:
        pytest.fail(f"{MAX_PAGES} pages and still cut")
    assert len(pages) >= 3
    assert _items(pages, "sections") == full["sections"]
