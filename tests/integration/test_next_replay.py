"""Continuations over MCP, against a running server and its ClickHouse, on every listing
that carries `loom_search`: a `loom_search` document hit leaves out the values equal to
their documented default and the read of its own whole document, which its `source_uri`
and `namespace` still make, whichever namespace a read that names none lands in; the
`next` HTTP serves for the same hit, rendered for the connection's listing and called as
given until none is left, reads the whole document; and a `next` an MCP reply keeps
names a tool the connection lists, `loom_op` among them, and reads the whole document
when called as given, as the pages of a read cut by its reply budget do on every listing.
A `loom_search` or `knowledge.search` reply cut to the connection's budget names a page
that a listed tool reads, and its pages, called as given until none is left, serve the
rest of the uncut answer."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from server.core.read_envelope import NextCall
from server.operations.toolsets import MCP_TOOLSETS
from server.transport.lean_results import EVIDENCE_DEFAULTS
from server.transport.mcp_tools import listed_tool_names
from server.transport.next_render import Listing, render_next
from tests.integration._resources import (
    letters_id,
    past_rate_limit_sync,
    seed_namespaces,
    unique_org,
)

pytestmark = pytest.mark.usefixtures("ch_target_required")

SEARCH_TOOL = "loom_search"
TOOLSETS = tuple(t for t in MCP_TOOLSETS if SEARCH_TOOL in listed_tool_names(t))
# The most continuations one read is followed through before the test gives up.
MAX_STEPS = 20
# A reply budget that cuts the document's read into a few pages.
PAGE_CHARS = 4_000
# A connection's reply budget that cuts a search of the tenant's documents.
CUT_BUDGET = 4_000
# How long a parked page may take to be readable: a cut parks it by an unwaited insert.
PAGE_WAIT_S = 30.0


@dataclass
class Tenant:
    base: str
    org: str
    ns: str
    token: str
    word: str
    uri: str

    def post(self, op: str, **body: Any) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {self.token}"}
        payload = {"org": self.org, "namespace": self.ns, **body}
        r = past_rate_limit_sync(
            lambda: httpx.post(f"{self.base}/v1/{op}", json=payload, headers=headers, timeout=60)
        )
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return dict(r.json())

    def mcp(
        self, toolset: str, method: str, params: dict[str, Any], budget: int | None = None
    ) -> dict[str, Any]:
        """The result of `method` on a connection of `toolset`, with `budget` as its reply
        budget when given."""
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Mcp-Session-Id": uuid.uuid4().hex,
            "Accept": "application/json, text/event-stream",
        }
        body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        query = {"toolset": toolset} | ({"reply_chars": str(budget)} if budget else {})
        r = past_rate_limit_sync(
            lambda: httpx.post(
                f"{self.base}/mcp", params=query, json=body, headers=headers, timeout=60
            )
        )
        assert r.status_code == 200, r.text[:400]
        assert "error" not in r.json(), r.text[:400]
        return dict(r.json()["result"])

    def call(
        self, toolset: str, tool: str, arguments: dict[str, Any], budget: int | None = None
    ) -> dict[str, Any]:
        """The structured answer of `tool` called with `arguments` on `toolset`."""
        params = {"name": tool, "arguments": arguments}
        result = self.mcp(toolset, "tools/call", params, budget)
        assert result.get("isError") is not True, result
        return dict(result["structuredContent"])

    def listing(self, toolset: str) -> Listing:
        """What `toolset`'s `tools/list` lets a client call."""
        tools = self.mcp(toolset, "tools/list", {})["tools"]
        return Listing(transport="mcp", tools=frozenset(t["name"] for t in tools), writes=True)

    def add_document(self) -> None:
        self.post("knowledge.add", source_uri=self.uri, title="Rota", content=_document(self.word))


def _document(word: str) -> str:
    """A document of several sections, each long enough to be its own chunk, so a hit is
    a passage of it and never the whole."""
    return "\n\n".join(
        f"# Section {n}\n\n" + f"The {word} rota for shift {n} starts at the north gate. " * 30
        for n in range(1, 5)
    )


@pytest.fixture
def tenant(control_plane_url: str, mint_test_token: Any) -> Tenant:
    org, ns = unique_org("nextreplay"), f"kb-{uuid.uuid4().hex[:8]}"
    token = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject="next-replay")
    space = Tenant(control_plane_url, org, ns, token, letters_id(), "doc://rota")
    space.add_document()
    return space


def _whole(t: Tenant) -> str:
    """The text a default read of the document serves over HTTP."""
    answer = t.post("knowledge.get", source_uri=t.uri)
    assert answer["found"] is True, answer
    return str(answer["content"])


def _continuation(answer: dict[str, Any]) -> dict[str, Any] | None:
    """The continuation an answer names: its own, or its cut's."""
    for holder in (answer, answer.get("cut") or {}):
        if isinstance(holder.get("next"), dict):
            return dict(holder["next"])
    return None


def _followed(t: Tenant, toolset: str, call: dict[str, Any], listing: Listing) -> str:
    """The text read by calling `call` as given, then each continuation its answer names
    until none is left; every one names a tool the listing shows."""
    read: list[str] = []
    for _ in range(MAX_STEPS):
        assert call["tool"] in listing.tools, (call, sorted(listing.tools))
        answer = t.call(toolset, call["tool"], call["arguments"])
        read.append(str(answer.get("content") or ""))
        following = _continuation(answer)
        if following is None:
            return "".join(read)
        call = following
    pytest.fail(f"{MAX_STEPS} continuations and still not done: {call}")


def _search_hit(t: Tenant, toolset: str) -> dict[str, Any]:
    answer = t.call(toolset, SEARCH_TOOL, {"query": f"{t.word} rota north gate"})
    hits = [h for h in answer["knowledge"]["results"] if h["source_uri"] == t.uri]
    assert hits, answer["knowledge"]
    return dict(hits[0])


def _read_by_address(t: Tenant, toolset: str, hit: dict[str, Any], listing: Listing) -> str:
    """The text read by `knowledge.get` of the hit's `source_uri` and `namespace`, as the
    `loom_search` description says to read a hit without `next`."""
    address = {"source_uri": hit["source_uri"], "namespace": hit["namespace"]}
    fetch = render_next(NextCall(op="knowledge.get", arguments=address), listing)
    assert fetch is not None
    return _followed(t, toolset, fetch, listing)


@pytest.mark.parametrize("toolset", TOOLSETS)
def test_a_document_hit_reads_whole_by_its_address_or_its_http_next(
    tenant: Tenant, toolset: str
) -> None:
    """Fails when an MCP document hit renders a default evidence value or the read of its
    own whole document, when that read by its `source_uri` and `namespace` does not
    return the whole document, or when the `next` HTTP serves for the hit, rendered for
    the connection's listing and followed as given, names a tool the listing does not
    show or reads less than the whole document."""
    whole = _whole(tenant)
    listing = tenant.listing(toolset)

    hit = _search_hit(tenant, toolset)
    for key, value in EVIDENCE_DEFAULTS.items():
        assert hit.get(key) != value, (key, hit)
    assert "next" not in hit and "noise" not in hit, hit
    assert hit["ref"] and hit["matched_by"]
    assert len(hit["content"]) < len(whole)

    http = tenant.post("search.query", query=f"{tenant.word} rota north gate")
    served = next(h for h in http["knowledge"]["results"] if h["source_uri"] == tenant.uri)
    assert {k: served[k] for k in EVIDENCE_DEFAULTS} == EVIDENCE_DEFAULTS
    assert served["noise"] is False
    assert served["next"] == {
        "op": "knowledge.get",
        "arguments": {"source_uri": tenant.uri, "namespace": tenant.ns},
    }

    rendered = render_next(NextCall.model_validate(served["next"]), listing)
    assert rendered is not None
    assert _followed(tenant, toolset, rendered, listing) == whole
    assert _read_by_address(tenant, toolset, hit, listing) == whole


@pytest.mark.parametrize("toolset", MCP_TOOLSETS)
def test_the_pages_of_a_cut_document_read_replay_on_every_listing(
    tenant: Tenant, toolset: str
) -> None:
    """Fails when a `knowledge.get` cut by its reply budget names a continuation the
    connection's listing cannot call, or when its pages, each `cut.next` called as
    given, read other than the whole document."""
    whole = _whole(tenant)
    listing = tenant.listing(toolset)
    asked = {"source_uri": tenant.uri, "namespace": tenant.ns, "reply_chars": PAGE_CHARS}
    fetch = render_next(NextCall(op="knowledge.get", arguments=asked), listing)
    assert fetch is not None, sorted(listing.tools)
    first = tenant.call(toolset, fetch["tool"], fetch["arguments"])
    following = _continuation(first)
    assert following is not None and first["complete"] is False, first
    assert str(first["content"]) + _followed(tenant, toolset, following, listing) == whole


@pytest.fixture
def saves_elsewhere(control_plane_url: str) -> Tenant:
    """A caller who holds the namespace named after it and a team's, and saves to the
    team's: an unaddressed `loom_search` searches its own (`search_home`), while a read
    that names no namespace lands in the team's. The document is in its own."""
    from server.auth.jwt import mint_token

    org, subject = unique_org("nextreplay"), f"nr-{uuid.uuid4().hex[:8]}"
    team = f"team-{uuid.uuid4().hex[:8]}"
    token = mint_token(
        subject=subject,
        org=org,
        namespaces=[team, subject],
        roles=["writer"],
        saves_to=team,
        ttl_seconds=600,
    )
    space = Tenant(control_plane_url, org, subject, token, letters_id(), "doc://rota")
    space.add_document()
    return space


@pytest.fixture
def no_default(control_plane_url: str, mint_test_token: Any, ch_client: Any) -> Tenant:
    """A caller whose one namespace holds documents and no memories: no call lands there
    unaddressed, so an unaddressed `loom_search` searches it as the token's first claim
    and a read that names no namespace has none, outside single-user mode (whose default
    is the first claim)."""
    org, ns = unique_org("nextreplay"), f"kb-{uuid.uuid4().hex[:8]}"
    seed_namespaces(
        ch_client,
        [{"org": org, "namespace": ns, "owner_email": "kb@example.com", "kind": "knowledge"}],
    )
    token = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject="next-replay")
    space = Tenant(control_plane_url, org, ns, token, letters_id(), "doc://rota")
    space.add_document()
    return space


@pytest.mark.parametrize("caller", ["saves_elsewhere", "no_default"])
def test_a_hit_outside_the_default_namespace_reads_whole_by_its_address(
    request: pytest.FixtureRequest, caller: str
) -> None:
    """Fails when a `loom_search` hit without `next` leaves out a namespace that a read
    naming none would not land in, so reading it by its address reads another
    namespace's document, or none."""
    t: Tenant = request.getfixturevalue(caller)
    listing = t.listing("core")
    hit = _search_hit(t, "core")
    assert "next" not in hit and hit["namespace"] == t.ns, hit
    if caller == "saves_elsewhere":
        unaddressed = render_next(
            NextCall(op="knowledge.get", arguments={"source_uri": t.uri}), listing
        )
        assert unaddressed is not None
        elsewhere = t.call("core", unaddressed["tool"], unaddressed["arguments"])
        assert elsewhere["found"] is False, elsewhere
    assert _read_by_address(t, "core", hit, listing) == _whole(t)


def _past_search(t: Tenant, toolset: str, at: datetime, listing: Listing) -> dict[str, Any]:
    """A by-name document search of the document as it stood at `at`, called as the
    connection calls `knowledge.search`."""
    sent = {
        "org": t.org,
        "namespace": t.ns,
        "query": f"{t.word} rota",
        "search_mode": "lexical",
        "known_as_of": at.isoformat(),
    }
    search = render_next(NextCall(op="knowledge.search", arguments=sent), listing)
    assert search is not None
    answer = t.call(toolset, search["tool"], search["arguments"])
    hits = [h for h in answer["results"] if h["source_uri"] == t.uri]
    assert hits, answer
    return dict(hits[0])


@pytest.mark.parametrize("toolset", TOOLSETS)
def test_a_kept_next_names_a_listed_tool_and_reads_whole(tenant: Tenant, toolset: str) -> None:
    """Fails when the `next` an MCP hit keeps (a read of the document at another time)
    names a tool the connection does not list, or, called as given, reads less than the
    whole document as it stood then."""
    time.sleep(1.05 - time.time() % 1)  # a second no write of the test shares
    at = datetime.now(UTC)
    listing = tenant.listing(toolset)
    hit = _past_search(tenant, toolset, at, listing)
    call = hit["next"]
    assert call["tool"] in listing.tools, (call, sorted(listing.tools))
    then = tenant.post("knowledge.get", source_uri=tenant.uri, known_as_of=at.isoformat())
    assert then["found"] is True, then
    assert _followed(tenant, toolset, call, listing) == then["content"] == _whole(tenant)


def _page(t: Tenant, toolset: str, call: dict[str, Any]) -> dict[str, Any]:
    """The structured answer of the page `call` names, once its list is readable: until
    then the page answers as an expired one, an error."""
    deadline = time.monotonic() + PAGE_WAIT_S
    params = {"name": call["tool"], "arguments": call["arguments"]}
    while True:
        result = t.mcp(toolset, "tools/call", params, CUT_BUDGET)
        if result.get("isError") is not True:
            return dict(result["structuredContent"])
        assert time.monotonic() < deadline, result
        time.sleep(0.2)


@pytest.mark.parametrize("toolset", ["core", "coding", "atomic"])
@pytest.mark.parametrize("op", ["search.query", "knowledge.search"])
def test_a_cut_reply_names_a_listed_page_that_serves_the_rest(
    tenant: Tenant, toolset: str, op: str
) -> None:
    """Fails when a search reply cut to the connection's budget names a `next` the
    listing does not show, or when that `next`, called as given and then each page's own
    until none is left, does not serve every hit of the uncut answer once, in its order."""
    for n in range(10):
        content = f"The {tenant.word} rota for log {n} starts at the north gate. " * 12
        tenant.post("knowledge.add", source_uri=f"doc://log-{n}", content=content)
    listing = tenant.listing(toolset)
    sent = {"query": f"{tenant.word} rota north gate", "top_k": 20}
    if op == "search.query":
        search: dict[str, Any] | None = {
            "tool": SEARCH_TOOL,
            "arguments": sent | {"sections": ["knowledge"]},
        }

        def hits(answer: dict[str, Any]) -> list[str]:
            return [h["ref"] for h in answer["knowledge"].get("results") or []]
    else:
        arguments = {"org": tenant.org, "namespace": tenant.ns, "namespace_scope": "this", **sent}
        search = render_next(NextCall(op=op, arguments=arguments), listing)

        def hits(answer: dict[str, Any]) -> list[str]:
            return [h["ref"] for h in answer.get("results") or []]

    assert search is not None and search["tool"] in listing.tools, search
    deadline = time.monotonic() + PAGE_WAIT_S
    # The uncut answer once every log is searchable: a write is once its insert lands.
    while len(whole := hits(tenant.call(toolset, search["tool"], search["arguments"]))) < 10:
        assert time.monotonic() < deadline, whole
        time.sleep(0.2)
    cut = tenant.call(toolset, search["tool"], search["arguments"], CUT_BUDGET)
    served = hits(cut)
    call = _continuation(cut)
    assert call is not None and len(served) < len(whole), cut.get("cut")
    for _ in range(MAX_STEPS):
        assert call["tool"] in listing.tools, (call, sorted(listing.tools))
        page = _page(tenant, toolset, call)
        served += hits(page)
        call = _continuation(page)
        if call is None:
            break
    else:
        pytest.fail(f"{MAX_STEPS} pages and still not done: {call}")
    assert served == whole
