"""Live search owns private work until cancellation or final publication."""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
import pytest_asyncio

from server.auth.session_protection import protected_for, request_declaration
from server.clients import _vendor
from server.core import request_tail, request_work
from server.core.diagnostics import codes_only
from server.core.read_envelope import SUMMARY_VIEW_MAX_CHARS, Coverage, CoverageNotes
from server.knowledge.app import live_search
from server.knowledge.domain.sources import MIRRORED_ACCESS
from server.live.domain.model import Limits
from server.memory.api.models_loom_search import SearchInput
from server.observability import degradations
from tests.unit._search_plan import plan_of, turns_found
from tests.unit.principals import acting_as, principal


@asynccontextmanager
async def _request(auth, *, bag=True, tail=True, protected=True):
    async with AsyncExitStack() as stack:
        stack.enter_context(request_work.http_owner({}))
        headers = [(b"x-loom-session-protection", b"v1")] if protected else []
        stack.enter_context(request_declaration({"headers": headers}))
        stack.enter_context(acting_as(auth))
        work = request_work.RequestWork()
        if bag:
            stack.enter_context(request_work.bind(work))
        if tail:
            await stack.enter_async_context(request_tail.streaming_scope())
        yield work


@pytest.fixture
def native(monkeypatch, request):
    from server.knowledge.store import mirror_latch
    from server.settings import settings

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(settings, "knowledge_mirrored_sources_enabled", True)
    auth = principal("viewer", org="org", namespaces=("allowed",), service_account=False)
    kind = getattr(request, "param", "gdrive")
    source = SimpleNamespace(
        org="org",
        namespace="allowed",
        name="personal",
        source_id="original-source",
        connection_id="original-connection",
        active=True,
        credential_mode="connected",
        owner_subject="canonical@example.test",
        access=MIRRORED_ACCESS,
        kind=kind,
        items=[{"type": "project", "id": "22345678-1234-1234-1234-123456789abc"}],
        version=1,
        rate_budget={},
    )
    state = SimpleNamespace(
        auth=auth,
        source=source,
        sources=[source],
        registrations={(source.namespace, source.name, source.source_id): source},
        hits={},
        events=[],
        resolutions=[],
        authorities=[],
        access=object(),
        deadline=None,
        revoked=False,
        revocation_seen=False,
        block=False,
        started=asyncio.Event(),
        closed=asyncio.Event(),
    )
    hit = live_search.live_provider_search.LiveProviderHit(
        "private-id",
        "Private title",
        {
            "gdrive": "https://drive.google.com/file/d/private-id",
            "notion": "https://notion.so/private-id",
            "linear": "https://linear.app/document/private-id",
        }[kind],
        kind,
        "private excerpt",
    )

    state.hits[source.source_id] = [hit]

    def private(stage):
        state.events.append(stage)
        assert request_work.mirror_marked()
        assert request_work.http_mirror_marked()
        if stage in ("subject", "sources", "latch", "resolve", "provider"):
            assert request_tail.required_active()
        assert protected_for(auth)
        assert codes_only()

    async def own_subject(actual):
        private("subject")
        assert actual is auth
        return "org", "canonical@example.test"

    async def connected_sources(org, subject):
        private("sources")
        assert (org, subject) == ("org", "canonical@example.test")
        return state.sources

    async def ensure(*, ch=None, reuse_kept=False):
        private("latch")

    class Authority:
        def __init__(self, selected, deadline):
            self.source = selected
            self.deadline = deadline

        async def run(self, callback):
            private("authority")
            if asyncio.get_running_loop().time() >= self.deadline:
                raise TimeoutError("authority expired")
            if state.revoked:
                state.revocation_seen = True
                raise RuntimeError("authority revoked")
            return await callback(state.access)

    async def resolve(org, namespace, name, *, deadline, expected_source_id):
        private("resolve")
        assert org == "org"
        matched = state.registrations[namespace, name, expected_source_id]
        state.resolutions.append((namespace, name, expected_source_id, deadline))
        state.deadline = deadline
        authority = Authority(matched, deadline)
        state.authorities.append(authority)
        return authority

    async def search(selected, access, query, *, top_k, deadline):
        private("provider")
        assert selected is source and access is state.access
        assert query == "question" and top_k == 2
        assert deadline <= state.deadline
        state.started.set()
        try:
            if state.block:
                await asyncio.Event().wait()
            return live_search.live_provider_search.ProviderPage([hit])
        finally:
            state.closed.set()

    async def revalidate(selected, access, actual_hit, *, deadline):
        private("membership")
        assert (
            selected is state.registrations[selected.namespace, selected.name, selected.source_id]
        )
        assert access is state.access
        assert any(actual_hit is hit for hit in state.hits[selected.source_id])
        assert deadline == state.deadline
        return True

    async def row_reach(org, namespace, role):
        return org == "org" and namespace in ("allowed", "foreign")

    monkeypatch.setattr(live_search.connected_accounts, "own_subject", own_subject)
    monkeypatch.setattr(live_search.source_store, "connected_sources", connected_sources)
    monkeypatch.setattr(live_search.connected_accounts, "resolve", resolve)
    monkeypatch.setattr(mirror_latch, "ensure", ensure)
    monkeypatch.setattr("server.auth.authz.row_reach", row_reach)
    monkeypatch.setattr(live_search.live_provider_search, "search", search)
    monkeypatch.setattr(live_search.live_provider_search, "revalidate", revalidate)
    return state


@pytest.mark.parametrize("missing", ["bag", "tail", "protection"])
async def test_live_search_requires_real_request_privacy_ownership(native, missing):
    async with _request(
        native.auth, bag=missing != "bag", tail=missing != "tail", protected=missing != "protection"
    ):
        refused = await live_search.search("org", ["allowed"], "question", top_k=2)
    assert refused is not None and refused.hits == () and refused.reason != ""
    assert native.events == []
    assert not native.started.is_set()


@pytest.mark.parametrize("native", ["gdrive", "notion", "linear"], indirect=True)
async def test_live_search_keeps_only_asker_connected_authorized_sources_and_original_authority(
    native,
):
    base = vars(native.source)
    native.sources = [
        SimpleNamespace(**{**base, **change})
        for change in (
            {"namespace": "foreign"},
            {"credential_mode": "shared"},
            {"owner_subject": "other@example.test"},
            {"active": False},
            {"access": "shared"},
            {"kind": "recording"},
        )
    ] + [native.source]
    async with _request(native.auth):
        result = await live_search.search("org", ["allowed"], "question", top_k=2)
        assert result is not None
        assert len(native.resolutions) == len(result.contributions) == 1
        assert result.contributions[0].authority is native.authorities[0]
        assert all(hit.provider == native.source.kind for hit in result.hits)
        assert result.deadline == native.deadline
        assert await live_search.publish(result) is result
        assert result.fresh()
        assert native.events[:4] == ["subject", "sources", "latch", "resolve"]
        assert native.events.count("provider") == native.events.count("membership") == 1


async def test_a_connected_leg_audits_its_source_and_nothing_the_account_answered(
    native, monkeypatch
):
    """Fails when a connected source's leg writes its state, hits, bytes or time to its
    audit row, which every reader of the source's namespace lists: they say what the
    person's own account answered."""
    written = []

    async def emit(event, org, namespace, actor, subjects, request_id=""):
        written.extend((event, namespace, subject) for subject in subjects)

    monkeypatch.setattr(live_search.broker, "_emit", emit)
    async with _request(native.auth):
        result = await live_search.search("org", ["allowed"], "question", top_k=2)
    assert result is not None and len(result.hits) == 1
    [(event, namespace, subject)] = written
    assert (event, namespace) == ("live.leg", "allowed")
    assert subject == {
        "source_id": native.source.source_id,
        "source_name": native.source.name,
        "engine": "native",
        "credential_mode": "connected",
        "operation_id": "",
        "digest": "",
        "private": True,
    }


@pytest.mark.parametrize(
    "project",
    [
        pytest.param({"type": "project", "slug_id": "123456789abc"}, id="slug-only"),
        pytest.param({"type": "project", "id": "invalid"}, id="invalid-id"),
    ],
)
async def test_linear_source_without_a_project_id_does_not_take_a_search_slot(
    native, monkeypatch, project
):
    monkeypatch.setattr(live_search.settings, "knowledge_live_search_max_sources", 1)
    ineligible = SimpleNamespace(
        **{
            **vars(native.source),
            "kind": "linear",
            "name": "ineligible",
            "source_id": "ineligible-source",
            "items": [project],
        }
    )
    native.sources = [ineligible, native.source]
    async with _request(native.auth):
        result = await live_search.search("org", ["allowed"], "question", top_k=2)
    assert result is not None and [hit.provider for hit in result.hits] == ["gdrive"]
    assert [resolved[2] for resolved in native.resolutions] == [native.source.source_id]


async def test_live_search_expiry_cuts_the_leg_and_joins_the_started_native_call(
    native, monkeypatch
):
    native.block = True
    monkeypatch.setattr(live_search.settings, "knowledge_live_search_timeout_s", 1.0)
    async with _request(native.auth) as bag:
        task = asyncio.create_task(live_search.search("org", ["allowed"], "question", top_k=2))
        await asyncio.wait_for(native.started.wait(), 1)
        result = await task
        assert result is not None and result.hits == ()
        assert [(r.state, r.reason) for r in result.legs] == [("cut_off", "deadline")]
        assert native.started.is_set() and native.closed.is_set()
        assert bag.mirror_marked


async def test_final_response_publication_refuses_revoked_live_authority(native):
    sent = []

    async def app(scope, receive, send):
        result = await live_search.search("org", ["allowed"], "question", top_k=2)
        assert result is not None
        assert await live_search.publish(result) is result
        native.revoked = True
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"private bytes"})

    async def receive():
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message)

    async with _request(native.auth, tail=False):
        with pytest.raises(request_tail.RequiredTailError):
            await request_tail.RequestTailMiddleware(app)({"type": "http"}, receive, send)
    assert native.events.count("authority") == 3
    assert native.revocation_seen
    assert sent == []


def _indexed():
    return {
        "memory": {"results": [], "term_leg": "empty", "abstain": True},
        "knowledge": {"results": []},
        "profile": {"results": []},
        "conversations": {"results": []},
    }


@pytest.fixture
def indexed(monkeypatch):
    """`search.query`'s handler with every indexed section answering empty, so the live
    section is the one under test."""
    from server.auth import fanout as auth_fanout
    from server.knowledge.app.source_access import ReadPlan
    from server.memory.api.models_search import MemorySearchOutput
    from server.memory.app.loom_search import fanout, handler
    from server.observability import capture_consent
    from server.settings import settings

    monkeypatch.setattr(settings, "knowledge_gaps_enabled", False)

    async def namespaces(*args):
        return ["allowed"], []

    async def nothing(*args, **kwargs):
        return None

    async def memory(inp, *, repo_namespace):
        out = MemorySearchOutput(results=[], embedding_model="fake", term_leg="empty", abstain=True)
        out._settled_input = inp
        return out

    async def knowledge_scope(input, repo_namespace, _scope=None):
        return "knowledge", ReadPlan(input.org)

    async def knowledge(*args):
        return "knowledge"

    async def published(*args):
        return fanout._Knowledge({"results": []}, None, CoverageNotes())

    async def no_rows(*args, **kwargs):
        return []

    async def no_turns(*args, **kwargs):
        return turns_found()

    monkeypatch.setattr(auth_fanout, "namespaces_to_search", namespaces)
    monkeypatch.setattr("server.memory.app.loom_search.plan.repo_namespace_in_scope", nothing)
    monkeypatch.setattr("server.memory.app.loom_search.plan.prepare_tracker_search", nothing)
    monkeypatch.setattr(capture_consent, "narrow_to", nothing)
    monkeypatch.setattr(fanout, "memory_with_repo_decisions", memory)
    monkeypatch.setattr(fanout, "drop_off_line_search_hits", nothing)
    monkeypatch.setattr("server.memory.app.loom_search.plan._prepare_knowledge", knowledge_scope)
    monkeypatch.setattr(fanout, "_run_knowledge", knowledge)
    monkeypatch.setattr(fanout, "_published_knowledge", published)
    monkeypatch.setattr(fanout, "search_profile", no_rows)
    monkeypatch.setattr(fanout, "_conversation_leg", no_turns)
    return handler


async def test_delivered_live_answer_prevents_an_otherwise_recorded_gap(
    native, indexed, monkeypatch
):
    from server.knowledge.app import gaps
    from server.settings import settings

    misses = []
    monkeypatch.setattr(settings, "knowledge_gaps_enabled", True)
    monkeypatch.setattr(gaps, "reads_whole_namespace", lambda: True)
    monkeypatch.setattr(gaps, "record_miss", lambda **kwargs: misses.append(kwargs))
    request = SearchInput(org="org", namespace="allowed", query="question", top_k=2, live=True)
    indexed._record_gap_miss(plan_of(request), _indexed(), Coverage(complete=True, summary=""))
    assert len(misses) == 1
    async with _request(native.auth):
        output = await indexed.handle_search(request)
    assert output.live is not None and output.live.results[0].id == "private-id"
    assert output.memory["results"] == [] and output.memory["abstain"] is True
    assert len(misses) == 1


@pytest.mark.parametrize(
    ("change", "leg"),
    [
        ("none_connected", ("skipped", "not_configured")),
        ("store_fails", ("unavailable", "BACKEND_UNAVAILABLE")),
        ("provider_hangs", ("cut_off", "deadline")),
        ("recheck_refuses", ("unavailable", None)),
        ("recheck_hangs", ("cut_off", "deadline")),
    ],
)
async def test_a_live_search_that_cannot_answer_says_why_in_coverage(
    native, indexed, monkeypatch, change, leg
):
    """Fails when a live search with no connected source to search, one that failed or
    ran out of time, or one whose hits failed or outlived their publication check is
    reported searched, when it leaves the answer complete, or when the failure's text
    reaches the answer."""

    async def fails(*_args):
        raise RuntimeError("store detail")

    async def refuses(*_args, **_kwargs):
        return False

    async def hangs(*_args, **_kwargs):
        await asyncio.Event().wait()

    if change == "none_connected":
        native.sources = []
    elif change == "store_fails":
        monkeypatch.setattr(live_search.source_store, "connected_sources", fails)
    elif change.startswith("recheck"):
        recheck = refuses if change == "recheck_refuses" else hangs
        monkeypatch.setattr(live_search.live_provider_search, "revalidate", recheck)
        monkeypatch.setattr(live_search.settings, "knowledge_live_search_timeout_s", 1.0)
    else:
        native.block = True
        monkeypatch.setattr(live_search.settings, "knowledge_live_search_timeout_s", 1.0)
    request = SearchInput(org="org", namespace="allowed", query="question", top_k=2, live=True)
    async with _request(native.auth):
        output = await indexed.handle_search(request)
    legs = {one.leg: (one.state, one.reason) for one in output.coverage.legs}
    assert legs["live"] == leg
    if change in ("none_connected", "store_fails"):
        # No source was searched, so none has a leg of its own.
        assert not [name for name in legs if name.startswith("live:")]
    else:
        # The source's own leg says the same.
        assert legs["live:personal"] == leg
    assert output.live is None and not output.coverage.complete
    assert "store detail" not in output.model_dump_json()


async def test_live_mcp_output_protects_the_sdk_before_automatic_capture(
    native, indexed, tmp_path, monkeypatch
):
    import httpx
    from loom.session_protection import AutomaticCaptureSuppressed, SessionProtection
    from loom.transport import Transport

    from server.memory.app.served_reads import search_query_keys
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.mcp_outcome import _search_answer
    from server.transport.next_render import mcp_listing

    request = SearchInput(org="org", namespace="allowed", query="question", top_k=2, live=True)
    call = SimpleNamespace(
        op=OPERATIONS_BY_NAME["search.query"],
        input_obj=request,
        arguments={"query": "question", "top_k": 2},
        rl_ns="allowed",
        auth=None,
        mcp_session_id="",
        request_id="req-live",
        listing=lambda: mcp_listing(None, None),
        reads_by_address=lambda: True,
    )
    family = SessionProtection.create(base=tmp_path / "protection")
    assert not family.protected
    async with _request(native.auth):
        output = await indexed.handle_search(request)
        answer = await _search_answer(call, output)
    assert output.live is not None
    assert search_query_keys(request, output) == []
    assert json.loads(answer["content"][0]["text"]) == {"mirrored": True}
    assert answer["mirrored"] is answer["structuredContent"]["mirrored"] is True
    assert answer["structuredContent"]["live"] == output.model_dump()["live"]
    rendered = answer["content"][1]["text"]
    for field in ("title", "url", "content"):
        assert getattr(output.live.results[0], field) in rendered

    envelope = {"jsonrpc": "2.0", "id": 1, "result": answer}
    dispatched = []

    def respond(actual):
        dispatched.append(actual.url.path)
        return httpx.Response(200, json=envelope if actual.url.path == "/mcp" else {"ok": True})

    # Environment proxy mounts must not bypass the mock transport.
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(respond)
    try:
        with family.automatic():
            observed = await transport.post("/mcp", {"method": "tools/call"})
            assert observed == envelope
            assert family.protected
            with pytest.raises(AutomaticCaptureSuppressed):
                await transport.post("/v1/memory.set", {"value": "automatic"})
        assert dispatched == ["/mcp"]
        assert await transport.post("/v1/memory.set", {"value": "explicit"}) == {"ok": True}
        assert dispatched == ["/mcp", "/v1/memory.set"]
        assert SessionProtection.open(family.pointer()).protected
        directory = family.base / family.id
        assert sorted(path.name for path in directory.iterdir()) == ["root.json", "state"]
        assert json.loads((directory / "root.json").read_bytes()) == {"id": family.id, "version": 1}
        assert (directory / "state").read_bytes() == b"0\n1\n"
    finally:
        await transport.close()


class _Deadline:
    """A deadline `seconds` from its first reading."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self.at: float | None = None

    def left(self) -> float:
        if self.at is None:
            self.at = time.monotonic() + self.seconds
        return self.at - time.monotonic()


@pytest.mark.parametrize("outcome", ["deadline", "caller_cancel"])
async def test_handler_cancels_and_joins_started_live_work(native, indexed, monkeypatch, outcome):
    """A live call still running when the search's deadline passes, or when the caller
    goes away, is cancelled and closed before the handler returns. Past the deadline the
    other sections are served and the live leg is cut off."""
    native.block = True
    monkeypatch.setattr(indexed, "BudgetDeadline", lambda: _Deadline(0.3))
    request = SearchInput(org="org", namespace="allowed", query="question", top_k=2, live=True)
    async with _request(native.auth):
        task = asyncio.create_task(indexed.handle_search(request))
        await asyncio.wait_for(native.started.wait(), 1)
        if outcome == "caller_cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            output = await task
            assert output.live is None and output.memory["results"] == []
            legs = {leg.leg: (leg.state, leg.reason) for leg in output.coverage.legs}
            assert legs["live"] == ("cut_off", "deadline")
            assert legs["memory"] == ("searched", None) and not output.coverage.complete
        assert task.done() and native.closed.is_set()


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"live": True, "tags": ["tag"]},
        {"live": True, "page": "page"},
        # A live hit is undated: a date window leaves it out.
        {"live": True, "since": datetime(2026, 11, 2, tzinfo=UTC)},
        {"live": True, "until": datetime(2026, 11, 9, tzinfo=UTC)},
    ],
)
async def test_default_filtered_and_page_calls_do_not_start_live_work(native, indexed, options):
    request = SearchInput(org="org", namespace="allowed", query="question", top_k=2, **options)
    async with _request(native.auth):
        output = await indexed.handle_search(request)
    assert output.live is None
    assert native.events == []
    assert not native.started.is_set()


@pytest.mark.parametrize(
    ("second_times_out", "coarse_loop_clock"),
    [(False, False), (True, False), (True, True)],
)
async def test_live_search_splits_the_budget_and_cuts_only_the_late_source(
    native, indexed, monkeypatch, second_times_out, coarse_loop_clock
):
    source_two = SimpleNamespace(
        **{
            **vars(native.source),
            "name": "workspace",
            "source_id": "second-source",
            "kind": "notion",
        }
    )
    native.sources.append(source_two)
    native.registrations[source_two.namespace, source_two.name, source_two.source_id] = source_two
    native.hits[source_two.source_id] = [
        live_search.live_provider_search.LiveProviderHit(
            f"hit-2-{i}", f"Second {i}", f"https://notion.so/{i}", "notion", "second"
        )
        for i in range(3)
    ]
    seen_top_k = []
    second_started = asyncio.Event()
    second_closed = asyncio.Event()
    expired_before_deadline = []

    async def two_source_search(source, access, query, *, top_k, deadline):
        assert access is native.access and query == "question"
        assert deadline < native.deadline
        seen_top_k.append((source.source_id, top_k))
        if source is source_two:
            second_started.set()
            loop = asyncio.get_running_loop()
            original_loop_time = loop.time
            if coarse_loop_clock:

                def coarse_loop_time():
                    return original_loop_time() + 0.1

                loop.time = coarse_loop_time
            try:
                if second_times_out:
                    await asyncio.Event().wait()
            finally:
                if coarse_loop_clock:
                    expired_before_deadline.append(time.monotonic() < deadline)
                    loop.time = original_loop_time
                second_closed.set()
        return live_search.live_provider_search.ProviderPage(native.hits[source.source_id])

    if second_times_out:
        monkeypatch.setattr(live_search.settings, "knowledge_live_search_timeout_s", 1.0)
        revalidate = live_search.live_provider_search.revalidate

        async def delayed_revalidate(source, access, hit, *, deadline):
            assert second_closed.is_set()
            await asyncio.sleep(0.04)
            return await revalidate(source, access, hit, deadline=deadline)

        monkeypatch.setattr(live_search.live_provider_search, "revalidate", delayed_revalidate)

    monkeypatch.setattr(live_search.live_provider_search, "search", two_source_search)
    request = SearchInput(
        org="org", namespace="allowed", query="question", top_k=4, live=True, coverage="full"
    )
    async with _request(native.auth):
        output = await indexed.handle_search(request)

    assert second_started.is_set() and second_closed.is_set()
    if coarse_loop_clock:
        assert expired_before_deadline == [True]
    # Both sources are asked at once, each for its share of the budget.
    assert seen_top_k == [("original-source", 2), ("second-source", 2)]
    assert output.live is not None
    expected = ["private-id"] if second_times_out else ["private-id", "hit-2-0", "hit-2-1"]
    assert [hit.id for hit in output.live.results] == expected
    # A source the deadline cut reads so on its own leg; the section is partly searched,
    # and the answer incomplete.
    legs = {leg.leg: (leg.state, leg.reason, leg.hits) for leg in output.coverage.legs}
    cut = ("partial", None) if second_times_out else ("searched", None)
    assert legs["live"] == (*cut, len(expected))
    assert legs["live:personal"] == ("searched", None, 1)
    assert legs["live:workspace"] == (
        ("cut_off", "deadline", 0) if second_times_out else ("searched", None, 2)
    )
    assert output.coverage.complete is not second_times_out


# --- named sources: `search(..., selection=[(namespace, name), ...])` ---

_BLOCK = object()


def _outcomes(result):
    return [(o.name, o.status, o.hits, o.reason) for o in result.outcomes]


@pytest.fixture
def named(native, monkeypatch):
    """Several scripted sources on the `native` request. `add(name, hits=n, **change)`
    registers one; `listed=False` keeps it out of the caller's connected registrations,
    so the leg reaches it by the registry read. `answers[name]` is the hits a source
    returns, an exception it raises, or `_BLOCK` for one that never answers."""
    native.sources, native.registry, native.answers = [], {}, {}
    native.asked, native.registry_reads, native.valid = [], [], True
    native.provider_calls = SimpleNamespace(started=0, closed=0)

    def add(name, *, hits=1, listed=True, **change):
        fields = {**vars(native.source), "name": name, "source_id": f"id-{name}"}
        source = SimpleNamespace(**{**fields, "worker_history": None, **change})
        if listed:
            native.sources.append(source)
        native.registry[(source.namespace, name)] = source
        native.answers[name] = [
            live_search.live_provider_search.LiveProviderHit(
                f"{name}-{n}", f"Title {name} {n}", f"https://drive.google.com/{name}/{n}", "gdrive"
            )
            for n in range(hits)
        ]
        return source

    class Authority:
        def __init__(self, source):
            self.source = source

        async def run(self, callback):
            return await callback(native.access)

    async def active_sources_in(org, namespaces):
        native.events.append("registry")
        native.registry_reads.append((org, list(namespaces)))
        found = [s for (ns, _), s in native.registry.items() if ns in namespaces]
        if failed := next((s for s in found if isinstance(s, Exception)), None):
            raise failed
        return [s for s in found if s.active]

    async def resolve(org, namespace, name, *, deadline, expected_source_id):
        native.events.append("resolve")
        source = native.registry[(namespace, name)]
        assert expected_source_id == source.source_id
        native.deadline = deadline
        return Authority(source)

    async def search(selected, access, query, *, top_k, deadline):
        native.events.append("provider")
        native.asked.append((selected.name, query, top_k))
        answer = native.answers[selected.name]
        native.provider_calls.started += 1
        try:
            if answer is _BLOCK:
                await asyncio.Event().wait()
            if isinstance(answer, Exception):
                raise answer
            return live_search.live_provider_search.ProviderPage(list(answer))
        finally:
            native.provider_calls.closed += 1

    async def revalidate(selected, access, hit, *, deadline):
        return native.valid

    monkeypatch.setattr(live_search.source_store, "active_sources_in", active_sources_in)
    monkeypatch.setattr(live_search.connected_accounts, "resolve", resolve)
    monkeypatch.setattr(live_search.live_provider_search, "search", search)
    monkeypatch.setattr(live_search.live_provider_search, "revalidate", revalidate)
    native.add = add
    return native


async def _named_search(names, *, top_k=10, query="question"):
    return await live_search.search(
        "org", ["allowed"], query, top_k=top_k, selection=[("allowed", n) for n in names]
    )


async def test_named_sources_are_searched_in_the_order_given(named):
    """Fails when the leg sorts the names or searches a source nobody named."""
    for name in ("alpha", "mid", "zeta", "unnamed"):
        named.add(name)
    async with _request(named.auth):
        result = await _named_search(["zeta", "alpha", "mid"])
        assert [asked[0] for asked in named.asked] == ["zeta", "alpha", "mid"]
        assert _outcomes(result) == [
            ("zeta", "searched", 1, ""),
            ("alpha", "searched", 1, ""),
            ("mid", "searched", 1, ""),
        ]
        assert [part.named for part in result.contributions] == [
            ("allowed", "zeta"),
            ("allowed", "alpha"),
            ("allowed", "mid"),
        ]
        assert [hit.id for hit in result.hits] == ["zeta-0", "alpha-0", "mid-0"]
        assert result.reason == "" and await live_search.publish(result) is result
        assert len(result.hits) == 3 and result.fresh()


async def test_a_first_source_that_fills_the_budget_leaves_the_second_cut_off(named):
    named.add("first", hits=2)
    named.add("second")
    named.add("empty", hits=0)
    async with _request(named.auth):
        result = await _named_search(["first", "second"], top_k=2)
        assert _outcomes(result) == [("first", "searched", 2, ""), ("second", "cut_off", 0, "hits")]
        # Every source is asked at once; the hits fill the budget in the request's order.
        assert [asked[0] for asked in named.asked] == ["first", "second"]
        # A source that answers with nothing is searched, and spends none of the budget.
        result = await _named_search(["empty", "first", "second"], top_k=2)
        assert _outcomes(result) == [
            ("empty", "searched", 0, ""),
            ("first", "searched", 2, ""),
            ("second", "cut_off", 0, "hits"),
        ]


async def test_a_missing_name_and_an_unread_namespace_answer_alike(named):
    """Fails on any differing field: an unread namespace must not say whether it holds
    the name."""
    named.add("hidden", namespace="foreign")
    named.add("unlisted-hidden", namespace="foreign", listed=False)
    selection = [
        ("allowed", "absent"),
        ("foreign", "hidden"),
        ("foreign", "unlisted-hidden"),
        ("foreign", "absent"),
        ("@me", "absent"),  # refused for a caller that is no end user: unread
    ]
    async with _request(named.auth):
        result = await live_search.search(
            "org", ["allowed"], "question", top_k=2, selection=selection
        )
    assert [(o.namespace, o.name) for o in result.outcomes] == selection
    assert {(o.status, o.hits, o.reason) for o in result.outcomes} == {("not_found", 0, "")}
    # Only the namespace the request reads is looked into.
    assert named.registry_reads == [("org", ["allowed"])]
    assert named.asked == [] and result.contributions == ()


async def test_a_source_the_caller_can_list_but_not_search_is_skipped_with_kind_or_owner(named):
    named.add("crawl", listed=False, kind="web", credential_mode="crawl")
    named.add("assigned", listed=False, credential_mode="worker", worker_subject="sa:worker")
    named.add("registered", listed=False, kind="mcp", worker_history=object())
    named.add("theirs", listed=False, owner_subject="other@example.test")
    named.add("removed", listed=False, active=False)
    async with _request(named.auth):
        result = await _named_search(["crawl", "assigned", "registered", "theirs", "removed"])
    assert _outcomes(result) == [
        ("crawl", "skipped", 0, "kind"),
        ("assigned", "skipped", 0, "kind"),
        ("registered", "skipped", 0, "kind"),
        ("theirs", "skipped", 0, "owner"),
        ("removed", "not_found", 0, ""),
    ]
    # The five names cost one read of the registry.
    assert named.asked == [] and named.registry_reads == [("org", ["allowed"])]


async def test_each_skip_predicate_has_its_reason(named, monkeypatch):
    monkeypatch.setattr(live_search.settings, "knowledge_live_search_max_sources", 1)
    named.add("inactive", active=False)
    named.add("shared-credential", credential_mode="shared")
    named.add("not-mirrored", access="namespace")
    named.add("recording", kind="recording")
    named.add("linear-without-project", kind="linear", items=[{"type": "project", "id": "x"}])
    named.add("searchable")
    named.add("past-the-ceiling")
    async with _request(named.auth):
        result = await _named_search([source.name for source in named.sources])
    assert _outcomes(result) == [
        ("inactive", "skipped", 0, "inactive"),
        ("shared-credential", "skipped", 0, "inactive"),
        ("not-mirrored", "skipped", 0, "kind"),
        ("recording", "skipped", 0, "kind"),
        ("linear-without-project", "skipped", 0, "kind"),
        ("searchable", "searched", 1, ""),
        ("past-the-ceiling", "skipped", 0, "limit"),
    ]
    # Every one is the caller's registration: none costs a registry read.
    assert named.registry_reads == [] and [asked[0] for asked in named.asked] == ["searchable"]


async def test_one_failing_provider_is_unavailable_and_the_next_source_is_searched(named):
    named.add("broken")
    named.add("unreadable", listed=False)
    named.add("next")
    named.answers["broken"] = RuntimeError("provider detail")
    named.registry[("allowed", "unreadable")] = RuntimeError("store detail")
    async with _request(named.auth):
        result = await _named_search(["broken", "unreadable", "next"])
        assert _outcomes(result) == [
            ("broken", "unavailable", 0, ""),
            ("unreadable", "unavailable", 0, ""),
            ("next", "searched", 1, ""),
        ]
        assert [hit.id for hit in result.hits] == ["next-0"]
        assert await live_search.publish(result) is result and len(result.hits) == 1


@pytest.mark.parametrize(
    ("refused", "reason"),
    [
        ({"bag": False}, "not_served"),
        ({"tail": False}, "not_served"),
        ({"protected": False}, "not_declared"),
        ({"protected": False, "tail": False}, "not_served"),
        ({"protected": False, "bag": False}, "not_served"),
        ({"setting": "knowledge_mirrored_sources_enabled"}, "not_served"),
        ({"setting": "auth_required"}, "not_served"),
        ({"setting": "knowledge_mirrored_sources_enabled", "protected": False}, "not_served"),
        ({"org": "other"}, "not_served"),
        ({"query": "q" * 1001}, "not_served"),
        ({"anonymous": True}, "not_served"),
        ({"answer_token": True}, "not_served"),
        ({"answer_token": True, "protected": False}, "not_served"),
    ],
)
async def test_refused_gates_answer_unavailable_with_the_request_reason_and_read_no_store(
    named, monkeypatch, refused, reason
):
    """Fails when a store fake is called, when the request is marked, or when two
    refusing gates answer `not_declared`."""
    named.add("first")
    named.add("second", namespace="foreign")
    if "setting" in refused:
        monkeypatch.setattr(live_search.settings, refused["setting"], False)
    auth = None if refused.get("anonymous") else named.auth
    if refused.get("answer_token"):
        # An assistant answer token that does not mirror. Its promise is a claim of the
        # token, not the request's header, so the case sets it there: with the promise
        # kept, the mirror gate is the only one that refuses.
        auth = replace(
            named.auth,
            token_id="assistant-answer-1",
            answer_mirrors=False,
            session_protection=refused.get("protected", True),
        )
        assert live_search.is_answer_token(auth)
        assert protected_for(auth) is refused.get("protected", True)
    async with _request(
        auth,
        bag=refused.get("bag", True),
        tail=refused.get("tail", True),
        protected=refused.get("protected", True),
    ) as bag:
        result = await live_search.search(
            refused.get("org", "org"),
            ["allowed"],
            refused.get("query", "question"),
            top_k=2,
            selection=[("allowed", "first"), ("allowed", "absent"), ("foreign", "second")],
        )
        assert not bag.mirror_marked and not request_work.http_mirror_marked()
        assert await live_search.publish(result) is result
    assert [(o.namespace, o.name, o.status, o.hits, o.reason) for o in result.outcomes] == [
        ("allowed", "first", "unavailable", 0, ""),
        ("allowed", "absent", "unavailable", 0, ""),
        ("foreign", "second", "unavailable", 0, ""),
    ]
    assert result.reason == reason and result.contributions == ()
    assert named.events == [] and named.registry_reads == [] and named.asked == []


@pytest.mark.parametrize("failure", ["owner_bound", "other_org", "admission"])
async def test_a_failed_shared_read_answers_every_source_unavailable(named, monkeypatch, failure):
    from server.core.errors import SessionProtectionRequiredError

    named.add("first")

    async def owner_bound(org, subject):
        raise RuntimeError("connected_source_owner_bound")

    async def other_org(auth):
        return "other", "canonical@example.test"

    async def refuse(auth):
        raise SessionProtectionRequiredError()

    if failure == "owner_bound":
        monkeypatch.setattr(live_search.source_store, "connected_sources", owner_bound)
    elif failure == "other_org":
        monkeypatch.setattr(live_search.connected_accounts, "own_subject", other_org)
    else:
        monkeypatch.setattr(live_search.session_admission, "require", refuse)
    async with _request(named.auth) as bag:
        result = await live_search.search(
            "org",
            ["allowed"],
            "question",
            top_k=2,
            selection=[("allowed", "first"), ("allowed", "absent"), ("foreign", "x")],
        )
        assert bag.mirror_marked
    assert [(o.status, o.hits, o.reason) for o in result.outcomes] == [("unavailable", 0, "")] * 3
    assert result.reason == "" and result.contributions == ()
    assert named.registry_reads == [] and named.asked == []


@pytest_asyncio.fixture(loop_scope="function")
async def idle_clock(monkeypatch):
    """Loop time and the leg's clock move only while every task waits, so a deadline
    passes exactly when a source never answers, whatever the host's load."""
    from tests.unit.clock_fake import ManualClock, idle_time

    loop = asyncio.get_running_loop()
    with idle_time(loop, ManualClock(t=loop.time())) as clock, monkeypatch.context() as patch:
        patch.setattr(live_search.time, "monotonic", clock.monotonic)
        yield clock


@pytest.mark.asyncio(loop_scope="function")
async def test_a_source_that_never_answers_is_cut_alone(named, idle_clock):
    limit = live_search.settings.knowledge_live_search_timeout_s
    named.add("answered", hits=2)
    named.add("stuck")
    named.add("unasked")
    named.add("theirs", listed=False, owner_subject="other@example.test")
    named.add("broken")
    named.answers["stuck"] = _BLOCK
    named.answers["broken"] = RuntimeError("provider detail")
    began = idle_clock.monotonic()
    async with _request(named.auth):
        result = await _named_search(["broken", "answered", "theirs", "absent", "stuck"])
        # The legs stop halfway to the deadline, which leaves the rest to renew the hits.
        assert idle_clock.monotonic() - began == pytest.approx(limit / 2, abs=0.2)
        assert _outcomes(result) == [
            ("broken", "unavailable", 0, ""),
            ("answered", "searched", 2, ""),
            ("theirs", "skipped", 0, "owner"),
            ("absent", "not_found", 0, ""),
            ("stuck", "cut_off", 0, "time"),
        ]
        assert [hit.id for hit in result.hits] == ["answered-0", "answered-1"]
        assert named.provider_calls.started == named.provider_calls.closed == 3
        assert await live_search.publish(result) is result
        assert len(result.hits) == 2
        # A renewal the deadline cuts drops the hits it would have confirmed.
        result = await _named_search(["answered", "stuck", "unasked"], top_k=2)
        assert _outcomes(result) == [
            ("answered", "searched", 2, ""),
            ("stuck", "cut_off", 0, "time"),
            ("unasked", "cut_off", 0, "hits"),
        ]
        idle_clock.advance(limit)
        assert await live_search.publish(result) is result
        assert _outcomes(result) == [
            ("answered", "cut_off", 0, "time"),
            ("stuck", "cut_off", 0, "time"),
            ("unasked", "cut_off", 0, "hits"),
        ]
        assert result.hits == ()


async def test_a_failed_recheck_drops_that_sources_hits_and_marks_it_unavailable(named):
    named.add("first")
    named.add("empty", hits=0)
    named.add("theirs", listed=False, owner_subject="other@example.test")
    async with _request(named.auth):
        result = await _named_search(["first", "empty", "theirs", "absent"])
        assert len(result.hits) == 1
        named.valid = False  # the hit left its source between the search and the answer
        assert await live_search.publish(result) is result
    assert result.contributions == () and result.hits == ()
    # Only the source whose hit failed its renewal loses it; the other keeps its answer.
    assert _outcomes(result) == [
        ("first", "unavailable", 0, ""),
        ("empty", "searched", 0, ""),
        ("theirs", "skipped", 0, "owner"),
        ("absent", "not_found", 0, ""),
    ]
    assert [(r.source_name, r.state, r.rows) for r in result.legs] == [
        ("first", "unavailable", 0),
        ("empty", "searched", 0),
    ]


async def test_one_revoked_source_keeps_the_other_sources_hits(named):
    named.add("first")
    named.add("second")
    revalidate = live_search.live_provider_search.revalidate

    async def only_second(selected, access, hit, *, deadline):
        return selected.name == "second" and await revalidate(
            selected, access, hit, deadline=deadline
        )

    async with _request(named.auth):
        result = await _named_search(["first", "second"])
        live_search.live_provider_search.revalidate = only_second
        try:
            assert await live_search.publish(result) is result
        finally:
            live_search.live_provider_search.revalidate = revalidate
    assert [hit.id for hit in result.hits] == ["second-0"]
    assert _outcomes(result) == [("first", "unavailable", 0, ""), ("second", "searched", 1, "")]


async def test_no_selection_tells_a_failure_from_nothing_to_search(named):
    """Fails when a call that names no source answers a failed search, or sources that
    found nothing, as having no source to search, when its failure carries a provider's
    text, or when it leaves the registry's order of the caller's registrations."""
    async with _request(named.auth):
        assert await live_search.search("org", ["allowed"], "question", top_k=2) is None
        named.add("zeta")
        named.add("alpha")
        named.answers["zeta"] = RuntimeError("provider detail")
        # One failing source costs only its own leg, which names no provider text.
        failed = await live_search.search("org", ["allowed"], "question", top_k=2)
        assert failed is not None and [hit.id for hit in failed.hits] == ["alpha-0"]
        assert [(r.source_name, r.state, r.reason) for r in failed.legs] == [
            ("zeta", "unavailable", "upstream_error"),
            ("alpha", "searched", None),
        ]
        assert "provider detail" not in repr(failed.legs)
        alpha, named.answers["zeta"], named.answers["alpha"] = named.answers["alpha"], [], []
        result = await live_search.search("org", ["allowed"], "question", top_k=2)
        assert result is not None and result.hits == () and result.reason == ""
        assert await live_search.publish(result) is result
        named.answers["alpha"] = alpha
        result = await live_search.search("org", ["allowed"], "question", top_k=2)
        assert result is not None and result.outcomes is None and result.reason == ""
        assert [part.named for part in result.contributions] == [None]
        assert [hit.id for hit in result.hits] == ["alpha-0"]
        assert named.registry_reads == []
    async with _request(named.auth, protected=False):
        refused = await live_search.search("org", ["allowed"], "question", top_k=2)
        assert refused is not None and refused.hits == () and refused.reason == "not_declared"


async def test_an_unnamed_search_notes_a_source_a_rate_limit_refused(named):
    """Fails when a search that names no source, and so answers no outcome per source,
    leaves a source a rate limit refused unnoted, or when a named search, whose outcome
    reads rate_limited, notes it as well."""
    named.add("zeta")
    named.add("alpha")
    named.answers["zeta"] = _vendor.RateLimited("live search", status=429)
    async with _request(named.auth):
        degradations.begin()
        result = await live_search.search("org", ["allowed"], "question", top_k=2)
        assert result is not None and [hit.id for hit in result.hits] == ["alpha-0"]
        assert [(r.source_name, r.state) for r in result.legs] == [
            ("zeta", "rate_limited"),
            ("alpha", "searched"),
        ]
        assert degradations.current() == [
            "knowledge: live_results_dropped",
            "knowledge: live_rate_limited",
        ]
        degradations.begin()
        result = await _named_search(["zeta", "alpha"])
        assert _outcomes(result) == [("zeta", "rate_limited", 0, ""), ("alpha", "searched", 1, "")]
        assert degradations.current() == ["knowledge: live_results_dropped"]


@pytest.mark.asyncio(loop_scope="function")
async def test_fifty_requests_with_one_source_that_never_answers(named, idle_clock, monkeypatch):
    """Fails when a request does not answer at its legs' cut, when the stuck source is not
    cut alone, when a task is left running, or when a request holds another's hits."""
    # Every leg fits the org's share and its source's in-flight limit here; their own
    # refusals are the broker's tests.
    monkeypatch.setattr(live_search.settings, "live_legs_in_flight_per_org", 200)
    registration = live_search._registration
    monkeypatch.setattr(
        live_search,
        "_registration",
        lambda source: replace(registration(source), limits=Limits(max_in_flight=200)),
    )
    named.add("first")
    named.add("stuck")
    named.add("third")
    named.answers["stuck"] = _BLOCK
    before = set(asyncio.all_tasks())
    began = idle_clock.monotonic()

    async def one(n):
        async with _request(named.auth):
            return await _named_search(["first", "stuck", "third"], query=f"question {n}")

    results = await asyncio.gather(*(asyncio.create_task(one(n)) for n in range(50)))
    assert idle_clock.monotonic() - began == pytest.approx(
        live_search.settings.knowledge_live_search_timeout_s / 2, abs=0.2
    )
    for result in results:
        assert [hit.id for hit in result.hits] == ["first-0", "third-0"]
        assert _outcomes(result) == [
            ("first", "searched", 1, ""),
            ("stuck", "cut_off", 0, "time"),
            ("third", "searched", 1, ""),
        ]
    # Each request asked each of its sources once, with its own query.
    assert sorted(named.asked) == sorted(
        (name, f"question {n}", 10) for n in range(50) for name in ("first", "stuck", "third")
    )
    assert named.provider_calls.started == named.provider_calls.closed == 150
    assert asyncio.all_tasks() - before == set()


async def test_a_live_deadline_past_its_ceiling_is_served_at_it_and_named(
    native, indexed, monkeypatch
):
    monkeypatch.setattr(live_search.settings, "knowledge_live_search_timeout_max_s", 30.0)
    request = SearchInput(
        org="org",
        namespace="allowed",
        query="question",
        top_k=2,
        live=True,
        live_deadline_ms=120_000,
    )
    began = time.monotonic()
    async with _request(native.auth):
        output = await indexed.handle_search(request)
    assert [(a.field, a.requested, a.served, a.setting) for a in output.applied] == [
        ("live_deadline_ms", 120_000, 30_000, "knowledge_live_search_timeout_max_s")
    ]
    # The account is resolved until the clamped deadline.
    assert began + 30 <= native.deadline <= time.monotonic() + 30


async def test_sources_past_the_limit_read_source_limit_and_are_not_asked(named, monkeypatch):
    monkeypatch.setattr(live_search.settings, "knowledge_live_search_max_sources", 2)
    for name in ("one", "two", "three"):
        named.add(name)
    async with _request(named.auth):
        result = await live_search.search("org", ["allowed"], "question", top_k=6)
    assert [(r.source_name, r.state, r.reason) for r in result.legs] == [
        ("one", "searched", None),
        ("two", "searched", None),
        ("three", "skipped", "source_limit"),
    ]
    # A leg not asked is built as an asked one is.
    assert len({r.params_digest for r in result.legs}) == 1
    assert [asked[0] for asked in named.asked] == ["one", "two"]
    # Each searched source asks for its share of the budget.
    assert {asked[2] for asked in named.asked} == {3}


async def test_sources_past_the_hit_budget_read_searched_and_leave_the_answer_complete(
    named, indexed
):
    """Fails when a source that answered reads `cut_off` once the sources before it
    filled the budget: its quota only shares out `top_k`, so the answer stays complete."""
    for name in ("one", "two", "three"):
        named.add(name)
    request = SearchInput(
        org="org", namespace="allowed", query="question", top_k=2, live=True, coverage="full"
    )
    async with _request(named.auth):
        output = await indexed.handle_search(request)
    assert output.live is not None
    assert [hit.id for hit in output.live.results] == ["one-0", "two-0"]
    legs = {leg.leg: (leg.state, leg.reason, leg.hits) for leg in output.coverage.legs}
    assert legs["live"] == ("searched", None, 2)
    assert [legs[f"live:{name}"] for name in ("one", "two", "three")] == [
        ("searched", None, 1),
        ("searched", None, 1),
        ("searched", None, 0),
    ]
    assert output.coverage.complete


async def test_rows_outside_a_sources_scope_are_withheld_and_leave_the_answer_incomplete(
    native, indexed, monkeypatch
):
    """Fails when a row the member check rejected is served, goes uncounted, or leaves the
    answer complete: it took a place in the provider's one page, so the source may hold
    matches that were not returned."""
    found = native.hits[native.source.source_id]

    async def search(selected, access, query, *, top_k, deadline):
        return live_search.live_provider_search.ProviderPage(found, unplaceable=2)

    monkeypatch.setattr(live_search.live_provider_search, "search", search)
    request = SearchInput(
        org="org", namespace="allowed", query="question", top_k=2, live=True, coverage="full"
    )
    async with _request(native.auth):
        output = await indexed.handle_search(request)
    assert output.live is not None and [hit.id for hit in output.live.results] == ["private-id"]
    legs = {leg.leg: (leg.state, leg.hits) for leg in output.coverage.legs}
    assert legs["live:personal"] == ("searched", 1)
    assert output.coverage.withheld == {"unplaceable": 2}
    assert not output.coverage.complete


async def test_a_cancelled_renewal_check_cancels_every_renewal(named, monkeypatch):
    """Fails when a caller's cancellation during the renewal leaves a renewal running."""
    named.add("first")
    named.add("second")
    started, cancelled = [], []
    both_started, both_cancelled = asyncio.Event(), asyncio.Event()

    async def revalidate(selected, access, hit, *, deadline):
        started.append(selected.name)
        if len(started) == 2:
            both_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(selected.name)
            if len(cancelled) == 2:
                both_cancelled.set()
            raise
        return True

    monkeypatch.setattr(live_search.live_provider_search, "revalidate", revalidate)
    async with _request(named.auth):
        result = await live_search.search("org", ["allowed"], "question", top_k=4)
        check = asyncio.create_task(result.check())
        await asyncio.wait_for(both_started.wait(), 1)
        check.cancel()
        with pytest.raises(asyncio.CancelledError):
            await check
        await asyncio.wait_for(both_cancelled.wait(), 1)
    assert sorted(cancelled) == ["first", "second"]


async def test_a_renewal_that_raises_cancels_the_rest_of_its_source(named, monkeypatch):
    named.add("wide", hits=3)
    cancelled = []

    async def revalidate(selected, access, hit, *, deadline):
        if hit.id == "wide-0":
            raise RuntimeError("provider detail")
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(hit.id)
            raise
        return True

    monkeypatch.setattr(live_search.live_provider_search, "revalidate", revalidate)
    async with _request(named.auth):
        result = await live_search.search("org", ["allowed"], "question", top_k=3)
        await result.check()
    assert sorted(cancelled) == ["wide-1", "wide-2"]
    assert result.contributions == ()
    assert [(r.state, r.rows) for r in result.legs] == [("unavailable", 0)]


async def test_one_hung_renewal_keeps_the_other_sources_hits(named, monkeypatch):
    monkeypatch.setattr(live_search.settings, "knowledge_live_search_timeout_s", 1.0)
    named.add("hung")
    named.add("fine")

    async def revalidate(selected, access, hit, *, deadline):
        if selected.name == "hung":
            await asyncio.Event().wait()
        return True

    monkeypatch.setattr(live_search.live_provider_search, "revalidate", revalidate)
    async with _request(named.auth):
        result = await live_search.search("org", ["allowed"], "question", top_k=4)
        assert await live_search.publish(result) is result
        assert time.monotonic() <= result.deadline + 0.25
    assert [hit.id for hit in result.hits] == ["fine-0"]
    assert [(r.source_name, r.state, r.reason, r.rows) for r in result.legs] == [
        ("hung", "cut_off", "deadline", 0),
        ("fine", "searched", None, 1),
    ]


async def test_a_hung_renewal_past_the_search_budget_is_dropped_alone(named, indexed, monkeypatch):
    """Fails when a renewal's wait on its provider counts against the search's latency
    budget: under a live deadline longer than that budget, one hung renewal would run the
    section out of time and cut every source's hits and legs with it."""
    from server.observability import budgets
    from server.operations.registry import OPERATIONS_BY_NAME

    # The budget reads the op from the registry, loaded here before the request's clock.
    assert "search.query" in OPERATIONS_BY_NAME

    # A 600 ms budget cuts the sections after 0.5 s of Loom time; the renewals wait up to
    # 1 s, half the 2 s live deadline.
    monkeypatch.setattr(budgets, "judged_budget_ms", lambda op, declared: 600)
    named.add("hung")
    named.add("fine")

    async def revalidate(selected, access, hit, *, deadline):
        if selected.name == "hung":
            await asyncio.Event().wait()
        return True

    monkeypatch.setattr(live_search.live_provider_search, "revalidate", revalidate)
    request = SearchInput(
        org="org",
        namespace="allowed",
        query="question",
        top_k=4,
        live=True,
        live_deadline_ms=2_000,
        coverage="full",
    )
    async with _request(named.auth):
        output = await indexed.handle_search(request)
    assert output.live is not None
    assert [hit.id for hit in output.live.results] == ["fine-0"]
    legs = {leg.leg: (leg.state, leg.reason, leg.hits) for leg in output.coverage.legs}
    assert legs["live"] == ("partial", None, 1)
    assert legs["live:hung"] == ("cut_off", "deadline", 0)
    assert legs["live:fine"] == ("searched", None, 1)


async def test_a_leg_waiting_for_a_slot_past_the_search_budget_reads_budget(
    named, indexed, monkeypatch
):
    """Fails when a leg's wait for a slot of its org's share counts against the search's
    latency budget: under a live deadline longer than that budget, a leg waiting on the
    org's other live calls would run the section out of time, and the section would read
    `cut_off` with no leg of the source, instead of the source `skipped: budget`."""
    from server.live.app import broker
    from server.observability import budgets
    from server.operations.registry import OPERATIONS_BY_NAME
    from tests.fixtures.live.registrations import leg, reach, registration

    # The budget reads the op from the registry, loaded here before the request's clock.
    assert "search.query" in OPERATIONS_BY_NAME

    # A 600 ms budget cuts the sections after 0.5 s of Loom time; the leg waits for a slot
    # until shortly before 1 s, half the 2 s live deadline.
    monkeypatch.setattr(budgets, "judged_budget_ms", lambda op, declared: 600)
    monkeypatch.setattr(live_search.settings, "live_legs_in_flight_per_org", 1)
    named.add("waiting")
    # Another request's leg holds the org's one slot and never answers.
    holding = asyncio.Event()

    async def hang(*_args):
        holding.set()
        await asyncio.Event().wait()

    held = leg(registration("held", org="org"), hang)
    other = asyncio.create_task(broker.run([held], time.monotonic() + 10, reach(org="org")))
    await asyncio.wait_for(holding.wait(), 1)
    request = SearchInput(
        org="org",
        namespace="allowed",
        query="question",
        top_k=4,
        live=True,
        live_deadline_ms=2_000,
        coverage="full",
    )
    try:
        async with _request(named.auth):
            output = await indexed.handle_search(request)
    finally:
        other.cancel()
        await asyncio.gather(other, return_exceptions=True)
    legs = {one.leg: (one.state, one.reason) for one in output.coverage.legs}
    assert legs["live"] == ("skipped", "budget")
    assert legs["live:waiting"] == ("skipped", "budget")
    assert named.asked == []


async def test_the_summary_view_of_sixteen_searched_sources_fits_its_bound(named, indexed):
    """Fails when the default coverage view lists each searched source's leg, which at
    `knowledge_live_search_max_sources` sources keeps the block above its bound; the full
    view lists them all."""
    names = [f"{f'team-{n:02d}-'.ljust(40, 'w')}" for n in range(16)]
    for name in names:
        named.add(name)
    request = SearchInput(org="org", namespace="allowed", query="question", live=True)
    async with _request(named.auth):
        short = await indexed.handle_search(request)
        full = await indexed.handle_search(request.model_copy(update={"coverage": "full"}))
    assert len(json.dumps(short.coverage.model_dump(mode="json"))) <= SUMMARY_VIEW_MAX_CHARS
    assert [one.leg for one in short.coverage.legs if one.leg.startswith("live")] == ["live"]
    assert short.coverage.complete
    assert [one.leg for one in full.coverage.legs if one.leg.startswith("live:")] == [
        f"live:{name}" for name in names
    ]


async def test_one_sources_renewals_run_four_at_a_time(named, monkeypatch):
    named.add("wide", hits=10)
    running = peak = 0

    async def revalidate(selected, access, hit, *, deadline):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.1)
        running -= 1
        return True

    monkeypatch.setattr(live_search.live_provider_search, "revalidate", revalidate)
    async with _request(named.auth):
        result = await live_search.search("org", ["allowed"], "question", top_k=10)
        began = time.monotonic()
        assert await live_search.publish(result) is result
        assert time.monotonic() - began < 0.4
    assert peak == 4 and len(result.hits) == 10


async def test_the_publication_recheck_is_strict(named):
    named.add("first")
    named.add("second")
    async with _request(named.auth):
        result = await live_search.search("org", ["allowed"], "question", top_k=4)
        await result.check()
        assert len(result.contributions) == 2
        named.valid = False
        with pytest.raises(RuntimeError):
            await result.recheck()


@pytest.mark.parametrize(
    ("state", "reason", "words"),
    [
        ("searched", None, ("searched", "")),
        ("partial", "hits", ("searched", "hits")),
        ("cut_off", "deadline", ("cut_off", "time")),
        ("cut_off", "hits", ("cut_off", "hits")),
        ("skipped", "budget", ("skipped", "limit")),
        ("skipped", "source_limit", ("skipped", "limit")),
        ("skipped", "owner", ("skipped", "owner")),
        ("skipped", "kind", ("skipped", "kind")),
        ("unavailable", "breaker_open", ("unavailable", "")),
        ("unavailable", "upstream_error", ("unavailable", "")),
        ("rate_limited", None, ("rate_limited", "")),
        ("not_found", None, ("not_found", "")),
        ("skipped", "identity", ("unavailable", "")),
    ],
)
def test_a_leg_outcome_keeps_the_named_search_words(state, reason, words):
    from server.knowledge.api.models_live_search import LiveSourceOutcome
    from server.live.domain import outcomes

    status, why = outcomes.knowledge_outcome(state, reason)
    assert (status, why) == words
    LiveSourceOutcome(namespace="allowed", name="x", status=status, reason=why)


def _summary(*legs):
    from server.core.read_envelope import Coverage, coverage_add_leg, finish_coverage

    cov = Coverage(complete=True, summary="")
    for leg in legs:
        coverage_add_leg(cov, leg)
    return finish_coverage(cov, empty=False, view="full")


def test_another_persons_source_is_listed_but_not_selected():
    from server.core.read_envelope import REASON_WORDS, LegCoverage

    out = _summary(
        LegCoverage(leg="live:mine", state="searched", hits=1),
        LegCoverage(leg="live:theirs", state="skipped", reason="owner"),
    )
    assert [leg.leg for leg in out.legs] == ["live:mine", "live:theirs"] and out.complete
    skipped = out.summary.split("Skipped by the request:")[1]
    assert REASON_WORDS["owner"] in skipped and "Not searched" not in out.summary


def test_a_source_of_another_kind_is_not_searched_and_says_so_in_words():
    from server.core.read_envelope import REASON_WORDS, LegCoverage

    out = _summary(
        LegCoverage(leg="live:mine", state="searched", hits=1),
        LegCoverage(leg="live:recordings", state="skipped", reason="kind"),
    )
    assert not out.complete
    missed = out.summary.split("Not searched:")[1]
    assert REASON_WORDS["kind"] in missed and "(skipped: kind)" not in out.summary
