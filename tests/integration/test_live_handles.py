# ruff: noqa: F811 — the fixtures are imported and named in signatures
"""Live handles against a registered ClickHouse on the test's own server, through the real
routers in this process: a result larger than the reply and than the read bound answers a
preview of whole rows and a handle whose `next` pages every row read from Loom's store,
never the source again; an expired handle names the call that makes it again; another
caller's handle answers as an unknown one; a namespace erasure leaves no page; and an
upstream value reaches no Loom table but the handles, no log line and no span."""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio

from server.code.domain.units import reply_chars
from tests.fixtures.live.canary import assert_canary_absent, tables_holding
from tests.integration._live_targets import (  # noqa: F401 — fixture reuse
    LiveTargets,
    host,
    live_targets,
    post,
    served,
    store,
    token,
)
from tests.integration.test_live_registration_ready import _approved, _registered, _spec

pytestmark = pytest.mark.lite_differs(
    "creates ClickHouse users; chDB runs every statement as its one user"
)

_OPS = [
    {
        "id": "wide",
        "title": "Numbered padded rows",
        "description": "Numbers, each with 500 characters of padding.",
        "sql": "SELECT number, repeat('x', 500) AS pad FROM numbers({n:UInt64})",
        "params": [{"name": "n", "type": "int", "required": True, "min": 1, "max": 100000}],
        "columns": [{"name": "number", "type": "UInt64"}, {"name": "pad", "type": "String"}],
        "golden_params": {"n": 1},
    },
    {
        "id": "messages",
        "title": "Every error message",
        "description": "The message of every error event, by id.",
        "sql": "SELECT id, message FROM errors ORDER BY id",
        "columns": [{"name": "id", "type": "UInt64"}, {"name": "message", "type": "String"}],
    },
]
# Rows of `wide` the first case asks for: about 51 MB of row JSON, within the source
# user's max_result_rows and past the read bound the case sets.
_N = 100_000
_READ_BOUND = 16 * 1024 * 1024


async def _source(served: Any, mint: Any, targets: LiveTargets) -> tuple[str, str]:
    """An approved source with the operations above: (org, its user's login)."""
    org, admin, user = await _registered(served, mint, targets, "readonly_one")
    raw = _spec(targets)
    raw["operations"] += _OPS
    _, approved = await _approved(served, admin, org, raw)
    assert approved.status_code == 200, approved.text[:800]
    assert approved.json()["check_state"] == "ready"
    return org, user["login"]


def _reader(mint: Any, org: str, subject: str) -> str:
    return mint(org=org, namespaces=["analytics"], roles=["viewer"], subject=subject)


async def _query(served: Any, bearer: str, body: dict[str, Any]) -> Any:
    """The answer of a request that succeeded: its HTTP body is no longer than the reply
    measure, and that measure is within the `reply_chars` the request sent."""
    answered = await post(served, bearer, "live.query", body)
    assert answered.status_code == 200, answered.text[:800]
    measured = reply_chars(answered.json())
    assert len(answered.text) <= measured
    if "reply_chars" in body:
        assert measured <= body["reply_chars"], (measured, body["reply_chars"])
    return answered.json()


def _statements(targets: LiveTargets, login: str) -> int:
    targets.ch.command("SYSTEM FLUSH LOGS query_log")
    rows = targets.ch.query(
        "SELECT count() FROM system.query_log WHERE user = {login:String} "
        "AND type = 'QueryFinish' AND query_id LIKE 'loom\\_%\\_run'",
        parameters={"login": login},
    )
    return int(rows.result_rows[0][0])


async def _follow(
    served: Any, bearer: str, org: str, nxt: dict[str, Any] | None
) -> tuple[list[Any], dict[str, Any]]:
    """The rows of every page `next` leads to, and the last page."""
    rows: list[Any] = []
    p: dict[str, Any] = {}
    while nxt is not None:
        assert nxt["op"] == "live.query"
        page = await _query(
            served, bearer, {"org": org, "reply_chars": 1_000_000, **nxt["arguments"]}
        )
        [p] = page["calls"]
        assert p["status"] == "ok", p
        rows.extend(p["rows"])
        nxt = (p.get("cut") or {}).get("next")
    return rows, p


async def test_a_large_result_pages_from_its_handle_for_its_caller_alone(
    served: Any,
    store: Any,
    live_targets: LiveTargets,
    mint_test_token: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    org, login = await _source(served, mint_test_token, live_targets)
    monkeypatch.setattr(settings, "live_result_max_bytes", _READ_BOUND)
    alice = _reader(mint_test_token, org, "alice@example.com")
    call = {"op": "analytics/events/wide", "params": {"n": _N}}
    first = await _query(served, alice, {"org": org, "reply_chars": 1_000_000, "calls": [call]})
    [c] = first["calls"]
    # The read bound stopped the read: what was read is a lower bound of the result.
    kept = c["receipt"]["rows"]
    assert (c["status"], c["reason"]) == ("cut_off", "bytes") and c["truncated"]
    assert 0 < c["row_count"] < kept < _N and len(c["rows"]) == c["row_count"]
    assert c["rows_total"] is None and c["rows_total_at_least"] == kept + 1
    assert all(len(r["pad"]) == 500 for r in c["rows"])
    assert c["cut"]["reason"] == "reply_budget"
    handle = c["handle"]["id"]
    assert c["handle"]["rows_total_at_least"] == kept + 1
    assert c["cut"]["next"]["arguments"]["handle"] == handle

    # Following next reads Loom's copy: every row read in order, and no statement
    # upstream. The last page has nothing stored past it, and the result stays a bound.
    sent = _statements(live_targets, login)
    paged, last = await _follow(served, alice, org, c["cut"]["next"])
    rows = [*c["rows"], *paged]
    assert [r["number"] for r in rows] == list(range(kept))
    assert last["truncated"] and last["cut"] is None and last["rows_total_at_least"] == kept + 1
    assert _statements(live_targets, login) == sent

    # Another caller with the same role reads it as an unknown handle.
    bob = _reader(mint_test_token, org, "bob@example.com")
    other = await _query(served, bob, {"org": org, "handle": handle})
    [o] = other["calls"]
    assert (o["status"], o["reason"]) == ("not_found", "handle_not_found")
    unknown = await _query(served, bob, {"org": org, "handle": handle[:-4] + "0000"})
    assert unknown["calls"] == other["calls"]

    # The rows carry the caller and its identity tuple.
    from server.core.ch import own_write_reads

    with own_write_reads():
        stored = await store.query_all(
            "SELECT DISTINCT principal, actor, agent, user_id, session_id, source_class "
            "FROM loom.live_handles WHERE org = {org:String} AND handle_id = {id:String}",
            params={"org": org, "id": handle},
        )
    assert len(stored) == 1
    # Stamped with the token's actor, as a user erasure of the subject finds it.
    from server.erasure.store.predicates import label_actors

    assert stored[0]["actor"] in label_actors(["alice@example.com"])
    assert stored[0]["source_class"] == "external"

    # An expired handle names the call that makes it again, for its caller.
    from server.live.app.handles import _b36

    past = int((datetime.now(UTC) - timedelta(seconds=30)).timestamp())
    expired_id = f"lh_{_b36(past)}_{uuid.uuid4().hex}"
    with own_write_reads():
        [page0] = await store.query_all(
            "SELECT * FROM loom.live_handles WHERE org = {org:String} AND handle_id = {id:String} "
            "AND page = 0",
            params={"org": org, "id": handle},
        )
    page0 = dict(page0)
    page0.update(handle_id=expired_id, expires_at=page0["created_at"] - timedelta(seconds=1))
    await store.insert("loom.live_handles", [page0], settings={"async_insert": 0})
    refused = await post(served, alice, "live.query", {"org": org, "handle": expired_id})
    assert refused.status_code == 422, refused.text[:400]
    detail = refused.json()["detail"]
    assert detail["reason"] == "handle_expired" and detail["expired_at"]
    assert detail["next"]["arguments"]["calls"][0]["op"] == "analytics/events/wide"
    theirs = await post(served, bob, "live.query", {"org": org, "handle": expired_id})
    assert theirs.status_code == 422 and "next" not in theirs.json()["detail"]

    # A namespace erasure leaves no page of the namespace.
    admin = mint_test_token(org=org, namespaces=["*"], roles=["admin"], subject="olga")
    asked = {
        "org": org,
        "scope_type": "namespace",
        "scope_value": "analytics",
        "requester": "ops@example.com",
    }
    erased = await post(served, admin, "erasure.request", asked)
    assert erased.status_code == 200, erased.text[:400]
    assert erased.json()["status"] == "completed", erased.text[:400]
    assert erased.json()["residue_count"] == 0, erased.json()["residue"]
    from server.erasure.store import census

    residue = await census.residue_census(org, "namespace", "analytics", ch=store)
    assert residue["loom.live_handles"] == 0
    after = await post(served, alice, "live.query", {"org": org, "handle": handle})
    assert after.json()["calls"][0]["reason"] == "handle_not_found"


async def test_a_user_erasure_removes_the_pages_their_token_stored(
    served: Any, store: Any, live_targets: LiveTargets, mint_test_token: Any
) -> None:
    org, _ = await _source(served, mint_test_token, live_targets)
    carol = _reader(mint_test_token, org, "carol@example.com")
    call = {"op": "analytics/events/wide", "params": {"n": 2000}}
    first = await _query(served, carol, {"org": org, "reply_chars": 50_000, "calls": [call]})
    assert first["calls"][0]["handle"] is not None
    from server.erasure.store import census, steps_ledgers

    await steps_ledgers.delete_live_handles_by_user(
        org, "carol@example.com", ["carol@example.com"], ch=store
    )
    residue = await census.residue_census(
        org, "user_id", "carol@example.com", ch=store, spellings=["carol@example.com"]
    )
    assert residue["loom.live_handles"] == 0


@pytest_asyncio.fixture
async def served_mcp(store: Any, served: Any) -> AsyncIterator[Any]:
    """The MCP endpoint beside the HTTP router, in this process."""
    import httpx
    from fastapi import FastAPI

    from server.transport import http as http_transport
    from server.transport import mcp as mcp_transport

    app = FastAPI()
    app.include_router(http_transport.build_router())
    mcp_transport.attach(app)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def test_an_mcp_reply_is_cut_at_the_transport_ceiling(
    served_mcp: Any,
    live_targets: LiveTargets,
    mint_test_token: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    org, _ = await _source(served_mcp, mint_test_token, live_targets)
    monkeypatch.setattr(settings, "mcp_reply_max_chars", 48_000)
    alice = _reader(mint_test_token, org, "alice@example.com")
    response = await served_mcp.post(
        "/mcp",
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "loom_query",
                "arguments": {
                    "org": org,
                    "calls": [{"op": "analytics/events/wide", "params": {"n": 5000}}],
                },
            },
        },
        headers={"Authorization": f"Bearer {alice}"},
    )
    assert response.status_code == 200, response.text[:400]
    result = response.json()["result"]
    assert result.get("isError") is not True, result
    body = result["structuredContent"]
    [c] = body["calls"]
    assert c["cut"]["reason"] == "transport_ceiling"
    assert c["handle"]["id"] and c["cut"]["next"]


async def test_an_upstream_value_reaches_only_the_handles(
    served: Any,
    store: Any,
    live_targets: LiveTargets,
    mint_test_token: Any,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    org, _ = await _source(served, mint_test_token, live_targets)
    canary = f"cnry-{uuid.uuid4().hex}"
    db = live_targets.database
    live_targets.ch.command(
        f"INSERT INTO {db}.errors (id, ts, service, level, message) "
        f"SELECT 1000 + number, now(), 'api', 'error', concat('{canary} ', repeat('y', 300)) "
        "FROM numbers(200)"
    )
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("loom.handlers")
    monkeypatch.setattr(trace, "get_tracer", lambda *_a, **_kw: tracer)
    caplog.set_level(logging.DEBUG)
    alice = _reader(mint_test_token, org, "alice@example.com")
    call = {"op": "analytics/events/messages", "params": {}}
    out = await _query(served, alice, {"org": org, "reply_chars": 20_000, "calls": [call]})
    [c] = out["calls"]
    assert c["truncated"] and c["handle"] is not None
    assert canary in json.dumps(c["rows"]) or c["row_count"] == 0
    from server.core.ch import own_write_reads

    with own_write_reads():
        assert_canary_absent(
            live_targets.ch,
            canary,
            logs=caplog.records,
            spans=exporter.get_finished_spans(),
            allow=("loom.live_handles",),
        )
        assert tables_holding(live_targets.ch, canary) == ["loom.live_handles"]
