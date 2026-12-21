# ruff: noqa: F811 — the fixtures are imported and named in signatures
"""`knowledge.source.list_org` on the test's own ClickHouse, through the real HTTP transport in
this process on a server that requires a token: an org admin's pages over two namespaces in
(namespace, name) order; a restricted namespace listed only to an org admin its gate admits
(a claim naming it and a grant on it), with a rate to its admin alone, and a mirror's
sources never; a cursor read back for another org or the other table refused; a namespace
admin refused and a platform admin listed; a live leg out of the caller's scope left out;
and a registration whose breaker three failing `live.query` calls opened in this process,
listed open with its outcomes by another server process on the same stores."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio

from tests.integration import _in_process
from tests.integration._live_targets import live_targets  # noqa: F401 — fixture reuse
from tests.integration._resources import grant_rows, seed_namespaces, unique_org
from tests.integration._sources import CONFIG, put_source

OP = "/v1/knowledge.source.list_org"
# A mirror's name: no token is admitted to it and no org-wide read shows it.
MIRROR = "acl-" + "0f" * 12
GRANTED = "granted@example.com"
# Holds a viewer grant on the restricted namespace: the org-wide scope admits it there.
VIEWED = "viewed@example.com"
# A window the fixture spec's operation accepts.
_WINDOW = {"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T12:00:00Z"}
# How long the audit rows the broker writes in the background may take to be read.
_LANDED_S = 25.0


@pytest_asyncio.fixture
async def served(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The real operations, gates, handlers and request tail on a server that requires a
    token, in this process, beside this process's ClickHouse client."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    import httpx
    from fastapi import FastAPI

    from server.auth import machines, revocation
    from server.auth.context import set_current_auth
    from server.settings import settings
    from server.transport import http as http_transport

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(settings, "identity_provider", "")

    async def every_replica_current(ch: Any, migration: int) -> bool | None:
        return True  # this process sends no heartbeat

    monkeypatch.setattr(machines, "fleet_state", every_replica_current)
    async with _in_process.stores():
        await revocation.refresh()
        app = FastAPI()
        http_transport.attach(app)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client
    set_current_auth(None)


async def _list(client: Any, bearer: str, body: dict[str, Any]) -> Any:
    return await client.post(
        OP, json=body, headers={"Authorization": f"Bearer {bearer}"}, timeout=60.0
    )


def _source(ch_client: Any, org: str, ns: str, name: str) -> str:
    source_id = str(uuid.uuid4())
    put_source(
        ch_client,
        {
            "org": org,
            "namespace": ns,
            "name": name,
            "source_id": source_id,
            "kind": "gdrive",
            "config_json": json.dumps(CONFIG),
            "credential_enc": "not-a-sealed-value",
            "created_by": "ana@example.com",
            "active": True,
        },
    )
    return source_id


async def _world(ch_client: Any) -> dict[str, str]:
    """An org with two open namespaces, a restricted one `GRANTED` administers and `VIEWED`
    views, and a mirror, each holding sources; before any request names the org, so no
    cache holds it."""
    from server.core.ch import get_client

    tag = uuid.uuid4().hex[:6]
    w = {
        "org": unique_org("listorg"),
        "a": f"lo-a-{tag}",
        "b": f"lo-b-{tag}",
        "restricted": f"lo-r-{tag}",
    }
    seed_namespaces(
        ch_client,
        [
            {
                "org": w["org"],
                "namespace": w[ns],
                "owner_email": "ops@example.com",
                "classification": "restricted" if ns == "restricted" else "standard",
            }
            for ns in ("a", "b", "restricted")
        ],
    )
    await grant_rows(
        get_client(),
        [
            {
                "org": w["org"],
                "namespace": w["restricted"],
                "subject": subject,
                "role": role,
                "granted_by": "ops@example.com",
                "version": 1,
            }
            for subject, role in ((GRANTED, "admin"), (VIEWED, "viewer"))
        ],
    )
    for ns, name in (("a", "beta"), ("a", "alpha"), ("b", "gamma"), ("restricted", "secret")):
        _source(ch_client, w["org"], w[ns], name)
    _source(ch_client, w["org"], MIRROR, "mirrored")
    return w


def _names(answer: dict[str, Any]) -> list[tuple[str, str]]:
    return [(row["namespace"], row["name"]) for row in answer["sources"]]


async def test_an_org_admin_pages_its_org_in_order_within_its_scope(
    served: Any, ch_client: Any, mint_test_token: Any
) -> None:
    w = await _world(ch_client)
    org = w["org"]
    admin = mint_test_token(
        org=org, namespaces=["*"], roles=["org_admin"], subject="oa@example.com"
    )

    first = await _list(served, admin, {"org": org, "page_size": 2})
    assert first.status_code == 200, first.text[:400]
    page = first.json()
    assert _names(page) == [(w["a"], "alpha"), (w["a"], "beta")]
    assert page["live"] == [] and page["next"]["op"] == "knowledge.source.list_org"
    row = page["sources"][0]
    assert (row["kind"], row["can_retry"]) == ("gdrive", True)
    assert row["state"] in ("current", "behind", "not_syncing", "paused", "unknown")
    second = await _list(served, admin, page["next"]["arguments"])
    assert second.status_code == 200, second.text[:400]
    assert _names(second.json()) == [(w["b"], "gamma")] and second.json()["next"] is None
    # Neither the restricted namespace this token's gate refuses nor the mirror.
    for answer in (first, second):
        assert w["restricted"] not in answer.text and MIRROR not in answer.text

    # An org admin whose claim names the restricted namespace and who holds a grant on it.
    granted = mint_test_token(
        org=org, namespaces=[w["restricted"]], roles=["org_admin"], subject=GRANTED
    )
    whole = await _list(served, granted, {"org": org})
    assert whole.status_code == 200, whole.text[:400]
    assert _names(whole.json()) == [
        (w["a"], "alpha"),
        (w["a"], "beta"),
        (w["b"], "gamma"),
        (w["restricted"], "secret"),
    ]
    assert MIRROR not in whole.text


async def test_a_restricted_namespace_s_viewer_reads_no_retry_and_no_rate(
    served: Any, ch_client: Any, mint_test_token: Any
) -> None:
    """An org admin who only views the restricted namespace lists its source, with no retry
    and no rate: a budget shows to the namespace's admins alone. Its admin reads both."""
    w = await _world(ch_client)
    org = w["org"]

    async def restricted_row(subject: str) -> dict[str, Any]:
        bearer = mint_test_token(
            org=org, namespaces=[w["restricted"]], roles=["org_admin"], subject=subject
        )
        r = await _list(served, bearer, {"org": org})
        assert r.status_code == 200, r.text[:400]
        [row] = [x for x in r.json()["sources"] if x["namespace"] == w["restricted"]]
        return row

    viewed = await restricted_row(VIEWED)
    assert (viewed["name"], viewed["can_retry"], viewed["rate"]) == ("secret", False, None)
    administered = await restricted_row(GRANTED)
    assert administered["can_retry"] is True and administered["rate"] is not None


async def test_a_cursor_reads_back_only_for_its_org_and_table(
    served: Any, ch_client: Any, mint_test_token: Any
) -> None:
    w = await _world(ch_client)
    org = w["org"]
    admin = mint_test_token(
        org=org, namespaces=["*"], roles=["org_admin"], subject="oa@example.com"
    )
    first = await _list(served, admin, {"org": org, "page_size": 1})
    cursor = first.json()["next"]["arguments"]["cursor"]

    live = await _list(served, admin, {"org": org, "rows": "live", "cursor": cursor})
    assert live.status_code == 422, live.text[:400]
    other = unique_org("listorg-other")
    theirs = mint_test_token(
        org=other, namespaces=["*"], roles=["org_admin"], subject="oa@example.com"
    )
    foreign = await _list(served, theirs, {"org": other, "cursor": cursor})
    assert foreign.status_code == 422, foreign.text[:400]
    assert w["a"] not in foreign.text


async def test_a_namespace_admin_is_refused_and_a_platform_admin_listed(
    served: Any, ch_client: Any, mint_test_token: Any
) -> None:
    w = await _world(ch_client)
    org = w["org"]
    ns_admin = mint_test_token(
        org=org, namespaces=[w["a"]], roles=["admin"], subject="na@example.com"
    )
    refused = await _list(served, ns_admin, {"org": org})
    assert refused.status_code == 403, refused.text[:400]
    assert "alpha" not in refused.text

    platform = mint_test_token(org=org, namespaces=["*"], roles=["platform_admin"])
    listed = await _list(served, platform, {"org": org})
    assert listed.status_code == 200, listed.text[:400]
    assert (w["a"], "alpha") in _names(listed.json())
    assert MIRROR not in listed.text


async def test_knowledge_source_list_org_out_of_reach_answers_as_missing(
    served: Any, ch_client: Any, mint_test_token: Any
) -> None:
    """An org admin of another org names this org: refused at the gate, naming none of its
    namespaces. An org admin of this org without a grant on its restricted namespace gets the
    same pages as when that namespace held no source."""
    w = await _world(ch_client)
    org = w["org"]
    foreign = mint_test_token(
        org=unique_org("listorg-foreign"), namespaces=["*"], roles=["org_admin"]
    )
    refused = await _list(served, foreign, {"org": org})
    assert refused.status_code == 403, refused.text[:400]
    assert w["a"] not in refused.text and w["restricted"] not in refused.text

    admin = mint_test_token(
        org=org, namespaces=["*"], roles=["org_admin"], subject="oa@example.com"
    )
    shown = await _list(served, admin, {"org": org})
    assert _names(shown.json()) == [(w["a"], "alpha"), (w["a"], "beta"), (w["b"], "gamma")]
    assert "secret" not in shown.text


async def test_a_live_leg_out_of_the_scope_is_not_listed(
    served: Any, ch_client: Any, mint_test_token: Any
) -> None:
    """The live page keeps the leg states whose namespace the caller's scope admits: a leg
    in an open namespace is listed with its outcome, one in the restricted namespace the
    token holds no grant on is not."""
    w = await _world(ch_client)
    org = w["org"]

    def leg(ns: str, name: str) -> list[Any]:
        who = {"source_id": str(uuid.uuid4()), "source_name": name, "engine": "clickhouse"}
        subject = json.dumps({**who, "state": "searched", "reason": ""})
        return ["live.leg", org, w[ns], "sa:reader", subject, "req-live"]

    ch_client.insert(
        "loom.audit_log",
        [leg("a", "warehouse"), leg("restricted", "vault")],
        column_names=["event_type", "org", "namespace", "actor", "subject", "request_id"],
    )
    admin = mint_test_token(
        org=org, namespaces=["*"], roles=["org_admin"], subject="oa@example.com"
    )
    r = await _list(served, admin, {"org": org, "rows": "live"})
    assert r.status_code == 200, r.text[:400]
    [row] = r.json()["live"]
    assert (row["namespace"], row["name"], row["breaker"]) == (w["a"], "warehouse", "closed")
    assert row["outcomes_24h"] == {"searched": 1}
    assert "vault" not in r.text and w["restricted"] not in r.text


@pytest.mark.lite_differs("creates ClickHouse users; chDB runs every statement as its one user")
async def test_an_open_breaker_shows_with_its_likeliest_failure(
    served: Any,
    live_targets: Any,
    mint_test_token: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three `live.query` calls whose upstream fails open the registration's breaker in
    this process, and the fourth is refused `breaker_open` before it calls; another server
    process on the same stores, which ran no leg, then lists the registration with its
    breaker open, when it opened and every outcome of its legs, from the broker's own
    audit rows."""
    import httpx

    from server.core import instances
    from server.core.ch import get_client
    from server.live.app import engines
    from server.settings import settings
    from tests.fixtures.live.engine import Fail, ScriptedEngine
    from tests.integration._live_targets import host, post, token
    from tests.integration._spawn import loom_server
    from tests.integration.test_live_registration_ready import _approved, _registered, _spec

    monkeypatch.setattr(settings, "live_private_hosts", host())
    monkeypatch.setattr(settings, "live_breaker_failures", 3)
    org, admin, _ = await _registered(served, mint_test_token, live_targets, "readonly_one")
    _, approved = await _approved(served, admin, org, _spec(live_targets))
    assert approved.status_code == 200, approved.text[:800]
    assert approved.json()["check_state"] == "ready"
    # The approved operation's runner fails upstream on every call, after the golden check.
    engine = ScriptedEngine()
    engine.script("c0", Fail())
    adapter = dataclasses.replace(engines.ENGINES["clickhouse"], runner=engine)
    monkeypatch.setitem(engines.ENGINES, "clickhouse", adapter)
    viewer = token(mint_test_token, org, "analytics", "viewer")
    call = {"op": "analytics/events/errors_by_service", "params": _WINDOW}
    answered = []
    for _ in range(4):
        r = await post(served, viewer, "live.query", {"org": org, "calls": [call]})
        assert r.status_code == 200, r.text[:800]
        [one] = r.json()["calls"]
        answered.append((one["status"], one["reason"]))
    assert answered == [("unavailable", "upstream_error")] * 3 + [("unavailable", "breaker_open")]
    assert engine.calls["c0"] == 3

    org_admin = mint_test_token(
        org=org, namespaces=["*"], roles=["org_admin"], subject="oa@example.com"
    )
    env = {
        "LOOM_AUTH_REQUIRED": "true",
        "LOOM_IDENTITY_PROVIDER": "",
        "LOOM_BACKGROUND_WORKERS": "off",
        "LOOM_INSTANCE_LABEL": "it:list-org-breaker",
    }
    # This process holds the breaker: its heartbeat makes it a live process to the other
    # one, and serving no traffic it counts in no replica's rate-limit share.
    monkeypatch.setattr(settings, "serves_traffic", False)
    try:
        with loom_server("list-org-breaker", env) as second:
            async with httpx.AsyncClient(base_url=second, timeout=60.0, trust_env=False) as other:
                page = await _open_breaker_listed(other, org_admin, org, instances, get_client)
    finally:
        await instances.beat(get_client(), stopped=True)
    [row] = page["live"]
    assert (row["namespace"], row["name"], row["engine"]) == ("analytics", "events", "clickhouse")
    assert row["breaker"] == "open" and row["opened_at"]
    assert row["outcomes_24h"] == {"unavailable:upstream_error": 3, "unavailable:breaker_open": 1}
    assert row["org_cap"] > 0 and "in_flight" not in row


async def _open_breaker_listed(
    client: Any, bearer: str, org: str, instances: Any, get_client: Any
) -> dict[str, Any]:
    """The other process's live page once the breaker's and the legs' audit rows, written
    in the background, have landed, beating for this process meanwhile."""
    deadline = time.monotonic() + _LANDED_S
    while True:
        await instances.beat(get_client())
        r = await _list(client, bearer, {"org": org, "rows": "live"})
        assert r.status_code == 200, r.text[:400]
        page: dict[str, Any] = r.json()
        rows = page["live"]
        if rows and rows[0]["breaker"] == "open" and sum(rows[0]["outcomes_24h"].values()) == 4:
            return page
        assert time.monotonic() < deadline, page
        await asyncio.sleep(0.5)
