"""A source's upstream budget pause against a running server, under either memory
authority: a sync turn whose first call meets a rate limit leaves the source's budget
paused, and the instant its sync status names (`sync.paused_until`) is the one
`knowledge.source.list`, `knowledge.source.inspect`, the catalogue card and the org's list of
every source (`knowledge.source.list_org`, which reads the source as paused) name as
`rate.paused_until`, to the second, with the rate a namespace administrator declared; a
reader of the namespace reads no rate.

The source's row is seeded where the server keeps it, and its turn runs in this process
against a folder store that answers every call 429 with `Retry-After: 120`, on this
test's own org; the server under test answers the reads.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import httpx
import pytest

from tests.integration._in_process import run
from tests.integration._resources import auth_on_sync, unique_org
from tests.integration._sources import CONFIG, NAME, put_source

RETRY_AFTER_S = 120


def _post(url: str, token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
    r = httpx.post(
        f"{url}/v1/{op}",
        json=body,
        headers={"Authorization": f"Bearer {token}"},
        timeout=60.0,
    )
    assert r.status_code == 200, r.text[:400]
    return r.json()


def _entry(url: str, token: str, org: str, ns: str) -> dict[str, Any]:
    listed = _post(url, token, "knowledge.source.list", {"org": org, "namespace": ns})
    [entry] = [e for e in listed["sources"] if e["name"] == NAME]
    return entry


def test_rate_pause_agrees(
    control_plane_url: str, mint_test_token: Any, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.clients import gdrive
    from server.core.secrets_at_rest import seal
    from server.knowledge.app.source_sync import run_sync

    org, ns = unique_org("ksrate"), f"rate-{uuid.uuid4().hex[:6]}"
    key = '{"type": "service_account", "client_email": "a@b", "private_key": "k"}'
    put_source(
        ch_client,
        {
            "org": org,
            "namespace": ns,
            "name": NAME,
            "source_id": str(uuid.uuid4()),
            "kind": "gdrive",
            "config_json": json.dumps(CONFIG),
            "credential_enc": seal("knowledge_sources.credential", key),
            "options_json": json.dumps({"rate_budget": {"declared_rps": 2.0}}),
            "created_by": "ana@example.com",
            "active": True,
        },
    )
    sent: list[str] = []

    def throttled(request: httpx.Request) -> httpx.Response:
        sent.append(request.url.path)
        return httpx.Response(429, headers={"Retry-After": str(RETRY_AFTER_S)})

    async def token(account: Any) -> str:
        return "tok"

    client = httpx.AsyncClient(transport=httpx.MockTransport(throttled))
    monkeypatch.setattr(gdrive, "access_token", token)
    monkeypatch.setattr(gdrive, "get_client", lambda: client)

    async def turn() -> None:
        try:
            await run_sync(org=org, namespace=ns, only=NAME)
        finally:
            await client.aclose()

    run(turn)
    # The first call met the rate limit, and the pause held back every later one.
    assert len(sent) == 1, sent

    admin = mint_test_token(org=org, namespaces=[ns], roles=["admin"], subject="ana@example.com")
    entry = _entry(control_plane_url, admin, org, ns)
    sync, rate = entry["sync"], entry["rate"]
    assert (sync["status"], rate["state"], rate["declared_rps"]) == ("rate_limited", "paused", 2.0)
    assert rate["paused_until"] and rate["paused_until"] == sync["paused_until"]
    seen = _post(
        control_plane_url,
        admin,
        "knowledge.source.inspect",
        {"org": org, "namespace": ns, "name": NAME},
    )
    assert seen["rate"] == rate and seen["sync"]["paused_until"] == sync["paused_until"]
    assert seen["rate_budget"]["declared_rps"] == 2.0
    cards = _post(control_plane_url, admin, "knowledge.catalog", {"org": org, "namespace": ns})
    [card] = [c for c in cards["sources"] if c["name"] == NAME]
    assert card["rate"] == rate
    # The org's list of every source reads the same budget, and the pause as its state.
    org_admin = mint_test_token(
        org=org, namespaces=["*"], roles=["org_admin"], subject="oa@example.com"
    )
    page = _post(control_plane_url, org_admin, "knowledge.source.list_org", {"org": org})
    [row] = [r for r in page["sources"] if (r["namespace"], r["name"]) == (ns, NAME)]
    assert (row["state"], row["rate"]) == ("paused", rate)

    if auth_on_sync(control_plane_url):
        reader = mint_test_token(
            org=org, namespaces=[ns], roles=["viewer"], subject="rae@example.com"
        )
        assert "rate" not in _entry(control_plane_url, reader, org, ns)
