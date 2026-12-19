"""memory.instructions_sync and memory.instructions_plan through the transport's gates,
with minted tokens.

The op names no single namespace, so the transport only asks that the token read
somewhere in the org (`row_scoped`); the handler checks writer on each namespace it records
in, and answers a token that writes none of them `not_writable`. A token narrowed to one
user is refused: a sync writes refs for every user's memories in the namespace and moves the
namespace's watermark. A plan is a read: it reads where the token reads, and a token
narrowed to one user plans from that user's memories alone.
"""

from __future__ import annotations

import time
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.auth.jwt import mint_token
from server.memory.app import instructions, instructions_plan
from server.settings import settings
from tests.unit.test_instructions_plan import World as PlanWorld
from tests.unit.test_instructions_plan import mid
from tests.unit.test_instructions_sync import ORG, TAG, World

_BODY = {
    "org": ORG,
    "repo": TAG,
    "commit": "1" * 40,
    "committed_at": int(time.time()) - 100,
    "namespaces": ["team", "app"],
}


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    """The refs table in memory; the namespace checks stay the real ones."""
    w = World()
    monkeypatch.setattr(instructions, "store", w)
    monkeypatch.setattr(instructions, "guidance_heads", w.read_heads)
    return w


@pytest.fixture
def http(monkeypatch: pytest.MonkeyPatch, world: World) -> TestClient:
    from server.transport import http as http_mod
    from server.transport.http import build_router

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(http_mod, "_emit_event", lambda *a, **k: None)
    app = FastAPI()
    app.include_router(build_router())
    return TestClient(app)


def _post(c: TestClient, token: str, body: dict[str, Any] = _BODY) -> Any:
    return c.post(
        "/v1/memory.instructions_sync", json=body, headers={"Authorization": f"Bearer {token}"}
    )


def test_scoped_token_sync(http: TestClient, world: World) -> None:
    """A token with per-namespace roles reaches the handler, which records only where the
    token writes and names the namespace it only reads."""
    token = mint_token(
        subject="sa:ci",
        org=ORG,
        namespaces=["team", "app"],
        roles=[],
        ns_roles={"team": "viewer", "app": "writer"},
        ttl_seconds=300,
        is_service_account=True,
    )
    r = _post(http, token)
    assert r.status_code == 200, r.text
    assert (r.json()["applied"], r.json()["reason"]) == (True, "")
    assert {row.namespace for row in world.table} == {"app"}

    viewer = mint_token(
        subject="sa:ci",
        org=ORG,
        namespaces=["team"],
        roles=[],
        ns_roles={"team": "viewer"},
        ttl_seconds=300,
        is_service_account=True,
    )
    r = _post(http, viewer, _BODY | {"namespaces": ["team"]})
    # A viewer everywhere reaches the handler, which names the namespace it cannot write.
    assert r.status_code == 200, r.text
    assert (r.json()["reason"], r.json()["refused_namespace"]) == ("not_writable", "team")
    assert {row.namespace for row in world.table} == {"app"}


def test_user_pinned_sync_refused(http: TestClient, world: World) -> None:
    token = mint_token(
        subject="sa:dev",
        org=ORG,
        namespaces=["app"],
        roles=["writer"],
        ttl_seconds=300,
        is_service_account=True,
        read_scope="own_user",
        read_user_id="u1",
    )
    r = _post(http, token, _BODY | {"namespaces": ["app"]})
    assert r.status_code == 403, r.text
    assert "read scope" in r.text
    assert world.table == []


# ---- memory.instructions_plan: a read at viewer, scoped by the token


@pytest.fixture
def plan_world(monkeypatch: pytest.MonkeyPatch) -> PlanWorld:
    """The plan's memories in memory; the namespace checks and the read scope stay real."""
    w = PlanWorld()
    for name, fake in {
        "store": w,
        "heads_by_ids": w.heads_by_ids,
        "memory_rows_by_identity_keys": w.rows_by_keys,
        "served_days_of": w.served_days_of,
        "marked_memories": w.marked_memories,
        "no_semantic_embedder": lambda: True,
    }.items():
        monkeypatch.setattr(instructions_plan, name, fake)

    async def own(org: str, ns: str) -> bool:
        return False

    monkeypatch.setattr(instructions_plan, "namespace_is_own", own)
    return w


def _plan(c: TestClient, token: str, body: dict[str, Any]) -> Any:
    return c.post(
        "/v1/memory.instructions_plan",
        json={"org": ORG, "repo": TAG, "include_taken_up": False} | body,
        headers={"Authorization": f"Bearer {token}"},
    )


def test_scoped_token_plan(http: TestClient, plan_world: PlanWorld) -> None:
    """A token with per-namespace roles reaches the handler, which reads where the token
    reads and names the namespace it cannot."""
    plan_world.memory(1, ns="app")
    token = mint_token(
        subject="sa:ci",
        org=ORG,
        namespaces=["app"],
        roles=[],
        ns_roles={"app": "viewer"},
        ttl_seconds=300,
        is_service_account=True,
    )
    r = _plan(http, token, {"namespaces": ["app"]})
    assert r.status_code == 200, r.text
    assert [a["memory_id"] for a in r.json()["added"]] == [mid(1)]
    r = _plan(http, token, {"namespaces": ["app", "team"]})
    assert r.status_code == 200, r.text
    assert (r.json()["reason"], r.json()["refused_namespace"]) == ("not_readable", "team")


def test_user_pinned_plan_reads_own_rows(http: TestClient, plan_world: PlanWorld) -> None:
    """A token narrowed to one user is served, and the locate carries its scope: another
    user's memory is neither added nor counted."""
    plan_world.memory(1, ns="app", user_id="u1")
    plan_world.memory(2, "Keep migrations additive.", ns="app", user_id="u2")
    token = mint_token(
        subject="sa:dev",
        org=ORG,
        namespaces=["app"],
        roles=["viewer"],
        ttl_seconds=300,
        is_service_account=True,
        read_scope="own_user",
        read_user_id="u1",
    )
    r = _plan(http, token, {"namespaces": ["app"], "user_id": "u1"})
    assert r.status_code == 200, r.text
    assert [a["memory_id"] for a in r.json()["added"]] == [mid(1)]
    assert r.json()["scanned"]["repo_tagged"] == 1
