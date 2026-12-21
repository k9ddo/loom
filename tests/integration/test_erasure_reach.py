"""An erasure receipt names every store its saga reached: each census key with what is
left there, the server's caches with when they are gone, and, for a document bucket,
its earlier versions. The status repeats the request's answer, and a caller of another
org reads no receipt."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest

from tests.integration._resources import unique_org

pytestmark = [pytest.mark.slow, pytest.mark.asyncio]


@pytest.fixture
async def admin(control_plane_url: str, mint_test_token: Any) -> AsyncIterator[Any]:
    from loom import Agent

    org = unique_org("erasure-reach")
    tok = mint_test_token(org=org, namespaces=["*"], roles=["org_admin", "admin", "writer"])
    ns = f"reach-{uuid.uuid4().hex[:6]}"
    async with Agent(
        org=org, namespace=ns, agent="ops", base_url=control_plane_url, api_key=tok
    ) as a:
        yield a


def _check_reach(answer: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The answer's stores by key: every census key once, each with nothing left."""
    reached = answer["copies_reached"]
    stores = [r["store"] for r in reached]
    assert len(stores) == len(set(stores)), stores
    by_store = {r["store"]: r for r in reached}
    for key in answer["census"]:
        assert by_store[key]["residue"] == 0, by_store[key]
    assert all(r["label"] for r in reached)
    caches = by_store["process_caches"]
    assert caches["note"] == "ttl" and caches["gone_by"] is not None
    return by_store


async def test_a_namespace_erasure_names_every_store_it_reached(admin: Any) -> None:
    ns = admin.namespace
    await admin.memory.set("k1", {"data": "acme"}, memory_type="semantic")
    await admin.knowledge.add("Some content for the namespace", source_uri=f"src://{ns}")

    result = await admin.erasure.request_namespace(ns, requester="ops@example.com")
    assert result["status"] == "completed"
    by_store = _check_reach(result)
    assert {"loom.memory", "loom.chunks", "loom.documents"} <= set(by_store)
    assert by_store["loom.memory"]["step"]

    status = await admin.erasure.status(result["erasure_id"])
    assert status["copies_reached"] == result["copies_reached"]


async def test_a_user_erasure_names_every_store_it_reached(admin: Any) -> None:
    target = f"rita-{uuid.uuid4().hex[:6]}"
    await admin.memory.set("diet", "rita is vegetarian", memory_type="preference", user_id=target)

    result = await admin.erasure.request_user_id(target, requester="ops@example.com")
    assert result["status"] == "completed"
    assert "loom.memory" in _check_reach(result)
    status = await admin.erasure.status(result["erasure_id"])
    assert status["copies_reached"] == result["copies_reached"]


async def test_another_orgs_caller_reads_no_receipt(
    admin: Any, control_plane_url: str, mint_test_token: Any
) -> None:
    from loom import Agent

    result = await admin.erasure.request_namespace(admin.namespace, requester="ops@example.com")
    other = unique_org("erasure-reach-other")
    tok = mint_test_token(org=other, namespaces=["*"], roles=["org_admin", "admin"])
    async with Agent(
        org=other, namespace="ops", agent="ops", base_url=control_plane_url, api_key=tok
    ) as stranger:
        assert await stranger.erasure.status(result["erasure_id"]) is None
