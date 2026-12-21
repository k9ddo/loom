"""Which per-item content a read serves when the call does not say, over HTTP against a
server that requires sign-in. A pack leaves a mirrored passage out unless asked and
counts it in `applied` for the reader the copy's list admits; asked, it serves the
passage under that list and counts nothing left out. A search serves the passage
unasked."""

from __future__ import annotations

import os
from typing import Any
from uuid import uuid4

import httpx
import pytest

from tests.integration._resources import unique_org
from tests.integration.fixtures.access import release_build


def _per_item(answer: dict[str, Any]) -> dict[str, Any] | None:
    """The answer's `include_per_item` entry of `applied`; None when it has none."""
    found = [e for e in answer.get("applied") or [] if e["field"] == "include_per_item"]
    assert len(found) <= 1, found
    return found[0] if found else None


async def test_a_pack_leaves_a_mirrored_passage_out_unless_asked_and_a_search_serves_it() -> None:
    base = os.environ.get("LOOM_BASE_URL") or pytest.skip("LOOM_BASE_URL not set")
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    from server.auth.jwt import mint_token
    from server.core import pg
    from server.core.ch import get_client, set_query_tag
    from server.knowledge.domain.access_list import AccessList
    from server.settings import settings
    from tests.integration import _mirrored_copy

    assert settings.auth_actually_required(), "Run signed mirror HTTP cases in the auth-on profile"

    org, namespace = unique_org("per-item-reads"), "team"
    secret = f"the vault code {uuid4().hex} opens the east archive"

    def person(subject: str) -> str:
        return mint_token(
            subject,
            org,
            [namespace],
            ["viewer"],
            ttl_seconds=600,
            is_service_account=False,
            session_id=str(uuid4()),
        )

    # The copy's list names X; Y reads the namespace and not the copy.
    x, y = person("source-owner"), person("outsider")
    ch = get_client()
    set_query_tag("test.per_item_reads")
    try:
        await ch.connect()
        await _mirrored_copy.install(
            org, namespace, secret, AccessList(owner="source-owner"), embed=secret
        )
        async with httpx.AsyncClient(base_url=base, timeout=30) as client:

            async def call(
                token: str, op: str, headers: dict[str, str] | None = None, **fields: Any
            ) -> dict[str, Any]:
                response = await client.post(
                    f"/v1/{op}",
                    json={"org": org, "namespace": namespace, "agent": "reader", **fields},
                    headers={"Authorization": "Bearer " + token, **(headers or {})},
                )
                assert response.status_code == 200, response.text[:400]
                return response.json()

            async def pack(token: str, **fields: Any) -> dict[str, Any]:
                return await call(
                    token, "context.pack", query=secret, include_knowledge=True, **fields
                )

            # Unasked, the pack serves no mirrored passage and counts the one X may read.
            unasked = await pack(x)
            assert secret not in unasked["rendered"]
            assert _per_item(unasked) == {
                "field": "include_per_item",
                "requested": None,
                "served": {"items": "none", "rows": "none"},
                "setting": None,
                "reason": "left_out",
                "left_out": 1,
            }
            # Y's answer reads the same, with nothing Y may read left out.
            unseen = await pack(y)
            assert secret not in unseen["rendered"]
            assert _per_item(unseen) == {**_per_item(unasked), "left_out": 0}

            # Asked, the pack serves the passage to X under the copy's list, and not to Y.
            # A recall read that asks still counts, with nothing left out.
            asked = await pack(x, include_per_item=True)
            assert secret in asked["rendered"]
            admitted = {"items": "admitted", "rows": "admitted"}
            assert _per_item(asked) == {
                **_per_item(unasked),
                "requested": True,
                "served": admitted,
                "left_out": 0,
            }
            assert secret not in (await pack(y, include_per_item=True))["rendered"]

            # A search serves it unasked. A client of this release is told nothing; an
            # earlier one is served the passage and its own rows alone, and told so.
            earlier = {"items": "admitted", "rows": "own"}
            for headers, entry in (
                ({"X-Loom-SDK": release_build("loom-py")}, None),
                (None, {**_per_item(unasked), "served": earlier, "left_out": 0}),
            ):
                found = await call(
                    x, "knowledge.search", headers, query=secret, namespace_scope="this"
                )
                assert secret in [hit["content"] for hit in found["results"]]
                assert _per_item(found) == entry
    finally:
        try:
            await ch.disconnect()
        finally:
            await pg.close_pool()
