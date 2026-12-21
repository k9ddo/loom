"""`loom authority switch`'s copy of the stored answers, from a live ClickHouse into a
Postgres database of the test's own: each column of an answer lands as
`idempotency._pg_store` leaves a done one, the roles a replay checks included, and the
Postgres store's replay reads it back (`server/cli/authority_switch.py`,
`_copy_idempotency`)."""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.cli import authority_switch
from server.core import idempotency, pg
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        not os.environ.get("LOOM_CH_HOST"),
        reason="LOOM_CH_HOST not set — integration tests require a live CH",
    ),
]


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


async def test_the_switch_copies_every_column_of_a_stored_answer(ch: Any) -> None:
    import asyncpg

    org = unique_org("switch-answers")
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    checked = {
        "idempotency_key": f"{org}-checked",
        "org": org,
        "subject": "human:ana",
        "body_hash": "digest-checked",
        "operation": "memory.set",
        "status_code": 200,
        "response_body": json.dumps({"id": "m-1", "version": 1}),
        "response_headers": json.dumps({"x-loom-request": "r-1"}),
        "created_at": now,
        "expires_at": now + timedelta(hours=1),
        "row_namespace": "team",
        "handler_checks": {"ops": "reader", "notes": "writer"},
    }
    plain = {
        **checked,
        "idempotency_key": f"{org}-plain",
        "body_hash": "digest-plain",
        "operation": "memory.delete",
        "status_code": 204,
        "response_body": "",
        "response_headers": "{}",
        "row_namespace": "",
        "handler_checks": {},
    }
    await ch.insert("loom.idempotency", [checked, plain])

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            await pg.init_connection(conn)
            await authority_switch._copy_idempotency(ch, conn)
            rows = await conn.fetch(
                "SELECT * FROM loom.idempotency WHERE org = $1 ORDER BY key_hash", org
            )
        finally:
            await conn.close()

    got = {r["key_hash"]: dict(r) for r in rows}
    at = now.replace(tzinfo=UTC)
    assert got == {
        f"{org}-checked": {
            "org": org,
            "key_hash": f"{org}-checked",
            "subject": "human:ana",
            "operation": "memory.set",
            "request_digest": "digest-checked",
            "state": "done",
            "lease_token": 1,
            "lease_until": None,
            "revisions": [],
            "status_code": 200,
            "response_body": {"id": "m-1", "version": 1},
            "response_headers": {"x-loom-request": "r-1"},
            "created_at": at,
            "expires_at": at + timedelta(hours=1),
            "row_namespace": "team",
            "handler_checks": {"ops": "reader", "notes": "writer"},
        },
        f"{org}-plain": {
            "org": org,
            "key_hash": f"{org}-plain",
            "subject": "human:ana",
            "operation": "memory.delete",
            "request_digest": "digest-plain",
            "state": "done",
            "lease_token": 1,
            "lease_until": None,
            "revisions": [],
            "status_code": 204,
            "response_body": None,
            "response_headers": {},
            "created_at": at,
            "expires_at": at + timedelta(hours=1),
            "row_namespace": None,
            "handler_checks": None,
        },
    }
    # The replay a retry gets checks the roles the handler was admitted at.
    hit = idempotency._done_hit(got[f"{org}-checked"])
    assert hit.handler_checks == {"ops": "reader", "notes": "writer"}
    assert hit.row_namespace == "team"
    assert idempotency._done_hit(got[f"{org}-plain"]).handler_checks == {}
