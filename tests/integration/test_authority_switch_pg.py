"""`loom authority switch`'s copies, from a live ClickHouse into a Postgres database of the
test's own (`server/cli/authority_switch.py`): each column of a stored answer lands as
`idempotency._pg_store` leaves a done one but plain, the roles a replay checks included,
and once the first boot's seal ran over it the Postgres store's replay opens it with them
(`_copy_idempotency`); each ended erasure of the ledger lands in the Postgres ledger's
shape, completed or abandoned (`_copy_ledger`)."""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.cli import authority_switch
from server.core import content_keys, idempotency, pg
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
            # The first boot under the Postgres authority seals the answers stored plain.
            after = None
            while True:
                async with conn.transaction():
                    _, after = await content_keys.seal_plain(
                        conn, idempotency.ANSWERS, after, 1000, 32 << 20
                    )
                if after is None:
                    break
            sealed = {
                r["key_hash"]: dict(r)
                for r in await conn.fetch("SELECT * FROM loom.idempotency WHERE org = $1", org)
            }
            hits = {
                key: await idempotency._done_hit(
                    conn, idempotency.Scope(key=key, org=org, subject="human:ana"), row
                )
                for key, row in sealed.items()
            }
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
    # Sealed by the boot, the replay a retry gets opens the answer and checks the roles
    # the handler was admitted at.
    assert set(sealed[f"{org}-checked"]["response_body"]) == {"enc"}
    checked, plain = hits[f"{org}-checked"], hits[f"{org}-plain"]
    assert checked is not None and plain is not None
    assert checked.body == {"id": "m-1", "version": 1}
    assert checked.handler_checks == {"ops": "reader", "notes": "writer"}
    assert checked.row_namespace == "team"
    assert (plain.body, plain.handler_checks) == (None, {})


async def test_the_switch_copies_each_ended_erasure_of_the_ledger(ch: Any) -> None:
    """A completed and an abandoned request land with every column the Postgres ledger
    holds; the saga's Postgres steps, the shared versions it erased and its key deletion
    keep their defaults, since an erasure under the ClickHouse authority recorded none."""
    import asyncpg

    from server.erasure.domain.failure_reason import ABANDONED_REASON_PREFIX

    org = unique_org("switch-ledger")
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    done, gave_up = uuid.uuid4(), uuid.uuid4()
    base = {
        "org": org,
        "requester": "human:ana",
        "current_step": 0,
        "failure_reason": "",
        "requested_at": now - timedelta(hours=2),
        "version": 1,
    }
    await ch.insert(
        "loom.erasure_requests",
        [
            {
                **base,
                "id": done,
                "scope_type": "namespace",
                "scope_value": "team",
                "urgency": "urgent",
                "status": "completed",
                "completed_at": now - timedelta(hours=1),
                "purge": True,
                "mirror_marked": True,
            },
            {
                **base,
                "id": gave_up,
                "scope_type": "user",
                "scope_value": "u-7",
                "urgency": "normal",
                "status": "failed",
                "failure_reason": f"{ABANDONED_REASON_PREFIX}5): a step kept failing",
                "completed_at": now - timedelta(minutes=30),
                "purge": False,
                "mirror_marked": False,
            },
        ],
    )

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            await pg.init_connection(conn)
            await authority_switch._copy_ledger(ch, conn)
            rows = await conn.fetch("SELECT * FROM loom.erasure_ledger WHERE org = $1", org)
        finally:
            await conn.close()

    at = now.replace(tzinfo=UTC)
    common = {
        "org": org,
        "requester": "human:ana",
        "requested_at": at - timedelta(hours=2),
        "pg_steps": [],
        "shared_erased": {},
        "keys_deleted": False,
    }
    assert {r["id"]: dict(r) for r in rows} == {
        done: {
            **common,
            "id": done,
            "scope_type": "namespace",
            "scope_value": "team",
            "purge": True,
            "urgency": "urgent",
            "completed_at": at - timedelta(hours=1),
            "abandoned_at": None,
            "mirror_marked": True,
        },
        gave_up: {
            **common,
            "id": gave_up,
            "scope_type": "user",
            "scope_value": "u-7",
            "purge": False,
            "urgency": "normal",
            "completed_at": None,
            "abandoned_at": at - timedelta(minutes=30),
            "mirror_marked": False,
        },
    }
