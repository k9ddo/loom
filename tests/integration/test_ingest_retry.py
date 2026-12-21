"""knowledge.ingest_retry against a running server and its ClickHouse: a caller who
cannot reach a failed job gets the answer an id nobody holds gets, and the job stays
failed."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from tests.integration._resources import unique_org

pytestmark = pytest.mark.usefixtures("ch_target_required")


@pytest.mark.asyncio
async def test_knowledge_ingest_retry_out_of_reach_answers_as_missing(
    control_plane_url: str, mint_test_token: Any
) -> None:
    """Another org's admin, and an admin of another namespace of this org, name this
    org's failed job: each answer equals the one for a fresh id."""
    from server.core.ch import get_client, own_write_reads
    from server.knowledge.store import ingestions

    org, other = unique_org("ingest-retry"), unique_org("ingest-retry-other")
    row = ingestions.ingestion_row(
        org=org,
        namespace="docs",
        ingestion_id=str(uuid.uuid4()),
        source_uri="repo://retention.sql",
        upload_id=str(uuid.uuid4()),
        sha256="a" * 64,
        state="failed",
        error_code="internal",
        failure_class="item",
        created_at=datetime.now(UTC).replace(tzinfo=None),
    )
    callers = [
        (mint_test_token(org=other, roles=["admin"]), other, "docs"),
        (mint_test_token(org=org, namespaces=["elsewhere"], roles=["admin"]), org, "elsewhere"),
    ]
    ch = get_client()
    await ch.connect()
    try:
        await ingestions.insert_ingestion(row)
        try:
            for token, as_org, namespace in callers:
                headers = {"Authorization": f"Bearer {token}"}
                async with httpx.AsyncClient(
                    base_url=control_plane_url, headers=headers, timeout=30
                ) as c:
                    answers = [
                        await c.post(
                            "/v1/knowledge.ingest_retry",
                            json={"org": as_org, "namespace": namespace, "ingestion_id": job},
                        )
                        for job in (row["ingestion_id"], str(uuid.uuid4()))
                    ]
                theirs, nobody = answers
                assert theirs.status_code == nobody.status_code == 200, theirs.text
                assert theirs.json() == nobody.json(), as_org
                assert theirs.json()["found"] is False
            with own_write_reads():
                job = await ingestions.get_ingestion(org, "docs", row["ingestion_id"])
            assert job is not None and job["state"] == "failed"
        finally:
            await ingestions.insert_ingestion(ingestions.ingestion_row(row, state="cancelled"))
    finally:
        await ch.disconnect()
