"""knowledge.ingest_retry against a running server and its ClickHouse: a job that failed
for good is fixed and retried by its id, without its content sent again, and ends ready;
a caller who cannot reach a failed job gets the answer an id nobody holds gets, and the
job stays failed. A job runs in this process, as a knowledge_ingest worker pass runs one
(the server under test runs no workers), with the reference extractor served in process."""

from __future__ import annotations

import hashlib
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from tests.integration._resources import unique_org

pytestmark = pytest.mark.usefixtures("ch_target_required")

SQL = b"-- Raw events are kept for 30 days.\nCREATE TABLE marmot_events (id UInt64) ENGINE = MergeTree ORDER BY id;\n"


async def _op(c: httpx.AsyncClient, op: str, **body: Any) -> dict[str, Any]:
    r = await c.post(f"/v1/{op}", json=body)
    assert r.status_code == 200, r.text
    return dict(r.json())


async def _work(org: str, ns: str, ingestion_id: str) -> str | None:
    """Run the job once in this process, as a worker pass that took it does."""
    from server.core.ch import get_client
    from server.knowledge.app import ingest_run
    from server.knowledge.store import ingestions

    ch = get_client()
    await ch.connect()
    try:
        job = await ingestions.get_ingestion(org, ns, ingestion_id)
        assert job is not None, ingestion_id
        return await ingest_run.take_and_run(job)
    finally:
        await ch.disconnect()


@pytest.mark.usefixtures("reference_extractor")
@pytest.mark.asyncio
async def test_a_failed_job_fixed_and_retried_by_id_ends_ready(
    control_plane_url: str, mint_test_token: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The job runs where no extractor is configured and fails for good
    (`format_unavailable`). Once one is, a namespace admin retries it by its id: it runs
    from the stored upload, ends ready, and its attempts started over."""
    from server.settings import settings

    org, ns = unique_org("ingest-retry-run"), "docs"
    headers = {"Authorization": f"Bearer {mint_test_token(org=org, roles=['admin'])}"}
    async with httpx.AsyncClient(base_url=control_plane_url, headers=headers, timeout=60) as c:
        up = await c.post(
            "/v1/knowledge.upload",
            params={
                "org": org,
                "namespace": ns,
                "filename": "retention.sql",
                "sha256": hashlib.sha256(SQL).hexdigest(),
            },
            content=SQL,
        )
        assert up.status_code == 201, up.text
        job = await _op(
            c,
            "knowledge.ingest",
            org=org,
            namespace=ns,
            upload_id=up.json()["upload_id"],
            source_uri="repo://retention.sql",
        )
        job_id = str(job["ingestion_id"])
        with monkeypatch.context() as m:
            m.setattr(settings, "document_extractor_url", "")
            m.setattr(settings, "document_extractors_json", "{}")
            assert await _work(org, ns, job_id) == "failed"
        failed = await _op(c, "knowledge.ingest_status", org=org, namespace=ns, ingestion_id=job_id)
        assert (failed["state"], failed["error_code"]) == ("failed", "format_unavailable")

        retried = await _op(c, "knowledge.ingest_retry", org=org, namespace=ns, ingestion_id=job_id)
        assert (retried["found"], retried["retried"], retried["state"]) == (True, True, "pending")
        assert await _work(org, ns, job_id) == "ready"
        status = await _op(c, "knowledge.ingest_status", org=org, namespace=ns, ingestion_id=job_id)
        assert (status["state"], status["attempts"], status["error_code"]) == ("ready", 1, "")
        doc = await _op(
            c, "knowledge.get", org=org, namespace=ns, source_uri="repo://retention.sql"
        )
        assert "marmot_events" in doc["content"]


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
