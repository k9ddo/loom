"""A dependency outage holds an ingest job instead of failing it, end to end on the server's
ClickHouse: with the embedder not answering, the job's run goes back to pending
(`dependency_hold`, class `dependency`) with its attempt refunded, and the process holds
its passes; once the embedder answers again, the job's next run publishes it and ends the
hold. The job runs in this process, as a knowledge_ingest worker pass runs one (the server
under test runs no workers), with the reference extractor served in process."""

from __future__ import annotations

import hashlib
import uuid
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


async def _ingest(c: httpx.AsyncClient, org: str, ns: str, uri: str) -> str:
    r = await c.post(
        "/v1/knowledge.upload",
        params={
            "org": org,
            "namespace": ns,
            "filename": "retention.sql",
            "sha256": hashlib.sha256(SQL).hexdigest(),
        },
        content=SQL,
    )
    assert r.status_code == 201, r.text
    job = await _op(
        c,
        "knowledge.ingest",
        org=org,
        namespace=ns,
        upload_id=r.json()["upload_id"],
        source_uri=uri,
    )
    return str(job["ingestion_id"])


async def _work(org: str, ns: str, ingestion_id: str) -> tuple[str | None, dict[str, Any]]:
    """Run the job once in this process, as a worker pass that took it does: the state the
    run answers, and the job's row after it."""
    from server.core.ch import get_client, own_write_reads
    from server.knowledge.app import ingest_run
    from server.knowledge.store import ingestions

    ch = get_client()
    await ch.connect()
    try:
        job = await ingestions.get_ingestion(org, ns, ingestion_id)
        assert job is not None, ingestion_id
        state = await ingest_run.take_and_run(job)
        with own_write_reads():
            row = await ingestions.get_ingestion(org, ns, ingestion_id)
        assert row is not None, ingestion_id
        return state, row
    finally:
        await ch.disconnect()


@pytest.mark.usefixtures("reference_extractor")
@pytest.mark.asyncio
async def test_an_embedder_outage_holds_the_job_uncharged_and_its_recovery_publishes_it(
    control_plane_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One attempt allowed: a charged failure would fail the job, so a pending job after
    the outage is one whose attempt the hold refunded."""
    from server.core.errors import ProviderUnavailableError
    from server.embedding import get_embedder
    from server.knowledge.app import dependency_holds
    from server.settings import settings

    async def unanswered(texts: list[str]) -> list[list[float]]:
        raise ProviderUnavailableError("no answer", provider="fake", model="fake")

    org, ns = unique_org("dependency-hold"), "docs"
    uri = f"repo://retention-{uuid.uuid4().hex[:6]}.sql"
    monkeypatch.setattr(settings, "knowledge_ingest_max_attempts", 1)
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        job_id = await _ingest(c, org, ns, uri)
        with monkeypatch.context() as m:
            # The probe that confirms the outage goes unanswered too.
            m.setattr(get_embedder(), "embed_many", unanswered)
            state, row = await _work(org, ns, job_id)
        assert state == "pending"
        assert (row["attempts"], row["failure_class"]) == (0, "dependency"), row
        held = await _op(c, "knowledge.ingest_status", org=org, namespace=ns, ingestion_id=job_id)
        assert (held["state"], held["error_code"], held["attempts"]) == (
            "pending",
            "dependency_hold",
            0,
        ), held
        hold = dependency_holds.held_shared()
        assert hold is not None and hold.dependency == "embedder"

        state, row = await _work(org, ns, job_id)
        assert state == "ready"
        assert (row["attempts"], row["failure_class"]) == (1, ""), row
        done = await _op(c, "knowledge.ingest_status", org=org, namespace=ns, ingestion_id=job_id)
        assert (done["state"], done["error_code"]) == ("ready", ""), done
        assert dependency_holds.held_shared() is None
        assert "embedder" in dependency_holds.recovered_since(None)
        doc = await _op(c, "knowledge.get", org=org, namespace=ns, source_uri=uri)
        assert "marmot_events" in doc["content"]
