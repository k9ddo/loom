"""knowledge.ingest_retry: a failed job queued again from its stored upload, under either
job authority, and the failure class a job's end records."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import pytest

from server.core.errors import PreconditionFailedError, ProviderUnavailableError
from server.knowledge.api.models_knowledge import (
    KnowledgeIngestRetryInput,
    KnowledgeIngestRetryOutput,
)
from server.knowledge.app import dependency_holds, ingest, ingest_jobs, ingest_run
from server.knowledge.store import pg_jobs
from tests.unit.test_knowledge_ingest import SQL, World, _answers, _ingest, _now, _run, _upload
from tests.unit.test_knowledge_ingest import on_pg as on_pg  # the fixture
from tests.unit.test_knowledge_ingest import world as world  # the fixture


def _retry(job_id: str, namespace: str = "ns") -> KnowledgeIngestRetryOutput:
    return asyncio.run(
        ingest.handle_knowledge_ingest_retry(
            KnowledgeIngestRetryInput(org="o", namespace=namespace, ingestion_id=job_id)
        )
    )


def _failed(world: World, monkeypatch: pytest.MonkeyPatch) -> str:
    """A job that failed on a defect of its run, which the patch then takes away."""

    def broken(*a: Any, **k: Any) -> Any:
        raise KeyError("boom")

    with monkeypatch.context() as m:
        m.setattr(ingest_run, "chunk_artifact", broken)
        job_id = _ingest(world, _upload(world))
        assert _run(world, job_id) == "failed"
    return job_id


def test_a_failed_job_runs_again_from_its_stored_upload(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_id = _failed(world, monkeypatch)
    failed = world.job(job_id)
    assert failed is not None and (failed["error_code"], failed["failure_class"]) == (
        "internal",
        "item",
    )
    out = _retry(job_id)
    assert (out.found, out.state, out.retried) == (True, "pending", True)
    assert out.next_attempt_at is not None
    job = world.job(job_id)
    assert job is not None and job["version"] > failed["version"]
    assert (job["state"], job["attempts"], job["error_code"], job["failure_class"]) == (
        "pending",
        0,
        "",
        "",
    )
    # The first writer's authorship and the job's identity stay.
    for kept in ("actor", "source_class", "agent", "user_id", "session_id", "sha256"):
        assert job[kept] == failed[kept], kept
    assert world.name_leases[-1][0] == ingest_jobs.lease_name(job_id)
    assert _run(world, job_id) == "ready" and len(world.documents) == 1


def test_a_second_retry_finds_the_job_pending_and_queues_nothing(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_id = _failed(world, monkeypatch)
    _retry(job_id)
    versions = len(world.jobs)
    out = _retry(job_id)
    assert (out.found, out.state, out.retried) == (True, "pending", False)
    assert out.next_attempt_at is not None and len(world.jobs) == versions


def test_a_job_that_did_not_fail_is_answered_as_it_is(world: World) -> None:
    job_id = _ingest(world, _upload(world))
    assert _run(world, job_id) == "ready"
    out = _retry(job_id)
    assert (out.found, out.state, out.retried, out.next_attempt_at) == (
        True,
        "ready",
        False,
        None,
    )


@pytest.mark.parametrize("job_id", ["not-a-uuid", "3f1c2a4e-0000-4000-8000-000000000001"])
def test_an_unknown_id_is_not_found(world: World, job_id: str) -> None:
    assert _retry(job_id) == KnowledgeIngestRetryOutput(found=False)


def test_a_job_of_another_namespace_answers_as_a_missing_one(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_id = _failed(world, monkeypatch)
    assert _retry(job_id, namespace="other") == KnowledgeIngestRetryOutput(found=False)
    assert world.job(job_id)["state"] == "failed"  # type: ignore[index]


def _refused(job_id: str) -> str:
    with pytest.raises(PreconditionFailedError) as e:
        _retry(job_id)
    return str(e.value.extra.get("reason"))


def test_a_cancelled_job_is_refused(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    job_id = _failed(world, monkeypatch)
    world.cancels.append(job_id)
    assert _refused(job_id) == "cancel_requested"
    assert world.job(job_id)["state"] == "failed"  # type: ignore[index]


def test_a_job_whose_upload_is_gone_is_refused(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_id = _failed(world, monkeypatch)
    world.originals.clear()
    assert _refused(job_id) == "original_gone"


def test_a_job_a_later_write_of_its_document_overtook_is_refused(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its older file would overwrite the newer revision."""
    job_id = _failed(world, monkeypatch)
    world.jobs[-1]["created_at"] = _now() - timedelta(minutes=5)
    later = _ingest(world, _upload(world, SQL + b"SELECT 2;\n"))
    assert _run(world, later) == "ready"
    assert _refused(job_id) == "superseded"


def test_under_postgres_a_failed_job_is_queued_again_with_a_new_token(
    world: World, monkeypatch: pytest.MonkeyPatch, on_pg: None
) -> None:
    written: list[str] = []

    async def write(sql: str, org: str, ns: str, ingestion_id: str, *rest: Any) -> Any:
        assert sql == pg_jobs._REOPEN
        written.append(ingestion_id)
        job = world.held.get(ingestion_id)
        if job is None or job["row"]["state"] != "failed":
            return None
        job["row"] = pg_jobs._decode(rest[-1])
        job["token"] += 1
        return {"lease_token": job["token"]}

    monkeypatch.setattr(pg_jobs, "_write", write)
    job_id = _failed(world, monkeypatch)
    token = world.held[job_id]["token"]
    out = _retry(job_id)
    assert (out.state, out.retried) == ("pending", True)
    held = world.held[job_id]
    assert held["token"] == token + 1 and held["row"]["attempts"] == 0
    assert world.job(job_id)["state"] == "pending", "the projection follows"  # type: ignore[index]
    assert world.name_leases == [], "Postgres holds the job: no lease by name"
    assert _retry(job_id).retried is False and written == [job_id]
    assert _run(world, job_id) == "ready"


def test_under_postgres_a_job_another_call_queued_meanwhile_is_left(
    world: World, monkeypatch: pytest.MonkeyPatch, on_pg: None
) -> None:
    job_id = _failed(world, monkeypatch)

    async def write(*a: Any) -> Any:
        return None  # the row no longer reads failed

    monkeypatch.setattr(pg_jobs, "_write", write)
    assert not asyncio.run(pg_jobs.reopen(dict(world.held[job_id]["row"], state="pending")))


def test_a_reopen_whose_job_no_longer_reads_failed_writes_nothing(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_id = _failed(world, monkeypatch)
    stale = dict(world.job(job_id))  # type: ignore[arg-type]
    assert asyncio.run(ingest_jobs.reopen(stale))
    versions = len(world.jobs)
    assert not asyncio.run(ingest_jobs.reopen(stale)), "read again under the lease"
    assert len(world.jobs) == versions


def test_a_reopen_another_holder_s_lease_blocks_writes_nothing(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import leases

    job_id = _failed(world, monkeypatch)

    async def taken(*a: Any, **k: Any) -> None:
        return None

    monkeypatch.setattr(leases, "take", taken)
    versions = len(world.jobs)
    assert not asyncio.run(ingest_jobs.reopen(dict(world.job(job_id))))  # type: ignore[arg-type]
    assert len(world.jobs) == versions


# ---- the failure class a job's end records -------------------------------------------


def test_a_dependency_failure_whose_dependency_answers_is_charged_with_its_class(
    world: World, settings_override: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings_override(knowledge_ingest_max_attempts=1)
    _answers(monkeypatch)
    world.fail_embed = ProviderUnavailableError("no answer", provider="p", model="m")
    job_id = _ingest(world, _upload(world))
    assert _run(world, job_id) == "failed"
    job = world.job(job_id)
    assert job is not None and (job["error_code"], job["failure_class"]) == (
        "retries_exhausted",
        "dependency",
    )


def test_a_held_job_waits_out_the_hold_with_no_attempt_spent(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def down(dep: str, **_: Any) -> bool:
        return True

    monkeypatch.setattr(dependency_holds, "down", down)
    world.fail_embed = ProviderUnavailableError("no answer", provider="p", model="m")
    job_id = _ingest(world, _upload(world))
    for _ in range(3):
        dependency_holds._reset_for_tests()
        assert _run(world, job_id) == "pending"
    job = world.job(job_id)
    assert job is not None and job["attempts"] == 0
    assert (job["error_code"], job["failure_class"]) == ("dependency_hold", "dependency")
    held = dependency_holds.held_shared()
    assert held is not None and held.dependency == "embedder"
    world.fail_embed = None
    assert _run(world, job_id) == "ready"
    assert world.job(job_id)["failure_class"] == ""  # type: ignore[index]
