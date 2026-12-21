"""A namespace erasure on a versioned document bucket, against live ClickHouse and a local
S3-compatible store (`LOOM_TEST_S3_ENDPOINT`, skipped without it): the erased originals'
noncurrent versions fail the saga until a lifecycle rule expires them; the recovery pass
then completes it, and its receipt names when the rule removes them."""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from typing import Any

import pytest

from server.core import object_store
from server.core.datetimes import as_aware_utc
from server.erasure.api.erasure import ErasureRequestInput, ErasureStatusInput
from server.erasure.app import saga
from server.erasure.app.handlers import handle_erasure_status
from server.erasure.domain.failure_reason import NONCURRENT_UNEXPIRED_REASON
from server.erasure.domain.receipts import NONCURRENT_RESIDUE
from server.erasure.store import ledger as erasure_ledger
from server.erasure.workers import recovery
from server.knowledge.store import blobs
from server.settings import settings
from tests.integration._resources import unique_org

pytestmark = [pytest.mark.usefixtures("ch_target_required", "no_mirrors"), pytest.mark.asyncio]


@pytest.fixture
def no_mirrors(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _none(org: str, namespaces: list[str], **_: object) -> dict[str, str]:
        return {}

    monkeypatch.setattr("server.knowledge.app.mirrors.mirrors_of", _none)


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Any, str]]:
    endpoint = os.environ.get("LOOM_TEST_S3_ENDPOINT") or pytest.skip("needs LOOM_TEST_S3_ENDPOINT")
    import boto3

    for name, value in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(name, value)
    bucket = f"loom-it-{uuid.uuid4().hex[:12]}"
    client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1")
    client.create_bucket(Bucket=bucket)
    client.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    for field, value in {
        "document_object_store": "s3",
        "document_s3_bucket": bucket,
        "document_s3_endpoint_url": endpoint,
        "document_s3_region": "us-east-1",
        "document_s3_prefix": "it/originals",
    }.items():
        monkeypatch.setattr(settings, field, value)
    object_store._client_for.cache_clear()
    yield client, bucket
    object_store._client_for.cache_clear()
    listed = client.list_object_versions(Bucket=bucket)
    every = listed.get("Versions", []) + listed.get("DeleteMarkers", [])
    if every:
        client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": v["Key"], "VersionId": v["VersionId"]} for v in every]},
        )
    client.delete_bucket(Bucket=bucket)


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    c = get_client()
    await c.connect()
    yield c
    await c.disconnect()


async def test_noncurrent_versions_fail_the_saga_until_a_rule_expires_them(
    s3: tuple[Any, str], ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, bucket = s3
    org, ns = unique_org("versions"), "docs"
    # The recovery pass reads every org's sagas: this case resumes its own alone.
    live = f"{erasure_ledger.LIVE_LEDGER} AND org = '{org}'"
    monkeypatch.setattr(erasure_ledger, "LIVE_LEDGER", live)
    await blobs.put(org, ns, b"an original of acme", uploader="alice", ch=ch)

    request, row, erasure_id, now = await saga.begin_erasure(
        ErasureRequestInput(org=org, scope_type="namespace", scope_value=ns, requester="it")
    )
    out = await saga.run_saga(
        input=request, row=row, erasure_id=erasure_id, requested_at=now, previously_completed=set()
    )
    assert out.status == "failed"
    assert out.failure_reason == NONCURRENT_UNEXPIRED_REASON
    assert out.residue == {NONCURRENT_RESIDUE: 1}

    client.put_bucket_lifecycle_configuration(
        Bucket=bucket,
        LifecycleConfiguration={
            "Rules": [
                {
                    "ID": "expire-noncurrent",
                    "Status": "Enabled",
                    "Filter": {"Prefix": ""},
                    "NoncurrentVersionExpiration": {"NoncurrentDays": 1},
                }
            ]
        },
    )
    await asyncio.sleep(1.1)  # the checkpoints keep whole seconds
    result = await recovery.run_pass(recovery.RecoveryConfig(stale_threshold_seconds=0))
    assert result.completed == 1, result.errors

    status = await handle_erasure_status(ErasureStatusInput(erasure_id=erasure_id))
    assert status.status == "completed" and status.completed_at is not None
    [versions] = [c for c in status.copies_reached or [] if c.store == NONCURRENT_RESIDUE]
    assert (versions.residue, versions.note) == (0, "noncurrent_days:1")
    # Within 72 hours of completion, a second added for the ledger's whole seconds.
    bound = as_aware_utc(status.completed_at) + timedelta(
        hours=object_store.bound_hours(1), seconds=1
    )
    assert versions.gone_by is not None and versions.gone_by <= bound
    # No current version of the erased original is left.
    listed = client.list_object_versions(
        Bucket=bucket, Prefix=object_store.namespace_prefix(org, ns)
    )
    assert not [v for v in listed.get("Versions", []) if v["IsLatest"]]
