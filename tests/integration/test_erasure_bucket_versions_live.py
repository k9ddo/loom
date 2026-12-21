"""A namespace erasure on a versioned document bucket, against live ClickHouse and a local
S3-compatible store (`LOOM_TEST_S3_ENDPOINT`, skipped without it): the erased originals'
noncurrent versions fail the census until a lifecycle rule expires them, and then pass
it with the bound the receipt names."""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest

from server.core import object_store
from server.erasure.app import saga_steps
from server.erasure.domain.failure_reason import NONCURRENT_UNEXPIRED_REASON
from server.erasure.domain.receipts import NONCURRENT_RESIDUE, BucketReach
from server.erasure.store import census as erasure_census
from server.erasure.store import steps_memory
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


async def _verify(org: str, ns: str) -> dict[str, Any]:
    holder: dict[str, Any] = {}
    await saga_steps._step_verify_residue(org, "namespace", ns, holder)
    return holder


async def test_noncurrent_versions_fail_the_census_until_a_rule_expires_them(
    s3: tuple[Any, str], ch: Any
) -> None:
    client, bucket = s3
    org, ns = unique_org("versions"), "docs"
    await blobs.put(org, ns, b"an original of acme", uploader="alice", ch=ch)
    await steps_memory.delete_document_blobs_by_namespace(org, ns, ch=ch)

    with pytest.raises(saga_steps.NoncurrentUnexpiredError) as ei:
        await _verify(org, ns)
    assert str(saga_steps.ErasureStepError("verify.residue", ei.value)) == (
        NONCURRENT_UNEXPIRED_REASON
    )
    assert await erasure_census.noncurrent_residue(org, ns) == (
        1,
        BucketReach(True, None, True, 1),
    )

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
    holder = await _verify(org, ns)
    assert holder["per_table"][NONCURRENT_RESIDUE] == 0
    assert holder["bucket"] == BucketReach(True, 1, True, 0)
    # No current version of the erased original is left.
    listed = client.list_object_versions(
        Bucket=bucket, Prefix=object_store.namespace_prefix(org, ns)
    )
    assert not [v for v in listed.get("Versions", []) if v["IsLatest"]]
