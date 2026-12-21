"""What an erasure reads of a versioned document bucket: its versioning and lifecycle
without its replicas, and the noncurrent versions an erased namespace's originals left
under its prefixes."""

from __future__ import annotations

import base64
import hashlib

import pytest

from server.core import object_store
from server.core.object_store import BucketRules, ObjectStoreError
from tests.unit.s3_fake import BUCKET, FakeS3, client_error

PREFIX = "loom/originals/acme/"


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> FakeS3:
    fake = FakeS3()
    monkeypatch.setattr(object_store, "_client", lambda: fake)
    return fake


def _put(s3: FakeS3, key: str) -> None:
    digest = base64.b64encode(hashlib.sha256(b"x").digest()).decode()
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"x", ChecksumSHA256=digest)


@pytest.mark.parametrize("status", ["Enabled", "Suspended"])
async def test_a_suspended_bucket_still_keeps_noncurrent_versions(s3: FakeS3, status: str) -> None:
    s3.versioning = status
    s3.expire_noncurrent(BUCKET, 3)
    assert await object_store.bucket_rules_async(BUCKET, PREFIX) == BucketRules(True, 3)


async def test_an_erasure_reads_the_bucket_rules_without_the_replication(s3: FakeS3) -> None:
    s3.versioning = "Enabled"
    s3.expire_noncurrent(BUCKET, 1)
    s3.refuse = {"get_bucket_replication"}
    assert await object_store.bucket_rules_async(BUCKET, PREFIX) == BucketRules(True, 1)
    # The doctor reads it, and names the permission the store refused.
    full = object_store.bucket_rules(BUCKET, PREFIX)
    assert (full.error, full.refused) == ("AccessDenied", "s3:GetReplicationConfiguration")


async def test_no_lifecycle_is_no_rule_and_a_refused_read_names_its_permission(s3: FakeS3) -> None:
    s3.versioning = "Enabled"
    assert await object_store.bucket_rules_async(BUCKET, PREFIX) == BucketRules(True, None)
    s3.refuse = {"get_bucket_lifecycle_configuration"}
    rules = await object_store.bucket_rules_async(BUCKET, PREFIX)
    assert (rules.error, rules.refused) == ("AccessDenied", "s3:GetLifecycleConfiguration")
    s3.refuse = {"get_bucket_versioning"}
    rules = await object_store.bucket_rules_async(BUCKET, PREFIX)
    assert (rules.versioned, rules.refused) == (False, "s3:GetBucketVersioning")


async def test_a_store_without_versioning_reads_as_not_versioned(s3: FakeS3) -> None:
    s3.versioning = client_error("NotImplemented")
    assert await object_store.bucket_rules_async(BUCKET, PREFIX) == BucketRules(False, None)
    # Versioned, without lifecycle rules: none expires a noncurrent version.
    s3.versioning, s3.lifecycle[BUCKET] = "Enabled", client_error("NotImplemented")
    assert await object_store.bucket_rules_async(BUCKET, PREFIX) == BucketRules(True, None)


async def test_a_read_a_gateway_does_not_allow_is_refused_not_unimplemented(s3: FakeS3) -> None:
    """A versioned bucket behind a gateway or policy that answers MethodNotAllowed may
    hold noncurrent versions: the read names the permission, as a denied one does."""
    s3.versioning = client_error("MethodNotAllowed")
    rules = await object_store.bucket_rules_async(BUCKET, PREFIX)
    assert (rules.error, rules.refused) == ("MethodNotAllowed", "s3:GetBucketVersioning")
    s3.versioning, s3.lifecycle[BUCKET] = "Enabled", client_error("MethodNotAllowed")
    rules = await object_store.bucket_rules_async(BUCKET, PREFIX)
    assert (rules.error, rules.refused) == ("MethodNotAllowed", "s3:GetLifecycleConfiguration")


async def test_the_noncurrent_versions_of_owned_keys_are_counted_under_the_prefix(
    s3: FakeS3,
) -> None:
    s3.versioning = "Enabled"
    for key in (PREFIX + "a", PREFIX + "b", PREFIX + "held", "loom/originals/other/c"):
        _put(s3, key)
    _put(s3, PREFIX + "b")  # an overwrite: one noncurrent version, the object current
    s3.delete_objects(
        Bucket=BUCKET, Delete={"Objects": [{"Key": PREFIX + "a"}, {"Key": PREFIX + "held"}]}
    )
    s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": "loom/originals/other/c"}]})
    s3.PAGE = 1000  # one page

    left = await object_store.noncurrent_left(BUCKET, PREFIX, lambda key: not key.endswith("held"))

    # a's deleted original and b's overwritten one; the held key, the other namespace's
    # key, the current object and the delete markers are not counted.
    assert left == 2
    assert s3.version_listings == [{"Bucket": BUCKET, "Prefix": PREFIX, "MaxKeys": 1000}]


async def test_the_listing_reads_past_pages_of_keys_it_does_not_own_and_stops_at_one_it_does(
    s3: FakeS3,
) -> None:
    s3.versioning = "Enabled"
    for key in ("a1", "a2", "b", "c"):
        _put(s3, PREFIX + key)
        _put(s3, PREFIX + key)  # each with one noncurrent version
    owned = {PREFIX + "b", PREFIX + "c"}

    left = await object_store.noncurrent_left(BUCKET, PREFIX, owned.__contains__)

    # Two versions a page: a1's two, a2's two, then b's, where it stops (c is not read).
    assert left == 1
    assert [
        (c.get("KeyMarker", ""), c.get("VersionIdMarker", "")) for c in s3.version_listings
    ] == [
        ("", ""),
        (PREFIX + "a1", "v0"),
        (PREFIX + "a2", "v0"),
    ]
    # Nothing owned: the listing ends with none found.
    assert await object_store.noncurrent_left(BUCKET, PREFIX, lambda key: False) == 0


async def test_a_refused_version_listing_fails_closed(s3: FakeS3) -> None:
    s3.refuse = {"list_object_versions"}
    with pytest.raises(ObjectStoreError, match=r"list versions failed \(AccessDenied\)"):
        await object_store.noncurrent_left(BUCKET, PREFIX, lambda key: True)
