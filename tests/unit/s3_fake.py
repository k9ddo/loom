"""A fake S3 client for the calls `server.core.object_store` makes, over one dict per
bucket, with the store's SHA-256 check, paging, the error shape botocore raises, and a
bucket's versioning, lifecycle and replication rules.

A versioned bucket (`versioning` "Enabled" or "Suspended") keeps the object an overwrite or
a delete replaces as a noncurrent version, and a delete leaves a delete marker; its version
listing names each, as `list_object_versions` does."""

from __future__ import annotations

import base64
import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any

BUCKET = "originals"


def client_error(code: str) -> Exception:
    from botocore.exceptions import ClientError

    return ClientError({"Error": {"Code": code}}, "S3")


class Body:
    def __init__(self, data: bytes) -> None:
        self.data, self.pos, self.closed = data, 0, False

    def read(self, n: int = -1) -> bytes:
        end = len(self.data) if n < 0 else self.pos + n
        out, self.pos = self.data[self.pos : end], min(end, len(self.data))
        return out

    def close(self) -> None:
        self.closed = True


class FakeS3:
    """The calls `object_store` makes. Lists page by at most two keys so every listing
    crosses a page. `fail` names an operation that raises a server error, and `refuse` the
    methods the store answers AccessDenied."""

    PAGE = 2

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], tuple[bytes, datetime]] = {}
        self.fail: str = ""  # an operation that raises a server error
        self.refuse: set[str] = set()
        self.versioning = ""  # "", "Enabled" or "Suspended"
        # (bucket, key) -> how many noncurrent versions, and delete markers, it has
        self.noncurrent: dict[tuple[str, str], int] = {}
        self.markers: dict[tuple[str, str], int] = {}
        self.lifecycle: dict[str, dict[str, Any]] = {}  # bucket -> its configuration
        self.replication: dict[str, Any] | None = None
        self.version_listings: list[dict[str, Any]] = []  # each call's arguments

    def _check(self, op: str) -> None:
        if self.fail == op:
            raise client_error("InternalError")

    def _refused(self, method: str) -> None:
        if method in self.refuse:
            raise client_error("AccessDenied")

    def _replace(self, bucket: str, key: str) -> None:
        """A versioned bucket keeps the object `key` held as a noncurrent version."""
        if self.versioning and (bucket, key) in self.objects:
            self.noncurrent[(bucket, key)] = self.noncurrent.get((bucket, key), 0) + 1

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ChecksumSHA256: str) -> dict:
        self._check("put")
        if base64.b64encode(hashlib.sha256(Body).digest()).decode() != ChecksumSHA256:
            raise client_error("BadDigest")
        self._replace(Bucket, Key)
        self.objects[(Bucket, Key)] = (Body, datetime.now(UTC))
        return {}

    def get_object(self, *, Bucket: str, Key: str) -> dict:
        self._check("get")
        if (Bucket, Key) not in self.objects:
            raise client_error("NoSuchKey")
        return {"Body": Body(self.objects[(Bucket, Key)][0])}

    def list_objects_v2(
        self, *, Bucket: str, Prefix: str, MaxKeys: int = 1000, StartAfter: str = ""
    ) -> dict:
        self._check("list")
        keys = sorted(
            k for b, k in self.objects if b == Bucket and k.startswith(Prefix) and k > StartAfter
        )
        page = keys[: min(MaxKeys, self.PAGE)]
        return {
            "IsTruncated": len(keys) > len(page),
            "Contents": [{"Key": k, "LastModified": self.objects[(Bucket, k)][1]} for k in page],
        }

    def delete_objects(self, *, Bucket: str, Delete: dict) -> dict:
        self._check("delete")
        for o in Delete["Objects"]:
            key = (Bucket, o["Key"])
            self._replace(*key)
            if self.versioning:
                self.markers[key] = self.markers.get(key, 0) + 1
            self.objects.pop(key, None)
        return {}

    def list_object_versions(self, *, Bucket: str, Prefix: str, MaxKeys: int = 1000) -> dict:
        """Every version under `Prefix` on one page: the current ones, the noncurrent
        ones and the delete markers."""
        self._refused("list_object_versions")
        self.version_listings.append({"Bucket": Bucket, "Prefix": Prefix, "MaxKeys": MaxKeys})
        versions: list[dict[str, Any]] = []
        markers: list[dict[str, Any]] = []
        for (b, k), n in sorted(self.noncurrent.items()):
            if b == Bucket and k.startswith(Prefix):
                versions += [{"Key": k, "VersionId": f"v{i}", "IsLatest": False} for i in range(n)]
        for b, k in sorted(self.objects):
            if b == Bucket and k.startswith(Prefix):
                versions.append({"Key": k, "VersionId": "current", "IsLatest": True})
        for b, k in sorted(self.markers):
            if b == Bucket and k.startswith(Prefix) and (b, k) not in self.objects:
                markers.append({"Key": k, "VersionId": "marker", "IsLatest": True})
        return {"Versions": versions, "DeleteMarkers": markers, "IsTruncated": False}

    def get_bucket_versioning(self, *, Bucket: str) -> dict:
        self._refused("get_bucket_versioning")
        return {"Status": self.versioning} if self.versioning else {}

    def get_bucket_lifecycle_configuration(self, *, Bucket: str) -> dict:
        self._refused("get_bucket_lifecycle_configuration")
        if Bucket not in self.lifecycle:
            raise client_error("NoSuchLifecycleConfiguration")
        return self.lifecycle[Bucket]

    def get_bucket_replication(self, *, Bucket: str) -> dict:
        self._refused("get_bucket_replication")
        if self.replication is None:
            raise client_error("ReplicationConfigurationNotFoundError")
        return {"ReplicationConfiguration": self.replication}

    def expire_noncurrent(self, bucket: str, days: int, prefix: str = "") -> None:
        """A lifecycle rule of `days` NoncurrentDays on `prefix`."""
        self.lifecycle[bucket] = {
            "Rules": [
                {
                    "Status": "Enabled",
                    "Filter": {"Prefix": prefix},
                    "NoncurrentVersionExpiration": {"NoncurrentDays": days},
                }
            ]
        }

    def keys(self) -> list[str]:
        return sorted(k for _, k in self.objects)

    def age_all(self, seconds: int) -> None:
        for k, (data, when) in list(self.objects.items()):
            self.objects[k] = (data, when - timedelta(seconds=seconds))
