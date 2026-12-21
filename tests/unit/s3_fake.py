"""A fake S3 client for the calls `server.core.object_store` makes, over one dict per
bucket, with the store's SHA-256 check, paging, the error shape botocore raises, and a
bucket's versioning, lifecycle and replication rules.

A versioned bucket (`versioning` "Enabled" or "Suspended") keeps the object an overwrite or
a delete replaces as a noncurrent version, and a delete leaves a delete marker; its version
listing names each, as `list_object_versions` does. A bucket rule set to an exception
(`versioning`, a `lifecycle` entry, `replication`) is raised by the call that reads it."""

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
        self.versioning: str | Exception = ""  # "", "Enabled" or "Suspended"
        # (bucket, key) -> how many noncurrent versions, and delete markers, it has
        self.noncurrent: dict[tuple[str, str], int] = {}
        self.markers: dict[tuple[str, str], int] = {}
        # bucket -> its configuration; a bucket absent has none
        self.lifecycle: dict[str, dict[str, Any] | Exception] = {}
        self.replication: dict[str, Any] | Exception | None = None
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

    def _versions(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        """(key, version id) of every version under `prefix` in the store's order: by key,
        then the latest (the current object, or a delete marker, "marker") before the
        noncurrent ones."""
        keys = {k for b, k in [*self.objects, *self.noncurrent, *self.markers] if b == bucket}
        out: list[tuple[str, str]] = []
        for k in sorted(k for k in keys if k.startswith(prefix)):
            if (bucket, k) in self.objects:
                out.append((k, "current"))
            elif self.markers.get((bucket, k)):
                out.append((k, "marker"))
            out += [(k, f"v{i}") for i in range(self.noncurrent.get((bucket, k), 0))]
        return out

    def list_object_versions(
        self,
        *,
        Bucket: str,
        Prefix: str,
        MaxKeys: int = 1000,
        KeyMarker: str = "",
        VersionIdMarker: str = "",
    ) -> dict:
        """The versions under `Prefix` after (`KeyMarker`, `VersionIdMarker`), a page at a
        time: the current ones, the noncurrent ones and the delete markers."""
        self._refused("list_object_versions")
        call = {"Bucket": Bucket, "Prefix": Prefix, "MaxKeys": MaxKeys}
        if KeyMarker:
            call |= {"KeyMarker": KeyMarker, "VersionIdMarker": VersionIdMarker}
        self.version_listings.append(call)
        listed = self._versions(Bucket, Prefix)
        if KeyMarker:
            after = (KeyMarker, VersionIdMarker)
            listed = (
                listed[listed.index(after) + 1 :]
                if after in listed
                else [v for v in listed if v[0] > KeyMarker]
            )
        size = min(MaxKeys, self.PAGE)
        page = listed[:size]
        out: dict[str, Any] = {
            "Versions": [
                {"Key": k, "VersionId": v, "IsLatest": v == "current"}
                for k, v in page
                if v != "marker"
            ],
            "DeleteMarkers": [
                {"Key": k, "VersionId": v, "IsLatest": True} for k, v in page if v == "marker"
            ],
            "IsTruncated": len(listed) > size,
        }
        if out["IsTruncated"]:
            out |= {"NextKeyMarker": page[-1][0], "NextVersionIdMarker": page[-1][1]}
        return out

    def get_bucket_versioning(self, *, Bucket: str) -> dict:
        self._refused("get_bucket_versioning")
        if isinstance(self.versioning, Exception):
            raise self.versioning
        return {"Status": self.versioning} if self.versioning else {}

    def get_bucket_lifecycle_configuration(self, *, Bucket: str) -> dict:
        self._refused("get_bucket_lifecycle_configuration")
        found = self.lifecycle.get(Bucket)
        if found is None:
            raise client_error("NoSuchLifecycleConfiguration")
        if isinstance(found, Exception):
            raise found
        return found

    def get_bucket_replication(self, *, Bucket: str) -> dict:
        self._refused("get_bucket_replication")
        if self.replication is None:
            raise client_error("ReplicationConfigurationNotFoundError")
        if isinstance(self.replication, Exception):
            raise self.replication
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
