#!/usr/bin/env python3
"""Check that a completed namespace erasure left no copy of its originals in the document
bucket once the receipt's bound has passed.

Usage:
    LOOM_API_KEY=<admin token> python dev/check_erasure_bucket.py \\
        --org acme --erasure-id <id> [--replica-bucket <name>]

It reads the receipt through `erasure.status`, and lists every object version under each
namespace prefix of the scope in the document bucket (the server's `LOOM_DOCUMENT_S3_*`
settings and the standard AWS credential chain), and in the replica bucket when one is
given. A version written after the erasure completed is not counted: it is no copy of an
erased original; nor is a key under a prefix that is another scope's original (after a
prefix change). It prints:

    {"requested_at": ..., "completed_at": ..., "measured_at": ..., "bound": ...,
     "current_left": 0, "held_left": 0, "noncurrent_left": 0,
     "replica_noncurrent_left": 0}

`bound` is the receipt's `gone_by` for the bucket's earlier versions, or `completed_at`
when the bucket keeps none (not versioned). An original a legal hold keeps stays current:
in a namespace whose documents the receipt lists as waiting on a hold (`waiting_on_holds`,
which needs a token that may read those holds), up to that many originals with a current
version are held, counted in `held_left`, and none of their versions fails anything, as
the census leaves every version of a held original out; any more are `current_left`.
`replica_noncurrent_left` counts every version left in the replica, current or not, but
those of held originals (null without `--replica-bucket`).

Exit codes:
    0   nothing left, at or after the bound
    1   a copy left at or after the bound
    2   run before the bound, or bad arguments, or an erasure that is not a completed
        namespace erasure
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from server.core import object_store
from server.erasure.domain.receipts import NONCURRENT_RESIDUE
from server.erasure.domain.scopes import scope_namespaces
from server.settings import settings


def _status(base_url: str, token: str, erasure_id: str) -> dict[str, Any]:
    req = urllib.request.Request(
        f"{base_url.rstrip('/')}/v1/erasure.status",
        data=json.dumps({"erasure_id": erasure_id}).encode(),
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read())


def _now() -> datetime:
    return datetime.now(UTC)


def _when(value: str) -> datetime:
    at = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=UTC)


def _versions(
    client: Any, bucket: str, org: str, namespaces: list[str], before: datetime
) -> dict[str, dict[str, list[int]]]:
    """Each namespace's originals written by `before`: key -> [current, noncurrent]
    versions; a delete marker holds no bytes and is not counted."""
    out: dict[str, dict[str, list[int]]] = {}
    pages = client.get_paginator("list_object_versions")
    for ns in namespaces:
        keys: dict[str, list[int]] = {}
        prefix = object_store.namespace_prefix(org, ns)
        for page in pages.paginate(Bucket=bucket, Prefix=prefix):
            for v in page.get("Versions", []):
                if v["LastModified"] > before or not object_store.in_namespaces(
                    v["Key"], org, {ns}
                ):
                    continue
                keys.setdefault(v["Key"], [0, 0])[0 if v.get("IsLatest") else 1] += 1
        out[ns] = keys
    return out


def _left(found: dict[str, dict[str, list[int]]], held: dict[str, int]) -> tuple[int, int, int]:
    """(current, held, noncurrent) versions left. Up to the documents a hold keeps in a
    namespace, its originals with a current version are held, and none of their versions
    is left."""
    current = kept = noncurrent = 0
    for ns, keys in found.items():
        live = sorted(k for k, (c, _) in keys.items() if c)
        holds = set(live[: held.get(ns, 0)])
        kept += len(holds)
        for key, (c, n) in keys.items():
            if key not in holds:
                current += c
                noncurrent += n
    return current, kept, noncurrent


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--org", required=True)
    ap.add_argument("--erasure-id", required=True)
    ap.add_argument("--replica-bucket", default="")
    ap.add_argument("--base-url", default=os.environ.get("LOOM_BASE_URL", "http://localhost:7777"))
    args = ap.parse_args(argv)
    token = os.environ.get("LOOM_API_KEY", "")
    if not token:
        print("set LOOM_API_KEY to an admin token of the org", file=sys.stderr)
        return 2
    if not settings.document_s3_bucket:
        print("no document bucket: set LOOM_DOCUMENT_S3_BUCKET", file=sys.stderr)
        return 2
    try:
        receipt = _status(args.base_url, token, args.erasure_id)
    except (urllib.error.URLError, ValueError) as e:
        print(f"erasure.status failed: {e}", file=sys.stderr)
        return 2
    if not receipt.get("found") or receipt.get("org") != args.org:
        print("no such erasure in the org", file=sys.stderr)
        return 2
    if receipt["status"] != "completed" or receipt["scope_type"] not in (
        "namespace",
        "namespace_list",
    ):
        print("not a completed namespace erasure", file=sys.stderr)
        return 2
    completed = _when(receipt["completed_at"])
    reached = {r["store"]: r for r in receipt.get("copies_reached") or []}
    gone_by = (reached.get(NONCURRENT_RESIDUE) or {}).get("gone_by")
    bound = _when(gone_by) if gone_by else completed
    namespaces = scope_namespaces(receipt["scope_type"], receipt["scope_value"])
    held: dict[str, int] = {}
    for wait in receipt.get("waiting_on_holds") or []:
        held[wait["namespace"]] = held.get(wait["namespace"], 0) + int(wait["documents"])

    import boto3

    client = boto3.client(
        "s3",
        endpoint_url=settings.document_s3_endpoint_url or None,
        region_name=settings.document_s3_region or None,
    )
    measured = _now()
    bucket = settings.document_s3_bucket
    current, kept, noncurrent = _left(
        _versions(client, bucket, args.org, namespaces, completed), held
    )
    replica = None
    if args.replica_bucket:
        copied = _versions(client, args.replica_bucket, args.org, namespaces, completed)
        replica_current, _, replica_noncurrent = _left(copied, held)
        replica = replica_current + replica_noncurrent
    print(
        json.dumps(
            {
                "requested_at": receipt["requested_at"],
                "completed_at": receipt["completed_at"],
                "measured_at": measured.isoformat(),
                "bound": bound.isoformat(),
                "current_left": current,
                "held_left": kept,
                "noncurrent_left": noncurrent,
                "replica_noncurrent_left": replica,
            }
        )
    )
    if measured < bound:
        return 2
    return 1 if current or noncurrent or replica else 0


if __name__ == "__main__":
    raise SystemExit(main())
