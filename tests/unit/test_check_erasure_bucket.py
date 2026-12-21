"""dev/check_erasure_bucket.py: the copies of a namespace erasure's originals left in the
document bucket and its replica, counted against the receipt's bound: exit 0 when none is
left past it, 1 when one is, 2 before it."""

from __future__ import annotations

import json
import sys
import types
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dev import check_erasure_bucket as check  # noqa: E402

DONE = datetime(2026, 3, 4, 10, 0, tzinfo=UTC)
BEFORE, AFTER = datetime(2026, 3, 4, 9, 0, tzinfo=UTC), datetime(2026, 3, 4, 11, 0, tzinfo=UTC)


class _Pages:
    def __init__(self, versions: dict[str, list[dict[str, Any]]]) -> None:
        self.versions = versions

    def paginate(self, *, Bucket: str, Prefix: str) -> list[dict[str, Any]]:
        return [
            {"Versions": [v for v in self.versions.get(Bucket, []) if v["Key"].startswith(Prefix)]}
        ]


class _Client:
    def __init__(self, versions: dict[str, list[dict[str, Any]]]) -> None:
        self.pages = _Pages(versions)

    def get_paginator(self, name: str) -> _Pages:
        assert name == "list_object_versions"
        return self.pages


def _version(key: str, latest: bool, at: datetime = BEFORE) -> dict[str, Any]:
    return {"Key": key, "IsLatest": latest, "LastModified": at}


def _run(
    monkeypatch: pytest.MonkeyPatch,
    settings_override: Any,
    versions: dict[str, list[dict[str, Any]]],
    *,
    now: datetime,
    gone_by: str | None = "2026-03-06T00:00:00Z",
    replica: str = "",
) -> int:
    settings_override(document_s3_bucket="originals", document_s3_prefix="loom/originals")
    monkeypatch.setenv("LOOM_API_KEY", "t")
    reached = [] if gone_by is None else [{"store": check.NONCURRENT_RESIDUE, "gone_by": gone_by}]
    receipt = {
        "found": True,
        "org": "acme",
        "status": "completed",
        "scope_type": "namespace",
        "scope_value": "docs",
        "requested_at": "2026-03-04T09:59:00Z",
        "completed_at": DONE.isoformat(),
        "copies_reached": reached,
    }
    monkeypatch.setattr(check, "_status", lambda *_: receipt)
    monkeypatch.setitem(
        sys.modules, "boto3", types.SimpleNamespace(client=lambda *a, **k: _Client(versions))
    )
    monkeypatch.setattr(check, "_now", lambda: now)
    args = ["--org", "acme", "--erasure-id", "e1"]
    return check.main(args + (["--replica-bucket", replica] if replica else []))


def test_a_copy_left_past_the_bound_fails(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    prefix = "loom/originals/acme/docs/"
    versions = {
        "originals": [
            _version(prefix + "a", False),
            _version(prefix + "b", True, AFTER),  # written after the erasure: not counted
            _version("loom/originals/acme/other/c", False),
        ],
        "replica": [_version(prefix + "a", True)],
    }
    late = datetime(2026, 3, 7, tzinfo=UTC)
    code = _run(monkeypatch, settings_override, versions, now=late, replica="replica")
    out = json.loads(capsys.readouterr().out)
    assert code == 1
    assert (out["current_left"], out["noncurrent_left"], out["replica_noncurrent_left"]) == (
        0,
        1,
        1,
    )
    assert out["bound"] == "2026-03-06T00:00:00+00:00"


def test_nothing_left_passes_and_a_check_before_the_bound_waits(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    late = datetime(2026, 3, 7, tzinfo=UTC)
    assert _run(monkeypatch, settings_override, {}, now=late) == 0
    assert json.loads(capsys.readouterr().out)["replica_noncurrent_left"] is None
    early = datetime(2026, 3, 5, tzinfo=UTC)
    assert _run(monkeypatch, settings_override, {}, now=early) == 2
    # A bucket that keeps no earlier version is bound by the completion itself.
    assert _run(monkeypatch, settings_override, {}, now=AFTER, gone_by=None) == 0
