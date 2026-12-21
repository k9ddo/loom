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
from server.erasure.domain.held_scope import HeldScope  # noqa: E402
from server.knowledge.domain.legal_holds import HoldsUnreadable  # noqa: E402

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
    held: HeldScope | Exception | None = None,
) -> int:
    settings_override(document_s3_bucket="originals", document_s3_prefix="loom/originals")
    monkeypatch.setenv("LOOM_API_KEY", "t")
    reached = [] if gone_by is None else [{"store": check.NONCURRENT_RESIDUE, "gone_by": gone_by}]
    receipt = {
        "found": True,
        "org": "acme",
        "status": "completed",
        "scope_type": "namespace_list",
        "scope_value": '["docs", "legal"]',
        "requested_at": "2026-03-04T09:59:00Z",
        "completed_at": DONE.isoformat(),
        "copies_reached": reached,
    }
    monkeypatch.setattr(check, "_status", lambda *_: receipt)

    def holds(org: str, namespaces: list[str]) -> HeldScope:
        assert (org, namespaces) == ("acme", ["docs", "legal"])
        if isinstance(held, Exception):
            raise held
        return held or HeldScope(namespaces=())

    monkeypatch.setattr(check, "_held", holds)
    monkeypatch.setitem(
        sys.modules, "boto3", types.SimpleNamespace(client=lambda *a, **k: _Client(versions))
    )
    monkeypatch.setattr(check, "_now", lambda: now)
    args = ["--org", "acme", "--erasure-id", "e1"]
    return check.main(args + (["--replica-bucket", replica] if replica else []))


def _original(ns: str, n: int) -> str:
    return f"loom/originals/acme/{ns}/{str(n) * 64}/w"


def test_a_copy_left_past_the_bound_fails(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    versions = {
        "originals": [
            _version(_original("docs", 1), False),
            _version(_original("docs", 2), True, AFTER),  # written after the erasure
            _version(_original("other", 3), False),
            # Under the prefix, but no original of the namespace (another scope's key).
            _version("loom/originals/acme/docs/x/" + "4" * 64 + "/w", True),
        ],
        "replica": [_version(_original("docs", 1), True)],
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
    assert out["held_left"] == 0 and out["bound"] == "2026-03-06T00:00:00+00:00"


# A hold in `legal` that keeps every original there but the one only an erased
# document named (`erasable_blobs`).
_HOLD = HeldScope(namespaces=("legal",), erasable_blobs=(("legal", "1" * 64),))


def test_an_original_a_hold_keeps_is_held_not_left(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    kept = _version(_original("legal", 5), True)
    versions = {"originals": [kept], "replica": [kept]}
    late = datetime(2026, 3, 7, tzinfo=UTC)
    args = {"now": late, "replica": "replica", "held": _HOLD}
    assert _run(monkeypatch, settings_override, versions, **args) == 0
    out = json.loads(capsys.readouterr().out)
    assert (out["current_left"], out["held_left"], out["replica_noncurrent_left"]) == (0, 1, 0)
    # Without the hold, the same current version is a copy left.
    assert _run(monkeypatch, settings_override, versions, now=late) == 1
    assert json.loads(capsys.readouterr().out)["current_left"] == 1


def test_an_erased_original_beside_a_held_one_is_left(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """Whichever key sorts first: the erased original's versions are left, the held one's
    are not."""
    erased, kept = _original("legal", 1), _original("legal", 5)
    versions = {
        "originals": [_version(erased, True), _version(erased, False), _version(kept, True)]
    }
    late = datetime(2026, 3, 7, tzinfo=UTC)
    assert _run(monkeypatch, settings_override, versions, now=late, held=_HOLD) == 1
    out = json.loads(capsys.readouterr().out)
    assert (out["current_left"], out["held_left"], out["noncurrent_left"]) == (1, 1, 1)


def test_unreadable_holds_measure_nothing(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    late = datetime(2026, 3, 7, tzinfo=UTC)
    held = HoldsUnreadable("OSError")
    assert _run(monkeypatch, settings_override, {}, now=late, held=held) == 2
    assert capsys.readouterr().out == ""


def test_no_version_of_a_held_original_is_left(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """A held document's earlier version stays with it, as the census leaves every version
    of a held original out; another original's earlier version is still left."""
    held = _original("legal", 5)
    versions = {"originals": [_version(held, True), _version(held, False)]}
    versions["replica"] = list(versions["originals"])
    late = datetime(2026, 3, 7, tzinfo=UTC)

    def run() -> int:
        return _run(
            monkeypatch, settings_override, versions, now=late, replica="replica", held=_HOLD
        )

    assert run() == 0
    out = json.loads(capsys.readouterr().out)
    assert (out["held_left"], out["noncurrent_left"], out["replica_noncurrent_left"]) == (1, 0, 0)
    versions["originals"].append(_version(_original("legal", 1), False))
    assert run() == 1
    out = json.loads(capsys.readouterr().out)
    assert (out["current_left"], out["held_left"], out["noncurrent_left"]) == (0, 1, 1)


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
