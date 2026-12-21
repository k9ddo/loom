"""A namespace erasure on a versioned document bucket: the erased originals' noncurrent
versions are residue until a lifecycle rule expires them, the saga then fails with a
reason the requester reads whole, and the receipt bounds when a rule removes them."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import object_store
from server.erasure.app import saga, saga_steps
from server.erasure.domain import receipts
from server.erasure.domain.failure_reason import (
    ABANDONED_REASON_PREFIX,
    LAST_REASON_SEP,
    NONCURRENT_UNEXPIRED_REASON,
    caller_reason,
    shown_reason,
)
from server.erasure.domain.held_scope import HeldScope
from server.erasure.domain.receipts import NONCURRENT_RESIDUE, BucketReach
from server.erasure.store import census as erasure_census
from tests.unit.s3_fake import BUCKET, FakeS3, client_error

pytestmark = pytest.mark.usefixtures("no_mirrors")

SHA = "4" * 64


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch, settings_override: Any) -> FakeS3:
    fake = FakeS3()
    monkeypatch.setattr(object_store, "_client", lambda: fake)
    settings_override(
        document_object_store="s3", document_s3_bucket=BUCKET, document_s3_prefix="loom/originals"
    )
    return fake


def _erased(s3: FakeS3, *namespaces: str) -> None:
    """One original in each namespace, written and then deleted."""
    keys = [f"loom/originals/o/{ns}/{SHA}/w" for ns in namespaces]
    for key in keys:
        s3.objects[(BUCKET, key)] = (b"x", datetime.now(UTC))
    s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": k} for k in keys]})


def test_no_bucket_counts_no_version_and_reaches_no_bucket() -> None:
    counts, reach = asyncio.run(erasure_census.bucket_census("o", "a"))
    assert NONCURRENT_RESIDUE not in counts and reach is None


def test_a_bucket_that_is_not_versioned_keeps_no_version(s3: FakeS3) -> None:
    counts, reach = asyncio.run(erasure_census.bucket_census("o", "a"))
    assert (counts[NONCURRENT_RESIDUE], reach) == (0, BucketReach(False, None, True))


@pytest.mark.parametrize("call", ["versioning", "lifecycle"])
def test_a_store_without_versioning_or_lifecycle_rules_is_read_as_such(
    s3: FakeS3, call: str
) -> None:
    """One without versioning keeps no version; a versioned one without lifecycle rules
    has none to expire its versions, which stay residue."""
    if call == "versioning":
        s3.versioning = client_error("NotImplemented")
    else:
        s3.versioning, s3.lifecycle[BUCKET] = "Enabled", client_error("NotImplemented")
        _erased(s3, "a")
    counts, reach = asyncio.run(erasure_census.bucket_census("o", "a"))
    versioned = call == "lifecycle"
    assert (counts[NONCURRENT_RESIDUE], reach) == (
        int(versioned),
        BucketReach(versioned, None, True),
    )


def test_a_versioned_bucket_without_a_rule_counts_the_erased_namespaces_versions(
    s3: FakeS3,
) -> None:
    s3.versioning = "Enabled"
    _erased(s3, "a", "b", "keep")
    counts, reach = asyncio.run(erasure_census.bucket_census("o", ["a", "b"]))
    assert (counts[NONCURRENT_RESIDUE], reach) == (2, BucketReach(True, None, True))
    assert [v["Prefix"] for v in s3.version_listings] == [
        "loom/originals/o/a/",
        "loom/originals/o/b/",
    ]


def test_held_originals_filling_the_first_pages_hide_no_erased_version(
    s3: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The listing goes on past pages of versions a hold keeps, as the current keys' count
    does; and both counts read the holds once."""
    s3.versioning = "Enabled"
    for sha in ("1" * 64, "2" * 64):  # held, each with an earlier version
        key = (BUCKET, f"loom/originals/o/a/{sha}/w")
        s3.objects[key], s3.noncurrent[key] = (b"x", datetime.now(UTC)), 1
    _erased(s3, "a")
    reads: list[str] = []

    async def holds(org: str, scope_type: str, scope: Any, **_: Any) -> HeldScope:
        reads.append(scope_type)
        return HeldScope(namespaces=("a",), erasable_blobs=(("a", SHA),))

    monkeypatch.setattr(erasure_census.steps_held, "held_scope", holds)
    counts, _ = asyncio.run(erasure_census.bucket_census("o", "a"))
    assert counts[NONCURRENT_RESIDUE] == 1 and reads == ["namespace"]
    assert [v.get("KeyMarker", "") for v in s3.version_listings] == [
        "",
        f"loom/originals/o/a/{'1' * 64}/w",
        f"loom/originals/o/a/{'2' * 64}/w",
    ]


def test_a_rule_covering_the_prefix_leaves_no_residue_and_lists_no_version(s3: FakeS3) -> None:
    s3.versioning = "Enabled"
    s3.expire_noncurrent(BUCKET, 1, "loom/")
    _erased(s3, "a")
    counts, reach = asyncio.run(erasure_census.bucket_census("o", "a"))
    assert (counts[NONCURRENT_RESIDUE], reach) == (0, BucketReach(True, 1, True))
    assert s3.version_listings == []


def test_a_refused_lifecycle_read_fails_the_census(s3: FakeS3) -> None:
    s3.versioning = "Enabled"
    s3.refuse = {"get_bucket_lifecycle_configuration"}
    with pytest.raises(
        object_store.ObjectStoreError, match=r"read lifecycle failed \(AccessDenied\)"
    ):
        asyncio.run(erasure_census.bucket_census("o", "a"))


def test_a_versioning_read_a_gateway_does_not_allow_fails_the_census(s3: FakeS3) -> None:
    """The bucket behind it may be versioned: its earlier versions are never read as
    none."""
    s3.versioning = client_error("MethodNotAllowed")
    with pytest.raises(object_store.ObjectStoreError, match=r"\(MethodNotAllowed\)"):
        asyncio.run(erasure_census.bucket_census("o", "a"))


def _census(monkeypatch: pytest.MonkeyPatch, tables: dict[str, int], noncurrent: tuple) -> None:
    async def residue(*args: Any, **kw: Any) -> dict[str, int]:
        return dict(tables)

    async def bucket(*args: Any, **kw: Any) -> tuple[dict[str, int], BucketReach]:
        left, reach = noncurrent
        return {erasure_census.OBJECT_RESIDUE: 0, NONCURRENT_RESIDUE: left}, reach

    monkeypatch.setattr(erasure_census, "residue_census", residue)
    monkeypatch.setattr(erasure_census, "bucket_census", bucket)


def test_noncurrent_versions_alone_fail_the_saga_with_the_reason_whole(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _census(monkeypatch, {"loom.chunks": 0}, (2, BucketReach(True, None, True)))
    holder: dict[str, Any] = {}
    with pytest.raises(saga_steps.NoncurrentUnexpiredError) as ei:
        asyncio.run(saga_steps._step_verify_residue("o", "namespace", "a", holder))
    assert holder["per_table"][NONCURRENT_RESIDUE] == 2 and holder["count"] == 2
    assert holder["bucket"] == BucketReach(True, None, True)

    reason = str(saga_steps.ErasureStepError("verify.residue", ei.value))
    assert reason == NONCURRENT_UNEXPIRED_REASON
    assert shown_reason(reason) == caller_reason(reason) == reason
    abandoned = f"{ABANDONED_REASON_PREFIX}5) exceeded{LAST_REASON_SEP}{reason}"
    assert caller_reason(abandoned) == abandoned
    # No step deletes a noncurrent version: a resumed saga runs only the census again.
    assert erasure_census.steps_to_reopen(holder["per_table"], "namespace") == set()


def test_other_residue_beside_the_versions_keeps_the_census_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _census(monkeypatch, {"loom.chunks": 1}, (2, BucketReach(True, None, True)))
    holder: dict[str, Any] = {}
    with pytest.raises(saga_steps.ErasureResidueError) as ei:
        asyncio.run(saga_steps._step_verify_residue("o", "namespace", "a", holder))
    assert not isinstance(ei.value, saga_steps.NoncurrentUnexpiredError)
    reason = str(saga_steps.ErasureStepError("verify.residue", ei.value))
    assert reason.startswith("verify.residue: ErasureResidueError: ")
    assert NONCURRENT_RESIDUE in reason and caller_reason(reason) == reason
    # The chunks' owner runs again; the versions reopen no step.
    reopen = erasure_census.steps_to_reopen(holder["per_table"], "namespace")
    assert reopen == erasure_census.steps_to_reopen({"loom.chunks": 1}, "namespace") != set()


def _run(verify: dict[str, Any], scope_type: str = "namespace") -> Any:
    return SimpleNamespace(
        erasure_id="e1",
        input=SimpleNamespace(scope_type=scope_type),
        steps=[],
        verify=verify,
    )


def test_a_rule_passes_the_census_and_the_receipt_bounds_the_versions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _census(monkeypatch, {"loom.chunks": 0}, (0, BucketReach(True, 1, True)))
    holder: dict[str, Any] = {}
    assert asyncio.run(saga_steps._step_verify_residue("o", "namespace", "a", holder)) == 0
    at = datetime(2026, 3, 4, 10, 0, 0)
    reach = asyncio.run(saga._reach(_run(holder), dict(holder["per_table"]), at))
    assert reach is not None
    [versions] = [r for r in reach if r.store == NONCURRENT_RESIDUE]
    assert (versions.residue, versions.note) == (0, "noncurrent_days:1")
    assert versions.gone_by == receipts.noncurrent_bound(at, 1)
    detail = receipts.with_reach("", reach, at)
    assert '"gone_by":"2026-03-07T00:00:00.000Z"' in detail


def test_a_user_erasure_reads_the_bucket_rules_and_a_failed_read_is_only_noted(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any
) -> None:
    settings_override(document_object_store="s3", document_s3_bucket=BUCKET)

    async def refused(*args: Any, **kw: Any) -> object_store.BucketRules:
        raise object_store.ObjectStoreError("object store read lifecycle failed (x)")

    monkeypatch.setattr(object_store, "bucket_rules_async", refused)
    at = datetime(2026, 3, 4, 10, 0, 0)
    reach = asyncio.run(saga._reach(_run({}, "user_id"), {"loom.memory": 0}, at))
    assert reach is not None
    [versions] = [r for r in reach if r.store == NONCURRENT_RESIDUE]
    assert (versions.residue, versions.note) == (None, "lifecycle_unreadable")
    assert asyncio.run(saga._reach(_run({}, "user_id"), None, at)) is None


@pytest.mark.parametrize("scope_type", ["session", "speaker"])
def test_a_scope_whose_steps_delete_no_original_reads_no_bucket_rule(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any, scope_type: str
) -> None:
    settings_override(document_object_store="s3", document_s3_bucket=BUCKET)

    async def unread(*args: Any, **kw: Any) -> object_store.BucketRules:
        raise AssertionError("no bucket rule is read")

    monkeypatch.setattr(object_store, "bucket_rules_async", unread)
    at = datetime(2026, 3, 4, 10, 0, 0)
    reach = asyncio.run(saga._reach(_run({}, scope_type), {}, at))
    assert reach is not None and NONCURRENT_RESIDUE not in [r.store for r in reach]


def test_a_person_erasure_names_every_table_its_census_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The person census adds only what is left; each table it counts is named, with 0."""
    at = datetime(2026, 3, 4, 10, 0, 0)
    census = {"loom.discussion_turns": 2, "provider_rebuild_copies": 0}
    reach = asyncio.run(saga._reach(_run({}, "speaker"), census, at))
    assert reach is not None
    by_store = {r.store: r for r in reach}
    tables = erasure_census.census_tables("speaker")
    assert set(tables) | set(census) | {receipts.PROCESS_CACHES} == set(by_store)
    assert by_store["loom.discussion_turns"].residue == 2
    assert by_store["loom.read_receipts_private"].residue == 0
    assert by_store["loom.read_receipts_private"].step == "speaker.receipts"
