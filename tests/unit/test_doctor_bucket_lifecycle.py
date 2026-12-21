"""The doctor's `document_bucket_lifecycle` line: an erased or removed original leaves a
versioned document bucket only when a lifecycle rule expires its noncurrent versions."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from botocore.exceptions import EndpointConnectionError

from server.cli import doctor
from server.core import object_store
from tests.unit.s3_fake import FakeS3, client_error

PREFIX = "loom/"


def _rule(days: Any = 1, *, status: str = "Enabled", **scope: Any) -> dict[str, Any]:
    return {"Status": status, "NoncurrentVersionExpiration": {"NoncurrentDays": days}, **scope}


@pytest.mark.parametrize(
    ("rules", "days"),
    [
        ([_rule(Filter={})], 1),
        ([_rule(3, Filter={"Prefix": "lo"}), _rule(2, Prefix="")], 2),
        ([_rule(5, Filter={"And": {"Prefix": "loom/"}})], 5),
        ([_rule(Filter={"Prefix": "other/"})], None),
        ([_rule(Filter={"Tag": {"Key": "k", "Value": "v"}})], None),
        ([_rule(Filter={"And": {"Prefix": "loom/", "Tags": []}})], None),
        ([_rule(status="Disabled", Filter={})], None),
        ([_rule(0, Filter={})], None),
        ([_rule(True, Filter={})], None),
        (
            [
                {
                    "Status": "Enabled",
                    "Filter": {},
                    "NoncurrentVersionExpiration": {
                        "NoncurrentDays": 1,
                        "NewerNoncurrentVersions": 3,
                    },
                }
            ],
            None,
        ),
        ([{"Status": "Enabled", "Filter": {}, "Expiration": {"Days": 1}}], None),
    ],
)
def test_a_rule_covers_the_prefix_only_when_it_expires_every_noncurrent_version_there(
    rules: list[dict[str, Any]], days: int | None
) -> None:
    assert object_store.covering_days({"Rules": rules}, PREFIX) == days


BUCKET, REPLICA = "acme-originals", "acme-replica"
_COVERED = {"Rules": [_rule(1, Filter={})]}


def _replicated(markers: str = "Enabled", prefix: str = "") -> dict[str, Any]:
    return {
        "Rules": [
            {
                "Status": "Enabled",
                "Filter": {"Prefix": prefix},
                "Destination": {"Bucket": f"arn:aws:s3:::{REPLICA}"},
                "DeleteMarkerReplication": {"Status": markers},
            }
        ]
    }


def _bucket(
    versioning: str | Exception,
    lifecycle: dict[str, Any] | Exception | None = None,
    replication: dict[str, Any] | Exception | None = None,
    replica: dict[str, Any] | Exception | None = _COVERED,
) -> FakeS3:
    """The document bucket and the bucket it replicates into, as the store answers them:
    an exception is raised, a lifecycle or a replication of None is none configured."""
    fake = FakeS3()
    fake.versioning, fake.replication = versioning, replication
    fake.lifecycle = {b: c for b, c in ((BUCKET, lifecycle), (REPLICA, replica)) if c is not None}
    return fake


def _live_lines(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, str]]:
    """What a doctor run prints for the document bucket, every other check stubbed."""
    from server.settings import settings

    monkeypatch.setattr(settings, "document_s3_bucket", BUCKET)
    monkeypatch.setattr(settings, "ch_host", "127.0.0.1")
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(doctor, "_doctor_ch_reachable", lambda *_a: (False, "down"))
    monkeypatch.setattr(doctor, "_doctor_ch_read_checks", lambda _s: [])
    monkeypatch.setattr(doctor, "_doctor_scim_token_check", lambda _s: ("scim_token", "PASS", ""))
    monkeypatch.setattr(doctor, "_doctor_llm_provider_check", lambda: ("llm_provider", "PASS", ""))
    return [line for line in doctor._run_live_checks() if line[0].startswith("document_bucket")]


@pytest.mark.parametrize(
    ("bucket", "grade", "words"),
    [
        (_bucket(""), "PASS", "not versioned"),
        # A store that implements no versioning keeps no noncurrent version.
        (_bucket(client_error("NotImplemented")), "PASS", "not versioned"),
        (_bucket("Enabled", _COVERED), "PASS", "after 1 day(s): an erased original's last "),
        (_bucket("Enabled", _COVERED), "PASS", "gone within 72 h"),
        # A longer window is the deployment's restore window: it passes, saying how long.
        (_bucket("Enabled", {"Rules": [_rule(30, Filter={})]}), "PASS", "within 768 h"),
        (
            _bucket("Suspended", client_error("NoSuchLifecycleConfiguration")),
            "FAIL",
            "NoncurrentDays",
        ),
        (_bucket("Enabled", {"Rules": [_rule(Filter={"Prefix": "x/"})]}), "FAIL", "no noncurrent"),
        (_bucket(client_error("AccessDenied")), "WARN", "grant s3:GetBucketVersioning"),
        (
            _bucket("Enabled", client_error("AccessDenied")),
            "WARN",
            "grant s3:GetLifecycleConfiguration",
        ),
        (
            _bucket("Enabled", _COVERED, client_error("AccessDenied")),
            "WARN",
            "grant s3:GetReplicationConfiguration",
        ),
        # A store that implements no lifecycle rules has none, and none that implements no
        # replication replicates; a read a gateway does not allow may hold a rule.
        (_bucket("Enabled", client_error("NotImplemented")), "FAIL", "NoncurrentDays"),
        (_bucket("Enabled", _COVERED, client_error("NotImplemented")), "PASS", "within 72 h"),
        (
            _bucket("Enabled", _COVERED, client_error("MethodNotAllowed")),
            "WARN",
            "unreadable (MethodNotAllowed): grant s3:GetReplicationConfiguration",
        ),
        (_bucket(client_error("MethodNotAllowed")), "WARN", "grant s3:GetBucketVersioning"),
        (_bucket(client_error("NoSuchBucket")), "WARN", "unreadable (NoSuchBucket)"),
        (_bucket("Enabled", EndpointConnectionError(endpoint_url="x")), "WARN", "(EndpointConn"),
        (
            _bucket("Enabled", _COVERED, _replicated()),
            "PASS",
            "72 h; replica 1: delete markers replicated, 72 h",
        ),
        (
            _bucket("Enabled", _COVERED, _replicated("Disabled")),
            "FAIL",
            "replica 1 does not replicate delete markers",
        ),
        (
            _bucket("Enabled", _COVERED, _replicated(), client_error("AccessDenied")),
            "WARN",
            "replica 1: lifecycle not readable",
        ),
        (
            _bucket(
                "Enabled", _COVERED, _replicated(), client_error("NoSuchLifecycleConfiguration")
            ),
            "FAIL",
            "replica 1 has no noncurrent-version expiry",
        ),
        # A rule that copies another prefix only holds no document.
        (_bucket("Enabled", _COVERED, _replicated("Disabled", "other/")), "PASS", "within 72 h"),
    ],
)
def test_the_doctor_grades_the_bucket_on_one_line_and_never_names_it(
    monkeypatch: pytest.MonkeyPatch, bucket: FakeS3, grade: str, words: str
) -> None:
    monkeypatch.setattr(object_store, "_client", lambda: bucket)
    monkeypatch.setattr(object_store, "root_prefix", lambda: PREFIX)
    settings = SimpleNamespace(document_s3_bucket=BUCKET)
    name, got, detail = doctor._doctor_bucket_lifecycle_check(settings)
    assert (name, got) == ("document_bucket_lifecycle", getattr(doctor, grade))
    assert words in detail and BUCKET not in detail and REPLICA not in detail
    # A permission is named only for a read the store, or a gateway in front of it, refused.
    assert ("grant" in detail) == ("AccessDenied" in detail or "MethodNotAllowed" in detail)
    # The run prints this line once, and no other line reads the bucket.
    assert _live_lines(monkeypatch) == [(name, got, detail)]


def test_no_document_bucket_passes() -> None:
    settings = SimpleNamespace(document_s3_bucket="")
    assert doctor._doctor_bucket_lifecycle_check(settings)[1] == doctor.PASS
