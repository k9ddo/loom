"""A person erasure's receipt on `erasure.status`: the upstream ids matched, the listed
documents left out, each mirror line with its count for a platform admin only, the
upstream systems that keep their originals, the copies no erasure reaches, and fixed words
whose bytes depend on the view alone.

A defect these fail on: a mirror's count shown to an admin who may not see the mirror, a
receipt whose words differ by what the person holds, and a namespace admin's erasure
worded as an org-wide one.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from server.auth.jwt import AuthInfo
from server.erasure.api.erasure import ErasureStatusOutput
from server.erasure.app import handlers
from server.erasure.domain.receipts import HELD_OUTSIDE
from server.erasure.domain.scope_sentences import SCOPE_SENTENCES, UNATTRIBUTED_CLAUSE
from server.operations.base import Role
from tests.unit import speaker_world as sw

MIRROR = "acl-0123456789abcdef0123abcd"
LEFT = "acl-fedcba9876543210fedcabcd"
PLANNING = "zoom://acme/meetings/planning"
ID = {"kind": "github", "id_sha256": "a" * 64, "step": "supplied"}


def _auth(role: Role, org: str = sw.ORG) -> AuthInfo:
    return AuthInfo(
        subject="alice", org=org, namespaces=(sw.NS,), roles=(role,), is_service_account=False
    )


def _row(reach: Any = "org", detail: dict[str, Any] | None = None) -> dict[str, Any]:
    req = sw.request(
        upstream_ids=["github:octo-ana"],
        mirrors={MIRROR: "include", LEFT: "leave"},
    )
    return {
        "org": sw.ORG,
        "scope_value": sw.stored(req, narrowed={sw.NS: {PLANNING: []}}, reach=reach),
        "detail": json.dumps(
            detail
            if detail is not None
            else {
                "matched_ids": [ID],
                "mirror_lines": {MIRROR: 3},
                "upstream_holders": ["github", "recording"],
            }
        ),
    }


def _receipt(row: dict[str, Any], auth: AuthInfo | None) -> ErasureStatusOutput:
    out = ErasureStatusOutput(found=True, erasure_id=sw.ERASURE_ID)
    handlers._set_speaker_receipt(out, row, auth)
    return out


def test_the_receipt_lists_what_the_saga_matched_left_and_reached() -> None:
    out = _receipt(_row(), None)
    assert [i.model_dump() for i in out.matched_ids] == [ID]
    assert out.left_out == 1
    assert [(m.code, m.choice, m.count) for m in out.mirror_lines] == [
        (MIRROR, "include", 3),
        (LEFT, "leave", None),
    ]
    assert out.upstream_holders == ["github", "recording"]
    assert out.held_outside == list(HELD_OUTSIDE)
    assert out.unattributed == UNATTRIBUTED_CLAUSE


def test_a_mirror_lines_count_is_for_a_platform_admin_only() -> None:
    org_admin = _receipt(_row(), _auth(Role.ORG_ADMIN))
    assert [(m.code, m.count) for m in org_admin.mirror_lines] == [(MIRROR, None), (LEFT, None)]
    platform = _receipt(_row(), _auth(Role.PLATFORM_ADMIN, org="other"))
    assert platform.mirror_lines[0].count == 3


@pytest.mark.parametrize(
    ("reach", "role", "view"),
    [
        ("scope", Role.ADMIN, "namespace_admin"),
        ("scope", Role.PLATFORM_ADMIN, "namespace_admin"),
        ("org", Role.ORG_ADMIN, "org_admin"),
        ("org", Role.PLATFORM_ADMIN, "platform_admin"),
    ],
)
def test_the_scope_sentence_follows_the_requesters_reach(reach: Any, role: Role, view: str) -> None:
    out = _receipt(_row(reach), _auth(role))
    assert out.scope_sentence == SCOPE_SENTENCES[view]  # type: ignore[index]


def test_the_fixed_words_are_the_same_whatever_the_person_holds() -> None:
    full, empty = _receipt(_row(), None), _receipt(_row(detail={}), None)
    assert (empty.matched_ids, empty.upstream_holders) == ([], [])
    assert (full.held_outside, full.unattributed, full.scope_sentence) == (
        empty.held_outside,
        empty.unattributed,
        empty.scope_sentence,
    )
