"""`deployment.status` answers a token that wields platform_admin alone, against a server
that requires a bearer: an org admin of every namespace of an org, who reaches every row of
the org, an admin and a viewer get one answer, the role refusal, and no caller below the
platform admin, nor one with no bearer, reads anything of the deployment's stores in it
(`server/identity/app/deployment_status.py`)."""

from __future__ import annotations

import uuid
from collections.abc import Callable

import httpx
import pytest

from server.transport import gates
from tests.integration._payloads import _post
from tests.integration._resources import auth_on_sync, unique_org

OP = "deployment.status"


@pytest.fixture(scope="module", autouse=True)
def _server_requires_a_bearer(control_plane_url: str) -> None:
    """With auth off the op answers the one user, so the file skips there."""
    if not auth_on_sync(control_plane_url):
        pytest.skip("the server admits a call without a bearer: run with LOOM_AUTH_REQUIRED=true")


def _code(r: httpx.Response) -> str:
    try:
        detail = r.json().get("detail")
    except ValueError:
        return ""
    return str(detail.get("code", "")) if isinstance(detail, dict) else ""


def test_deployment_status_out_of_reach_answers_as_missing(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    org = unique_org("deployment-status")

    def token(role: str) -> str:
        return mint_test_token(
            org=org, namespaces=["*"], roles=[role], subject=f"status-{role}-{uuid.uuid4().hex[:6]}"
        )

    seen = _post(control_plane_url, token("platform_admin"), OP, {})
    assert seen.status_code == 200, seen.text[:300]
    facts = seen.json()
    address = facts["clickhouse"]["address"]
    assert facts["shape"] and address
    answers: dict[str, tuple[int, str]] = {}
    for role in ("org_admin", "admin", "viewer"):
        r = _post(control_plane_url, token(role), OP, {})
        answers[role] = (r.status_code, _code(r))
        assert address not in r.text and '"shape"' not in r.text, (role, r.text[:300])
    assert set(answers.values()) == {(403, gates.ROLE_REFUSAL_CODE)}, answers
    with httpx.Client(base_url=control_plane_url, timeout=30.0) as client:
        anonymous = client.post(f"/v1/{OP}", json={})
    assert anonymous.status_code == 401 and address not in anonymous.text, anonymous.text[:300]
