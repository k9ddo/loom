"""server/auth/sign_in_client.py: only the dashboard's three sign-in mints write the
`cl` claim, and only a token carrying it reads as a dashboard session."""

from __future__ import annotations

import ast
from dataclasses import replace
from pathlib import Path

import pytest

from server.auth import delegation, sign_in_client
from server.auth.jwt import mint_token, verify_token
from server.auth.sign_in_client import is_dashboard_session
from server.operations.base import Role

ROOT = Path(__file__).resolve().parents[2]


def _mints_that_name_the_client() -> set[tuple[str, str, str]]:
    """(file, enclosing function, the value passed) of each `mint_token(` call under
    `server/` that passes `sign_in_client`."""
    found: set[tuple[str, str, str]] = set()
    for path in sorted((ROOT / "server").rglob("*.py")):
        tree = ast.parse(path.read_text(), filename=str(path))
        for fn in ast.walk(tree):
            if not isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            for call in ast.walk(fn):
                if not isinstance(call, ast.Call):
                    continue
                func = call.func
                name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
                if name != "mint_token":
                    continue
                for keyword in call.keywords:
                    if keyword.arg == "sign_in_client":
                        value = ast.unparse(keyword.value)
                        found.add((str(path.relative_to(ROOT)), fn.name, value))
    return found


def test_only_the_three_dashboard_sign_ins_write_the_claim() -> None:
    dashboard = "sign_in_client.DASHBOARD"
    assert _mints_that_name_the_client() == {
        ("server/auth/oauth.py", "_dashboard_signed_in", dashboard),
        ("server/auth/login.py", "login", dashboard),
        ("server/auth/self_signup.py", "_claim_checked", dashboard),
    }


def _person(**claims: object) -> str:
    return mint_token(
        subject="ana@example.com",
        org="acme",
        namespaces=["notes"],
        roles=["viewer"],
        is_service_account=False,
        session_id="s-1",
        **claims,  # type: ignore[arg-type]
    )


def test_a_dashboard_sign_in_is_a_dashboard_session() -> None:
    auth = verify_token(_person(sign_in_client=sign_in_client.DASHBOARD))
    assert auth.sign_in_client == "dashboard" and is_dashboard_session(auth)


def test_a_token_without_the_claim_is_not() -> None:
    auth = verify_token(_person())
    assert auth.sign_in_client == "" and not is_dashboard_session(auth)


async def test_a_token_minted_from_a_dashboard_session_is_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A token a dashboard session delegates carries its creator, not the claim."""

    async def nothing_revoked(*_args: object) -> None:
        return None

    async def as_asked(*_args: object) -> dict[str, Role]:
        return {"notes": Role.VIEWER}

    monkeypatch.setattr(delegation, "_refuse_a_revoked_parent", nothing_revoked)
    monkeypatch.setattr(delegation, "_allowed_roles", as_asked)
    parent = verify_token(_person(sign_in_client=sign_in_client.DASHBOARD))
    assert is_dashboard_session(parent)
    child = await delegation.delegate(
        parent,
        org="acme",
        requested={"notes": None},
        scoped=False,
        ttl_seconds=None,
        is_service_account=False,
    )
    auth = verify_token(child.mint("ana@example.com"))
    assert auth.creator == "ana@example.com" and auth.sign_in_client == ""
    assert not is_dashboard_session(auth)


def test_a_dashboard_session_acting_for_someone_else_is_not() -> None:
    auth = verify_token(_person(sign_in_client=sign_in_client.DASHBOARD))
    assert not is_dashboard_session(replace(auth, impersonated_by="admin@example.com"))
    assert not is_dashboard_session(None)
