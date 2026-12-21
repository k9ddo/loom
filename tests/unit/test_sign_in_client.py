"""server/auth/sign_in_client.py: only the dashboard's three sign-in mints write the
`cl` claim, and only a token carrying it reads as a dashboard session."""

from __future__ import annotations

import ast
from dataclasses import replace
from pathlib import Path

from server.auth import sign_in_client
from server.auth.jwt import mint_token, verify_token
from server.auth.sign_in_client import is_dashboard_session

ROOT = Path(__file__).resolve().parents[2]


def _mints_that_name_the_client() -> set[tuple[str, str]]:
    """(file, enclosing function) of each `mint_token(` call under `server/` that passes
    `sign_in_client`."""
    found: set[tuple[str, str]] = set()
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
                if name == "mint_token" and any(k.arg == "sign_in_client" for k in call.keywords):
                    found.add((str(path.relative_to(ROOT)), fn.name))
    return found


def test_only_the_three_dashboard_sign_ins_write_the_claim() -> None:
    assert _mints_that_name_the_client() == {
        ("server/auth/oauth.py", "_dashboard_signed_in"),
        ("server/auth/login.py", "login"),
        ("server/auth/self_signup.py", "_claim_checked"),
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


def test_a_token_minted_from_a_dashboard_session_is_not() -> None:
    """A personal token a dashboard session creates carries its creator, not the claim."""
    auth = verify_token(_person(creator="ana@example.com", parents=["root-jti"]))
    assert not is_dashboard_session(auth)


def test_a_dashboard_session_acting_for_someone_else_is_not() -> None:
    auth = verify_token(_person(sign_in_client=sign_in_client.DASHBOARD))
    assert not is_dashboard_session(replace(auth, impersonated_by="admin@example.com"))
    assert not is_dashboard_session(None)
