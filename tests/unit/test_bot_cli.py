"""`loom bot create --generate-key`: a refused bot leaves no key behind, and a
failure that may have come after the save keeps the key the bot stands on."""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
from typing import Any

import pytest

from server.auth.grant_claims import NotClaimed
from server.cli import bots
from server.core.errors import BackendUnavailableError, GrantBusyError
from server.identity.app import account_admin


def _args(key: Path) -> argparse.Namespace:
    return argparse.Namespace(
        name="triage",
        org="acme",
        namespace_role=["triage=writer"],
        generate_key=str(key),
        public_key=None,
        issuer="",
        audience="",
        claim=[],
        jwks_uri="",
        max_token_age=3600,
        max_agents=1000,
        max_access_token_ttl=3600,
        agent_claim="",
        platform_admin=False,
        replace=False,
    )


@pytest.fixture(autouse=True)
def _offline(monkeypatch) -> None:
    monkeypatch.setattr(bots, "run_connected", lambda run, **_declared: asyncio.run(run(None)))


@pytest.mark.parametrize(
    ("error", "raised"),
    [
        (ValueError("bot exists"), None),
        (GrantBusyError("a namespace is changing"), None),  # its claim not had
        (NotClaimed("a namespace is changing", operation="grant_change"), None),
        (BackendUnavailableError("timeout", operation="grant_change"), BackendUnavailableError),
        (RuntimeError("CH away"), RuntimeError),
    ],
)
def test_the_key_goes_with_a_bot_never_saved(
    monkeypatch, tmp_path, error: Exception, raised: type[Exception] | None
) -> None:
    """`create_bot` raises an unfinished save for anything once its save began, so anything
    else came before it: the bot is not saved and its generated key is worth nothing."""

    async def create_bot(bot: Any, *, by: str, replace: bool) -> None:
        raise error

    monkeypatch.setattr(account_admin, "create_bot", create_bot)
    key = tmp_path / "bot.pem"
    if raised:
        with pytest.raises(raised):
            bots._cmd_create(_args(key))
    else:
        assert bots._cmd_create(_args(key)) == 2
    assert not key.exists()


def test_the_key_stays_with_a_bot_that_may_be_saved(monkeypatch, tmp_path, capsys) -> None:
    """Exit 3, apart from a refusal's 2: the key file stays, and the run that finishes the
    create is named. A fresh bot had no tokens to cut off."""

    async def create_bot(bot: Any, *, by: str, replace: bool) -> None:
        raise account_admin.SaveUnfinished(
            "triage", RuntimeError("Keeper away after the save"), tokens_left=False
        )

    monkeypatch.setattr(account_admin, "create_bot", create_bot)
    key = tmp_path / "bot.pem"
    assert bots._cmd_create(_args(key)) == 3
    assert key.exists()
    said = capsys.readouterr().err
    assert "may be saved" in said and str(key) in said and "old tokens" not in said
    assert "--replace and another --generate-key path" in said


def test_a_replace_whose_cutoff_waits_on_another_revocation_keeps_its_key(
    monkeypatch, tmp_path, capsys
) -> None:
    """The cutoff a replace takes after its save can find another revocation of the bot's
    subject running (`GRANT_BUSY`): the bot stands on the new key by then, so its file
    stays, and the run the message names finishes the replace."""
    from unittest.mock import AsyncMock

    from server.auth import machines, revocation
    from server.identity.store import namespaces

    saved: dict[str, Any] = {"triage": {"name": "triage", "org": "acme", "ns_roles": []}}

    async def get(name: str, *, active_only: bool = True) -> Any:
        return saved.get(name)

    async def save(
        m: machines.Machine, *, by: str, active: bool = True, replaces: str | None = None
    ) -> None:
        saved[m["name"]] = dict(m)

    async def busy(subject: str, **kw: Any) -> None:
        raise GrantBusyError("another revocation of this subject is running; retry shortly")

    monkeypatch.setattr(machines, "get", get)
    monkeypatch.setattr(machines, "save", save)
    monkeypatch.setattr(namespaces, "is_active", AsyncMock(return_value=True))
    monkeypatch.setattr(revocation, "revoked_outright", AsyncMock(return_value=False))
    monkeypatch.setattr(revocation, "cut_off", busy)
    monkeypatch.setattr(account_admin.audit, "emit", AsyncMock(return_value=""))
    key = tmp_path / "bot.pem"
    args = _args(key)
    args.replace = True
    assert bots._cmd_create(args) == 3
    assert key.exists() and saved["triage"]["public_keys"]
    said = capsys.readouterr().err
    assert "its old tokens not yet cut off" in said
    assert "run this again with --replace and another --generate-key path" in said
    # As it says: the kept file is not written over, so the run takes another path.
    monkeypatch.setattr(revocation, "cut_off", AsyncMock(return_value=None))
    monkeypatch.setattr(revocation, "wait_out", AsyncMock(return_value=None))
    first = saved["triage"]["public_keys"]
    args.generate_key = str(tmp_path / "again.pem")
    assert bots._cmd_create(args) == 0
    assert (tmp_path / "again.pem").exists() and saved["triage"]["public_keys"] != first


def test_a_bots_longest_token_is_given_on_the_command_line(monkeypatch, tmp_path) -> None:
    saved: list[Any] = []

    async def create_bot(bot: Any, *, by: str, replace: bool) -> None:
        saved.append(bot)

    monkeypatch.setattr(account_admin, "create_bot", create_bot)
    args = _args(tmp_path / "bot.pem")
    args.max_access_token_ttl = 86400
    assert bots._cmd_create(args) == 0
    assert saved[0]["max_access_token_s"] == 86400
    args = _args(tmp_path / "other.pem")
    args.max_access_token_ttl = 86401
    assert bots._cmd_create(args) == 2 and len(saved) == 1


def test_bot_list_shows_a_shorter_maximum_apart_from_the_proofs(monkeypatch, capsys) -> None:
    from server.auth import machines

    row = {"has_key": 1, "issuer": "", "agent_claim": "", "active": 1, "org": "acme"}
    row |= {"ns_roles": [("triage", "writer")], "platform_admin": 0}

    async def listed() -> list[dict[str, Any]]:
        return [
            row | {"name": "hourly", "max_access_token_s": 3600},
            row | {"name": "brief", "max_access_token_s": 600},
        ]

    monkeypatch.setattr(machines, "listed", listed)
    assert bots._cmd_list(argparse.Namespace()) == 0
    hourly, brief = capsys.readouterr().out.splitlines()
    assert hourly.endswith(" key") and "max access token" not in hourly
    assert brief.endswith(" key  max access token 600 s")
