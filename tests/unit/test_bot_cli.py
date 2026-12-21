"""`loom bot create --generate-key`: a refused bot leaves no key behind, and a
failure that may have come after the save keeps the key the bot stands on."""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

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
        delegation="",
        redirect_uri=[],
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

    async def save(m: machines.Machine, *, by: str, active: bool = True) -> None:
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


def test_bot_list_words_a_bots_flags_after_its_proofs(monkeypatch, capsys) -> None:
    from server.auth import machines

    row = {"has_key": 1, "issuer": "", "agent_claim": "", "active": 1, "org": "acme"}
    row |= {"ns_roles": [("triage", "writer")], "platform_admin": 0, "max_access_token_s": 3600}

    async def listed() -> list[dict[str, Any]]:
        return [row | {"name": "plain"}, row | {"name": "granter", "grants_only": 1}]

    monkeypatch.setattr(machines, "listed", listed)
    assert bots._cmd_list(argparse.Namespace()) == 0
    plain, granter = capsys.readouterr().out.splitlines()
    assert plain.endswith(" key")
    assert granter.endswith(" key  grants only (max viewer)")


def test_a_replace_over_a_flagged_bot_saves_nothing(monkeypatch, tmp_path, capsys) -> None:
    """Fails when this build replaces a bot whose row carries a flag it cannot set: the
    replace would write it unflagged and serve it wider. The refusal names only the flags
    it cannot set, never the delegation it can."""
    from unittest.mock import AsyncMock

    from server.auth import machines, revocation
    from server.identity.store import namespaces

    flagged: dict[str, Any] = {"name": "triage", "org": "acme", "ns_roles": [("triage", "viewer")]}
    flagged |= {"grants_only": True, "reads_as": ["support"], "public_keys": "", "active": True}
    flagged |= {"delegation": "consented", "redirect_uris": ["https://helpdesk.example.com/cb"]}
    saved: dict[str, Any] = {"triage": flagged}
    writes: list[Any] = []

    async def get(name: str, *, active_only: bool = True) -> Any:
        return saved.get(name)

    async def save(m: machines.Machine, *, by: str, active: bool = True) -> None:
        writes.append(m)

    monkeypatch.setattr(machines, "get", get)
    monkeypatch.setattr(machines, "save", save)
    monkeypatch.setattr(namespaces, "is_active", AsyncMock(return_value=True))
    monkeypatch.setattr(revocation, "revoked_outright", AsyncMock(return_value=False))
    key = tmp_path / "bot.pem"
    args = _args(key)
    args.replace = True
    assert bots._cmd_create(args) == 2
    assert writes == [] and not key.exists()
    said = capsys.readouterr().err
    assert "carries flags or attributes this build cannot set" in said
    assert "(grants only (max viewer), reads_as)" in said


_CALLBACK = "https://helpdesk.example.com/loom/callback"


def _consented(key: Path) -> argparse.Namespace:
    args = _args(key)
    args.delegation, args.redirect_uri = "consented", [_CALLBACK]
    return args


@pytest.mark.parametrize(
    ("change", "said"),
    [
        ({"redirect_uri": []}, "at least one redirect URI"),
        ({"generate_key": None}, "needs a key"),
        ({"redirect_uri": ["http://helpdesk.example.com/cb"]}, "a redirect URI is https"),
        ({"redirect_uri": [f"{_CALLBACK}#frag"]}, "no fragment"),
        ({"redirect_uri": ["https://user@helpdesk.example.com/cb"]}, "no user name"),
        ({"redirect_uri": ["https://helpdesk.example.com/a b"]}, "no white space"),
        ({"redirect_uri": [f"{_CALLBACK}?{'a' * 512}"]}, "at most 512 characters"),
        ({"delegation": ""}, "give it with delegation consented"),
        ({"platform_admin": True, "namespace_role": []}, "cannot read as a person"),
    ],
)
def test_a_delegating_bot_is_refused_without_what_it_needs(
    monkeypatch, tmp_path, capsys, change: dict[str, Any], said: str
) -> None:
    create = AsyncMock()
    monkeypatch.setattr(account_admin, "create_bot", create)
    key = tmp_path / "bot.pem"
    args = _consented(key)
    for name, value in change.items():
        setattr(args, name, value)
    if args.generate_key is None:
        args.issuer, args.audience, args.claim = "https://ci.example.com", "loom", ["repo=acme/x"]
    assert bots._cmd_create(args) == 2
    assert said in capsys.readouterr().err and not create.await_count and not key.exists()


def test_a_delegating_bot_is_saved_with_its_redirect_uris(monkeypatch, tmp_path, capsys) -> None:
    saved: list[Any] = []

    async def create_bot(bot: Any, *, by: str, replace: bool) -> None:
        saved.append(bot)

    monkeypatch.setattr(account_admin, "create_bot", create_bot)
    args = _consented(tmp_path / "bot.pem")
    args.redirect_uri = [_CALLBACK, _CALLBACK]
    assert bots._cmd_create(args) == 0
    assert saved[0]["delegation"] == "consented" and saved[0]["redirect_uris"] == [_CALLBACK]
    assert f"delegation: consented, back to {_CALLBACK}" in capsys.readouterr().out


def _stored_bots(monkeypatch, saved: dict[str, Any]) -> list[Any]:
    """`machines.get` and `.save` over `saved`, with every namespace active and no
    revocation, cutoff or consent left in the way; the saves made."""
    from server.auth import consent, machines, revocation
    from server.identity.store import namespaces

    writes: list[Any] = []

    async def get(name: str, *, active_only: bool = True) -> Any:
        row = saved.get(name)
        return None if row is None or (active_only and not row.get("active", True)) else row

    async def save(m: machines.Machine, *, by: str, active: bool = True) -> None:
        writes.append(m)
        saved[m["name"]] = dict(m)

    monkeypatch.setattr(machines, "get", get)
    monkeypatch.setattr(machines, "save", save)
    monkeypatch.setattr(namespaces, "is_active", AsyncMock(return_value=True))
    monkeypatch.setattr(revocation, "revoked_outright", AsyncMock(return_value=False))
    monkeypatch.setattr(revocation, "cut_off", AsyncMock(return_value=None))
    monkeypatch.setattr(revocation, "wait_out", AsyncMock(return_value=None))
    monkeypatch.setattr(consent, "unended", AsyncMock(return_value=[]))
    monkeypatch.setattr(account_admin.audit, "emit", AsyncMock(return_value=""))
    return writes


def test_a_replace_of_a_delegating_bot_names_what_it_must_send_again(
    monkeypatch, tmp_path, capsys
) -> None:
    """Fails when a key rotation that leaves out --delegation turns delegation off."""
    held: dict[str, Any] = {"name": "triage", "org": "acme", "ns_roles": [("triage", "writer")]}
    held |= {"delegation": "consented", "redirect_uris": [_CALLBACK], "public_keys": "k"}
    held |= {"active": True}
    writes = _stored_bots(monkeypatch, {"triage": held})
    args = _args(tmp_path / "bot.pem")
    args.replace = True
    assert bots._cmd_create(args) == 2
    said = capsys.readouterr().err
    assert f"--delegation consented --redirect-uri {_CALLBACK}" in said
    assert "this release cannot set it" not in said and "cannot set" not in said
    assert writes == [] and not (tmp_path / "bot.pem").exists()
    again = _consented(tmp_path / "again.pem")
    again.replace = True
    again.redirect_uri = ["https://helpdesk.example.com/other"]  # a changed list drops nothing
    assert bots._cmd_create(again) == 0
    assert writes[0]["delegation"] == "consented"
    assert writes[0]["redirect_uris"] == ["https://helpdesk.example.com/other"]


def test_a_disabled_delegating_bot_is_created_again_without_delegation(
    monkeypatch, tmp_path
) -> None:
    """Fails when only retiring the name turns delegation off: the refusal of a replace
    that leaves it out holds over the active bot alone."""
    held: dict[str, Any] = {"name": "triage", "org": "acme", "ns_roles": [("triage", "writer")]}
    held |= {"delegation": "consented", "redirect_uris": [_CALLBACK], "public_keys": "k"}
    held |= {"active": False}
    writes = _stored_bots(monkeypatch, {"triage": held})
    assert bots._cmd_create(_args(tmp_path / "bot.pem")) == 0
    assert (writes[0]["delegation"], writes[0]["redirect_uris"]) == ("", [])


def test_bot_list_says_a_bot_reads_as_consenting_people(monkeypatch, capsys) -> None:
    from server.auth import machines

    row = {"has_key": 1, "issuer": "", "agent_claim": "", "active": 1, "org": "acme"}
    row |= {"ns_roles": [("triage", "writer")], "platform_admin": 0, "max_access_token_s": 3600}

    async def listed() -> list[dict[str, Any]]:
        return [row | {"name": "helpdesk", "delegation": "consented"}]

    monkeypatch.setattr(machines, "listed", listed)
    assert bots._cmd_list(argparse.Namespace()) == 0
    assert capsys.readouterr().out.rstrip().endswith(" key  reads as consenting people")
