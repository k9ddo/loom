"""A machine identity may hold platform_admin (`loom bot create --platform-admin`,
`/v1/admin/bots.create`), and an operator may mint an expiring platform-admin
token for a service account (`loom mint-token --platform-admin`).

The role spans every org, so such a bot is one identity (no agent claim) with
no namespace roles, its registration is audited with the flag, the trust check
that keeps two trusts of one issuer from taking one token holds as before, and
a minted platform-admin token always expires. Over the admin API such a bot is
registered only for a caller every org of the namespace directory, and on a
cell every org the cell holds, admits, and with auth off; a bot without the role
is decided in the org its body names.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock

import jwt as pyjwt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server import cli
from server.auth import machines, revocation
from server.core.ch import current_query_tag
from server.identity.app import account_admin, admin_account_routes
from tests.unit.test_admin_listings_keep_to_admitted_orgs import _client, _directory, _refusing

_ISSUER = "https://cp.example/workload-identity"
_SECRET = "unit-test-secret-for-platform-admin-tokens"


def _trust(name: str, **kw: Any) -> machines.Machine:
    args: dict[str, Any] = {
        "name": name,
        "org": "acme",
        "namespace_roles": [],
        "issuer": _ISSUER,
        "audience": "loom",
    }
    return account_admin.bot_from(**(args | kw))


def test_a_platform_admin_bot_is_one_identity_with_no_namespace_role() -> None:
    bot = _trust("controlplane", claims=["sub=controlplane"], platform_admin=True)
    assert bot["platform_admin"] is True and bot["ns_roles"] == []
    keyed = account_admin.bot_from(
        name="ops",
        org="acme",
        namespace_roles=[],
        public_key_pem=machines.generate_key()[1].decode(),
        platform_admin=True,
    )
    assert keyed["platform_admin"] is True
    with pytest.raises(ValueError, match="takes no agent claim"):
        _trust("cp", claims=["tenant_id=t1"], agent_claim="agent_id", platform_admin=True)
    with pytest.raises(ValueError, match="no namespace role"):
        _trust("cp", claims=["sub=cp"], namespace_roles=["docs=viewer"], platform_admin=True)
    with pytest.raises(ValueError, match="at least one namespace role"):
        _trust("plain", claims=["sub=x"])  # without the role a bot still needs one
    assert (
        _trust("plain", claims=["sub=x"], namespace_roles=["d=viewer"])["platform_admin"] is False
    )


@pytest.fixture
def registry(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The bots saved, read back as `listed` reads them, and the audit rows."""
    state: dict[str, Any] = {"bots": {}, "audits": []}

    async def get(name: str, *, active_only: bool = True, ch: Any = None) -> Any:
        return state["bots"].get(name)

    async def save(
        bot: machines.Machine, *, by: str, active: bool = True, ch: Any = None, **_: Any
    ) -> None:
        state["bots"][bot["name"]] = {**bot, "updated_by": by}

    async def listed() -> list[dict[str, Any]]:
        return [
            {**b, "active": 1, "has_key": bool(b["public_keys"])} for b in state["bots"].values()
        ]

    async def not_revoked(subject: str) -> bool:
        return False

    async def emit(event: str, **kw: Any) -> str:
        state["audits"].append((event, kw))
        return ""

    monkeypatch.setattr(machines, "get", get)
    monkeypatch.setattr(machines, "save", save)
    monkeypatch.setattr(machines, "listed", listed)
    monkeypatch.setattr(revocation, "revoked_outright", not_revoked)
    monkeypatch.setattr(account_admin.audit, "emit", emit)
    return state


def test_the_shared_token_check_takes_trusts_apart_on_sub(registry) -> None:
    """A control plane's platform-admin trust and its tenants' agent trusts can
    share one issuer when their `sub` claims cannot meet one token; with nothing
    to tell them apart, the agent trust is refused as before."""
    create = account_admin.create_bot
    asyncio.run(
        create(
            _trust("controlplane", claims=["sub=controlplane"], platform_admin=True),
            by="op",
            replace=False,
        )
    )
    tenant = _trust(
        "org-a",
        claims=["tenant_id=t1", "sub=tenants/t1/agents/*"],
        agent_claim="agent_id",
    )
    asyncio.run(create(tenant, by="op", replace=False))
    assert set(registry["bots"]) == {"controlplane", "org-a"}
    loose = _trust("org-b", claims=["tenant_id=t2"], agent_claim="agent_id")
    with pytest.raises(ValueError, match="could also meet 'controlplane'"):
        asyncio.run(create(loose, by="op", replace=False))
    made = [kw["subject"] for event, kw in registry["audits"] if event == "auth.machine_created"]
    assert [(m["name"], m["platform_admin"]) for m in made] == [
        ("controlplane", True),
        ("org-a", False),
    ]


def test_the_admin_api_registers_and_lists_the_flag(registry, monkeypatch) -> None:
    from server.insights.app import admin_routes

    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    app = FastAPI()
    app.include_router(admin_account_routes.router)
    c = TestClient(app)
    body = {
        "name": "controlplane",
        "org": "acme",
        "namespace_roles": [],
        "issuer": _ISSUER,
        "audience": "loom",
        "claims": ["sub=controlplane"],
        "platform_admin": True,
    }
    assert c.post("/v1/admin/bots.create", json=body).status_code == 200
    [listed] = c.post("/v1/admin/bots.list").json()["bots"]
    assert listed["name"] == "controlplane" and listed["platform_admin"] is True
    refused = c.post("/v1/admin/bots.create", json={**body, "name": "x", "agent_claim": "agent_id"})
    assert refused.status_code == 422 and "takes no agent claim" in refused.text


def test_loom_bot_create_takes_the_flag(registry, monkeypatch, capsys) -> None:
    from server.cli import bots as bots_cli

    monkeypatch.setattr(bots_cli, "run_connected", lambda run, **_declared: asyncio.run(run(None)))
    rc = cli.main(
        [
            "bot",
            "create",
            "--name",
            "controlplane",
            "--org",
            "acme",
            "--issuer",
            _ISSUER,
            "--audience",
            "loom",
            "--claim",
            "sub=controlplane",
            "--platform-admin",
        ]
    )
    assert rc == 0 and registry["bots"]["controlplane"]["platform_admin"] is True
    assert "every org" in capsys.readouterr().out
    rc = cli.main(
        ["bot", "create", "--name", "x", "--org", "acme", "--issuer", _ISSUER, "--audience", "loom"]
        + ["--claim", "tenant_id=t1", "--agent-claim", "agent_id", "--platform-admin"]
    )
    assert rc == 2 and "takes no agent claim" in capsys.readouterr().err


@pytest.fixture
def minting(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The mints recorded in the audit log."""
    from server.cli import access
    from server.settings import settings

    monkeypatch.setenv("LOOM_JWT_SECRET", _SECRET)
    monkeypatch.setattr(settings, "jwt_secret", _SECRET, raising=False)
    from server.auth import keyring

    monkeypatch.setattr(access, "run_connected", lambda run, **_declared: asyncio.run(run(None)))
    monkeypatch.setattr(keyring, "load_for_connected_mint", AsyncMock())
    monkeypatch.setattr("server.cli._ch.check_acceptance", AsyncMock())
    # These mint tests run after every replica has the human-admin guards.
    monkeypatch.setattr(access, "_platform_admin_rollout_ready", AsyncMock(return_value=True))
    recorded: list[dict[str, Any]] = []

    async def audited(args: Any, summary: dict[str, Any]) -> bool:
        recorded.append({"subject": args.subject, "jti": summary["jti"]})
        return True

    monkeypatch.setattr(access, "_audit_platform_admin_mint", audited)
    return recorded


_MINT = ["mint-token", "--org", "acme", "--platform-admin"]


@pytest.mark.parametrize(
    ("extra", "said"),
    [
        (["--subject", "sa:cp"], "--ttl-days"),  # never indefinite
        (["--subject", "sa:cp", "--ttl-days", "0"], "--ttl-days"),
        (["--subject", "lee", "--ttl-days", "7"], "sa:<name>"),  # a person signs in instead
        (["--subject", "sa:cp", "--ttl-days", "7", "--user-token"], "--user-token"),
        (["--subject", "sa:cp", "--ttl-days", "7", "--namespace-role", "a=admin"], "flat"),
        (["--subject", "sa:cp", "--ttl-days", "91"], "at most 90 days"),
        (["--subject", "sa:fleet:a1", "--ttl-days", "7"], "an agent's token"),
    ],
)
def test_a_platform_admin_mint_must_expire_and_be_a_service_accounts(
    minting, capsys, extra: list[str], said: str
) -> None:
    assert cli.main([*_MINT, *extra]) == 2
    assert said in capsys.readouterr().err


def test_a_platform_admin_mint_holds_the_role_until_it_expires(minting, capsys) -> None:
    from server.auth.jwt import verify_token
    from server.operations.base import Role

    assert cli.main([*_MINT, "--subject", "sa:cp", "--ttl-days", "7", "--json"]) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["roles"] == ["platform_admin"] and summary["namespaces"] == ["*"]
    claims = pyjwt.decode(summary["token"], options={"verify_signature": False})
    assert claims["exp"] - claims["iat"] == 7 * 86400
    info = verify_token(summary["token"], secret=_SECRET)
    assert info.has_role(Role.PLATFORM_ADMIN) and not info.has_ns_roles()
    assert minting == [{"subject": "sa:cp", "jti": summary["jti"]}]  # recorded before handed out


def test_a_platform_admin_mint_the_audit_log_misses_is_not_handed_out(
    minting, monkeypatch, capsys
) -> None:
    from server.cli import access

    monkeypatch.setattr(access, "_audit_platform_admin_mint", AsyncMock(return_value=False))
    assert cli.main([*_MINT, "--subject", "sa:cp", "--ttl-days", "7"]) == 1
    out, err = capsys.readouterr()
    assert out == "" and "no token" in err


def test_the_mint_is_recorded_as_its_own_audit_event(monkeypatch) -> None:
    from types import SimpleNamespace

    from server.cli import access
    from server.observability import audit

    rows: list[tuple[str, dict[str, Any]]] = []

    async def emit(event: str, **kw: Any) -> str:
        rows.append((event, kw))
        return "row-hash"

    monkeypatch.setattr(audit, "emit", emit)
    monkeypatch.setattr(access, "run_connected", lambda run, **_declared: asyncio.run(run(None)))
    args = SimpleNamespace(subject="sa:cp", org="acme", ttl_days=7)
    assert asyncio.run(access._audit_platform_admin_mint(args, {"jti": "j1", "namespaces": ["*"]}))
    [(event, kw)] = rows
    assert event == "auth.platform_admin_minted" and kw["org"] == "acme"
    assert kw["subject"] == {"subject": "sa:cp", "jti": "j1", "namespaces": ["*"], "ttl_days": 7}

    async def lost(event: str, **kw: Any) -> str:
        return ""  # audit.emit's answer when its insert failed

    monkeypatch.setattr(audit, "emit", lost)
    assert not asyncio.run(
        access._audit_platform_admin_mint(args, {"jti": "j2", "namespaces": ["*"]})
    )


_CP_BODY = {
    "name": "controlplane",
    "org": "acme",
    "namespace_roles": [],
    "issuer": _ISSUER,
    "audience": "loom-admin",
    "claims": ["sub=controlplane"],
    "platform_admin": True,
}


@pytest.mark.parametrize(
    ("subject", "service_account", "session", "status", "admin"),
    [
        ("sa:cp", True, {}, 403, True),  # a platform-admin bot's own hour-long token
        ("ops", True, {}, 403, True),  # a token minted from a person's session: a service account
        ("sa:cp", False, {}, 403, True),  # an `sa:` subject is a machine's, whatever it says
        # A third-party client's session counts the role as writer: it registers no bot at all.
        ("ops", False, {"session_id": "s-1", "first_party": False}, 403, False),
        ("ops", False, {"session_id": "s-1", "first_party": True}, 200, True),  # `loom login`
        ("ops", False, {}, 200, True),  # a person signed in as a platform admin
    ],
)
def test_only_a_person_registers_a_platform_admin_bot(
    registry,
    monkeypatch,
    subject: str,
    service_account: bool,
    session: Any,
    status: int,
    admin: bool,
) -> None:
    """A leaked platform-admin token must not mint itself a lasting successor. `admin`:
    whether the admin gate passes the token at all."""
    from server.auth.jwt import mint_token
    from server.insights.app import admin_routes

    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: True)
    _directory(monkeypatch, "acme")  # each org is asked before the bot is registered
    token = mint_token(
        subject, "acme", ["*"], ["platform_admin"], is_service_account=service_account, **session
    )
    app = FastAPI()
    app.include_router(admin_account_routes.router)
    c, auth = TestClient(app), {"Authorization": f"Bearer {token}"}
    bodies = [{**_CP_BODY, "generate_key": True}, {**_CP_BODY, "replace": True}, _CP_BODY]
    for body in bodies if status == 403 else bodies[:1]:
        r = c.post("/v1/admin/bots.create", json=body, headers=auth)
        assert r.status_code == status, r.text
        if status == 403:
            assert "private_key_pem" not in r.text and "controlplane" not in registry["bots"]
    if status == 200:
        assert registry["bots"]["controlplane"]["platform_admin"] is True
    # A service account still registers a bot without the role.
    plain = {**_CP_BODY, "name": "ci", "platform_admin": False, "namespace_roles": ["d=viewer"]}
    monkeypatch.setattr(machines, "active_namespaces", _all_active)
    from server.identity.store import namespaces as namespaces_store

    monkeypatch.setattr(namespaces_store, "is_active", _is_active)
    r = c.post("/v1/admin/bots.create", json=plain, headers=auth)
    assert r.status_code == (200 if admin else 403), r.text
    assert ("ci" in registry["bots"]) is admin


async def _all_active(org: str, names: list[str]) -> set[str]:
    return set(names)


async def _is_active(org: str, namespace: str, **_: Any) -> bool:
    return True


_REFUSED_BY_AN_ORG = (
    "a platform-admin bot acts in every org, and an org refuses the subject this token acts "
    "for: register it as a person every org admits, or run `loom bot create --platform-admin` "
    "on the host"
)


def _as_person() -> dict[str, str]:
    """A person signed in to Loom as a platform admin of `acme`."""
    from server.auth.jwt import mint_token

    token = mint_token("ops", "acme", ["*"], ["platform_admin"], is_service_account=False)
    return {"Authorization": f"Bearer {token}"}


def _two_orgs(
    monkeypatch: pytest.MonkeyPatch, *refusing: str, unreadable: str = ""
) -> list[str | None]:
    """Auth on and a namespace directory of `acme` and `globex`, with the orgs of
    `refusing` refusing the caller and the decision of `unreadable` unread; the orgs a
    decision is asked in."""
    from server.insights.app import admin_routes

    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: True)
    _directory(monkeypatch, "acme", "globex")
    return _refusing(monkeypatch, *refusing, unreadable=unreadable)


@pytest.fixture
def made(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[Any]]:
    """What a create makes beside the registry row and the audit rows: the keys it
    generates and the subjects whose tokens a replace cuts off."""
    seen: dict[str, list[Any]] = {"keys": [], "cut": []}
    generate = machines.generate_key

    def generate_key() -> tuple[bytes, bytes]:
        seen["keys"].append(1)
        return generate()

    async def end_tokens(subject: str, *, by: str, reason: str) -> Any:
        seen["cut"].append(subject)
        return revocation.from_now_on()

    monkeypatch.setattr(machines, "generate_key", generate_key)
    monkeypatch.setattr(account_admin, "end_tokens", end_tokens)
    monkeypatch.setattr(revocation, "wait_out", AsyncMock())
    return seen


def _saved_platform_admin_bot(registry: dict[str, Any]) -> None:
    """The registry holds `controlplane` of `acme`, a platform-admin bot an operator saved."""
    bot = _trust("controlplane", claims=["sub=controlplane"], platform_admin=True)
    registry["bots"]["controlplane"] = {**bot, "updated_by": "cli:root"}


def _saved_bots_without_the_role(registry: dict[str, Any]) -> None:
    """The registry holds `ci` of `acme` and `globex-ci` of `globex`, bots without the role."""
    for name, org in (("ci", "acme"), ("globex-ci", "globex")):
        bot = _trust(name, org=org, claims=[f"sub={name}"], namespace_roles=["triage=writer"])
        registry["bots"][name] = {**bot, "updated_by": "cli:root"}


def test_a_platform_admin_bot_is_registered_only_for_a_caller_every_org_admits(
    registry, made, monkeypatch
) -> None:
    """A platform-admin bot's tokens act in every org. Fails when a caller one org refuses
    registers one, when the refusal differs by the body or names an org or the bot, when
    a refused call generates a key, saves a row, cuts a token off or audits, when a caller
    every org admits is refused, or when a call with auth off reads the orgs or asks one."""
    from server.insights.app import admin_routes

    asked = _two_orgs(monkeypatch, "globex")
    _saved_platform_admin_bot(registry)
    _saved_bots_without_the_role(registry)
    before = dict(registry["bots"])
    keyed = {
        "name": "ops-bot",
        "org": "acme",
        "namespace_roles": [],
        "public_key_pem": machines.generate_key()[1].decode(),
        "platform_admin": True,
    }
    made["keys"].clear()
    generated = {k: v for k, v in keyed.items() if k != "public_key_pem"} | {"generate_key": True}
    over_a_saved_bot = {**_CP_BODY, "replace": True}
    bodies = [keyed, {**keyed, "replace": True}, over_a_saved_bot, generated]
    # A body the route answers 422 where every org admits the caller, a replace that gives
    # a saved bot the role, and a name a bot of the refusing org holds.
    bodies += [
        {**generated, "public_key_pem": keyed["public_key_pem"]},
        {**keyed, "name": "ci", "replace": True},
        {**keyed, "name": "globex-ci"},
    ]
    client = _client()
    refused = [
        client.post("/v1/admin/bots.create", json=body, headers=_as_person()) for body in bodies
    ]
    assert [r.status_code for r in refused] == [403] * 7
    assert len({r.text for r in refused}) == 1  # one message, whatever the body
    detail = refused[0].json()["detail"]
    assert (detail["code"], detail["message"]) == ("AUTH_INSUFFICIENT", _REFUSED_BY_AN_ORG)
    assert "acme" not in refused[0].text and "globex" not in refused[0].text
    assert "private_key_pem" not in refused[3].text and made == {"keys": [], "cut": []}
    assert registry["bots"] == before and registry["audits"] == []
    # The gate's own check, the org the body names, then each org of the directory.
    assert asked[:2] == [None, "acme"] and sorted(asked[2:4]) == ["acme", "globex"]

    _refusing(monkeypatch)
    two_keys = client.post("/v1/admin/bots.create", json=bodies[4], headers=_as_person())
    assert two_keys.status_code == 422, two_keys.text
    admitted = client.post("/v1/admin/bots.create", json=generated, headers=_as_person())
    assert admitted.status_code == 200, admitted.text
    assert "private_key_pem" in admitted.json() and made["keys"] == [1]
    saved = registry["bots"]["ops-bot"]
    assert (saved["platform_admin"], saved["updated_by"]) == (True, "admin:ops")
    assert [(event, kw["org"], kw["actor"]) for event, kw in registry["audits"]] == [
        ("auth.machine_created", "acme", "admin:ops")
    ]
    replaced = client.post("/v1/admin/bots.create", json=over_a_saved_bot, headers=_as_person())
    assert replaced.status_code == 200, replaced.text
    assert registry["bots"]["controlplane"]["updated_by"] == "admin:ops"
    assert made["cut"] == ["sa:controlplane"]

    # With auth off there is no subject to decide for: nothing is read or asked.
    async def unread(**_: Any) -> list[str]:
        raise OSError("the statement failed")

    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    monkeypatch.setattr(admin_routes.admin_repo, "directory_orgs", unread)
    asked = _refusing(monkeypatch, "acme", "globex")
    local = client.post("/v1/admin/bots.create", json={**keyed, "name": "local-bot"})
    assert local.status_code == 200, local.text
    assert registry["bots"]["local-bot"]["platform_admin"] is True and asked == []


@pytest.mark.parametrize("unread", ["one decision", "the orgs"])
def test_a_platform_admin_bot_answers_503_while_it_cannot_tell(
    registry, made, monkeypatch, unread: str
) -> None:
    """Fails when an org's decision or the orgs to ask cannot be read and the bot is
    registered or a key generated, the answer is anything but 503 `BACKEND_UNAVAILABLE`,
    or the answer carries the text of what failed."""
    from server.insights.app import admin_routes

    _two_orgs(monkeypatch, unreadable="globex" if unread == "one decision" else "")
    if unread == "the orgs":

        async def unread_orgs(**_: Any) -> list[str]:
            raise OSError("the statement failed")

        monkeypatch.setattr(admin_routes.admin_repo, "directory_orgs", unread_orgs)
    body = {**_CP_BODY, "generate_key": True}
    answer = _client().post("/v1/admin/bots.create", json=body, headers=_as_person())
    assert (answer.status_code, answer.json()["detail"]["code"]) == (503, "BACKEND_UNAVAILABLE")
    assert "statement failed" not in answer.text
    assert "provisioning is unavailable" not in answer.text
    assert "private_key_pem" not in answer.text and made == {"keys": [], "cut": []}
    assert registry["bots"] == {} and registry["audits"] == []


def test_a_bot_without_the_role_is_decided_in_the_org_its_body_names(
    registry, made, monkeypatch
) -> None:
    """A bot without the role acts where it is registered. Fails when a body without the
    flag, a replace over a platform-admin bot included, asks an org other than the one it
    names, or when a service account's token sending the flag asks another org before it
    is answered its own 403."""
    from server.auth.jwt import mint_token
    from server.identity.store import namespaces as namespaces_store

    asked = _two_orgs(monkeypatch, "globex")
    _saved_platform_admin_bot(registry)
    monkeypatch.setattr(machines, "active_namespaces", _all_active)
    monkeypatch.setattr(namespaces_store, "is_active", _is_active)
    plain = {**_CP_BODY, "platform_admin": False, "namespace_roles": ["triage=writer"]}
    client = _client()
    for body in ({**plain, "name": "ci", "claims": ["sub=ci"]}, {**plain, "replace": True}):
        asked.clear()
        answer = client.post("/v1/admin/bots.create", json=body, headers=_as_person())
        assert answer.status_code == 200, answer.text
        assert asked == [None, "acme"]  # the gate's own check, then the org the body names
        assert registry["bots"][body["name"]]["platform_admin"] is False
    assert made["cut"] == ["sa:controlplane"]  # the replace took the role and its tokens

    asked = _refusing(monkeypatch, unreadable="globex")
    token = mint_token("ops", "acme", ["*"], ["platform_admin"], is_service_account=True)
    body = {**_CP_BODY, "name": "successor", "claims": ["sub=successor"]}
    answer = client.post(
        "/v1/admin/bots.create", json=body, headers={"Authorization": f"Bearer {token}"}
    )
    assert answer.status_code == 403, answer.text
    assert "never with a service account's token" in answer.json()["detail"]["message"]
    assert asked == [None, "acme"] and "successor" not in registry["bots"]


def test_a_platform_admin_bots_orgs_are_read_under_the_routes_query_tag(
    registry, made, monkeypatch
) -> None:
    """Fails when the route reads the orgs of the namespace directory under no query tag,
    or under another route's."""
    from server.insights.app import admin_routes

    _two_orgs(monkeypatch)
    tags: list[str] = []

    async def directory_orgs(**_: Any) -> list[str]:
        tags.append(current_query_tag())
        return ["acme", "globex"]

    monkeypatch.setattr(admin_routes.admin_repo, "directory_orgs", directory_orgs)
    body = {**_CP_BODY, "generate_key": True}
    answer = _client().post("/v1/admin/bots.create", json=body, headers=_as_person())
    assert answer.status_code == 200, answer.text
    assert tags == ["admin.bots_create"]


def test_a_platform_admin_trust_names_every_claim_exactly(registry, monkeypatch) -> None:
    """A prefix would hand the role to every token it matches, such as every
    agent of a tenant whose trust a replace turned into this one."""
    with pytest.raises(ValueError, match="every claim exactly"):
        _trust("cp", claims=["tenant_id=t1", "sub=tenants/t1/agents/*"], platform_admin=True)
    from server.insights.app import admin_routes

    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    app = FastAPI()
    app.include_router(admin_account_routes.router)
    body = {**_CP_BODY, "claims": ["sub=tenants/t1/agents/*"], "replace": True}
    r = TestClient(app).post("/v1/admin/bots.create", json=body)
    assert r.status_code == 422 and "every claim exactly" in r.text
