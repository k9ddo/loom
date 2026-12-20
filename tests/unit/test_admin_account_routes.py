"""The platform-admin API for accounts and bots: each route runs the shared
action the host CLI runs, with the admin as its actor, and only a platform
admin reaches it."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.auth import machines
from server.auth.jwt import mint_token
from server.identity.app import account_admin, admin_account_routes


@pytest.fixture
def calls(monkeypatch) -> list[tuple[str, Any]]:
    seen: list[tuple[str, Any]] = []

    async def adopt_plan(
        domain: str, org: str = "", skip: Any = (), *, admit: Any = None
    ) -> list[dict[str, Any]]:
        seen.append(("plan", (domain, list(skip))))
        if "typo@acme.io" in skip:
            raise ValueError("no unlinked account at acme.io has email typo@acme.io")
        return [{"email": "lee@acme.io", "org": "acme", "skip": ""}]

    async def adopt(plan: list[dict[str, Any]], *, by: str, keep_tokens: bool) -> int:
        seen.append(("adopt", by))
        return len(plan)

    async def unlink(
        email: str, org: str = "", *, by: str, admit: Any = None
    ) -> list[tuple[str, str]]:
        seen.append(("unlink", email))
        return [("acme", "lee")]

    async def password_link(
        email: str, org: str = "", *, by: str, admit: Any = None
    ) -> tuple[str, list[str]]:
        if email == "nobody@acme.io":
            raise ValueError("nobody@acme.io has no SSO account")
        return "the-code", ["u-lee-1"]

    async def create_bot(
        bot: machines.Machine,
        *,
        by: str,
        replace: bool,
        admitted: Any = None,
        may_name: Any = None,
    ) -> None:
        seen.append(("create", bot["name"]))

    async def disable_bot(name: str, *, by: str, admit: Any = None) -> bool:
        seen.append(("disable", name))
        return True

    async def listed() -> list[dict[str, Any]]:
        return [
            {
                "name": "triage",
                "org": "acme",
                "active": 1,
                "ns_roles": [("triage", "writer")],
                "has_key": 1,
                "issuer": "",
                "audience": "",
                "claims": {},
                "agent_claim": "",
                "jwks_uri": "",
                "max_token_s": 3600,
                "max_agents": 1000,
                "max_access_token_s": 86400,
                "platform_admin": 0,
                "updated_by": "cli:root",
            }
        ]

    async def link_account(
        email: str, org: str, namespace: str, *, by: str, admit: Any = None
    ) -> tuple[str, list[str], bool]:
        seen.append(("link", (email, org, namespace)))
        if email == "taken@acme.io":
            raise ValueError("taken@acme.io is already acme/lee's; release that one first")
        return "lee@home.example", ["secret"], True

    for name, fake in [
        ("link_account", link_account),
        ("adopt_plan", adopt_plan),
        ("adopt", adopt),
        ("unlink", unlink),
        ("password_link", password_link),
        ("create_bot", create_bot),
        ("disable_bot", disable_bot),
    ]:
        monkeypatch.setattr(account_admin, name, fake)

    async def no_bot(name: str, *, active_only: bool = True) -> None:
        return None  # nothing saved under the name: `bots.create` moves no bot

    monkeypatch.setattr(machines, "listed", listed)
    monkeypatch.setattr(machines, "get", no_bot)
    from server.insights.app import admin_routes

    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    monkeypatch.setattr(admin_account_routes.oauth.settings, "oauth_issuer", "https://loom.example")
    return seen


def _client() -> TestClient:
    app = FastAPI()
    app.include_router(admin_account_routes.router)
    return TestClient(app)


def test_every_route_runs_the_shared_action(calls) -> None:
    c = _client()
    adopted = c.post("/v1/admin/sso.adopt", json={"domain": "acme.io", "apply": True}).json()
    assert adopted["linked"] == 1 and adopted["revokes_tokens"] is True
    assert c.post("/v1/admin/sso.unlink", json={"email": "lee@acme.io"}).json() == {
        "unlinked": [{"org": "acme", "namespace": "lee"}]
    }
    link = c.post("/v1/admin/sso.password_link", json={"email": "lee@acme.io"}).json()
    assert link["url"] == "https://loom.example/oauth/set-password?code=the-code"
    assert (
        c.post("/v1/admin/sso.password_link", json={"email": "nobody@acme.io"}).status_code == 422
    )
    made = c.post(
        "/v1/admin/bots.create",
        json={
            "name": "triage",
            "org": "acme",
            "namespace_roles": ["triage=writer"],
            "generate_key": True,
        },
    ).json()
    assert made["subject"] == "sa:triage" and "PRIVATE KEY" in made["private_key_pem"]
    assert c.post("/v1/admin/bots.list").json()["bots"][0]["namespace_roles"] == ["triage=writer"]
    assert c.post("/v1/admin/bots.disable", json={"name": "triage"}).json() == {"disabled": True}
    assert [name for name, _ in calls] == ["plan", "adopt", "unlink", "create", "disable"]


def test_a_dry_run_adopt_writes_nothing(calls) -> None:
    body = {"domain": "acme.io", "skip": ["ci-bot@acme.io"]}
    out = _client().post("/v1/admin/sso.adopt", json=body).json()
    assert out["applied"] is False and out["linked"] == 0
    assert calls == [("plan", ("acme.io", ["ci-bot@acme.io"]))]


def test_a_bot_without_a_key_or_trust_is_refused(calls) -> None:
    r = _client().post(
        "/v1/admin/bots.create", json={"name": "x", "org": "acme", "namespace_roles": ["a=writer"]}
    )
    assert r.status_code == 422 and not calls


def test_only_a_platform_admin_reaches_them(calls, monkeypatch) -> None:
    from server.insights.app import admin_routes

    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: True)
    writer = mint_token(subject="lee", org="acme", namespaces=["lee"], roles=["writer"])
    admin = mint_token(subject="ops", org="acme", namespaces=["*"], roles=["platform_admin"])
    c = _client()
    for token, status in [(writer, 403), (admin, 200)]:
        r = c.post("/v1/admin/bots.list", headers={"Authorization": f"Bearer {token}"})
        assert r.status_code == status
    r = c.post(
        "/v1/admin/bots.disable",
        json={"name": "triage"},
        headers={"Authorization": f"Bearer {admin}"},
    )
    assert r.status_code == 200 and calls[-1] == ("disable", "triage")


def test_a_bots_longest_token_reaches_it_and_its_listing(calls, monkeypatch) -> None:
    saved: list[machines.Machine] = []

    async def create_bot(
        bot: machines.Machine,
        *,
        by: str,
        replace: bool,
        admitted: Any = None,
        may_name: Any = None,
    ) -> None:
        saved.append(bot)

    monkeypatch.setattr(account_admin, "create_bot", create_bot)
    c = _client()
    body = {"name": "fleet", "org": "acme", "namespace_roles": ["a=writer"], "generate_key": True}
    assert c.post("/v1/admin/bots.create", json=body).status_code == 200
    assert (
        c.post("/v1/admin/bots.create", json={**body, "max_access_token_s": 86400}).status_code
        == 200
    )
    assert [b["max_access_token_s"] for b in saved] == [3600, 86400]
    for wrong in (59, 86401):
        r = c.post("/v1/admin/bots.create", json={**body, "max_access_token_s": wrong})
        assert r.status_code == 422 and "max_access_token_s" in r.text
    assert len(saved) == 2
    listed = c.post("/v1/admin/bots.list").json()["bots"][0]
    assert listed["max_access_token_s"] == 86400


def test_generating_a_key_and_giving_one_is_refused(calls) -> None:
    r = _client().post(
        "/v1/admin/bots.create",
        json={
            "name": "x",
            "org": "acme",
            "namespace_roles": ["a=writer"],
            "generate_key": True,
            "public_key_pem": "-----BEGIN PUBLIC KEY-----",
        },
    )
    assert r.status_code == 422 and not calls


def test_a_late_failure_still_hands_back_the_generated_key(calls, monkeypatch) -> None:
    async def half_done(
        bot: Any, *, by: str, replace: bool, admitted: Any = None, may_name: Any = None
    ) -> None:
        raise account_admin.SaveUnfinished(
            "t", RuntimeError("Keeper away after the save"), tokens_left=False
        )

    monkeypatch.setattr(account_admin, "create_bot", half_done)
    r = _client().post(
        "/v1/admin/bots.create",
        json={"name": "t", "org": "acme", "namespace_roles": ["t=writer"], "generate_key": True},
    )
    assert r.status_code == 200 and "PRIVATE KEY" in r.json()["private_key_pem"]
    warning = r.json()["warning"]
    assert "may be saved" in warning and "send this again with replace" in warning
    assert "old tokens" not in warning  # a new bot had none


def test_a_replace_whose_cutoff_waits_on_another_revocation_hands_back_its_key(
    monkeypatch,
) -> None:
    """The cutoff a replace takes after its save can find another revocation of the bot's
    subject running (`GRANT_BUSY`). The bot stands on the generated key by then, so the key
    comes back with the warning to send the request again, never lost to a 503."""
    from unittest.mock import AsyncMock

    from server.auth import revocation
    from server.core.errors import GrantBusyError
    from server.identity.store import namespaces
    from server.insights.app import admin_routes

    bots: dict[str, Any] = {
        "triage": {"name": "triage", "org": "acme", "ns_roles": [("triage", "writer")]}
    }

    async def get(name: str, *, active_only: bool = True) -> Any:
        return bots.get(name)

    async def save(
        m: machines.Machine, *, by: str, active: bool = True, replaces: str | None = None
    ) -> None:
        bots[m["name"]] = dict(m)

    async def busy(subject: str, **kw: Any) -> None:
        raise GrantBusyError("another revocation of this subject is running; retry shortly")

    monkeypatch.setattr(machines, "get", get)
    monkeypatch.setattr(machines, "save", save)
    monkeypatch.setattr(namespaces, "is_active", AsyncMock(return_value=True))
    monkeypatch.setattr(revocation, "revoked_outright", AsyncMock(return_value=False))
    monkeypatch.setattr(revocation, "cut_off", busy)
    monkeypatch.setattr(account_admin.audit, "emit", AsyncMock(return_value=""))
    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    body = {
        "name": "triage",
        "org": "acme",
        "namespace_roles": ["triage=viewer"],
        "generate_key": True,
        "replace": True,
    }
    r = _client().post("/v1/admin/bots.create", json=body)
    assert r.status_code == 200, r.text
    assert "PRIVATE KEY" in r.json()["private_key_pem"]
    assert "its old tokens not yet cut off" in r.json()["warning"]
    assert "send this again with replace" in r.json()["warning"]
    assert bots["triage"]["ns_roles"] == [("triage", "viewer")] and bots["triage"]["public_keys"]


def test_a_malformed_bot_is_refused_before_the_bot_of_its_name_is_read(calls, monkeypatch) -> None:
    """What a body may hold is public: a malformed one answers 422 before Loom reads which
    org holds a bot of that name, or checks the admin there."""

    async def get(name: str, **kw: Any) -> Any:
        raise AssertionError("the bot of the name was read")

    monkeypatch.setattr(machines, "get", get)
    body = {"name": "triage", "org": "acme", "namespace_roles": ["*=writer"], "generate_key": True}
    r = _client().post("/v1/admin/bots.create", json=body)
    assert r.status_code == 422 and not calls


@pytest.mark.parametrize("replace", [False, True])
@pytest.mark.parametrize("tokens_left", [False, True])
def test_a_failure_with_no_key_to_hand_back_says_to_send_it_with_replace(
    calls, monkeypatch, tokens_left: bool, replace: bool
) -> None:
    """With no key to hand back, a bot that may be saved is a 503 whose outcome is unknown,
    and it names the retry that finishes it. Sent again as it was, a create without
    `replace` that did save would find its own bot and answer 422, so only a replace is
    retryable as it was sent; neither names a wait. The failure itself is the operator's,
    in the log."""
    from server.core.errors import register_exception_handler

    async def down(
        bot: Any, *, by: str, replace: bool, admitted: Any = None, may_name: Any = None
    ) -> None:
        raise account_admin.SaveUnfinished(
            "t", RuntimeError("ClickHouse at ch-7.internal away"), tokens_left=tokens_left
        )

    monkeypatch.setattr(account_admin, "create_bot", down)
    pem = machines.generate_key()[1].decode()
    app = FastAPI()
    app.include_router(admin_account_routes.router)
    register_exception_handler(app)
    r = TestClient(app).post(
        "/v1/admin/bots.create",
        json={
            "name": "t",
            "org": "acme",
            "namespace_roles": ["t=writer"],
            "public_key_pem": pem,
            "replace": replace,
        },
    )
    assert r.status_code == 503, r.text
    detail = r.json()["detail"]
    assert detail["code"] == "BACKEND_UNAVAILABLE" and detail["outcome_unknown"] is True
    assert detail["retryable"] is replace and "retry_after_s" not in detail
    assert "retry-after" not in r.headers
    assert "may be saved" in detail["message"] and "send it again with replace" in detail["message"]
    assert ("old tokens" in detail["message"]) is tokens_left
    assert "ch-7.internal" not in r.text


def test_a_password_link_is_absolute_without_an_issuer_set(calls, monkeypatch) -> None:
    monkeypatch.setattr(admin_account_routes.oauth.settings, "oauth_issuer", "")
    monkeypatch.setattr(admin_account_routes.oauth.settings, "public_base_url", "")
    link = _client().post("/v1/admin/sso.password_link", json={"email": "lee@acme.io"}).json()
    assert link["url"] == "http://testserver/oauth/set-password?code=the-code"


def test_a_bot_moved_to_another_org_during_its_disable_answers_a_retry(monkeypatch) -> None:
    """A replace that moves the bot to another org after its org was admitted is a race the
    client retries: 503 GRANT_BUSY with its wait, not a 422 that says the input is wrong."""
    from unittest.mock import AsyncMock

    from server.auth import tenancy
    from server.core.errors import register_exception_handler
    from server.insights.app import admin_routes

    bot = {"name": "triage", "org": "acme", "active": 1}

    async def get(name: str, *, active_only: bool = True) -> dict[str, Any]:
        return dict(bot)

    async def admitted(org: str, auth: Any) -> None:
        bot["org"] = "beta"  # a replace saves it in another org before the bot's lock

    saved = AsyncMock()
    monkeypatch.setattr(machines, "get", get)
    monkeypatch.setattr(machines, "save", saved)
    monkeypatch.setattr(tenancy, "acted_for_and_held", admitted)
    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    app = FastAPI()
    app.include_router(admin_account_routes.router)
    register_exception_handler(app)
    r = TestClient(app).post("/v1/admin/bots.disable", json={"name": "triage"})
    assert r.status_code == 503, r.text
    assert r.json()["detail"]["code"] == "GRANT_BUSY"
    assert r.headers["retry-after"] == "1"
    assert saved.await_count == 0


def test_a_create_that_failed_before_its_save_hands_out_no_key(calls, monkeypatch) -> None:
    """Only an unfinished save keeps the key: anything else `create_bot` raises came before
    the bot was saved (its claim not had, a read that failed), so the key is worth nothing."""
    from server.auth.grant_claims import NotClaimed
    from server.core.errors import BackendUnavailableError, GrantBusyError

    for refusal in (
        GrantBusyError("another change to the bot t is running"),
        NotClaimed("x"),
        BackendUnavailableError("ClickHouse away"),
    ):

        async def not_had(
            bot: Any,
            *,
            by: str,
            replace: bool,
            admitted: Any = None,
            may_name: Any = None,
            refusal: Exception = refusal,
        ) -> None:
            raise refusal

        monkeypatch.setattr(account_admin, "create_bot", not_had)
        with pytest.raises(type(refusal)):
            _client().post(
                "/v1/admin/bots.create",
                json={
                    "name": "t",
                    "org": "acme",
                    "namespace_roles": ["t=writer"],
                    "generate_key": True,
                },
            )


@pytest.mark.parametrize(
    "body",
    [
        {"domain": "acme.io", "skip": ["typo@acme.io"], "apply": True},  # matches nothing
        {"domain": "acme.io", "skips": ["ci-bot@acme.io"], "apply": True},  # a misspelled field
    ],
)
def test_an_adoption_whose_skip_cannot_hold_applies_nothing(calls, body: dict[str, Any]) -> None:
    r = _client().post("/v1/admin/sso.adopt", json=body)
    assert r.status_code == 422
    assert "adopt" not in [name for name, _ in calls]


def test_an_unlink_with_a_misspelled_org_is_refused(calls) -> None:
    # Dropped, `orgs` would leave org empty and unlink the email in every org.
    r = _client().post("/v1/admin/sso.unlink", json={"email": "lee@acme.io", "orgs": "acme"})
    assert r.status_code == 422
    assert calls == []


def test_a_link_points_one_account_at_the_providers_address(calls) -> None:
    c = _client()
    body = {"email": "lee@acme.io", "org": "acme", "namespace": "lee"}
    out = c.post("/v1/admin/sso.link", json=body).json()
    assert out == {
        "linked": {"org": "acme", "namespace": "lee"},
        "was": "lee@home.example",
        "carried_revoked": ["secret"],
        "elsewhere": True,
    }
    refused = c.post("/v1/admin/sso.link", json={**body, "email": "taken@acme.io"})
    assert refused.status_code == 422 and "release that one first" in refused.text


def test_a_link_stores_no_address_that_spells_a_subject_key(monkeypatch) -> None:
    """`sso.link` answers 422 for an address that spells an end user's revocation key
    and stores, links, indexes and audits nothing, over the real `link_account`."""
    from contextlib import asynccontextmanager
    from datetime import datetime

    from server.auth import identity_index
    from server.core import leases
    from server.identity.store import namespaces
    from server.insights.app import admin_routes

    wrote: list[tuple[str, str]] = []
    row = {"org": "acme", "namespace": "lee", "owner_email": "lee", "contact_email": ""}
    row |= {"active": True, "password_hash": "h", "updated_at": datetime(2026, 1, 1)}

    class _CH:
        async def query_one(self, *_a: Any, **_k: Any) -> None:
            return None  # no other account names the address

        async def query_all(self, *_a: Any, **_k: Any) -> list[dict[str, Any]]:
            return []  # no grant under the account's old address

        async def insert(self, table: str, rows: list[dict[str, Any]], *_a: Any) -> None:
            wrote.extend((table, r["contact_email"]) for r in rows)

    @asynccontextmanager
    async def held(*_a: Any, **_k: Any):
        yield True

    async def fetch_row(org: str, namespace: str) -> dict[str, Any]:
        return row

    async def linked(email: str) -> list[tuple[str, str]]:
        return []

    async def link(email: str, accounts: Any, by: str) -> None:
        wrote.append(("link", email))

    async def account_added(email: str, org: str, **_k: Any) -> None:
        wrote.append(("index", email))

    async def emit(event_type: str, **kw: Any) -> str:
        wrote.append((event_type, kw["subject"]["email"]))
        return ""

    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    monkeypatch.setattr(account_admin.settings, "oauth_login_provider", "oidc")
    monkeypatch.setattr(account_admin, "account_change", held)
    monkeypatch.setattr(leases, "holding", held)
    monkeypatch.setattr(namespaces, "fetch_row", fetch_row)
    monkeypatch.setattr("server.core.ch.get_client", lambda: _CH())
    monkeypatch.setattr(account_admin.sso_links, "linked", linked)
    monkeypatch.setattr(account_admin.sso_links, "link", link)
    monkeypatch.setattr(identity_index, "account_added", account_added)
    monkeypatch.setattr(account_admin.audit, "emit", emit)
    c = _client()
    body = {"email": "lee@acme.io", "org": "acme", "namespace": "lee"}
    # A plain address lands first: each recorder below sees a write when one is made.
    assert c.post("/v1/admin/sso.link", json=body).status_code == 200
    landed = [
        ("index", "lee@acme.io"),
        ("loom.namespaces", "lee@acme.io"),
        ("link", "lee@acme.io"),
        ("auth.sso_linked", "lee@acme.io"),
    ]
    assert sorted(wrote) == sorted(landed)
    for address in ("acme/user:u-1@acme.example", " Acme/User:u-1@acme.example "):
        refused = c.post("/v1/admin/sso.link", json={**body, "email": address})
        assert refused.status_code == 422, refused.text
        assert refused.json()["detail"] == {
            "code": "VALIDATION_FAILED",
            "message": "'acme/user:u-1@acme.example' is not an email address",
        }
    assert sorted(wrote) == sorted(landed)


# The calls that change how an account signs in: the link points the admin
# account `ops` at an address someone else holds at the provider.
_REBINDS = [
    ("/v1/admin/sso.link", {"email": "attacker@idp.example", "org": "acme", "namespace": "ops"}),
    ("/v1/admin/sso.password_link", {"email": "ops@acme.io"}),
    ("/v1/admin/sso.unlink", {"email": "ops@acme.io"}),
    ("/v1/admin/sso.adopt", {"domain": "acme.io", "apply": True}),
]


@pytest.mark.parametrize(
    ("subject", "service_account", "session", "status", "admin"),
    [
        ("sa:cp", True, {}, 403, True),  # a platform-admin bot's own token
        # A third-party client's session counts the role as writer: no admin route admits it.
        ("ops", False, {"session_id": "s-1", "first_party": False}, 403, False),
        ("ops", False, {"session_id": "s-1", "first_party": True}, 200, True),  # `loom login`
    ],
)
def test_only_a_person_rebinds_how_an_account_signs_in(
    calls, monkeypatch, subject: str, service_account: bool, session: Any, status: int, admin: bool
) -> None:
    """A token refused a lasting platform-admin bot must not link an admin's account
    to an address it holds either: signed in there as the admin, it would register one.
    `admin`: whether the admin gate passes the token at all."""
    from server.insights.app import admin_routes

    async def directory_orgs(**_: Any) -> list[str]:
        # Each is asked before an adoption that cuts tokens off is applied, and before a
        # platform-admin bot is registered.
        return ["acme"]

    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(admin_routes.admin_repo, "directory_orgs", directory_orgs)
    token = mint_token(
        subject, "acme", ["*"], ["platform_admin"], is_service_account=service_account, **session
    )
    c, auth = _client(), {"Authorization": f"Bearer {token}"}
    bot = {"name": "cp", "org": "acme", "namespace_roles": [], "generate_key": True}
    for path, body in [*_REBINDS, ("/v1/admin/bots.create", {**bot, "platform_admin": True})]:
        r = c.post(path, json=body, headers=auth)
        assert r.status_code == status, r.text
        if status == 403:  # the same refusal as the bot's
            assert r.json()["detail"]["code"] == "AUTH_INSUFFICIENT"
    # Refused, nothing is linked, so the provider's address signs in as no one.
    expected = ["link", "unlink", "plan", "adopt", "create"] if status == 200 else []
    assert [name for name, _ in calls] == expected
    # Where the gate passes the token, a dry-run adoption, which writes nothing, answers.
    dry = c.post("/v1/admin/sso.adopt", json={"domain": "acme.io"}, headers=auth)
    assert dry.status_code == (200 if admin else 403), dry.text
    assert dry.json().get("applied") is (False if admin else None)
