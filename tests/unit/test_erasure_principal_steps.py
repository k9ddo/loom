"""A user erasure's identity steps (server/erasure/app/saga_steps.py): each
holds the claims an online writer of the same rows holds, in the documented
order. The group step moves the groups watermark when it changed something
or a write failed (one whose reply was lost may have landed); the owner
rewrite moves none, since no cached value holds an owner. The consent steps end
a consent whose newest version is in the scope, revoking it while a token minted
under it may live, and bind the ids they delete in pages that each fit one
parameter."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from server.core.principals import personal_name
from server.erasure.app import saga_steps
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

ORG = "acme"


@pytest.fixture
def held(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every claim taken and every watermark move, in order."""
    events: list[str] = []

    def _claim(name: str) -> Any:
        @asynccontextmanager
        async def _held(*args: str) -> Any:
            events.append(f"{name} {' '.join(args[1:]) or args[0]}")
            yield

        return _held

    async def _changed(org: str, *_a: Any, kind: str = "grants") -> None:
        events.append(f"changed {kind}")

    monkeypatch.setattr(saga_steps, "group_change", _claim("group"))
    monkeypatch.setattr(saga_steps, "account_change", _claim("account"))
    monkeypatch.setattr(saga_steps, "collections_change", _claim("tree"))
    monkeypatch.setattr(saga_steps.grant_cache, "changed", _changed)
    return events


def _returns(monkeypatch: pytest.MonkeyPatch, name: str, value: Any) -> None:
    async def _fake(*_a: Any, **_k: Any) -> Any:
        return value

    monkeypatch.setattr(saga_steps.principal_steps, name, _fake)


def test_groups_are_left_one_claim_each_and_moved_once(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    _returns(monkeypatch, "groups_of_user", ["eng", "ops"])
    _returns(monkeypatch, "remove_from_group", 1)
    assert asyncio.run(saga_steps._step_remove_from_groups_by_user(ORG, "bob")) == 2
    assert held == ["group eng", "group ops", "changed groups"]


def test_a_removal_whose_reply_is_lost_still_moves_the_watermark(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    """The saga's retry finds the user in no group and would announce nothing."""
    _returns(monkeypatch, "groups_of_user", ["eng", "ops"])
    calls: list[str] = []

    async def _remove(org: str, group_id: str, user_id: str) -> int:
        calls.append(group_id)
        if group_id == "ops":
            raise TimeoutError("reply lost")
        return 1

    monkeypatch.setattr(saga_steps.principal_steps, "remove_from_group", _remove)
    with pytest.raises(TimeoutError):
        asyncio.run(saga_steps._step_remove_from_groups_by_user(ORG, "bob"))
    assert calls == ["eng", "ops"] and held == ["group eng", "group ops", "changed groups"]


def test_no_group_listing_the_user_moves_no_watermark(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    _returns(monkeypatch, "groups_of_user", [])
    assert asyncio.run(saga_steps._step_remove_from_groups_by_user(ORG, "bob")) == 0
    assert held == []


def test_the_personal_collection_retires_under_its_directory_claim(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    _returns(monkeypatch, "retire_personal_collection_by_user", 1)
    assert asyncio.run(saga_steps._step_retire_personal_collection_by_user(ORG, "bob")) == 1
    assert held == [f"account {personal_name(ORG, 'user:bob')}"]


@pytest.mark.parametrize(("created", "rewritten"), [(["col-a", "col-b"], 2), ([], 0)])
def test_the_creators_id_goes_under_each_directory_claim_then_the_trees(
    monkeypatch: pytest.MonkeyPatch, held: list[str], created: list[str], rewritten: int
) -> None:
    _returns(monkeypatch, "collections_created_by", created)
    _returns(monkeypatch, "forget_collection_owner_by_user", rewritten)
    assert asyncio.run(saga_steps._step_forget_collection_owner_by_user(ORG, "bob")) == rewritten
    claims = [f"account {ns}" for ns in created] + [f"tree {ORG}"]
    # The tree's claim even with none listed: a create racing the erasure is
    # rewritten under it. No watermark: the cached tree holds no owner.
    assert held == claims


def _records(monkeypatch: pytest.MonkeyPatch, module: Any, name: str, calls: list[str]) -> None:
    async def _fake(*_a: Any, **_k: Any) -> int:
        calls.append(name)
        return 1

    monkeypatch.setattr(module, name, _fake)


def test_under_postgres_each_access_step_changes_only_its_own_store(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    """The grant, group, registry and tree heads and the invitations are erased by the `pg_`
    steps, under the claims the ClickHouse-only steps hold; the ClickHouse steps change only
    the rows the heads' copies left frozen, which no writer claims, so a restore of either
    store replays only its own half."""
    from server.core import pg
    from server.identity.app import grants, invites

    calls: list[str] = []
    monkeypatch.setattr(pg, "enabled", lambda: True)
    for module, name in (
        (grants, "revoke_subject"),
        (grants, "forget_granter"),
        (invites, "forget_maker"),
        (saga_steps.principal_steps, "delete_grant_rows_of_user"),
        (saga_steps.principal_steps, "remove_from_frozen_groups"),
        (saga_steps.principal_steps, "retire_personal_collection_by_user"),
        (saga_steps.principal_steps, "forget_frozen_owner"),
        (saga_steps.pg_steps, "delete_pg_grants_by_user"),
        (saga_steps.pg_groups, "remove_member"),
        (saga_steps.pg_steps, "mark_pg_step"),
        (saga_steps.pg_steps, "retire_pg_personal_collection_by_user"),
        (saga_steps.pg_steps, "forget_pg_collection_owner_by_user"),
    ):
        _records(monkeypatch, module, name, calls)
    monkeypatch.setattr(saga_steps.pg_groups, "member_groups", _listing(["eng"]))
    monkeypatch.setattr(saga_steps.pg_steps, "pg_collections_created_by", _listing(["col-head"]))

    def run(step: Any) -> tuple[list[str], list[str]]:
        calls.clear()
        held.clear()
        asyncio.run(step(ORG, "bob"))
        return list(calls), list(held)

    revoke = ["revoke_subject", "forget_granter", "delete_pg_grants_by_user"]
    assert run(saga_steps._step_revoke_pg_grants_by_user) == (revoke, [])
    # The invitations' claims are taken inside `forget_maker`, which a stand-in replaces.
    invitations = ["forget_maker", "mark_pg_step"]
    assert run(saga_steps._step_forget_pg_invite_maker_by_user) == (invitations, [])
    frozen = ["delete_grant_rows_of_user"]
    assert run(saga_steps._step_revoke_grants_by_user) == (frozen, [])
    groups = ["remove_member", "mark_pg_step"]
    assert run(saga_steps._step_remove_from_pg_groups_by_user) == (groups, ["group eng"])
    frozen = ["remove_from_frozen_groups"]
    assert run(saga_steps._step_remove_from_groups_by_user) == (frozen, [])
    personal = [f"account {personal_name(ORG, 'user:bob')}"]
    retire = ["retire_pg_personal_collection_by_user"]
    assert run(saga_steps._step_retire_pg_personal_collection_by_user) == (retire, personal)
    assert run(saga_steps._step_retire_personal_collection_by_user) == ([], [])
    forget = ["forget_pg_collection_owner_by_user"]
    claims = ["account col-head", f"tree {ORG}"]
    assert run(saga_steps._step_forget_pg_collection_owner_by_user) == (forget, claims)
    assert run(saga_steps._step_forget_collection_owner_by_user) == (["forget_frozen_owner"], [])


def _listing(names: list[str]) -> Any:
    async def _fake(*_a: Any, **_k: Any) -> list[str]:
        return names

    return _fake


def test_the_user_steps_revoke_says_it_is_an_erasures(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the step's revoke is sent as a writer's: a row an erasure rewrote would be
    dated by the clock, and the check after a failover would count it as a later write."""
    from server.identity.app import grants

    seen: dict[str, Any] = {}

    async def revoke(org: str, subject: str, *, actor: str, erasure: bool = False) -> int:
        seen.update(revoked=subject, erasure=erasure)
        return 2

    async def forget(org: str, granter: str) -> int:
        seen["forgotten"] = granter
        return 1

    monkeypatch.setattr(grants, "revoke_subject", revoke)
    monkeypatch.setattr(grants, "forget_granter", forget)
    assert asyncio.run(saga_steps._revoke_and_forget_granter(ORG, "user:bob")) == 2
    assert seen == {"revoked": "user:bob", "erasure": True, "forgotten": "user:bob"}


# -- a bot's consents to read as a person ---------------------------------------------------


def test_a_namespace_erasure_ends_the_consents_naming_it_and_trims_a_narrowed_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a consent whose newest version no longer names the namespace is revoked
    and deleted with those that do: the person no longer approved anything there, so only
    its older versions that name it go."""
    from server.auth import consent
    from server.erasure.store.steps_principals import MatchedConsent

    calls: list[Any] = []

    async def matched(
        org: str, where: str, params: dict[str, Any], *, token_ttl_s: int
    ) -> list[MatchedConsent]:
        calls.append(("read", params, token_ttl_s))
        return [
            MatchedConsent("named", 7, unended=True, named=True),
            MatchedConsent("revoked", 5, unended=False, named=True),
            MatchedConsent("narrowed", 9, unended=True, named=False),
        ]

    async def revoke(org: str, consent_id: str, *, by: str, reason: str) -> None:
        calls.append(("revoke", consent_id, reason))

    async def delete(org: str, ids: list[str]) -> int:
        calls.append(("delete", sorted(ids)))
        return 3

    async def trim(org: str, where: str, params: dict[str, Any], newest: dict[str, int]) -> int:
        calls.append(("trim", params, dict(newest)))
        return 1

    monkeypatch.setattr(saga_steps.principal_steps, "matched_consents", matched)
    monkeypatch.setattr(saga_steps.principal_steps, "delete_consents", delete)
    monkeypatch.setattr(saga_steps.principal_steps, "delete_older_versions", trim)
    monkeypatch.setattr(consent, "revoke", revoke)
    assert asyncio.run(saga_steps._step_delete_consents_by_ns(ORG, "support")) == 4
    assert calls == [
        ("read", {"ns": "support"}, consent.TOKEN_TTL_MAX_S),
        ("revoke", "named", "erasure"),
        ("delete", ["named", "revoked"]),
        ("trim", {"ns": "support"}, {"narrowed": 9}),
    ]


def test_thousands_of_consents_are_deleted_in_pages_that_each_fit_one_parameter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an erasure binds every consent it matched in one parameter: ClickHouse
    refuses a field past its limit, so a scope of thousands of consents never finishes."""
    from clickhouse_connect.driver.binding import format_bind_value

    from server.core.ch_params import FIELD_BYTES
    from server.erasure.store import mutations, steps_principals

    sent: list[dict[str, Any]] = []

    async def count_then_mutate(table: str, *, params: dict[str, Any], **_: Any) -> int:
        sent.append(params)
        return len(params["ids"])

    monkeypatch.setattr(mutations, "count_then_mutate", count_then_mutate)
    ids = [f"{n:032x}" for n in range(5000)]
    assert asyncio.run(steps_principals.delete_consents(ORG, ids[::-1])) == len(ids)
    wholes = sent[:]
    sent.clear()
    newest = {cid: 1_800_000_000_000_000_000 + n for n, cid in enumerate(ids)}
    trimmed = asyncio.run(steps_principals.delete_older_versions(ORG, "1", {}, newest))
    assert trimmed == len(ids) and len(wholes) > 1 and len(sent) > 1
    for params in wholes + sent:
        sizes = [
            len(format_bind_value(params[k]).encode()) for k in ("ids", "newest") if k in params
        ]
        assert max(sizes) <= FIELD_BYTES, sizes
    assert [cid for p in wholes for cid in p["ids"]] == ids
    assert [cid for p in sent for cid in p["ids"]] == ids
    assert all(p["newest"] == [newest[cid] for cid in p["ids"]] for p in sent)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_an_erasure_revokes_a_consent_that_expired_a_moment_ago(tmp_path: Path) -> None:
    """Fails when an erasure reads a consent that expired a minute ago as ended: a token
    minted under it may outlive it by `consent.TOKEN_TTL_MAX_S`, and once its rows are
    deleted no later revoke can add the revocation entry that refuses that token."""
    from server.auth import consent
    from server.erasure.store.predicates import CONSENT_PERSON
    from server.erasure.store.steps_principals import matched_consents

    def version(cid: str, expires_at: str, revoked: int = 0) -> str:
        return (
            f"('acme', 'helpdesk', 'ada', '{cid}', ['support'], 'ada', now64(3) - INTERVAL 90 "
            f"DAY, {expires_at}, {revoked}, 1)"
        )

    ch = KeptCH(
        tmp_path,
        ddl("delegation_consents"),
        "INSERT INTO loom.delegation_consents (org, bot_id, person_id, consent_id, namespaces,"
        " granted_by, granted_at, expires_at, revoked, version) VALUES "
        + ", ".join(
            [
                version("a-minute-ago", "now64(3) - INTERVAL 1 MINUTE"),
                version("an-hour-ago", "now64(3) - INTERVAL 1 HOUR"),
                version("live", "now64(3) + INTERVAL 1 DAY"),
                version("revoked", "now64(3) + INTERVAL 1 DAY", revoked=1),
            ]
        ),
    )
    matched = asyncio.run(
        matched_consents(
            ORG, CONSENT_PERSON, {"uid": "ada"}, token_ttl_s=consent.TOKEN_TTL_MAX_S, ch=ch
        )
    )
    assert {c.consent_id: (c.unended, c.named) for c in matched} == {
        "a-minute-ago": (True, True),
        "an-hour-ago": (False, True),
        "live": (True, True),
        "revoked": (False, True),
    }
