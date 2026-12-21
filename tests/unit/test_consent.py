"""A person's consent to a bot reading as them (`server.auth.consent`): the signed link and
code, which no bearer check takes, who may approve a link, what the page offers, and the
consent store's rows, journal records and audit rows, in their order."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pydantic
import pytest

from server.auth import aliases, consent, machines, org_view, reader_identity
from server.auth.jwt import TokenError, sign_artifact, verify_token
from server.auth.org_view import OrgWideView
from server.auth.reader_identity import ReaderIdentity
from server.core import ch, governance_journal
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    GovernanceOutboxUnavailable,
    ValidationError,
)
from server.identity.api.models_delegation import DelegationConsentLinkInput, DelegationGrantInput
from server.settings import settings
from tests.unit.oauth_store_fake import MemoryOAuthStore
from tests.unit.principals import acting_as, principal
from tests.unit.schema_ddl import column_names

RETURN = "https://helpdesk.example.com/loom/callback"
CHALLENGE = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"


def _now() -> datetime:
    return datetime.now(UTC)


def _link(now: datetime | None = None, *, hint: str = "ada@example.com") -> str:
    state, _ = consent.link(
        "acme",
        "helpdesk",
        hint=hint,
        return_url=RETURN,
        client_state="s-1",
        code_challenge=CHALLENGE,
        now=now or _now(),
    )
    return state


def _bot(**kw: Any) -> dict[str, Any]:
    return {
        "name": "helpdesk",
        "org": "acme",
        "ns_roles": [("support", "writer"), ("secret", "viewer"), ("faq", "viewer")],
        "delegation": "consented",
        "redirect_uris": [RETURN],
        **kw,
    }


class Store:
    """`loom.delegation_consents` read as FINAL reads it, and every step in its order:
    the writes, the journal records, the revocations and the audit rows."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.log: list[tuple[str, Any]] = []
        self.sent: list[tuple[str, dict[str, Any] | None, str]] = []
        self.fail_reads = False
        # Each read answers what the table held when it was sent, after letting another
        # task run, as a read races a write on another replica.
        self.slow_reads = False

    def _final(self) -> list[dict[str, Any]]:
        newest: dict[tuple[str, ...], dict[str, Any]] = {}
        for r in self.rows:
            key = (r["org"], r["bot_id"], r["person_id"], r["consent_id"])
            if key not in newest or r["version"] > newest[key]["version"]:
                newest[key] = r
        return list(newest.values())

    async def query_all(
        self, sql: str, params: Any = None, *, settings: Any = None, **_: Any
    ) -> list[dict[str, Any]]:
        self.sent.append((sql, settings, ch.current_query_tag()))
        if self.fail_reads:
            raise RuntimeError("ClickHouse away")
        answer = self._answer(params or {})
        if self.slow_reads:
            await asyncio.sleep(0)
        return answer

    def _answer(self, p: dict[str, Any]) -> list[dict[str, Any]]:
        rows = [r for r in self._final() if r["org"] == p["org"] and r["kind"] == "person"]
        if "cid" in p:
            return [r for r in rows if r["consent_id"] == p["cid"]][:1]
        now = datetime.now(UTC).replace(tzinfo=None)
        if "ttl" in p:  # a bot's unended consents
            until = now - timedelta(seconds=p["ttl"])
            return [
                r
                for r in rows
                if r["bot_id"] == p["bot"] and not r["revoked"] and r["expires_at"] > until
            ]
        rows = [
            r
            for r in rows
            if (r["bot_id"], r["person_id"]) == (p["bot"], p["person"])
            and not r["revoked"]
            and r["expires_at"] > now
        ]
        return sorted(rows, key=lambda r: r["granted_at"], reverse=True)[:1]

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any]:
        return {"v": max([r["version"] for r in self.rows] or [0]) + 1}

    async def insert(self, table: str, rows: list[dict[str, Any]], *_a: Any, **_k: Any) -> None:
        assert table == consent.TABLE
        self.rows += rows
        self.log.append(("write", rows[0]))


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> Store:
    s = Store()

    async def record(changes: Any, *, pg_conn: Any = None) -> list[str]:
        changes = [changes] if isinstance(changes, governance_journal.Change) else changes
        s.log += [(c.effect, c) for c in changes]
        return [c.record_id for c in changes]

    async def emit(event: str, **kw: Any) -> str:
        s.log.append((event, kw))
        return ""

    async def revoke(token_id: str, **kw: Any) -> dict[str, Any]:
        s.log.append(("revocation", (token_id, kw)))
        return {}

    monkeypatch.setattr(ch, "get_client", lambda: s)
    monkeypatch.setattr(governance_journal, "record", record)
    monkeypatch.setattr(governance_journal, "outbox_store", lambda: "clickhouse")
    monkeypatch.setattr(consent.audit, "emit", emit)
    monkeypatch.setattr(consent.revocation, "revoke", revoke)
    return s


@pytest.fixture(autouse=True)
def _on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "auth_delegation_enabled", True)


# -- the link and the code ------------------------------------------------------------------


def test_a_link_reads_back_what_it_signs() -> None:
    now = _now()
    state, expires_at = consent.link(
        "acme",
        "helpdesk",
        hint="ada@example.com",
        return_url=RETURN,
        client_state="s-1",
        code_challenge=CHALLENGE,
        now=now,
    )
    link = consent.read_link(state, now=now)
    assert (link.org, link.bot, link.hint) == ("acme", "helpdesk", "ada@example.com")
    assert (link.return_url, link.client_state, link.code_challenge) == (RETURN, "s-1", CHALLENGE)
    assert link.expires_at == expires_at
    assert expires_at == datetime.fromtimestamp(
        int(now.timestamp()) + settings.auth_delegation_link_ttl_s, UTC
    )
    assert len(link.nonce) == 32 and consent.read_link(_link(), now=now).nonce != link.nonce


def test_a_link_past_its_expiry_records_nothing() -> None:
    old = _now() - timedelta(seconds=settings.auth_delegation_link_ttl_s + 120)
    with pytest.raises(consent.LinkExpired):
        consent.read_link(_link(old), now=_now())
    # A link read just past its expiry, within the signature's leeway, is expired too.
    fresh = _link()
    later = _now() + timedelta(seconds=settings.auth_delegation_link_ttl_s + 1)
    with pytest.raises(consent.LinkExpired):
        consent.read_link(fresh, now=later)


def _code() -> str:
    state = consent.read_link(_link(), now=_now())
    c = consent.Consent(
        org="acme",
        bot="helpdesk",
        person="ada",
        consent_id="c" * 32,
        kind="person",
        group="",
        namespaces=("support",),
        audiences=(),
        client_kind="confidential",
        granted_at=_now(),
        expires_at=_now() + timedelta(days=1),
        revoked=False,
    )
    return consent._code(c, state, _now())


@pytest.mark.parametrize("forged", ["signature", "audience", "code", "bearer", "junk"])
def test_a_state_not_signed_here_as_a_link_is_invalid(forged: str) -> None:
    state = _link()
    head, body, sig = state.split(".")
    other_aud = f"{settings.jwt_audience}#delegation-other"
    states = {
        "signature": f"{head}.{body}.{sig[::-1]}",
        "audience": sign_artifact({"sub": "sa:helpdesk"}, audience=other_aud, ttl_s=60),
        "code": _code(),
        "bearer": "eyJhbGciOiJIUzI1NiJ9.e30.x",
        "junk": "not a link",
    }
    with pytest.raises(consent.LinkInvalid):
        consent.read_link(states[forged], now=_now())


def test_no_bearer_check_takes_a_link_or_a_code() -> None:
    for artifact in (_link(), _code()):
        with pytest.raises(TokenError):
            verify_token(artifact)
    with pytest.raises(ValueError):
        sign_artifact({}, audience=settings.jwt_audience, ttl_s=60)


def test_the_redirect_keeps_the_return_urls_query_and_adds_the_bots_state() -> None:
    link = consent.read_link(_link(), now=_now())
    assert consent.redirect(link, {"code": "x"}) == f"{RETURN}?code=x&state=s-1"
    with_query = consent.LinkState(**{**link.__dict__, "return_url": f"{RETURN}?a=1"})
    assert consent.redirect(with_query, {"error": "access_denied"}) == (
        f"{RETURN}?a=1&error=access_denied&state=s-1"
    )


def test_the_page_url_is_the_issuers_unless_the_org_has_a_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "oauth_issuer", "https://loom.example.com/")
    monkeypatch.setattr(settings, "org_host_suffix", "")
    assert consent.page_url("acme", "a.b c") == (
        "https://loom.example.com/oauth/delegate?state=a.b+c"
    )


# -- who approves ---------------------------------------------------------------------------


@pytest.fixture
def directory(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """ada's verified emails, and her alias's address that names her."""
    seen: dict[str, Any] = {"fail": False}

    async def resolve(org: str, subject: str, **_: Any) -> ReaderIdentity | None:
        if seen["fail"]:
            raise RuntimeError("directory away")
        emails = frozenset({"ada@example.com"}) if subject == "ada" else frozenset()
        return ReaderIdentity(subject=subject, emails=emails, domains=frozenset())

    async def canonical(org: str, subject: str, **_: Any) -> str:
        return {"ada.alias@example.com": "ada"}.get(subject.lower(), subject)

    monkeypatch.setattr(reader_identity, "resolve_reader", resolve)
    monkeypatch.setattr(aliases, "canonical_subject", canonical)
    return seen


async def test_the_hint_names_the_person_by_email_alias_or_login(
    directory: dict[str, Any],
) -> None:
    assert await consent.hint_matches("acme", "ada", hint="ADA@example.com")
    assert await consent.hint_matches("acme", "x", hint="b@x.example", verified_email="B@x.example")
    assert await consent.hint_matches("acme", "ada", hint="ada.alias@example.com")
    assert await consent.hint_matches("acme", "ada", hint="ada")
    assert not await consent.hint_matches("acme", "ada", hint="bob@example.com")
    assert not await consent.hint_matches("acme", "ada", hint="  ")
    directory["fail"] = True
    with pytest.raises(consent.ConsentUnavailable):
        await consent.hint_matches("acme", "ada", hint="bob@example.com")


async def test_only_the_person_of_the_links_org_opens_it(
    directory: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(machines, "get", AsyncMock(return_value=_bot()))
    link = consent.read_link(_link(), now=_now())
    m = await consent.opened_by(link, person="ada", org="acme", verified_email="", now=_now())
    assert m["name"] == "helpdesk"
    with pytest.raises(consent.WrongAccount):
        await consent.opened_by(link, person="bob", org="acme", verified_email="", now=_now())
    with pytest.raises(consent.WrongAccount):
        await consent.opened_by(link, person="ada", org="other", verified_email="", now=_now())
    later = link.expires_at + timedelta(seconds=1)
    with pytest.raises(consent.LinkExpired):
        await consent.opened_by(link, person="ada", org="acme", verified_email="", now=later)
    monkeypatch.setattr(settings, "auth_delegation_enabled", False)
    with pytest.raises(consent.DelegationDisabled):
        await consent.opened_by(link, person="ada", org="acme", verified_email="", now=_now())


@pytest.mark.parametrize(
    "row", [None, _bot(delegation=""), _bot(org="other")], ids=["gone", "unflagged", "moved"]
)
async def test_a_bot_that_does_not_read_as_people_opens_nothing(
    row: dict[str, Any] | None, directory: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(machines, "get", AsyncMock(return_value=row))
    link = consent.read_link(_link(), now=_now())
    with pytest.raises(consent.BotNotConsented):
        await consent.opened_by(link, person="ada", org="acme", verified_email="", now=_now())


async def test_a_link_whose_return_url_the_bot_dropped_is_refused_and_left_unspent(
    store: Store, directory: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a replace that drops a redirect URI leaves the links naming it out
    approving, so the code and the bot's state go to a URI the bot no longer registers."""
    from server.auth import oauth

    monkeypatch.setattr(oauth, "store", MemoryOAuthStore())
    moved = _bot(redirect_uris=["https://helpdesk.example.com/elsewhere"])
    monkeypatch.setattr(machines, "get", AsyncMock(return_value=moved))
    shown = AsyncMock(return_value=["support"])
    link = consent.read_link(_link(), now=_now())
    with pytest.raises(consent.BotNotConsented, match="return URL"):
        await consent.approve(link, person="ada", org="acme", verified_email="", shown=shown)
    assert store.rows == [] and not shown.await_count
    # The link was not spent: once the bot registers the URI again, it approves.
    monkeypatch.setattr(machines, "get", AsyncMock(return_value=_bot()))
    await consent.approve(link, person="ada", org="acme", verified_email="", shown=shown)
    assert len(store.rows) == 1


# -- what the page offers -------------------------------------------------------------------


async def test_the_offer_is_the_ceiling_cut_to_the_persons_view(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def live_roles(m: Any) -> list[tuple[str, str]]:
        return list(m["ns_roles"])

    view = OrgWideView(hidden=frozenset({"secret"}), readable=None)
    monkeypatch.setattr(machines, "live_roles", live_roles)
    monkeypatch.setattr(org_view, "org_wide_view", AsyncMock(return_value=view))
    ada = principal("viewer", subject="ada", service_account=False)
    assert await consent.offered(_bot(), ada) == [("support", "writer"), ("faq", "viewer")]
    read_only = await consent.offered(_bot(read_only=True), ada)
    assert read_only == [("support", "viewer"), ("faq", "viewer")]
    monkeypatch.setattr(org_view, "org_wide_view", AsyncMock(return_value=None))
    with pytest.raises(consent.ConsentUnavailable):
        await consent.offered(_bot(), ada)


# -- the store ------------------------------------------------------------------------------


async def test_every_version_is_a_whole_row(store: Store) -> None:
    """A consent's row carries every column of the table, so FINAL never serves a column's
    default over what an earlier version held."""
    await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["support"], audiences=[], days=90, by="ada"
    )
    assert sorted(store.rows[0]) == sorted(column_names("delegation_consents"))


async def test_a_grant_writes_its_row_then_its_widening_record_then_its_audit_row(
    store: Store,
) -> None:
    c = await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["support"], audiences=[], days=90, by="ada"
    )
    assert [step for step, _ in store.log] == ["write", "widening", "auth.delegation_granted"]
    row = store.log[0][1]
    assert (row["bot_id"], row["person_id"], row["kind"], row["granted_by"]) == (
        "helpdesk",
        "ada",
        "person",
        "ada",
    )
    assert row["namespaces"] == ["support"] and row["revoked"] == 0
    record = store.log[1][1]
    assert record.kind == "delegation_consents" and record.org == "acme"
    audited = store.log[2][1]["subject"]
    assert audited["consent_id"] == c.consent_id and audited["renewed"] is False
    assert c.expires_at - c.granted_at == timedelta(days=90)


async def test_a_second_grant_keeps_the_consent_id_at_a_higher_version(store: Store) -> None:
    first = await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["support"], audiences=[], days=90, by="ada"
    )
    second = await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["faq"], audiences=[], days=90, by="ada"
    )
    assert second.consent_id == first.consent_id
    v1, v2 = (r["version"] for r in store.rows)
    assert v2 > v1
    assert store.log[-1][1]["subject"]["renewed"] is True
    # The renewal drops a namespace: it restricts before its write, and widens after.
    effects = [step for step, _ in store.log[3:]]
    assert effects == ["restrictive", "write", "widening", "auth.delegation_granted"]


async def test_a_grant_whose_widening_record_fails_keeps_its_row(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def refuse(changes: Any, *, pg_conn: Any = None) -> list[str]:
        raise GovernanceOutboxUnavailable()

    monkeypatch.setattr(governance_journal, "record", refuse)
    c = await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["support"], audiences=[], days=90, by="ada"
    )
    assert [r["consent_id"] for r in store.rows] == [c.consent_id]


async def test_a_revoke_ends_the_tokens_then_records_then_writes_its_tombstone(
    store: Store,
) -> None:
    c = await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["support"], audiences=[], days=90, by="ada"
    )
    del store.log[:]
    await consent.revoke("acme", c.consent_id, by="admin", reason="test")
    steps = [step for step, _ in store.log]
    assert steps == ["revocation", "restrictive", "write", "auth.delegation_revoked"]
    token_id, kw = store.log[0][1]
    assert token_id == c.consent_id
    assert kw["expires_at"] == c.expires_at + timedelta(seconds=consent.TOKEN_TTL_MAX_S)
    tombstone = store.log[2][1]
    assert (tombstone["revoked"], tombstone["revoked_by"], tombstone["granted_by"]) == (
        1,
        "admin",
        "ada",
    )
    del store.log[:]
    await consent.revoke("acme", c.consent_id, by="admin", reason="again")
    assert store.log == []


async def test_a_revoke_whose_record_fails_leaves_the_revocation_and_no_tombstone(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    c = await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["support"], audiences=[], days=90, by="ada"
    )

    async def refuse(changes: Any, *, pg_conn: Any = None) -> list[str]:
        raise GovernanceOutboxUnavailable()

    monkeypatch.setattr(governance_journal, "record", refuse)
    del store.log[:]
    with pytest.raises(GovernanceOutboxUnavailable):
        await consent.revoke("acme", c.consent_id, by="admin", reason="test")
    assert [step for step, _ in store.log] == ["revocation"]
    assert len(store.rows) == 1


async def test_two_approvals_at_once_write_versions_of_one_consent(store: Store) -> None:
    """Fails when two approvals of one person for one bot each read no live consent and
    each start one: `live` answers only the newer, so the other stays live, unrenewed and
    unrevoked, until it expires."""
    store.slow_reads = True
    first, second = await asyncio.gather(
        *(
            consent.grant(
                "acme", "helpdesk", "ada", namespaces=[ns], audiences=[], days=90, by="ada"
            )
            for ns in ("support", "faq")
        )
    )
    assert first.consent_id == second.consent_id
    assert {r["consent_id"] for r in store.rows} == {first.consent_id}


async def test_a_renewal_beside_a_revoke_never_writes_the_consent_live_again(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a renewal that read the live consent writes its version after a revoke's
    tombstone: the consent would be live again under an id whose revocation lapses."""
    c = await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["support"], audiences=[], days=90, by="ada"
    )
    read = store.query_all
    revoking: list[asyncio.Task[None]] = []

    async def query_all(sql: str, params: Any = None, **kw: Any) -> list[dict[str, Any]]:
        answer = await read(sql, params, **kw)
        if not revoking and "person" in (params or {}):  # the renewal's read
            revoke = consent.revoke("acme", c.consent_id, by="admin", reason="test")
            revoking.append(asyncio.create_task(revoke))
            await asyncio.wait(revoking, timeout=0.1)  # it lands here unless it waits its turn
        return answer

    monkeypatch.setattr(store, "query_all", query_all)
    await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["faq"], audiences=[], days=90, by="ada"
    )
    await revoking[0]
    newest = await consent.by_id("acme", c.consent_id)
    assert newest is not None and newest.revoked and newest.namespaces == ("faq",)


async def test_a_bot_s_consents_are_revoked_while_a_token_minted_under_one_may_live(
    store: Store,
) -> None:
    """Fails when ending a bot's consents skips one that expired a moment ago, whose tokens
    may outlive it by `TOKEN_TTL_MAX_S`, or touches another bot's."""
    people = ("ada", "bob", "cy", "dee")
    given = {
        p: await consent.grant(
            "acme", "helpdesk", p, namespaces=["support"], audiences=[], days=90, by=p
        )
        for p in people
    }
    other = await consent.grant(
        "acme", "triage", "ada", namespaces=["support"], audiences=[], days=90, by="ada"
    )
    now = datetime.now(UTC).replace(tzinfo=None)
    for person, ago in (("cy", timedelta(minutes=1)), ("dee", timedelta(hours=1))):
        next(r for r in store.rows if r["person_id"] == person)["expires_at"] = now - ago
    assert sorted(await consent.unended("acme", "helpdesk")) == sorted(
        given[p].consent_id for p in ("ada", "bob", "cy")
    )
    del store.log[:]
    await consent.revoke_bot("acme", "helpdesk", by="ops", reason="bot disabled")
    revoked = {kw[0] for step, kw in store.log if step == "revocation"}
    assert revoked == {given[p].consent_id for p in ("ada", "bob", "cy")}
    assert await consent.unended("acme", "helpdesk") == []
    assert await consent.unended("acme", "triage") == [other.consent_id]


async def test_by_id_answers_revoked_and_expired_consents_whatever_their_bot(
    store: Store,
) -> None:
    c = await consent.grant(
        "acme", "helpdesk", "ada", namespaces=["support"], audiences=[], days=1, by="ada"
    )
    await consent.revoke("acme", c.consent_id, by="admin", reason="test")
    found = await consent.by_id("acme", c.consent_id)
    assert found is not None and found.revoked and found.bot == "helpdesk"
    assert await consent.live("acme", "helpdesk", "ada") is None
    store.rows[-1]["expires_at"] = datetime(2020, 1, 1)
    store.rows[-1]["revoked"] = 0
    expired = await consent.by_id("acme", c.consent_id)
    assert expired is not None and not expired.revoked
    assert await consent.by_id("other", c.consent_id) is None


async def test_every_read_is_a_tagged_decision_statement_of_person_consents(
    store: Store,
) -> None:
    await consent.live("acme", "helpdesk", "ada")
    await consent.by_id("acme", "c" * 32)
    await consent.unended("acme", "helpdesk")
    tags = [tag for _, _, tag in store.sent]
    assert tags == [
        "delegation.consent_live",
        "delegation.consent_by_id",
        "delegation.consents_of_bot",
    ]
    for sql, sent, _ in store.sent:
        assert sent == ch.decision_settings() and "FINAL" in sql and "kind = 'person'" in sql


async def test_a_read_that_fails_is_unavailable(store: Store) -> None:
    store.fail_reads = True
    with pytest.raises(consent.ConsentUnavailable) as raised:
        await consent.live("acme", "helpdesk", "ada")
    assert isinstance(raised.value, BackendUnavailableError)


# -- the approval ---------------------------------------------------------------------------


async def test_an_approval_checks_once_then_spends_the_link_once_and_answers_a_code(
    store: Store, directory: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import oauth

    monkeypatch.setattr(oauth, "store", MemoryOAuthStore())
    bot = AsyncMock(return_value=_bot())
    monkeypatch.setattr(machines, "get", bot)
    asked: list[str] = []

    async def shown(m: machines.Machine) -> list[str]:
        asked.append(m["name"])
        return ["support"]

    link = consent.read_link(_link(), now=_now())
    c, url = await consent.approve(link, person="ada", org="acme", verified_email="", shown=shown)
    assert c.namespaces == ("support",) and url.startswith(f"{RETURN}?code=")
    assert url.endswith("&state=s-1")
    # The bot is read once, by the checks, and what was shown is asked for the bot they read.
    assert asked == ["helpdesk"] and bot.await_count == 1
    with pytest.raises(consent.LinkSpent):
        await consent.approve(link, person="ada", org="acme", verified_email="", shown=shown)
    assert len(store.rows) == 1
    # Another person is refused before anything is shown or the link spent.
    fresh = consent.read_link(_link(), now=_now())
    asked.clear()
    with pytest.raises(consent.WrongAccount):
        await consent.approve(fresh, person="bob", org="acme", verified_email="", shown=shown)
    assert asked == [] and len(store.rows) == 1
    await consent.approve(fresh, person="ada", org="acme", verified_email="", shown=shown)
    assert len(store.rows) == 2


# -- the link's length and the bot's op -----------------------------------------------------


def test_a_link_longer_than_a_sign_in_carries_is_refused() -> None:
    with pytest.raises(consent.LinkTooLong):
        consent.link(
            "acme",
            "helpdesk",
            hint="ada@example.com",
            return_url=f"{RETURN}?{'a' * 1500}",
            client_state="s" * 512,
            code_challenge=CHALLENGE,
            now=_now(),
        )
    # delegation.grant takes every state a link carries, and none longer.
    assert DelegationGrantInput(state="x" * consent.STATE_MAX).state
    with pytest.raises(pydantic.ValidationError):
        DelegationGrantInput(state="x" * (consent.STATE_MAX + 1))


async def test_consent_link_names_the_fields_of_a_link_too_long_and_refuses_another_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.identity.app import delegation

    long_url = f"{RETURN}?{'a' * 1500}"
    registered = AsyncMock(return_value=_bot(redirect_uris=[long_url]))
    monkeypatch.setattr(consent, "consented_bot", registered)
    monkeypatch.setattr(machines, "require_fleet", AsyncMock())
    monkeypatch.setattr(ch, "get_client", lambda: None)
    asked = DelegationConsentLinkInput(
        platform_user_hint="ada@example.com",
        return_url=long_url,
        client_state="s" * 512,
        code_challenge=CHALLENGE,
    )
    with acting_as(principal(subject="sa:helpdesk")):
        with pytest.raises(ValidationError) as raised:
            await delegation.handle_consent_link(asked)
        assert raised.value.extra == {"field": "return_url", "reason": "link_too_long"}
        assert raised.value.message.startswith("return_url, client_state, platform_user_hint:")
        with pytest.raises(AuthInsufficientError, match="in its own org"):
            await delegation.handle_consent_link(asked.model_copy(update={"org": "other"}))
