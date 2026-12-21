"""A person's consent to a bot reading as them: the consent store, the signed consent link
and the authorization code an approval answers.

1. A bot registered with `delegation: consented` asks for a person's consent link
   (`delegation.consent_link`, with its own token): a signed state binding the org, the bot,
   the person's address on the bot's platform (`hint`), one of the bot's registered redirect
   URIs, the bot's own state and its PKCE challenge, and a nonce. It lives
   `auth_delegation_link_ttl_s`.
2. The person signs in and opens the authorization page (`server.auth.delegation_page`), or
   calls `delegation.grant` from their own session. Both show and record `offered`: the
   bot's live roles cut to the person's org-wide view, so a namespace the person may not
   read is never named to them.
3. Approve runs `approve`, the one path for both: the link fresh, the bot active and
   consented, the person the link was made for, the nonce spent once, then the consent row
   (`grant`) and a redirect to the bot with an authorization code and its state.

The link and the code are artifacts signed by the keyring for audiences of their own
(`jwt.sign_artifact`), which `verify_token` refuses as bearers. A consent is rows of
`loom.delegation_consents`, one per version, written through `governed_write`: a new
consent, or a renewal of a live one under the same `consent_id`, widens; a revoke writes the
revocation of every token whose parents name the consent first, then a tombstone version,
which restricts. A grant and a revoke hold the claim of the bot and the person
(`grant_claims.consent_change`) from their read to their write, and a disable of the bot
revokes every consent people gave it (`revoke_bot`). Every read is a decision statement
with sequential consistency.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final
from urllib.parse import urlencode

from server.auth import (
    aliases,
    bot_flags,
    machines,
    org_host,
    org_view,
    reader_identity,
    revocation,
)
from server.auth.grant_claims import consent_change
from server.auth.jwt import AuthInfo, AuthUnavailable, TokenError, open_artifact, sign_artifact
from server.core import ch, governance_journal
from server.core.background import bounded_gather
from server.core.datetimes import as_aware_utc, iso_utc_ms, naive_utc_now_ms, to_naive_utc
from server.core.errors import BackendUnavailableError, LoomServerError
from server.core.versions import next_version
from server.observability import audit
from server.settings import settings

log = logging.getLogger(__name__)

TABLE: Final = "loom.delegation_consents"
# schemas/migrations/319_delegation_consents.sql: the consent link and the authorization page
# wait until every live process runs it (`machines.fleet_at`), so no process without the
# page sees a delegation sign-in.
DELEGATION_CONSENTS_MIGRATION: Final = 319
PERSON: Final = "person"
# The authorization page a consent link opens (server/auth/delegation_page.py).
PAGE_PATH: Final = "/oauth/delegate"
CODE_TTL_S: Final = 60  # not a setting: a code is redeemed the moment the bot receives it
# The longest a token minted under a consent may outlive it: a revoked consent's entry in
# the revocation list lasts this long past the consent's own expiry.
# not a setting: the entry must outlast every delegation token, whatever lifetime one has
TOKEN_TTL_MAX_S: Final = 900
# A consent not yet ended: not revoked, and a token minted under it may still be live.
_UNENDED: Final = "revoked = 0 AND expires_at + toIntervalSecond({ttl:UInt32}) > now64(3)"
# not a setting: bounds the revocation list's concurrent writes, not a workload size
_REVOKE_CONCURRENCY: Final = 8
# Past a link's own expiry, how long its spent nonce is kept: a clock a little behind
# still finds it spent.
_SPENT_GRACE_S: Final = 60  # not a setting: a margin for clock skew, not a policy
# The longest link state issued; the bot's return URL, its state and the person's hint
# share it. A sign-in at an identity provider carries it in its sealed cookie
# (`oauth.COOKIE_MAX`) beside the sign-in's own fields, and `delegation.grant` takes a
# state up to this long.
STATE_MAX: Final = 2048  # not a setting: the sealed cookie's size bounds it
# The longest redirect URI a delegating bot registers: a quarter of a link's state. Beside
# it, a link signed with an RSA key of 2048 bits has room for a hint and a state of a few
# hundred characters, and one of 4096 bits with long org and bot names for a short hint,
# so every registered URI fits a link.
RETURN_URL_MAX: Final = STATE_MAX // 4
_COLUMNS: Final = (
    "bot_id, person_id, consent_id, kind, group_name, namespaces, audiences, client_kind, "
    "granted_by, granted_at, expires_at, revoked"
)


class ConsentUnavailable(BackendUnavailableError):
    """503: a consent read or write, a link's nonce or the person's directory rows could
    not be read or written; nothing was recorded. Resend, or ask the bot for a new link."""


class LinkExpired(ValueError):
    """The consent link is past its expiry: it records nothing."""


class LinkInvalid(ValueError):
    """Not a consent link this deployment signed."""


class LinkSpent(ValueError):
    """The consent link was approved already."""


class LinkTooLong(ValueError):
    """The bot's return URL, its state and the person's hint, which share one link, make
    the link's state longer than `STATE_MAX`, which a sign-in at an identity provider
    cannot carry."""


class WrongAccount(ValueError):
    """The signed-in person is not the one the link was made for, or is of another org."""


class DelegationDisabled(ValueError):
    """`auth_delegation_enabled` is off: no bot reads as a person here."""


class BotNotConsented(ValueError):
    """The link's bot is gone, disabled, no longer registered with `delegation:
    consented`, or no longer registers the link's return URL."""


@dataclass(frozen=True)
class Consent:
    org: str
    bot: str
    person: str
    consent_id: str
    kind: str
    group: str
    namespaces: tuple[str, ...]
    audiences: tuple[str, ...]
    client_kind: str
    granted_at: datetime
    expires_at: datetime
    revoked: bool
    # Who approved it: the person, or an admin on their behalf.
    granted_by: str = ""


@dataclass(frozen=True)
class LinkState:
    org: str
    bot: str
    hint: str
    return_url: str
    client_state: str
    code_challenge: str
    nonce: str
    expires_at: datetime


@contextmanager
def _unavailable(what: str) -> Iterator[None]:
    """A store failure inside the block as ConsentUnavailable; a coded error as raised."""
    try:
        yield
    except LoomServerError:
        raise
    except Exception as e:  # any store failure answers a retryable 503, never a 500
        log.warning("delegation consent: %s failed: %s", what, type(e).__name__)
        raise ConsentUnavailable(f"Loom could not {what} now; retry", retryable=True) from e


def _consent(org: str, row: Mapping[str, Any]) -> Consent:
    return Consent(
        org=org,
        bot=str(row["bot_id"]),
        person=str(row["person_id"]),
        consent_id=str(row["consent_id"]),
        kind=str(row["kind"]),
        group=str(row["group_name"]),
        namespaces=tuple(str(ns) for ns in row["namespaces"]),
        audiences=tuple(str(a) for a in row["audiences"]),
        client_kind=str(row["client_kind"]),
        granted_at=as_aware_utc(row["granted_at"]),
        expires_at=as_aware_utc(row["expires_at"]),
        revoked=bool(row["revoked"]),
        granted_by=str(row["granted_by"]),
    )


async def _one(sql: str, params: dict[str, Any], tag: str) -> dict[str, Any] | None:
    """A decision statement's first row, read with sequential consistency."""
    with _unavailable("read the consent"), ch.query_tag(tag), ch.sequential_reads():
        rows = await ch.get_client().query_all(sql, params, settings=ch.decision_settings())
    return rows[0] if rows else None


# ---- the store -----------------------------------------------------------------------------


async def live(org: str, bot: str, person: str) -> Consent | None:
    """The person's live consent for the bot: not revoked and not expired. None for none;
    ConsentUnavailable when it cannot be read."""
    row = await _one(
        f"""
        SELECT {_COLUMNS}
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND bot_id = {{bot:String}} AND person_id = {{person:String}}
          AND kind = '{PERSON}' AND revoked = 0 AND expires_at > now64(3)
        ORDER BY granted_at DESC
        LIMIT 1
        """,
        {"org": org, "bot": bot, "person": person},
        "delegation.consent_live",
    )
    return None if row is None else _consent(org, row)


async def by_id(org: str, consent_id: str) -> Consent | None:
    """A person's consent by its id, revoked and expired ones too, whatever its bot and
    person: the caller compares them with what it holds."""
    row = await _one(
        f"""
        SELECT {_COLUMNS}
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND consent_id = {{cid:String}} AND kind = '{PERSON}'
        LIMIT 1
        """,
        {"org": org, "cid": consent_id},
        "delegation.consent_by_id",
    )
    return None if row is None else _consent(org, row)


async def _write(row: dict[str, Any], stored: Consent | None) -> None:
    """One version of a consent, past the newest of its key on ClickHouse's clock, through
    the governance journal, compared with `stored`, the version a sequential read just
    returned (None: the key has none): a widening is recorded after the row commits, a
    restriction before it, and a restriction that cannot be recorded writes nothing."""
    client = ch.get_client()
    key = {k: row[k] for k in ("org", "bot_id", "person_id", "consent_id")}

    async def write() -> None:
        version = await next_version(client, TABLE, key)
        await client.insert(TABLE, [{**row, "version": version}])

    held = [] if stored is None else [_row(stored)]
    with _unavailable("record the consent"):
        await governance_journal.governed_write(TABLE, [row], write, stored=held)


def _row(consent: Consent) -> dict[str, Any]:
    return {
        "org": consent.org,
        "bot_id": consent.bot,
        "person_id": consent.person,
        "consent_id": consent.consent_id,
        "kind": consent.kind,
        "group_name": consent.group,
        "namespaces": list(consent.namespaces),
        "audiences": list(consent.audiences),
        "client_kind": consent.client_kind,
        "granted_by": consent.granted_by,
        "granted_at": to_naive_utc(consent.granted_at),
        "expires_at": to_naive_utc(consent.expires_at),
        "revoked": int(consent.revoked),
        "revoked_by": "",
        "revoked_at": None,
    }


def _audited(consent: Consent, *, renewed: bool) -> dict[str, Any]:
    return {
        "bot": consent.bot,
        "person": consent.person,
        "consent_id": consent.consent_id,
        "namespaces": list(consent.namespaces),
        "expires_at": iso_utc_ms(consent.expires_at),
        "renewed": renewed,
    }


async def grant(
    org: str,
    bot: str,
    person: str,
    *,
    namespaces: list[str],
    audiences: list[str],
    days: int,
    by: str,
) -> Consent:
    """Record the person's consent for the bot on `namespaces`, lasting `days`: a new
    version of their live consent, which keeps its id, or else a new consent. The row, its
    widening record, then the audit row. The read and the write hold the pair's claim, so
    two approvals at once write versions of one consent."""
    async with consent_change(org, bot, person):
        current = await live(org, bot, person)
        now = as_aware_utc(naive_utc_now_ms())  # what the DateTime64(3) column keeps
        consent = Consent(
            org=org,
            bot=bot,
            person=person,
            consent_id=current.consent_id if current else secrets.token_hex(16),
            kind=PERSON,
            group="",
            namespaces=tuple(namespaces),
            audiences=tuple(audiences),
            client_kind="confidential",
            granted_at=now,
            expires_at=now + timedelta(days=days),
            revoked=False,
            granted_by=by,
        )
        await _write(_row(consent), current)
    await audit.emit(
        "auth.delegation_granted",
        org=org,
        namespace="-",
        actor=by,
        subject=_audited(consent, renewed=current is not None),
    )
    return consent


async def revoke(org: str, consent_id: str, *, by: str, reason: str) -> None:
    """End the consent `consent_id` of `org`, as a sequential read finds it: every token
    whose parents name it is revoked first, until the longest a delegation token can
    outlive the consent, then the tombstone version (with its restrictive record before
    it). A consent revoked already, or none, writes nothing. Read again under the pair's
    claim, which a renewal holds too, so no renewal writes a live version over it."""
    found = await by_id(org, consent_id)
    if found is None or found.revoked:
        return
    async with consent_change(org, found.bot, found.person):
        current = await by_id(org, consent_id)
        if current is None or current.revoked:
            return
        expires_at = current.expires_at + timedelta(seconds=TOKEN_TTL_MAX_S)
        with _unavailable("revoke the consent's tokens"):
            await revocation.revoke(
                current.consent_id, expires_at=expires_at, reason=reason, revoked_by=by
            )
        tombstone = {
            **_row(current),
            "revoked": 1,
            "revoked_by": by,
            "revoked_at": naive_utc_now_ms(),
        }
        await _write(tombstone, current)
    await audit.emit(
        "auth.delegation_revoked",
        org=org,
        namespace="-",
        actor=by,
        subject=_audited(current, renewed=False),
    )


async def revoke_each(org: str, consent_ids: Iterable[str], *, by: str, reason: str) -> None:
    """`revoke` each of the consents `consent_ids` of `org`, a few at a time."""
    await bounded_gather(
        _REVOKE_CONCURRENCY,
        [revoke(org, cid, by=by, reason=reason) for cid in consent_ids],
    )


async def unended(org: str, bot: str) -> list[str]:
    """The ids of the consents people gave `bot` in `org` that are not ended: not revoked,
    and short of their expiry by less than the longest a delegation token outlives one.
    ConsentUnavailable when they cannot be read."""
    with (
        _unavailable("read the bot's consents"),
        ch.query_tag("delegation.consents_of_bot"),
        ch.sequential_reads(),
    ):
        rows = await ch.get_client().query_all(
            f"""
            SELECT consent_id
            FROM {TABLE} FINAL
            WHERE org = {{org:String}} AND bot_id = {{bot:String}} AND kind = '{PERSON}'
              AND {_UNENDED}
            """,
            {"org": org, "bot": bot, "ttl": TOKEN_TTL_MAX_S},
            settings=ch.decision_settings(),
        )
    return [str(r["consent_id"]) for r in rows]


async def revoke_bot(org: str, bot: str, *, by: str, reason: str) -> None:
    """End every consent people gave `bot` in `org` (`revoke`), so a bot created again
    under its name reads as nobody until people approve it afresh."""
    await revoke_each(org, await unended(org, bot), by=by, reason=reason)


# ---- the link and the code -----------------------------------------------------------------


def _audience(artifact: str) -> str:
    return f"{settings.jwt_audience}#delegation-{artifact}"


def link(
    org: str,
    bot: str,
    *,
    hint: str,
    return_url: str,
    client_state: str,
    code_challenge: str,
    now: datetime,
) -> tuple[str, datetime]:
    """The signed state of a consent link and when it expires; LinkTooLong past
    `STATE_MAX`. Never logged: it names the person's address."""
    issued = int(now.timestamp())
    ttl = settings.auth_delegation_link_ttl_s
    claims = {
        "sub": machines.subject(bot),
        "org": org,
        "hint": hint,
        "ret": return_url,
        "cst": client_state,
        "cc": code_challenge,
        "jti": secrets.token_hex(16),
    }
    state = sign_artifact(claims, audience=_audience("link"), ttl_s=ttl, issued_at=issued)
    if len(state) > STATE_MAX:
        raise LinkTooLong(f"the link would be {len(state)} characters, past {STATE_MAX}")
    return state, datetime.fromtimestamp(issued + ttl, UTC)


def page_url(org: str, state: str) -> str:
    """Where the link opens the authorization page: the org's own host when this server
    serves it, so a sign-in through the org's identity provider starts there; else the
    deployment's issuer."""
    base = (
        org_host.origin(org)
        if org_host.serves(org)
        else (settings.oauth_issuer or settings.public_base_url).rstrip("/")
    )
    return f"{base}{PAGE_PATH}?{urlencode({'state': state})}"


def read_link(state: str, *, now: datetime) -> LinkState:
    """The link `state` signs. LinkExpired past its expiry, LinkInvalid for a state this
    deployment did not sign as a link (a code included), ConsentUnavailable while the
    keyring cannot be read."""
    try:
        claims = open_artifact(state, audience=_audience("link"))
    except AuthUnavailable as e:
        raise ConsentUnavailable("the signing keyring is not read; retry", retryable=True) from e
    except TokenError as e:
        raise (LinkExpired if e.reason == "expired" else LinkInvalid)(str(e)) from e
    subject = claims.get("sub")
    fields = (claims.get(k) for k in ("org", "hint", "ret", "cst", "cc", "jti"))
    org, hint, ret, cst, cc, nonce = fields
    texts = (subject, org, hint, ret, cst, cc, nonce)
    if not all(isinstance(v, str) for v in texts) or not str(subject).startswith("sa:"):
        raise LinkInvalid("not a consent link")
    expires_at = datetime.fromtimestamp(claims["exp"], UTC)
    if expires_at <= now:
        raise LinkExpired("the consent link has expired")
    return LinkState(
        org=str(org),
        bot=str(subject).removeprefix("sa:"),
        hint=str(hint),
        return_url=str(ret),
        client_state=str(cst),
        code_challenge=str(cc),
        nonce=str(nonce),
        expires_at=expires_at,
    )


def _code(consent: Consent, state: LinkState, now: datetime) -> str:
    """The authorization code an approval answers: the bot redeems it, with the PKCE
    verifier, at the token endpoint once, within `CODE_TTL_S`."""
    claims = {
        "sub": consent.person,
        "act": machines.subject(consent.bot),
        "org": consent.org,
        "cid": consent.consent_id,
        "ret": state.return_url,
        "cc": state.code_challenge,
        "jti": secrets.token_hex(16),
    }
    return sign_artifact(
        claims, audience=_audience("code"), ttl_s=CODE_TTL_S, issued_at=int(now.timestamp())
    )


def redirect(state: LinkState, params: dict[str, str]) -> str:
    """The bot's return URL with `params` and the bot's own state."""
    query = {**params, **({"state": state.client_state} if state.client_state else {})}
    sep = "&" if "?" in state.return_url else "?"
    return f"{state.return_url}{sep}{urlencode(query)}"


# ---- who approves, what they are shown, and the approval -----------------------------------


async def hint_matches(org: str, person: str, *, hint: str, verified_email: str = "") -> bool:
    """Whether `person` is who the link was made for: the hint, in lower case, is the
    sign-in's verified email or one of the person's verified emails, or it names the same
    person as `person` does. ConsentUnavailable when the directory cannot be read."""
    wanted = hint.strip().lower()
    if not wanted:
        return False
    if verified_email and wanted == verified_email.strip().lower():
        return True
    with _unavailable("read who you are"):
        reader = await reader_identity.resolve_reader(org, person)
        if reader is not None and wanted in reader.emails:
            return True
        named = await aliases.canonical_subject(org, hint.strip())
        return named == await aliases.canonical_subject(org, person)


async def consented_bot(org: str, bot: str) -> machines.Machine:
    """The active bot of `org` registered with `delegation: consented`. BotNotConsented
    otherwise; ConsentUnavailable when its row cannot be read."""
    with _unavailable("read the bot"):
        m = await machines.get(bot)
    if m is None or m["org"] != org or bot_flags.from_row(m).delegation != "consented":
        raise BotNotConsented(f"bot {bot!r} does not read as people")
    return m


async def returning_bot(state: LinkState) -> machines.Machine:
    """The link's bot, as `consented_bot` reads it, while it still registers the link's
    return URL: a replace may drop a URI while links naming it are out, and nothing an
    answer carries goes there. BotNotConsented otherwise."""
    m = await consented_bot(state.org, state.bot)
    if state.return_url not in m["redirect_uris"]:
        raise BotNotConsented(
            f"bot {state.bot!r} no longer sends people back to this link's return URL"
        )
    return m


async def opened_by(
    state: LinkState, *, person: str, org: str, verified_email: str, now: datetime
) -> machines.Machine:
    """Check that `person` of `org` may approve the link now, and return its bot: the link
    fresh, delegation on, the person the one it was made for, in its org, and the bot
    consented with the link's return URL still registered. Nobody else learns what the
    bot's row says."""
    if state.expires_at <= now:
        raise LinkExpired("the consent link has expired")
    if not settings.auth_delegation_enabled:
        raise DelegationDisabled("delegation is turned off in this deployment")
    if org != state.org or not await hint_matches(
        org, person, hint=state.hint, verified_email=verified_email
    ):
        raise WrongAccount("this approval link was made for another account")
    return await returning_bot(state)


async def offered(m: machines.Machine, person: AuthInfo) -> list[tuple[str, str]]:
    """What the authorization page shows and a consent records: the bot's live roles (at
    most viewer for a read-only bot), in its ceiling's order, on the namespaces the person's
    org-wide view reaches. A restricted namespace the person holds no direct grant on, or a
    collection they may not read, is left out, named and counted nowhere. The view reads the
    bound caller: bind `person` first. ConsentUnavailable when the view cannot be told."""
    with _unavailable("read the bot's namespaces"):
        roles, view = await asyncio.gather(
            machines.live_roles(m), org_view.org_wide_view(person, m["org"])
        )
    if view is None:
        raise ConsentUnavailable("Loom could not tell what you may read; retry", retryable=True)
    read_only = bot_flags.from_row(m).read_only
    return [
        (ns, "viewer" if read_only else role)
        for ns, role in roles
        if org_view.admits_org_wide(ns, view)
    ]


async def _spend(state: LinkState) -> bool:
    """Spend the link's nonce; False when it was spent already."""
    from server.auth import claims
    from server.auth.oauth import store

    until = int(state.expires_at.timestamp()) + _SPENT_GRACE_S
    try:
        return await store.use_once(f"delegation-link:{state.nonce}", until)
    except claims.Busy as e:
        raise ConsentUnavailable("Loom could not spend the link now", retryable=True) from e


async def approve(
    state: LinkState,
    *,
    person: str,
    org: str,
    verified_email: str,
    shown: Callable[[machines.Machine], Awaitable[list[str]]],
) -> tuple[Consent, str]:
    """The one approval, for the page and `delegation.grant` alike: `opened_by`'s checks,
    then `shown(bot)`, the namespaces the person was shown (`offered`, never empty), the
    link's nonce spent once, the consent on exactly those, and the redirect to the bot with
    a code and its state. A failure after the nonce is spent needs a new link."""
    now = datetime.now(UTC)
    m = await opened_by(state, person=person, org=org, verified_email=verified_email, now=now)
    namespaces = await shown(m)
    if not await _spend(state):
        raise LinkSpent("this approval link was used already")
    consent = await grant(
        org,
        state.bot,
        person,
        namespaces=namespaces,
        audiences=[],
        days=settings.auth_delegation_max_days,
        by=person,
    )
    return consent, redirect(state, {"code": _code(consent, state, now)})
