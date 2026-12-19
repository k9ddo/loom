"""The token revocations an absorb carries
(docs/architecture/deployment-moves.md#absorbing-an-installation).

`loom.revoked_tokens` has no org column: a revocation spans its deployment. The source's own
listing tells which org a key names (`revocation.key_org`: an end user's `<org>/user:<id>`
under its own key, an operator cutoff's or SCIM's, an org admin removal, an org SCIM
deactivation) and which bot (`revocation.key_bot`). The last pass copies the unexpired rows
that name an absorbed org or a bot the absorb carries before the identity tables, so nobody
the source revoked reaches the orgs here. Of the rest:

- a cutoff that names neither ends the tokens issued before it, which the source minted
  with its signing keys, and those keys stay behind, so none of them verifies here;
- an `sa:` subject of no bot the absorb carries is a token the source minted, or a bot this
  deployment keeps under that name for another org;
- a token id of `jwt.new_jti`'s form is copied: it is random, so it revokes nothing else
  here, and an org's own issuer may mint ids of that form;
- any other outright revocation (a person's subject, another issuer's token id) refuses the
  absorb until this deployment revokes the same subject outright (`refusal`). The person
  would sign in here again, and a copy would revoke the subject in every org of this
  deployment, which is its operator's decision.

Each side reads its own authority: ClickHouse's table with ClickHouse alone, Postgres's
under the Postgres authority (`absorb_revocations_pg`), where the copy is part of the
absorb's Postgres transaction.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from server.auth import revocation
from server.cli import move_ch

# `jwt.new_jti`'s token ids: 128 random bits as 32 hex characters.
TOKEN_ID = re.compile(r"[0-9a-f]{32}")
_CH_COLUMNS = (
    "jti",
    "issued_before",
    "expires_at",
    "revoked_at",
    "reason",
    "revoked_by",
    "version",
)
# The `Row` field behind each ClickHouse column.
_FIELDS = ("key", *_CH_COLUMNS[1:])


@dataclass(frozen=True)
class Row:
    """A stored revocation, its times as its store returns them."""

    key: str  # the revocation key, its prefix joined back
    issued_before: datetime | None  # None revokes outright
    expires_at: datetime
    revoked_at: datetime
    reason: str
    revoked_by: str
    version: int


_ORG_ADMIN = revocation.CUTOFF_PREFIX + revocation.ORG_ADMIN_PREFIX


def verdict(row: Row, orgs: Collection[str], bots: Collection[str]) -> bool | None:
    """True when the absorb copies `row`, False when it stays behind, None when it revokes
    outright a subject that names no org, which this deployment must revoke too
    (`refusal`). `bots`: the names of the bots the absorb carries."""
    if row.key.startswith(_ORG_ADMIN):
        # An org name from before the DNS-label rule may hold `/`, so the key names every
        # org it starts with (`revocation.ORG_ADMIN_PREFIX`): carried for too many, never
        # too few.
        body = row.key.removeprefix(_ORG_ADMIN)
        return any(body.startswith(org + "/") for org in orgs)
    org = revocation.key_org(row.key)
    if org != "":
        return org in orgs
    if bot := revocation.key_bot(row.key):
        return bot in {b.lower() for b in bots}
    if row.issued_before is not None:
        return False
    return True if TOKEN_ID.fullmatch(row.key) else None


def subject(key: str) -> str:
    """The subject an outright revocation names on its own key or SCIM's, lower-cased as the
    readers fold one."""
    return key.removeprefix(revocation.SCIM_PREFIX).lower()


def refusal(
    rows: Sequence[Row], orgs: Collection[str], bots: Collection[str], here: Sequence[Row]
) -> str | None:
    """Why the absorb cannot go on while the source revokes outright a subject that names no
    org and this deployment does not revoke it outright (`here`: its unexpired rows)."""
    held = {subject(r.key) for r in here if r.issued_before is None}
    owed = sorted({subject(r.key) for r in rows if verdict(r, orgs, bots) is None} - held)
    if not owed:
        return None
    return (
        f"the source revokes {len(owed)} subject(s) outright that name no org ("
        + ", ".join(repr(s) for s in owed[:5])
        + "), and a revocation spans its deployment, so this one would admit them: revoke "
        "each here first (`loom revoke-token --subject <subject>`), which revokes it in "
        "every org of this deployment, or wait until the source's revocation lapses"
    )


def union(theirs: Row, ours: Row | None) -> Row:
    """One key's revocation from the source over this deployment's own: outright when
    either is, else the later cutoff, and the later expiry, under a version past both and
    this deployment's reason and revoker; `ours` itself when it covers the source's."""
    if ours is None:
        return theirs
    cutoffs = (theirs.issued_before, ours.issued_before)
    cutoff = None if None in cutoffs else max(c for c in cutoffs if c is not None)
    expires = max(theirs.expires_at, ours.expires_at)
    if (cutoff, expires) == (ours.issued_before, ours.expires_at):
        return ours
    return replace(
        ours,
        issued_before=cutoff,
        expires_at=expires,
        version=max(theirs.version, ours.version + 1),
    )


# -- ClickHouse alone ----------------------------------------------------------------------


def ch_rows(client: Any, database: str, keys: Sequence[str] | None = None) -> list[Row]:
    """The unexpired revocations a ClickHouse holds, of `keys` alone when given."""
    where = "expires_at > now64(3)" + ("" if keys is None else " AND jti IN {keys:Array(String)}")
    result = client.query(
        f"SELECT {', '.join(_CH_COLUMNS)} FROM {move_ch.quoted(database)}.revoked_tokens FINAL "
        f"WHERE {where}",
        parameters={} if keys is None else {"keys": list(keys)},
    )
    return [Row(*r) for r in result.result_rows]


def ch_bots(src: Any, source_db: str, dst: Any, target_db: str, orgs: Sequence[str]) -> list[str]:
    """The source bots the ClickHouse copy carries (`consolidate_ch.bot_filter`)."""
    from server.cli import consolidate_ch as cc

    held = cc.held_bots(dst, target_db, orgs)
    rows = src.query(
        f"SELECT name FROM {move_ch.quoted(source_db)}.{cc.BOTS} FINAL "
        "WHERE org IN {orgs:Array(String)} AND platform_admin = 0",
        parameters={"orgs": list(orgs)},
    ).result_rows
    return [str(r[0]) for r in rows if r[0] not in held]


def carry_ch(src: Any, source_db: str, dst: Any, target_db: str, orgs: Sequence[str]) -> int:
    """Copy the source's revocations of the orgs and their bots into this ClickHouse, each
    over this deployment's revocation of its key (`union`); a key this deployment holds as
    the union keeps it is not written, so a later pass writes only what changed. How many
    this deployment holds."""
    bots = ch_bots(src, source_db, dst, target_db, orgs)
    rows = [r for r in ch_rows(src, source_db) if verdict(r, orgs, bots)]
    ours = {r.key: r for r in ch_rows(dst, target_db, [r.key for r in rows])} if rows else {}
    changed = [m for r in rows if (m := union(r, ours.get(r.key))) != ours.get(r.key)]
    if changed:
        dst.insert(
            f"{target_db}.revoked_tokens",
            [[getattr(m, c) for c in _FIELDS] for m in changed],
            column_names=list(_CH_COLUMNS),
            settings={"async_insert": 0},
        )
    return len(rows)


def ch_refusal(
    src: Any, source_db: str, dst: Any, target_db: str, orgs: Sequence[str]
) -> str | None:
    """`refusal` over the two ClickHouse."""
    bots = ch_bots(src, source_db, dst, target_db, orgs)
    return refusal(ch_rows(src, source_db), orgs, bots, ch_rows(dst, target_db))
