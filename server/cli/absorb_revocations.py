"""The token revocations an absorb carries
(docs/architecture/deployment-moves.md#absorbing-an-installation).

`loom.revoked_tokens` has no org column: a revocation spans its deployment. The source's own
listing tells which org a key names (`revocation.key_org`: an end user's `<org>/user:<id>`
under its own key, an operator cutoff's or SCIM's, an org admin removal, an org SCIM
deactivation) and which bot (`revocation.key_bot`). The last pass copies the unexpired rows
that name an absorbed org or a bot the absorb carries before the identity tables, so nobody
the source revoked reaches the orgs here. Of the rest:

- a cutoff that names neither is copied: it ends only tokens issued before it, and an
  issuer both deployments trust signs tokens that verify here too;
- an `sa:` subject of no bot the absorb carries is a token the source minted, or a bot this
  deployment keeps under that name for another org, so it stays behind;
- a token id of `jwt.new_jti`'s form is copied: it is random, so it revokes nothing else
  here, and an org's own issuer may mint ids of that form. An issuer may also give a
  person a subject of that form, an undashed UUID, so a key that reads as one
  (`UUID_FORM`) and never lapses (`revocation.never_lapses`), as a person revoked for good
  does, refuses as below. The row records no kind: one random token id in eight reads as
  an undashed UUID, so a token id the source revoked for good may refuse too, and
  revoking it here settles it. Such a key revoked until a given time is copied, and the
  copy lapses then. A person's subject of that form that is no UUID (a digest, say),
  revoked for good, is copied too, and revokes the person in every org here;
- any other outright revocation (a person's subject, another issuer's token id) refuses the
  absorb until this deployment revokes the same subject outright (`refusal`). The person
  would sign in here again, and a copy would revoke the subject in every org of this
  deployment, which is its operator's decision.

A copied row that names neither an org nor a bot leaves its reason and revoker behind: this
deployment's org admins list such rows, and its revoker may be a person of an org the
absorb leaves behind.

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
from server.core import ch, ch_params, governance_journal

# `jwt.new_jti`'s token ids: 128 random bits as 32 hex characters.
TOKEN_ID = re.compile(r"[0-9a-f]{32}")
# An undashed UUID (RFC 9562): its version digit and its variant's first hex digit. An
# issuer may give a person such a subject; one random token id in eight reads as one.
UUID_FORM = re.compile(r"[0-9a-f]{12}[1-8][0-9a-f]{3}[89ab][0-9a-f]{15}")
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
    (`refusal`). `bots`: the lower-cased names of the bots the absorb carries."""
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
        return bot in bots
    if row.issued_before is not None:
        return True
    for_good = revocation.never_lapses({"expires_at": row.expires_at})
    if TOKEN_ID.fullmatch(row.key) and not (for_good and UUID_FORM.fullmatch(row.key)):
        return True
    return None


def carried(rows: Sequence[Row], orgs: Collection[str], bots: Collection[str]) -> list[Row]:
    """The rows of `rows` the absorb copies (`verdict`), one that names neither an org nor
    a bot without its reason and revoker. `bots`: the names of the bots it carries."""
    folded = {b.lower() for b in bots}
    return [
        r
        if revocation.key_org(r.key) or revocation.key_bot(r.key)
        else replace(r, reason="", revoked_by="")
        for r in rows
        if verdict(r, orgs, folded)
    ]


def subject(key: str) -> str:
    """The subject an outright revocation names on its own key or SCIM's, in the case it
    was written: the token gates match a key exactly (`revocation.is_revoked`)."""
    return key.removeprefix(revocation.SCIM_PREFIX)


def refusal(
    rows: Sequence[Row], orgs: Collection[str], bots: Collection[str], here: Sequence[Row]
) -> str | None:
    """Why the absorb cannot go on while the source revokes outright a subject that names no
    org and this deployment does not revoke it outright (`here`: its unexpired rows)."""
    held = {subject(r.key) for r in here if r.issued_before is None}
    folded = {b.lower() for b in bots}
    owed = [r for r in rows if verdict(r, orgs, folded) is None and subject(r.key) not in held]
    if not owed:
        return None
    names = sorted({subject(r.key) for r in owed})
    why = (
        f"the source revokes {len(names)} subject(s) outright that name no org ("
        + ", ".join(repr(s) for s in names)
        + "), and a revocation spans its deployment, so this one would admit them: revoke "
        "each here first, as written (`loom revoke-token --subject <subject>`), which "
        "revokes it in every org of this deployment"
    )
    if not any(revocation.never_lapses({"expires_at": r.expires_at}) for r in owed):
        why += ", or wait until the source's revocations lapse"
    if any(TOKEN_ID.fullmatch(r.key) for r in owed):  # a SCIM key is a person's
        why += (
            ". A name of 32 hex characters may be a person's subject or a token id the "
            "source revoked for good; revoking it here settles either"
        )
    return why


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


def ch_rows(client: Any, database: str) -> list[Row]:
    """The unexpired revocations a ClickHouse holds."""
    result = client.query(
        f"SELECT {', '.join(_CH_COLUMNS)} FROM {move_ch.quoted(database)}.revoked_tokens FINAL "
        "WHERE expires_at > now64(3)",
        settings=ch.decision_settings(),
    )
    return [Row(*r) for r in result.result_rows]


def _newest(client: Any, database: str, keys: Sequence[str]) -> dict[str, tuple[Row, bool]]:
    """Each of `keys` a ClickHouse holds: its newest row, lapsed or not, and whether it is
    unexpired; read in as many statements as one parameter takes (`ch_params`)."""
    found: dict[str, tuple[Row, bool]] = {}
    for part in ch_params.chunks(sorted(set(keys))):
        result = client.query(
            f"SELECT {', '.join(_CH_COLUMNS)}, expires_at > now64(3) "
            f"FROM {move_ch.quoted(database)}.revoked_tokens FINAL "
            "WHERE jti IN {keys:Array(String)}",
            parameters={"keys": part},
            settings=ch.decision_settings(),
        )
        for r in result.result_rows:
            found[str(r[0])] = (Row(*r[:-1]), bool(r[-1]))
    return found


def ch_bots(src: Any, source_db: str, orgs: Sequence[str], held: Sequence[str]) -> list[str]:
    """The source bots the ClickHouse copy carries (`consolidate_ch.bot_filter`), past the
    names other orgs' bots hold here (`held`)."""
    from server.cli import consolidate_ch as cc

    rows = src.query(
        f"SELECT name FROM {move_ch.quoted(source_db)}.{cc.BOTS} FINAL "
        "WHERE org IN {orgs:Array(String)} AND platform_admin = 0",
        parameters={"orgs": list(orgs)},
        settings=ch.decision_settings(),
    ).result_rows
    return [str(r[0]) for r in rows if r[0] not in held]


def carry_ch(
    src: Any, source_db: str, dst: Any, target_db: str, orgs: Sequence[str], held: Sequence[str]
) -> int:
    """Copy the source's revocations of the orgs and their bots into this ClickHouse, each
    over this deployment's revocation of its key (`union`); a key this deployment holds as
    the union keeps it is not written, so a later pass writes only what changed. `held` is
    the read the bot copy leaves out (`consolidate_ch.Absorb.held`), so the two carry the
    same bots. How many this deployment holds."""
    bots = ch_bots(src, source_db, orgs, held)
    rows = carried(ch_rows(src, source_db), orgs, bots)
    here = _newest(dst, target_db, [r.key for r in rows]) if rows else {}
    changed = []
    for theirs in rows:
        newest, live = here.get(theirs.key, (None, False))
        ours = newest if live else None
        merged = union(theirs, ours)
        if merged == ours:
            continue
        if newest is not None and merged.version <= newest.version:
            # A lapsed row here at a higher version would hide the copy under FINAL until
            # its TTL drops it.
            merged = replace(merged, version=newest.version + 1)
        changed.append(merged)
    if changed:
        with governance_journal.ungoverned("an absorb's copy of the source's revocations"):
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
    from server.cli import consolidate_ch as cc

    bots = ch_bots(src, source_db, orgs, cc.held_bots(dst, target_db, orgs))
    return refusal(ch_rows(src, source_db), orgs, bots, ch_rows(dst, target_db))
