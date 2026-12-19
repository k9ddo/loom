"""The token revocations an absorb carries under the Postgres authority
(`server/cli/absorb_revocations.py`): the statements on both deployments' Postgres."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from server.cli import absorb_revocations
from server.cli.absorb_revocations import Row

_COLUMNS = "kind, key, issued_before, expires_at, revoked_at, reason, revoked_by, version"
# One statement for every row, so the absorb's transaction holds the revocation counter
# (`pg_revocation.NEXT_SEQ`) for one write: it takes a seq for each row, which the delta
# reads of this deployment's processes follow. A key held here already keeps its reason and
# revoker and takes both revocations (`absorb_revocations.union`); a lapsed row here is
# replaced whole, so its outright or later cutoff does not come back.
_CARRY = (
    "WITH s AS (INSERT INTO loom.revocation_seq AS c (seq) VALUES ($10) "
    "ON CONFLICT (one) DO UPDATE SET seq = c.seq + $10 RETURNING c.seq) "
    "INSERT INTO loom.revoked_tokens AS r "
    "(kind, key, revoked_at, expires_at, reason, revoked_by, issued_before, version, folded, seq) "
    "SELECT u.kind, u.key, u.revoked_at, u.expires_at, u.reason, u.revoked_by, "
    "u.issued_before, u.version, u.folded, (SELECT seq FROM s) - $10 + u.n FROM unnest("
    "$1::text[], $2::text[], $3::timestamptz[], $4::timestamptz[], $5::text[], $6::text[], "
    "$7::timestamptz[], $8::bigint[], $9::text[]) WITH ORDINALITY AS u(kind, key, revoked_at, "
    "expires_at, reason, revoked_by, issued_before, version, folded, n) "
    "ON CONFLICT (kind, key) DO UPDATE SET "
    "issued_before = CASE WHEN r.expires_at <= clock_timestamp() THEN EXCLUDED.issued_before "
    "WHEN r.issued_before IS NULL OR EXCLUDED.issued_before IS NULL THEN NULL "
    "ELSE GREATEST(r.issued_before, EXCLUDED.issued_before) END, "
    "expires_at = CASE WHEN r.expires_at <= clock_timestamp() THEN EXCLUDED.expires_at "
    "ELSE GREATEST(r.expires_at, EXCLUDED.expires_at) END, "
    "revoked_at = CASE WHEN r.expires_at <= clock_timestamp() THEN EXCLUDED.revoked_at "
    "ELSE r.revoked_at END, "
    "reason = CASE WHEN r.expires_at <= clock_timestamp() THEN EXCLUDED.reason "
    "ELSE r.reason END, "
    "revoked_by = CASE WHEN r.expires_at <= clock_timestamp() THEN EXCLUDED.revoked_by "
    "ELSE r.revoked_by END, "
    "version = GREATEST(EXCLUDED.version, r.version + 1), seq = EXCLUDED.seq"
)


async def rows(conn: Any) -> list[Row]:
    """The unexpired revocations a Postgres holds, each key, reason and revoker unescaped."""
    from server.auth import pg_revocation
    from server.core import pg

    stored = await conn.fetch(
        f"SELECT {_COLUMNS} FROM loom.revoked_tokens WHERE expires_at > clock_timestamp()"
    )
    return [
        Row(
            pg_revocation.joined(r["kind"], r["key"]),
            r["issued_before"],
            r["expires_at"],
            r["revoked_at"],
            pg.unescape_text(r["reason"]),
            pg.unescape_text(r["revoked_by"]),
            int(r["version"]),
        )
        for r in stored
    ]


async def bots(src: Any, orgs: Sequence[str], held: Sequence[str]) -> list[str]:
    """The source bots the Postgres copy carries (`consolidate_pg.where`); `held`: the names
    other orgs' bots hold here."""
    from server.cli import consolidate_pg as cp
    from server.cli.consolidate_ch import BOTS

    names = await src.fetch(
        f"SELECT name FROM loom.{BOTS} WHERE {cp.where(BOTS)}", list(orgs), list(held)
    )
    return [str(r["name"]) for r in names]


async def carry(src: Any, dst: Any, orgs: Sequence[str], held: Sequence[str]) -> int:
    """Copy the source's revocations of the orgs and their bots into this Postgres, in the
    caller's transaction. How many."""
    from server.auth import pg_revocation
    from server.core import pg

    found = absorb_revocations.carried(await rows(src), orgs, await bots(src, orgs, held))
    if not found:
        return 0
    keys = [pg_revocation.split(r.key) for r in found]
    await dst.execute(
        _CARRY,
        [kind for kind, _ in keys],
        [key for _, key in keys],
        [r.revoked_at for r in found],
        [r.expires_at for r in found],
        [pg.escape_text(r.reason) for r in found],
        [pg.escape_text(r.revoked_by) for r in found],
        [r.issued_before for r in found],
        [r.version for r in found],
        [pg_revocation.folded(r.key) for r in found],
        len(found),
    )
    return len(found)


async def refusal(src: Any, dst: Any, orgs: Sequence[str], held: Sequence[str]) -> str | None:
    """`absorb_revocations.refusal` over the two Postgres."""
    carried = await bots(src, orgs, held)
    return absorb_revocations.refusal(await rows(src), orgs, carried, await rows(dst))
