"""The memories a person wrote under their own account, by namespace: what a user erasure
leaves, since its scope is the rows filed under the user id and a person's own writes are
filed under another one, usually `-`. A deleted (tombstoned) memory counts: its row and
its versions keep the text until an erasure deletes them.

A row is the person's when its writer (`actor`), its kind prefix stripped and lower-cased,
is one of the user's spellings (`predicates.names_user`), or when it is a token the person
made, directly or below a token of theirs, revoked or expired ones included: a person
leaving revokes every token they made before their erasure runs. Under ClickHouse-only the
tokens are read inside the statement from `loom.service_accounts`, which shares the memory's
store. Under the Postgres authority they are read from it first: the creator is matched on
the column the server lowers, and a lineage is lowered in Python, each as lowerUTF8 lowers
it, whatever the database's locale. Nothing is cached and no list is cut. A revoked token
whose name a later token took has no row there (`ORDER BY (org, name)`), and its writes are
not counted.
"""

from __future__ import annotations

from typing import Any

from server.core import pg
from server.core.pg_registry import folded_or_wide
from server.core.repo_base import _CHClient, _default_client
from server.erasure.store.exports import Shown
from server.erasure.store.predicates import PRINCIPAL_KINDS, names_user

# The `process:` actor of every token in the org made by one of the spellings, directly or
# below a token of theirs (`service_accounts._MADE_BY`, lower-cased).
_TOKENS_MADE = (
    "SELECT lowerUTF8(concat('process:', sa_subject)) FROM loom.service_accounts FINAL"
    " WHERE org = {org:String} AND (lowerUTF8(created_by) IN {spellings:Array(String)}"
    " OR arrayExists(s -> has({spellings:Array(String)}, lowerUTF8(s)), lineage))"
)
# Under the Postgres authority, the tokens a spelling (`$2`) made, on the creator the server
# lowered, or may have made below a token of theirs, whose lineage `_made_by` lowers.
_PG_TOKENS_MADE = (
    "SELECT sa_subject, created_by_folded, lineage FROM loom.service_accounts"
    " WHERE org = $1 AND (created_by_folded = ANY($2::text[])"
    " OR EXISTS (SELECT 1 FROM unnest(lineage) AS s"
    f" WHERE {folded_or_wide('s', 'ANY($2::text[])')}))"
)

# The namespaces one answer lists; one more is read to say the list is cut.
NAMESPACES_MAX = 100  # not a setting: the wire contract


async def memories_written_left(
    org: str,
    user_id: str,
    spellings: list[str],
    *,
    shown: Shown,
    ch: _CHClient | None = None,
) -> tuple[list[tuple[str, int]], bool]:
    """(namespace, memories) for each namespace `shown` shows that holds a memory the user
    (`spellings`, lower-cased) or a token they made wrote and filed under another user id,
    deleted ones included, by name, at most `NAMESPACES_MAX`; and whether more namespaces
    hold one. Under the Postgres authority its heads and token rows are read, so a write
    ClickHouse has not received is counted, and so is a write Postgres holds for a later
    admission, which commits under the writer's account once admitted."""
    if pg.enabled():
        rows = await _pg_counts(org, user_id, spellings, shown)
    else:
        ch = ch or _default_client()
        shown_sql, shown_params = shown.clause()
        rows = await ch.query_all(
            f"""
            SELECT namespace, count() AS n
            FROM loom.memory FINAL
            WHERE org = {{org:String}} AND user_id != {{uid:String}}
              AND ({names_user("actor")} OR lowerUTF8(actor) IN ({_TOKENS_MADE}))
              {shown_sql}
            GROUP BY namespace
            ORDER BY namespace
            LIMIT {{lim:UInt64}}
            """,
            params={
                "org": org,
                "uid": user_id,
                "spellings": spellings,
                "lim": NAMESPACES_MAX + 1,
                **shown_params,
            },
        )
    counts = [(str(r["namespace"]), int(r["n"])) for r in rows]
    return counts[:NAMESPACES_MAX], len(counts) > NAMESPACES_MAX


async def _pg_counts(
    org: str, user_id: str, spellings: list[str], shown: Shown
) -> list[dict[str, Any]]:
    if pg.unstorable((org, user_id)):
        return []
    held = [w for w in spellings if not pg.unstorable(w)]
    tokens = await _pg_tokens_made(org, held)
    shown_sql, shown_args = shown.pg_clause(6)
    heads = _pg_keys_written("loom.memory_current", "row->>'actor'")
    held_writes = _pg_keys_written("loom.memory_held_writes", "actor")
    # UNION: a key held beside its head, or held more than once, is one memory.
    return [
        dict(r)
        for r in await pg.fetch(
            f"SELECT namespace, count(*) AS n FROM ({heads}{shown_sql} "
            f"UNION {held_writes} AND verdict = 'held'{shown_sql}) AS w "
            "GROUP BY namespace ORDER BY namespace LIMIT $4",
            org,
            user_id,
            held,
            NAMESPACES_MAX + 1,
            tokens,
            *shown_args,
        )
    ]


def _pg_keys_written(table: str, actor: str) -> str:
    """The keys of `table` filed under another user id whose writer, `actor`, is the
    person or a token they made (`$5`)."""
    return (
        f"SELECT namespace, agent, user_id, session_id, memory_key FROM {table} "
        "WHERE org = $1 AND user_id <> $2 "
        f"AND (lower(regexp_replace({actor}, '{PRINCIPAL_KINDS}', '')) = ANY($3) "
        f"OR lower({actor}) IN "
        "(SELECT lower('process:' || s) FROM unnest($5::text[]) AS s))"
    )


async def _pg_tokens_made(org: str, spellings: list[str]) -> list[str]:
    """The subjects of the tokens of `org` that one of `spellings` (lower-cased) made,
    directly or below a token of theirs, revoked or expired ones too."""
    if not spellings:
        return []
    rows = await pg.fetch(_PG_TOKENS_MADE, org, spellings)
    wanted = set(spellings)
    return [str(r["sa_subject"]) for r in rows if _made_by(r, wanted)]


def _made_by(row: Any, wanted: set[str]) -> bool:
    """Whether one of `wanted` made the token `row`, directly or below a token of theirs."""
    if row["created_by_folded"] in wanted:
        return True
    return any(s.lower() in wanted for s in row["lineage"])
