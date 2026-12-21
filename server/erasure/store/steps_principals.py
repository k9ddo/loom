"""A user erasure's identity steps in the store: the groups that list the user,
the grant rows naming them, the collections they created, their personal
collection's directory row (their live grants are revoked first, through
`server.identity.app.grants.revoke_subject`) and their email aliases.

The user is the principal `user:<user_id>` (server/auth/gateway.py). The group,
tree and directory steps rewrite the rows they change with a newer version,
`INSERT ... SELECT * REPLACE` from an inner FINAL read, so every column they do
not change is carried, and the saga holds the claim an online writer of the same
rows holds; it moves the groups watermark after a group change. The grant rows,
already revoked under each grant's claim, are deleted
(server/erasure/app/saga_steps.py).

Under the Postgres authority the grants, the groups, the directory, the tree and the
aliases are heads, which the steps of `server.erasure.store.steps_pg` erase: these steps
change only the rows the heads' copies left frozen in ClickHouse, which a copy run again
after a Postgres restore reads.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from server.core import pg, pg_registry
from server.core.ch import query_tag
from server.core.ch_params import chunks, chunks_multi, pair_widths
from server.core.repo_base import _CHClient, _default_client

# Newer than the row it replaces whatever the server's clock says: the writers
# version from the app's clock, which may run ahead.
NEW_VERSION = "greatest(version + 1, toUInt64(toUnixTimestamp64Nano(now64(9))))"
# The tag of the alias step's statements: under the Postgres authority the only statements
# on the ClickHouse `loom.person_aliases` besides its copy's and org deletion's.
ALIASES_TAG = "erasure.person_aliases.delete"


async def rewrite_live_rows(
    table: str, where: str, replace: str, params: dict[str, Any], ch: _CHClient
) -> int:
    """Rewrite the live rows of `table` matching `where` with `replace`, which
    makes them stop matching; returns how many there were. A rewrite whose
    rows still match afterwards did not land: the step fails, and the saga
    runs it again."""
    from server.core.ch import own_write_reads

    count = f"SELECT count() AS n FROM {table} FINAL WHERE {where}"
    with own_write_reads():
        n = int(((await ch.query_one(count, params=params)) or {}).get("n") or 0)
    if not n:
        return 0
    await ch.execute(
        f"INSERT INTO {table} SELECT * REPLACE ({replace}) "
        f"FROM (SELECT * FROM {table} FINAL WHERE {where})",
        params=params,
    )
    with own_write_reads():
        left = int(((await ch.query_one(count, params=params)) or {}).get("n") or 0)
    if left:
        raise RuntimeError(f"{table}: {left} of {n} rows still match after their rewrite")
    return n


async def opt_out_lists(org: str, *, ch: _CHClient | None = None) -> dict[str, str]:
    """{namespace: its stored attribution opt-out list} of the org's namespaces that hold
    one, read from the registry under either authority."""
    if pg.enabled():
        rows = await pg_registry.select(
            ("namespace", "attribution_opt_out"),
            "org = $1 AND attribution_opt_out <> ALL($2::text[])",
            org,
            ["", "[]"],
        )
    else:
        rows = await (ch or _default_client()).query_all(
            "SELECT namespace, attribution_opt_out FROM loom.namespaces FINAL "
            "WHERE org = {org:String} AND attribution_opt_out NOT IN ('', '[]')",
            params={"org": org},
        )
    return {str(r["namespace"]): str(r["attribution_opt_out"] or "") for r in rows}


async def namespace_row(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """The registry row of (org, namespace), every column; None for no row."""
    if pg.enabled():
        return await pg_registry.row(org, namespace)
    row = await (ch or _default_client()).query_one(
        "SELECT * FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} LIMIT 1",
        params={"org": org, "ns": namespace},
    )
    return dict(row) if row else None


async def groups_of_user(org: str, user_id: str, *, ch: _CHClient | None = None) -> list[str]:
    """The live groups that list the user."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        "SELECT group_id FROM loom.principal_groups FINAL"
        " WHERE org = {org:String} AND has(members, {p:String}) AND NOT deleted",
        params={"org": org, "p": "user:" + user_id},
    )
    return [str(r["group_id"]) for r in rows]


async def remove_from_group(
    org: str, group_id: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    """Take the user out of one group."""
    return await rewrite_live_rows(
        "loom.principal_groups",
        "org = {org:String} AND group_id = {g:String} AND has(members, {p:String}) AND NOT deleted",
        "arrayFilter(m -> m != {p:String}, members) AS members, "
        f"now64(3) AS updated_at, {NEW_VERSION} AS version",
        {"org": org, "g": group_id, "p": "user:" + user_id},
        ch or _default_client(),
    )


async def retire_personal_collection_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    """Take the user's personal collection out of the directory, and the
    user's id off its row. Its documents were the user's own: the document
    steps erased them."""
    from server.core.principals import personal_name

    ch = ch or _default_client()
    return await rewrite_live_rows(
        "loom.namespaces",
        "org = {org:String} AND namespace = {ns:String} AND active",
        # `updated_at` is the directory's version: newer than the row's own.
        "false AS active, '' AS owner_email, '' AS description, '' AS title, "
        "greatest(updated_at + 1, toDateTime(now())) AS updated_at",
        {"org": org, "ns": personal_name(org, "user:" + user_id)},
        ch,
    )


async def collections_created_by(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> list[str]:
    """The collections whose tree row or directory row names the user as their
    creator (a create cut short has the first without the second)."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        "SELECT namespace FROM ("
        " SELECT namespace FROM loom.namespaces FINAL WHERE org = {org:String}"
        " AND kind = 'collection' AND owner_email = {p:String}"
        " UNION DISTINCT"
        " SELECT namespace FROM loom.collections FINAL WHERE org = {org:String}"
        " AND owner = {p:String}) ORDER BY namespace",
        params={"org": org, "p": "user:" + user_id},
    )
    return [str(r["namespace"]) for r in rows]


async def forget_collection_owner_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    """Blank the user as the creator of the collections they made: in the tree
    and in the directory. The collections and other writers' documents stay.
    Returns the rows rewritten in both."""
    ch = ch or _default_client()
    params = {"org": org, "p": "user:" + user_id}
    tree = await rewrite_live_rows(
        "loom.collections",
        "org = {org:String} AND owner = {p:String}",
        f"'' AS owner, {NEW_VERSION} AS version",
        params,
        ch,
    )
    directory = await rewrite_live_rows(
        "loom.namespaces",
        "org = {org:String} AND kind = 'collection' AND owner_email = {p:String}",
        "'' AS owner_email, greatest(updated_at + 1, toDateTime(now())) AS updated_at",
        params,
        ch,
    )
    return tree + directory


async def remove_from_frozen_groups(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    """Under Postgres, take the user out of the ClickHouse groups the head's copy left
    frozen; how many rows."""
    return await _mutate(
        "loom.principal_groups",
        "UPDATE members = arrayFilter(m -> m != {p:String}, members)",
        "has(members, {p:String})",
        org,
        user_id,
        ch,
    )


async def forget_frozen_owner(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    """Under Postgres, blank the user as a creator in the ClickHouse tree the head's copy
    left frozen; how many rows."""
    return await _mutate(
        "loom.collections", "UPDATE owner = ''", "owner = {p:String}", org, user_id, ch
    )


async def delete_grant_rows_of_user(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    """Every row naming the user (`user:<user_id>`) as a grant's subject, once
    those grants are revoked: a revoked row caps an older token's namespace
    claim, and no end-user token carries one, so it holds nothing but the
    user's id. Under Postgres, the rows the head's copy left frozen that name
    the user as subject or issuer: a copy run again after a Postgres restore
    leaves out the grants the user gave."""
    match = "subject = {p:String}"
    if pg.enabled():
        match = "(subject = {p:String} OR granted_by = {p:String})"
    return await _mutate("loom.namespace_grants", "DELETE", match, org, user_id, ch)


async def delete_person_aliases_by_user(
    org: str, spellings: Sequence[str], addresses: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every alias row, in any state, whose person is one of the user's lower-cased
    `spellings`, or whose address is one of the user's `addresses`: those the claim check
    counts as theirs (`alias_rows.addresses_of`), so another person's alias at an email the
    user typed and no provider vouched for stays. Then the user's name off every version of
    the other rows they entered as an org admin. Under the Postgres authority, the rows the
    head's copy left in ClickHouse. Returns the rows deleted and rewritten."""
    from server.erasure.store.mutations import count_then_mutate

    names = "{spellings:Array(String)}"
    changes = (
        ("DELETE", f"has({names}, person) OR has({{addresses:Array(String)}}, address)"),
        ("UPDATE entered_by = ''", f"has({names}, lowerUTF8(entered_by))"),
    )
    params = {"org": org, "spellings": list(spellings), "addresses": list(addresses)}
    changed = 0
    with query_tag(ALIASES_TAG):
        for mutation, naming in changes:
            where = f"org = {{org:String}} AND ({naming})"
            changed += await count_then_mutate(
                "loom.person_aliases",
                count_where=where,
                mutation=mutation,
                mutation_where=where,
                params=params,
                final=False,
                ch=ch,
            )
    return changed


async def _mutate(
    table: str, mutation: str, match: str, org: str, user_id: str, ch: _CHClient | None
) -> int:
    """`mutation` on the rows of `table` in `org` that `match`, with the user bound as `p`,
    after their count; how many."""
    from server.erasure.store.mutations import count_then_mutate

    where = "org = {org:String} AND " + match
    return await count_then_mutate(
        table,
        count_where=where,
        mutation=mutation,
        mutation_where=where,
        params={"org": org, "p": "user:" + user_id},
        final=False,
        ch=ch,
    )


CONSENTS = "loom.delegation_consents"
CONSENTS_TAG = "erasure.delegation_consents"
# The versions of each consent in `ids` below the newest version an erasure read of it,
# which `newest` holds in the order of `ids`.
_BELOW_NEWEST = (
    "consent_id IN {ids:Array(String)} AND version < "
    "arrayElement({newest:Array(UInt64)}, indexOf({ids:Array(String)}, consent_id))"
)


@dataclass(frozen=True)
class MatchedConsent:
    """A consent with a version an erasure's scope matches, as its newest version reads."""

    consent_id: str
    version: int  # the newest
    # The newest is not revoked, and a token minted under it may still be live.
    unended: bool
    named: bool  # the newest is in the scope too


def _consent_scope(where: str, params: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """`where` over a list of namespaces when `params` binds one (`ns_list_predicate`)."""
    from server.erasure.store.mutations import ns_list_predicate

    if isinstance(params.get("ns"), (list, tuple)):
        return ns_list_predicate(where), {**params, "ns": [str(n) for n in params["ns"]]}
    return where, params


async def matched_consents(
    org: str,
    where: str,
    params: dict[str, Any],
    *,
    token_ttl_s: int,
    ch: _CHClient | None = None,
) -> list[MatchedConsent]:
    """Every consent of `org` with a version `where` matches, as its newest version reads:
    a step ends the consent when that version is in the scope, and otherwise deletes only
    the older versions that are. A consent is unended until `token_ttl_s` past its expiry,
    the longest a token minted under it may outlive it. Read with sequential consistency:
    a consent approved a moment ago must not be deleted unrevoked."""
    from server.core.ch import decision_settings, sequential_reads

    ch = ch or _default_client()
    where, params = _consent_scope(where, params)
    with query_tag(CONSENTS_TAG), sequential_reads():
        rows = await ch.query_all(
            "SELECT consent_id, version, revoked = 0 AND expires_at + "
            "toIntervalSecond({ttl:UInt32}) > now64(3) AS unended, "
            f"({where}) AS named FROM {CONSENTS} FINAL WHERE org = {{org:String}} AND "
            f"consent_id IN (SELECT consent_id FROM {CONSENTS} WHERE org = {{org:String}} "
            f"AND {where})",
            {"org": org, "ttl": token_ttl_s, **params},
            settings=decision_settings(),
        )
    return [
        MatchedConsent(
            str(r["consent_id"]), int(r["version"]), bool(r["unended"]), bool(r["named"])
        )
        for r in rows
    ]


async def delete_consents(
    org: str, consent_ids: Collection[str], *, ch: _CHClient | None = None
) -> int:
    """Every version of the consents `consent_ids` of `org`, after their count. A scope
    can match thousands, so each statement takes a page of ids one parameter carries."""
    n = 0
    for page in chunks(sorted(consent_ids)):
        n += await _delete_consent_rows(
            "consent_id IN {ids:Array(String)}", {"org": org, "ids": page}, ch
        )
    return n


async def delete_older_versions(
    org: str,
    where: str,
    params: dict[str, Any],
    newest: Mapping[str, int],
    *,
    ch: _CHClient | None = None,
) -> int:
    """The versions `where` matches of each consent of `org` in `newest`, below the newest
    version given for it, after their count: that version is out of the scope and stays
    the consent, and so does any version written since. A page of consents per statement,
    as for `delete_consents`."""
    n = 0
    for page in chunks_multi(sorted(newest.items()), widths=pair_widths):
        n += await _delete_consent_rows(
            f"{where} AND {_BELOW_NEWEST}",
            {
                **params,
                "org": org,
                "ids": [cid for cid, _ in page],
                "newest": [v for _, v in page],
            },
            ch,
        )
    return n


async def _delete_consent_rows(match: str, params: dict[str, Any], ch: _CHClient | None) -> int:
    from server.erasure.store.mutations import count_then_mutate

    where = "org = {org:String} AND " + match
    with query_tag(CONSENTS_TAG):
        return await count_then_mutate(
            CONSENTS,
            count_where=where,
            mutation="DELETE",
            mutation_where=where,
            params=params,
            final=False,
            ch=ch,
        )
