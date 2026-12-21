"""The code plane's rows of a person a person erasure strips: the change history, review
comments and synced issues and changes their code-host login authored, and the decision
reads of those changes. Each row keeps its key, files and merge commit and loses its text.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence

from server.core.ch import sequential_reads
from server.core.repo_base import _CHClient, _default_client
from server.erasure.store.mutations import delete_counted
from server.erasure.store.steps_principals import NEW_VERSION, rewrite_live_rows

_SCOPE = "org = {org:String} AND namespace IN {ns:Array(String)}"
_AUTHORED = f"{_SCOPE} AND lowerUTF8(author) IN {{logins:Array(String)}}"
_ONE = "org = {org:String} AND namespace = {one:String}"
_MINE = f"{_ONE} AND lowerUTF8(author) IN {{logins:Array(String)}}"
_READS = "loom.code_pr_decision_reads"
CHANGES_PAGE = 1_000  # not a setting: change numbers one read lists and one statement binds
# The tables whose rows name their author, as `lineage` reads them.
AUTHOR_TABLES = ("loom.code_gh_items", "loom.code_pr_history", "loom.code_pr_reviews")
# Each table of `census.CODE_AUTHOR_TABLES` and the columns that hold a text of the row's
# author: a change's title, description excerpt and the words indexed from them, a review
# comment's body, an issue's title, and a decision read's copy of the change's text.
TEXT_COLUMNS: dict[str, tuple[str, ...]] = {
    "loom.code_gh_items": ("title",),
    "loom.code_pr_decision_reads": ("title", "body", "block_claims"),
    "loom.code_pr_history": ("title", "body_excerpt", "lexemes"),
    "loom.code_pr_reviews": ("body",),
}
# Each table's rows of the person: by `author`, or for a decision read by the change it
# read, whose history row names the author. Every version, tombstoned ones included.
CODE_ROWS: dict[str, str] = {
    "loom.code_gh_items": _AUTHORED,
    "loom.code_pr_decision_reads": (
        f"{_SCOPE} AND (namespace, pr_number) IN "
        f"(SELECT namespace, pr_number FROM loom.code_pr_history WHERE {_AUTHORED})"
    ),
    "loom.code_pr_history": _AUTHORED,
    "loom.code_pr_reviews": _AUTHORED,
}


# A text column's empty value, where it is not ''.
_EMPTY = {"block_claims": "[]"}


def holding_text(table: str) -> str:
    """The predicate of a row of `table` that still holds some text."""
    return " OR ".join(f"notEmpty({c})" for c in TEXT_COLUMNS[table])


async def logins_of(
    org: str,
    namespaces: Sequence[str],
    uid_hashes: Collection[str],
    *,
    prefix: str,
    ch: _CHClient | None = None,
) -> list[str]:
    """The authors of `namespaces`' code rows whose upstream id hashes to one of
    `uid_hashes`, lower-cased and sorted: `prefix` is what precedes a login in the hashed
    string (`person_hash.hash_prefix(org, "uid")` and the code host's kind). A stored scope
    keeps hashes only, so the logins are found again from the rows that name them."""
    if not uid_hashes or not namespaces:
        return []
    legs = " UNION DISTINCT ".join(
        f"SELECT DISTINCT author FROM {t} WHERE {_SCOPE}" for t in AUTHOR_TABLES
    )
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT lowerUTF8(author) AS login FROM ({legs})"
        " WHERE lower(hex(SHA256(concat({p:String}, trimBoth(author))))) IN {uids:Array(String)}"
        " ORDER BY login",
        {"org": org, "ns": list(namespaces), "p": prefix, "uids": sorted(uid_hashes)},
    )
    return [str(r["login"]) for r in rows]


async def strip_text_rows(
    org: str,
    ns: str,
    logins: Collection[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Each of the person's rows in `ns` that holds text written again under a newer
    version with its text columns empty and every other column kept, then every version
    that still holds text deleted, so no older version keeps the text until a merge. A
    decision read is selected by the numbers of the changes `logins` authored, read first
    CHANGES_PAGE at a time: no delete reads another table, and no statement binds more
    numbers than one page. Run again, it finds nothing left. The rows written."""
    if not logins:
        return 0
    client = ch or _default_client()
    params: dict[str, object] = {"org": org, "one": ns, "logins": sorted(logins)}
    written = 0
    for table in AUTHOR_TABLES:
        written += await _strip(client, table, _MINE, params)
    after = 0
    while prs := await authored_changes(
        org, ns, logins, after=after, limit=CHANGES_PAGE, ch=client
    ):
        chosen = f"{_ONE} AND pr_number IN {{prs:Array(UInt32)}}"
        written += await _strip(client, _READS, chosen, {**params, "prs": prs})
        if len(prs) < CHANGES_PAGE:
            break
        after = prs[-1]
    return written


async def _strip(client: _CHClient, table: str, chosen: str, params: dict[str, object]) -> int:
    """The rows of `table` that `chosen` selects and that hold text: a new version with
    the text columns empty, then every version still holding text deleted."""
    where = f"{chosen} AND ({holding_text(table)})"
    blank = ", ".join(f"{_EMPTY.get(c, repr(''))} AS {c}" for c in TEXT_COLUMNS[table])
    written = await rewrite_live_rows(
        table, where, f"{blank}, {NEW_VERSION} AS version", dict(params), client
    )
    await delete_counted(client, table, where, dict(params))
    return written


async def count_code_rows(
    org: str,
    namespaces: Sequence[str],
    logins: Collection[str],
    *,
    ch: _CHClient | None = None,
) -> dict[str, int]:
    """The person's rows left holding text in each code table of `namespaces`, by their
    code-host `logins` (lower-cased): one count per table, every version and tombstoned
    rows too, with sequential consistency as every census count. No statement without a
    login or a namespace."""
    if not logins or not namespaces:
        return {}
    params = {"org": org, "ns": list(namespaces), "logins": sorted(logins)}
    out: dict[str, int] = {}
    with sequential_reads():
        for table, where in CODE_ROWS.items():
            row = await (ch or _default_client()).query_one(
                f"SELECT count() AS n FROM {table} WHERE ({where}) AND ({holding_text(table)})",
                params=params,
            )
            out[table] = int((row or {}).get("n") or 0)
    return out


async def authored_changes(
    org: str,
    ns: str,
    logins: Collection[str],
    *,
    after: int,
    limit: int,
    ch: _CHClient | None = None,
) -> list[int]:
    """The numbers of the changes `logins` authored in `ns`'s history, above `after`, at
    most `limit`: the changes whose read-back decisions an erasure purges."""
    if not logins:
        return []
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT pr_number FROM loom.code_pr_history WHERE {_MINE}"
        " AND pr_number > {after:UInt32}"
        " ORDER BY pr_number LIMIT {lim:UInt32}",
        {"org": org, "one": ns, "logins": sorted(logins), "after": after, "lim": limit},
    )
    return [int(r["pr_number"]) for r in rows]


__all__ = [
    "AUTHOR_TABLES",
    "CHANGES_PAGE",
    "CODE_ROWS",
    "TEXT_COLUMNS",
    "authored_changes",
    "count_code_rows",
    "holding_text",
    "logins_of",
    "strip_text_rows",
]
