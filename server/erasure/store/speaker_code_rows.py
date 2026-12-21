"""The code plane's rows of a person a person erasure counts: the change history, review
comments and synced issues and changes their code-host login authored, and the decision
reads of those changes."""

from __future__ import annotations

from collections.abc import Sequence

from server.core.ch import sequential_reads
from server.core.repo_base import _CHClient, _default_client

_SCOPE = "org = {org:String} AND namespace IN {ns:Array(String)}"
_AUTHORED = f"{_SCOPE} AND lowerUTF8(author) IN {{logins:Array(String)}}"
# Each code table that names a change's author (`census.CODE_AUTHOR_TABLES` takes its
# names from here) and its rows of the person: by `author`, or for a decision read by the
# change it read, whose history row names the author, as a person preview lists them
# (`pr_history.rows_by_author`). A change's `assignees` name logins but hold none of their
# words, which is what a person erasure removes, so a row that only assigns the person is
# not counted.
CODE_ROWS: dict[str, str] = {
    "loom.code_gh_items": _AUTHORED,
    "loom.code_pr_decision_reads": (
        f"{_SCOPE} AND (namespace, pr_number) IN "
        f"(SELECT namespace, pr_number FROM loom.code_pr_history WHERE {_AUTHORED})"
    ),
    "loom.code_pr_history": _AUTHORED,
    "loom.code_pr_reviews": _AUTHORED,
}


async def count_code_rows(
    org: str,
    namespaces: Sequence[str],
    logins: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> dict[str, int]:
    """The person's rows left in each code table of `namespaces`, by their code-host
    `logins` (lower-cased): one count per table, tombstoned rows too, with sequential
    consistency as every census count. No statement without a login or a namespace."""
    if not logins or not namespaces:
        return {}
    params = {"org": org, "ns": list(namespaces), "logins": list(logins)}
    out: dict[str, int] = {}
    with sequential_reads():
        for table, where in CODE_ROWS.items():
            row = await (ch or _default_client()).query_one(
                f"SELECT count() AS n FROM {table} WHERE {where}", params=params
            )
            out[table] = int((row or {}).get("n") or 0)
    return out
