"""A person's rows in the change history of an org's repositories, by the person's code-host
logins: what a person preview lists of the code plane
(docs/architecture/speaker-erasure.md#change-history-and-mirrors).

Only an entry whose history is read from the code host names its authors by login
(`speaker_match.CODE_HOST_KIND`); another entry's history is never read for a login, and a
preview says it was not searched.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from server.code.domain.event_coverage import display_repo
from server.code.domain.index.repos import configured_repos
from server.code.store.index import CodeRepo
from server.code.store.index.pr_history import CodeRow
from server.erasure.domain.speaker_match import CODE_HOST_KIND


def login_repositories(org: str) -> dict[str, str]:
    """code namespace -> its repository (`owner/name`), for each entry of `org` whose
    history names its authors by login. RegistryUnread propagates: an unread registry
    never reads as an org with no repository."""
    return {
        cfg.namespace: cfg.repo
        for cfg in configured_repos()
        if cfg.org == org and cfg.pr_source == CODE_HOST_KIND
    }


def citation_repositories(org: str) -> dict[str, str]:
    """code namespace -> its repository as a read-back decision's citation names it
    (`display_repo`), for each entry of `org` whose history names its authors by login.
    RegistryUnread propagates, as for `login_repositories`."""
    return {
        cfg.namespace: display_repo(cfg)
        for cfg in configured_repos()
        if cfg.org == org and cfg.pr_source == CODE_HOST_KIND
    }


def histories_elsewhere(org: str) -> dict[str, tuple[str, str]]:
    """code namespace -> (its repository, where its history is read from), for each entry of
    `org` whose change history is read from elsewhere than the code host: another forge's
    API (`forgejo`) or the mirror's git log (`git`). Its rows name their authors by that
    forge's accounts or by the commits' author names, which no code-host login is.
    RegistryUnread propagates, as for `login_repositories`."""
    return {
        cfg.namespace: (cfg.repo, cfg.pr_source)
        for cfg in configured_repos()
        if cfg.org == org and cfg.pr_source not in ("", CODE_HOST_KIND)
    }


async def authors_by_namespace(
    org: str,
    namespaces: Sequence[str],
    logins: Sequence[str],
    *,
    limit: int,
    where: str = "",
    params: Mapping[str, Any] | None = None,
) -> dict[str, list[str]]:
    """namespace -> each of `logins` as its rows write it, for those of `namespaces`
    (repository namespaces of `org`) whose change history holds a row by one, by name, at
    most `limit`, within the org-wide view `where` and `params` name."""
    return await CodeRepo().authors_by_namespace(
        org, namespaces, logins, limit=limit, where=where, params=params
    )


async def rows_of(
    org: str, ns: str, logins: Sequence[str], *, limit: int
) -> tuple[list[CodeRow], int]:
    """(the rows `logins` wrote in the namespace's change history, newest first, at most
    `limit`; how many more there are)."""
    return await CodeRepo().rows_by_author(org, ns, logins, limit=limit)


__all__ = [
    "authors_by_namespace",
    "citation_repositories",
    "histories_elsewhere",
    "login_repositories",
    "rows_of",
]
