"""Self-service repositories: loom.code_repos as a second source of ``RepoConfig``
beside LOOM_CODE_REPOS_JSON.

The environment variable is the operator's; this table is everyone's. A
person adds a repository (or a branch of one) from the Repositories page,
becomes its first maintainer (through a delegated token, the account that created
it does), and the ingest worker clones and indexes it.
``config_entries()`` (authorization) and ``configured_repos()`` (every other
reader) stay synchronous, so this module keeps an in-process snapshot refreshed by
``refresh_db_repos`` (boot and every ``code_repos_refresh_seconds`` on every process,
every ingest pass, every code.repos call, and at once after an add). Under the Postgres
authority each read after a process's first re-reads only the orgs whose entries changed.

A private remote's token is stored encrypted (Fernet keyed from the JWT
secret with a domain separator) and never returned over the wire.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import time
from collections.abc import Mapping, Sequence
from typing import Any

from server.code.domain.index.remote import is_path_repo, parse_remote, repo_key
from server.code.domain.index.repos import (
    WHOLE_TREE,
    RepoConfig,
    registry_repos,
    registry_unread,
    replace_registry_orgs,
    set_registry_repos,
)
from server.code.domain.index.repos import reset_for_tests as reset_snapshot_for_tests
from server.core import governance_journal, pg, readiness
from server.core.listed_names import quoted_name
from server.core.secrets_at_rest import seal, unseal
from server.observability import degradations
from server.settings import settings

logger = logging.getLogger("loom.code_index.repo_registry")

_LOADED_AT: float = -1e12
_BRANCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_./-]{0,120}$")
_NS_MAX = 63
# The length the readable part of a mirror's directory name is cut to.
# not a setting: a change renames every registry mirror, which each host then clones again.
_MIRROR_NAME_MAX = 40


def valid_repo(repo: str) -> bool:
    try:
        parse_remote(repo)
    except ValueError:
        return False
    return True


def normalize_remote(repo: str) -> tuple[str, str, str]:
    spec = parse_remote(repo)
    return spec.repo, spec.url, spec.provider


def valid_branch(branch: str) -> bool:
    b = branch or ""
    return bool(_BRANCH_RE.match(b)) and ".." not in b and not b.endswith(".lock")


def _slug(text: str) -> str:
    return re.sub(r"-+", "-", re.sub(r"[^a-z0-9]+", "-", text.lower())).strip("-")


def namespace_for(repo: str, branch: str) -> str:
    """``code-<name>`` for the repository's main line, ``code-<name>-<branch>``
    otherwise — the shape the operator's entries already use
    (code-clickhouse, code-clickhouse-26-8)."""
    name = _slug(repo.rsplit("/", 1)[-1])
    ns = f"code-{name}" if branch in ("master", "main") else f"code-{name}-{_slug(branch)}"
    return ns[:_NS_MAX].rstrip("-")


def _named(readable: str, *identity: str) -> str:
    """`<readable>_<digest>`, the digest the first 32 hex characters of sha256 over the
    JSON list of `identity`. The digest decides the name; `readable` is for the person
    who lists the directory. A namespace and a slug of a repository's name hold no
    underscore, so neither `checkout-<namespace>` nor the slugs of a name spell it."""
    digest = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
    return f"{readable}_{digest[:32]}"


def git_dir_for(org: str, repo: str, git_remote: str) -> str:
    """One bare mirror per org and repository, shared by the repository's branches in
    that org: `<name>_<digest>.git`, the digest over the org and `repo_key` of the name
    and the remote the entry is fetched from, the name the key's last path part."""
    key = repo_key(repo, git_remote)
    name = _slug(key.rsplit("/", 1)[-1])[:_MIRROR_NAME_MAX].rstrip("-") or "repo"
    return os.path.join(settings.code_repos_root, f"{_named(name, org, key)}.git")


def _row_remote(r: Mapping[str, Any], repo: str) -> str:
    """The remote a registry row's entry is fetched from: the row's own, or the one its
    name gives for a row that holds none."""
    return str(r.get("git_remote") or remote_for(repo))


def row_git_dir(r: Mapping[str, Any]) -> str:
    """`git_dir_for` of a registry row, with the remote its entry is fetched from."""
    repo = str(r.get("repo") or "")
    return git_dir_for(str(r.get("org") or ""), repo, _row_remote(r, repo))


def checkout_dir_for(org: str, namespace: str) -> str:
    """The entry's own compiler-tier working tree, beside the mirrors, one per org and
    namespace: `checkout-<namespace>_<digest>`, the digest over the two. An entry
    without one would fall back to `code_scip_checkout_dir`, the operator entry's
    checkout, and a tier pass would check this repository out over it."""
    return os.path.join(settings.code_repos_root, _named(f"checkout-{namespace}", org, namespace))


def remote_for(repo: str) -> str:
    return parse_remote(repo).url


# --- token at rest -----------------------------------------------------------


_TOKEN_PURPOSE = "code_repos.token"


def encrypt_token(plain: str) -> str:
    return seal(_TOKEN_PURPOSE, plain)


def decrypt_token(enc: str) -> str:
    return unseal(_TOKEN_PURPOSE, enc)


# --- snapshot ---------------------------------------------------------------


def _strings(raw: Any) -> tuple[str, ...]:
    return tuple(str(p) for p in (raw or ()) if str(p))


def _indexing(r: dict[str, Any]) -> dict[str, Any]:
    """The fields of a row that decide how its namespace is indexed beyond its prefixes,
    `exclude` and the compiler tier (migrations 235 and 236): what it embeds, its further
    tiers and what it takes in, as `RepoConfig` keywords. A column that reads NULL, or is
    absent from a row an earlier build wrote, leaves the field at the default a row has
    always had."""
    out: dict[str, Any] = {
        "embed_exclude": _strings(r.get("embed_exclude")),
        "forge": str(r.get("forge") or ""),
        "depends_on": _strings(r.get("depends_on")),
        "scip_extra_producers": _strings(r.get("scip_extra_producers")),
        "scip_ts_projects": _strings(r.get("scip_ts_projects")),
        "include_contrib": bool(r.get("include_contrib")),
        "include_contrib_paths": _strings(r.get("include_contrib_paths")),
    }
    if r.get("ignore_file") is not None:
        out["ignore_file"] = str(r["ignore_file"])
    return out


def indexing_columns(cfg: RepoConfig) -> dict[str, Any]:
    """`cfg`'s indexing fields as row columns, the inverse of `_indexing`: every one is
    written, so the row says how the entry indexes and no later default moves it."""
    return {
        "embed_exclude": list(cfg.embed_exclude),
        "forge": cfg.forge,
        "depends_on": list(cfg.depends_on),
        "scip_extra_producers": list(cfg.scip_extra_producers),
        "scip_ts_projects": list(cfg.scip_ts_projects),
        "include_contrib": int(cfg.include_contrib),
        "include_contrib_paths": list(cfg.include_contrib_paths),
        "ignore_file": cfg.ignore_file,
    }


def row_to_config(r: dict[str, Any]) -> RepoConfig:
    classification = str(r.get("classification") or "standard")
    restricted = classification == "restricted"
    policy = str(r.get("join_policy") or ("approval" if restricted else "open"))
    org = str(r.get("org") or "")
    repo = str(r.get("repo") or "")
    namespace = str(r.get("namespace") or "")
    return RepoConfig(
        org=org,
        namespace=namespace,
        repo=repo,
        git_dir=row_git_dir(r),
        git_remote=_row_remote(r, repo),
        git_branch=str(r.get("git_branch") or "master"),
        # A row with no prefixes (or only the empty one) is the whole tree, as an operator entry
        # is: `()` would keep no path where a consumer tests `startswith(prefixes)`.
        path_prefixes=_strings(r.get("path_prefixes")) or WHOLE_TREE,
        github_token=decrypt_token(str(r.get("github_token_enc") or "")),
        git_proxy_identity=str(r.get("git_proxy_identity") or ""),
        org_readable=False,
        scip_checkout_dir=checkout_dir_for(org, namespace),
        exclude=_strings(r.get("exclude")),
        classification=classification,
        public=(policy == "open") and not restricted,
        source="registry",
        # The two indexing knobs; '' producer = inferred
        exclude_generated=bool(r.get("exclude_generated", False)),
        scip_producer=str(r.get("scip_producer") or ""),
        row_kind=str(r.get("row_kind") or ""),
        # A branch added from the page copies the vectors of the namespace it came from.
        embed_reuse_from=str(r.get("base_namespace") or ""),
        **_indexing(r),
    )


async def refresh_db_repos(*, force: bool = False, ch: Any | None = None) -> list[RepoConfig]:
    """Re-read loom.code_repos when the snapshot is older than
    ``code_repos_refresh_seconds`` (or ``force``) into the domain's registry
    snapshot. Never raises: a directory that cannot be read keeps the last snapshot."""
    if not settings.code_self_service_enabled:
        return []
    if force or time.monotonic() - _LOADED_AT >= settings.code_repos_refresh_seconds:
        await read_registry(ch)
    return registry_repos()


def _snapshot(rows: list[dict[str, Any]]) -> tuple[list[RepoConfig], frozenset[tuple[str, str]]]:
    """The entries of the active rows, and the (org, namespace) of the page rows."""
    page = frozenset(
        (str(r["org"]), str(r["namespace"])) for r in rows if r.get("row_kind") == "page"
    )
    active = [r for r in rows if r.get("active") and r.get("namespace") and r.get("repo")]
    return [row_to_config(r) for r in active], page


# Under the Postgres authority: the largest change seq this process's snapshot holds, None
# before its first whole read (`_read_changes`).
_cursor: int | None = None
_reading: tuple[asyncio.AbstractEventLoop, asyncio.Lock] | None = None


def _one_read() -> asyncio.Lock:
    """One registry read at a time (per event loop: a lock binds to one), so a read applies
    only after the one that started before it."""
    global _reading
    loop = asyncio.get_running_loop()
    if _reading is None or _reading[0] is not loop:
        _reading = (loop, asyncio.Lock())
    return _reading[1]


async def _read_changes() -> None:
    """The registry under the Postgres authority: the whole head on the process's first
    read, its cursor taken before it, then only the orgs whose rows changed past the
    cursor, whose entries and page namespaces replace theirs in the snapshot. Every write
    marks its org in its own transaction (`pg_code_repos.mark`), so a read after a write
    sees it as a whole read would."""
    global _cursor
    from server.core import pg_code_repos

    async with _one_read():
        if _cursor is None:
            cursor = await pg_code_repos.change_cursor()
            set_registry_repos(*_snapshot(await pg_code_repos.registry_rows()))
            _cursor = cursor
            return
        changed = await pg_code_repos.changes_after(_cursor)
        if not changed:
            return
        orgs = [org for org, _ in changed]
        entries, page = _snapshot(await pg_code_repos.registry_rows(orgs))
        replace_registry_orgs(frozenset(orgs), entries, page)
        _cursor = changed[-1][1]


async def read_registry(ch: Any | None = None) -> bool:
    """Read loom.code_repos into the snapshot now. False when that read failed
    and the last snapshot was kept, noted; True with self-service off."""
    global _LOADED_AT
    if not settings.code_self_service_enabled:
        return True
    try:
        if pg.enabled():
            await _read_changes()
        else:
            from server.code.store.index import CodeRepo

            set_registry_repos(*_snapshot(await CodeRepo(ch).registry_rows()))
        _LOADED_AT = time.monotonic()
        return True
    except Exception as e:  # noqa: BLE001 — keep the last snapshot, which answers stale
        logger.warning(
            "code_repos: refresh failed, keeping %d entries: %s", len(registry_repos()), e
        )
        degradations.partial("code_index", "registry_unread", e)
        return False


# What a command says when it needs the registry and its read failed.
REGISTRY_UNREAD_MESSAGE = "the self-service repository registry could not be read; retry"


async def read_registry_or_exit(who: str) -> None:
    """For a process outside the server and the `loom code` CLI (a harness, a bench):
    read the registry once, or exit naming `who`, since `configured_repos` and
    `repo_for_namespace` refuse until it is read."""
    if not await read_registry():
        raise SystemExit(f"{who}: {REGISTRY_UNREAD_MESSAGE}")


def registry_read() -> bool:
    """The snapshot holds what loom.code_repos held at some read, or there is no registry
    (self-service off): False while every read since the process started failed. Reads
    `repos.registry_unread`, which owns the flag."""
    return not registry_unread()


def readiness_check() -> readiness.CheckResult:
    """Reported, not required: until the first read a code op answers 503 and an
    operator entry a page namespace skips is not known."""
    return readiness.result(registry_read(), "the self-service repository registry is not read")


async def start_refresher(ch: Any | None = None) -> asyncio.Task[None]:
    """Every process loads the registry before it serves and re-reads it every
    ``code_repos_refresh_seconds``, so an added repository or a new restriction
    reaches every replica within that time, whichever ops it serves. The same timer
    re-reads what the health problems report of the entries: the failing code-index
    tiers, how many entries nothing indexes, the repositories whose memory links or
    document anchors trail their index, and why out-of-date checks do not run for some.
    It also probes the sandbox once a repository job can be owed, so a replica that
    started with no repository reports on the sandbox after the first one is added
    through another."""
    from server.code.app.index import ingest_trigger, sandbox, tier_health
    from server.knowledge.app import anchor_lag
    from server.memory.app import code_link_lag, event_coverage_gaps

    await refresh_db_repos(force=True, ch=ch)
    await tier_health.refresh_failing(ch)
    await ingest_trigger.refresh(ch)
    await code_link_lag.refresh(ch)
    await anchor_lag.refresh(ch)
    await event_coverage_gaps.refresh(ch)
    await sandbox.probe_where_owed()

    async def _loop() -> None:
        from server.core.ch import set_query_tag

        set_query_tag("code.repos_refresh")
        while True:
            await asyncio.sleep(max(1.0, float(settings.code_repos_refresh_seconds)))
            await refresh_db_repos(force=True, ch=ch)  # never raises
            await tier_health.refresh_failing(ch)  # never raises
            await ingest_trigger.refresh(ch)  # never raises
            await code_link_lag.refresh(ch)  # never raises
            await anchor_lag.refresh(ch)  # never raises
            await event_coverage_gaps.refresh(ch)  # never raises
            await sandbox.probe_where_owed()  # never raises: the probe catches its own

    return asyncio.create_task(_loop(), name="loom-code-repos-refresh")


def reset_for_tests() -> None:
    global _LOADED_AT, _cursor, _reading
    reset_snapshot_for_tests()
    _LOADED_AT = -1e12
    _cursor, _reading = None, None


async def active_count(org: str, ch: Any | None = None) -> int:
    from server.code.store.index import CodeRepo

    return await CodeRepo(ch).active_code_repo_count(org)


async def active_counts(orgs: Sequence[str], ch: Any | None = None) -> dict[str, int]:
    """`active_count` of each of `orgs`, in one statement; no read for no org."""
    from server.code.store.index import CodeRepo

    return await CodeRepo(ch).active_code_repo_counts(orgs)


async def insert_entry(
    *,
    org: str,
    namespace: str,
    repo: str,
    branch: str,
    classification: str,
    join_policy: str,
    github_token: str,
    path_prefixes: list[str],
    exclude: list[str],
    created_by: str,
    git_remote: str = "",
    exclude_generated: bool = True,
    scip_producer: str = "",
    git_proxy_identity: str = "",
    base_namespace: str = "",
    columns: Mapping[str, Any] | None = None,
    ch: Any | None = None,
) -> None:
    """Write a new version of the entry's row. `columns` are the row's other columns
    (`indexing_columns`), written over the defaults."""
    from datetime import UTC, datetime

    from server.code.store.index import CodeRepo

    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    await CodeRepo(ch).insert_code_repo_row(
        {
            **(columns or {}),
            "org": org,
            "namespace": namespace,
            "repo": repo,
            "git_remote": git_remote or remote_for(repo),
            "git_branch": branch,
            "path_prefixes": list(path_prefixes),
            "exclude": list(exclude),
            "exclude_generated": bool(exclude_generated),
            "scip_producer": str(scip_producer or ""),
            "row_kind": "page",
            "classification": classification,
            "join_policy": join_policy,
            "github_token_enc": encrypt_token(github_token),
            "git_proxy_identity": git_proxy_identity,
            "base_namespace": base_namespace,
            "created_by": created_by,
            "active": True,
            "created_at": now,
            "updated_at": now,
            "version": time.time_ns(),
        }
    )


async def retire_operator_entry(cfg: RepoConfig, *, retired_by: str, ch: Any | None = None) -> None:
    """Record that a maintainer retired the operator entry `cfg`: a removed `page` row for
    its namespace, which replaces an access row there. Every build reads that row as a
    namespace the page owns and lists no operator entry for it (`repos._with_registry`),
    so no replica indexes or serves the entry while the configuration still lists it. An
    add from the page whose derived namespace (`namespace_for`) is this one writes the row
    active again. The row keeps the access row's join policy, so the governance journal
    records the retirement alone, not a policy change."""
    from datetime import UTC, datetime

    from server.code.store.index import CodeRepo
    from server.core.ch import sequential_reads

    repo = CodeRepo(ch)
    with sequential_reads():
        access = await repo.code_repo_row(cfg.org, cfg.namespace)
    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    await repo.insert_code_repo_row(
        {
            "org": cfg.org,
            "namespace": cfg.namespace,
            "repo": cfg.repo,
            "git_remote": cfg.git_remote or remote_for(cfg.repo),
            "git_branch": cfg.git_branch,
            "classification": cfg.classification,
            **({"join_policy": access["join_policy"]} if access else {}),
            "row_kind": "page",
            "created_by": retired_by,
            "active": False,
            "created_at": now,
            "updated_at": now,
            "version": time.time_ns(),
        }
    )


async def registered(org: str, namespace: str, *, self_service_off_too: bool = False) -> bool:
    """Whether (org, namespace) holds an active registry row that is not a maintainer's
    access row, read at the call: a repository another replica added is one before this
    process's snapshot reads it. False with self-service off, where the snapshot reads no
    registry either, unless `self_service_off_too`: an org admin's reach leaves out a
    namespace the registry holds whether or not self-service is on (`authz.org_reach`)."""
    if not (settings.code_self_service_enabled or self_service_off_too):
        return False
    from server.code.store.index import CodeRepo
    from server.core.ch import sequential_reads

    with sequential_reads():
        return await CodeRepo().is_registered_repository(org, namespace)


async def registered_namespaces(org: str, *, self_service_off_too: bool = False) -> frozenset[str]:
    """The namespaces of `org` that `registered` answers True for, in one read at the
    call: for a check over many namespaces of one org. Empty with self-service off unless
    `self_service_off_too`, as `registered`."""
    if not (settings.code_self_service_enabled or self_service_off_too):
        return frozenset()
    from server.code.store.index import CodeRepo
    from server.core.ch import sequential_reads

    with sequential_reads():
        return await CodeRepo().registered_repository_namespaces(org)


async def live_row(cfg: Any, ch: Any | None = None) -> dict[str, Any] | None:
    """`cfg`'s registry row read now, when active; None for an operator entry with no
    active row. NOT_A_REPO for a branch added from the page whose row is gone or
    inactive, and for an operator entry whose namespace holds a page row: a member's
    branch, or the entry's own retirement."""
    from server.code.store.index import CodeRepo
    from server.core.ch import sequential_reads
    from server.core.errors import ValidationError

    with sequential_reads():  # a lagging read must not replace a row with a new one
        current = await CodeRepo(ch).code_repo_row(cfg.org, cfg.namespace)
    if cfg.source == "config" and (current or {}).get("row_kind") == "page":
        raise ValidationError(
            f"{cfg.namespace} was added or retired on the Repositories page; remove the "
            "entry from the deployment configuration, or list it under another namespace",
            code="NOT_A_REPO",
        )
    if current and current.get("active"):
        return current
    if cfg.source != "config":
        raise ValidationError(f"{cfg.namespace} was removed", code="NOT_A_REPO")
    return None


async def upsert_access(
    cfg: Any,
    *,
    classification: str,
    join_policy: str,
    created_by: str,
    current: dict[str, Any] | None,
    ch: Any | None = None,
) -> None:
    """A maintainer's access row for `cfg`'s namespace: a new version of the registry
    row carrying the chosen classification and join policy. `current` is the row
    `live_row` read under the caller's account claim. It is copied whole (every column,
    including ones added by later migrations) with only those two fields, `created_by`
    and the stamps changed, so a member's add stays one. An operator entry with no
    active row gets an access row built from the repository as configured, which
    `_with_registry` lets win over the entry. Under the Postgres authority a current row is
    changed in place, so a column written since `live_row` read it (a resealed token) stays."""
    from datetime import UTC, datetime

    from server.code.store.index import CodeRepo
    from server.core import pg_code_repos

    if current and pg.enabled():
        # Before governed_write records a narrowing that never commits.
        pg_code_repos.refuse_access(
            cfg.org,
            cfg.namespace,
            classification=classification,
            join_policy=join_policy,
            created_by=created_by,
        )
        changed = await governance_journal.governed_write(
            "loom.code_repos",
            [current],
            lambda: pg_code_repos.change_access(
                cfg.org,
                cfg.namespace,
                classification=classification,
                join_policy=join_policy,
                created_by=created_by,
            ),
            sets={
                "classification": classification,
                "join_policy": join_policy,
                "created_by": created_by,
            },
        )
        if changed:
            return
    repo = CodeRepo(ch)
    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    if current:
        row = dict(current)
    else:
        row = {
            "org": cfg.org,
            "namespace": cfg.namespace,
            "repo": cfg.repo,
            "git_remote": cfg.git_remote or remote_for(cfg.repo),
            "git_branch": cfg.git_branch,
            "path_prefixes": list(cfg.path_prefixes),
            "exclude": list(cfg.exclude),
            # The entry fetches with its own configured token; this row is never fetched with.
            "github_token_enc": "",
            "created_at": now,
            "row_kind": "access",
        }
    row.update(
        {
            "classification": classification,
            "join_policy": join_policy,
            "created_by": created_by,
            "active": True,
            "updated_at": now,
            "version": time.time_ns(),
        }
    )
    await repo.insert_code_repo_row(row)


RELEASE_BRANCH_RE = re.compile(r"^(v?\d+\.\d+(\.\d+)?(\.x)?|(release|releases|stable|rel)[/-].+)$")


def version_key(name: str) -> tuple[int, ...]:
    """The numbers in a branch name, for a newest-first order of release
    branches (`26.8` > `26.7` > `19.10`; `release/1.2.3` by 1, 2, 3)."""
    return tuple(int(x) for x in re.findall(r"\d+", name))


def parse_ls_remote(text: str) -> dict[str, Any]:
    """`git ls-remote --symref <remote> HEAD 'refs/heads/*'` → the default branch (from
    the `ref: refs/heads/<b>\tHEAD` symref line) and every head as {name, sha}: default
    first, then release-shaped NEWEST first (by the numbers in the name — 26.8 before
    19.10), then the rest alphabetical (a large repository has thousands of heads)."""
    default = ""
    heads: dict[str, str] = {}
    for line in (text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("ref: "):
            m = re.match(r"^ref: refs/heads/(\S+)\s+HEAD$", line)
            if m:
                default = m.group(1)
            continue
        parts = line.split()
        if len(parts) == 2 and parts[1].startswith("refs/heads/"):
            heads[parts[1][len("refs/heads/") :]] = parts[0]

    def rank(name: str) -> tuple[int, Any, str]:
        if name == default:
            return (0, (), name)
        if RELEASE_BRANCH_RE.match(name):
            # newest first: negate each number so the tuple sorts ascending
            return (1, tuple(-x for x in version_key(name)), name)
        return (2, (), name)

    branches = [{"name": n, "sha": heads[n]} for n in sorted(heads, key=rank)]
    return {"default_branch": default, "branches": branches}


def _path_unread(repo: str, remote: str, returncode: int, said: str) -> ValueError:
    """A failed read of the repository at a path on this host. git's words name the path,
    so they go to the server log. A path of an operator's entry is one the caller did
    not name: the sentence says whom to ask. An entry named as one added by path
    (`is_path_repo`) is read for the one user of a single-user server, who named the
    path and reads that log: its sentence sends the reader to no one. No token and no
    proxy password reaches the read of a path, so the words hold neither."""
    logger.warning(
        "git ls-remote of %s at %s exited %s: %s", repo, remote, returncode, said.strip()[-600:]
    )
    unread = (
        f"could not read the repository {quoted_name(repo)} at its path (the server log "
        "has git's reason)"
    )
    return ValueError(
        unread if is_path_repo(repo) else f"{unread}; ask the operator who configured it"
    )


async def _ls_remote(
    repo: str,
    token: str,
    flag: str,
    *refs: str,
    timeout_s: float,
    git_remote: str = "",
    proxy_identity: str = "",
) -> str:
    """`git ls-remote <flag> <remote> <refs>` against the repository's remote: its
    stdout, or ValueError with a sentence a person can act on. Authenticates through the
    environment (the token never reaches argv); the child never outlives the call.
    `proxy_identity` names the repository to an operator's git proxy: no row holds it yet.
    A remote that is a path on this host (an operator entry's, the copy of it a
    branch's row holds, or the resolved path of an entry added by path) is named as the
    clone and the fetch name it (`job_remote`, `upload_pack_args`), so the three read
    one repository."""
    from server.code.app.index.git_proxy import GitProxyRefused, refused_by_proxy
    from server.code.app.index.gitrepo import (
        auth_env,
        is_local_remote,
        job_remote,
        remote_access,
        upload_pack_args,
    )
    from server.code.app.index.sandbox import run_job

    remote = job_remote(git_remote or remote_for(repo))
    local = is_local_remote(remote)
    # A path has no provider to name. Any other remote is parsed here for the provider
    # the sentences below name. `code.repo.add_branch` asked this parse of the same text
    # before it called. `code.repo.add` and `code.repo.remote_branches` pass the path
    # they admitted, or the URL their own parse built, which this one refuses where the
    # host is a bracketed IPv6 address: the built URL has no brackets.
    provider = "git" if local else parse_remote(remote).provider
    try:
        done = await run_job(
            ["git", "ls-remote", *upload_pack_args(remote), flag, remote, *refs],
            env=auth_env(token, remote),
            timeout_s=timeout_s,
            keep_stdout=True,
            **remote_access(remote, proxy_identity),
        )
    except TimeoutError:
        raise ValueError(f"{provider} remote did not answer in time; try again") from None
    except GitProxyRefused as e:
        raise ValueError(e.reason) from None
    out, err = done.stdout, done.stderr
    if done.returncode != 0:
        said = err.decode(errors="replace")
        if local:
            raise _path_unread(repo, remote, done.returncode, said)
        # An add's first contact with the remote: the operator's git proxy is named when
        # it is what refused.
        if refused := refused_by_proxy(said):
            raise ValueError(f"git ls-remote failed for {repo}: {refused}")
        text = said.lower()
        if "not found" in text or "authentication" in text or "could not read" in text:
            raise ValueError(
                f"{provider} remote refused {repo}: the repository does not exist, "
                "or it is private "
                "and the token has no access to it"
            )
        raise ValueError(f"git ls-remote failed for {repo}")
    return out.decode(errors="replace")


async def remote_branches(
    repo: str,
    token: str,
    *,
    git_remote: str = "",
    proxy_identity: str = "",
    timeout_s: float = 25.0,
) -> dict[str, Any]:
    """Every branch of the remote with its head sha, and the default branch (chosen at
    add time). Raises ValueError with a sentence a person can act on; the token never
    reaches argv."""
    out = await _ls_remote(
        repo,
        token,
        "--symref",
        "HEAD",
        "refs/heads/*",
        timeout_s=timeout_s,
        git_remote=git_remote,
        proxy_identity=proxy_identity,
    )
    parsed = parse_ls_remote(out)
    if not parsed["branches"]:
        raise ValueError(f"{repo} has no branches")
    return parsed


async def remote_has_branch(
    repo: str,
    branch: str,
    token: str,
    *,
    git_remote: str = "",
    proxy_identity: str = "",
    timeout_s: float = 25.0,
) -> str:
    """Return the branch's remote sha, or raise ValueError with a sentence a person can
    act on. Authenticates through the environment: the token never reaches argv."""
    out = await _ls_remote(
        repo,
        token,
        "--heads",
        f"refs/heads/{branch}",
        timeout_s=timeout_s,
        git_remote=git_remote,
        proxy_identity=proxy_identity,
    )
    line = out.strip().splitlines()
    if not line:
        raise ValueError(f"{repo} has no branch named {branch!r}")
    return line[0].split()[0]
