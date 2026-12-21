"""A person adds a repository index from the page
(code.repo.add / code.repo.add_branch); the registry merges with the
operator's config; the worker clones and builds the first index."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import pwd
import re
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

import server.code.app.index.repo_registry as reg
import server.code.app.repo_admin as admin
import server.code.domain.index.repos as repos
from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.code.api.models_repos import (
    CodeRepoAddBranchInput,
    CodeRepoAddInput,
    CodeRepoRemoteBranchesInput,
)
from server.core.errors import (
    AuthInsufficientError,
    ErasureRunningError,
    RepoQuotaError,
    ValidationError,
)
from server.operations.base import Role
from tests.unit import single_user

# The scalar code repository these tests model (none is configured by default).
pytestmark = pytest.mark.usefixtures("scalar_code_repo")

ORG = "clickhouse"


# --- names ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("repo", "branch", "ns"),
    [
        ("ClickHouse/ClickHouse", "master", "code-clickhouse"),
        ("ClickHouse/ClickHouse", "26.8", "code-clickhouse-26-8"),
        ("ClickHouse/example-private", "main", "code-example-private"),
        ("acme/My.Repo_X", "feature/foo-bar", "code-my-repo-x-feature-foo-bar"),
    ],
)
def test_namespace_for_matches_the_operator_shape(repo: str, branch: str, ns: str) -> None:
    assert reg.namespace_for(repo, branch) == ns


def test_repo_and_branch_validation() -> None:
    assert reg.valid_repo("ClickHouse/ClickHouse")
    assert not reg.valid_repo("ClickHouse")
    assert not reg.valid_repo("../etc/passwd")
    assert not reg.valid_repo("a/b/c")
    assert reg.valid_branch("release/26.8")
    assert not reg.valid_branch("-flag")
    assert not reg.valid_branch("a..b")
    assert not reg.valid_branch("x.lock")


def _digest(identity: bytes) -> str:
    return hashlib.sha256(identity).hexdigest()[:32]


def test_git_dir_is_one_mirror_per_repository(monkeypatch: pytest.MonkeyPatch) -> None:
    """A mirror is named for its org and the repository's key, a checkout for its org and
    namespace: the digest is over the JSON list of the two, so a change of its form
    renames every directory."""
    from server.settings import settings

    monkeypatch.setattr(settings, "code_repos_root", "var/code_repos/self")
    remote = "https://github.com/ClickHouse/ClickHouse.git"
    mirror = _digest(b'["clickhouse","github.com/clickhouse/clickhouse"]')
    assert (
        reg.git_dir_for(ORG, "ClickHouse/ClickHouse", remote)
        == f"var/code_repos/self/clickhouse_{mirror}.git"
    )
    assert reg.git_dir_for(ORG, "ClickHouse/ClickHouse", remote) == reg.git_dir_for(
        ORG, "clickhouse/clickhouse", ""
    )
    checkout = _digest(b'["clickhouse","code-clickhouse"]')
    assert (
        reg.checkout_dir_for(ORG, "code-clickhouse")
        == f"var/code_repos/self/checkout-code-clickhouse_{checkout}"
    )
    # A key holds what its path percent-decodes to, and the JSON list writes a character
    # outside ASCII as its `\u` escape.
    accented = _digest(rb'["org-a","git.example/acm\u00e9/api"]')
    assert (
        reg.git_dir_for(
            "org-a", "git.example/acm\u00e9/api", "https://git.example/acm%C3%A9/api.git"
        )
        == f"var/code_repos/self/api_{accented}.git"
    )


def test_a_checkout_name_with_a_digest_is_no_name_without_one() -> None:
    """The digest follows one underscore, a character no namespace holds, so
    `checkout-<namespace>` is no checkout's name with a digest, for any namespace."""
    checkout = os.path.basename(reg.checkout_dir_for("org-a", "code-api"))
    digest = _digest(b'["org-a","code-api"]')
    assert checkout.endswith(digest)
    namespace = reg.namespace_for(f"corp/api-{digest}", "main")
    assert namespace == f"code-api-{digest}"
    assert f"checkout-{namespace}" != checkout
    assert checkout == f"checkout-code-api_{digest}"


def test_a_mirror_name_with_a_digest_is_no_name_without_one() -> None:
    """The digest follows one underscore, a character no slug of a repository's name
    holds, so the slugs of a name, alone or joined by two underscores, are no mirror's
    name with a digest."""
    remote = "https://github.com/acme/api.git"
    mirror = os.path.basename(reg.git_dir_for("org-a", "acme/api", remote))
    digest = _digest(b'["org-a","github.com/acme/api"]')
    assert mirror.endswith(f"{digest}.git")
    assert mirror not in (f"api-{digest}.git", f"corp__api-{digest}.git")
    assert mirror == f"api_{digest}.git"


# --- token at rest -------------------------------------------------------------------


def test_token_round_trips_and_is_not_plaintext(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "jwt_secret", "unit-test-secret")
    enc = reg.encrypt_token("ghp_abc123")
    assert enc and "ghp_abc123" not in enc
    assert reg.decrypt_token(enc) == "ghp_abc123"
    assert reg.encrypt_token("") == "" and reg.decrypt_token("") == ""


def test_rotated_secret_makes_the_token_unusable_not_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "jwt_secret", "one")
    enc = reg.encrypt_token("ghp_abc123")
    monkeypatch.setattr(settings, "jwt_secret", "two")
    assert reg.decrypt_token(enc) == ""


# --- registry rows become RepoConfig, merged after the operator's entries -------------


def _row(**kw: Any) -> dict[str, Any]:
    base = {
        "org": ORG,
        "namespace": "code-acme",
        "repo": "acme/acme",
        "git_remote": "",
        "git_branch": "main",
        "path_prefixes": ["src/"],
        "exclude": [],
        "classification": "standard",
        "join_policy": "open",
        "github_token_enc": "",
    }
    base.update(kw)
    return base


def test_row_to_config_is_a_registry_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "code_repos_root", "var/code_repos/self")
    cfg = reg.row_to_config(_row())
    assert cfg.source == "registry" and cfg.public is True and cfg.org_readable is False
    assert cfg.git_remote == "https://github.com/acme/acme.git"
    assert cfg.git_dir == reg.git_dir_for(ORG, "acme/acme", cfg.git_remote)
    assert re.fullmatch(r"var/code_repos/self/acme_[0-9a-f]{32}\.git", cfg.git_dir)
    # its own tree, never the operator's
    assert cfg.scip_checkout_dir == reg.checkout_dir_for(ORG, cfg.namespace)
    assert re.fullmatch(
        r"var/code_repos/self/checkout-code-acme_[0-9a-f]{32}", cfg.scip_checkout_dir
    )
    restricted = reg.row_to_config(_row(classification="restricted", join_policy="approval"))
    assert restricted.public is False and restricted.classification == "restricted"
    # a row from before the column, or with none, takes the deployment's default identity
    assert cfg.git_proxy_identity == ""
    assert reg.row_to_config(
        _row(git_proxy_identity="acme.widgets-indexer")
    ).git_proxy_identity == ("acme.widgets-indexer")


def _added(org: str, raw: str, branch: str = "main") -> repos.RepoConfig:
    """The entry of the row `code.repo.add` stores for `raw` in `org`."""
    repo, url, _ = reg.normalize_remote(raw)
    return reg.row_to_config(
        _row(
            org=org,
            namespace=reg.namespace_for(repo, branch),
            repo=repo,
            git_remote=url,
            git_branch=branch,
        )
    )


@pytest.mark.parametrize(
    "remotes",
    [
        ("acme/api.team", "acme/api-team", "acme/api_team"),
        ("https://git.example/acme/api", "https://git-example/acme/api"),
        ("https://git.example/acme/api", "https://git.example:8443/acme/api"),
        ("acme/api", "https://acme/api.git"),
        ("acme/api", "git@acme:api.git"),
        ("https://git.example/acme/api__team", "https://git.example/acme/api-team"),
        ("https://git.example/~acme/api", "https://git.example/acme/api"),
        ("https://[2001:db8::1]/acme/api", "https://[2001::db8:1]/acme/api"),
    ],
)
def test_two_repositories_of_one_org_have_two_mirrors(remotes: tuple[str, ...]) -> None:
    """Rows whose repository keys differ have a mirror each, however alike their names
    read."""
    entries = [_added("org-a", raw) for raw in remotes]
    assert len({e.git_dir for e in entries}) == len(remotes)


def test_a_branch_entry_has_no_trunk_in_another_repository() -> None:
    trunk = _added("org-a", "acme/api-team")
    branch = _added("org-a", "acme/api_team", "dev")
    assert repos.trunk_entry(branch, [trunk, branch]) is None


def test_two_orgs_have_two_mirrors_and_two_checkouts() -> None:
    a, b = _added("org-a", "acme/api"), _added("org-b", "acme/api")
    assert a.namespace == b.namespace == "code-api"
    assert a.git_dir != b.git_dir
    assert a.scip_checkout_dir != b.scip_checkout_dir
    # another repository of the same name, so the same namespace, in the other org
    other = _added("org-b", "corp/api")
    assert other.namespace == a.namespace
    assert other.git_dir != a.git_dir
    assert other.scip_checkout_dir != a.scip_checkout_dir


def test_the_branches_and_spellings_of_one_repository_share_its_mirror() -> None:
    trunk = _added("org-a", "Acme/Api")
    branch = _added("org-a", "acme/api", "26.1")
    spelled = [
        _added("org-a", raw)
        for raw in ("https://github.com/acme/api.git", "git@github.com:acme/api.git")
    ]
    assert {e.git_dir for e in (trunk, branch, *spelled)} == {trunk.git_dir}
    assert trunk.scip_checkout_dir != branch.scip_checkout_dir
    assert repos.trunk_entry(branch, [branch, trunk]) is trunk


def test_a_mirror_name_is_bounded() -> None:
    raw = "https://git.example/" + "/".join(["a" * 60] * 15)
    assert len(raw) > 900
    name = os.path.basename(_added("org-a", raw).git_dir)
    assert len(name.encode()) <= 255
    assert re.fullmatch(r"[a-z0-9-]{1,40}_[0-9a-f]{32}\.git", name)


def test_configured_repos_appends_registry_and_operator_wins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "code_repos_json", json.dumps([{"namespace": "code-acme"}]))
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    reg.reset_for_tests()
    monkeypatch.setattr(repos, "_registry_loaded", True)  # as a read leaves it
    monkeypatch.setattr(
        repos,
        "_registry_repos",
        [
            reg.row_to_config(_row()),
            reg.row_to_config(_row(namespace="code-other", repo="acme/other")),
        ],
    )
    got = {c.namespace: c for c in repos.configured_repos()}
    assert got["code-acme"].source == "config", "the operator's entry wins on a collision"
    assert got["code-other"].source == "registry"
    monkeypatch.setattr(settings, "code_self_service_enabled", False)
    assert [c.namespace for c in repos.configured_repos()] == ["code-acme"]
    reg.reset_for_tests()


# --- handlers ---------------------------------------------------------------------------


class _CH:
    def __init__(self) -> None:
        self.inserted: list[tuple[str, list[dict[str, Any]]]] = []
        self.taken: set[str] = set()
        self.count = 0
        self.heads: dict[str, str] = {"code-clickhouse": "a" * 40}  # namespace -> git_head

    async def query_one(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        params = params or {}
        if "AS in_use" in sql:  # the in-use read: a name taken is in use
            return {"in_use": 1} if params.get("ns") in self.taken else None
        if "loom.code_repos" in sql:
            return {"n": self.count}
        if "loom.code_index_state" in sql:
            head = self.heads.get(str(params.get("ns"))) if params.get("key") == "git_head" else ""
            return {"state_value": head} if head else None
        if "loom.namespaces" in sql:
            return {"one": 1} if params.get("ns") in self.taken else None
        return None

    async def query_all(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        if "loom.namespaces" in sql:  # the restricted or closed directory rows, as selected
            return [
                {
                    "org": ORG,
                    "namespace": r["namespace"],
                    "restricted": r["classification"] == "restricted",
                    "closed": r.get("join_policy") == "closed",
                }
                for t, rows in self.inserted
                for r in rows
                if t == "loom.namespaces"
                and (r["classification"] == "restricted" or r.get("join_policy") == "closed")
            ]
        if "count() AS n" in sql:  # each org's active repositories
            return [{"org": org, "n": self.count} for org in (params or {})["orgs"]]
        return [
            {"active": True, **r}  # the registry read: each row as it is stored
            for _t, rows in self.inserted
            for r in rows
            if _t == "loom.code_repos"
        ]

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        self.inserted.append((table, rows))


@pytest.fixture
def plane(monkeypatch: pytest.MonkeyPatch):
    import server.core.ch as ch_mod
    from server.identity.store import grants as grants_repo
    from server.settings import settings

    ch = _CH()
    monkeypatch.setattr(ch_mod, "get_client", lambda: ch)
    monkeypatch.setattr(
        settings,
        "code_repos_json",
        json.dumps([{"namespace": "code-clickhouse", "repo": "ClickHouse/ClickHouse"}]),
    )
    from server.code.app.index import sandbox

    monkeypatch.setattr(sandbox, "_available", True)
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    monkeypatch.setattr(settings, "code_self_service_max_repos", 3)
    monkeypatch.setattr(settings, "jwt_secret", "unit-test-secret")
    reg.reset_for_tests()

    async def _remote_ok(repo: str, branch: str, token: str, **_: Any) -> str:
        if token == "no-access":
            raise ValueError(f"{repo} is not readable with this token")
        if branch == "nope":
            raise ValueError(f"{repo} has no branch named {branch!r}")
        return "abc123def456" + "0" * 28

    monkeypatch.setattr(reg, "remote_has_branch", _remote_ok)
    grants: list[dict[str, Any]] = []

    async def _insert_grant(row: dict[str, Any], **_: Any) -> None:
        grants.append(row)

    monkeypatch.setattr(grants_repo, "insert_row", _insert_grant)

    async def _registered(cfg: Any, **_: Any) -> bool:
        ch.inserted.append(
            (
                "loom.namespaces",
                [
                    {
                        "namespace": cfg.namespace,
                        "join_policy": "open" if cfg.public else "approval",
                        "classification": cfg.classification,
                    }
                ],
            )
        )
        return True

    import server.code.app.index.registry as registry

    monkeypatch.setattr(registry, "ensure_registered", _registered)

    from server.erasure.app import ledger_reads

    erasing: list[dict[str, Any]] = []  # the unfinished erasures a test sets

    async def _unfinished(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        return erasing

    monkeypatch.setattr(ledger_reads, "unfinished_reaching", _unfinished)

    import server.code.store.index as code_repo_mod

    class _CodeRepo(code_repo_mod.CodeRepo):
        """The real store (its registry statements run on `ch`), state writes recorded."""

        states: list[tuple[str, str, str, str]] = []
        # (org, namespace, key) -> value, what the state reads answer
        stored: dict[tuple[str, str, str], str] = {}

        async def set_state(
            self, org: str, ns: str, key: str, value: str, detail: str = ""
        ) -> None:
            _CodeRepo.states.append((org, ns, key, value))
            _CodeRepo.stored[(org, ns, key)] = value

        async def get_state_or_none(self, org: str, ns: str, key: str) -> str | None:
            if (org, ns, key) in _CodeRepo.stored:
                return _CodeRepo.stored[(org, ns, key)]
            return await super().get_state_or_none(org, ns, key)  # `ch`: the git_head rows

    monkeypatch.setattr(code_repo_mod, "CodeRepo", _CodeRepo)
    _CodeRepo.states.clear()
    _CodeRepo.stored.clear()
    set_current_auth(
        AuthInfo(
            subject="alice@x",
            org=ORG,
            namespaces=("personal",),
            roles=(Role.VIEWER,),
            is_service_account=False,
        )
    )
    yield SimpleNamespace(
        ch=ch, grants=grants, states=_CodeRepo.states, stored=_CodeRepo.stored, erasing=erasing
    )
    set_current_auth(None)
    reg.reset_for_tests()


@pytest.mark.asyncio
async def test_the_fake_answers_the_directory_read_with_the_columns_it_selects(plane) -> None:
    """The handlers read an org's restricted and closed namespaces through the real
    `restricted_set`, whose statement selects `restricted` and `closed` for the rows that
    are either. The fake answers those columns for the directory rows it holds."""
    import server.identity.app.namespace_classification as nc

    rows = [
        {"namespace": "code-secret", "classification": "restricted", "join_policy": "approval"},
        {"namespace": "code-closed", "classification": "standard", "join_policy": "closed"},
        {"namespace": "code-open", "classification": "standard", "join_policy": "open"},
    ]
    plane.ch.inserted.append(("loom.namespaces", rows))
    nc.reset()
    try:
        assert await nc.restricted_set(ORG) == frozenset({"code-secret"})
        assert [nc.may_be_closed(ORG, r["namespace"]) for r in rows] == [False, True, False]
    finally:
        nc.reset()


@pytest.mark.asyncio
async def test_code_repo_add_registers_and_makes_the_caller_maintainer(plane) -> None:
    out = await admin.handle_code_repo_add(
        CodeRepoAddInput(
            org=ORG, repo="https://github.com/acme/widgets.git", branch="main", join_policy="open"
        )
    )
    assert (
        out.namespace == "code-widgets" and out.index_stage == "queued" and out.my_role == "admin"
    )
    tables = [t for t, _ in plane.ch.inserted]
    assert "loom.code_repos" in tables and "loom.namespaces" in tables
    row = next(r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows)
    assert (
        row["repo"] == "acme/widgets"
        and row["created_by"] == "alice@x"
        and row["github_token_enc"] == ""
    )
    assert (
        plane.grants
        and plane.grants[0]["role"] == "admin"
        and plane.grants[0]["subject"] == "alice@x"
    )
    assert (ORG, "code-widgets", "bootstrap_stage", "queued") in plane.states
    # the registry snapshot now carries it, so configured_repos() does too
    assert any(
        c.namespace == "code-widgets" and c.source == "registry" for c in repos.configured_repos()
    )


@pytest.mark.asyncio
async def test_code_repo_add_restricted_is_never_open_and_stores_the_token_encrypted(plane) -> None:
    out = await admin.handle_code_repo_add(
        CodeRepoAddInput(
            org=ORG,
            repo="acme/secret",
            branch="main",
            join_policy="open",
            classification="restricted",
            access_token="ghp_zzz",
        )
    )
    assert out.join_policy == "approval" and out.classification == "restricted"
    row = next(r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows)
    assert row["github_token_enc"] and "ghp_zzz" not in row["github_token_enc"]


@pytest.mark.asyncio
async def test_code_repo_add_refusals_are_sentences(plane, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo="not-a-repo"))
    assert ei.value.to_detail()["code"] == "BAD_REPO"
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="nope")
        )
    assert ei.value.to_detail()["code"] == "REMOTE_REFUSED"
    with pytest.raises(ValidationError) as ei:  # already the operator's entry
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="ClickHouse/ClickHouse", branch="master")
        )
    assert ei.value.to_detail()["code"] == "REPO_EXISTS"
    plane.ch.taken.add("code-taken")
    with pytest.raises(ValidationError) as ei:  # a memory namespace of that name
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="acme/taken", branch="main")
        )
    assert ei.value.to_detail()["code"] == "REPO_EXISTS"
    plane.ch.count = 3

    async def no_remote_job(*_a: Any, **_k: Any) -> str:
        raise AssertionError("a full org is refused before any remote job")

    monkeypatch.setattr(reg, "remote_has_branch", no_remote_job)
    monkeypatch.setattr(reg, "remote_branches", no_remote_job)
    for branch in ("main", ""):  # a blank branch would ask the remote for its default
        with pytest.raises(RepoQuotaError) as quota:
            await admin.handle_code_repo_add(
                CodeRepoAddInput(org=ORG, repo="acme/fourth", branch=branch, branches=["dev"])
            )
        assert quota.value.to_detail()["code"] == "REPO_QUOTA"


@pytest.mark.asyncio
async def test_an_orgs_own_repo_limit_replaces_the_cap_and_is_checked_again_before_the_register(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`/v1/admin/tenant_quota.set` (unit `code_repos`) lifts one org past
    `code_self_service_max_repos`; another add that takes the last place while this one
    asks the remote leaves it refused, with nothing registered."""
    from server.core import org_quota

    org_quota.reset()
    org_quota.set_limit(ORG, org_quota.CODE_REPOS, 4)
    plane.ch.count = 3
    real_remote = reg.remote_has_branch
    asked: list[int] = []

    async def another_add_lands(*a: Any, **kw: Any) -> str:
        asked.append(plane.ch.count)  # 3 of 4: past the first check
        plane.ch.count = 4
        return await real_remote(*a, **kw)

    monkeypatch.setattr(reg, "remote_has_branch", another_add_lands)
    try:
        with pytest.raises(RepoQuotaError) as quota:
            await admin.handle_code_repo_add(
                CodeRepoAddInput(org=ORG, repo="acme/fourth", branch="main")
            )
        assert quota.value.status_code == 409 and quota.value.extra["limit"] == 4
        assert asked == [3]
        assert not [t for t, _ in plane.ch.inserted if t == "loom.code_repos"]
    finally:
        org_quota.reset()


@pytest.mark.asyncio
@pytest.mark.parametrize("required", [False, True], ids=["sandbox-optional", "sandbox-required"])
async def test_code_repo_add_is_refused_without_the_sandbox(plane, monkeypatch, required) -> None:
    """A self-registered repository's build tiers run its own code, so without the
    repository-job sandbox nothing is registered and the remote is never asked. The
    refusal offers LOOM_CODE_REPOS_JSON only where operator entries still index."""
    from server.code.app.index import sandbox
    from server.settings import settings

    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(settings, "code_sandbox_required", required)
    for call in (
        admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main")),
        admin.handle_code_repo_remote_branches(CodeRepoAddInput(org=ORG, repo="acme/widgets")),
    ):
        with pytest.raises(ValidationError) as ei:
            await call
        detail = ei.value.to_detail()
        assert detail["code"] == "SANDBOX_UNAVAILABLE"
        assert "ask the operator" in detail["message"]
        assert ("LOOM_CODE_REPOS_JSON" in detail["message"]) == (not required)
    assert plane.ch.inserted == []


@pytest.mark.asyncio
async def test_an_ssh_remote_is_refused_before_any_job_where_the_macos_sandbox_runs(
    plane, monkeypatch
) -> None:
    """Under the macOS profile ssh cannot look its own user up, so an add, a branch of an
    ssh entry and the branch list are refused with the reason, before a remote job and
    with nothing registered."""
    from server.code.app.index import sandbox

    ssh = "git@github.com:acme/widgets.git"
    monkeypatch.setattr(sandbox, "_SEATBELT", False)  # registered where bwrap runs
    await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo=ssh, branch="main"))
    registered = list(plane.ch.inserted)
    monkeypatch.setattr(sandbox, "_SEATBELT", True)

    async def no_remote_job(*_a: Any, **_k: Any) -> str:
        raise AssertionError("an unreachable remote runs no job")

    monkeypatch.setattr(reg, "remote_has_branch", no_remote_job)
    monkeypatch.setattr(reg, "remote_branches", no_remote_job)
    for call in (
        admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo=f"{ssh[:-4]}2", branch="main")),
        admin.handle_code_repo_remote_branches(CodeRepoRemoteBranchesInput(org=ORG, repo=ssh)),
        admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="dev")
        ),
    ):
        with pytest.raises(ValidationError) as ei:
            await call
        detail = ei.value.to_detail()
        assert detail["code"] == "REMOTE_REFUSED"
        assert detail["message"] == sandbox.SEATBELT_SSH_REFUSAL
    assert plane.ch.inserted == registered


@pytest.mark.asyncio
async def test_the_sandbox_probe_runs_off_the_event_loop(plane, monkeypatch) -> None:
    """The first probe runs bwrap for up to 20 s; on the loop it would stall every
    request the process serves."""
    import threading

    from server.code.app.index import sandbox

    threads: list[threading.Thread] = []

    def probe() -> bool:
        threads.append(threading.current_thread())
        return False

    monkeypatch.setattr(sandbox, "sandbox_available", probe)
    with pytest.raises(ValidationError):
        await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo="acme/w", branch="main"))
    assert threads and threads[0] is not threading.main_thread()


@pytest.mark.asyncio
async def test_code_repo_add_refuses_another_org(plane) -> None:
    from server.core.errors import AuthInsufficientError

    with pytest.raises(AuthInsufficientError):
        await admin.handle_code_repo_add(CodeRepoAddInput(org="acme", repo="acme/widgets"))


def _platform_admin(**fields: Any) -> AuthInfo:
    """A platform admin's flat token; `fields` scope it or make it act for a subject."""
    return AuthInfo(
        **{
            "subject": "ops@x",
            "org": ORG,
            "namespaces": ("*",),
            "roles": (Role.PLATFORM_ADMIN,),
            "is_service_account": True,
            **fields,
        }
    )


async def _add_side_calls(source: str) -> tuple[Any, Any, Any]:
    """The three ops that start a remote job or add an index, as one caller runs them:
    list a remote's branches, add the repository, add a branch to `source`."""
    listed = await admin.handle_code_repo_remote_branches(
        CodeRepoRemoteBranchesInput(org=ORG, repo="acme/widgets")
    )
    added = await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main")
    )
    branch = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace=source, branch="release/1.2")
    )
    return listed, added, branch


@pytest.fixture
def remote_lists_main(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _branches(repo: str, token: str, **_: Any) -> dict[str, Any]:
        return {"default_branch": "main", "branches": [{"name": "main", "sha": "a" * 40}]}

    monkeypatch.setattr(reg, "remote_branches", _branches)


@pytest.mark.asyncio
async def test_platform_admin_only_refuses_a_member_before_any_probe_or_remote_job(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY a member gets the authorization
    error from each op that starts a remote job or adds an index: the sandbox is not
    probed, the remote is not asked and nothing is registered."""
    from server.code.app.index import sandbox
    from server.settings import settings

    def no_probe() -> bool:
        raise AssertionError("a refused caller starts no sandbox probe")

    async def no_remote_job(*_a: Any, **_k: Any) -> str:
        raise AssertionError("a refused caller starts no remote job")

    monkeypatch.setattr(settings, "code_self_service_platform_admin_only", True)
    monkeypatch.setattr(sandbox, "sandbox_available", no_probe)
    monkeypatch.setattr(reg, "remote_has_branch", no_remote_job)
    monkeypatch.setattr(reg, "remote_branches", no_remote_job)
    calls = [
        (
            admin.handle_code_repo_remote_branches,
            CodeRepoRemoteBranchesInput(org=ORG, repo="acme/widgets"),
        ),
        (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main")),
        (
            admin.handle_code_repo_add_branch,
            CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8"),
        ),
    ]
    for handler, request in calls:
        with pytest.raises(AuthInsufficientError) as ei:
            await handler(request)
        detail = ei.value.to_detail()
        assert detail["code"] == "AUTH_INSUFFICIENT"
        assert "LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY" in detail["message"]
    assert plane.ch.inserted == []


@pytest.mark.asyncio
async def test_platform_admin_only_admits_a_platform_admin_to_the_three_ops(
    plane, remote_lists_main, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "code_self_service_platform_admin_only", True)
    set_current_auth(_platform_admin())
    listed, added, branch = await _add_side_calls("code-widgets")
    assert listed.default_branch == "main"
    assert (added.namespace, added.my_role) == ("code-widgets", "admin")
    assert branch.namespace == "code-widgets-release-1-2"
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    assert [r["created_by"] for r in rows] == ["ops@x", "ops@x"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "auth",
    [
        _platform_admin(ns_roles=(("code-widgets", "admin"),)),
        _platform_admin(subject="alice@x", impersonated_by="gateway@x"),
        _platform_admin(roles=(Role.ORG_ADMIN,)),
    ],
    ids=["scoped-token", "acting-for-a-subject", "org-admin"],
)
async def test_platform_admin_only_counts_the_role_on_a_flat_token_of_its_own_subject(
    plane, monkeypatch: pytest.MonkeyPatch, auth: AuthInfo
) -> None:
    """A scoped token's authority is its namespaces, and a trusted caller's role is
    not the subject's it acts for: neither adds a repository as a platform admin."""
    from server.settings import settings

    monkeypatch.setattr(settings, "code_self_service_platform_admin_only", True)
    set_current_auth(auth)
    request = CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main")
    with pytest.raises(AuthInsufficientError, match="LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY"):
        await admin.handle_code_repo_add(request)
    assert plane.ch.inserted == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "value"),
    [("auth_required", False), ("identity_provider", "single-user")],
    ids=["auth-not-required", "single-user"],
)
async def test_platform_admin_only_passes_a_call_without_a_principal_where_auth_is_off(
    plane, remote_lists_main, monkeypatch: pytest.MonkeyPatch, field: str, value: Any
) -> None:
    """With auth off no transport asks for a token: a call without one carries no
    principal and there is no caller to refuse, so the three ops run as without the
    setting."""
    from server.settings import settings

    monkeypatch.setattr(settings, field, value)
    monkeypatch.setattr(settings, "code_self_service_platform_admin_only", True)
    set_current_auth(None)
    listed, added, branch = await _add_side_calls("code-widgets")
    assert listed.default_branch == "main"
    assert (added.namespace, branch.namespace) == ("code-widgets", "code-widgets-release-1-2")


@pytest.mark.asyncio
async def test_platform_admin_only_refuses_a_call_without_a_principal_where_auth_is_on(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A call that reaches a handler with no principal, on a deployment whose auth is
    on, is no platform admin's: each of the three ops answers the authorization error
    before the sandbox probe and any remote job, as it does to a member."""
    from server.code.app.index import sandbox
    from server.settings import settings

    def no_probe() -> bool:
        raise AssertionError("a refused caller starts no sandbox probe")

    async def no_remote_job(*_a: Any, **_k: Any) -> str:
        raise AssertionError("a refused caller starts no remote job")

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(settings, "identity_provider", "")
    monkeypatch.setattr(settings, "code_self_service_platform_admin_only", True)
    monkeypatch.setattr(sandbox, "sandbox_available", no_probe)
    monkeypatch.setattr(reg, "remote_has_branch", no_remote_job)
    monkeypatch.setattr(reg, "remote_branches", no_remote_job)
    set_current_auth(None)
    calls = [
        (
            admin.handle_code_repo_remote_branches,
            CodeRepoRemoteBranchesInput(org=ORG, repo="acme/widgets"),
        ),
        (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main")),
        (
            admin.handle_code_repo_add_branch,
            CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8"),
        ),
    ]
    for handler, request in calls:
        with pytest.raises(AuthInsufficientError) as ei:
            await handler(request)
        assert "LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY" in ei.value.to_detail()["message"]
    assert not [t for t, _ in plane.ch.inserted if t in ("loom.code_repos", "loom.namespaces")]


@pytest.mark.asyncio
async def test_the_git_waiver_admits_the_three_ops_without_the_sandbox(
    plane, remote_lists_main, monkeypatch: pytest.MonkeyPatch
) -> None:
    """LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED lifts the SANDBOX_UNAVAILABLE refusal of
    the three ops. Each still probes off the event loop: the remote job that follows
    asks the probe on the loop, which must find the answer cached."""
    import threading

    from server.code.app.index import sandbox
    from server.settings import settings

    probes: list[threading.Thread] = []

    def probe() -> bool:
        probes.append(threading.current_thread())
        return False

    monkeypatch.setattr(sandbox, "sandbox_available", probe)
    monkeypatch.setattr(settings, "code_self_service_platform_admin_only", True)
    monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", True)
    set_current_auth(_platform_admin())
    listed, added, branch = await _add_side_calls("code-widgets")
    assert listed.default_branch == "main" and added.index_stage == "queued"
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    assert [r["git_branch"] for r in rows] == ["main", "release/1.2"]
    assert branch.namespace == "code-widgets-release-1-2"
    assert len(probes) == 3 and threading.main_thread() not in probes


@pytest.mark.asyncio
async def test_with_auth_off_the_waiver_path_reaches_the_remote_a_request_names(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With auth off the handler has no caller to refuse: with both settings on and
    no sandbox the add asks the remote the request names and registers the entry.
    The settings stop it instead: the waiver does not load with auth off (the load
    test in test_repo_job_sandbox.py)."""
    from server.code.app.index import sandbox
    from server.settings import settings

    asked: list[str] = []

    async def _remote(
        repo: str, branch: str, token: str, *, git_remote: str = "", proxy_identity: str = ""
    ) -> str:
        asked.append(git_remote)
        return "abc123def456" + "0" * 28

    monkeypatch.setattr(reg, "remote_has_branch", _remote)
    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(settings, "auth_required", False)
    monkeypatch.setattr(settings, "code_self_service_platform_admin_only", True)
    monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", True)
    set_current_auth(None)
    remote = "https://git.example:8443/acme/widgets.git"
    out = await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo=remote, branch="main"))
    assert asked == [remote]
    assert (out.namespace, out.index_stage) == ("code-widgets", "queued")


@pytest.mark.asyncio
async def test_code_repo_add_branch_inherits_the_repository(plane) -> None:
    await admin.handle_code_repo_add(
        CodeRepoAddInput(
            org=ORG, repo="acme/widgets", branch="main", join_policy="open", path_prefixes=["src/"]
        )
    )
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    assert out.namespace == "code-widgets-release-1-2" and out.join_policy == "open"
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    assert rows[-1]["path_prefixes"] == ["src/"] and rows[-1]["git_branch"] == "release/1.2"
    assert [r["row_kind"] for r in rows] == ["page", "page"]
    assert [r["base_namespace"] for r in rows] == ["", "code-widgets"]
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="not-a-repo", branch="x")
        )
    assert ei.value.to_detail()["code"] == "NOT_A_REPO"


def _erasing(plane: Any, namespace: str) -> None:
    plane.erasing.append(
        {
            "erasure_id": "era-9",
            "scope_type": "namespace_list",
            "scope_value": json.dumps({"namespaces": [namespace], "external": False}),
        }
    )


def _written(plane: Any) -> bool:
    return any(t == "loom.code_repos" for t, _ in plane.ch.inserted) or bool(plane.grants)


@pytest.mark.asyncio
async def test_an_add_over_an_unfinished_erasure_is_refused_before_anything_is_written(
    plane,
) -> None:
    _erasing(plane, "code-widgets")
    with pytest.raises(ErasureRunningError, match="erasure era-9"):
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
        )
    assert not _written(plane) and plane.states == []


@pytest.mark.asyncio
async def test_an_extra_branch_over_an_unfinished_erasure_is_skipped_with_the_erasure(
    plane,
) -> None:
    _erasing(plane, "code-widgets-dev")
    out = await admin.handle_code_repo_add(
        CodeRepoAddInput(
            org=ORG, repo="acme/widgets", branch="main", join_policy="open", branches=["dev"]
        )
    )
    assert out.namespace == "code-widgets" and out.also == []
    assert [s["branch"] for s in out.skipped] == ["dev"]
    assert "being erased (erasure era-9)" in out.skipped[0]["reason"]
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    assert [r["git_branch"] for r in rows] == ["main"]


@pytest.mark.asyncio
async def test_an_add_branch_over_an_unfinished_erasure_is_refused(plane) -> None:
    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    _erasing(plane, "code-widgets-dev")
    with pytest.raises(ErasureRunningError):
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="dev")
        )
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    assert [r["git_branch"] for r in rows] == ["main"]


def _link_rows(plane: Any) -> list[tuple[str, str, str, str]]:
    from server.tracker.app import binding

    keys = (binding.OVERRIDE_KEY, binding.BRANCH_OF_KEY)
    return [r for r in plane.states if r[2] in keys]


@pytest.fixture
def links(monkeypatch):
    from server.tracker.app import binding

    async def _no_refresh(**_: Any) -> None:
        return None

    monkeypatch.setattr(binding, "refresh_overrides", _no_refresh)
    binding.reset_overrides_for_tests()
    yield binding
    binding.reset_overrides_for_tests()


@pytest.mark.asyncio
async def test_a_branch_of_an_operator_repository_follows_the_operator_map(
    plane, links, monkeypatch
) -> None:
    """The operator's glob links only operator entries; a branch added through
    self-service is a registry entry that names its source, and reads the source's
    links when read, so a glob the operator removes stops linking it too."""
    from server.settings import settings

    monkeypatch.setattr(
        settings, "tracker_code_namespace_bindings_json", '{"code-clickhouse*": "tracker-ch"}'
    )
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )
    assert out.namespace == "code-clickhouse-26-8"
    rows = _link_rows(plane)
    assert rows == [(ORG, "code-clickhouse-26-8", links.BRANCH_OF_KEY, "code-clickhouse")]
    branch = "code-clickhouse-26-8"
    assert links.tracker_namespaces_for(ORG, branch) == []  # the glob alone does not reach it
    links.reset_overrides_for_tests(branches={(o, n): v for o, n, _k, v in rows})
    assert links.tracker_namespaces_for(ORG, branch) == ["tracker-ch"]
    assert links.tracker_namespaces_for("other-org", branch) == []
    monkeypatch.setattr(settings, "tracker_code_namespace_bindings_json", "")
    assert links.tracker_namespaces_for(ORG, branch) == []


@pytest.mark.asyncio
async def test_a_branch_copies_its_self_service_source_s_maintainer_link(plane, links) -> None:
    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    plane.stored[(ORG, "code-widgets", links.OVERRIDE_KEY)] = "tracker-w,tracker-desk"
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    assert _link_rows(plane) == [
        (ORG, "code-widgets-release-1-2", links.OVERRIDE_KEY, "tracker-w,tracker-desk"),
    ]  # no `qa_branch_of`: a self-service root is never followed


@pytest.mark.asyncio
async def test_a_branch_of_a_self_service_source_ignores_an_operator_entry_of_its_name(
    plane, links, monkeypatch
) -> None:
    """The operator may later configure the self-service source's name; its branch, whose
    admin never needed the operator entry's admin, must not start reading the map."""
    from server.settings import settings

    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    assert _link_rows(plane) == []
    monkeypatch.setattr(
        settings, "tracker_code_namespace_bindings_json", '{"code-widgets*": "tracker-w"}'
    )
    monkeypatch.setattr(
        settings,
        "code_repos_json",
        json.dumps([{"org": ORG, "namespace": "code-widgets", "repo": "acme/widgets"}]),
    )
    # The entry is skipped: the member's namespace stays theirs and reads no map.
    assert links.tracker_namespaces_for(ORG, "code-widgets") == []
    assert links.tracker_namespaces_for(ORG, "code-widgets-release-1-2") == []


@pytest.mark.asyncio
async def test_a_branch_of_a_cleared_operator_source_copies_no_qa_binding(plane, links) -> None:
    plane.stored[(ORG, "code-clickhouse", links.OVERRIDE_KEY)] = ""
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )
    assert [r[2] for r in _link_rows(plane)] == [links.BRANCH_OF_KEY]
    # the branch reads the source, whose cleared row closes the glob for both
    links.reset_overrides_for_tests(
        {(ORG, "code-clickhouse"): ""}, branches={(ORG, "code-clickhouse-26-8"): "code-clickhouse"}
    )
    assert links.tracker_namespaces_for(ORG, "code-clickhouse-26-8") == []


@pytest.mark.asyncio
async def test_a_failed_link_write_leaves_the_branch_registered(plane, links, monkeypatch) -> None:
    import server.code.store.index as code_repo_mod

    # a branch of the operator root with links of its own, then a branch of that branch
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )
    plane.stored[(ORG, "code-clickhouse-26-8", links.OVERRIDE_KEY)] = "tracker-w"
    real = code_repo_mod.CodeRepo.set_state

    async def _boom(self, org, ns, key, value, detail=""):
        if key == links.OVERRIDE_KEY:
            raise RuntimeError("down")
        return await real(self, org, ns, key, value, detail)

    monkeypatch.setattr(code_repo_mod.CodeRepo, "set_state", _boom)
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse-26-8", branch="26.9")
    )
    assert out.namespace == "code-clickhouse-26-9"
    # the copy failed, so no qa_branch_of after it: the branch does not follow the root
    assert [r for r in _link_rows(plane) if r[1] == "code-clickhouse-26-9"] == []


@pytest.mark.asyncio
async def test_a_failed_source_read_leaves_the_branch_off_the_operator_root(
    plane, links, monkeypatch
) -> None:
    """B1 is a branch of an operator repository; reading B1's own row fails while B2 is
    added from it. qa_branch_of is written last, so B2 does not follow the root."""
    import server.code.store.index as code_repo_mod
    from server.settings import settings

    monkeypatch.setattr(
        settings, "tracker_code_namespace_bindings_json", '{"code-clickhouse*": "tracker-ch"}'
    )
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )

    real = code_repo_mod.CodeRepo.get_state_or_none

    async def _boom(self, org: str, ns: str, key: str) -> str | None:
        if ns == "code-clickhouse-26-8" and key == links.OVERRIDE_KEY:
            raise RuntimeError("down")  # B1's own row, read for B2
        return await real(self, org, ns, key)

    monkeypatch.setattr(code_repo_mod.CodeRepo, "get_state_or_none", _boom)
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse-26-8", branch="26.9")
    )
    rows = _link_rows(plane)
    assert [r for r in rows if r[1] == "code-clickhouse-26-9"] == []
    links.reset_overrides_for_tests(branches={(o, n): v for o, n, k, v in rows})
    assert links.tracker_namespaces_for(ORG, "code-clickhouse-26-9") == []


@pytest.mark.asyncio
async def test_a_cleared_self_service_source_copies_its_empty_row(plane, links) -> None:
    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    plane.stored[(ORG, "code-widgets", links.OVERRIDE_KEY)] = ""
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    assert _link_rows(plane) == [
        (ORG, "code-widgets-release-1-2", links.OVERRIDE_KEY, ""),
    ]  # no `qa_branch_of`: a self-service root is never followed


@pytest.mark.asyncio
async def test_a_branch_of_an_unlinked_repository_copies_no_qa_binding(
    plane, links, monkeypatch
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "tracker_code_namespace_bindings_json", "")
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )
    assert [r[2] for r in _link_rows(plane)] == [links.BRANCH_OF_KEY]
    links.reset_overrides_for_tests(branches={(ORG, "code-clickhouse-26-8"): "code-clickhouse"})
    assert links.tracker_namespaces_for(ORG, "code-clickhouse-26-8") == []


@pytest.mark.asyncio
async def test_a_clear_on_the_operator_source_reaches_its_branch(plane, links) -> None:
    """An operator source's own link is followed, never copied: a copy would win over
    following, and a later clear on the source would not reach the branch."""
    plane.stored[(ORG, "code-clickhouse", links.OVERRIDE_KEY)] = "tracker-x"
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )
    branch = "code-clickhouse-26-8"
    assert [r[2] for r in _link_rows(plane)] == [links.BRANCH_OF_KEY]
    rows = {(ORG, branch): "code-clickhouse"}
    links.reset_overrides_for_tests({(ORG, "code-clickhouse"): "tracker-x"}, branches=rows)
    assert links.tracker_namespaces_for(ORG, branch) == ["tracker-x"]
    links.reset_overrides_for_tests({(ORG, "code-clickhouse"): ""}, branches=rows)
    assert links.tracker_namespaces_for(ORG, branch) == []


@pytest.mark.asyncio
async def test_a_branch_of_a_branch_names_the_root_repository(plane, links) -> None:
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse-26-8", branch="26.9")
    )
    assert [r for r in _link_rows(plane) if r[2] == links.BRANCH_OF_KEY] == [
        (ORG, "code-clickhouse-26-8", links.BRANCH_OF_KEY, "code-clickhouse"),
        (ORG, "code-clickhouse-26-9", links.BRANCH_OF_KEY, "code-clickhouse"),
    ]


@pytest.mark.asyncio
async def test_a_branch_of_a_cleared_branch_stays_cleared(plane, links, monkeypatch) -> None:
    """B1 follows the operator root; its maintainer clears it; B2 added from B1 keeps
    B1's cleared row instead of following the root again."""
    from server.settings import settings

    monkeypatch.setattr(
        settings, "tracker_code_namespace_bindings_json", '{"code-clickhouse*": "tracker-ch"}'
    )
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )
    plane.stored[(ORG, "code-clickhouse-26-8", links.OVERRIDE_KEY)] = ""
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse-26-8", branch="26.9")
    )
    b2 = [r for r in _link_rows(plane) if r[1] == "code-clickhouse-26-9"]
    assert b2 == [
        (ORG, "code-clickhouse-26-9", links.OVERRIDE_KEY, ""),
        (ORG, "code-clickhouse-26-9", links.BRANCH_OF_KEY, "code-clickhouse"),
    ]
    links.reset_overrides_for_tests(
        {(ORG, "code-clickhouse-26-9"): ""},
        branches={(ORG, "code-clickhouse-26-9"): "code-clickhouse"},
    )
    assert links.tracker_namespaces_for(ORG, "code-clickhouse-26-9") == []


@pytest.mark.asyncio
async def test_an_operator_source_s_own_branch_row_does_not_pick_the_root(plane, links) -> None:
    plane.stored[(ORG, "code-clickhouse", links.BRANCH_OF_KEY)] = "code-elsewhere"
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )
    assert _link_rows(plane) == [
        (ORG, "code-clickhouse-26-8", links.BRANCH_OF_KEY, "code-clickhouse")
    ]


def _last_rows(plane: Any, namespace: str) -> tuple[dict[Any, str], dict[Any, str]]:
    """The snapshot the store would hold for `namespace`: the last row per key."""
    from server.tracker.app import binding

    over: dict[Any, str] = {}
    branches: dict[Any, str] = {}
    for org, ns, key, value in plane.states:
        if ns != namespace:
            continue
        if key == binding.OVERRIDE_KEY:
            over[(org, ns)] = value
        elif key == binding.BRANCH_OF_KEY:
            branches[(org, ns)] = value
    return over, branches


@pytest.mark.asyncio
async def test_a_branch_re_added_under_a_removed_name_drops_the_old_rows(
    plane, links, monkeypatch
) -> None:
    """A removal on an earlier build writes no clear, and the purge is detached: the old
    namespace's rows are still there when the same name is registered again."""
    from server.settings import settings

    monkeypatch.setattr(
        settings, "tracker_code_namespace_bindings_json", '{"code-clickhouse*": "tracker-ch"}'
    )
    branch = "code-clickhouse-26-8"
    plane.stored[(ORG, branch, links.BRANCH_OF_KEY)] = "code-old"
    plane.stored[(ORG, branch, links.OVERRIDE_KEY)] = "tracker-old"
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
    )
    over, branches = _last_rows(plane, branch)
    assert over == {(ORG, branch): ""} and branches == {(ORG, branch): "code-clickhouse"}
    links.reset_overrides_for_tests(
        {(ORG, branch): "tracker-old"} | over, branches={(ORG, branch): "code-old"} | branches
    )
    assert links.tracker_namespaces_for(ORG, branch) == []  # never the old link


@pytest.mark.asyncio
async def test_a_repository_re_added_under_a_removed_name_drops_the_old_rows(plane, links) -> None:
    plane.stored[(ORG, "code-widgets", links.BRANCH_OF_KEY)] = "code-clickhouse"
    plane.stored[(ORG, "code-widgets", links.OVERRIDE_KEY)] = "tracker-old"
    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    over, branches = _last_rows(plane, "code-widgets")
    assert over == {(ORG, "code-widgets"): ""} and branches == {(ORG, "code-widgets"): ""}


@pytest.mark.asyncio
async def test_a_fresh_name_writes_no_clear(plane, links) -> None:
    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    assert _link_rows(plane) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", ["", None])
async def test_a_re_add_after_a_removal_on_another_replica_drops_the_stale_snapshot_rows(
    plane, stored
) -> None:
    """Another replica removed the name: its rows are emptied ("") or already purged
    (None) in the store, but this replica's snapshot still holds the old link and the
    operator root. Registering the name drops both from the snapshot."""
    from server.tracker.app import binding

    binding.reset_overrides_for_tests(
        {(ORG, "code-widgets"): "tracker-old"},
        branches={(ORG, "code-widgets"): "code-clickhouse"},
    )
    if stored is not None:
        plane.stored[(ORG, "code-widgets", binding.BRANCH_OF_KEY)] = stored
        plane.stored[(ORG, "code-widgets", binding.OVERRIDE_KEY)] = stored
    try:
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
        )
        assert _link_rows(plane) == []  # nothing holds a value, so nothing is written
        assert binding.override_for(ORG, "code-widgets") is None
        assert (ORG, "code-widgets") not in binding._BRANCH_OF
    finally:
        binding.reset_overrides_for_tests()


@pytest.mark.asyncio
async def test_the_link_reads_around_a_registration_read_their_own_writes(
    plane, links, monkeypatch
) -> None:
    """A link the source's maintainer cleared a moment ago must not come back from a
    lagging ClickHouse replica: the stale-row check and the copy read with sequential
    consistency."""
    import server.code.store.index as code_repo_mod
    from server.core import ch as ch_mod

    seen: list[tuple[str, bool]] = []
    repo_cls = code_repo_mod.CodeRepo
    real_get, real_or_none = repo_cls.get_state, repo_cls.get_state_or_none

    async def _get(self: Any, org: str, ns: str, key: str) -> str:
        seen.append((key, ch_mod.sequential_reads_active()))
        return await real_get(self, org, ns, key)

    async def _or_none(self: Any, org: str, ns: str, key: str) -> str | None:
        seen.append((key, ch_mod.sequential_reads_active()))
        return await real_or_none(self, org, ns, key)

    monkeypatch.setattr(repo_cls, "get_state", _get)
    monkeypatch.setattr(repo_cls, "get_state_or_none", _or_none)
    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    link_reads = [on for key, on in seen if key in (links.OVERRIDE_KEY, links.BRANCH_OF_KEY)]
    assert link_reads and all(link_reads)


@pytest.mark.asyncio
async def test_a_branch_of_an_entry_restricted_by_its_directory_row_is_restricted(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The entry's own classification says standard and it is public, but its
    directory row restricts it: the new branch is restricted and not open."""
    from server.auth.directory import ClassificationUnavailable
    from server.core.errors import BackendUnavailableError
    from server.identity.app import namespace_classification as nc

    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    directory = {"state": "restricted"}

    async def is_restricted(org: str, namespace: str) -> bool:
        if directory["state"] == "unreadable":
            raise ClassificationUnavailable(org)
        return directory["state"] == "restricted" and namespace == "code-widgets"

    monkeypatch.setattr(nc, "is_restricted", is_restricted)
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    assert out.join_policy == "approval"
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    assert rows[-1]["classification"] == "restricted"
    assert rows[-1]["join_policy"] == "approval"
    # restricted by a row newer than this process's snapshot
    directory["state"] = "stale"

    async def fresh_row(_ch: Any, org: str, namespace: str) -> dict[str, Any]:
        return {"org": org, "namespace": namespace, "classification": "restricted"}

    monkeypatch.setattr(admin, "_directory_row", fresh_row)
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.4")
    )
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    assert out.join_policy == "approval" and rows[-1]["classification"] == "restricted"
    directory["state"] = "unreadable"

    async def no_remote_call(*_a: Any, **_k: Any) -> str:
        raise AssertionError("an unreadable classification refuses before the remote")

    monkeypatch.setattr(reg, "remote_has_branch", no_remote_call)
    with pytest.raises(BackendUnavailableError):
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.3")
        )
    # an unreadable directory row refuses the same way
    directory["state"] = "stale"

    async def unreadable_row(*_a: Any, **_k: Any) -> dict[str, Any]:
        raise BackendUnavailableError("directory down")

    monkeypatch.setattr(admin, "_directory_row", unreadable_row)
    registered = len(plane.ch.inserted)
    with pytest.raises(BackendUnavailableError):
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.5")
        )
    assert len(plane.ch.inserted) == registered  # nothing registered


@pytest.mark.asyncio
async def test_a_branch_of_a_closed_entry_is_closed(plane, monkeypatch: pytest.MonkeyPatch) -> None:
    """A maintainer closed the repository with `code.repo.set_access`: its new
    branch takes no join requests either."""
    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )

    async def closed_row(_ch: Any, org: str, namespace: str) -> dict[str, Any]:
        return {"org": org, "namespace": namespace, "join_policy": "closed"}

    monkeypatch.setattr(admin, "_directory_row", closed_row)
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    assert out.join_policy == "closed"
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    assert rows[-1]["join_policy"] == "closed"


@pytest.mark.asyncio
async def test_an_extra_branch_past_the_quota_runs_no_remote_job(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The primary branch takes the org's last slot; the extra branch is skipped for
    the quota before any remote job is spent on it."""

    async def active_count(org: str) -> int:
        # 0 before the primary branch is registered, the quota once it is
        registered = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
        return 3 if registered else 0

    asked: list[str] = []

    async def remote_ok(repo: str, branch: str, token: str, **_: Any) -> str:
        asked.append(branch)
        return "abc123def456" + "0" * 28

    monkeypatch.setattr(reg, "active_count", active_count)
    monkeypatch.setattr(reg, "remote_has_branch", remote_ok)
    out = await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", branches=["dev"])
    )
    assert asked == ["main"]
    assert out.skipped == [{"branch": "dev", "reason": "the org's repository quota is reached"}]


@pytest.mark.asyncio
async def test_an_add_taking_back_a_restricted_name_registers_its_other_branches_restricted(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The other branches take the rule the first one was registered with, as
    `code.repo.add_branch` gives a branch of a restricted repository."""
    from datetime import datetime

    import server.identity.app.namespace_classification as nc

    first, other = (
        reg.namespace_for("acme/widgets", "main"),
        reg.namespace_for("acme/widgets", "dev"),
    )
    deleted = {
        "org": ORG,
        "namespace": first,
        "kind": "code",
        "active": False,
        "classification": "restricted",
        "join_policy": "approval",
        "updated_at": datetime(2026, 1, 1),
    }

    async def _row(org: str, namespace: str, **_: Any) -> dict[str, Any] | None:
        return deleted if namespace == first else None

    monkeypatch.setattr("server.identity.app.registration.namespace_row", _row)
    monkeypatch.setattr(admin, "_namespace_taken", AsyncMock(return_value=False))
    try:
        out = await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", branches=["dev"])
        )
    finally:  # the take-back notes the names restricted in this process's snapshot
        nc.reset()
    assert [a["branch"] for a in out.also] == ["dev"]
    entries = {
        r["namespace"]: (r["classification"], r["join_policy"])
        for t, rows in plane.ch.inserted
        if t == "loom.code_repos"
        for r in rows
    }
    assert entries == {first: ("restricted", "approval"), other: ("restricted", "approval")}


@pytest.mark.asyncio
async def test_add_sees_an_entry_another_replica_registered_moments_ago(plane) -> None:
    """The duplicate check reads the registry afresh: an entry written by another
    replica inside the refresh interval is found under another spelling."""
    await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main"))
    plane.ch.inserted.append(
        ("loom.code_repos", [_row(namespace="code-gadget", repo="acme/gadget")])
    )
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="https://www.github.com/acme/gadget", branch="main")
        )
    assert ei.value.to_detail()["code"] == "REPO_EXISTS"


@pytest.mark.asyncio
async def test_add_branch_of_a_configured_entry_waits_for_its_first_index(plane) -> None:
    """Before the backfill the operator may still restrict the entry; a branch added
    then would be a standard self-service index of the same repository."""
    plane.ch.heads.clear()
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="26.8")
        )
    assert ei.value.to_detail()["code"] == "REPO_NOT_INDEXED"
    assert not [t for t, _ in plane.ch.inserted if t == "loom.code_repos"]


@pytest.mark.asyncio
async def test_a_branch_already_indexed_under_another_name_is_refused(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.settings import settings

    entry = {"namespace": "code-ch", "repo": "ClickHouse/ClickHouse", "git_branch": "master"}
    monkeypatch.setattr(settings, "code_repos_json", json.dumps([entry]))
    reg.reset_for_tests()
    monkeypatch.setattr(repos, "_registry_loaded", True)  # as a read leaves it
    plane.ch.heads["code-ch"] = "a" * 40
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-ch", branch="master")
        )
    # the namespace that holds it may be restricted: the refusal does not name it
    assert ei.value.to_detail()["code"] == "REPO_EXISTS" and "code-ch" not in str(ei.value)
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="clickhouse/clickhouse", branch="master")
        )
    assert ei.value.to_detail()["code"] == "REPO_EXISTS" and "code-ch" not in str(ei.value)
    out = await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="ClickHouse/ClickHouse", branch="26.8", branches=["master"])
    )
    assert out.skipped == [{"branch": "master", "reason": "already indexed here"}]
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    assert [r["git_branch"] for r in rows] == ["26.8"]


@pytest.mark.asyncio
async def test_a_configured_entry_on_another_host_is_matched_by_its_remote(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.settings import settings

    entry = {
        "namespace": "code-internal-tool",
        "repo": "group/tool",
        "git_remote": "https://gitlab.com/group/tool.git",
        "git_branch": "main",
    }
    monkeypatch.setattr(settings, "code_repos_json", json.dumps([entry]))
    reg.reset_for_tests()
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="https://gitlab.com/group/tool", branch="main")
        )
    assert ei.value.to_detail()["code"] == "REPO_EXISTS"


def _two_spellings(monkeypatch: pytest.MonkeyPatch, plane: Any) -> None:
    """Two operator entries of one repository, the second named freely."""
    from server.settings import settings

    entries = [
        {
            "namespace": "code-ch",
            "repo": "ClickHouse/ClickHouse",
            "git_remote": "https://github.com/ClickHouse/ClickHouse.git",
            "git_branch": "master",
        },
        {
            "namespace": "code-ch-lts",
            "repo": "clickhouse-lts",
            "git_remote": "https://www.github.com/clickhouse/clickhouse",
            "git_branch": "26.3",
        },
    ]
    monkeypatch.setattr(settings, "code_repos_json", json.dumps(entries))
    reg.reset_for_tests()
    plane.ch.heads.update({"code-ch": "a" * 40, "code-ch-lts": "b" * 40})


@pytest.mark.asyncio
async def test_add_branch_finds_a_branch_held_by_an_entry_spelled_differently(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    _two_spellings(monkeypatch, plane)
    for ns, branch in (("code-ch", "26.3"), ("code-ch-lts", "master")):
        with pytest.raises(ValidationError) as ei:
            await admin.handle_code_repo_add_branch(
                CodeRepoAddBranchInput(org=ORG, namespace=ns, branch=branch)
            )
        assert ei.value.to_detail()["code"] == "REPO_EXISTS"
    assert not [t for t, _ in plane.ch.inserted if t == "loom.code_repos"]


@pytest.mark.asyncio
async def test_an_entry_is_known_by_its_remote_not_its_free_name(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An entry named `group/tool` whose remote is on another host is not the GitHub
    repository of that name."""
    from server.settings import settings

    entry = {
        "namespace": "code-internal-tool",
        "repo": "group/tool",
        "git_remote": "https://gitlab.com/group/tool.git",
        "git_branch": "main",
    }
    monkeypatch.setattr(settings, "code_repos_json", json.dumps([entry]))
    reg.reset_for_tests()
    out = await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="group/tool", branch="main")
    )
    assert out.namespace == "code-tool"


@pytest.mark.asyncio
async def test_a_caller_who_cannot_read_the_remote_learns_nothing_of_the_index(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    _two_spellings(monkeypatch, plane)
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(
            CodeRepoAddInput(
                org=ORG, repo="ClickHouse/ClickHouse", branch="master", access_token="no-access"
            )
        )
    assert ei.value.to_detail()["code"] == "REMOTE_REFUSED"
    out = await admin.handle_code_repo_add(
        CodeRepoAddInput(
            org=ORG,
            repo="ClickHouse/ClickHouse",
            branch="26.8",
            branches=["master", "26.3", "26.7"],
            access_token="",
        )
    )
    held = [b for b in out.skipped if b["reason"] == "already indexed here"]
    assert [b["branch"] for b in held] == ["master", "26.3"]


@pytest.mark.asyncio
async def test_remote_branches_lists_a_branch_held_under_another_name_without_its_namespace(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The picker learns the branch is taken; the namespace that holds it is named only
    to a caller who may read it."""
    from types import SimpleNamespace as NS

    import server.auth.authz as authz

    _two_spellings(monkeypatch, plane)

    async def _branches(repo: str, token: str, **_: Any) -> dict[str, Any]:
        names = ["master", "26.3", "26.8"]
        return {"default_branch": "master", "branches": [{"name": n} for n in names]}

    monkeypatch.setattr(reg, "remote_branches", _branches)

    async def _in_scope(org: str, ns: str, *a: Any, **k: Any) -> bool:
        return ns == "code-ch"

    monkeypatch.setattr(authz, "row_reach", _in_scope)
    out = await admin.handle_code_repo_remote_branches(
        NS(org=ORG, repo="https://github.com/clickhouse/ClickHouse.git", access_token="")
    )
    assert out.indexed == [
        {"branch": "26.3", "namespace": ""},  # code-ch-lts: not readable by this caller
        {"branch": "master", "namespace": "code-ch"},
    ]
    assert "26.3" not in out.suggested

    async def _unverified(org: str, ns: str, *a: Any, **k: Any) -> bool | None:
        return True if ns == "code-ch" else None

    # a grant that could not be read: the namespace is not named, and the answer says so
    from server.observability import degradations

    monkeypatch.setattr(authz, "row_reach", _unverified)
    degradations.begin()
    out = await admin.handle_code_repo_remote_branches(
        NS(org=ORG, repo="https://github.com/clickhouse/ClickHouse.git", access_token="")
    )
    assert out.indexed[0] == {"branch": "26.3", "namespace": ""}
    assert degradations.current() == ["identity: branch_namespace_unverified"]


@pytest.mark.asyncio
async def test_the_entry_not_the_namespace_name_is_what_refuses(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`code-ch` is not the name `namespace_for` gives ClickHouse@master (`code-clickhouse`),
    so the derived name is free and only the entry check can refuse; its remote is
    spelled with a dot segment as well."""
    from server.settings import settings

    entry = {
        "namespace": "code-ch",
        "repo": "ch",
        "git_remote": "https://github.com/ClickHouse/./ClickHouse.git",
        "git_branch": "master",
    }
    monkeypatch.setattr(settings, "code_repos_json", json.dumps([entry]))
    reg.reset_for_tests()
    monkeypatch.setattr(repos, "_registry_loaded", True)  # as a read leaves it
    plane.ch.heads["code-ch"] = "a" * 40
    assert not await admin._namespace_taken(
        ORG, reg.namespace_for("ClickHouse/ClickHouse", "master")
    )
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="ClickHouse/ClickHouse", branch="master")
        )
    assert "is already indexed here; join it instead" in str(ei.value)
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-ch", branch="master")
        )
    assert str(ei.value).endswith("is already indexed here")


@pytest.mark.asyncio
async def test_a_remote_check_runs_in_the_sandbox_without_the_servers_ssh_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sandbox builds the job: an empty HOME, no agent socket, and no mount of the
    server's HOME or a directory above it, so an ssh remote answers only to what the
    caller can reach, never to a key of the server's."""
    from server.code.app.index import sandbox
    from server.code.app.index.sandbox import JobResult

    seen: dict[str, Any] = {}

    async def _exec(*argv: Any, env: Any = None, **_: Any) -> Any:
        seen.update(argv=list(argv), env=dict(env))
        return SimpleNamespace()

    async def _result(proc: Any, job: Any, secrets: Any) -> Any:
        return JobResult(0, b"abc123\trefs/heads/main\n", b"")

    monkeypatch.setenv("SSH_AUTH_SOCK", "/run/user/1000/agent.sock")
    monkeypatch.setattr(sandbox, "sandbox_available", lambda: True)
    monkeypatch.setattr(sandbox, "_SEATBELT", False)  # bwrap's mounts, on any host
    monkeypatch.setattr(sandbox, "_seccomp_fd", lambda: os.open(os.devnull, os.O_RDONLY))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", _exec)
    monkeypatch.setattr(sandbox, "_result", _result)
    remote = "ssh://git@github.com/acme/widget.git"
    assert await reg.remote_has_branch("acme/widget", "main", "", git_remote=remote) == "abc123"
    argv, env = seen["argv"], seen["env"]
    assert "ls-remote" in argv and remote in argv
    assert env["HOME"] == "/tmp/home"
    assert not {"SSH_AUTH_SOCK", "GIT_SSH", "SSH_ASKPASS"} & set(env)
    assert "ProxyCommand" in env["GIT_SSH_COMMAND"] and "-i " not in env["GIT_SSH_COMMAND"]
    assert any(argv[i : i + 2] == ["--dir", "/tmp/home"] for i in range(len(argv)))
    home = Path.home().absolute()
    sources = [Path(argv[i + 1]) for i, a in enumerate(argv) if a in ("--bind", "--ro-bind")]
    # a python under HOME (a uv-managed one) may be mounted, never HOME or ~/.ssh; ssh
    # finds ~/.ssh through the user database, so its home counts as well
    passwd_home = Path(pwd.getpwuid(os.getuid()).pw_dir)
    assert sources
    for ssh in {home / ".ssh", passwd_home / ".ssh"}:
        assert not [src for src in sources if ssh.is_relative_to(src)]


@pytest.mark.asyncio
async def test_an_add_without_the_sandbox_is_refused(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.code.app.index import sandbox

    monkeypatch.setattr(sandbox, "sandbox_available", lambda: False)
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main")
        )
    assert ei.value.to_detail()["code"] == "SANDBOX_UNAVAILABLE"
    assert not [t for t, _ in plane.ch.inserted if t == "loom.code_repos"]


# --- git proxy identity -----------------------------------------------------------------

IDENTITY = "acme.widgets-indexer"


def _probes(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The identity each remote read of an add was made under."""
    under: list[str] = []

    async def _has_branch(repo: str, branch: str, token: str, **kw: Any) -> str:
        under.append(kw["proxy_identity"])
        return "abc123def456" + "0" * 28

    async def _branches(repo: str, token: str, **kw: Any) -> dict[str, Any]:
        under.append(kw["proxy_identity"])
        return {"default_branch": "main", "branches": [{"name": "main", "sha": "a" * 40}]}

    monkeypatch.setattr(reg, "remote_has_branch", _has_branch)
    monkeypatch.setattr(reg, "remote_branches", _branches)
    return under


def _registered(plane: Any) -> list[dict[str, Any]]:
    return [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]


@pytest.mark.asyncio
async def test_a_platform_admin_s_add_stores_the_git_proxy_identity_and_reads_the_remote_under_it(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.unit.principals import acting_as

    under = _probes(monkeypatch)
    with acting_as(_platform_admin()):
        await admin.handle_code_repo_add(
            CodeRepoAddInput(
                org=ORG, repo="acme/widgets", git_proxy_identity=IDENTITY, branches=["release/1.2"]
            )
        )
    # the default branch's discovery, its probe, then the extra branch's probe
    assert under == [IDENTITY] * 3
    assert [r["git_proxy_identity"] for r in _registered(plane)] == [IDENTITY] * 2
    listed = [c for c in repos.configured_repos() if c.repo == "acme/widgets"]
    assert {c.git_proxy_identity for c in listed} == {IDENTITY} and len(listed) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "caller",
    [
        {"roles": (Role.VIEWER,)},
        {"roles": (Role.ORG_ADMIN,)},
        {"roles": (Role.PLATFORM_ADMIN,), "ns_roles": (("code-widgets", "admin"),)},
        {"roles": (Role.PLATFORM_ADMIN,), "impersonated_by": "sa:gateway"},
    ],
    ids=["a member", "an org admin", "a scoped token", "an admin acting for someone else"],
)
async def test_only_a_platform_admin_names_a_git_proxy_identity(
    plane, monkeypatch: pytest.MonkeyPatch, caller: dict[str, Any]
) -> None:
    from tests.unit.principals import acting_as

    under = _probes(monkeypatch)
    auth = AuthInfo(
        subject="alice@x", org=ORG, namespaces=("personal",), is_service_account=False, **caller
    )
    with acting_as(auth):
        with pytest.raises(AuthInsufficientError, match="git_proxy_identity"):
            await admin.handle_code_repo_add(
                CodeRepoAddInput(org=ORG, repo="acme/widgets", git_proxy_identity=IDENTITY)
            )
        with pytest.raises(AuthInsufficientError, match="git_proxy_identity"):
            await admin.handle_code_repo_remote_branches(
                CodeRepoRemoteBranchesInput(
                    org=ORG, repo="acme/widgets", git_proxy_identity=IDENTITY
                )
            )
    # refused before any remote job and before any write
    assert under == [] and _registered(plane) == []


def test_a_caller_without_a_principal_names_an_identity_only_where_auth_is_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With auth off the single user is the operator. With auth on, a caller no
    principal was bound for (an MCP endpoint left open on loopback) is nobody."""
    from server.settings import settings
    from tests.unit.principals import acting_as

    with acting_as(None):
        monkeypatch.setattr(type(settings), "auth_actually_required", lambda _self: False)
        admin._require_git_proxy_admin(IDENTITY, "refused")
        admin._require_git_proxy_admin("", "refused")
        monkeypatch.setattr(type(settings), "auth_actually_required", lambda _self: True)
        admin._require_git_proxy_admin("", "refused")  # naming none is anyone's
        with pytest.raises(AuthInsufficientError, match="refused"):
            admin._require_git_proxy_admin(IDENTITY, "refused")


@pytest.mark.asyncio
async def test_a_platform_admin_lists_a_remote_s_branches_under_the_identity(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.unit.principals import acting_as

    under = _probes(monkeypatch)
    with acting_as(_platform_admin()):
        out = await admin.handle_code_repo_remote_branches(
            CodeRepoRemoteBranchesInput(org=ORG, repo="acme/widgets", git_proxy_identity=IDENTITY)
        )
    assert under == [IDENTITY] and out.default_branch == "main"


@pytest.mark.asyncio
async def test_a_branch_inherits_the_git_proxy_identity_and_only_a_platform_admin_adds_it(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.unit.principals import acting_as

    under = _probes(monkeypatch)
    branch = CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    with acting_as(_platform_admin()):
        await admin.handle_code_repo_add(
            CodeRepoAddInput(
                org=ORG, repo="acme/widgets", branch="main", git_proxy_identity=IDENTITY
            )
        )
    # The fixture's caller maintains the namespace; the identity is not theirs to pass on.
    with pytest.raises(AuthInsufficientError, match="code-widgets carries a git proxy identity"):
        await admin.handle_code_repo_add_branch(branch)
    assert len(_registered(plane)) == 1
    with acting_as(_platform_admin()):
        await admin.handle_code_repo_add_branch(branch)
    assert under == [IDENTITY] * 2
    assert [r["git_proxy_identity"] for r in _registered(plane)] == [IDENTITY] * 2


@pytest.mark.parametrize("identity", ["acme:widgets", "two words", "a/b", "x" * 129, "ok\n"])
def test_a_git_proxy_identity_outside_its_shape_is_refused_on_the_wire(identity: str) -> None:
    from pydantic import ValidationError as WireError

    for model in (CodeRepoAddInput, CodeRepoRemoteBranchesInput):
        with pytest.raises(WireError, match="git_proxy_identity"):
            model(org=ORG, repo="acme/widgets", git_proxy_identity=identity)
        assert model(org=ORG, repo="acme/widgets").git_proxy_identity == ""


# --- a branch added from the page reuses its source's vectors -----------------------------


def test_row_to_config_reuses_the_vectors_of_the_namespace_a_branch_was_added_from() -> None:
    assert reg.row_to_config(_row()).embed_reuse_from == ""
    assert reg.row_to_config(_row(base_namespace="")).embed_reuse_from == ""
    assert (
        reg.row_to_config(_row(base_namespace="code-acme-main")).embed_reuse_from
        == "code-acme-main"
    )


class _SliceRepo:
    """Enough of the code repository for the real `index_slice` and `ingest_file`: the chunk
    rows written are kept, and a vector lookup in another namespace reads what `held` keeps
    for it."""

    def __init__(self, held: dict[str, list[dict[str, Any]]] | None = None) -> None:
        self.state: dict[str, str] = {}
        self.chunks: list[dict[str, Any]] = []
        self.held = held or {}

    async def get_state(self, org: str, ns: str, key: str) -> str:
        return self.state.get(key, "")

    async def set_state(self, org: str, ns: str, key: str, value: str, **_: Any) -> None:
        self.state[key] = value

    async def chunk_embed_coverage(self, org: str, ns: str) -> tuple[int, int]:
        return (len(self.chunks), len(self.chunks))

    async def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> None:
        if table == "code_chunks":
            self.chunks.extend(rows)

    async def embeddings_for_texts(
        self, org: str, ns: str, *, embedding_model: str, path: str, content_hashes: list[str]
    ) -> list[dict[str, Any]]:
        return [r for r in self.held.get(ns, []) if r["path"] == path]

    async def name_candidates(self, *_: Any, **__: Any) -> dict[str, Any]:
        return {}

    def __getattr__(self, name: str) -> Any:
        if not name.startswith("live_") and name != "chunks_full_by_ids":
            raise AttributeError(name)

        async def nothing(*_: Any, **__: Any) -> Any:
            return {} if name.endswith("_for_paths") else []

        return nothing


class _CountingEmbedder:
    model_name, dim = "m", 4

    def __init__(self, value: float) -> None:
        self.value = value
        self.texts: list[str] = []

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        self.texts.extend(texts)
        return [[self.value] * 4 for _ in texts]


@pytest.mark.asyncio
async def test_a_branch_added_from_the_page_embeds_no_chunk_its_source_holds(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.code.app.index import bootstrap as bs
    from server.code.app.index import denylist as dl
    from server.code.app.index import gitrepo, ingest_headers
    from server.embedding import embedder as emb
    from server.settings import settings

    async def ls_tree(git_dir: str, head: str, prefixes: Any) -> list[str]:
        return ["a.py"]

    async def show_file(git_dir: str, head: str, path: str, max_bytes: int = 0) -> bytes:
        return b"def f():\n    return 1\n"

    async def no_denylist(cfg: Any, head: str, show: Any) -> None:
        return None

    async def stamps(repo: Any, org: str, ns: str) -> None:
        return None

    monkeypatch.setattr(gitrepo, "ls_tree", ls_tree)
    monkeypatch.setattr(gitrepo, "show_file", show_file)
    monkeypatch.setattr(dl, "load_denylist", no_denylist)
    monkeypatch.setattr(ingest_headers, "headers_first", lambda paths: list(paths))
    monkeypatch.setattr(bs, "record_backfill_stamps", stamps)
    monkeypatch.setattr(settings, "code_ingest_round_files", 0)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)
    bs.reset_embed_breaker()

    async def first_index(cfg: Any, repo: _SliceRepo, embedder: _CountingEmbedder) -> None:
        monkeypatch.setattr(emb, "get_embedder", lambda: embedder)
        monkeypatch.setattr(bs, "bootstrap_embedder", lambda: embedder)
        progress = await bs.index_slice(cfg, repo, "f" * 40)
        assert progress["stage"] in ("ready", "embedding")

    await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    source = repos.repo_for_namespace(ORG, "code-widgets")
    branch = repos.repo_for_namespace(ORG, out.namespace)
    assert source is not None and branch is not None
    assert (source.embed_reuse_from, branch.embed_reuse_from) == ("", "code-widgets")

    source_repo, source_embedder = _SliceRepo(), _CountingEmbedder(0.25)
    await first_index(source, source_repo, source_embedder)
    assert source_embedder.texts and source_repo.chunks, "the source embeds its own chunks"

    # The branch holds the same file: every chunk has a twin in the source.
    branch_repo = _SliceRepo({"code-widgets": source_repo.chunks})
    branch_embedder = _CountingEmbedder(0.75)
    await first_index(branch, branch_repo, branch_embedder)
    assert branch_embedder.texts == []
    assert [c["embedding"] for c in branch_repo.chunks] == [
        c["embedding"] for c in source_repo.chunks
    ]


def test_the_embed_exclude_of_a_row_reaches_its_entry() -> None:
    assert reg.row_to_config(_row(embed_exclude=["b/**", "a/**"])).embed_exclude == (
        "b/**",
        "a/**",
    )
    assert reg.row_to_config(_row()).embed_exclude == ()


_INDEXING_FIELDS = {
    "embed_exclude": ["bench/**"],
    "forge": "forgejo",
    "depends_on": ["code-other"],
    "scip_extra_producers": ["typescript"],
    "scip_ts_projects": ["web"],
    "include_contrib": 1,
    "include_contrib_paths": ["contrib/weave"],
    "ignore_file": ".indexignore",
}


@pytest.mark.asyncio
async def test_a_branch_of_an_operator_entry_is_registered_with_its_indexing_rules(
    plane, monkeypatch
) -> None:
    """The row `code.repo.add_branch` writes carries how the entry it came from is indexed:
    an operator entry spells the whole tree and can switch compiler tiers off, take in
    `contrib/` paths, name other namespaces its calls resolve into and embed-exclude globs.
    Passing only four fields to `_register` left every one of these at a row's default, so
    the branch embedded what its source excludes and ran tiers its source does not."""
    from server.settings import settings

    monkeypatch.setattr(
        settings,
        "code_repos_json",
        json.dumps(
            [
                {
                    "namespace": "code-clickhouse",
                    "repo": "ClickHouse/ClickHouse",
                    "path_prefixes": "src/",
                    "exclude": ["src/gen/**"],
                    "embed_exclude": _INDEXING_FIELDS["embed_exclude"],
                    "exclude_generated": True,
                    "scip_producer": "python",
                    "scip_extra_producers": _INDEXING_FIELDS["scip_extra_producers"],
                    "scip_ts_projects": _INDEXING_FIELDS["scip_ts_projects"],
                    "include_contrib": True,
                    "include_contrib_paths": _INDEXING_FIELDS["include_contrib_paths"],
                    "ignore_file": _INDEXING_FIELDS["ignore_file"],
                    "depends_on": _INDEXING_FIELDS["depends_on"],
                    "forge": _INDEXING_FIELDS["forge"],
                }
            ]
        ),
    )
    reg.reset_for_tests()
    await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-clickhouse", branch="feat")
    )
    rows = [r for t, rows in plane.ch.inserted if t == "loom.code_repos" for r in rows]
    row = rows[-1]
    assert row["path_prefixes"] == ["src/"] and row["exclude"] == ["src/gen/**"]
    assert row["scip_producer"] == "python"
    for field, value in _INDEXING_FIELDS.items():
        assert row[field] == value, field


def test_the_registry_read_names_the_indexing_columns() -> None:
    from server.code.store.index.code_repos import CodeReposMixin

    seen: list[str] = []

    class _Recorder:
        async def query_all(self, sql: str, *_a: Any, **_k: Any) -> list[dict[str, Any]]:
            seen.append(sql)
            return []

    repo = CodeReposMixin.__new__(CodeReposMixin)
    repo._ch = _Recorder()  # type: ignore[attr-defined]
    asyncio.run(repo.registry_rows())
    for field in _INDEXING_FIELDS:
        assert field in seen[0], field


def test_the_indexing_fields_of_a_row_reach_its_entry() -> None:
    row = _row(
        embed_exclude=["bench/**"],
        forge="forgejo",
        depends_on=["code-other"],
        scip_extra_producers=["typescript"],
        scip_ts_projects=["web"],
        include_contrib=1,
        include_contrib_paths=["contrib/weave"],
        ignore_file=".indexignore",
    )
    cfg = reg.row_to_config(row)
    assert cfg.embed_exclude == ("bench/**",)
    assert (cfg.forge, cfg.depends_on) == ("forgejo", ("code-other",))
    assert (cfg.scip_extra_producers, cfg.scip_ts_projects) == (("typescript",), ("web",))
    assert cfg.include_contrib and cfg.include_contrib_paths == ("contrib/weave",)
    assert cfg.ignore_file == ".indexignore"


# --- a branch of an operator entry whose remote is a path on the server ------------------

# The read itself: `plane` puts a stand-in in its place.
_remote_has_branch = reg.remote_has_branch
_HEADS = {"main": "a" * 40, "release/1.2": "b" * 40, "release/1.3": "d" * 40}


def _operator_entry(
    monkeypatch: pytest.MonkeyPatch, plane: Any, remote: str, repo: str
) -> list[tuple[list[str], dict[str, Any]]]:
    """An operator entry `code-widgets` of `repo` over `remote`, restricted, with path
    rules and a first index. Returns the repository jobs a read of it starts, each
    answered as a repository holding `_HEADS` would."""
    from server.code.app.index import sandbox
    from server.settings import settings

    entry = {
        "namespace": "code-widgets",
        "repo": repo,
        "git_remote": remote,
        "git_branch": "main",
        "classification": "restricted",
        "path_prefixes": "src/",
        "exclude": ["src/gen/**"],
        "exclude_generated": False,  # a row's own default is True
        "scip_producer": "python",
    }
    monkeypatch.setattr(settings, "code_repos_json", json.dumps([entry]))
    monkeypatch.setattr(sandbox, "_SEATBELT", False)  # no ssh refusal of the entry, on any host
    reg.reset_for_tests()
    plane.ch.heads["code-widgets"] = "c" * 40
    started: list[tuple[list[str], dict[str, Any]]] = []

    async def _run(argv: Any, **options: Any) -> Any:
        started.append((list(argv), options))
        sha = _HEADS.get(argv[-1].removeprefix("refs/heads/"))
        return sandbox.JobResult(0, f"{sha}\t{argv[-1]}\n".encode() if sha else b"", b"")

    monkeypatch.setattr(sandbox, "run_job", _run)
    monkeypatch.setattr(reg, "remote_has_branch", _remote_has_branch)
    return started


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("repo", "provider"),
    [("git.example.com/team/widgets", "git"), ("acme/widgets", "github")],
    ids=["named-by-host", "named-as-github"],
)
async def test_a_branch_of_an_operator_entry_over_a_path_is_registered(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, repo: str, provider: str
) -> None:
    """The operator's entry reads a repository at a path on the server. An admin of it
    names a branch, no path: the read runs on the entry's path with no network, and the
    row holds that path, the entry's name, classification and rules. The provider is the
    one the entry's index status names, read from its name where the remote is a path."""
    from server.code.app.index import gitrepo

    mirror = str(tmp_path / "mirrors" / "widgets.git")
    started = _operator_entry(monkeypatch, plane, mirror, repo)
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    ((argv, options),) = started
    assert argv[:2] == ["git", "ls-remote"] and argv[-2:] == [mirror, "refs/heads/release/1.2"]
    assert options["readonly"] == [Path(mirror)] and "network" not in options
    namespace = "code-widgets-release-1-2"
    assert out.model_dump() == {
        "org": ORG,
        "namespace": namespace,
        "repo": repo,
        "remote": mirror,
        "provider": provider,
        "branch": "release/1.2",
        "join_policy": "approval",
        "classification": "restricted",
        "index_stage": "queued",
        "my_role": "admin",
        "remote_head": "b" * 40,
        "also": [],
        "skipped": [],
    }
    (row,) = _registered(plane)
    stamps = {"created_at", "updated_at", "version"}
    assert {k: v for k, v in row.items() if k not in stamps} == {
        "org": ORG,
        "namespace": namespace,
        "repo": repo,
        "git_remote": mirror,
        "git_branch": "release/1.2",
        "path_prefixes": ["src/"],
        "exclude": ["src/gen/**"],
        "exclude_generated": False,
        "scip_producer": "python",
        "row_kind": "page",
        "classification": "restricted",
        "join_policy": "approval",
        "github_token_enc": "",
        "git_proxy_identity": "",
        "base_namespace": "code-widgets",
        "created_by": "alice@x",
        "active": True,
        **reg.indexing_columns(repos.repo_for_namespace(ORG, "code-widgets")),
    }
    # read back: an entry of the registry over a path, which the workers clone as they
    # clone any such entry
    cfg = repos.repo_for_namespace(ORG, namespace)
    assert cfg is not None and (cfg.source, cfg.git_remote) == ("registry", mirror)
    assert gitrepo.is_local_remote(cfg.git_remote) and cfg.provider == out.provider
    # a branch the repository lacks
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="nope")
        )
    assert ei.value.to_detail()["code"] == "REMOTE_REFUSED"
    assert ei.value.to_detail()["message"] == f"{repo} has no branch named 'nope'"
    assert len(_registered(plane)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "written", ["relative", "two-relative-parts", "two-parts-and-a-slash", "file-url"]
)
async def test_a_branch_holds_the_path_as_the_operator_entry_writes_it(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, written: str
) -> None:
    """The row and the answer hold the entry's remote as the entry writes it, so the
    branch and the entry name one repository to every reader of the registry. The read
    names it as the clone does: a relative path made absolute from the server's working
    directory, a `file` URL as written. A path of two relative parts reads as a GitHub
    name wherever a remote is parsed, with a trailing `/` too, which the parse drops: the
    provider is then `github` whatever the entry's `repo` is."""
    from server.code.app.index import gitrepo

    monkeypatch.chdir(tmp_path)
    mirror = os.path.join(os.getcwd(), "mirrors", "widgets.git")
    remote, named, provider = {
        "relative": ("./mirrors/widgets.git", mirror, "git"),
        "two-relative-parts": ("mirrors/widgets.git", mirror, "github"),
        "two-parts-and-a-slash": ("mirrors/widgets.git/", mirror, "github"),
        "file-url": (f"file://{mirror}", f"file://{mirror}", "git"),
    }[written]
    repo = "git.example.com/team/widgets"
    started = _operator_entry(monkeypatch, plane, remote, repo)
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    ((argv, options),) = started
    upload_pack = gitrepo.upload_pack_args(named)
    assert len(upload_pack) == 1 and upload_pack[0].startswith("--upload-pack=")
    assert argv == ["git", "ls-remote", *upload_pack, "--heads", named, "refs/heads/release/1.2"]
    assert options["readonly"] == [Path(mirror)] and "network" not in options
    assert (out.repo, out.remote, out.provider) == (repo, remote, provider)
    assert (out.namespace, out.remote_head) == ("code-widgets-release-1-2", "b" * 40)
    (row,) = _registered(plane)
    assert (row["repo"], row["git_remote"], row["git_branch"]) == (repo, remote, "release/1.2")
    cfg = repos.repo_for_namespace(ORG, out.namespace)
    assert cfg is not None and (cfg.source, cfg.git_remote) == ("registry", remote)
    assert gitrepo.is_local_remote(cfg.git_remote) and cfg.provider == provider
    # the entry answers the same provider, so the two agree in `code.index_status`
    entry = repos.repo_for_namespace(ORG, "code-widgets")
    assert entry is not None and entry.provider == provider


@pytest.mark.asyncio
async def test_a_branch_of_a_branch_over_a_path_is_read_at_the_path_its_row_holds(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A branch added from an operator entry over a path is a registry row that holds the
    path. A further branch added from that row is read at the same path, with no network,
    and holds it too: the row's remote is read as the entry's is. It is restricted as the
    first branch's row is, which took that from the operator's entry."""
    mirror = str(tmp_path / "mirrors" / "widgets.git")
    repo = "git.example.com/team/widgets"
    started = _operator_entry(monkeypatch, plane, mirror, repo)
    first = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    assert first.namespace == "code-widgets-release-1-2"
    started.clear()
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace=first.namespace, branch="release/1.3")
    )
    ((argv, options),) = started
    assert argv[:2] == ["git", "ls-remote"] and argv[-2:] == [mirror, "refs/heads/release/1.3"]
    assert options["readonly"] == [Path(mirror)] and "network" not in options
    assert (first.classification, first.join_policy) == ("restricted", "approval")
    assert out.model_dump() == {
        **first.model_dump(),
        "namespace": "code-widgets-release-1-3",
        "branch": "release/1.3",
        "remote_head": "d" * 40,
    }
    was, row = _registered(plane)
    stamps = {"created_at", "updated_at", "version"}
    assert {k: v for k, v in row.items() if k not in stamps} == {
        **{k: v for k, v in was.items() if k not in stamps},
        "namespace": "code-widgets-release-1-3",
        "git_branch": "release/1.3",
        "base_namespace": first.namespace,
    }
    assert (row["repo"], row["git_remote"], row["classification"]) == (repo, mirror, "restricted")
    # a branch already added is refused, whichever entry it is asked of
    for source in ("code-widgets", first.namespace):
        with pytest.raises(ValidationError) as ei:
            await admin.handle_code_repo_add_branch(
                CodeRepoAddBranchInput(org=ORG, namespace=source, branch="release/1.2")
            )
        assert ei.value.to_detail()["code"] == "REPO_EXISTS"
    assert len(_registered(plane)) == 2


def _repository(root: Path) -> tuple[Path, str]:
    """A repository under `root` with `main` and, one commit behind it, `release/1.2`:
    its path and that branch's head."""
    from tests.unit.git_repo import git

    source = root / "mirrors" / "widgets"
    source.mkdir(parents=True)
    git(source, "init", "-q", "-b", "main")
    (source / "main.py").write_text("print('ok')\n")
    git(source, "add", "main.py")
    git(source, "commit", "-qm", "initial")
    git(source, "branch", "release/1.2")
    (source / "main.py").write_text("print('later')\n")
    git(source, "commit", "-qam", "later")
    head = git(source, "rev-parse", "release/1.2").strip()
    assert head != git(source, "rev-parse", "main").strip()
    return source, head


def _host_without_the_sandbox(
    monkeypatch: pytest.MonkeyPatch, plane: Any, remote: str
) -> list[tuple[list[str], dict[str, Any]]]:
    """The operator entry `code-widgets` over `remote` on a host with no sandbox, where
    LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY is on and a platform admin calls. Returns
    the plain processes its repository jobs start, each run as the server runs it."""
    from server.code.app.index import sandbox
    from server.settings import settings

    run_job, run_plain = sandbox.run_job, sandbox._run_plain
    _operator_entry(monkeypatch, plane, remote, "git.example.com/team/widgets")
    plain: list[tuple[list[str], dict[str, Any]]] = []

    async def _plain(argv: Any, **job: Any) -> Any:
        plain.append((list(argv), job))
        return await run_plain(argv, **job)

    async def _sandboxed(argv: Any, **job: Any) -> Any:
        raise AssertionError(f"this host has no sandbox: {argv}")

    monkeypatch.setattr(sandbox, "run_job", run_job)  # the job itself, not a stand-in
    monkeypatch.setattr(sandbox, "_run_plain", _plain)
    monkeypatch.setattr(sandbox, "run_sandboxed", _sandboxed)
    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(settings, "code_self_service_platform_admin_only", True)
    set_current_auth(_platform_admin())
    return plain


@pytest.mark.asyncio
async def test_under_the_git_waiver_a_branch_over_a_path_is_read_by_a_plain_process(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A host without the sandbox refuses the op, and LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED
    admits it for a platform admin. The read of the entry's path is then a plain process
    on the server, as the entry's own clone and fetches are there: git runs on the
    repository at the path and the branch is registered. The branch's git jobs run there
    too; nothing of it that runs the repository's code does."""
    from server.code.app.index import compiler_tier, gitrepo
    from server.settings import settings

    source, head = _repository(tmp_path)
    plain = _host_without_the_sandbox(monkeypatch, plane, str(source))
    request = CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add_branch(request)
    assert ei.value.to_detail()["code"] == "SANDBOX_UNAVAILABLE"
    assert plain == [] and _registered(plane) == []

    monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", True)
    out = await admin.handle_code_repo_add_branch(request)
    ((argv, job),) = plain
    assert argv == [
        "git",
        "ls-remote",
        *gitrepo.upload_pack_args(str(source)),
        "--heads",
        str(source),
        "refs/heads/release/1.2",
    ]
    assert "network" not in job and "network_git" not in job
    assert (out.remote, out.remote_head, out.index_stage) == (str(source), head, "queued")
    (row,) = _registered(plane)
    assert (row["git_remote"], row["git_branch"], row["created_by"]) == (
        str(source),
        "release/1.2",
        "ops@x",
    )
    # What the workers then run of it on this host, with the setting on or off: its git
    # jobs and the tiers that run none of its build (Go, Python, TypeScript), and no tier
    # that runs it (C/C++, JVM).
    cfg = repos.repo_for_namespace(ORG, out.namespace)
    assert cfg is not None and cfg.source == "registry"
    for waived in (True, False):
        monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", waived)
        assert compiler_tier.unsandboxed_skip(cfg, "code_ingest", git_only=True) == ""
        assert compiler_tier.unsandboxed_skip(cfg, "code_scip_go_delta") == ""
        assert compiler_tier.unsandboxed_skip(cfg, "code_scip_delta", runs_repo_code=True) == (
            compiler_tier.UNSANDBOXED_SKIP
        )
    # with LOOM_CODE_SANDBOX_REQUIRED nothing of it runs there
    monkeypatch.setattr(settings, "code_sandbox_required", True)
    assert compiler_tier.unsandboxed_skip(cfg, "code_ingest", git_only=True) == (
        compiler_tier.SANDBOX_REQUIRED_SKIP
    )


@pytest.mark.asyncio
async def test_under_the_git_waiver_a_file_url_with_no_authority_is_read_by_a_plain_process(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An entry written `file://<path>` takes a branch under the waiver: one plain
    process reads the URL as written, and the branch's row holds the URL as written."""
    from server.settings import settings

    source, head = _repository(tmp_path)
    remote = f"file://{source}"
    plain = _host_without_the_sandbox(monkeypatch, plane, remote)
    monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", True)
    out = await admin.handle_code_repo_add_branch(
        CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
    )
    ((argv, _job),) = plain
    assert argv[-3:] == ["--heads", remote, "refs/heads/release/1.2"]
    assert (out.remote, out.remote_head) == (remote, head)
    (row,) = _registered(plane)
    assert (row["git_remote"], row["git_branch"]) == (remote, "release/1.2")


_TAKES_NO_BRANCH = (
    "'code-widgets' takes no branch: the URL of the operator's entry holds user info that "
    "can be a credential, which a branch would store and show; ask the operator to take it "
    "out of the URL (an HTTPS token goes in the entry's github_token)"
)
_CANNOT_HOLD = (
    "'code-widgets' takes no branch: the remote of the operator's entry is one code.repo.add "
    "does not take, which a branch would copy; ask the operator to rewrite it as a path on "
    "the server or as a remote code.repo.add takes"
)
_CREDENTIAL_URLS = {
    "user-and-token": "https://x-access-token:ghp_operator@github.com/acme/widgets.git",
    "token-as-user": "https://ghp_operator@github.com/acme/widgets.git",
    "ssh-password": "ssh://git:ghp_operator@git.example.com/acme/widgets.git",
    "file-url-user-info": "file://ghp_operator@host/srv/mirrors/widgets.git",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("remote", _CREDENTIAL_URLS.values(), ids=_CREDENTIAL_URLS)
async def test_a_branch_of_an_operator_entry_whose_url_holds_a_credential_is_refused(
    plane, monkeypatch: pytest.MonkeyPatch, remote: str
) -> None:
    """An operator's remote can carry a credential in its URL, which the clone uses. A
    branch of that entry is refused before any job: its row and the answer would hold
    the URL. The sentence names the entry the caller named and whose URL it is, and
    shows nothing of the URL."""
    started = _operator_entry(monkeypatch, plane, remote, "acme/widgets")
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
        )
    assert ei.value.to_detail()["code"] == "REMOTE_REFUSED"
    assert ei.value.to_detail()["message"] == _TAKES_NO_BRANCH
    assert started == [] and _registered(plane) == []


# Operator entries' remotes that `code.repo.add` refuses for another reason than a
# credential, each one an operator entry can hold.
_REMOTES_NO_ROW_HOLDS = {
    "query": "https://github.com/acme/widgets.git?access_token=ghp_operator",
    # git reads the scheme as ssh, where the user name is a login: the entry clones
    "git-ssh-login": "git+ssh://git@git.example.com/acme/widgets.git",
    "http": "http://git.example.com/acme/widgets.git",
    "cannot-be-split": "https://user:ghp_operator@[x/acme/widgets.git",
    "dot-segment": "https://github.com/acme/./widgets.git",  # an HTTPS URL as it is
    "file-url-host": "file://somehost/srv/mirrors/widgets.git",
    "file-url-localhost": "file://localhost/srv/mirrors/widgets.git",
    "file-url-escaped-user-info": "file://user%3Aghp_operator%40host/srv/mirrors/widgets.git",
    # git decodes the escape and reads a path from it
    "file-url-escaped-slash": "file://%2Fsrv/mirrors/widgets.git",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("remote", _REMOTES_NO_ROW_HOLDS.values(), ids=_REMOTES_NO_ROW_HOLDS)
async def test_a_branch_of_an_operator_entry_whose_remote_the_registry_cannot_hold_is_refused(
    plane, monkeypatch: pytest.MonkeyPatch, remote: str
) -> None:
    """What else the registry refuses in a remote it stores is refused for a branch too,
    before any job, in one sentence for the admin of the entry, who named no URL: it
    names the entry, says whom to ask, and shows nothing of the URL or of the words the
    parse has for it. The sentence is true of each: `code.repo.add` takes none of them,
    an HTTPS URL with a dot segment in its path included. A login name under a scheme
    the registry does not take is not called a credential."""
    started = _operator_entry(monkeypatch, plane, remote, "acme/widgets")
    # no add takes it either, so what the sentence says of it holds
    with pytest.raises(ValidationError) as add:
        await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo=remote, branch="main"))
    assert add.value.to_detail()["code"] == "BAD_REPO"
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
        )
    assert ei.value.to_detail()["code"] == "REMOTE_REFUSED"
    assert ei.value.to_detail()["message"] == _CANNOT_HOLD
    assert started == [] and _registered(plane) == []


@pytest.mark.asyncio
async def test_a_full_org_is_refused_before_the_entry_s_remote_is_checked(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The check of the entry's remote is the last one before the read: an org with no
    room for another repository answers its quota for an entry whose remote takes no
    branch too, and no job starts."""
    started = _operator_entry(monkeypatch, plane, _REMOTES_NO_ROW_HOLDS["http"], "acme/widgets")
    plane.ch.count = 3
    with pytest.raises(RepoQuotaError) as quota:
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace="code-widgets", branch="release/1.2")
        )
    assert quota.value.to_detail()["code"] == "REPO_QUOTA"
    assert started == [] and _registered(plane) == []


# --- no caller but the one user of a single-user server names a path ---------------------

_PATHS = {"absolute": "/srv/repo", "relative": "./repo", "file-url": "file:///srv/repo"}
_NO_PATH = b"repository must use HTTPS or SSH; local and file remotes are not allowed"


def _a_repository_wherever_a_read_looks(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """The real reads of a remote, each repository job answered as a repository whose
    one branch is `main` would: a path that reached a read would be listed, and an add
    of it registered. Returns the jobs started."""
    from server.code.app.index import sandbox

    started: list[list[str]] = []
    sha = "a" * 40

    async def _run(argv: Any, **_options: Any) -> Any:
        started.append(list(argv))
        symref = f"ref: refs/heads/main\tHEAD\n{sha}\tHEAD\n" if "--symref" in argv else ""
        return sandbox.JobResult(0, f"{symref}{sha}\trefs/heads/main\n".encode(), b"")

    monkeypatch.setattr(sandbox, "run_job", _run)
    monkeypatch.setattr(reg, "remote_has_branch", _remote_has_branch)
    return started


@pytest.mark.asyncio
@pytest.mark.parametrize("path", _PATHS.values(), ids=_PATHS)
async def test_code_repo_add_refuses_a_path_before_any_job(
    plane, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """A read of a path on the server is one `code.repo.add_branch` starts, on the path
    an operator configured, or one the one user of a single-user server names under a
    listed directory. From a caller with a token `code.repo.add` takes a remote, and
    refuses a path in the parse's words, with a branch named or left for the remote's
    default: no job starts and nothing is stored."""
    started = _a_repository_wherever_a_read_looks(monkeypatch)
    for branch in ("main", ""):
        with pytest.raises(ValidationError) as ei:
            await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo=path, branch=branch))
        detail = ei.value.to_detail()
        assert detail["code"] == "BAD_REPO" and detail["message"].encode() == _NO_PATH
    assert started == []
    assert (plane.ch.inserted, plane.grants, plane.states) == ([], [], [])


@pytest.mark.asyncio
@pytest.mark.parametrize("path", _PATHS.values(), ids=_PATHS)
async def test_code_repo_remote_branches_refuses_a_path_before_any_job(
    plane, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """`code.repo.remote_branches` lists what a remote shows for a caller's own text: it
    refuses a path in the same words, so no op lists the branches at a path on the
    server for a caller with a token."""
    started = _a_repository_wherever_a_read_looks(monkeypatch)
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_remote_branches(
            CodeRepoRemoteBranchesInput(org=ORG, repo=path)
        )
    detail = ei.value.to_detail()
    assert detail["code"] == "BAD_REPO" and detail["message"].encode() == _NO_PATH
    assert started == []
    assert (plane.ch.inserted, plane.grants, plane.states) == ([], [], [])


# --- the one user of a single-user server names a path -----------------------------------

_HINT = (
    "; to add a path on this machine, list its directory in LOOM_CODE_LOCAL_ROOTS and "
    "restart the server"
)


def _the_one_user(
    monkeypatch: pytest.MonkeyPatch, *listed: Path
) -> list[tuple[list[str], dict[str, Any]]]:
    """A single-user server only this machine reaches that lists `listed` in
    LOOM_CODE_LOCAL_ROOTS, called with no token. Returns the repository jobs it starts,
    each run by git as a plain process: the unit suite has no sandbox, and what a job
    would mount is in its options. A call is the one user's inside
    `single_user.from_peer()`."""
    from server.code.app.index import sandbox
    from server.settings import settings

    single_user.serve(monkeypatch)
    set_current_auth(None)
    monkeypatch.setattr(settings, "code_local_roots", ",".join(map(str, listed)))
    run_plain = sandbox._run_plain
    started: list[tuple[list[str], dict[str, Any]]] = []

    async def _run(argv: Any, **options: Any) -> Any:
        started.append((list(argv), options))
        return await run_plain(argv, **options)

    monkeypatch.setattr(sandbox, "run_job", _run)
    monkeypatch.setattr(reg, "remote_has_branch", _remote_has_branch)
    return started


@contextlib.contextmanager
def _no_path_is_read(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Inside the block, admitting a path, and every call that resolves, stats or opens
    one, fails the test. The block ends it: the report of a failure reads source
    files."""
    from server.code.app.index import local_paths

    def _read(*args: Any, **_kwargs: Any) -> Any:
        raise AssertionError(f"a path was read: {args}")

    with monkeypatch.context() as patched:
        patched.setattr(local_paths, "admit", _read)
        patched.setattr(os.path, "realpath", _read)
        for name in ("stat", "lstat", "open"):
            patched.setattr(os, name, _read)
        yield


def _listed_repository(tmp_path: Path) -> tuple[Path, Path, str, str]:
    """A repository under a directory to list: (the directory, the repository, the head
    of its `main`, the head of its `release/1.2`). Both paths have their links
    resolved."""
    from tests.unit.git_repo import git

    listed = Path(os.path.realpath(tmp_path)) / "src"
    source, release = _repository(listed)
    return listed, source, git(source, "rev-parse", "main").strip(), release


@pytest.mark.asyncio
async def test_the_one_user_adds_a_repository_by_its_path(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when the one user of a single-user server cannot add a repository under a
    listed directory by its path, or when the entry is not what the design says: named
    `local/<hash>/<slug>` for the resolved path, stored with that path (never the
    spelling sent), provider `git`, `approval` though the request said `open`, queued,
    and read by a job that mounts the listed directory, with no network and no token."""
    from server.code.app.index import gitrepo, local_paths
    from server.code.domain.index.remote import path_repo_name

    listed, source, main, _release = _listed_repository(tmp_path)
    (listed / "link").symlink_to(source)
    started = _the_one_user(monkeypatch, listed)
    request = CodeRepoAddInput(org=ORG, repo=f" {listed}/link/ ", branch="main", join_policy="open")
    with single_user.from_peer():
        out = await admin.handle_code_repo_add(request)
    name = path_repo_name(str(source))
    assert name.startswith("local/") and name.endswith("/widgets")
    assert out.model_dump() == {
        "org": ORG,
        "namespace": "code-widgets",
        "repo": name,
        "remote": str(source),
        "provider": "git",
        "branch": "main",
        "join_policy": "approval",
        "classification": "standard",
        "index_stage": "queued",
        "my_role": "admin",
        "remote_head": main,
        "also": [],
        "skipped": [],
    }
    (row,) = _registered(plane)
    stamps = {"created_at", "updated_at", "version"}
    assert {k: v for k, v in row.items() if k not in stamps} == {
        "org": ORG,
        "namespace": "code-widgets",
        "repo": name,
        "git_remote": str(source),
        "git_branch": "main",
        "path_prefixes": [],
        "exclude": [],
        "exclude_generated": True,
        "scip_producer": "",
        "row_kind": "page",
        "classification": "standard",
        "join_policy": "approval",
        "github_token_enc": "",
        "git_proxy_identity": "",
        "base_namespace": "",
        "created_by": "you",
        "active": True,
    }
    assert (ORG, "code-widgets", "bootstrap_stage", "queued") in plane.states
    assert [(g["subject"], g["role"], g["namespace"]) for g in plane.grants] == [
        ("you", "admin", "code-widgets")
    ]
    # read back: an entry added by path, which no member of the org joins at once
    cfg = repos.repo_for_namespace(ORG, "code-widgets")
    assert cfg is not None and (cfg.source, cfg.repo, cfg.git_remote) == (
        "registry",
        name,
        str(source),
    )
    assert local_paths.is_path_entry(cfg) and not cfg.public and cfg.provider == "git"
    assert local_paths.path_entry_skip(cfg) == ""
    # the one read: git on the resolved path, the listed directory mounted read-only
    ((argv, options),) = started
    assert argv == [
        "git",
        "ls-remote",
        *gitrepo.upload_pack_args(str(source)),
        "--heads",
        str(source),
        "refs/heads/main",
    ]
    assert options["readonly"] == [listed]
    assert "network" not in options and "network_git" not in options
    assert options["env"]["GIT_NO_LAZY_FETCH"] == "1"
    # the audit row names what was registered: the entry's name, with no token
    subject = admin.repo_add_audit_subject(request, out.model_dump())
    assert (subject["repo"], subject["namespace"], subject["join_policy"]) == (
        name,
        "code-widgets",
        "approval",
    )
    assert subject["authenticated"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("spelling", ["path", "file-url", "link", "upper-case-scheme"])
async def test_a_path_already_added_is_refused_in_every_spelling(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, spelling: str
) -> None:
    """Fails when a directory added once can be added again as its `file` URL, through
    a link or with a trailing `/`: each spelling resolves to the one path the entry is
    named for."""
    listed, source, _main, _release = _listed_repository(tmp_path)
    (listed / "link").symlink_to(source)
    _the_one_user(monkeypatch, listed)
    again = {
        "path": f"{source}/",
        "file-url": f"file://{source}",
        "link": f"{listed}/link",
        "upper-case-scheme": f"FILE://{listed}/link/",
    }[spelling]
    with single_user.from_peer():
        first = await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo=str(source), branch="main")
        )
        with pytest.raises(ValidationError) as ei:
            await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo=again, branch="main"))
    detail = ei.value.to_detail()
    assert detail["code"] == "REPO_EXISTS"
    assert detail["message"] == f"{first.repo} @ main is already indexed here; join it instead"
    assert len(_registered(plane)) == 1


@pytest.mark.asyncio
async def test_the_other_branches_of_a_path_are_added_as_approval_too(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when a branch chosen beside the first at add time is registered `open`,
    under another name or over another remote than the first: each is an entry added by
    path."""
    from server.code.app.index import local_paths

    listed, source, main, release = _listed_repository(tmp_path)
    _the_one_user(monkeypatch, listed)
    with single_user.from_peer():
        out = await admin.handle_code_repo_add(
            CodeRepoAddInput(
                org=ORG, repo=str(source), branch="main", join_policy="open",
                branches=["release/1.2", "absent"],
            )
        )  # fmt: skip
    assert (out.remote_head, out.join_policy) == (main, "approval")
    assert out.also == [
        {"branch": "release/1.2", "namespace": "code-widgets-release-1-2", "remote_head": release}
    ]
    assert out.skipped == [
        {"branch": "absent", "reason": f"{out.repo} has no branch named 'absent'"}
    ]
    first, second = _registered(plane)
    assert (second["repo"], second["git_remote"], second["join_policy"]) == (
        first["repo"],
        str(source),
        "approval",
    )
    for namespace in ("code-widgets", "code-widgets-release-1-2"):
        cfg = repos.repo_for_namespace(ORG, namespace)
        assert cfg is not None and local_paths.is_path_entry(cfg) and not cfg.public


@pytest.mark.asyncio
async def test_a_blank_branch_is_the_branch_the_checkout_is_on(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when an add by path with no branch does not take the branch the checkout
    is on, or when a checkout whose HEAD names a commit and no branch is answered the
    sentence for a remote, or is registered."""
    from tests.unit.git_repo import git

    listed, source, main, release = _listed_repository(tmp_path)
    _the_one_user(monkeypatch, listed)
    git(source, "checkout", "-q", "--detach", "main")
    with single_user.from_peer():
        with pytest.raises(ValidationError) as ei:
            await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo=str(source)))
        detail = ei.value.to_detail()
        assert detail["code"] == "BAD_BRANCH"
        assert detail["message"] == "the checkout's HEAD names no branch; pass branch"
        assert _registered(plane) == []
        git(source, "checkout", "-q", "release/1.2")
        out = await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo=str(source)))
    assert (out.branch, out.remote_head, out.namespace) == (
        "release/1.2",
        release,
        "code-widgets-release-1-2",
    )
    assert release != main and len(_registered(plane)) == 1


@pytest.mark.asyncio
async def test_a_remote_that_names_no_default_branch_keeps_its_sentence(
    plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the sentence for a checkout whose HEAD names no branch is answered
    for a remote that advertises no default, or when the add decides by the name
    whether a repository was named by its path: with a parse that lets a remote through
    under the name of an entry added by path, the add is still a remote's, with its
    sentence and the join policy the call sent."""
    from server.code.app.index import sandbox

    async def _run(argv: Any, **_options: Any) -> Any:
        return sandbox.JobResult(0, f"{'a' * 40}\trefs/heads/main\n".encode(), b"")

    monkeypatch.setattr(sandbox, "run_job", _run)
    monkeypatch.setattr(reg, "remote_has_branch", _remote_has_branch)
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo="acme/widgets"))
    detail = ei.value.to_detail()
    assert detail["code"] == "BAD_BRANCH"
    assert detail["message"] == "the remote did not advertise a default branch"
    named = ("local/0123456789/widgets", "https://git.example/acme/widgets.git", "git")
    monkeypatch.setattr(reg, "normalize_remote", lambda _repo: named)
    with pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo="acme/widgets"))
    assert ei.value.to_detail()["message"] == "the remote did not advertise a default branch"
    out = await admin.handle_code_repo_add(
        CodeRepoAddInput(org=ORG, repo="acme/widgets", branch="main", join_policy="open")
    )
    assert (out.repo, out.remote, out.join_policy) == (named[0], named[1], "open")


@pytest.mark.asyncio
@pytest.mark.parametrize("path", _PATHS.values(), ids=_PATHS)
async def test_with_no_directory_listed_the_one_user_is_told_to_list_one(
    plane, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """Fails when the one user's path is read while LOOM_CODE_LOCAL_ROOTS is empty, or
    when the refusal does not say what to set: the parse's sentence, then the setting.
    Nothing is resolved, no job starts and nothing is stored. A value that is no path,
    and one written as a path the op takes with no list either (`./repo`), get the
    parse's sentence alone: listing a directory would not make the op take them."""
    started = _the_one_user(monkeypatch)
    hint = _HINT if path.startswith(("/", "file:///")) else ""
    with _no_path_is_read(monkeypatch), single_user.from_peer():
        for call, request in (
            (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo=path, branch="main")),
            (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo=path)),
            (
                admin.handle_code_repo_remote_branches,
                CodeRepoRemoteBranchesInput(org=ORG, repo=path),
            ),
        ):
            with pytest.raises(ValidationError) as ei:
                await call(request)
            detail = ei.value.to_detail()
            assert detail["code"] == "BAD_REPO"
            assert detail["message"] == _NO_PATH.decode() + hint
        with pytest.raises(ValidationError) as other:
            await admin.handle_code_repo_add(CodeRepoAddInput(org=ORG, repo="not-a-repo"))
    assert other.value.to_detail()["code"] == "BAD_REPO"
    assert "LOOM_CODE_LOCAL_ROOTS" not in other.value.to_detail()["message"]
    assert started == []
    assert (plane.ch.inserted, plane.grants, plane.states) == ([], [], [])


# Every caller that is not the one user of a single-user server only this machine
# reaches: the settings that differ from that server's, the HTTP peer of the call, and
# whether the call carries a token.
_NOT_THE_ONE_USER: dict[str, tuple[dict[str, Any], str, bool]] = {
    **{name: (over, "127.0.0.1", False) for name, over in single_user.NOT_LOCAL.items()},
    **{name: ({}, peer, False) for name, peer in single_user.NOT_THE_USER.items()},
    "a token": ({}, "127.0.0.1", True),
    "sign-in on, a token": (single_user.NOT_LOCAL["sign-in on"], "127.0.0.1", True),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("who", _NOT_THE_ONE_USER)
async def test_any_other_caller_gets_the_refusal_of_a_path_before_anything_is_read(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, who: str
) -> None:
    """Fails when a path reaches a read of the disk for a caller that is not the one
    user: with sign-in on, on a server bound, published or proxied beyond this machine,
    from another host, over a transport with no HTTP peer, or with a token. A directory
    is listed and holds a repository; the answer is the one sentence every server gives
    a path, for the repository, for its `file` URL and for a path that is not there, so
    it tells no caller what the disk holds or that this server takes paths."""
    from server.settings import settings

    listed, source, _main, _release = _listed_repository(tmp_path)
    over, peer, token = _NOT_THE_ONE_USER[who]
    caller = None if not token else AuthInfo(
        subject="alice@x", org=ORG, namespaces=("personal",), roles=(Role.VIEWER,),
        is_service_account=False,
    )  # fmt: skip
    started = _a_repository_wherever_a_read_looks(monkeypatch)
    single_user.serve(monkeypatch, **over)
    monkeypatch.setattr(settings, "code_local_roots", str(listed))
    assert settings.code_local_root_dirs() == (str(listed),)
    set_current_auth(caller)
    with _no_path_is_read(monkeypatch), single_user.from_peer(peer):
        for path in (str(source), f"file://{source}", f"{listed}/absent", "/srv/repo"):
            for call, request in (
                (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo=path, branch="main")),
                (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo=path)),
                (
                    admin.handle_code_repo_remote_branches,
                    CodeRepoRemoteBranchesInput(org=ORG, repo=path),
                ),
            ):
                with pytest.raises(ValidationError) as ei:
                    await call(request)
                detail = ei.value.to_detail()
                assert detail["code"] == "BAD_REPO", path
                assert detail["message"].encode() == _NO_PATH, path
    assert started == []
    assert (plane.ch.inserted, plane.grants, plane.states) == ([], [], [])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "credential", [{"access_token": "ghp_zzz"}, {"git_proxy_identity": IDENTITY}], ids=str
)
async def test_a_path_takes_no_token_and_no_proxy_identity(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, credential: dict[str, str]
) -> None:
    """Fails when an add or a branch listing by path takes a token or a git proxy
    identity: a path holds no credential and reaches no proxy, and the row would store
    one it never uses. Refused before the path is admitted."""
    from server.code.app.index import local_paths

    listed, source, _main, _release = _listed_repository(tmp_path)
    started = _the_one_user(monkeypatch, listed)

    def _admitted(path: str) -> Any:
        raise AssertionError(f"the path was admitted: {path}")

    monkeypatch.setattr(local_paths, "admit", _admitted)
    with single_user.from_peer():
        for call, request in (
            (
                admin.handle_code_repo_add,
                CodeRepoAddInput(org=ORG, repo=str(source), branch="main", **credential),
            ),
            (
                admin.handle_code_repo_remote_branches,
                CodeRepoRemoteBranchesInput(org=ORG, repo=str(source), **credential),
            ),
        ):
            with pytest.raises(ValidationError) as ei:
                await call(request)
            detail = ei.value.to_detail()
            assert detail["code"] == "BAD_REPO"
            assert detail["message"] == (
                "a repository added by path takes no access_token and no git_proxy_identity"
            )
    assert started == [] and _registered(plane) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("waived", [False, True], ids=["no-waiver", "git-waiver"])
async def test_without_the_sandbox_a_path_is_refused_before_it_is_looked_at(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, waived: bool
) -> None:
    """Fails when a host without the sandbox admits or reads a path, with
    LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED on too: under that setting a remote is read
    by a plain process, which no mount confines, so a path is refused with its own
    sentence before anything of it is resolved."""
    from server.code.app.index import sandbox
    from server.settings import settings

    listed, source, _main, _release = _listed_repository(tmp_path)
    started = _the_one_user(monkeypatch, listed)
    assert settings.code_local_root_dirs() == (str(listed),)
    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", waived)
    with _no_path_is_read(monkeypatch), single_user.from_peer():
        for call, request in (
            (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo=str(source))),
            (
                admin.handle_code_repo_remote_branches,
                CodeRepoRemoteBranchesInput(org=ORG, repo=f"file://{source}"),
            ),
        ):
            with pytest.raises(ValidationError) as ei:
                await call(request)
            detail = ei.value.to_detail()
            assert detail["code"] == "SANDBOX_UNAVAILABLE"
            assert ("adding a repository by path needs" in detail["message"]) is waived
    if waived:
        assert detail["message"] == (
            "adding a repository by path needs the repository-job sandbox, which this host "
            "cannot run (`loom doctor` says why)"
        )
    assert started == [] and _registered(plane) == []


_REFUSED_PATHS = {
    "relative": ("./repo", "a path on the server is written as an absolute path"),
    "home": ("~/src/repo", "a path on the server is written as an absolute path"),
    "file-url-localhost": ("file://localhost{source}", "a file URL names a path on the server as"),
    "file-url-query": ("file://{source}?ref=main", "a file URL names a path on the server as"),
    "control-character": ("{source}\x1b[2J", "a path on the server holds no control character"),
    # each names the repository outside the list, or the listed one, through a dot segment
    "dot-dot": ("{listed}/../elsewhere/mirrors/widgets", "a path on the server holds no `.` or"),
    "dot": ("{source}/.", "a path on the server holds no `.` or"),
    "file-url-dot-dot": ("file://{source}/%2e%2e/widgets", "a path on the server holds no `.` or"),
    "outside-the-list": ("{outside}", "the path is not under a directory LOOM_CODE_LOCAL_ROOTS"),
    "absent": ("{listed}/absent", "{listed}/absent does not exist"),
    "no-repository": ("{listed}", "{listed} is not a git repository"),
    "a-link-to-itself": ("{listed}/loop", "{listed}/loop cannot be resolved: one of its symlinks"),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("case", _REFUSED_PATHS)
async def test_a_path_the_one_user_cannot_add_is_refused_with_its_reason(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, case: str
) -> None:
    """Fails when a path that is not written as one the server takes, or one `admit`
    refuses, is read by a job or registered, or is answered another code than
    `BAD_REPO` with its reason."""
    listed, source, _main, _release = _listed_repository(tmp_path)
    outside, _head = _repository(listed.parent / "elsewhere")
    (listed / "loop").symlink_to(listed / "loop")
    started = _the_one_user(monkeypatch, listed)
    written, why = (
        text.format(source=source, listed=listed, outside=outside) for text in _REFUSED_PATHS[case]
    )
    with single_user.from_peer():
        for call, request in (
            (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo=written, branch="main")),
            (
                admin.handle_code_repo_remote_branches,
                CodeRepoRemoteBranchesInput(org=ORG, repo=written),
            ),
        ):
            with pytest.raises(ValidationError) as ei:
                await call(request)
            detail = ei.value.to_detail()
            assert detail["code"] == "BAD_REPO"
            assert detail["message"].startswith(why), detail["message"]
    assert started == [] and _registered(plane) == []


@pytest.mark.asyncio
async def test_the_one_user_lists_the_branches_of_a_path(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when `code.repo.remote_branches` does not list the branches of a
    repository under a listed directory for the one user, with the branch the checkout
    is on as the default, the entry's name and the resolved path, read by one job that
    mounts the listed directory."""
    from server.code.domain.index.remote import path_repo_name

    listed, source, main, release = _listed_repository(tmp_path)
    started = _the_one_user(monkeypatch, listed)
    with single_user.from_peer():
        out = await admin.handle_code_repo_remote_branches(
            CodeRepoRemoteBranchesInput(org=ORG, repo=f"file://{source}")
        )
    assert (out.repo, out.remote, out.provider) == (path_repo_name(str(source)), str(source), "git")
    assert out.default_branch == "main"
    assert out.branches == [
        {"name": "main", "sha": main},
        {"name": "release/1.2", "sha": release},
    ]
    assert out.indexed == []
    ((argv, options),) = started
    assert argv[:2] == ["git", "ls-remote"] and str(source) in argv
    assert options["readonly"] == [listed] and "network" not in options
    assert _registered(plane) == []


# --- a branch of an entry added by path ---------------------------------------------------


async def _added_by_path(
    plane: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> tuple[list[tuple[list[str], dict[str, Any]]], Path, Any, str]:
    """The one user's entry `code-widgets`, added by path and indexed once: (the jobs
    started since, the listed directory, the add's answer, the head of `release/1.2`)."""
    listed, source, _main, release = _listed_repository(tmp_path)
    started = _the_one_user(monkeypatch, listed)
    with single_user.from_peer():
        out = await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo=str(source), branch="main")
        )
    plane.ch.heads[out.namespace] = "c" * 40
    started.clear()
    return started, listed, out, release


@pytest.mark.asyncio
async def test_the_one_user_adds_a_branch_of_an_entry_added_by_path(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when the one user cannot add another branch of an entry added by path, or
    when the branch is not an entry added by path itself: the same name and path,
    `approval`, read by a job that mounts the listed directory."""
    from server.code.app.index import local_paths

    started, listed, added, release = await _added_by_path(plane, monkeypatch, tmp_path)
    with single_user.from_peer():
        out = await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace=added.namespace, branch="release/1.2")
        )
    assert out.model_dump() == {
        **added.model_dump(),
        "namespace": "code-widgets-release-1-2",
        "branch": "release/1.2",
        "remote_head": release,
    }
    assert out.join_policy == "approval"
    ((argv, options),) = started
    assert argv[-2:] == [added.remote, "refs/heads/release/1.2"]
    assert options["readonly"] == [listed] and "network" not in options
    cfg = repos.repo_for_namespace(ORG, out.namespace)
    assert cfg is not None and local_paths.is_path_entry(cfg) and not cfg.public
    assert (cfg.repo, cfg.git_remote) == (added.repo, added.remote)


# What stops a branch of an entry added by path, as the change made to the server the
# entry was added on, and the sentence the caller reads.
_BRANCH_STOPPED = {
    "sign-in on": "single-user",
    "bound beyond loopback": "single-user",
    "a public address": "single-user",
    "a proxy beyond loopback": "single-user",
    "another host": "caller",
    "no HTTP peer": "caller",
    "a token": "caller",
    "the directory off the list": "root",
    "a listed directory no job mounts": "root",
    "no sandbox": "sandbox",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("change", _BRANCH_STOPPED)
async def test_a_branch_of_an_entry_added_by_path_is_refused_once_its_rule_fails(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, change: str
) -> None:
    """Fails when `code.repo.add_branch` reads the path of an entry added by path after
    sign-in is turned on, after the server is opened to another machine, for a caller
    that is not the one user, with its directory off the list or under one no job
    mounts, or without the sandbox. The caller may be an admin of the namespace who
    never named the path: the sentence is fixed, shows no path, and no job starts. On a
    server where the entry's rule holds, a caller that is not the one user reads that,
    and not that the server is no single-user one."""
    from server.code.app.index import local_paths, sandbox
    from server.settings import settings

    started, listed, added, _release = await _added_by_path(plane, monkeypatch, tmp_path)
    peer = single_user.NOT_THE_USER.get(change, "127.0.0.1")
    if change in single_user.NOT_LOCAL:
        single_user.serve(monkeypatch, **single_user.NOT_LOCAL[change])
    if change in ("sign-in on", "a token"):
        set_current_auth(
            AuthInfo(
                subject="alice@x", org=ORG, namespaces=(added.namespace,), roles=(Role.ADMIN,),
                is_service_account=False,
            )
        )  # fmt: skip
    if change == "the directory off the list":
        monkeypatch.setattr(settings, "code_local_roots", str(listed / "mirrors" / "other"))
    if change == "a listed directory no job mounts":
        monkeypatch.setattr(settings, "code_local_roots", "/")
    if change == "no sandbox":
        monkeypatch.setattr(sandbox, "_available", False)
        monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", True)
    reason = {
        "single-user": local_paths.SINGLE_USER_SKIP,
        "caller": local_paths.NOT_THE_USER,
        "root": local_paths.ROOT_SKIP,
        "sandbox": local_paths.SANDBOX_SKIP,
    }[_BRANCH_STOPPED[change]]
    assert local_paths.NOT_THE_USER == (
        "repository added by path, a branch of it is added only by a call without a token "
        "over HTTP from this machine"
    )
    registered = len(_registered(plane))
    with single_user.from_peer(peer), pytest.raises(ValidationError) as ei:
        await admin.handle_code_repo_add_branch(
            CodeRepoAddBranchInput(org=ORG, namespace=added.namespace, branch="release/1.2")
        )
    detail = ei.value.to_detail()
    assert detail["code"] == "REMOTE_REFUSED"
    assert detail["message"] == (
        f"{reason}; add the repository by its remote to index another branch"
    )
    assert added.remote not in detail["message"] and str(listed) not in detail["message"]
    assert started == [] and len(_registered(plane)) == registered


# --- what else an add by path answers ------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("spelling", ["https://local/{id}/widgets", "git@local:{id}/widgets.git"])
async def test_a_remote_that_reads_as_an_entry_added_by_path_is_refused(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, spelling: str
) -> None:
    """Fails when `code.repo.add` or `code.repo.remote_branches` takes a remote whose
    name is that of an entry added by path, here one that is registered: the two would
    share a name, a mirror and an id. Refused for the one user and for a caller with a
    token, with `BAD_REPO`, no job and nothing stored. The path itself was added under
    that name."""
    from server.code.domain.index.remote import is_path_repo

    started, _listed, added, _release = await _added_by_path(plane, monkeypatch, tmp_path)
    assert is_path_repo(added.repo) and added.repo.endswith("/widgets")
    remote = spelling.format(id=added.repo.split("/")[1])
    token = AuthInfo(
        subject="alice@x", org=ORG, namespaces=("personal",), roles=(Role.VIEWER,),
        is_service_account=False,
    )  # fmt: skip
    for caller in (None, token):
        set_current_auth(caller)
        with single_user.from_peer():
            for call, request in (
                (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo=remote, branch="main")),
                (
                    admin.handle_code_repo_remote_branches,
                    CodeRepoRemoteBranchesInput(org=ORG, repo=remote),
                ),
            ):
                with pytest.raises(ValidationError) as ei:
                    await call(request)
                detail = ei.value.to_detail()
                assert detail["code"] == "BAD_REPO"
                assert detail["message"] == (
                    "repository remote must not read as local/<10 hex>/<name>, the name of "
                    "a repository added by path"
                )
    assert started == [] and len(_registered(plane)) == 1


def _listed_repository_with_no_commit(tmp_path: Path) -> tuple[Path, Path]:
    """(a directory to list, a repository under it that `git init` made and nothing
    was committed to), both with their links resolved."""
    from tests.unit.git_repo import git

    listed = Path(os.path.realpath(tmp_path)) / "src"
    empty = listed / "empty"
    empty.mkdir(parents=True)
    git(empty, "init", "-q", "-b", "main")
    return listed, empty


@pytest.mark.asyncio
async def test_a_repository_with_no_commit_has_no_branch_to_add(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when an add by path of a repository that holds no commit is registered, or
    is answered as a checkout whose HEAD names no branch: the read lists no branch, so
    the add with no branch named and the branch listing answer `REMOTE_REFUSED` that it
    has none, and the add of a named branch that it has no such branch."""
    from server.code.domain.index.remote import path_repo_name

    listed, empty = _listed_repository_with_no_commit(tmp_path)
    name = path_repo_name(str(empty))
    _the_one_user(monkeypatch, listed)
    answers = []
    with single_user.from_peer():
        for call, request in (
            (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo=str(empty))),
            (
                admin.handle_code_repo_remote_branches,
                CodeRepoRemoteBranchesInput(org=ORG, repo=str(empty)),
            ),
            (admin.handle_code_repo_add, CodeRepoAddInput(org=ORG, repo=str(empty), branch="main")),
        ):
            with pytest.raises(ValidationError) as ei:
                await call(request)
            detail = ei.value.to_detail()
            answers.append((detail["code"], detail["message"]))
    assert answers == [
        ("REMOTE_REFUSED", f"{name} has no branches"),
        ("REMOTE_REFUSED", f"{name} has no branches"),
        ("REMOTE_REFUSED", f"{name} has no branch named 'main'"),
    ]
    assert _registered(plane) == []


@pytest.mark.asyncio
async def test_a_second_checkout_of_one_directory_name_asks_for_the_namespace_of_the_first(
    plane, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when two checkouts whose directories share a name, under different
    folders, are one repository, or when the second is registered on the branch whose
    namespace the first holds: the namespace is made of the directory's name and the
    branch, so the second add answers `REPO_EXISTS` for the namespace. On another
    branch it is added, under its own name."""
    from server.code.domain.index.remote import path_repo_name

    listed, source, _main, _release = _listed_repository(tmp_path)
    other, other_release = _repository(listed / "team")
    assert (source.name, other.name) == ("widgets", "widgets") and source != other
    _the_one_user(monkeypatch, listed)
    with single_user.from_peer():
        first = await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo=str(source), branch="main")
        )
        with pytest.raises(ValidationError) as ei:
            await admin.handle_code_repo_add(
                CodeRepoAddInput(org=ORG, repo=str(other), branch="main")
            )
        second = await admin.handle_code_repo_add(
            CodeRepoAddInput(org=ORG, repo=str(other), branch="release/1.2")
        )
    detail = ei.value.to_detail()
    assert detail["code"] == "REPO_EXISTS"
    assert detail["message"] == (
        f"the namespace code-widgets that {path_repo_name(str(other))} @ main would get is "
        "taken in this org"
    )
    assert (first.repo, first.namespace) == (path_repo_name(str(source)), "code-widgets")
    assert (second.repo, second.namespace, second.remote_head) == (
        path_repo_name(str(other)),
        "code-widgets-release-1-2",
        other_release,
    )
    assert first.repo != second.repo and len(_registered(plane)) == 2
