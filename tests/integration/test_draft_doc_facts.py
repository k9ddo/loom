"""A module's cited facts gathered from a repository indexed here, in process: its
public symbols and entry points, its callers outside it, what it calls outside it, its
tests and its purpose from a docstring or a README, each with a citation the code index
verifies at the indexed head; the scope a path names and the paths closest to one it
does not hold; and a tree's documents grouped by module.

Skips without LOOM_CH_HOST (house rule)."""

from __future__ import annotations

import os
import shutil
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from tests.integration._in_process import stores
from tests.integration._indexed_repo import Repo, index_commit
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

ORG = unique_org("draftfacts")
INIT = '"""Upload service.\n\nStores the files people send. It retries twice.\n"""\n'
API = """from fastapi import APIRouter

from services.store.s3 import put

__all__ = ["UploadHandler", "handle"]

app = APIRouter()


class UploadHandler:
    \"\"\"Takes one upload. Then stores it.\"\"\"

    def save(self, data):
        return put(data)


def _helper():
    return 1


@app.get("/upload")
def handle():
    return _helper()
"""
S3 = "def put(data):\n    return data\n"
BILLING = "from services.upload.api import handle\n\n\ndef charge():\n    return handle()\n"
README = "# Billing\n\nCharges for uploads. Monthly.\n\n## Usage\n\nCall charge.\n"
TEST_API = "from services.upload.api import handle\n\n\ndef test_handle():\n    assert handle()\n"
# Five calls inside the module, at a path that sorts ahead of web/app.py's one, and a
# second call out of it
ROUTES = (
    "from services.store.s3 import put\nfrom services.upload.api import handle\n\n\n"
    "def _serve():\n" + "    handle()\n" * 5 + "    return put(1)\n"
)
WEB = "from services.upload.api import handle\n\n\ndef index():\n    return handle()\n"
GUIDE = "# Guide\n\nHow to upload.\n"
QUEUE = "package jobs\n\n// Run starts the queue.\nfunc Run() {}\n"
RETRY = (
    "// Package retry implements backoff.\npackage retry\n\n// Backoff waits.\nfunc Backoff() {}\n"
)
FILES = {  # in index order: a call binds to a definition indexed before it
    "services/store/s3.py": S3,
    "services/upload/api.py": API,
    "services/upload/__init__.py": INIT,
    "services/upload/routes.py": ROUTES,
    "services/upload/tests/test_api.py": TEST_API,
    "services/billing/x.py": BILLING,
    "web/app.py": WEB,
    "services/billing/README.md": README,
    "services/uploads_legacy/old.py": "def old():\n    return 0\n",
    "services/docs/guide.md": GUIDE,
    "jobs/queue.go": QUEUE,
    "jobs/retry/retry.go": RETRY,
}


@dataclass
class _Env:
    repo: Any  # CodeRepo
    cfg: Any  # RepoConfig
    ns: str
    head: str  # the indexed commit


@pytest.fixture
async def env(ch_client: Any, tmp_path: Path) -> AsyncIterator[_Env]:
    """acme/shop-<tag> indexed at one commit, with the test map row the weekly pass
    writes for the upload module's own test."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("set LOOM_CH_HOST to a ClickHouse")
    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    from server.code.domain.index.repos import RepoConfig, set_registry_repos
    from server.code.store.index import CodeRepo
    from server.code.store.index.rows import build_row

    tag = uuid.uuid4().hex[:6]
    git = Repo(tmp_path / "shop")
    cfg = RepoConfig(
        org=ORG,
        namespace=f"code-shop-{tag}",
        repo=f"acme/shop-{tag}",
        git_dir=str(git.root / ".git"),
        git_remote=f"https://github.com/acme/shop-{tag}.git",
        git_branch="main",
        path_prefixes=("",),
        github_token="",
        source="registry",
    )
    set_registry_repos([cfg], frozenset())
    head = git.commit(FILES)
    async with stores():
        await index_commit(ORG, cfg.namespace, git, head, list(FILES))
        repo = CodeRepo()
        row = build_row(
            "code_test_map",
            org=ORG,
            namespace=cfg.namespace,
            src_path="services/upload/api.py",
            method="path_convention",
            test_path="services/upload/tests/test_api.py",
            confidence=0.7,
            evidence="stem 'api'",
        )
        await repo.insert_rows("code_test_map", [row])
        yield _Env(repo, cfg, cfg.namespace, head)
    set_registry_repos([], frozenset())


async def _gather(env: _Env, path: str) -> Any:
    from server.code.app import draft_doc_facts

    sf = await draft_doc_facts.resolve_scope(env.repo, ORG, env.ns, path)
    assert sf is not None
    head = await env.repo.get_state(ORG, env.ns, "git_head")
    return await draft_doc_facts.gather(env.repo, ORG, env.ns, sf, commit=head)


async def _verdicts(env: _Env, facts: list[Any]) -> set[tuple[str, str]]:
    from server.code.app.citations import verify_index_citations
    from server.code.app.common import as_of_watch, index_as_of
    from server.code.domain.index import citations as cit

    cits = [
        cit.Citation(
            kind="location",
            text=f"{f.path}:{f.start}-{f.end}",
            path=f.path,
            start_line=f.start,
            end_line=f.end,
        )
        for f in facts
    ]
    across = await as_of_watch(index_as_of, env.repo, ORG, env.ns)
    judged = await verify_index_citations(across, [env.ns], cits, cfg=env.cfg)
    return {(c.verdict, c.reason) for c in judged}


async def test_gather_lists_public_symbols_and_entry_points_at_the_head(env: _Env) -> None:
    """AC 1: the public symbols (by `__all__`, so not `_helper` or `app`), the route,
    the callers outside the module (web/app.py too, though five call sites inside it sort
    first), the definition it calls outside it and from how many places, its test and
    its docstring, each citation resolved by the verifier."""
    facts = await _gather(env, "services/upload")
    by = {
        s: [f for f in facts.facts if f.section == s]
        for s in ("entry_points", "public", "called_by", "calls_into", "tests")
    }
    assert sorted(f.symbol for f in by["public"]) == [
        "services.upload.api::UploadHandler",
        "services.upload.api::handle",
    ]
    assert facts.public_heading == "Public symbols"
    assert [(f.text, f.path) for f in by["entry_points"]] == [
        ("`GET /upload` (HTTP route)", "services/upload/api.py")
    ]
    assert sorted((f.text, f.path) for f in by["called_by"]) == [
        (
            "`services.billing.x::charge` calls `services.upload.api::handle`",
            "services/billing/x.py",
        ),
        ("`web.app::index` calls `services.upload.api::handle`", "web/app.py"),
    ]
    assert [(f.text, f.path, f.start) for f in by["calls_into"]] == [
        ("`services.store.s3::put`, called from 2 places here", "services/store/s3.py", 1)
    ]
    assert [(f.text, f.path, f.start) for f in by["tests"]] == [
        (
            "`services/upload/tests/test_api.py` tests 1 file here (path_convention)",
            "services/upload/tests/test_api.py",
            4,
        )
    ]
    assert facts.purpose_from == "docstring"
    assert [f.text for f in facts.purpose] == ["Upload service."]
    assert (facts.unread, facts.files_truncated, facts.commit) == (
        frozenset(),
        False,
        env.head[:12],
    )
    assert [p for p, _ in facts.files] == [
        "services/upload/__init__.py",
        "services/upload/api.py",
        "services/upload/routes.py",
        "services/upload/tests/test_api.py",
    ]
    assert await _verdicts(env, [*facts.purpose, *facts.facts]) == {("resolved", "")}


async def test_gather_reads_a_readme_purpose(env: _Env) -> None:
    facts = await _gather(env, "services/billing")
    assert facts.purpose_from == "readme"
    assert [(f.text, f.path) for f in facts.purpose] == [
        ("Charges for uploads.", "services/billing/README.md"),
        ("Monthly.", "services/billing/README.md"),
    ]
    assert await _verdicts(env, list(facts.purpose)) == {("resolved", "")}


async def test_a_go_purpose_is_the_directory_own_package_comment(env: _Env) -> None:
    """A subpackage's comment describes the subpackage, never the directory above it."""
    facts = await _gather(env, "jobs")
    assert (facts.purpose_from, facts.purpose) == ("none", ())
    facts = await _gather(env, "jobs/retry")
    assert facts.purpose_from == "docstring"
    assert [(f.text, f.path) for f in facts.purpose] == [
        ("Package retry implements backoff.", "jobs/retry/retry.go")
    ]
    assert await _verdicts(env, list(facts.purpose)) == {("resolved", "")}


async def test_resolve_scope_and_closest_paths(env: _Env, monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.app import draft_doc_facts

    sf = await draft_doc_facts.resolve_scope(env.repo, ORG, env.ns, "services/upload")
    assert sf is not None and sf.scope.is_dir and not sf.truncated
    assert len(sf.files) == 4
    sf = await draft_doc_facts.resolve_scope(env.repo, ORG, env.ns, "services/upload/api.py")
    assert sf is not None and not sf.scope.is_dir
    assert [f["path"] for f in sf.files] == ["services/upload/api.py"]
    assert (sf.files[0]["lang"], sf.files[0]["module"]) == ("python", "services/upload")
    assert len(sf.files[0]["blob_sha"]) == 40
    assert await draft_doc_facts.resolve_scope(env.repo, ORG, env.ns, "services/uplod") is None
    near = await draft_doc_facts.closest_paths(env.repo, ORG, env.ns, "services/uplod")
    assert near[:2] == ["services/upload", "services/uploads_legacy"]
    # The cap's worth of files (jobs/queue.go, jobs/retry/retry.go) sort ahead of
    # services: each name is one candidate, so a misspelt top-level directory finds it.
    monkeypatch.setattr(draft_doc_facts, "CLOSEST_READ_MAX", 2)
    near = await draft_doc_facts.closest_paths(env.repo, ORG, env.ns, "servics")
    assert near == ["services"]


async def test_scope_groups_group_by_module(env: _Env) -> None:
    from server.code.domain.draft_doc import NON_CODE_LANGS

    async def groups(after: str) -> list[tuple[str, int]]:
        rows = await env.repo.scope_groups(
            ORG,
            env.ns,
            prefix="services/",
            root_group="services",
            non_code=sorted(NON_CODE_LANGS),
            after=after,
            limit=10,
        )
        return [(r["group_path"], int(r["files"])) for r in rows]

    assert await groups("") == [
        ("services/billing", 2),
        ("services/store", 1),
        ("services/upload", 4),
        ("services/uploads_legacy", 1),
    ]
    assert await groups("services/store") == [
        ("services/upload", 4),
        ("services/uploads_legacy", 1),
    ]


async def test_a_failed_callers_read_leaves_its_section_unread(
    env: _Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.code.domain import draft_doc as dd

    async def callers_down(*args: Any, **kw: Any) -> Any:
        raise ConnectionError("the edge table did not answer")

    monkeypatch.setattr(env.repo, "edges_for_symbols", callers_down)
    facts = await _gather(env, "services/upload")
    assert facts.unread == frozenset({"called_by"})
    assert not [f for f in facts.facts if f.section == "called_by"]
    assert [f for f in facts.facts if f.section == "calls_into"]
    _, content = dd.render(
        dd.DocText(
            scope=facts.scope,
            repo_label="acme/shop",
            repo_ref="github.com/acme/shop",
            commit=facts.commit,
            purpose_from=facts.purpose_from,
            purpose=facts.purpose,
            cut=dd.cut(facts.facts),
            public_heading=facts.public_heading,
            decisions=(),
            decisions_more=0,
            undecided=0,
            undecided_url="",
            link=dd.citation_link("", forge="", commit=facts.commit),
            unread=facts.unread,
        )
    )
    assert f"## Called by\n\n{dd.UNREAD}\n" in content


async def test_the_root_reads_no_callers_or_callees(
    env: _Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The root has no outside: neither edge read runs, so neither section is unread."""

    async def no_read(*args: Any, **kw: Any) -> Any:
        raise AssertionError("the root read call edges")

    monkeypatch.setattr(env.repo, "edges_for_symbols", no_read)
    monkeypatch.setattr(env.repo, "callee_site_counts", no_read)
    facts = await _gather(env, "")
    assert (facts.scope.path, facts.unread) == ("", frozenset())
    assert not [f for f in facts.facts if f.section in ("called_by", "calls_into")]
    assert [f for f in facts.facts if f.section == "public"]
