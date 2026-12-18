"""An absorb's Postgres copy between two databases of the test's own (LOOM_PG_DSN), each
migrated from empty: a repository token, a document source's credential and webhook secret
and a push source's secret land sealed under this deployment's root, a source's crawl
approval is cleared, the org's repositories are marked changed under this deployment's
sequence, and a machine identity whose name another org holds here stays behind; a value
the source's root does not open refuses the copy and leaves nothing of it; and a run that
finds a copy an earlier run committed takes it while it matches the source, and refuses,
deleting nothing on either side, once either side wrote since
(`server/cli/consolidate_pg.py`, `absorb_postgres`)."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.cli.consolidate_pg import absorb_postgres
from server.cli.move_ch import MoveRefused
from server.core import secrets_at_rest
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

SOURCE_ROOT = "absorbed-root-secret-0123456789abcdef"
TARGET_ROOT = "central-root-secret-0123456789abcdef"
ORG = "acme"


@pytest.fixture
async def pair() -> AsyncIterator[tuple[str, str]]:
    async with own_database() as source, own_database() as target:
        yield source, target


async def _execute(dsn: str, *statements: tuple[str, tuple[Any, ...]]) -> None:
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        for sql, args in statements:
            await conn.execute(sql, *args)
    finally:
        await conn.close()


async def _fetch(dsn: str, sql: str, *args: Any) -> list[Any]:
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        return list(await conn.fetch(sql, *args))
    finally:
        await conn.close()


def _sealed(purpose: str, plain: str, root: str) -> str:
    return str(secrets_at_rest._fernet(purpose, root).encrypt(plain.encode()).decode())


def _opens(purpose: str, enc: str, root: str) -> str | None:
    from cryptography.fernet import InvalidToken

    try:
        return str(secrets_at_rest._fernet(purpose, root).decrypt(enc.encode()).decode())
    except InvalidToken:
        return None


async def _seed(dsn: str, root: str) -> None:
    """One org's sealed rows, sealed under `root`, and two of its machine identities."""
    await _execute(
        dsn,
        (
            "INSERT INTO loom.code_repos (org, namespace, version, github_token_enc) "
            "VALUES ($1, 'code-app', 1, $2)",
            (ORG, _sealed("code_repos.token", "repo-token", root)),
        ),
        (
            "INSERT INTO loom.knowledge_sources (org, namespace, name, source_id, version, "
            "org_cursor, credential_enc, secret_enc, approval_enc) "
            "VALUES ($1, 'team', 'drive', $2, 1, $3, $4, $5, $6)",
            (
                ORG,
                uuid.uuid4(),
                f"{ORG}/team/drive",
                _sealed("knowledge_sources.credential", "source-key", root),
                _sealed("knowledge_sources.secret", "hook-secret", root),
                _sealed("knowledge_crawl.approval", "approval", root),
            ),
        ),
        (
            "INSERT INTO loom.knowledge_source_push (org, namespace, source_id, name, "
            "provider, generation, fingerprint, secret_enc) "
            "VALUES ($1, 'team', 'push-1', 'pushed', 'notion', 'g1', 'f1', $2)",
            (ORG, _sealed("knowledge_source_push.secret", "push-secret", root)),
        ),
        *(
            ("INSERT INTO loom.machine_identities (org, name, active) VALUES ($1, $2, true)", a)
            for a in ((ORG, "ci-bot"), (ORG, "deploy-bot"))
        ),
    )


async def test_an_absorb_lands_sealed_values_under_this_deployments_root(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    # Another org of this deployment holds one of the bot names.
    await _execute(
        target,
        (
            "INSERT INTO loom.machine_identities (org, name, active) VALUES ('other', 'ci-bot', true)",
            (),
        ),
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    report = await absorb_postgres(source, target, [ORG], reseal=resealer, progress=lambda _: None)

    assert report.tables["code_repos"] == 1 and report.tables["knowledge_sources"] == 1
    (repo,) = await _fetch(
        target, "SELECT github_token_enc FROM loom.code_repos WHERE org = $1", ORG
    )
    assert _opens("code_repos.token", repo["github_token_enc"], TARGET_ROOT) == "repo-token"
    assert _opens("code_repos.token", repo["github_token_enc"], SOURCE_ROOT) is None
    (src,) = await _fetch(
        target,
        "SELECT credential_enc, secret_enc, approval_enc FROM loom.knowledge_sources "
        "WHERE org = $1",
        ORG,
    )
    assert _opens("knowledge_sources.credential", src["credential_enc"], TARGET_ROOT) == (
        "source-key"
    )
    assert _opens("knowledge_sources.secret", src["secret_enc"], TARGET_ROOT) == "hook-secret"
    # An approval names the deployment that granted it: this one asks again.
    assert src["approval_enc"] == ""
    (push,) = await _fetch(
        target, "SELECT secret_enc FROM loom.knowledge_source_push WHERE org = $1", ORG
    )
    assert _opens("knowledge_source_push.secret", push["secret_enc"], TARGET_ROOT) == (
        "push-secret"
    )
    # Every process of this deployment re-reads the org's repositories at its next read.
    assert await _fetch(target, "SELECT org FROM loom.code_repos_changes") == [(ORG,)]
    bots = await _fetch(target, "SELECT org, name FROM loom.machine_identities ORDER BY org, name")
    assert [tuple(b) for b in bots] == [(ORG, "deploy-bot"), ("other", "ci-bot")]


async def test_a_value_the_source_root_does_not_open_refuses_the_copy(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    source, target = pair
    await _seed(source, "a-root-this-absorb-was-not-given-0123")
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    with pytest.raises(MoveRefused, match="the source's root secret does not open"):
        await absorb_postgres(source, target, [ORG], reseal=resealer, progress=lambda _: None)
    for table in ("code_repos", "knowledge_sources", "machine_identities", "code_repos_changes"):
        assert await _fetch(target, f"SELECT 1 FROM loom.{table} WHERE org = $1", ORG) == []


@pytest.mark.parametrize("written", ["", "here", "there"])
async def test_a_copy_an_earlier_run_committed_is_taken_or_refused_and_never_deleted(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch, written: str
) -> None:
    """The copy committed and its record was not written: the orgs are served here since,
    so a bot of theirs may have written. A rerun deletes nothing of theirs here."""
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    first = await absorb_postgres(source, target, [ORG], reseal=resealer, progress=lambda _: None)
    add_bot = "INSERT INTO loom.machine_identities (org, name, active) VALUES ($1, $2, true)"
    if written:
        await _execute(target if written == "here" else source, (add_bot, (ORG, "late-bot")))
    again = absorb_postgres(source, target, [ORG], reseal=resealer, progress=lambda _: None)
    if not written:
        assert (await again).tables == {t: n for t, n in first.tables.items() if n}
    else:
        with pytest.raises(MoveRefused, match="machine_identities") as e:
            await again
        assert "neither side is overwritten" in str(e.value)
    names = await _fetch(target, "SELECT name FROM loom.machine_identities WHERE org = $1", ORG)
    expected = {"ci-bot", "deploy-bot"} | ({"late-bot"} if written == "here" else set())
    assert {r["name"] for r in names} == expected
