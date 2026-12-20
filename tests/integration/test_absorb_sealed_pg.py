"""An absorb's Postgres copy between two databases of the test's own (LOOM_PG_DSN), each
migrated from empty: a repository token, a document source's credential and webhook secret
and a push source's secret land sealed under this deployment's root, a source's crawl
approval is cleared, the org's repositories are marked changed under this deployment's
sequence, a machine identity whose name another org holds here stays behind, one
another org saved here while the copy ran refuses its commit, and a save that waited on the
copy refuses a name the copy brought; the org's grants, groups with their members and collection tree land in this deployment's heads as
the source held them, revoked, pending and deleted rows too, and so do its corrections; the token revocations of the
org and its bots land past this deployment's revocation counter; a value
the source's root does not open refuses the copy and leaves nothing of it; a run that
finds a copy an earlier run committed takes it while the source matches what the copy
recorded, whatever this deployment wrote since, and refuses, deleting nothing on either
side, once the source wrote since; and rows of the org that no absorb copy wrote refuse
(`server/cli/consolidate_pg.py`, `absorb_postgres`)."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.cli import consolidate_pg
from server.cli.consolidate_ch import Diverged
from server.cli.consolidate_pg import absorb_postgres
from server.cli.move_ch import MoveRefused
from server.core import secrets_at_rest
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

SOURCE_ROOT = "absorbed-root-secret-0123456789abcdef"
TARGET_ROOT = "central-root-secret-0123456789abcdef"
ORG = "acme"
ABSORB = f"absorb:source-deployment:{ORG}"


def _quiet(_line: str) -> None:
    pass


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
    report = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )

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


_GRANTS = (
    "INSERT INTO loom.namespace_grants (org, namespace, subject, role, granted_at, "
    "granted_by, revoked_at, version, status, pending_role, pending_since) VALUES "
    "($1, 'team', 'ana@acme.test', 'admin', '2026-01-02 03:04:05+00', 'root', NULL, 7, "
    "'active', NULL, NULL), "
    "($1, 'team', 'bo@acme.test', 'writer', '2026-01-02 03:04:05+00', 'ana@acme.test', "
    "'2026-02-03 04:05:06+00', 9, 'active', NULL, NULL), "
    "($1, 'docs', 'cy@acme.test', 'reader', '2026-01-02 03:04:05+00', 'ana@acme.test', NULL, "
    "3, 'pending', 'writer', '2026-03-04 05:06:07+00')"
)


_GROUPS = (
    "INSERT INTO loom.principal_groups (org, group_id, display_name, external_id, deleted, "
    "created_at, updated_at, version) VALUES "
    "($1, 'g-eng', 'Engineering', 'scim-1', false, '2026-01-02 03:04:05.123+00', "
    "'2026-01-03 03:04:05.456+00', 4), "
    "($1, 'g-old', 'Old team', '', true, '2026-01-02 03:04:05+00', '2026-01-04 03:04:05+00', 2)"
)
_MEMBERS = (
    "INSERT INTO loom.principal_group_members (org, group_id, member) VALUES "
    "($1, 'g-eng', 'ana@acme.test'), ($1, 'g-eng', 'bo@acme.test')"
)
_COLLECTIONS = (
    "INSERT INTO loom.collections (org, namespace, parent, owner, created_at, deleted, version) "
    "VALUES ($1, 'handbook', '', 'ana@acme.test', '2026-01-02 03:04:05.789+00', false, 3), "
    "($1, 'handbook-hr', 'handbook', 'bo@acme.test', '2026-01-05 03:04:05+00', true, 5)"
)
# Each head the copy carries, read back whole in its key's order.
_HEADS = {
    "namespace_grants": "namespace, subject",
    "principal_groups": "group_id",
    "principal_group_members": "group_id, member",
    "collections": "namespace",
}


async def test_the_orgs_grants_groups_and_collections_land_in_this_deployments_heads(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    await _execute(
        source, (_GRANTS, (ORG,)), (_GROUPS, (ORG,)), (_MEMBERS, (ORG,)), (_COLLECTIONS, (ORG,))
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    report = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )

    counts = {"namespace_grants": 3, "principal_groups": 2, "principal_group_members": 2}
    for table, order in _HEADS.items():
        assert report.tables[table] == counts.get(table, 2), table
        read = f"SELECT * FROM loom.{table} WHERE org = $1 ORDER BY {order}"
        held = [dict(r) for r in await _fetch(source, read, ORG)]
        landed = [dict(r) for r in await _fetch(target, read, ORG)]
        assert held and landed == held, table


async def test_the_orgs_retention_is_read_from_its_postgres_and_its_row_lands(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres authority an org's default retention and its namespaces' are
    Postgres rows: the check for retention of their own reads them there, and the copy
    carries the org's row."""
    import asyncpg

    from server.cli import consolidate_pg as cp

    source, target = pair
    await _seed(source, SOURCE_ROOT)
    retention = (
        "INSERT INTO loom.org_retention (org, retention_days, retention_changed_at, "
        "retention_lowered_at, updated_by, updated_at, version) "
        "VALUES ($1, $2, now(), now(), 'admin', now(), 1)"
    )
    namespace = "INSERT INTO loom.namespaces (org, namespace, warm_days) VALUES ($1, $2, $3)"
    await _execute(
        source,
        (retention, (ORG, 0)),
        (retention, ("other", 30)),
        (namespace, (ORG, "team", 0)),
        (namespace, ("other", "team", 7)),
    )

    async def own() -> list[str]:
        conn = await asyncpg.connect(source)
        try:
            return sorted(await cp.own_retention(conn, [ORG]))
        finally:
            await conn.close()

    assert await own() == []
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    report = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    assert report.tables["org_retention"] == 1
    read = "SELECT org, retention_days, version FROM loom.org_retention ORDER BY org"
    assert [tuple(r) for r in await _fetch(target, read)] == [(ORG, 0, 1)]
    await _execute(
        source,
        ("UPDATE loom.org_retention SET retention_days = 30 WHERE org = $1", (ORG,)),
        ("UPDATE loom.namespaces SET warm_days = 7 WHERE org = $1", (ORG,)),
    )
    assert await own() == [ORG, f"{ORG}/team"]


async def test_the_orgs_scim_tokens_land_revoked_ones_too(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An org's own SCIM tokens are hashes the org's directory sends: they land with the
    org's sign-in connection, a revoked one too, so a revoked token stays refused."""
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    insert = (
        "INSERT INTO loom.org_scim_tokens (org, token_hash, revoked_at) "
        "VALUES ($1, $2, CASE WHEN $3 THEN now() END)"
    )
    await _execute(
        source,
        (insert, (ORG, "a" * 64, False)),
        (insert, (ORG, "b" * 64, True)),
        (insert, ("other", "c" * 64, False)),
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    report = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    assert report.tables["org_scim_tokens"] == 2
    read = "SELECT org, token_hash, created_at, revoked_at FROM loom.org_scim_tokens"
    held = [tuple(r) for r in await _fetch(source, read + " WHERE org = $1 ORDER BY 2", ORG)]
    assert [tuple(r) for r in await _fetch(target, read + " ORDER BY 2")] == held


async def test_the_orgs_record_heads_land_one_for_each_writer_with_their_fields(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A requirement key holds one head for each writer, and a head's field rows reference
    it: both writers' heads of one key land with their fields, column for column, and
    another org's stay behind."""
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    head = (
        "INSERT INTO loom.records (org, namespace, schema_name, memory_key, record_id, "
        "schema_id, identity_agent, user_id, session_id, record_json, created_at, "
        "updated_at, version) VALUES ($1, 'team', 'requirement', 'req-1', $2, $3, $4, $5, "
        "'-', $6, now(), now(), 1)"
    )
    field = (
        "INSERT INTO loom.record_fields (org, namespace, record_id, field_name, field_type, "
        "value_string) VALUES ($1, 'team', $2, 'title', 'string', $3)"
    )
    schema_id = uuid.uuid4()
    writers = [(ORG, uuid.uuid4(), "agent-a", "alice"), (ORG, uuid.uuid4(), "agent-b", "bob")]
    other = ("other", uuid.uuid4(), "agent-a", "carol")
    await _execute(
        source,
        *(
            (head, (org, rid, schema_id, agent, user, json.dumps({"title": user})))
            for org, rid, agent, user in [*writers, other]
        ),
        *((field, (org, rid, json.dumps(user))) for org, rid, _, user in [*writers, other]),
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    report = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    assert (report.tables["records"], report.tables["record_fields"]) == (2, 2)
    for read in (
        "SELECT * FROM loom.records ORDER BY org, identity_agent",
        "SELECT * FROM loom.record_fields ORDER BY org, value_string",
    ):
        held = [tuple(r) for r in await _fetch(source, read) if r["org"] == ORG]
        assert len(held) == 2
        assert [tuple(r) for r in await _fetch(target, read)] == held


async def test_the_orgs_knowledge_reports_land_with_their_words_and_person_keys(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A knowledge report lands column for column: its words as the JSON text the codec
    stores, a NUL and a non-ASCII letter included, and its evidence and person keys as
    arrays; another org's report stays behind."""
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    insert = (
        "INSERT INTO loom.knowledge_reports (org, namespace, report_id, version, kind, "
        "state, problem, evidence, reporter, created_at, updated_at, person_keys, "
        "copied_at) VALUES ($1, 'team', $2, 3, 'incorrect', 'open', $3, $4, $5, now(), "
        "now(), $6, now())"
    )
    await _execute(
        source,
        *(
            (
                insert,
                (
                    org,
                    str(uuid.uuid4()),
                    json.dumps(f"wrong \x00 é: {who}", ensure_ascii=False),
                    ["m-1"],
                    who,
                    [f"{org}/{who}"],
                ),
            )
            for org, who in ((ORG, "alice"), (ORG, "bob"), ("other", "carol"))
        ),
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    report = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    assert report.tables["knowledge_reports"] == 2
    read = "SELECT * FROM loom.knowledge_reports ORDER BY org, reporter"
    held = [tuple(r) for r in await _fetch(source, read) if r["org"] == ORG]
    assert len(held) == 2
    assert [tuple(r) for r in await _fetch(target, read)] == held


async def test_the_orgs_corrections_land_with_their_words_and_person_keys(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A correction lands column for column: its words as the JSON text the writer stores,
    a NUL included, and its people and person keys as arrays; another org's stays behind."""
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    insert = (
        "INSERT INTO loom.corrections (org, namespace, correction_id, version, attempt, "
        "opened_by, people, inputs, limits, max_idle_s, state, reason, opened_at, "
        "updated_at, person_keys, copied_at) VALUES ($1, 'team', $2, 2, 0, $3, $4, '{}', "
        "'{}', 600, 'cancelled', $5, now(), now(), $6, now())"
    )
    await _execute(
        source,
        *(
            (
                insert,
                (
                    org,
                    str(uuid.uuid4()),
                    who,
                    [who],
                    json.dumps(f"stale \x00 {who}"),
                    [f"{org}/{who}"],
                ),
            )
            for org, who in ((ORG, "alice"), (ORG, "bob"), ("other", "carol"))
        ),
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    report = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    assert report.tables["corrections"] == 2
    read = "SELECT * FROM loom.corrections ORDER BY org, opened_by"
    held = [tuple(r) for r in await _fetch(source, read) if r["org"] == ORG]
    assert len(held) == 2
    assert [tuple(r) for r in await _fetch(target, read)] == held


async def test_the_orgs_revocations_land_past_this_deployments_revocation_counter(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The revocations that name the org or a bot it brings land in the copy's transaction,
    each taking a seq past this deployment's counter, which its processes' delta reads
    follow; another org's, a bot's whose name another org holds here and a lapsed one stay
    behind, a key revoked on both sides keeps both, and one lapsed here takes the source's
    row whole. A cutoff naming neither lands without its reason. A person the source
    revoked outright refuses the absorb until this deployment revokes them too, as
    written."""
    import asyncpg

    from server.cli import absorb_revocations_pg
    from server.cli.consolidate_pg import held_bots

    source, target = pair
    await _seed(source, SOURCE_ROOT)
    token = "0123456789abcdef0123456789abcdef"
    insert = (
        "INSERT INTO loom.revoked_tokens (kind, key, folded, issued_before, expires_at, "
        "reason, version, seq) VALUES ($1, $2, lower($2), CASE WHEN $3 THEN now() END, "
        "now() + $4 * interval '1 hour', $5, $6, $7)"
    )
    await _execute(
        source,
        *(
            (insert, (kind, key, cut, hours, "", 2, n))
            for n, (kind, key, cut, hours) in enumerate(
                [
                    ("subject_or_jti", f"{ORG}/user:u-1", False, 24),
                    ("cutoff", f"{ORG}/user:u-2", True, 24),
                    ("org_scim", f"{ORG}/bob@acme.example", False, 24),
                    ("subject_or_jti", "sa:ci-bot", False, 1),
                    ("subject_or_jti", token, False, 1),
                    ("subject_or_jti", "other/user:u-1", False, 24),
                    ("subject_or_jti", "sa:deploy-bot", False, 24),
                    ("subject_or_jti", f"{ORG}/user:lapsed", False, -1),
                ],
                start=1,
            )
        ),
    )
    await _execute(
        target,
        ("INSERT INTO loom.revocation_seq (seq) VALUES (6)", ()),
        (insert, ("subject_or_jti", "sa:ci-bot", True, 48, "rotated", 7, 5)),
        (
            "INSERT INTO loom.machine_identities (org, name, active) VALUES ('other', $1, true)",
            ("deploy-bot",),
        ),
    )
    person = (insert, ("scim", "ann@acme.example", False, 24, "", 1, 9))
    await _execute(
        source, person, (insert, ("cutoff", "bob@acme.example", True, 24, "left", 2, 10))
    )
    # Lapsed here: an outright revocation of a key the source revokes outright, with its own
    # reason, and a later cutoff of a key the source cuts off.
    lapsed = (
        "INSERT INTO loom.revoked_tokens (kind, key, folded, issued_before, expires_at, "
        "reason, version, seq) VALUES ($1, $2, lower($2), $3, now() - interval '2 hours', "
        "'stale', 9, $4)"
    )
    await _execute(
        target,
        (lapsed, ("subject_or_jti", f"{ORG}/user:u-1", None, 3)),
        (lapsed, ("cutoff", f"{ORG}/user:u-2", datetime.now(UTC) + timedelta(hours=1), 4)),
    )
    src, dst = await asyncpg.connect(source), await asyncpg.connect(target)
    try:
        held = await held_bots(dst, [ORG])
        why = await absorb_revocations_pg.refusal(src, dst, [ORG], held)
        assert why is not None and "'ann@acme.example'" in why
        # The token gates match a key exactly, so a revocation here in another case admits it.
        await _execute(
            target, (insert, ("subject_or_jti", "Ann@acme.example", False, 24, "", 1, 1))
        )
        why = await absorb_revocations_pg.refusal(src, dst, [ORG], held)
        assert why is not None and "'ann@acme.example'" in why
        await _execute(
            target, (insert, ("subject_or_jti", "ann@acme.example", False, 24, "", 1, 2))
        )
        assert await absorb_revocations_pg.refusal(src, dst, [ORG], held) is None
    finally:
        await src.close()
        await dst.close()
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    report = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    assert report.revocations == 6
    rows = await _fetch(
        target,
        "SELECT kind, key, issued_before IS NULL AS outright, issued_before < now() AS past, "
        "expires_at > now() AS live, reason, version, seq "
        "FROM loom.revoked_tokens WHERE seq > 6 ORDER BY seq",
    )
    assert sorted((r["kind"], r["key"]) for r in rows) == sorted(
        [
            ("subject_or_jti", f"{ORG}/user:u-1"),
            ("cutoff", f"{ORG}/user:u-2"),
            ("org_scim", f"{ORG}/bob@acme.example"),
            ("subject_or_jti", "sa:ci-bot"),
            ("subject_or_jti", token),
            ("cutoff", "bob@acme.example"),
        ]
    )
    assert [r["seq"] for r in rows] == [7, 8, 9, 10, 11, 12]
    assert await _fetch(target, "SELECT seq FROM loom.revocation_seq") == [(12,)]
    by_key = {r["key"]: r for r in rows}
    bot = by_key["sa:ci-bot"]
    assert (bot["outright"], bot["reason"], bot["version"]) == (True, "rotated", 8)
    # The lapsed rows took the source's whole: its reason, its earlier cutoff, its expiry.
    renewed, cut = by_key[f"{ORG}/user:u-1"], by_key[f"{ORG}/user:u-2"]
    assert (renewed["live"], renewed["reason"], renewed["version"]) == (True, "", 10)
    assert (cut["live"], cut["outright"], cut["past"], cut["reason"]) == (True, False, True, "")
    assert by_key["bob@acme.example"]["reason"] == ""


async def test_a_value_the_source_root_does_not_open_refuses_the_copy(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    source, target = pair
    await _seed(source, "a-root-this-absorb-was-not-given-0123")
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    with pytest.raises(MoveRefused, match="the source's root secret does not open"):
        await absorb_postgres(
            source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
        )
    for table in ("code_repos", "knowledge_sources", "machine_identities", "code_repos_changes"):
        assert await _fetch(target, f"SELECT 1 FROM loom.{table} WHERE org = $1", ORG) == []
    assert await _fetch(target, "SELECT 1 FROM loom.absorb_copies") == []


@pytest.mark.parametrize("written", ["", "here", "there"])
async def test_a_copy_an_earlier_run_committed_is_taken_or_refused_and_never_deleted(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch, written: str
) -> None:
    """The copy committed and a later step of its pass stopped: the orgs are served here
    since, so a bot of theirs may have written. A rerun compares the source with what the
    copy recorded, and deletes nothing of theirs on either side."""
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    first = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    (row,) = await _fetch(target, "SELECT absorb_id, orgs, tallies::text FROM loom.absorb_copies")
    assert (row["absorb_id"], row["orgs"]) == (ABSORB, [ORG])
    assert json.loads(row["tallies"])["machine_identities"][0] == 2
    add_bot = "INSERT INTO loom.machine_identities (org, name, active) VALUES ($1, $2, true)"
    if written:
        await _execute(target if written == "here" else source, (add_bot, (ORG, "late-bot")))
    again = absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    if written == "there":
        with pytest.raises(Diverged, match="machine_identities") as e:
            await again
        assert "neither side is overwritten" in str(e.value)
    else:
        report = await again
        assert report.copied_before
        assert report.tables == {t: n for t, n in first.tables.items() if n}
    names = await _fetch(target, "SELECT name FROM loom.machine_identities WHERE org = $1", ORG)
    expected = {"ci-bot", "deploy-bot"} | ({"late-bot"} if written == "here" else set())
    assert {r["name"] for r in names} == expected


async def test_a_bot_name_another_org_saved_while_the_copy_ran_refuses_its_commit(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The names other orgs hold here are read before the copy: a name another org saved
    after that read, before the copy's lock, refuses the commit, which leaves nothing of the
    copy, and a rerun leaves the name out."""
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    await _execute(
        target,
        (
            "INSERT INTO loom.machine_identities (org, name, active) VALUES ('other', 'ci-bot', true)",
            (),
        ),
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    held = consolidate_pg.held_bots

    async def read_before_the_save(conn: Any, orgs: list[str]) -> list[str]:
        return []

    monkeypatch.setattr(consolidate_pg, "held_bots", read_before_the_save)
    with pytest.raises(MoveRefused, match=r"names this copy brought while it ran \(ci-bot\)"):
        await absorb_postgres(
            source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
        )
    assert await _fetch(target, "SELECT 1 FROM loom.absorb_copies") == []
    bots = await _fetch(target, "SELECT org, name FROM loom.machine_identities ORDER BY org, name")
    assert [tuple(b) for b in bots] == [("other", "ci-bot")]
    monkeypatch.setattr(consolidate_pg, "held_bots", held)
    await absorb_postgres(source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB)
    bots = await _fetch(target, "SELECT org, name FROM loom.machine_identities ORDER BY org, name")
    assert [tuple(b) for b in bots] == [(ORG, "deploy-bot"), ("other", "ci-bot")]


async def test_a_bot_save_that_waited_on_the_copy_refuses_a_name_it_brought(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A save of another org's bot that read the name in no org before the copy committed
    waits on the copy's lock, then finds the name in the absorbed org and writes nothing:
    the absorbed bot is neither deleted nor joined by a second row of its name."""
    from server.auth import pg_machines
    from server.core import mode_steps, pg

    source, target = pair
    await _seed(source, SOURCE_ROOT)
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    await pg.close_pool()
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_dsn", target)
    monkeypatch.setattr(pg, "_expected", None)
    monkeypatch.setattr(mode_steps, "_passed", {pg_machines.STEP})
    row = {
        "org": "other",
        "name": "deploy-bot",
        "ns_roles": [("team", "writer")],
        "public_keys": "",
        "issuer": "",
        "audience": "",
        "claims": {},
        "active": 1,
        "updated_by": "cli:test",
        "updated_at": datetime.now(UTC),
        "agent_claim": "",
        "jwks_uri": "",
        "max_token_s": 3600,
        "max_agents": 1000,
        "platform_admin": 0,
        "max_access_token_s": 3600,
    }
    hold = consolidate_pg._hold_bot_saves
    saves: list[asyncio.Task[bool]] = []

    async def save_while_held(conn: Any, orgs: list[str]) -> None:
        await hold(conn, orgs)
        saves.append(asyncio.create_task(pg_machines.save(row)))
        for _ in range(200):
            (waiting,) = await _fetch(
                target,
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                "AND wait_event_type = 'Lock'",
            )
            if waiting[0]:
                return
            await asyncio.sleep(0.05)
        raise AssertionError("the save never waited on the copy's lock")

    monkeypatch.setattr(consolidate_pg, "_hold_bot_saves", save_while_held)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    try:
        await absorb_postgres(
            source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
        )
        assert await saves[0] is False
    finally:
        for task in saves:
            task.cancel()
        await pg.close_pool()
    bots = await _fetch(target, "SELECT org, name FROM loom.machine_identities ORDER BY org, name")
    assert [tuple(b) for b in bots] == [(ORG, "ci-bot"), (ORG, "deploy-bot")]


async def test_a_rerun_compares_only_the_bots_the_copy_brought(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The copy records the names other orgs held here, whose source bots stayed behind, and
    counts only the bots it brought: the source changing a bot left behind is no write of the
    orgs, and a rerun takes the copy."""
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    await _execute(
        target,
        (
            "INSERT INTO loom.machine_identities (org, name, active) VALUES ('other', 'ci-bot', true)",
            (),
        ),
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    await absorb_postgres(source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB)
    (row,) = await _fetch(target, "SELECT held_bots, tallies::text FROM loom.absorb_copies")
    assert row["held_bots"] == ["ci-bot"]
    assert json.loads(row["tallies"])["machine_identities"][0] == 1
    await _execute(
        source,
        (
            "UPDATE loom.machine_identities SET active = false WHERE org = $1 AND name = 'ci-bot'",
            (ORG,),
        ),
    )
    again = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    assert again.copied_before


async def test_rows_of_the_orgs_no_absorb_copy_wrote_refuse_the_copy(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    await _execute(
        target,
        (
            "INSERT INTO loom.machine_identities (org, name, active) VALUES ($1, 'mine', true)",
            (ORG,),
        ),
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    with pytest.raises(MoveRefused, match="no absorb copy wrote .machine_identities 1"):
        await absorb_postgres(
            source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
        )
    names = await _fetch(target, "SELECT name FROM loom.machine_identities WHERE org = $1", ORG)
    assert [r["name"] for r in names] == ["mine"]
    assert await _fetch(target, "SELECT 1 FROM loom.absorb_copies") == []


_STATE = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, written_at) "
    "VALUES ($1, $2, $3, $4, now())"
)


async def test_the_vector_state_this_deployments_workers_wrote_is_written_over_and_kept(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """This deployment's workers write the orgs' vector state from the chunks the ClickHouse
    passes landed, before any Postgres copy and after it: the copy writes the source's row
    over theirs, keeps a row only they hold, and a rerun once they wrote again takes it."""
    source, target = pair
    await _seed(source, SOURCE_ROOT)
    await _execute(source, (_STATE, (ORG, "team", "method", "hnsw")))
    await _execute(
        target,
        (_STATE, (ORG, "team", "method", "brute_force")),
        (_STATE, (ORG, "notes", "terms", "swept")),
    )
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    resealer = lambda purpose, enc: secrets_at_rest.sealed_from(purpose, enc, SOURCE_ROOT)  # noqa: E731
    first = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    assert first.tables["chunk_vector_state"] == 1
    state = "SELECT namespace, slot, value FROM loom.chunk_vector_state WHERE org = $1 ORDER BY 1"
    landed = [("notes", "terms", "swept"), ("team", "method", "hnsw")]
    assert [tuple(r) for r in await _fetch(target, state, ORG)] == landed
    await _execute(
        target,
        (
            "UPDATE loom.chunk_vector_state SET value = 'swept again', written_at = now() "
            "WHERE org = $1 AND slot = 'terms'",
            (ORG,),
        ),
    )
    again = await absorb_postgres(
        source, target, [ORG], reseal=resealer, progress=_quiet, absorb_id=ABSORB
    )
    assert again.copied_before and again.tables["chunk_vector_state"] == 1
    landed[0] = ("notes", "terms", "swept again")
    assert [tuple(r) for r in await _fetch(target, state, ORG)] == landed


async def test_an_offload_lands_naming_its_object_s_copy_beside_this_deployments_originals(
    pair: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A context offload's head lands naming the copy of its object, made first under this
    deployment's offloads root; one whose bytes are a ClickHouse row keeps its location,
    as the ClickHouse passes copy that row."""
    from server.cli import absorb_objects
    from server.core import object_store

    source, target = pair
    tail = f"{ORG}/team/alice/{'a' * 32}"
    in_clickhouse = f"ch:#offload/{'b' * 32}"
    head = (
        "INSERT INTO loom.context_offloads (org, namespace, blob_key, agent, user_id, sha256, "
        "content_bytes, created_at, expires_at, write_id, location) VALUES "
        "($1, 'team', $2, 'agent-a', 'alice', $3, 10, now(), now() + interval '1 day', $4, $5)"
    )
    await _execute(
        source,
        (head, (ORG, "as-object", "c" * 64, uuid.uuid4(), f"s3://team/loom-offloads/{tail}")),
        (head, (ORG, "in-clickhouse", "d" * 64, uuid.uuid4(), in_clickhouse)),
    )
    copies: list[tuple[str, str]] = []
    monkeypatch.setattr(
        object_store, "copy_between", lambda src, dst: copies.append((src.uri(), dst.uri()))
    )
    monkeypatch.setattr(settings, "document_blob_min_age_seconds", 3600)
    monkeypatch.setattr(settings, "jwt_secret", TARGET_ROOT)
    report = await absorb_postgres(
        source,
        target,
        [ORG],
        reseal=None,
        progress=_quiet,
        relocation=absorb_objects.Relocation("s3://central/loom"),
        absorb_id=ABSORB,
    )
    copy = f"s3://central/loom-offloads/{tail}"
    assert copies == [(f"s3://team/loom-offloads/{tail}", copy)] and report.objects == 1
    heads = await _fetch(
        target,
        "SELECT blob_key, location FROM loom.context_offloads WHERE org = $1 ORDER BY 1",
        ORG,
    )
    assert [tuple(h) for h in heads] == [("as-object", copy), ("in-clickhouse", in_clickhouse)]


async def test_the_source_s_postgres_names_its_live_processes_and_its_last_beat() -> None:
    """Under the Postgres authority a process beats in Postgres: the move's and the
    absorb's checks read the live rows there, leaving out a stopped process and one past
    the window, and the roll-ups' wait reads the last beat."""
    from server.cli import move_pg

    async with own_database() as dsn:
        conn = await move_pg.connect(dsn)
        try:
            assert await move_pg.live_processes(conn, 30) == []
            assert await move_pg.last_beat_ms(conn) == 0
            now = await conn.fetchval("SELECT clock_timestamp()")
            for iid, host, beat, stopped in (
                ("a", "h1", now, False),
                ("b", "h2", now, True),
                ("c", "h3", now - timedelta(minutes=5), False),
            ):
                await conn.execute(
                    "INSERT INTO loom.instances (instance_id, deployment, label, host, pid, "
                    "build_commit, schema_version, serving, workers_lease, settings_fp, keys_fp, "
                    "config_fp, started_at, heartbeat_at, stopped) "
                    "VALUES ($1, 0, 'blue', $2, 1, 'abc', 302, true, '', '', '', '', $3, $3, $4)",
                    iid,
                    host,
                    beat,
                    stopped,
                )
            assert await move_pg.live_processes(conn, 30) == [("h1", "blue", "abc")]
            newest = await conn.fetchval("SELECT max(heartbeat_at) FROM loom.instances")
            assert await move_pg.last_beat_ms(conn) == round(newest.timestamp() * 1000)
        finally:
            await conn.close()
