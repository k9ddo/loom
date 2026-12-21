"""The document-source registry, its push setup and the mirrors under the Postgres
authority, against Postgres on a database of the test's own (LOOM_PG_DSN) and the
ClickHouse the run names: a source written reads back field for field from Postgres and
lands nothing in ClickHouse; an add over an active source answers SOURCE_EXISTS from its
upsert, also when two race; text Postgres cannot store is refused; every store function
runs its Postgres statement; the org-wide page reads in key order within a caller's scope;
the first boot's steps copy each key's newest row in pages,
leaving what Postgres cannot store and every ClickHouse row in place; and the erasure's
Postgres steps retire, delete and forget the rows while its ClickHouse leg retires the
frozen ones (server/knowledge/store/pg_sources.py, server/knowledge/app/sources_boot.py)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.auth.context import OrgScopeFilter, every_namespace_scope
from server.core import boot_copies, mode_steps, pg, pg_code_repos
from server.core.errors import ValidationError
from server.erasure.store import org_deletions, steps_pg
from server.knowledge.app import sources_boot
from server.knowledge.domain.source_push import PushRegistration
from server.knowledge.domain.sources import SYNC_STATE_CONSUMER, SYNC_STATE_COPY, KnowledgeSource
from server.knowledge.store import mirrors, pg_sources, source_push, sources
from server.settings import settings
from tests.analyzer.cases.workers import SOURCES_SCOPE, SOURCES_SCOPE_PARAMS
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org
from tests.unit import test_knowledge_sources_ch_path as ch_path
from tests.unit import test_source_access_bound as bound

pytestmark = pytest.mark.asyncio

NS = "team"
T0 = datetime(2026, 1, 1, 12, 0, 0)
TABLES = ("loom.knowledge_sources", "loom.knowledge_source_push", "loom.knowledge_mirrors")
SOURCE_ID = "00000000-0000-4000-8000-0000000000a1"
OTHER_ID = "00000000-0000-4000-8000-0000000000b2"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        # The repository registry's head was copied, as a boot leaves it: the in-use
        # check reads it.
        monkeypatch.setattr(mode_steps, "_passed", {pg_code_repos.STEP})
        try:
            yield target
        finally:
            await pg.close_pool()


@pytest.fixture
async def ch(dsn: str) -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    try:
        yield client
    finally:
        await client.disconnect()


def _source(org: str, **changes: Any) -> KnowledgeSource:
    src = KnowledgeSource(
        org=org,
        namespace=NS,
        name="docs",
        kind="gdrive",
        source_id=SOURCE_ID,
        items=[{"type": "folder", "id": "f1"}],
        credential_enc="sealed-credential",
        created_by="ana",
        created_at=T0,
    )
    return dataclasses.replace(src, **changes)


async def _ch_count(ch: Any, table: str, org: str) -> int:
    """The org's keys in `table`, each its newest row."""
    row = await ch.query_one(
        f"SELECT count() AS n FROM {table} FINAL WHERE org = {{org:String}}", params={"org": org}
    )
    return int(row["n"])


async def test_a_source_reads_back_field_for_field_from_postgres(ch: Any) -> None:
    org = unique_org("sources-pg")
    src = _source(org, owner_subject="ana", connection_id="c-1", crawl_customer_id="cust")
    await sources.insert_source(src, ch=ch)
    # What the written row decodes to on either store.
    stored = sources._source(sources._row(src, sources._raw_columns(src)))

    got = await sources.latest_source(org, NS, "docs", ch=ch)
    assert got is not None
    # The write stamps its own time and version.
    for field in dataclasses.fields(KnowledgeSource):
        if field.name not in ("updated_at", "version"):
            assert getattr(got, field.name) == getattr(stored, field.name), field.name
    assert got.version > 0
    assert await sources.get_source(org, NS, "docs", ch=ch) == got
    assert [s.name for s in await sources.list_sources(org, NS, ch=ch)] == ["docs"]
    assert await sources.active_count(org, NS, ch=ch) == 1
    assert await _ch_count(ch, "loom.knowledge_sources", org) == 0


async def test_an_add_over_an_active_source_answers_source_exists(ch: Any) -> None:
    org = unique_org("sources-pg")
    await sources.insert_source(_source(org), ch=ch)

    with pytest.raises(ValidationError) as refused:
        await sources.insert_source(_source(org, source_id=OTHER_ID), ch=ch)
    assert refused.value.to_detail()["code"] == "SOURCE_EXISTS"

    # Retired, the name takes a new source.
    await sources.insert_source(_source(org, active=False, credential_enc=""), ch=ch)
    await sources.insert_source(_source(org, source_id=OTHER_ID, name="docs"), ch=ch)
    got = await sources.get_source(org, NS, "docs", ch=ch)
    assert got is not None and got.source_id == OTHER_ID


async def test_two_adds_racing_on_one_name_land_one_source(ch: Any) -> None:
    org = unique_org("sources-pg")
    results = await asyncio.gather(
        sources.insert_source(_source(org), ch=ch),
        sources.insert_source(_source(org, source_id=OTHER_ID), ch=ch),
        return_exceptions=True,
    )
    refused = [r for r in results if isinstance(r, ValidationError)]
    assert len(refused) == 1 and results.count(None) == 1
    count = await pg.fetchval("SELECT count(*) FROM loom.knowledge_sources WHERE org = $1", org)
    assert count == 1


async def test_text_postgres_cannot_store_is_refused(ch: Any) -> None:
    org = unique_org("sources-pg")
    with pytest.raises(ValidationError):
        await sources.insert_source(_source(org, name="a\x00b"), ch=ch)
    assert await sources.get_source(org, NS, "a\x00b", ch=ch) is None
    assert await sources.list_sources(org, "a\ud800", ch=ch) == []


async def test_names_by_id_read_each_known_source_from_postgres(ch: Any) -> None:
    """cost.summary's source names: each id the registry holds, active or not, with its
    namespace and name; an id it does not hold, or one Postgres cannot store, has none."""
    org = unique_org("sources-pg")
    await sources.insert_source(_source(org), ch=ch)
    await sources.insert_source(
        _source(org, namespace="ops", name="runbooks", source_id=OTHER_ID, active=False), ch=ch
    )
    unknown = "00000000-0000-4000-8000-0000000000ff"
    got = await sources.names_by_id(org, [SOURCE_ID, OTHER_ID, unknown, "a\x00b"], ch=ch)
    assert sorted(got) == [(SOURCE_ID, NS, "docs"), (OTHER_ID, "ops", "runbooks")]
    assert await sources.names_by_id(unique_org("sources-pg"), [SOURCE_ID], ch=ch) == []
    assert await _ch_count(ch, "loom.knowledge_sources", org) == 0


async def test_push_setup_and_mirrors_round_trip(ch: Any) -> None:
    org = unique_org("sources-pg")
    reg = PushRegistration(org, NS, "docs", SOURCE_ID, "gdrive", "g1", "fp", secret_enc="s")
    await source_push.put(reg, ch=ch)
    got = await source_push.get(org, NS, SOURCE_ID, ch=ch)
    assert got is not None
    for field in ("org", "namespace", "name", "source_id", "provider", "generation"):
        assert getattr(got, field) == getattr(reg, field), field
    assert got.secret_enc == "s" and got.actor == ""

    mirror = "acl-" + "1" * 24
    await mirrors.add_mirror(org, NS, mirror, ch=ch)
    assert await mirrors.mirrors_of(org, [NS], live_only=True, ch=ch) == {mirror: NS}
    await mirrors.forget_mirrors(org, {mirror: NS}, ch=ch)
    assert await mirrors.mirrors_of(org, [NS], live_only=True, ch=ch) == {}
    assert await mirrors.mirrors_of(org, [NS], ch=ch) == {mirror: NS}
    # A mirror written deleted still names its namespace, whose holds keep its copies.
    unknown = "acl-" + "2" * 24
    assert await mirrors.owners_of([(org, mirror), (org, unknown)], ch=ch) == {(org, mirror): NS}
    for table in TABLES:
        assert await _ch_count(ch, table, org) == 0


async def _copied_sync_rows() -> None:
    """The sync rows' copy has ended, as a serving process finds it."""
    await pg.execute(
        "INSERT INTO loom.cursors (org, consumer, namespace, scope, value) "
        "VALUES ('', $1, '', '', 'done') ON CONFLICT DO NOTHING",
        SYNC_STATE_COPY,
    )


async def test_every_store_function_runs_its_postgres_statement(
    ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The calls the ClickHouse path pins, run against Postgres and this ClickHouse for an
    org of the test's own: each statement parses and runs."""
    org = unique_org("sources-pg")
    monkeypatch.setattr(ch_path, "ORG", org)
    monkeypatch.setattr(ch_path, "SOURCE", dataclasses.replace(ch_path.SOURCE, org=org))
    monkeypatch.setattr(ch_path, "PUSH", dataclasses.replace(ch_path.PUSH, org=org))
    await _copied_sync_rows()
    for label, call in ch_path.CALLS.items():
        if label.startswith("reseal_"):
            continue  # a dry run's scan reads every org's rows; the reseal test covers it
        await call(ch)


async def test_the_first_boot_copies_each_key_s_newest_row(
    ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("sources-pg")
    base = {
        "org": org,
        "namespace": NS,
        "kind": "gdrive",
        "config_json": '{"folder_ids": ["f1"]}',
        "credential_enc": "",
        "active": True,
        "created_at": T0,
        "updated_at": T0,
    }
    await ch.insert(
        "loom.knowledge_sources",
        [
            {**base, "name": "a", "source_id": SOURCE_ID, "credential_enc": "old", "version": 1},
            {**base, "name": "a", "source_id": SOURCE_ID, "credential_enc": "new", "version": 2},
            {**base, "name": "b", "source_id": OTHER_ID, "active": False, "version": 1},
            {**base, "name": "c\x00", "source_id": SOURCE_ID[:-1] + "9", "version": 1},
        ],
        settings={"async_insert": 0},
    )
    push = {
        "org": org,
        "namespace": NS,
        "name": "a",
        "source_id": SOURCE_ID,
        "provider": "gdrive",
        "generation": "g",
        "fingerprint": "f",
    }
    await ch.insert(
        "loom.knowledge_source_push",
        [{**push, "status": "pending", "version": 1}, {**push, "status": "active", "version": 2}],
        settings={"async_insert": 0},
    )
    # A mirror's version is its write time in nanoseconds, which the copy keeps.
    written = T0.replace(tzinfo=UTC)
    mirror = {"org": org, "namespace": NS, "version": int(written.timestamp()) * 10**9}
    await ch.insert(
        "loom.knowledge_mirrors",
        [
            {**mirror, "mirror": "acl-" + "2" * 24, "deleted": False},
            {**mirror, "mirror": "acl-" + "3" * 24, "deleted": True},
        ],
        settings={"async_insert": 0},
    )

    # Pages from just before the org: the walk resumes from each page's cursor, and a page
    # of one stored row holds the newest row of its key.
    table = sources_boot.SOURCES
    monkeypatch.setattr(boot_copies, "PAGE", 1)
    rows, after = await boot_copies.walk(
        ch, table.name, table.key, table.columns, json.dumps([org, "", ""])
    )
    assert [(r["name"], r["credential_enc"]) for r in rows] == [("a", "new")]
    assert after == json.dumps([org, NS, "a"])
    monkeypatch.setattr(boot_copies, "PAGE", 2)
    rows, after = await boot_copies.walk(ch, table.name, table.key, table.columns, after)
    assert [r["name"] for r in rows] == ["b", "c\x00"]

    # The steps copy in pages of two, so the sources' copy resumes from a page's cursor.
    monkeypatch.setattr(boot_copies, "PAGE", 2)
    for name, make in (
        ("heads_copied:knowledge_sources", sources_boot.sources_step),
        ("heads_copied:knowledge_source_push", sources_boot.push_step),
        ("heads_copied:knowledge_mirrors", sources_boot.mirrors_step),
    ):
        await mode_steps.run_once(name, make(ch, org_deletions.past_batches))
        assert await mode_steps.open_steps([name]) == []

    rows = await pg.fetch(
        "SELECT name, source_id::text AS source_id, credential_enc, active, version, "
        "created_at FROM loom.knowledge_sources WHERE org = $1 ORDER BY name",
        org,
    )
    assert [tuple(r.values()) for r in rows] == [
        ("a", SOURCE_ID, "new", True, 2, T0.replace(tzinfo=UTC)),
        ("b", OTHER_ID, "", False, 1, T0.replace(tzinfo=UTC)),
    ]
    status = await pg.fetchval(
        "SELECT status FROM loom.knowledge_source_push WHERE org = $1 AND source_id = $2",
        org,
        SOURCE_ID,
    )
    assert status == "active"
    assert await mirrors.mirrors_of(org, [NS], ch=ch) == {
        "acl-" + "2" * 24: NS,
        "acl-" + "3" * 24: NS,
    }
    assert await mirrors.mirrors_of(org, [NS], live_only=True, ch=ch) == {"acl-" + "2" * 24: NS}
    copied_at = await pg.fetchval(
        "SELECT written_at FROM loom.knowledge_mirrors WHERE org = $1 AND mirror = $2",
        org,
        "acl-" + "2" * 24,
    )
    assert copied_at == written
    # Every ClickHouse row stays where the copy found it.
    assert await _ch_count(ch, "loom.knowledge_sources", org) == 3
    assert await _ch_count(ch, "loom.knowledge_source_push", org) == 1
    assert await _ch_count(ch, "loom.knowledge_mirrors", org) == 2


async def test_the_erasure_retires_deletes_and_forgets_the_rows(ch: Any) -> None:
    org = unique_org("sources-pg")
    crawl = _source(org, name="crawl", source_id=OTHER_ID)
    await sources.insert_source(_source(org, secret_enc="secret"), ch=ch)
    await pg_sources.upsert(
        sources._row(crawl, sources._raw_columns(crawl))
        | {"credential_mode": "crawl", "approval_enc": "approved", "registrant_subject": "ana"}
    )
    await source_push.put(
        PushRegistration(org, NS, "docs", SOURCE_ID, "gdrive", "g", "f", secret_enc="s"), ch=ch
    )
    await mirrors.add_mirror(org, NS, "acl-" + "4" * 24, ch=ch)
    await ch.insert(
        "loom.knowledge_sources",
        [sources._row(_source(org, name="frozen"), sources._raw_columns(_source(org)))],
        settings={"async_insert": 0},
    )
    assert await steps_pg.pg_holds_namespace(org, NS)

    since = datetime.now(UTC) - timedelta(minutes=1)
    steps = {"pg_knowledge_sources.retire", "pg_source_push.delete", "pg_knowledge_mirrors.forget"}
    assert await steps_pg.pg_written_after(org, "namespace", [NS], since, steps) == 4

    assert await steps_pg.retire_pg_sources_by_namespace(org, NS) == 2
    assert await steps_pg.delete_pg_source_push_by_namespace(org, NS) == 1
    assert await steps_pg.forget_pg_knowledge_mirrors_by_namespace(org, [NS]) == 1
    assert await sources.retire_frozen(org, [NS], ch=ch) == 1

    rows = await pg.fetch(
        "SELECT name, active, credential_enc, secret_enc, approval_enc, registrant_subject "
        "FROM loom.knowledge_sources WHERE org = $1 ORDER BY name",
        org,
    )
    assert [tuple(r.values()) for r in rows] == [
        ("crawl", False, "", "", "", ""),
        ("docs", False, "", "", "", ""),
    ]
    assert await source_push.get(org, NS, SOURCE_ID, ch=ch) is None
    assert await mirrors.mirrors_of(org, [NS], live_only=True, ch=ch) == {}
    assert not await steps_pg.pg_holds_namespace(org, NS)
    residue = await steps_pg.pg_residue(org, "namespace", NS)
    assert residue["pg:loom.knowledge_source_push"] == 0
    frozen = await ch.query_one(
        "SELECT active, credential_enc FROM loom.knowledge_sources FINAL "
        "WHERE org = {org:String} AND name = 'frozen'",
        params={"org": org},
    )
    assert frozen == {"active": False, "credential_enc": ""}
    # The steps' own writes are no later write: a replay would change nothing.
    assert await steps_pg.pg_written_after(org, "namespace", [NS], since, steps) == 0
    assert await steps_pg.retire_pg_sources_by_namespace(org, NS) == 0


async def test_the_admin_reads_join_the_registry_and_the_sync_heads(ch: Any) -> None:
    org = unique_org("sources-pg")
    await sources.insert_source(_source(org), ch=ch)
    await sources.insert_source(_source(org, name="quiet", source_id=OTHER_ID), ch=ch)
    await _copied_sync_rows()
    await pg.execute(
        "INSERT INTO loom.cursors (org, consumer, namespace, scope, source_id, status, "
        "last_synced_at) VALUES ($1, $2, $3, 'docs', $4, 'failed', now()), "
        "($1, $2, $3, 'quiet', $5, 'ok', now())",
        org,
        SYNC_STATE_CONSUMER,
        NS,
        SOURCE_ID,
        OTHER_ID,
    )
    failing, found = await sources.failing_sources(org, sample=3, scope="", scope_params={}, ch=ch)
    assert (failing, found) == (1, [{"namespace": NS, "name": "docs", "status": "failed"}])


def _id(n: int) -> str:
    return f"00000000-0000-4000-8000-{n:012d}"


async def _heads(
    org: str,
    rows: list[tuple[str, str, str, datetime | None, int | None]],
    *,
    namespace: str = NS,
) -> None:
    """Sync heads (name, source id, status, last synced, verified gap) in `namespace`."""
    for name, source_id, status, synced, gap in rows:
        await pg.execute(
            "INSERT INTO loom.cursors (org, consumer, namespace, scope, source_id, status, "
            "last_synced_at, verified_gap_s) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            org,
            SYNC_STATE_CONSUMER,
            namespace,
            name,
            source_id,
            status,
            synced,
            gap,
        )


async def test_the_failing_sources_count_and_order_the_failed_heads_of_live_sources(
    ch: Any,
) -> None:
    """A head counts when its source id is the registry row's and its status is not a
    passed one; the sample takes the latest failures first, a head never synced last, and
    the count is of all of them."""
    org = unique_org("sources-pg")
    at = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    heads = [
        ("a", "failed", at + timedelta(days=1)),
        ("b", "ok", at + timedelta(days=2)),
        ("c", "", at + timedelta(days=2)),
        ("d", "provider_removed", at + timedelta(days=2)),
        ("e", "auth_failed", at + timedelta(days=3)),
        ("f", "failed", None),
        ("g", "failed", at + timedelta(days=4)),
    ]
    for n, (name, _, _) in enumerate(heads, start=1):
        await sources.insert_source(_source(org, name=name, source_id=_id(n)), ch=ch)
    await _copied_sync_rows()
    # "g"'s head was written for an earlier registration of the name.
    await _heads(
        org,
        [
            (name, _id(99) if name == "g" else _id(n), status, synced, None)
            for n, (name, status, synced) in enumerate(heads, start=1)
        ],
    )

    def failing(n: int) -> Any:
        return sources.failing_sources(org, sample=n, scope="", scope_params={}, ch=ch)

    assert await failing(2) == (
        3,
        [
            {"namespace": NS, "name": "e", "status": "auth_failed"},
            {"namespace": NS, "name": "a", "status": "failed"},
        ],
    )
    count, sample = await failing(5)
    assert count == 3 and [row["name"] for row in sample] == ["e", "a", "f"]


async def test_the_failing_sources_leave_out_an_inactive_namespace(ch: Any) -> None:
    """A failed source counts unless its namespace's head is inactive, a namespace with no
    head among those counted; a caller's collection scope leaves out the collections it
    cannot read."""
    org = unique_org("sources-pg")
    names = ["team", "gone", "unheaded", "col-board", "col-hidden"]
    for n, ns in enumerate(names, start=1):
        await sources.insert_source(_source(org, namespace=ns, source_id=_id(n)), ch=ch)
        synced = T0.replace(tzinfo=UTC) + timedelta(hours=n)
        await _heads(org, [("docs", _id(n), "failed", synced, None)], namespace=ns)
    await pg.execute(
        "INSERT INTO loom.namespaces (org, namespace, active) "
        "VALUES ($1, 'team', true), ($1, 'gone', false)",
        org,
    )
    await _copied_sync_rows()

    count, found = await sources.failing_sources(org, sample=5, scope="", scope_params={}, ch=ch)
    assert count == 4
    assert [r["namespace"] for r in found] == ["col-hidden", "col-board", "unheaded", "team"]
    count, found = await sources.failing_sources(
        org, sample=5, scope=SOURCES_SCOPE, scope_params=SOURCES_SCOPE_PARAMS, ch=ch
    )
    assert count == 3
    assert [r["namespace"] for r in found] == ["col-board", "unheaded", "team"]


async def test_the_org_page_reads_in_order_within_the_scope(
    ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`knowledge.source.list_org`'s page: the org's active sources past a (namespace, name)
    key, in that order, never a mirror's, an inactive namespace's or one the caller's scope
    leaves out, whether the scope hides it by name or lists the namespaces it admits."""
    org = unique_org("sources-pg")
    mirror = "acl-" + "6" * 24
    keys = [
        ("team-a", "beta"),
        ("team-a", "alpha"),
        ("team-b", "gamma"),
        ("priv", "secret"),
        ("gone", "old"),
        (mirror, "mirrored"),
    ]
    for n, (ns, name) in enumerate(keys, start=1):
        await sources.insert_source(_source(org, namespace=ns, name=name, source_id=_id(n)), ch=ch)
    removed = _source(org, namespace="team-b", name="removed", source_id=_id(9), active=False)
    await sources.insert_source(dataclasses.replace(removed, credential_enc=""), ch=ch)
    await pg.execute(
        "INSERT INTO loom.namespaces (org, namespace, active) "
        "VALUES ($1, 'team-a', true), ($1, 'gone', false)",
        org,
    )

    async def hides(org: str) -> list[str]:
        return ["priv"]

    monkeypatch.setattr("server.auth.context.restricted_namespaces_hidden_from", hides)
    every = await every_namespace_scope(org)
    # As `resolve_org_scope` builds a member's: a mirror never reaches its list.
    named = OrgScopeFilter(
        accessible=True,
        where=" AND namespace IN {ns_list:Array(String)}",
        params={"ns_list": ["priv", "team-b"]},
    )

    async def page(scope: Any, after: tuple[str, str] = ("", ""), limit: int = 10) -> Any:
        found = await sources.org_sources_page(org, scope, after, limit=limit, ch=ch)
        return [(s.namespace, s.name) for s in found]

    assert await page(every) == [("team-a", "alpha"), ("team-a", "beta"), ("team-b", "gamma")]
    assert await page(every, limit=2) == [("team-a", "alpha"), ("team-a", "beta")]
    assert await page(every, ("team-a", "beta")) == [("team-b", "gamma")]
    assert await page(named) == [("priv", "secret"), ("team-b", "gamma")]
    assert await page(named, ("priv", "secret")) == [("team-b", "gamma")]
    assert await _ch_count(ch, "loom.knowledge_sources", org) == 0


async def test_the_waiting_read_takes_each_served_source_s_oldest_wait_past_the_cutoff(
    ch: Any,
) -> None:
    """A source counts when its oldest followed channel began to wait at the cutoff or
    before, the longest waiting first, as the ClickHouse statement answers; a head whose
    detail holds text jsonb refuses (a NUL escape) still reads, and a caller's collection
    scope leaves out the collections it cannot read."""
    org = unique_org("sources-pg")
    waits = {
        (NS, "past"): "2026-03-01T08:00:00+00:00",
        (NS, "inside"): "2026-03-05T00:00:00+00:00",
        (NS, "settled"): "",
        (NS, "older"): "2026-02-27T00:00:00+00:00",
        ("col-hidden", "minutes"): "2026-02-28T00:00:00+00:00",
    }
    follow = [{"type": "follow", "include": [], "exclude": []}]
    for n, (namespace, name) in enumerate(waits, start=1):
        src = _source(org, namespace=namespace, name=name, kind="slack", source_id=_id(n))
        await sources.insert_source(dataclasses.replace(src, items=follow), ch=ch)
    await _copied_sync_rows()
    for n, ((namespace, name), since) in enumerate(waits.items(), start=1):
        oldest = {"id": f"C0{n}", "name": f"eng-{name}", "since": since} if since else {}
        detail = {"status": "ok", "error": "a\x00b", "follow_pending_oldest": oldest}
        await sources.write_state(
            org, namespace, name, source_id=_id(n), state_value="", detail=detail, ch=ch
        )

    def waiting(cutoff: str, **scope: Any) -> Any:
        return sources.notice_waiting_sources(
            org,
            sample=5,
            cutoff=cutoff,
            scope=scope.get("scope", ""),
            scope_params=scope.get("params", {}),
            ch=ch,
        )

    count, found = await waiting("2026-03-02T00:00:00+00:00")
    assert count == 3
    assert found[0] == {
        "namespace": NS,
        "name": "older",
        "channel_id": "C04",
        "channel_name": "eng-older",
        "waiting_since": "2026-02-27T00:00:00+00:00",
    }
    assert [r["name"] for r in found] == ["older", "minutes", "past"]
    count, found = await waiting(
        "2026-03-02T00:00:00+00:00", scope=SOURCES_SCOPE, params=SOURCES_SCOPE_PARAMS
    )
    assert (count, [r["name"] for r in found]) == (2, ["older", "past"])
    assert await waiting("2026-02-26T00:00:00+00:00") == (0, [])


async def test_the_slack_follow_read_takes_each_active_slack_source_s_own_head(
    ch: Any,
) -> None:
    """A head counts when its source is active and a Slack source and its source id is the
    registry row's: a removed source, another kind's source and a head written for an
    earlier registration of the name are left out."""
    org = unique_org("sources-pg")
    registered = {
        "live": ("slack", True),
        "gone": ("slack", False),
        "drive": ("gdrive", True),
        "again": ("slack", True),
    }
    for n, (name, (kind, active)) in enumerate(registered.items(), start=1):
        src = _source(org, name=name, kind=kind, source_id=_id(n))
        await pg_sources.upsert(sources._row(src, sources._raw_columns(src)))
        if not active:
            await pg.execute(
                "UPDATE loom.knowledge_sources SET active = false "
                "WHERE org = $1 AND namespace = $2 AND name = $3",
                org,
                NS,
                name,
            )
    await _copied_sync_rows()
    for n, name in enumerate(registered, start=1):
        await pg.execute(
            "INSERT INTO loom.cursors (org, consumer, namespace, scope, source_id, detail) "
            "VALUES ($1, $2, $3, $4, $5, $6)",
            org,
            SYNC_STATE_CONSUMER,
            NS,
            name,
            _id(99) if name == "again" else _id(n),
            json.dumps({"slack_changes_reflected_at": f"{org}/{name}"}),
        )

    found = [
        json.loads(detail)["slack_changes_reflected_at"]
        for detail in await pg_sources.slack_follow_details(SYNC_STATE_CONSUMER, limit=100_000)
        if org in detail
    ]
    assert found == [f"{org}/live"]


async def test_the_gap_sweep_counts_the_live_assignments_above_the_bound(ch: Any) -> None:
    """A head counts when its gap is above the bound and its source id is the active
    assignment's; the rows come in org, namespace and name order, `limit` of them."""
    org = unique_org("sources-pg")
    gaps = {"a": 50, "b": 10, "c": 99, "d": 70}
    for n, name in enumerate(gaps, start=1):
        src = _source(org, name=name, source_id=_id(n), credential_enc="")
        await pg_sources.upsert(
            sources._row(src, sources._raw_columns(src))
            | {"credential_mode": "worker", "worker_subject": "w"}
        )
    await _copied_sync_rows()
    # "c"'s head was written for an earlier registration of the name.
    await _heads(
        org,
        [
            (name, _id(99) if name == "c" else _id(n), "ok", None, gap)
            for n, (name, gap) in enumerate(gaps.items(), start=1)
        ],
    )

    assert await sources.sources_with_gap_above(20, limit=1, ch=ch) == (
        2,
        [sources.GapSource(org, NS, "a", 50)],
    )
    found, rows = await sources.sources_with_gap_above(20, limit=5, ch=ch)
    assert found == 2 and [row.name for row in rows] == ["a", "d"]
    found, rows = await sources.sources_with_gap_above(70, limit=5, ch=ch)
    assert found == 0 and rows == []


async def test_the_capped_count_takes_each_stored_bound_as_clickhouse_does(ch: Any) -> None:
    """The count `loom doctor` reports, over the cases its ClickHouse statement is run on
    (`test_source_access_bound.BOUND_CASES`), each added in turn, then over the rows it
    leaves out: another org's assignment counts, and no other source does."""
    org = unique_org("sources-pg")

    async def assigned(n: int, config_json: str, *, in_org: str = org, **columns: Any) -> None:
        src = _source(in_org, name=f"s{n}", source_id=_id(n), credential_enc="")
        row = sources._row(src, sources._raw_columns(src)) | {
            "config_json": config_json,
            "access": "mirrored",
            "credential_mode": "worker",
            "worker_subject": "w",
        }
        await pg_sources.upsert(row | columns)

    counted = 0
    for n, (config_json, above) in enumerate(bound.BOUND_CASES, start=1):
        await assigned(n, config_json)
        counted += above
        assert await sources.count_bound_above(21_600, ch=ch) == counted, config_json
    above_cap = bound.BOUND_CASES[0][0]
    await assigned(90, above_cap, in_org=unique_org("sources-pg"))
    for n, changes in enumerate(
        (
            {"access": "namespace"},
            {"active": False},
            {"credential_mode": "shared"},
            {"worker_subject": ""},
        ),
        start=91,
    ):
        await assigned(n, above_cap, **changes)
    assert await sources.count_bound_above(21_600, ch=ch) == counted + 1
    assert await sources.count_bound_above(43_200, ch=ch) == 0
