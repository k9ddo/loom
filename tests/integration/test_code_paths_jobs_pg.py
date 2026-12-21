"""Shipped indexes kept as Postgres jobs, on a database of the test's own (LOOM_PG_DSN),
with the ClickHouse side in memory: a `code.paths_ingest` batch is a `code_paths` job
started under the namespace's advisory lock, its header written once beside it, each part
recorded under the job's upload lease with no lease taken; the bounds on what a namespace
and an org may hold waiting, and a start ending its namespace's left jobs; the status, with
a batch id and without; the retention sweep, the org deletion, the bucket placement, sized
for a shipment's last part, beside a `code_scip` job of the same batch id, and an erasure's
fence (server/code/store/index/pg_paths_jobs.py, server/code/app/paths_ingest.py)."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import asyncpg
import pytest

from server.code.api.models_ingest import CodeScipIngestInput
from server.code.api.models_paths import CodePathsIngestInput, CodePathsStatusInput
from server.code.app import ingest as scip_ingest
from server.code.app import paths_ingest
from server.code.app.index import erasing
from server.code.domain.index import path_snapshot as fmt
from server.code.domain.index import paths_jobs, repos, scip_jobs
from server.code.store.index import pg_paths_jobs, pg_scip_jobs
from server.core import jobs, leases, object_store, pg
from server.core.errors import ErasureRunningError, NotFoundError, OverloadedError, ValidationError
from server.erasure.store import org_scope
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.unit import code_paths_kit as kit
from tests.unit.test_document_object_store import FakeS3

pytestmark = pytest.mark.asyncio

ORG, NS, OTHER_NS = kit.ORG, kit.NS, "code-y"
A = "a" * 40
KIND = paths_jobs.KIND
PAYLOAD_KEYS = {
    "batch_id",
    "commit_sha",
    "base_sha",
    "complete",
    "total_parts",
    "parts_in",
    "received",
    "bytes",
    "touched",
}


class _ClickHouse:
    """The parts as code_paths_parts holds them, and the entry's state rows."""

    def __init__(self) -> None:
        self.parts: dict[tuple[str, str], dict[int, str]] = {}
        self.writes = 0
        self.deleted: list[tuple[str, list[str]]] = []
        self.hold: asyncio.Event | None = None  # a part write waits here when set
        self.held = asyncio.Event()

    async def insert_paths_part(
        self, org: str, ns: str, batch_id: str, seq: int, payload: str, payload_hash: str
    ) -> None:
        self.writes += 1
        if self.hold is not None:
            self.held.set()
            await self.hold.wait()
        self.parts.setdefault((ns, batch_id), {})[seq] = payload_hash

    async def delete_paths_parts(self, org: str, ns: str, batch_ids: list[str]) -> None:
        self.deleted.append((ns, batch_ids))
        for batch_id in batch_ids:
            self.parts.pop((ns, batch_id), None)

    async def insert_scip_part(self, *args: Any) -> None:
        return None

    async def all_state(self, org: str, ns: str) -> dict[str, dict[str, str]]:
        return {"git_head": {"value": kit.BASE, "detail": ""}}


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[SimpleNamespace]:
    """acme/code-x and acme/code-y, entries another instance indexes, under the Postgres
    authority: no namespace is being erased unless `erased` names it (`erased_since` only
    for a read since a second), and every lease taken is recorded."""
    entries = [
        {"org": ORG, "namespace": ns, "repo": f"acme/{ns}", "indexer": "external"}
        for ns in (NS, OTHER_NS)
    ]
    for name, value in {
        "code_intel_enabled": True,
        "code_self_service_enabled": False,
        "code_repos_json": json.dumps(entries),
        "code_repo": "",
        "code_paths_apply_enabled": True,
        "storage_authority": "postgres",
    }.items():
        monkeypatch.setattr(settings, name, value)
    env = SimpleNamespace(ch=_ClickHouse(), erased=set(), erased_since=set(), leases=[])

    async def reaching(org: str, ns: str, since: int | None = None) -> list[dict[str, Any]]:
        hit = (org, ns) in env.erased or (since is not None and (org, ns) in env.erased_since)
        return [{"erasure_id": "e1"}] if hit else []

    holding = leases.holding

    @asynccontextmanager
    async def recorded(name: str, **kw: Any) -> AsyncIterator[Any]:
        env.leases.append(name)
        async with holding(name, **kw) as held:
            yield held

    monkeypatch.setattr(erasing, "reaching", reaching)
    monkeypatch.setattr(leases, "holding", recorded)
    monkeypatch.setattr(paths_ingest, "CodeRepo", lambda: env.ch)
    monkeypatch.setattr(scip_ingest, "CodeRepo", lambda: env.ch)
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        try:
            yield env
        finally:
            await pg.close_pool()


def _id(n: int) -> str:
    return str(uuid.UUID(int=n))


def _job_id(batch: str, kind: str = KIND, ns: str = NS) -> uuid.UUID:
    return scip_jobs.job_id(kind, batch, ns)


def _prefix(parts_at: str) -> str:
    """The object key prefix of a job's recorded bucket location."""
    return object_store.Location.parse(parts_at).key


def _cfg(ns: str = NS) -> Any:
    cfg = repos.repo_for_namespace(ORG, ns)
    assert cfg is not None
    return cfg


def _shipment(n: int, ns: str = NS, part_chars: int = 256) -> tuple[fmt.PathsHeader, list[str]]:
    """A complete snapshot of `n` small files, cut into parts of `part_chars`."""
    records = [
        kit.snapshot(f"src/f{i}.py", (f"f{i}", f"def f{i}():\n    return {i}\n")) for i in range(n)
    ]
    payloads = list(fmt.slice_parts(fmt.encode_lines(records), part_chars))
    return kit.header(_cfg(ns), total_parts=len(payloads), paths=n), payloads


async def _upload(
    batch: str, seq: int, head: Any, payloads: list[str], ns: str = NS, **kw: Any
) -> Any:
    args = {
        "org": ORG,
        "namespace": ns,
        "batch_id": batch,
        "seq": seq,
        "payload": payloads[seq],
        "header": head if seq == 0 else None,
        **kw,
    }
    return await paths_ingest.handle_code_paths_ingest(CodePathsIngestInput(**args))


async def _ship(batch: str, n: int = 2, ns: str = NS) -> fmt.PathsHeader:
    """Upload every part of a shipment of `n` files, one part when it is small; its
    header."""
    head, payloads = _shipment(n, ns, part_chars=4096)
    for seq in range(len(payloads)):
        await _upload(batch, seq, head, payloads, ns)
    return head


async def _job(batch: str, kind: str = KIND, ns: str = NS) -> Any:
    return await pg.fetchrow(
        "SELECT *, lease_until::text AS due FROM loom.jobs WHERE org = $1 AND id = $2",
        ORG,
        _job_id(batch, kind, ns),
    )


async def _status(batch: str = "", ns: str = NS) -> Any:
    return await paths_ingest.handle_code_paths_status(
        CodePathsStatusInput(org=ORG, namespace=ns, batch_id=batch)
    )


async def _take(batch: str, ns: str = NS) -> None:
    """Mark the job taken, as the apply's first cursor save does."""
    await pg.execute(
        'UPDATE loom.jobs SET payload = payload || \'{"cursor": "0:0"}\' WHERE id = $1',
        _job_id(batch, ns=ns),
    )


async def _leave(batch: str, ns: str = NS) -> None:
    """Make the job look left by its sender: started and last given a part two hours ago."""
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '2 hours', payload = payload"
        " || jsonb_build_object('touched', now() - interval '2 hours') WHERE id = $1",
        _job_id(batch, ns=ns),
    )


class _HeldCommit:
    """Keep the first transaction open after its last statement, before the commit, until
    `release` is set."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.reached = asyncio.Event()
        self.release = asyncio.Event()
        real = pg.transaction

        @asynccontextmanager
        async def transaction() -> AsyncIterator[Any]:
            async with real() as conn:
                yield conn
                if not self.reached.is_set():
                    self.reached.set()
                    await self.release.wait()

        monkeypatch.setattr(pg, "transaction", transaction)


async def _waits_on_a_lock(*uploads: asyncio.Task[Any]) -> None:
    """Return once a statement of the test's database waits on a lock; fail when one of
    `uploads` ends first, which it does when nothing made it wait. Reads on a connection of
    its own: the held transaction and the upload behind it may take every pooled one."""
    conn = await asyncpg.connect(settings.pg_dsn)
    try:
        for _ in range(500):
            assert not any(u.done() for u in uploads), "an upload did not wait"
            waiting = await conn.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() AND wait_event_type = 'Lock'"
            )
            if waiting:
                return
            await asyncio.sleep(0.02)
    finally:
        await conn.close()
    raise AssertionError("no statement waits on a lock")


async def test_part_0_starts_a_job_with_its_header_once_and_the_last_part_makes_it_due(
    env: SimpleNamespace,
) -> None:
    batch = _id(1)
    head, payloads = _shipment(30)
    assert len(payloads) >= 3
    out = await _upload(batch, 0, head, payloads)
    assert (out.parts_received, out.total_parts, out.complete) == (1, len(payloads), False)
    job = await _job(batch)
    assert (job["kind"], job["state"], job["due"]) == (KIND, "ready", "infinity")
    assert job["serial_key"] == job["fair_key"] == job["namespace"] == NS
    assert set(job["payload"]) == PAYLOAD_KEYS  # no cursor, no header, no hashes
    assert job["payload"]["parts_in"] == "clickhouse"
    assert job["payload"]["bytes"] == len(payloads[0])
    headers = await pg.fetch("SELECT header FROM loom.job_headers WHERE org = $1", ORG)
    assert [r["header"] for r in headers] == [head.canonical()]
    status = await _status(batch)
    assert (status.status, status.parts_received, status.paths) == ("pending", 1, 30)
    assert status.missing_parts == list(range(1, len(payloads)))
    assert (status.format_version, status.git_head) == (fmt.FORMAT_VERSION, kit.BASE)
    for seq in range(1, len(payloads)):
        out = await _upload(batch, seq, head, payloads)
        job = await _job(batch)
        assert set(job["payload"]) == PAYLOAD_KEYS
    assert out.complete and out.parts_received == len(payloads)
    assert job["lease_until"] == job["created_at"]  # due at its creation
    assert job["payload"]["bytes"] == sum(len(p) for p in payloads)
    hashes = await pg.fetchval(
        "SELECT count(*) FROM loom.job_part_hashes WHERE job_id = $1", _job_id(batch)
    )
    assert hashes == len(payloads) and env.ch.writes == len(payloads)
    assert await pg.fetchval("SELECT count(*) FROM loom.job_headers") == 1
    assert (await _status(batch)).missing_parts == []
    assert env.leases == []  # no start lease, no part lease


async def test_a_part_again_is_kept_as_recorded_and_other_content_is_refused(
    env: SimpleNamespace,
) -> None:
    batch = _id(2)
    head, payloads = _shipment(30)
    await _upload(batch, 0, head, payloads)
    await _upload(batch, 1, head, payloads)
    writes = env.ch.writes
    again = await _upload(batch, 1, head, payloads)
    assert again.parts_received == 2 and env.ch.writes == writes  # nothing written
    with pytest.raises(ValidationError) as other:
        await _upload(batch, 1, head, payloads, payload=payloads[2])
    assert other.value.to_detail()["code"] == "BATCH_CONFLICT"
    other_head = kit.header(_cfg(), total_parts=len(payloads), paths=29)
    with pytest.raises(ValidationError) as restarted:
        await _upload(batch, 0, other_head, payloads)
    assert restarted.value.to_detail()["code"] == "BATCH_CONFLICT"
    with pytest.raises(ValidationError) as early:
        await _upload(_id(3), 1, head, payloads)
    assert early.value.to_detail()["code"] == "BATCH_NOT_STARTED"
    assert await _job(_id(3)) is None
    assert env.ch.writes == writes and env.leases == []


async def test_starts_are_ordered_by_creation_under_the_advisory_lock(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A start waits for the namespace's start before it to commit, so the jobs are
    created in the order their starts commit."""
    first, second = _id(10), _id(11)
    head, payloads = _shipment(2)
    held = _HeldCommit(monkeypatch)
    one = asyncio.create_task(_upload(first, 0, head, payloads))
    await asyncio.wait_for(held.reached.wait(), 10)  # its start is not committed
    two = asyncio.create_task(_upload(second, 0, head, payloads))
    await _waits_on_a_lock(one, two)
    held.release.set()
    await one
    await two
    assert (await _job(first))["created_at"] < (await _job(second))["created_at"]


async def test_a_part_after_the_take_or_past_the_window_is_refused(env: SimpleNamespace) -> None:
    taken, old = _id(4), _id(5)
    head, payloads = _shipment(30)
    for batch in (taken, old):
        await _upload(batch, 0, head, payloads)
    await _take(taken)
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '7 days' WHERE id = $1", _job_id(old)
    )
    for batch, said in ((taken, "is being applied"), (old, "more than 6 days ago")):
        with pytest.raises(ValidationError) as refused:
            await _upload(batch, 1, head, payloads)
        assert refused.value.to_detail()["code"] == "BATCH_CONFLICT"
        assert said in refused.value.message
    assert env.ch.writes == 2  # the part 0s


async def test_an_upload_refused_by_the_recheck_leaves_no_job_it_created(
    env: SimpleNamespace,
) -> None:
    batch = _id(6)
    head, payloads = _shipment(2)
    env.erased_since.add((ORG, NS))  # an erasure that finished since the upload began
    with pytest.raises(ErasureRunningError):
        await _upload(batch, 0, head, payloads)
    assert await _job(batch) is None and env.ch.writes == 0
    assert await pg.fetchval("SELECT count(*) FROM loom.job_headers") == 0


async def test_an_erasure_waits_out_a_part_in_flight(env: SimpleNamespace) -> None:
    batch = _id(7)
    head, payloads = _shipment(2)
    env.ch.hold = asyncio.Event()
    upload = asyncio.create_task(_upload(batch, 0, head, payloads))
    await asyncio.wait_for(env.ch.held.wait(), 10)
    async with pg.transaction() as conn:
        fenced = await jobs.fence_namespaces(conn, ORG, [NS])
    assert fenced.dropped == [_job_id(batch)]
    assert fenced.leases and min(fenced.leases) > 50  # the upload lease, which it waits out
    env.ch.hold.set()
    with pytest.raises(NotFoundError):  # the job is cancelled: the part is not recorded
        await upload
    assert env.ch.parts[(NS, batch)]  # landed within the lease the fence waits


async def test_a_code_scip_and_a_code_paths_batch_of_one_id_are_two_jobs(
    env: SimpleNamespace,
) -> None:
    batch = _id(8)
    await scip_ingest.handle_code_scip_ingest(
        CodeScipIngestInput(
            org=ORG, namespace=NS, batch_id=batch, seq=0, total_parts=1, commit_sha=A, payload="{}"
        )
    )
    head = await _ship(batch)
    kinds = await pg.fetch("SELECT id, kind FROM loom.jobs ORDER BY kind")
    assert [(r["id"], r["kind"]) for r in kinds] == [
        (_job_id(batch, KIND), "code_paths"),
        (_job_id(batch, "code_scip"), "code_scip"),
    ]
    assert (await _status(batch)).total_parts == head.total_parts


async def test_a_namespace_holds_two_waiting_batches_and_a_third_start_waits(
    env: SimpleNamespace,
) -> None:
    first, second, third = _id(20), _id(21), _id(22)
    for batch in (first, second):
        await _ship(batch)
    with pytest.raises(OverloadedError) as full:
        await _ship(third)
    assert full.value.status_code == 503 and full.value.extra == {"retry_after_s": 60}
    assert first in full.value.message and second in full.value.message
    assert await _job(third) is None
    await _ship(_id(23), ns=OTHER_NS)  # another namespace has room of its own
    await _take(first)  # taken by the apply: no longer waiting
    await _ship(third)
    with pytest.raises(OverloadedError):
        await _ship(_id(24))
    await pg.execute(  # past the parts window: no longer counted
        "UPDATE loom.jobs SET created_at = now() - interval '7 days' WHERE id = $1",
        _job_id(second),
    )
    await _ship(_id(24))
    await _take(third)
    head, payloads = _shipment(30)
    await _upload(_id(40), 0, head, payloads)  # one part of several
    with pytest.raises(OverloadedError):
        await _ship(_id(41))
    await _leave(_id(40))  # no part for an hour: its sender left it
    await _ship(_id(41))


async def test_two_starts_for_the_last_waiting_slot_take_it_once(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _ship(_id(25))
    head, payloads = _shipment(2)
    held = _HeldCommit(monkeypatch)
    one = asyncio.create_task(_upload(_id(26), 0, head, payloads))
    await asyncio.wait_for(held.reached.wait(), 10)  # its start is not committed
    two = asyncio.create_task(_upload(_id(27), 0, head, payloads))
    await _waits_on_a_lock(one, two)
    held.release.set()
    assert (await one).parts_received == 1
    with pytest.raises(OverloadedError) as full:
        await two
    assert _id(25) in full.value.message and _id(26) in full.value.message
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs") == 2


async def test_a_retry_of_part_0_while_the_first_is_in_flight_takes_its_job(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Part 0 of a new batch sent again while the first upload's start is not committed,
    in a namespace with one waiting batch: the retry waits for that start, finds its job
    and is not counted against it."""
    await _ship(_id(60))
    batch = _id(61)
    head, payloads = _shipment(30)
    held = _HeldCommit(monkeypatch)
    one = asyncio.create_task(_upload(batch, 0, head, payloads))
    await asyncio.wait_for(held.reached.wait(), 10)  # its start is not committed
    two = asyncio.create_task(_upload(batch, 0, head, payloads))
    await _waits_on_a_lock(one, two)
    held.release.set()
    done = await asyncio.gather(one, two, return_exceptions=True)
    assert [type(d).__name__ for d in done] == ["CodePathsIngestOutput"] * 2
    assert [d.parts_received for d in done] == [1, 1]
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs") == 2


@pytest.mark.parametrize("same", [True, False], ids=["same-content", "other-content"])
async def test_two_uploads_of_one_part_in_flight_record_it_once(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, same: bool
) -> None:
    """Two uploads of one part both lease the job and store the part; the second to
    record waits for the first's commit and reads the hash it recorded: the same content
    is answered with the counts, other content is refused."""
    batch = _id(50)
    head, payloads = _shipment(30)
    await _upload(batch, 0, head, payloads)
    env.ch.hold = asyncio.Event()
    one = asyncio.create_task(_upload(batch, 1, head, payloads))
    await asyncio.wait_for(env.ch.held.wait(), 10)  # leased, waiting to store the part
    env.ch.held.clear()
    other = payloads[1] if same else payloads[2]
    two = asyncio.create_task(_upload(batch, 1, head, payloads, payload=other))
    await asyncio.wait_for(env.ch.held.wait(), 10)
    held = _HeldCommit(monkeypatch)
    env.ch.hold.set()
    await asyncio.wait_for(held.reached.wait(), 10)  # the first record is not committed
    await _waits_on_a_lock(one, two)
    held.release.set()
    done = await asyncio.gather(one, two, return_exceptions=True)
    if same:
        assert [type(d).__name__ for d in done] == ["CodePathsIngestOutput"] * 2
        assert [d.parts_received for d in done] == [2, 2]
    else:
        assert sorted(type(d).__name__ for d in done) == [
            "CodePathsIngestOutput",
            "ValidationError",
        ]
        refused = next(d for d in done if isinstance(d, ValidationError))
        assert refused.to_detail()["code"] == "BATCH_CONFLICT"
    assert (await _job(batch))["payload"]["received"] == 2
    hashes = await pg.fetchval(
        "SELECT count(*) FROM loom.job_part_hashes WHERE job_id = $1", _job_id(batch)
    )
    assert hashes == 2


async def test_a_job_starts_under_the_orgs_bound_and_can_then_be_finished(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A part 0 that would take the parts of the org's waiting jobs, in every namespace of
    it, past `code_paths_org_waiting_max_bytes`, read at each call, starts nothing. A job
    started under it is refused no part for room, and its bytes leave the count once the
    apply takes it."""
    head, payloads = _shipment(30)
    other_head, other_payloads = _shipment(30, OTHER_NS)
    assert other_payloads == payloads and len(payloads) >= 3
    cap = 2 * len(payloads[0])
    monkeypatch.setattr(settings, "code_paths_org_waiting_max_bytes", cap)
    await _upload(_id(30), 0, head, payloads)
    await _upload(_id(31), 0, other_head, other_payloads, OTHER_NS)
    for seq in (1, 2):  # each later part takes the org past the bound, and lands
        assert (await _upload(_id(30), seq, head, payloads)).parts_received == seq + 1
        await _upload(_id(31), seq, other_head, other_payloads, OTHER_NS)
    held = 2 * sum(len(p) for p in payloads[:3])
    with pytest.raises(OverloadedError) as full:
        await _upload(_id(32), 0, head, payloads)
    assert full.value.status_code == 503 and full.value.extra == {"retry_after_s": 60}
    assert full.value.message == (
        f"this org's shipments that wait to be applied hold {held} bytes, and this one's "
        f"part 0 would take them past {cap} (LOOM_CODE_PATHS_ORG_WAITING_MAX_BYTES); start "
        "it once a shipment is applied, or an hour after the last part of one its sender left"
    )
    assert await _job(_id(32)) is None
    again = await _upload(_id(30), 0, head, payloads)  # recorded already: no bound asked
    assert again.parts_received == 3
    await _take(_id(30))
    await _take(_id(31), OTHER_NS)  # taken by the apply: their bytes leave the count
    monkeypatch.setattr(settings, "code_paths_org_waiting_max_bytes", len(payloads[0]) - 1)
    with pytest.raises(OverloadedError, match="would take them past"):
        await _upload(_id(32), 0, head, payloads)
    monkeypatch.setattr(settings, "code_paths_org_waiting_max_bytes", cap)
    assert (await _upload(_id(32), 0, head, payloads)).parts_received == 1


async def test_a_start_ends_its_namespaces_left_jobs(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The parts of a left job hold no namespace back, whatever the org's setting. The next
    job that starts in its namespace fails it and deletes its parts, so a sender that lost
    the parts it cut frees their room by starting over. A refused start ends nothing, and a
    job that waits is not ended: a complete one, and one started hours ago whose last part
    is recent."""
    head, payloads = _shipment(30)
    other_head, other_payloads = _shipment(30, OTHER_NS)
    left, new, uploading, next_y, fifth, sixth = (_id(n) for n in range(80, 86))
    await _upload(left, 0, head, payloads)
    await _leave(left)
    cap = len(payloads[0])  # what the left job holds
    monkeypatch.setattr(settings, "code_paths_org_waiting_max_bytes", cap)
    await _upload(uploading, 0, other_head, other_payloads, OTHER_NS)
    with pytest.raises(OverloadedError, match="would take them past"):
        await _upload(new, 0, head, payloads)
    assert (await _job(left))["state"] == "ready" and env.ch.deleted == []

    monkeypatch.setattr(settings, "code_paths_org_waiting_max_bytes", 1 << 30)
    assert (await _upload(new, 0, head, payloads)).parts_received == 1
    assert env.ch.deleted == [(NS, [left])] and (NS, left) not in env.ch.parts
    ended = await _status(left)
    assert ended.status == "failed"
    assert ended.error == (
        f"VALIDATION_FAILED: the batch was left short of a part, and batch {new} started "
        "after it; its parts are deleted"
    )
    with pytest.raises(ValidationError) as refused:
        await _upload(left, 1, head, payloads)
    assert refused.value.to_detail()["code"] == "BATCH_CONFLICT"
    assert refused.value.message == f"batch {left} is already failed"

    for seq in range(1, len(payloads)):
        await _upload(new, seq, head, payloads)
    await _leave(new)  # complete: it waits for the apply however long ago its last part
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '2 hours', payload = payload"
        " || jsonb_build_object('touched', now() - interval '10 minutes') WHERE id = $1",
        _job_id(uploading, ns=OTHER_NS),
    )
    await _upload(next_y, 0, other_head, other_payloads, OTHER_NS)
    await _upload(fifth, 0, head, payloads)
    assert (await _job(uploading, ns=OTHER_NS))["state"] == "ready"
    assert (await _job(new))["state"] == "ready"
    assert len(env.ch.deleted) == 1
    await _leave(uploading, OTHER_NS)  # its last part an hour ago too: its sender left it
    await _upload(sixth, 0, other_head, other_payloads, OTHER_NS)
    assert (await _job(uploading, ns=OTHER_NS))["state"] == "failed"
    assert env.ch.deleted[1:] == [(OTHER_NS, [uploading])]


async def test_a_start_deletes_the_objects_of_a_left_bucket_job(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    bucket = FakeS3()
    monkeypatch.setattr(object_store, "_client", lambda: bucket)
    monkeypatch.setattr(settings, "document_s3_bucket", "parts")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals")
    monkeypatch.setattr(settings, "document_object_store", "s3")
    head, payloads = _shipment(30)
    left = _id(87)
    await _upload(left, 0, head, payloads)
    prefix = _prefix((await _job(left))["payload"]["parts_at"])
    assert sum(k.startswith(prefix) for k in bucket.keys()) == 1
    await _leave(left)
    await _ship(_id(88))
    assert (await _job(left))["state"] == "failed"
    assert not any(k.startswith(prefix) for k in bucket.keys())
    assert env.ch.writes == 0 and env.ch.deleted == []


async def test_the_status_without_a_batch_id_shows_the_newest_job_and_the_entry(
    env: SimpleNamespace,
) -> None:
    empty = await _status()
    assert (empty.batch_id, empty.status, empty.git_head) == ("", "", kit.BASE)
    assert empty.shape == fmt.shape_of(_cfg())
    older, newer = _id(35), _id(36)
    await _ship(older, n=3)
    head, payloads = _shipment(30)
    await _upload(newer, 0, head, payloads)
    status = await _status()
    assert (status.batch_id, status.status, status.paths) == (newer, "pending", 30)
    assert status.missing_parts == list(range(1, len(payloads)))
    assert (await _status(older)).status == "pending"
    with pytest.raises(NotFoundError):
        await _status(_id(37))
    with pytest.raises(NotFoundError):  # another namespace's job under that batch id
        await _status(older, OTHER_NS)


async def test_the_retention_sweep_counts_a_jobs_header_and_hash_rows(
    env: SimpleNamespace,
) -> None:
    small, large, young = _id(41), _id(42), _id(43)
    await _ship(small, n=1)
    await _ship(large, n=1)
    await _ship(young, n=1, ns=OTHER_NS)
    big = _job_id(large)
    await pg.execute(
        "INSERT INTO loom.job_part_hashes (org, job_id, seq, payload_hash, bytes) "
        "SELECT $1, $2, s, 'h', 1 FROM generate_series(1, 16383) AS s",
        ORG,
        big,
    )
    await pg.execute(
        "UPDATE loom.jobs SET payload = jsonb_set(payload, '{received}', '16384') WHERE id = $1",
        big,
    )
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '31 days', "
        "fenced_until = now() - interval '1 hour' WHERE id = ANY($1)",
        [_job_id(small), big],
    )
    await pg.execute(  # the large one first
        "UPDATE loom.jobs SET created_at = created_at - interval '1 minute' WHERE id = $1", big
    )
    # The large job's rows reach the bound: the statement takes no more, and its count, the
    # job, its header row and its 16,384 hash rows, says the sweep is not caught up.
    n, last = await pg_paths_jobs.sweep(500, None)
    assert n == 16386 and await _job(large) is None and await _job(small) is not None
    assert (
        await pg.fetchval("SELECT count(*) FROM loom.job_part_hashes WHERE job_id = $1", big) == 0
    )
    n, last = await pg_paths_jobs.sweep(500, last)
    assert n == 3 and await _job(small) is None  # the job, its header row and one hash row
    assert await pg.fetchval("SELECT count(*) FROM loom.job_headers") == 1  # the young one's
    assert await _job(young, ns=OTHER_NS) is not None


async def test_an_orgs_deletion_deletes_header_rows_in_batches_before_its_jobs(
    env: SimpleNamespace,
) -> None:
    for n in range(50, 53):
        await _ship(_id(n), n=1, ns=OTHER_NS if n % 2 else NS)
    await _take(_id(50))
    await _take(_id(52))
    await _ship(_id(53), n=1)
    order = [b.table for b in org_scope.PG_ORG_BATCHES]
    assert order.index("loom.job_headers") < order.index("loom.jobs")
    assert order.index("loom.job_part_hashes") < order.index("loom.jobs")
    (headers,) = [b for b in org_scope.PG_ORG_BATCHES if b.table == "loom.job_headers"]
    rounds, after = 0, None
    while True:
        async with pg.transaction() as conn:
            _, _, after = await org_scope.delete_pg_batch(conn, ORG, headers, after, 2)
        if after is None:
            break
        rounds += 1
    assert rounds == 2 and await pg.fetchval("SELECT count(*) FROM loom.job_headers") == 0
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs") == 4


async def test_in_the_bucket_each_kind_keeps_its_own_prefix_through_the_others_retention(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    bucket = FakeS3()
    monkeypatch.setattr(object_store, "_client", lambda: bucket)
    monkeypatch.setattr(settings, "document_s3_bucket", "parts")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals")
    monkeypatch.setattr(settings, "document_object_store", "s3")
    batch = _id(60)
    await scip_ingest.handle_code_scip_ingest(
        CodeScipIngestInput(
            org=ORG, namespace=NS, batch_id=batch, seq=0, total_parts=1, commit_sha=A, payload="{}"
        )
    )
    head = await _ship(batch)
    assert env.ch.writes == 0  # in the bucket, not ClickHouse
    paths_job = await _job(batch)
    assert paths_job["payload"]["parts_in"] == "bucket"
    scip_prefix = _prefix((await _job(batch, "code_scip"))["payload"]["parts_at"])
    paths_prefix = _prefix(paths_job["payload"]["parts_at"])
    assert scip_prefix != paths_prefix
    keys = list(bucket.keys())
    assert sum(k.startswith(scip_prefix) for k in keys) == 1
    assert sum(k.startswith(paths_prefix) for k in keys) == head.total_parts
    puts = await pg.fetchval(
        "SELECT count(put_id) FROM loom.job_part_hashes WHERE job_id = $1", _job_id(batch)
    )
    assert puts == head.total_parts
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '31 days', "
        "fenced_until = now() - interval '1 hour' WHERE id = $1",
        _job_id(batch, "code_scip"),
    )
    assert (await pg_scip_jobs.sweep(500, None))[0] == 2  # the job and its one hash row
    keys = list(bucket.keys())
    assert not any(k.startswith(scip_prefix) for k in keys)
    assert sum(k.startswith(paths_prefix) for k in keys) == head.total_parts
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '31 days', "
        "fenced_until = now() - interval '1 hour' WHERE id = $1",
        _job_id(batch),
    )
    assert (await pg_paths_jobs.sweep(500, None))[0] == 2 + head.total_parts
    assert not any(k.startswith(paths_prefix) for k in bucket.keys())


async def test_a_bucket_placement_is_sized_for_a_shipments_last_possible_part(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shipment may have more parts than a compiler-tier upload, so a prefix whose keys
    fit the compiler tier's bound can still be refused for a shipment, before its job."""
    monkeypatch.setattr(object_store, "_client", lambda: FakeS3())
    monkeypatch.setattr(settings, "document_s3_bucket", "parts")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals")
    monkeypatch.setattr(settings, "document_object_store", "s3")
    # pad the prefix so the compiler tier's last part has a key of exactly 1024 bytes
    base = len(object_store.new_scip_placement(ORG, NS, 0).key)
    room = 1024 - 32 - base - len(f"{settings.code_scip_max_parts - 1}-")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals" + "x" * room)
    batch = _id(70)
    await scip_ingest.handle_code_scip_ingest(
        CodeScipIngestInput(
            org=ORG, namespace=NS, batch_id=batch, seq=0, total_parts=1, commit_sha=A, payload="{}"
        )
    )
    assert await _job(batch, "code_scip") is not None
    with pytest.raises(ValidationError, match="too long"):
        await _ship(batch, n=1)
    assert await _job(batch) is None
