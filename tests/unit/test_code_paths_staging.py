"""The staging store of a shipped index (`loom.code_paths_batches`,
`loom.code_paths_parts`), run on clickhouse-local against the tables of schema.sql: a batch
row reads back as written, a namespace's newest batch and the batches that wait to be
applied are found, a batch its sender left waits no longer and is ended with its parts,
the parts of an org's waiting batches are counted in bytes, and a part is found by number
with its hash."""

from __future__ import annotations

import hashlib
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from server.code.domain.index.blame_range import sha_text
from server.code.store.index import CodeRepo, paths_staging
from server.core.datetimes import naive_utc_now
from tests.unit import clickhouse_local

pytestmark = pytest.mark.skipif(
    clickhouse_local.CLICKHOUSE is None, reason="needs the clickhouse binary"
)

ORG, NS = "acme", "code-x"
# Now, to the second: both tables expire their rows by `created_at`, so a fixed date in the
# past is a row ClickHouse drops as it is written.
T0 = naive_utc_now().replace(microsecond=0)


def _id(n: int) -> str:
    return str(uuid.UUID(int=n))


@pytest.fixture
def repo(tmp_path: Path) -> CodeRepo:
    store = tmp_path / "store"
    store.mkdir()
    ch = clickhouse_local.KeptCH(
        store, clickhouse_local.ddl("code_paths_batches"), clickhouse_local.ddl("code_paths_parts")
    )
    return CodeRepo(ch)  # type: ignore[arg-type]


async def _batch(repo: CodeRepo, n: int, *, ns: str = NS, parts: int = 1, at: int = 0) -> str:
    """A pending batch of `parts` parts created `at` seconds after T0, with no part yet."""
    await repo.insert_paths_batch(
        ORG,
        ns,
        _id(n),
        header=f'{{"n":{n}}}',
        commit_sha="c" * 40,
        base_sha="",
        complete=True,
        total_parts=parts,
        created_at=T0 + timedelta(seconds=at),
    )
    return _id(n)


async def _part(repo: CodeRepo, batch_id: str, seq: int, *, ns: str = NS) -> str:
    payload = f"payload-{seq}"
    digest = hashlib.sha256(payload.encode()).hexdigest()
    await repo.insert_paths_part(ORG, ns, batch_id, seq, payload, digest)
    return digest


def _window(started_after: datetime, touched_after: datetime | None = None) -> dict[str, Any]:
    """The bounds' window: a batch started after `started_after`, complete or started or
    given a part after `touched_after` (by default, the same time)."""
    return {"started_after": started_after, "touched_after": touched_after or started_after}


async def test_a_batch_row_reads_back_as_written(repo: CodeRepo) -> None:
    assert await repo.get_paths_batch(ORG, NS, _id(1)) is None
    assert await repo.newest_paths_batch_at(ORG, NS) is None
    await repo.insert_paths_batch(
        ORG,
        NS,
        _id(1),
        header='{"commit_sha":"c"}',
        commit_sha="c" * 40,
        base_sha="b" * 40,
        complete=False,
        total_parts=3,
        created_at=T0,
    )
    row: Any = await repo.get_paths_batch(ORG, NS, _id(1))
    assert set(row) == set(paths_staging.BATCH_COLS)
    assert (str(row["org"]), str(row["namespace"]), str(row["batch_id"])) == (ORG, NS, _id(1))
    assert (sha_text(row["commit_sha"]), sha_text(row["base_sha"])) == ("c" * 40, "b" * 40)
    assert (row["complete"], row["total_parts"], row["header"]) == (False, 3, '{"commit_sha":"c"}')
    assert (row["status"], row["error"], row["cursor"]) == ("pending", "", "")
    assert (row["paths_applied"], row["applied_at"], row["created_at"]) == (0, None, T0)
    assert int(row["version"]) > 0
    assert await repo.newest_paths_batch_at(ORG, NS) == T0
    # another namespace, and another org, do not find it
    assert await repo.get_paths_batch(ORG, "code-y", _id(1)) is None
    assert await repo.get_paths_batch("other", NS, _id(1)) is None
    assert await repo.newest_paths_batch_at("other", NS) is None


async def _settle(repo: CodeRepo, ns: str, batch_id: str, **columns: Any) -> None:
    """A later version of a batch row, as the apply writes one."""
    row: Any = dict(await repo.get_paths_batch(ORG, ns, batch_id) or {})
    row.update(
        commit_sha=sha_text(row["commit_sha"]),
        base_sha=sha_text(row["base_sha"]),
        **columns,
        version=int(row["version"]) + 1,
    )
    await repo._ch.insert("loom.code_paths_batches", [row])


async def test_the_newest_batch_is_the_one_started_last(repo: CodeRepo) -> None:
    assert await repo.newest_paths_batch(ORG, NS) is None
    await _batch(repo, 2, at=0)
    newest = await _batch(repo, 1, at=10)
    await _batch(repo, 3, ns="code-y", at=20)
    row: Any = await repo.newest_paths_batch(ORG, NS)
    assert str(row["batch_id"]) == newest and set(row) == set(paths_staging.BATCH_COLS)
    assert await repo.newest_paths_batch_at(ORG, NS) == T0 + timedelta(seconds=10)
    # its latest version, whatever its status
    await _settle(repo, NS, newest, status="applied")
    assert (await repo.newest_paths_batch(ORG, NS) or {})["status"] == "applied"
    assert await repo.newest_paths_batch("other", NS) is None


async def test_a_batch_waits_while_it_is_pending_and_not_taken(repo: CodeRepo) -> None:
    """A batch waits to be applied while it is pending and the apply has written no
    cursor; the read lists the namespace's first such batches started after `since`."""
    ids = [await _batch(repo, n, at=n) for n in range(1, 6)]
    await _batch(repo, 9, ns="code-y")
    await _settle(repo, NS, ids[1], status="applied")
    await _settle(repo, NS, ids[2], status="failed", error="VALIDATION_FAILED: why")
    await _settle(repo, NS, ids[3], cursor="0:0:" + "0" * 64)
    before = _window(T0 - timedelta(seconds=1))
    assert await repo.waiting_paths_batches(ORG, NS, 9, **before) == [ids[0], ids[4]]
    assert await repo.waiting_paths_batches(ORG, NS, 1, **before) == [ids[0]]
    later = _window(T0 + timedelta(seconds=1))
    assert await repo.waiting_paths_batches(ORG, NS, 9, **later) == [ids[4]]
    assert await repo.waiting_paths_batches(ORG, "code-z", 9, **before) == []
    assert await repo.waiting_paths_batches("other", NS, 9, **before) == []


async def test_a_batch_waits_while_it_is_complete_or_its_sender_still_uploads_it(
    repo: CodeRepo,
) -> None:
    """Asked an hour on, a batch that lacks a part and took none since was left by its
    sender and waits no longer, in either read. A complete batch still waits for the apply,
    and so does one started, or given a part, within the hour."""
    hour = T0 + timedelta(hours=1)
    left = await _batch(repo, 1, parts=2)
    complete = await _batch(repo, 2, at=1)
    given = await _batch(repo, 3, parts=2, at=2)
    started = await _batch(repo, 4, parts=2, at=7200)
    await _part(repo, left, 0)
    await _part(repo, complete, 0)
    row = {"org": ORG, "namespace": NS, "batch_id": given, "seq": 0, "payload": "p" * 5}
    landed = hour + timedelta(minutes=1)
    await repo._ch.insert(
        "loom.code_paths_parts", [{**row, "payload_bytes": 5, "created_at": landed}]
    )
    window = _window(T0 - timedelta(seconds=1), hour)
    assert await repo.waiting_paths_batches(ORG, NS, 9, **window) == [complete, given, started]
    assert await repo.waiting_paths_bytes(ORG, **window) == len("payload-0") + 5
    assert [str(b["batch_id"]) for b in await repo.left_paths_batches(ORG, NS, **window)] == [left]
    # asked before the hour has passed, the left batch still waits
    window = _window(T0 - timedelta(seconds=1))
    assert await repo.waiting_paths_batches(ORG, NS, 9, **window) == [
        left,
        complete,
        given,
        started,
    ]
    assert await repo.waiting_paths_bytes(ORG, **window) == 2 * len("payload-0") + 5
    assert await repo.left_paths_batches(ORG, NS, **window) == []


async def test_an_org_s_waiting_parts_are_counted_in_bytes(repo: CodeRepo) -> None:
    """The bytes of every stored part of the org's waiting batches, across its namespaces:
    a part of a batch the apply took, or of another org, does not count."""
    before = _window(T0 - timedelta(seconds=1))
    assert await repo.waiting_paths_bytes(ORG, **before) == 0
    mine = await _batch(repo, 1, parts=2)
    elsewhere = await _batch(repo, 2, ns="code-y")
    taken = await _batch(repo, 3, ns="code-w")
    for batch_id, seq, ns in ((mine, 0, NS), (mine, 1, NS), (elsewhere, 0, "code-y")):
        await _part(repo, batch_id, seq, ns=ns)
    await _part(repo, taken, 0, ns="code-w")
    await _settle(repo, "code-w", taken, cursor="0:0:" + "0" * 64)
    await repo.insert_paths_part("other", NS, mine, 0, "payload-x" * 9, "0" * 64)
    assert await repo.waiting_paths_bytes(ORG, **before) == 3 * len("payload-0")
    assert await repo.waiting_paths_bytes("other", **before) == 0  # no batch row there
    await _settle(repo, NS, mine, status="applied")
    assert await repo.waiting_paths_bytes(ORG, **before) == len("payload-0")
    # the parts of a batch started before the window wait no longer
    after = _window(T0 + timedelta(seconds=1))
    assert await repo.waiting_paths_bytes(ORG, **after) == 0


async def test_a_left_batch_is_marked_failed_and_its_parts_deleted(repo: CodeRepo) -> None:
    """A namespace's left batches are read whole: short of a part, past the window, and
    without any part. Ended, each reads back failed with its error and every other column
    as it was, and its parts are gone. A complete batch and another namespace's parts stay,
    and the next read finds none."""
    left = await _batch(repo, 1, parts=2)
    bare = await _batch(repo, 2, parts=2, at=1)  # its part 0 never landed
    complete = await _batch(repo, 3, at=2)
    elsewhere = await _batch(repo, 4, ns="code-y", parts=2)
    for batch_id, ns in ((left, NS), (complete, NS), (elsewhere, "code-y")):
        await _part(repo, batch_id, 0, ns=ns)
    after = _window(T0 + timedelta(seconds=5))
    found = await repo.left_paths_batches(ORG, NS, **after)
    assert [str(b["batch_id"]) for b in found] == [left, bare]
    assert set(found[0]) == set(paths_staging.BATCH_COLS)
    before: Any = await repo.get_paths_batch(ORG, NS, left)

    await repo.drop_paths_batches(ORG, NS, found, "VALIDATION_FAILED: left")
    ended: Any = await repo.get_paths_batch(ORG, NS, left)
    assert (ended["status"], ended["error"]) == ("failed", "VALIDATION_FAILED: left")
    assert ended["version"] > before["version"]
    keep = set(paths_staging.BATCH_COLS) - {"status", "error", "version"}
    assert {c: ended[c] for c in keep} == {c: before[c] for c in keep}
    assert (await repo.get_paths_batch(ORG, NS, bare) or {})["status"] == "failed"
    assert await repo.paths_parts_received(ORG, NS, left) == []
    assert await repo.paths_parts_received(ORG, NS, complete) == [0]
    assert await repo.paths_parts_received(ORG, "code-y", elsewhere) == [0]
    assert await repo.left_paths_batches(ORG, NS, **after) == []
    assert (await repo.get_paths_batch(ORG, NS, complete) or {})["status"] == "pending"


async def test_a_purge_reads_which_namespaces_hold_a_state_row_or_a_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What a code namespace's purge asks before it deletes (`erasing._written`): of the
    namespaces of an erasure, the ones that hold an index-state row and the ones that
    hold a staged batch, whatever the batch's status, in one statement."""
    from server.code.app.index import erasing
    from server.core import ch as core_ch

    store = tmp_path / "store"
    store.mkdir()
    tables = ("code_paths_batches", "code_paths_parts", "code_index_state")
    kept = clickhouse_local.KeptCH(store, *(clickhouse_local.ddl(t) for t in tables))
    monkeypatch.setattr(core_ch, "get_client", lambda: kept)
    repo = CodeRepo(kept)  # type: ignore[arg-type]
    await _batch(repo, 1, ns="code-shipped")
    applied = await _batch(repo, 2, ns="code-both")
    await _settle(repo, "code-both", applied, status="applied")
    await _batch(repo, 3, ns="code-elsewhere")
    for ns in ("code-both", "code-indexed", "code-elsewhere"):
        await repo.set_state(ORG, ns, "git_head", "c" * 40)
    await repo.set_state(ORG, "code-indexed", "clone_head", "c" * 40)

    asked = ["code-shipped", "code-both", "code-indexed", "code-none"]
    assert await erasing._written(ORG, asked) == (
        {"code-both", "code-indexed"},
        {"code-shipped", "code-both"},
    )
    assert await erasing._written("other", asked) == (set(), set())
    assert await erasing._written(ORG, ["code-none"]) == (set(), set())


async def test_a_part_is_found_by_number_with_its_hash_and_size(repo: CodeRepo) -> None:
    batch = await _batch(repo, 1, parts=3)
    assert await repo.paths_parts_received(ORG, NS, batch) == []
    assert await repo.paths_part_hash(ORG, NS, batch, 0) == ""
    digests = {seq: await _part(repo, batch, seq) for seq in (2, 0, 1)}
    await _part(repo, _id(9), 5)  # another batch of the namespace
    await _part(repo, batch, 7, ns="code-y")  # the same id under another namespace
    assert await repo.paths_parts_received(ORG, NS, batch) == [0, 1, 2]
    assert await repo.paths_part_hash(ORG, NS, batch, 1) == digests[1]
    assert await repo.paths_part_hash(ORG, NS, batch, 3) == ""
    assert await repo.paths_part_hash(ORG, "code-y", batch, 1) == ""
    # a part's size is its payload's UTF-8 bytes
    await repo.insert_paths_part(ORG, NS, batch, 3, "é" * 4, "0" * 64)
    rows = await repo._ch.query_all(
        "SELECT payload_bytes FROM loom.code_paths_parts WHERE seq = 3 AND namespace = {ns:String}",
        {"ns": NS},
    )
    assert [int(r["payload_bytes"]) for r in rows] == [8]
