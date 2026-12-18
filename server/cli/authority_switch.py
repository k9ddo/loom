"""`loom authority switch`: the offline switch of a stopped deployment from the ClickHouse
memory authority to Postgres (docs/architecture/authority-migration.md, "The offline
switch"), which `loom deployment move --to-postgres` runs.

No process of the deployment runs, so nothing writes while it copies and it needs none of
the online migration's fencing: no ClickHouse user of its own, no user swap. In order:

1. checks: the settings the mover checks, no live process, no erasure that will still run,
   no unfinished ingestion job, no TTL on the memory tables; it waits out the copied
   tables' mutations;
2. binds the Postgres to the deployment and marks the copy in ClickHouse, as a first
   pre-copy pass does (`authority_mover.bind_postgres`, `authority_copy.mark`);
3. freezes: ClickHouse records `migrating` one epoch up, so a process that starts refuses;
4. copies the memory heads and revisions scope by scope, each verified
   (`authority_mover.precopy`), until a pass leaves none for the next;
5. in one Postgres transaction: the knowledge heads, the dataset catalog, the refusals, the
   unexpired idempotency answers and the erasure ledger's ended requests; each namespace's
   generation and journal floor at its highest seq; the authority record `postgres` two
   epochs up; the mover's tables emptied;
6. ClickHouse records `postgres` at that epoch.

A run cut off anywhere is run again: before 5 it binds and copies again (each pass copies
only the scopes that changed), after 5 it writes 6 alone. The Postgres authority's first
boot steps (`boot.carry_moved_queues`) then run under `loom migrate`."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any

from server.cli._ch import connect_declared, disconnect, writes
from server.cli._proc import run_interruptible

# Rows read from ClickHouse and written to Postgres at a time.
PAGE = 1000
# Pre-copy passes before the switch gives up on a scope left for the next pass.
_PASSES = 5
# The tables step 5 reads, whose mutations it waits out (an erasure's on the documents).
SWITCHED = ("documents", "datasets", "memory_refusals", "idempotency", "erasure_requests")
# Step 5's Postgres tables, which nothing else writes before the switch: each must be
# empty when it starts.
_FILLED = (
    "knowledge_heads",
    "knowledge_datasets",
    "memory_refusals",
    "idempotency",
    "erasure_ledger",
    "scope_generations",
    "memory_journal_floor",
)


def add_parser(asub: Any) -> None:
    p = asub.add_parser(
        "switch",
        help="Switch a stopped deployment's memory authority from ClickHouse to the "
        "Postgres LOOM_PG_DSN names, copying what Postgres holds; run with "
        "LOOM_STORAGE_AUTHORITY=clickhouse. `loom deployment move --to-postgres` runs it.",
    )
    p.add_argument("--threads", type=int, default=4, help="ClickHouse read threads (default 4)")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument(
        "--apply",
        action="store_true",
        help="switch; without it the checks run and nothing is written",
    )
    mode.add_argument(
        "--abort",
        action="store_true",
        help="undo a switch cut off before Postgres took the authority: ClickHouse records "
        "its own authority again, one epoch up, and the deployment serves as before",
    )
    p.set_defaults(func=_cmd_switch)


class Refused(Exception):
    """A precondition of the switch does not hold: nothing more is written."""


def _cmd_switch(args: argparse.Namespace) -> int:
    """A maintenance step, as `loom migrate` is: no process of the deployment runs, and
    this one enrolls no provider participant, whose retirement checks the recorded
    authority against the configured one; the switch changes the first."""
    from server.cli import authority_mover as mover
    from server.core.ch import get_client

    async def _go() -> int:
        ch = get_client()
        await connect_declared(ch, org_free=writes("copies every org's memory into Postgres"))
        try:
            if args.abort:
                return await abort(ch)
            return await switch(ch, args.threads, apply=args.apply)
        finally:
            await disconnect(ch)

    try:
        return run_interruptible(_go())
    except (Refused, mover.Refused) as e:
        print(f"refused: {e}", file=sys.stderr)
        return 1


# ---- checks ------------------------------------------------------------------------------


async def check_stopped(ch: Any) -> None:
    from server.core import instances

    live = await instances.read_live(ch, all_deployments=True)
    if live:
        names = ", ".join(sorted(str(r["label"] or r["instance_id"]) for r in live))
        raise Refused(f"processes of this deployment still run: {names}; stop every one first")


async def check_erasures_ended(ch: Any) -> None:
    """No erasure will still run: the first boot steps leave out the scopes of the ones
    the Postgres ledger holds open, and only an ended one is copied."""
    from server.erasure.domain.failure_reason import ABANDONED_REASON_PREFIX
    from server.erasure.store.ledger import LIVE_LEDGER

    row = await ch.query_one(
        "SELECT count() AS n FROM loom.erasure_requests FINAL WHERE "
        + LIVE_LEDGER
        + " AND NOT (status = 'completed' OR (status = 'failed' "
        "AND startsWith(failure_reason, {abandoned:String})))",
        params={"abandoned": ABANDONED_REASON_PREFIX},
    )
    if row and int(row["n"]):
        raise Refused(
            f"erasures still to run: {row['n']}; start the deployment until they end "
            "(`loom erasure status`), then stop it and switch"
        )


async def wait_for_mutations(ch: Any) -> None:
    from server.cli.authority_mover import MUTATION_WAIT_S

    deadline = time.monotonic() + MUTATION_WAIT_S
    while True:
        row = await ch.query_one(
            "SELECT count() AS n, any(table) AS t FROM system.mutations "
            "WHERE database = currentDatabase() AND table IN {t:Array(String)} AND NOT is_done",
            params={"t": list(SWITCHED)},
        )
        if not row or not int(row["n"]):
            return
        if time.monotonic() > deadline:
            raise Refused(
                f"after {MUTATION_WAIT_S:.0f} s, {row['n']} mutation(s) of loom.{row['t']} "
                "are not done; run the switch again once they are"
            )
        await asyncio.sleep(2.0)


# ---- the records -------------------------------------------------------------------------


async def _pg_record() -> dict[str, Any] | None:
    from server.core import pg

    if not await pg.fetchval("SELECT to_regclass('loom.authority') IS NOT NULL"):
        return None
    row = await pg.fetchrow("SELECT authority, epoch, deployment_id FROM loom.authority")
    return dict(row) if row else None


async def _ch_write(ch: Any, authority: str, epoch: int, deployment_id: str) -> None:
    from server.core.ch_writes import committed_insert_settings

    await ch.insert(
        "loom.storage_authority",
        [{"authority": authority, "epoch": epoch, "deployment_id": deployment_id}],
        settings=committed_insert_settings(),
    )


async def abort(ch: Any) -> int:
    """ClickHouse's authority back, above the frozen record, while Postgres has not taken
    it. The copy stays bound and marked: the deployment's erasures reach it, and a later
    switch copies only what changed."""
    from server.core import pg_profile

    recorded = await pg_profile.ch_record_if_migrated(ch, warn=False)
    if recorded is None or recorded["authority"] != "migrating":
        print("✓ no switch to undo")
        return 0
    held = await _pg_record()
    if held is not None and held["authority"] == "postgres":
        raise Refused(
            "Postgres already took the authority; finish with `loom authority switch --apply`"
        )
    epoch = int(recorded["epoch"]) + 1
    await _ch_write(ch, "clickhouse", epoch, str(recorded["deployment_id"]))
    print(f"✓ undone: ClickHouse records its own authority (epoch {epoch})")
    return 0


# ---- the switch --------------------------------------------------------------------------


async def switch(ch: Any, threads: int, *, apply: bool) -> int:
    from server.cli import authority_mover as mover
    from server.core import authority_copy, pg_profile

    mover.check_settings()
    recorded = await pg_profile.ch_record_if_migrated(ch, warn=False)
    if recorded is None:
        raise Refused(
            "this ClickHouse records no authority: boot the deployment once with "
            "LOOM_BOOT_MIGRATE on before switching it"
        )
    deployment = str(recorded["deployment_id"])
    held = await _pg_record()
    if recorded["authority"] == "postgres":
        if held and held["authority"] == "postgres" and held["deployment_id"] == deployment:
            print("✓ the memory authority is already Postgres")
            return 0
        raise Refused("ClickHouse records the Postgres authority, and this Postgres does not")
    if recorded["authority"] == "migrating" and held and held["authority"] == "postgres":
        # Cut off after step 5: ClickHouse's record alone is left.
        if held["deployment_id"] != deployment:
            raise Refused(f"this Postgres records deployment {held['deployment_id']}")
        if apply:
            await _ch_write(ch, "postgres", int(held["epoch"]), deployment)
            print(f"✓ the memory authority is Postgres (epoch {held['epoch']})")
        return 0
    if recorded["authority"] not in ("clickhouse", "migrating"):
        raise Refused(f"this ClickHouse records the authority {recorded['authority']}")
    await check_stopped(ch)
    await check_erasures_ended(ch)
    await mover.check_ingestions_drained(ch)
    await mover.check_no_ttl(ch)
    if not apply:
        print("✓ the checks pass; run again with --apply to switch")
        return 0
    await wait_for_mutations(ch)
    # The epoch the deployment had under ClickHouse: a frozen record is one above it.
    epoch = int(recorded["epoch"]) - (1 if recorded["authority"] == "migrating" else 0)
    marked = await authority_copy.marker(ch)
    copy = await mover.bind_postgres({"deployment_id": deployment, "epoch": epoch}, marked)
    if marked is None:
        await authority_copy.mark(ch, copy)
    if recorded["authority"] == "clickhouse":
        await _ch_write(ch, "migrating", epoch + 1, deployment)
        print(f"→ frozen: ClickHouse records `migrating` (epoch {epoch + 1})", flush=True)
    for n in range(1, _PASSES + 1):
        report = await mover.precopy(ch, threads)
        print(
            f"→ memory pass {n}: {report.scopes} scopes, {report.rows} rows copied and "
            f"verified in {report.seconds:.1f} s",
            flush=True,
        )
        if not report.deferred:
            break
    else:
        raise Refused(
            f"{report.deferred} scope(s) were left for another pass {_PASSES} times: their "
            "server may hold rows an erasure removed; run the switch again"
        )
    counts = await _switch_postgres(ch, deployment, epoch + 2)
    await _ch_write(ch, "postgres", epoch + 2, deployment)
    for table, n in counts.items():
        print(f"  ✓ loom.{table}: {n} rows")
    print(f"✓ the memory authority is Postgres (epoch {epoch + 2})")
    return 0


async def _switch_postgres(ch: Any, deployment: str, epoch: int) -> dict[str, int]:
    """Step 5, in one transaction on a session of its own (no statement timeout)."""
    from server.core import pg

    counts: dict[str, int] = {}
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        held = await conn.fetchrow("SELECT authority, deployment_id FROM loom.authority FOR UPDATE")
        if held is None or held["authority"] != "migrating" or held["deployment_id"] != deployment:
            raise Refused("this Postgres is not this deployment's copy in `migrating`")
        for table in _FILLED:
            if await conn.fetchval(f"SELECT EXISTS (SELECT 1 FROM loom.{table})"):
                raise Refused(f"loom.{table} already holds rows: switch into an empty Postgres")
        counts["knowledge_heads"] = await _copy_heads(ch, conn)
        counts["knowledge_datasets"] = await _copy_datasets(ch, conn)
        counts["memory_refusals"] = await _copy_refusals(ch, conn)
        counts["idempotency"] = await _copy_idempotency(ch, conn)
        counts["erasure_ledger"] = await _copy_ledger(ch, conn)
        counts["scope_generations"] = _rows(
            await conn.execute(
                "INSERT INTO loom.scope_generations (org, scope, generation) "
                "SELECT org, namespace, max(seq) FROM loom.memory_revisions GROUP BY 1, 2"
            )
        )
        counts["memory_journal_floor"] = _rows(
            await conn.execute(
                "INSERT INTO loom.memory_journal_floor (org, namespace, through_seq, through_at) "
                "SELECT org, scope, generation, now() FROM loom.scope_generations"
            )
        )
        await conn.execute("DELETE FROM loom.authority_mover_scopes")
        await conn.execute("DELETE FROM loom.authority_mover_copy")
        await conn.execute(
            "UPDATE loom.authority SET authority = 'postgres', epoch = $1, recorded_at = now()",
            epoch,
        )
    return counts


def _rows(status: str) -> int:
    return int(str(status).rsplit(" ", 1)[-1] or 0)


async def _pages(
    ch: Any, select: str, keys: Sequence[tuple[str, str]], params: Mapping[str, Any]
) -> AsyncIterator[list[dict[str, Any]]]:
    """`select`'s rows in the order of `keys` ((column, ClickHouse type)), PAGE at a time:
    each page reads on from the last row's key. `select` ends in its WHERE condition."""
    cols = ", ".join(c for c, _ in keys)
    after: tuple[Any, ...] | None = None
    while True:
        where = ""
        args = dict(params)
        if after is not None:
            where = (
                f" AND ({cols}) > ({', '.join(f'{{k{i}:{t}}}' for i, (_, t) in enumerate(keys))})"
            )
            args.update({f"k{i}": v for i, v in enumerate(after)})
        rows = await ch.query_all(f"{select}{where} ORDER BY {cols} LIMIT {PAGE}", params=args)
        if not rows:
            return
        yield rows
        if len(rows) < PAGE:
            return
        # A FixedString key reads as bytes; the digests it holds are hex text.
        after = tuple(
            v.decode() if isinstance(v, bytes) else v for v in (rows[-1][c] for c, _ in keys)
        )


_HEADS = (
    "SELECT org, namespace, source_uri, toString(doc_id) AS doc_id, title, description, "
    "content, tags, metadata, version, superseded_at, ingested_at, blob_path, blob_size, "
    "toString(blob_content_type) AS blob_content_type, original_filename, content_sha256, "
    "blob_erased_at, agent, user_id, session_id, actor, toString(source_class) AS source_class, "
    "revision, toString(format) AS format, artifact_sha256, parser, coverage, ingestion_id, "
    "access_json, auto_anchors_off, hidden_checked, hidden_json, hidden_visible, "
    "hidden_visible_by, hidden_visible_at, hidden_reviewed, check_off, protected_by, "
    "protected_at, protected_channel, change_note, published_by "
    "FROM loom.documents FINAL WHERE 1"
)


async def _copy_heads(ch: Any, conn: Any) -> int:
    """Each source's newest row, deleted ones too, as a commit writes its head
    (`pg_documents.commit`). A source whose uri or uploader Postgres cannot store stays in
    ClickHouse alone, as the Postgres authority keeps it; an org or namespace it cannot
    store refuses."""
    from server.core import pg
    from server.knowledge.store.documents import DOCUMENT_COLUMNS
    from server.knowledge.store.pg_documents import encode_row

    n = 0
    keys = (("org", "String"), ("namespace", "String"), ("source_uri", "String"))
    async for page in _pages(ch, _HEADS, keys, {}):
        out: list[list[Any]] = [[] for _ in range(8)]
        for r in page:
            if pg.unstorable([r["org"], r["namespace"]]):
                raise Refused(
                    f"documents of {r['org']!r}/{r['namespace']!r}: an org or namespace "
                    "Postgres cannot store; erase or move them before the switch"
                )
            if pg.unstorable([r["source_uri"], r["user_id"] or "-"]):
                continue
            row = encode_row({c: r[c] for c in DOCUMENT_COLUMNS})
            values = (
                r["org"],
                r["namespace"],
                r["source_uri"],
                int(r["version"]),
                int(r["revision"] or 0),
                r["superseded_at"] is not None,
                str(r["user_id"] or "-"),
                json.dumps(row),
            )
            for col, v in zip(out, values, strict=True):
                col.append(v)
        if out[0]:
            await conn.execute(
                "INSERT INTO loom.knowledge_heads (org, namespace, source_uri, version, "
                "revision, deleted, user_id, row) SELECT o, n, u, v, r, d, w, j::jsonb FROM "
                "unnest($1::text[], $2::text[], $3::text[], $4::bigint[], $5::integer[], "
                "$6::boolean[], $7::text[], $8::text[]) AS t(o, n, u, v, r, d, w, j)",
                *out,
            )
            n += len(out[0])
    return n


async def _copy_datasets(ch: Any, conn: Any) -> int:
    from server.knowledge.store import pg_datasets
    from server.knowledge.store.datasets import _SELECT

    n = 0
    keys = (
        ("org", "String"),
        ("namespace", "String"),
        ("source_uri", "String"),
        ("dataset_id", "String"),
        ("doc_version", "UInt64"),
    )
    async for page in _pages(ch, f"{_SELECT} WHERE 1", keys, {}):
        args = [pg_datasets._args(r) for r in page if pg_datasets.storable(r)]
        if not args:
            continue
        cols = [list(c) for c in zip(*args, strict=True)]
        cols[8] = [json.dumps(v) for v in cols[8]]
        await conn.execute(
            f"{pg_datasets._INSERT} SELECT o, n, u, dv, d, s, v, w, j::jsonb FROM "
            "unnest($1::text[], $2::text[], $3::text[], $4::bigint[], $5::text[], "
            "$6::bigint[], $7::bigint[], $8::text[], $9::text[]) AS t(o, n, u, dv, d, s, v, w, j)",
            *cols,
        )
        n += len(args)
    return n


_REFUSALS = (
    "SELECT org, namespace, agent, user_id, session_id, toString(scope_kind) AS scope_kind, "
    "scope_value, actor, toString(source_class) AS source_class, toString(kind) AS kind, "
    "units, digest, created_at FROM loom.memory_refusals WHERE 1"
)


async def _copy_refusals(ch: Any, conn: Any) -> int:
    """Every refusal, with the 'unmarked' hints a Postgres write adds; rows the Postgres
    key holds once collapse to one. Text Postgres cannot store refuses: a refusal left
    behind would stop refusing."""
    from server.core import pg
    from server.erasure.store.refusals import _as_postgres
    from server.memory.store.refusals import insert_postgres

    keys = (
        ("org", "String"),
        ("scope_kind", "String"),
        ("scope_value", "String"),
        ("user_id", "String"),
        ("kind", "String"),
        ("units", "UInt32"),
        ("digest", "String"),
    )
    n = 0
    async for page in _pages(ch, _REFUSALS, keys, {}):
        rows = [_as_postgres(r) for r in page]
        bad = [r for r in rows if pg.unstorable([str(v) for v in r.values() if isinstance(v, str)])]
        if bad:
            raise Refused(
                f"refusals of {bad[0]['org']!r} hold text Postgres cannot store; erase them "
                "before the switch"
            )
        await insert_postgres(conn, rows)
        n += len(rows)
    return n


_IDEMPOTENCY = (
    "SELECT idempotency_key, org, subject, body_hash, toString(operation) AS operation, "
    "status_code, response_body, response_headers, created_at, expires_at, row_namespace "
    "FROM loom.idempotency FINAL WHERE expires_at > now()"
)


def _json_or_none(text: str) -> str | None:
    """`text` as JSON jsonb can store, else None: jsonb refuses a NUL escape."""
    if not text:
        return None
    try:
        value = json.loads(text)
    except ValueError:
        return None
    out = json.dumps(value)
    return None if "\\u0000" in out else out


async def _copy_idempotency(ch: Any, conn: Any) -> int:
    """The stored answers unexpired at the read, as `idempotency._pg_store` leaves them; one
    whose body Postgres cannot store is left out, as that write leaves it."""
    from server.core import pg
    from server.core.datetimes import as_aware_utc

    n = 0
    async for page in _pages(ch, _IDEMPOTENCY, (("idempotency_key", "String"),), {}):
        out: list[list[Any]] = [[] for _ in range(11)]
        for r in page:
            body = _json_or_none(str(r["response_body"] or ""))
            headers = _json_or_none(str(r["response_headers"] or "{}")) or "{}"
            if (r["response_body"] and body is None) or pg.unstorable(
                [r["org"], r["idempotency_key"], r["subject"], r["row_namespace"] or ""]
            ):
                continue
            values = (
                r["org"],
                r["idempotency_key"],
                r["subject"],
                r["operation"],
                r["body_hash"],
                int(r["status_code"]),
                body,
                headers,
                as_aware_utc(r["created_at"]),
                as_aware_utc(r["expires_at"]),
                r["row_namespace"] or None,
            )
            for col, v in zip(out, values, strict=True):
                col.append(v)
        if out[0]:
            await conn.execute(
                "INSERT INTO loom.idempotency (org, key_hash, subject, operation, "
                "request_digest, state, status_code, response_body, response_headers, "
                "created_at, expires_at, row_namespace) SELECT o, k, s, op, d, 'done', c, "
                "b::jsonb, h::jsonb, ca, ea, rn FROM unnest($1::text[], $2::text[], $3::text[], "
                "$4::text[], $5::text[], $6::integer[], $7::text[], $8::text[], "
                "$9::timestamptz[], $10::timestamptz[], $11::text[]) "
                "AS t(o, k, s, op, d, c, b, h, ca, ea, rn) ON CONFLICT DO NOTHING",
                *out,
            )
            n += len(out[0])
    return n


async def _copy_ledger(ch: Any, conn: Any) -> int:
    """The erasure ledger's ended requests (completed or abandoned) the Postgres ledger
    keeps, in its shape (`pg_ledger._CH_ROWS`); the checks refused one that will still run."""
    from uuid import UUID

    from server.core.datetimes import as_aware_utc
    from server.erasure.domain.failure_reason import ABANDONED_REASON_PREFIX
    from server.erasure.store.ledger import LIVE_LEDGER
    from server.erasure.store.pg_ledger import _CH_ROWS
    from server.settings import settings

    select = (
        _CH_ROWS + "WHERE requested_at > now() - toIntervalDay({days:UInt32}) AND " + LIVE_LEDGER
    )
    params = {"abandoned": ABANDONED_REASON_PREFIX, "days": settings.erasure_ledger_days}
    n = 0
    async for page in _pages(ch, select, (("requested_at", "DateTime"), ("id", "UUID")), params):
        rows = [r for r in page if r["completed_at"] is not None or r["abandoned_at"] is not None]
        if not rows:
            continue
        await conn.execute(
            "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, purge, "
            "requester, urgency, requested_at, completed_at, abandoned_at, mirror_marked) "
            "SELECT * FROM unnest($1::text[], $2::uuid[], $3::text[], $4::text[], $5::bool[], "
            "$6::text[], $7::text[], $8::timestamptz[], $9::timestamptz[], $10::timestamptz[], "
            "$11::bool[])",
            [r["org"] for r in rows],
            [UUID(str(r["id"])) for r in rows],
            [r["scope_type"] for r in rows],
            [r["scope_value"] for r in rows],
            [bool(r["purge"]) for r in rows],
            [str(r["requester"] or "") for r in rows],
            [str(r["urgency"] or "normal") for r in rows],
            [as_aware_utc(r["requested_at"]) for r in rows],
            [as_aware_utc(r["completed_at"]) for r in rows],
            [as_aware_utc(r["abandoned_at"]) for r in rows],
            [bool(r["mirror_marked"]) for r in rows],
        )
        n += len(rows)
    return n
