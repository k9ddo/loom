"""`loom instance absorb`'s Postgres copy, between two deployments under the Postgres
memory authority: every Postgres row the absorbed orgs hold, copied in the last pass with
the source stopped (docs/architecture/deployment-moves.md#absorbing-an-installation).

Postgres holds the live state, ClickHouse the bulk, so the copy is one transaction on this
deployment's Postgres: it copies each table's rows of the orgs, the tables a foreign key
references first, checks each table by its row count and a sum of row hashes on both
sides, copies again the originals the blob GC may have taken, and raises each sequence to
the source's value, never lowering one, before it commits. Nothing of the orgs is visible
here until then, and once it is, the orgs' bots and accounts can act here. So nothing of
the orgs is ever deleted here: a run that finds their rows here (a copy that committed and
was not recorded) compares them with the source's, and takes them as the copy when they
match, or refuses, naming the tables, when they do not. The triggers stay on: the task
counts are derived from the copied tasks, and the revision metadata trigger derives what
the source's derived.

A source that still owes its ClickHouse a revision, a document, an audit row or a task
event refuses the copy (`OWED`): the row it would send names the source's ClickHouse,
whose copy this deployment already holds. The journal's hourly partitions the rows need
are added first, under the journal's partition lock, which the copy's session holds so no
drop takes one before the copy commits."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from server.cli import absorb_objects, move_pg
from server.cli.consolidate_ch import BOTS, CLEARED
from server.cli.move_ch import MoveRefused
from server.cli.move_pg import PgTable

# The tables of the orgs' rows the copy brings.
CARRIED: frozenset[str] = frozenset(
    {
        "budget_warning_claims",
        "chunk_vector_state",
        "code_coverage_watches",
        "code_repos",
        "conflict_allowlist",
        "content_keys",
        "conversation_states",
        "conversation_threads",
        "cursor_entries",
        "cursors",
        "document_catalog",
        "document_uploaders",
        "erased_documents",
        "erased_memories",
        "erased_messages",
        "erasure_ledger",
        "graph_writes",
        "job_memories",
        "job_part_hashes",
        "job_users",
        "jobs",
        "knowledge_datasets",
        "knowledge_heads",
        "knowledge_jobs",
        "knowledge_mirrors",
        "knowledge_schema_checks",
        "knowledge_source_exclusions",
        "knowledge_source_push",
        "knowledge_source_retirements",
        "knowledge_sources",
        "knowledge_uploads",
        "learning_candidates",
        "learning_supporters",
        "machine_identities",
        "memory_current",
        "memory_journal",
        "memory_journal_floor",
        "memory_redactions",
        "memory_refusals",
        "memory_revisions",
        "memory_usage_counters",
        "namespace_calibration",
        "namespace_invites",
        "namespaces",
        "org_admins",
        "org_oidc_connections",
        "org_token_issuers",
        "org_usage_counts",
        "scim_users",
        "scope_generations",
        "service_accounts",
        "shared_current",
        "shared_sources",
        "speaker_erasure_items",
        "suite_drafts",
        "suite_result_sets",
        "suite_revisions",
        "tasks",
        "working_memory",
    }
)
# Queues to the source's ClickHouse, which must hold none of the orgs' work (`OWED`).
DRAINED: Mapping[str, str] = {
    "memory_deliveries": "revisions owed to the source's ClickHouse; settled ones are swept",
    "knowledge_deliveries": "documents owed to the source's ClickHouse; settled ones are swept",
    "audit_outbox": "audit rows owed to the source's ClickHouse",
    "task_outbox": "task events owed to the source's ClickHouse",
    "mirror_deliveries": "security mirror rows owed to the source's ClickHouse, whose copy lands",
}
# The orgs' tables the copy leaves behind, each with why.
LEFT_BEHIND: Mapping[str, str] = {
    "memory_unconfirmed": "markers of the source's ClickHouse replicas, which no read here asks",
    "memory_vector_stage": "vectors staged for deliveries, which the source owes none of",
    "summary_deliveries": "sends of the source's processes, none in flight once they stopped",
    "content_deliveries": "sends of the source's processes, none in flight once they stopped",
    "suite_sends": "sends of the source's processes, none in flight once they stopped",
    "graph_inflight": "graph projections of the source's processes, none once they stopped",
    "run_claims": "claims of the source's processes on runs",
    "org_scan_slots": "the source's scan slots, taken again here as its scans run",
    "idempotency": "request replays, as in the ClickHouse copy: a retry runs again here",
    "idempotency_fences": "when an erasure last removed replays, which are not carried",
    "mcp_worker_accounts": "source workers enrolled with the source's keys enrol here again",
    "mcp_worker_approvals": "the approvals of the source's enrolled workers, given again here",
    "mcp_worker_source_readers": "the links of the source's enrolled workers, made again here",
    "mcp_worker_enrollment_challenges": "enrollments under way at the source",
    "authority_mover_scopes": "the source's own authority migration",
    "cache_generations": "this deployment's caches move by its own counters, raised after",
    "org_deletions": "an org deletion, which refuses the absorb (`OWED`)",
    "orgs": "a cell's registry; an absorb refuses cells",
    "tenancy": "a cell's placement; an absorb refuses cells",
    "oauth_state": "the source's sign-in sessions and refresh grants: people sign in again",
    "upstream_budgets": "the source's budgets of upstream calls, fenced by its processes",
    "conversation_marks": "when the source's publications landed, for its own reads",
}
# Derived here from the copied rows.
REBUILT: Mapping[str, str] = {
    "task_counts": "the triggers on loom.tasks count the copied tasks; a copy would count twice",
    "code_repos_changes": "each org's mark takes this deployment's sequence, read past its cursor",
}
# Rows of the orgs that refuse the last pass, with what each is: the source owes them to
# its ClickHouse or has them under way.
OWED: Mapping[str, tuple[str, str]] = {
    "memory_deliveries": ("NOT settled", "revisions not yet in its ClickHouse"),
    "knowledge_deliveries": ("NOT settled", "documents not yet in its ClickHouse"),
    "audit_outbox": ("true", "audit rows not yet in its ClickHouse"),
    "task_outbox": ("true", "task events not yet in its ClickHouse"),
    "mirror_deliveries": ("true", "security mirror rows not yet in its ClickHouse"),
    "knowledge_jobs": ("state IN ('pending', 'processing')", "document ingestions under way"),
    "erasure_ledger": ("completed_at IS NULL AND abandoned_at IS NULL", "erasures under way"),
    "org_deletions": ("true", "org deletions"),
}
WHOLE_SOURCE_OWED = frozenset({"mirror_deliveries"})
# Jobs of these kinds stay behind with their rows: a transfer's bytes and a compiler-tier
# upload's parts sit in the source's stores.
LEFT_JOB_KINDS = ("instance_transfer", "code_scip")
_JOB_CHILDREN = ("job_memories", "job_part_hashes", "job_users")
# The user triggers on carried tables, each with why it stays on during the copy.
KNOWN_TRIGGERS: Mapping[str, str] = {
    "memory_revisions_metadata": "derives a revision's metadata columns as the source's did",
    "task_counts_insert": "counts the copied tasks into loom.task_counts",
    "task_counts_update": "no copy updates a task",
    "task_counts_delete": "uncounts the rows an earlier run that stopped had committed",
}
# A sealed column the copy cannot open without the source's root secret, and what else of
# its row changes then: an enabled sign-in connection whose secret is gone would close the
# org's other ways in.
_UNSEALED_ALSO = {"org_oidc_connections": {"enabled": False}}
_PARTITION_LOCK = "SELECT pg_advisory_lock(hashtextextended('loom.memory_journal', 0))"
_PARTITION_UNLOCK = "SELECT pg_advisory_unlock(hashtextextended('loom.memory_journal', 0))"


@dataclass
class PgAbsorbReport:
    tables: dict[str, int] = field(default_factory=dict)
    partitions_added: int = 0
    sequences: int = 0
    objects: int = 0  # originals copied into this deployment's bucket

    @property
    def rows(self) -> int:
        return sum(self.tables.values())


def where(table: str) -> str:
    """The rows of `table` the copy brings, for orgs `$1` (and the left job kinds, or the
    bot names other orgs hold here, `$2`). A bot lands as in the ClickHouse copy
    (`consolidate_ch.BOTS`): under a name no other org's bot holds here, and never one that
    wields platform_admin, which reaches every org."""
    if table == BOTS:
        return "org = ANY($1) AND NOT platform_admin AND name <> ALL($2)"
    if table == "jobs":
        return "org = ANY($1) AND kind <> ALL($2)"
    if table in _JOB_CHILDREN:
        return (
            "org = ANY($1) AND (org, job_id) IN "
            "(SELECT org, id FROM loom.jobs WHERE org = ANY($1) AND kind <> ALL($2))"
        )
    return "org = ANY($1)"


def _args(table: str, orgs: list[str], bots: Sequence[str] = ()) -> tuple[Any, ...]:
    if table == BOTS:
        return (orgs, list(bots))
    return (orgs, list(LEFT_JOB_KINDS)) if table == "jobs" or table in _JOB_CHILDREN else (orgs,)


async def held_bots(conn: Any, orgs: list[str]) -> list[str]:
    """The bot names other orgs than `orgs` hold on this Postgres."""
    rows = await conn.fetch(
        f"SELECT DISTINCT name FROM {move_pg._qualified(BOTS)} WHERE org <> ALL($1)", orgs
    )
    return [str(r["name"]) for r in rows]


def sealed_columns() -> dict[str, dict[str, str]]:
    """Carried table -> {sealed column: purpose}: the Postgres columns `loom secrets reseal`
    seals again (PG_SEALED), and those of the tables the ClickHouse registry lists that the
    Postgres authority holds in Postgres (the repository registry, the document-source
    registry and its push setup), whose columns there keep their names."""
    from server.cli.secrets import PG_SEALED, SEALED

    out: dict[str, dict[str, str]] = {}
    for qualified, _keys, column, purpose, _filter in PG_SEALED:
        name = qualified.removeprefix("loom.")
        if name in CARRIED:
            out.setdefault(name, {})[column] = purpose
    for qualified, column, path, purpose, _filter in SEALED:
        name = qualified.removeprefix("loom.")
        if name in CARRIED and not path:
            out.setdefault(name, {})[column] = purpose
    return out


async def source_orgs(conn: Any) -> list[str]:
    """Every org this Postgres holds namespaces of, the authority's list."""
    rows = await conn.fetch(
        "SELECT DISTINCT org FROM loom.namespaces WHERE org <> ALL($1) ORDER BY org",
        ["", "-", "*"],
    )
    return [str(r["org"]) for r in rows]


async def owed(conn: Any, orgs: list[str]) -> dict[str, int]:
    """What the source holds of the orgs that refuses the last pass: description -> rows.
    Its security mirror's deliveries count whatever org they name: an org whose first
    namespace its ClickHouse has not received yet is one the absorb has not listed."""
    out = {}
    for table, (cond, what) in OWED.items():
        whole = table in WHOLE_SOURCE_OWED
        scope = "true" if whole else "org = ANY($1)"
        n = int(
            await conn.fetchval(
                f"SELECT count(*) FROM {move_pg._qualified(table)} WHERE {scope} AND {cond}",
                *(() if whole else (orgs,)),
            )
        )
        if n:
            out[f"{what} ({table})"] = n
    return out


async def bucket_objects(conn: Any, orgs: list[str]) -> tuple[int, dict[str, str]]:
    """How many rows of the orgs name an original's object, and the roots
    (`s3://<bucket>/<prefix>`) those objects sit under, each with one object of it."""
    total, roots = 0, dict[str, str]()
    for table in absorb_objects.PG_TABLES:
        for r in await conn.fetch(
            f"SELECT {absorb_objects.PG_ROOT} AS root, count(*) AS n, min(location) AS sample "
            f"FROM {move_pg._qualified(table)} WHERE org = ANY($1) AND location <> '' "
            "GROUP BY 1",
            orgs,
        ):
            total += int(r["n"])
            roots[str(r["root"])] = str(r["sample"])
    return total, roots


async def _located(conn: Any, orgs: list[str]) -> list[str]:
    """Each object an original of the orgs names, once."""
    union = " UNION ".join(
        f"SELECT location FROM {move_pg._qualified(t)} WHERE org = ANY($1) AND location <> ''"
        for t in absorb_objects.PG_TABLES
    )
    return sorted(str(r["location"]) for r in await conn.fetch(union, orgs))


async def held(conn: Any, orgs: list[str]) -> dict[str, int]:
    """Carried tables of this Postgres holding rows of the orgs: table -> rows."""
    out = {}
    for table in sorted(CARRIED):
        n = int(
            await conn.fetchval(
                f"SELECT count(*) FROM {move_pg._qualified(table)} WHERE {where(table)}",
                *_args(table, orgs),
            )
        )
        if n:
            out[table] = n
    return out


def _tally_sql(table: PgTable, skip: set[str]) -> str:
    cols = ", ".join(move_pg._ident(c) for c in table.columns if c not in skip)
    return (
        "SELECT count(*) AS n, "
        f"coalesce(sum(hashtextextended(ROW({cols})::text, 0)::numeric), 0) AS h "
        f"FROM {move_pg._qualified(table.name)} WHERE {where(table.name)}"
    )


async def _tally(
    conn: Any, table: PgTable, orgs: list[str], skip: set[str], bots: Sequence[str] = ()
) -> tuple[int, int]:
    row = await conn.fetchrow(_tally_sql(table, skip), *_args(table.name, orgs, bots))
    return int(row["n"]), int(row["h"])


async def _check_triggers(conn: Any, names: list[str]) -> None:
    rows = await conn.fetch(
        "SELECT c.relname AS tbl, t.tgname AS name FROM pg_trigger t "
        "JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = ANY($2) AND NOT t.tgisinternal",
        move_pg.SCHEMA,
        names,
    )
    unknown = sorted(f"{r['tbl']}.{r['name']}" for r in rows if r["name"] not in KNOWN_TRIGGERS)
    if unknown:
        raise MoveRefused(
            "triggers this absorb does not know are on: " + ", ".join(unknown) + ". A cell's "
            "Postgres places orgs with `loom cell`"
        )


async def _add_partitions(src: Any, dst: Any, orgs: list[str]) -> int:
    """The journal's partitions for the hours of the orgs' rows, on `dst`, whose session
    holds the journal's partition lock."""
    from server.memory.store import pg_journal

    hours = await src.fetch(
        "SELECT DISTINCT date_trunc('hour', committed_at) AS h FROM loom.memory_journal "
        "WHERE org = ANY($1)",
        orgs,
    )
    added = 0
    for r in hours:
        hour: datetime = r["h"]
        async with dst.transaction():
            added += int(await pg_journal.add_partition_in(dst, hour))
    return added


async def _copy(
    src: Any,
    dst: Any,
    table: PgTable,
    orgs: list[str],
    fmt: str,
    relocation: absorb_objects.Relocation | None = None,
    bots: Sequence[str] = (),
) -> int:
    """`table`'s rows of the orgs from `src` into `dst`, in `dst`'s open transaction; a row
    naming an original's object names its copy here (`relocation`)."""
    pipe = move_pg._Pipe()
    args = _args(table.name, orgs, bots)
    relocated = relocation is not None and table.name in absorb_objects.PG_TABLES
    exprs = []
    for c in table.columns:
        if relocated and c == "location":
            exprs.append(f"{absorb_objects.pg_target(f'${len(args) + 1}')} AS location")
        else:
            exprs.append(move_pg._ident(c))
    if relocated:
        assert relocation is not None
        args = (*args, relocation.root)
    query = (
        f"SELECT {', '.join(exprs)} FROM {move_pg._qualified(table.name)} WHERE {where(table.name)}"
    )
    reader = asyncio.create_task(pipe.read_from(src, query, fmt, *args))
    try:
        status = await dst.copy_to_table(
            table.name,
            schema_name=move_pg.SCHEMA,
            columns=list(table.columns),
            source=pipe.chunks(),
            format=fmt,
        )
    finally:
        if not reader.done():
            reader.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reader
    return int(str(status).rsplit(" ", 1)[-1] or 0)


async def _copy_resealed(
    src: Any,
    dst: Any,
    table: PgTable,
    orgs: list[str],
    sealed: Mapping[str, str],
    reseal: Callable[[str, str], str | None] | None,
    bots: Sequence[str] = (),
) -> int:
    """`table`'s rows of the orgs with each sealed column (column: purpose) sealed again
    under this deployment's root, and a `CLEARED` one written empty. Without the source's
    root a value is emptied, and what else `_UNSEALED_ALSO` names changes with it."""
    cols = list(table.columns)
    rows = await src.fetch(
        f"SELECT {', '.join(move_pg._ident(c) for c in cols)} "
        f"FROM {move_pg._qualified(table.name)} WHERE {where(table.name)}",
        *_args(table.name, orgs, bots),
    )
    out = []
    for r in rows:
        row = dict(r)
        lost = False
        for column, purpose in sealed.items():
            enc = str(row[column] or "")
            if not enc:
                continue
            if (table.name, column) in CLEARED:
                row[column] = ""
                continue
            got = reseal(purpose, enc) if reseal is not None else None
            if reseal is not None and got is None:
                raise MoveRefused(
                    f"{table.name}.{column}: a value the source's root secret does not open: "
                    "pass the secret the source ran with"
                )
            row[column] = got or ""
            lost = lost or got is None
        if lost:
            row.update(_UNSEALED_ALSO.get(table.name, {}))
        out.append(tuple(row[c] for c in cols))
    if out:
        await dst.copy_records_to_table(
            table.name, schema_name=move_pg.SCHEMA, columns=cols, records=out
        )
    return len(out)


async def _rebuild(dst: Any, orgs: list[str]) -> None:
    """`REBUILT`'s rows of the orgs, in the copy's transaction on `dst`: each org whose
    repositories landed is marked changed under this deployment's sequence, so every process
    reads them at its next read of the registry (`pg_code_repos.mark`). `task_counts` is
    the triggers'."""
    from server.core import pg_code_repos

    for r in await dst.fetch(
        "SELECT DISTINCT org FROM loom.code_repos WHERE org = ANY($1) ORDER BY org", orgs
    ):
        await pg_code_repos.mark(dst, str(r["org"]))


async def _raise_sequences(src: Any, dst: Any) -> int:
    rows = await src.fetch(
        "SELECT sequencename AS name, last_value FROM pg_sequences "
        "WHERE schemaname = $1 AND last_value IS NOT NULL",
        move_pg.SCHEMA,
    )
    for r in rows:
        await dst.execute(
            "SELECT setval($1::regclass, greatest($2::bigint, coalesce((SELECT last_value FROM "
            "pg_sequences WHERE schemaname = $3 AND sequencename = $4), 0)), true)",
            move_pg._qualified(r["name"]),
            r["last_value"],
            move_pg.SCHEMA,
            r["name"],
        )
    return len(rows)


async def absorb_postgres(
    source_dsn: str,
    target_dsn: str,
    orgs: list[str],
    *,
    reseal: Callable[[str, str], str | None] | None,
    progress: Callable[[str], None] = print,
    source_password: str | None = None,
    relocation: absorb_objects.Relocation | None = None,
) -> PgAbsorbReport:
    report = PgAbsorbReport()
    src = await move_pg.connect(source_dsn, password=source_password)
    dst = await move_pg.connect(target_dsn)
    try:
        source, target = await move_pg.inventory(src), await move_pg.inventory(dst)
        names = sorted(n for n in CARRIED if n in source)
        sealed = sealed_columns()
        bots = await held_bots(dst, orgs)
        rewritten = {
            name: set(_UNSEALED_ALSO.get(name, {}))
            | set(sealed.get(name, {}))
            | ({"location"} if relocation and name in absorb_objects.PG_TABLES else set())
            for name in names
        }
        sides = (src, source), (dst, target)
        if here := await held(dst, orgs):
            return await _landed_before(sides, orgs, rewritten, bots, here)
        report.objects = await _preflight(src, source, target, names, orgs, relocation)
        await _check_triggers(dst, names)
        rounds = move_pg.levels(names, await move_pg.references(src))
        same_major = src.get_server_version().major == dst.get_server_version().major
        fmt = "binary" if same_major else "text"
        await dst.execute(_PARTITION_LOCK)
        try:
            report.partitions_added = await _add_partitions(src, dst, orgs)
            async with dst.transaction():
                for level in rounds:
                    for name in level:
                        if name in sealed:
                            n = await _copy_resealed(
                                src, dst, target[name], orgs, sealed[name], reseal, bots
                            )
                        else:
                            n = await _copy(src, dst, target[name], orgs, fmt, relocation, bots)
                        report.tables[name] = n
                        if n:
                            progress(f"  ✓ postgres {name}: {n:,} rows")
                await _rebuild(dst, orgs)
                if mismatched := await _mismatched(*sides, orgs, rewritten, bots):
                    raise MoveRefused(
                        "the Postgres copy does not match its source: " + ", ".join(mismatched)
                    )
                # Before the commit, which nothing that can fail follows: a copy that
                # committed is one the caller records.
                if relocation is not None:
                    await asyncio.to_thread(relocation.landed)
                report.sequences = await _raise_sequences(src, dst)
        finally:
            await dst.execute(_PARTITION_UNLOCK)
    finally:
        await src.close()
        await dst.close()
    return report


async def _landed_before(
    sides: tuple[tuple[Any, dict[str, PgTable]], tuple[Any, dict[str, PgTable]]],
    orgs: list[str],
    rewritten: Mapping[str, set[str]],
    bots: Sequence[str],
    here: dict[str, int],
) -> PgAbsorbReport:
    """The report of a copy an earlier run committed here, when its rows still match the
    source's; else a refusal: the orgs have been served here since, and what either side
    wrote since is kept."""
    if mismatched := await _mismatched(*sides, orgs, rewritten, bots):
        raise MoveRefused(
            "this deployment's Postgres holds a copy of these orgs that an earlier run "
            "committed, and it no longer matches the source's: "
            + ", ".join(mismatched)
            + ". The orgs have been served here since that copy, so neither side is "
            "overwritten: keep the source stopped from the last pass on"
        )
    return PgAbsorbReport(tables=dict(here))


async def _preflight(
    src: Any,
    source: dict[str, PgTable],
    target: dict[str, PgTable],
    names: list[str],
    orgs: list[str],
    relocation: absorb_objects.Relocation | None,
) -> int:
    """Refuse schemas that differ, work the source owes and originals this deployment cannot
    hold; then copy those originals' objects here, before the rows that name them, so no
    reader finds a row whose object is not in this deployment's bucket. How many."""
    problems = move_pg.check_columns({n: source[n] for n in names}, target)
    if problems:
        raise MoveRefused(
            "the Postgres schemas differ (" + "; ".join(problems[:5]) + "): run the same "
            "release on both, upgrading the older first"
        )
    if left := await owed(src, orgs):
        raise MoveRefused(owed_text(left))
    located = await _located(src, orgs)
    if refused := absorb_objects.refusal(
        len(located), map(absorb_objects.root_of, located), relocation
    ):
        raise MoveRefused(refused)
    for uri in located:
        assert relocation is not None
        await asyncio.to_thread(relocation.copy, uri)
    return len(located)


async def _mismatched(
    there: tuple[Any, dict[str, PgTable]],
    here: tuple[Any, dict[str, PgTable]],
    orgs: list[str],
    rewritten: Mapping[str, set[str]],
    bots: Sequence[str],
) -> list[str]:
    """Each carried table whose rows of the orgs differ between the sides, by count and
    row-hash sum over the columns the copy keeps (`rewritten`: table -> those it does not)."""
    (src, source), (dst, target) = there, here
    out = []
    for name, skip in rewritten.items():
        want = await _tally(src, source[name], orgs, skip, bots)
        got = await _tally(dst, target[name], orgs, skip, bots)
        if want != got:
            out.append(f"{name} (source {want[0]} rows, here {got[0]})")
    return out


def owed_text(left: Mapping[str, int]) -> str:
    return (
        "the source holds work for these orgs it has not finished: "
        + ", ".join(f"{n:,} {what}" for what, n in sorted(left.items()))
        + ". Start its workers alone, with no web process taking requests, until "
        "`loom instance absorb` (a dry run) shows none, then stop them and run again"
    )
