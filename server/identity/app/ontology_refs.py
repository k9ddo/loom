"""The rows of `loom.ontology_code_refs` made to match the entries' stored code refs
(docs/architecture/team-vocabulary.md#writers-and-the-refs-lease).

Every write to the table is made under the repository's refs lease (`lease_name`) by a
writer that read the rows under it: the follow pass, a register, a confirm, the hourly
reconcile and the erasure step. A register whose lease is held leaves an owed item per
repository instead of waiting (`defer_entry`); the follow slice that holds the lease
settles it before it releases it (`settle_owed_entries`).
"""

from __future__ import annotations

import json
import logging
import math
import time
import uuid
from collections import defaultdict
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Final

from server.code.app import memory_links as code
from server.code.app.index import erasing
from server.code.app.repo_scope import repositories_by_id, retired_code_namespace
from server.code.domain.index.repos import registry_unread, repo_for_namespace
from server.core import governance_journal, leases, org_registry
from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now_ms
from server.identity.app.code_refs import ResolvedRef, resolve_stored
from server.identity.domain.code_refs import ref_key, split_stored
from server.identity.domain.ontology_refs import FILE_REF_PRINT
from server.identity.store import ontology as ontology_store
from server.identity.store import ontology_refs as store
from server.identity.store.ontology_refs import RefRow, ref_row, revived, tombstones
from server.observability import degradations, metrics

log = logging.getLogger(__name__)

# the loom.code_index_state namespace of the refs' cursors and owed items
CURSOR_NS: Final = "ontology_code_refs"
# owed items: owed/{org}/{cns}/{uuid}, one per register that found a lease held
OWED_PREFIX: Final = "owed/"
# the reconcile pass's cursor: JSON [org, namespace] of the first namespace a pass that ran
# out of time did not reach, where the next pass starts; '' once a pass reached them all
RECONCILE_START: Final = "reconcile/start"
# not settings: a writer's lease is renewed while held, so its TTL is only the takeover
# wait once its holder died; its block is a read and an insert
WRITER_LEASE_TTL_S: Final = 30
# the most a register waits for a repository's lease before it leaves owed items: a
# waiting writer polls at most every 2 s (leases._POLL_MAX_S)
REGISTER_LEASE_WAIT_S: Final = 2.0
# the erasure step's wait: longer than one follow slice
PURGE_LEASE_WAIT_S: Final = 60.0
# what the rows the reconcile pass inserts are written as: no register named them
REFS_WORKER_ACTOR: Final = "worker:ontology-code-refs"


def lease_name(org: str, cns: str) -> str:
    """The refs lease of a repository's trunk code namespace."""
    return f"ontology-refs:{org}:{cns}"


class WriterLeases:
    """The leases a writer's block holds, told when the block sends its first insert."""

    def __init__(self) -> None:
        self.sent = False

    def sending(self) -> None:
        """Called right before each insert the block sends."""
        self.sent = True


@asynccontextmanager
async def writer_leases(names: Iterable[str], *, wait_s: float) -> AsyncIterator[WriterLeases]:
    """Hold every lease of `names` (in sorted order, so two writers never wait on each
    other in a cycle) for a register, a confirm or the erasure step. LeaseBusy when one
    stays held past `wait_s`, the ones already taken released. On any exit each lease is
    released at once, a cancellation included, except when the block raises after it
    called `sending()`: an insert that was sent may still land, so the leases are left to
    expire and no other writer starts before it has landed or stopped
    (`leases.cluster_leases` lets them expire on any exception, which would hold a
    repository for the TTL after a refusal or a cancelled register)."""
    state = WriterLeases()
    async with AsyncExitStack() as stack:
        held = [
            await stack.enter_async_context(
                leases.cluster_lease(name, ttl_s=WRITER_LEASE_TTL_S, wait_s=wait_s)
            )
            for name in sorted(set(names))
        ]
        try:
            yield state
        except BaseException:
            if state.sent:
                for lease in held:
                    lease.let_expire()
            raise


def pending_row(
    r: ResolvedRef, *, org: str, namespace: str, kind: str, name: str, actor: str
) -> RefRow:
    """The row of a ref no pass has checked yet: anchored where it was resolved, its
    baseline owed (`fingerprint_version` '') and taken by the next follow slice."""
    at = naive_utc_now_ms()
    file = "" if r.qualified_name else FILE_REF_PRINT
    return ref_row(
        org=org,
        code_namespace=r.code_namespace,
        path=r.path,
        qualified_name=r.qualified_name,
        namespace=namespace,
        kind=kind,
        name=name,
        ref_key=ref_key(r.stored),
        declared=r.stored,
        repo_id=r.repo_id,
        actor=actor,
        symbol_kind=r.symbol_kind,
        def_kind=r.def_kind,
        body_hash=file,
        checked_hash=file,
        state="pending",
        shown_state="pending",
        anchored_commit=r.head,
        anchored_path=r.path,
        anchored_name=r.qualified_name,
        baseline_signature=r.signature,
        checked_signature=r.signature,
        checked_at=at,
        state_since=at,
    )


def trunks_of(org: str, refs: Iterable[str]) -> dict[str, str]:
    """stored ref -> the trunk code namespace of its configured repository; a ref whose
    repository is not configured here is left out. RegistryUnread propagates."""
    by_id = repositories_by_id(org)
    out: dict[str, str] = {}
    for ref in refs:
        if (repo := by_id.get(split_stored(ref)[0])) is not None:
            out[ref] = repo.code_namespace
    return out


async def _entry_writes(
    org: str,
    namespace: str,
    kind: str,
    name: str,
    cns: str,
    *,
    status: str,
    stored: Sequence[str],
    live: Sequence[RefRow],
    kept: Sequence[RefRow],
    trunks: Mapping[str, str],
    resolved: Mapping[str, ResolvedRef],
    actor: str,
) -> list[RefRow]:
    """What makes one entry's rows in `cns` equal its stored refs there. An entry not
    accepted keeps no live row: each is tombstoned as it was, kept for a restore while
    the entry still stores its ref. An accepted entry's stored ref with no live row gets
    its kept row back unchanged, else a pending row. A live row whose ref is no longer
    stored is tombstoned, and a kept row whose ref is no longer stored loses its keep, so
    a ref declared again later starts from a new baseline."""
    at = naive_utc_now_ms()
    accepted, held = status == "accepted", set(stored)
    writes: list[RefRow] = []
    for r in live:
        if not accepted or r["declared"] not in held:
            writes += tombstones([r], at, keep=r["declared"] in held)
    writes += [ref_row(k, kept_for_restore=0) for k in kept if k["declared"] not in held]
    if not accepted:
        return writes
    have = {r["declared"] for r in live}
    restorable = {k["declared"]: k for k in sorted(kept, key=lambda k: k["version"])}
    for ref in stored:
        if ref in have or trunks.get(ref) != cns:
            continue
        if (k := restorable.get(ref)) is not None:
            writes += revived([k])
            continue
        found = resolved.get(ref) or await resolve_stored(org, ref)
        if found is not None and found.code_namespace == cns:
            writes.append(
                pending_row(found, org=org, namespace=namespace, kind=kind, name=name, actor=actor)
            )
    return writes


async def reconcile_entry(
    org: str,
    namespace: str,
    kind: str,
    name: str,
    cns: str,
    *,
    resolved: Sequence[ResolvedRef] = (),
    actor: str,
    held: WriterLeases | None = None,
) -> int:
    """Make the entry's rows in `cns` equal the refs it stores now, under the lease of
    `cns`, which the caller holds (a register, or the follow pass for an owed item). The
    entry and its rows are read again under the lease, so the rows follow the refs stored
    last, which may be another register's. A ref the caller resolved is inserted from its
    answer, any other through `resolve_stored`. Writes nothing while an unfinished
    erasure reaches `cns`. The rows written."""
    if await erasing.being_erased(org, cns):
        return 0
    with sequential_reads():
        entry = await ontology_store.read_entry(org, namespace, kind, name)
        live = [r for r in await store.for_entry(org, namespace, kind, name) if _in(r, cns)]
        kept = [
            r for r in await store.for_entry(org, namespace, kind, name, kept=True) if _in(r, cns)
        ]
    status = str(entry["status"]) if entry else ""
    stored = list(entry["code_refs"]) if entry else []
    writes = await _entry_writes(
        org,
        namespace,
        kind,
        name,
        cns,
        status=status,
        stored=stored,
        live=live,
        kept=kept,
        trunks=trunks_of(org, stored),
        resolved={r.stored: r for r in resolved if not r.kept},
        actor=actor,
    )
    if writes:
        if held is not None:
            held.sending()
        await store.insert(writes)
    return len(writes)


def _in(r: RefRow, cns: str) -> bool:
    return r["code_namespace"] == cns


async def write_entry_rows(
    org: str,
    namespace: str,
    kind: str,
    name: str,
    *,
    resolved: Sequence[ResolvedRef],
    actor: str,
    affected: Iterable[str],
) -> None:
    """A register's rows: `reconcile_entry` for each code namespace of `affected` under
    their leases, each re-reading the entry it reconciles. When a lease stays held past
    `REGISTER_LEASE_WAIT_S`, or the lease store cannot answer, one owed item per affected
    code namespace instead, since the leases are taken all or none; so is a write that
    failed. Never raises for a busy lease: the entry is saved, and its rows follow it."""
    cnss = sorted(set(affected))
    if not cnss:
        return
    try:
        async with writer_leases(
            (lease_name(org, c) for c in cnss), wait_s=REGISTER_LEASE_WAIT_S
        ) as held:
            for cns in cnss:
                await reconcile_entry(
                    org, namespace, kind, name, cns, resolved=resolved, actor=actor, held=held
                )
    except (leases.LeaseBusy, leases.LeaseUnavailable):
        await defer_entry(org, namespace, kind, name, cnss, actor=actor)
    except Exception as e:  # noqa: BLE001 — the entry is saved: its rows follow it from an owed item
        log.warning(
            "ontology refs: rows of %s/%s %s/%s not written (%s); left owed",
            org,
            namespace,
            kind,
            name,
            type(e).__name__,
        )
        await defer_entry(org, namespace, kind, name, cnss, actor=actor)


async def defer_entry(
    org: str, namespace: str, kind: str, name: str, cnss: Sequence[str], *, actor: str
) -> None:
    """One owed item per code namespace, each under a key of its own, so two registers
    never overwrite each other's. Never raises: an item that cannot be written is noted
    (`identity/ontology_refs_deferred`), and the hourly reconcile writes the rows."""
    item = {"namespace": namespace, "kind": kind, "name": name, "actor": actor}
    values = {
        f"{OWED_PREFIX}{org}/{cns}/{uuid.uuid4().hex}": json.dumps(
            {"org": org, "code_namespace": cns, **item}
        )
        for cns in cnss
    }
    try:
        await code.write_worker_cursors(values, namespace=CURSOR_NS)
    except Exception as e:  # noqa: BLE001 — a register never fails for its rows; the reconcile writes them
        degradations.partial("identity", "ontology_refs_deferred", e)
        metrics.record_ontology_refs_owed("failed")
        log.warning("ontology refs: owed item of %s/%s not written: %s", org, name, e)
        return
    metrics.record_ontology_refs_owed("written")


async def _owed(prefix: str) -> dict[str, dict[str, str]]:
    """key -> item of every owed item whose key starts with `prefix`."""
    items = await code.worker_cursors(prefix, namespace=CURSOR_NS)
    return {key: json.loads(raw) for key, raw in items.items()}


async def settle_owed_entries(org: str, cns: str, *, until: float = math.inf) -> int:
    """Reconcile the entries registers left owed in `cns`, under the repository's lease
    the follow pass holds: each entry once, however many items name it, and the items of
    the entries done deleted. No entry is taken once `until` (time.monotonic()) has
    passed; an entry that fails, or that `until` left, stays owed. The entries done."""
    by_entry: dict[tuple[str, str, str], list[str]] = defaultdict(list)
    actors: dict[tuple[str, str, str], str] = {}
    for key, item in (await _owed(f"{OWED_PREFIX}{org}/{cns}/")).items():
        # a code namespace whose name extends this one's shares the prefix
        if item.get("code_namespace") != cns:
            continue
        entry = (item["namespace"], item["kind"], item["name"])
        by_entry[entry].append(key)
        actors[entry] = item.get("actor") or REFS_WORKER_ACTOR
    done: list[str] = []
    settled = 0
    for entry, keys in by_entry.items():
        if time.monotonic() >= until:
            break
        try:
            await reconcile_entry(org, *entry, cns, actor=actors[entry])
        except Exception as e:  # noqa: BLE001 — one entry's failure leaves its item for the next slice
            log.warning("ontology refs: owed %s/%s/%s not settled: %s", org, cns, entry[2], e)
            continue
        done += keys
        settled += 1
    await code.delete_worker_cursors(done, namespace=CURSOR_NS)
    metrics.record_ontology_refs_owed("settled", settled)
    return settled


async def owed_code_namespaces() -> set[tuple[str, str]]:
    """(org, code namespace) of every owed item: one prefix read, so a repository whose
    first ref a busy register deferred is followed though it holds no row yet."""
    return {(i["org"], i["code_namespace"]) for i in (await _owed(OWED_PREFIX)).values()}


@asynccontextmanager
async def purge_leases(org: str, cnss: Sequence[str]) -> AsyncIterator[list[str]]:
    """The erasure step's leases: the code namespaces of `cnss` that hold rows
    (tombstones included) or owed items, with their refs leases held, waiting up to
    `PURGE_LEASE_WAIT_S` (LeaseBusy raises, and the saga runs the step again). The step
    deletes their rows inside the block, then calls `forget_owed`. A delete that failed
    may still land, so a block that raises leaves the leases to expire."""
    owed = {c for o, c in await owed_code_namespaces() if o == org}
    holding = sorted(set(await store.code_namespaces_among(org, cnss)) | (owed & set(cnss)))
    if not holding:
        yield []
        return
    async with writer_leases(
        (lease_name(org, c) for c in holding), wait_s=PURGE_LEASE_WAIT_S
    ) as held:
        held.sending()
        yield holding


async def forget_owed(org: str, cnss: Sequence[str]) -> int:
    """Delete every owed item of `cnss`: the erasure step, and the reconcile pass for a
    retired code namespace. The items deleted."""
    wanted = set(cnss)
    keys = [
        key
        for key, item in (await _owed(f"{OWED_PREFIX}{org}/")).items()
        if item.get("code_namespace") in wanted
    ]
    await code.delete_worker_cursors(keys, namespace=CURSOR_NS)
    return len(keys)


@dataclass
class RefsReconcileResult:
    namespaces: int = 0
    inserted: int = 0
    tombstoned: int = 0
    # code namespaces whose persisted retirement left rows or owed items to delete
    retired_repositories: int = 0
    busy: int = 0  # code namespaces whose lease was held: left to the next run
    errors: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        counts = {k: v for k, v in vars(self).items() if isinstance(v, int)}
        return counts | {"errors": len(self.errors)}


async def reconcile(result: RefsReconcileResult, *, until: float) -> None:
    """The hourly backstop: the rows of every namespace with vocabulary refs made to match
    its entries' stored refs (a register that died between its two inserts, an owed item
    that could not be written, entries stored before this build, a register an older
    build served), and the rows and owed items of a code namespace whose retirement is
    persisted deleted. A code namespace merely absent from this replica's configuration
    is left as it is: its rows are hidden from readers and kept. Nothing while the
    registry is unread; a busy lease is left to the next run, and so are the namespaces
    `until` left, which the next run takes first (`RECONCILE_START`)."""
    if registry_unread():
        return
    refused = await org_registry.work_refused()
    if refused is None:
        return
    try:
        await _retired(result, refused)
    except Exception as e:  # noqa: BLE001 — a failed retirement sweep never stops the namespace reconcile
        log.warning("ontology refs reconcile: the retirement sweep failed: %s", type(e).__name__)
        result.errors.append(f"retired repositories: {type(e).__name__}")
    namespaces = sorted(
        set(await ontology_store.vocabulary_namespaces()) | set(await store.held_namespaces())
    )
    saved = await code.named_worker_cursors([RECONCILE_START], namespace=CURSOR_NS)
    start = saved.get(RECONCILE_START, "")
    first = tuple(json.loads(start)) if start else ("", "")
    # a pass starts where the last one ran out of time, so a namespace past one pass's
    # reach is reached by the next
    order = [k for k in namespaces if k >= first] + [k for k in namespaces if k < first]
    cut = ""
    for org, ns in order:
        if time.monotonic() >= until:
            cut = json.dumps([org, ns])
            break
        if not org_registry.takes_work(org, refused):
            continue
        try:
            await _reconcile_namespace(org, ns, result)
        except Exception as e:  # noqa: BLE001 — one namespace's failure never stops the pass
            log.warning("ontology refs reconcile: %s/%s failed: %s", org, ns, type(e).__name__)
            result.errors.append(f"{org}/{ns}: {type(e).__name__}")
    if cut != start:
        await code.write_worker_cursors({RECONCILE_START: cut}, namespace=CURSOR_NS)


async def _retired(result: RefsReconcileResult, refused: list[str]) -> None:
    """Delete the rows and owed items of each listed code namespace whose retirement the
    registry holds, under its lease, after one forced registry read (a retirement another
    replica wrote). An unread registry deletes nothing."""
    from server.code.app.index.repo_registry import refresh_db_repos

    listed = set(await store.code_namespaces(live=False)) | await owed_code_namespaces()
    unconfigured = sorted(
        (o, c)
        for o, c in listed
        if org_registry.takes_work(o, refused) and not repo_for_namespace(o, c)
    )
    if not unconfigured:
        return
    await refresh_db_repos(force=True)
    for org, cns in unconfigured:
        if not retired_code_namespace(org, cns):
            continue
        try:
            async with leases.cluster_lease(
                lease_name(org, cns), ttl_s=WRITER_LEASE_TTL_S, wait_s=0
            ):
                if await erasing.being_erased(org, cns):
                    continue
                # `code.repo.remove` or `code.repo.remove_all` recorded the removal before
                # it wrote the retirement.
                with governance_journal.journalled_by("code.repo.remove"):
                    await store.delete_code_namespace(org, cns)
                    await forget_owed(org, [cns])
        except (leases.LeaseBusy, leases.LeaseUnavailable):
            result.busy += 1
            continue
        result.retired_repositories += 1


async def _reconcile_namespace(org: str, ns: str, result: RefsReconcileResult) -> None:
    """One namespace's rows, a configured code namespace at a time under its lease: those
    its stored refs, its live rows and its kept rows are in. A kept row of a ref no longer
    stored may be the only row of its code namespace (an earlier build's register left
    it), and it loses its keep there."""
    with sequential_reads():
        stored = await ontology_store.stored_refs(org, ns)
        rows = await store.for_namespace(org, ns)
        kept = await store.for_namespace(org, ns, kept=True)
    refs = [ref for _, held in stored.values() for ref in held]
    trunks = trunks_of(org, refs)
    cnss = set(trunks.values()) | {r["code_namespace"] for r in [*rows, *kept]}
    result.namespaces += 1
    for cns in sorted(c for c in cnss if repo_for_namespace(org, c)):
        try:
            async with leases.cluster_lease(
                lease_name(org, cns), ttl_s=WRITER_LEASE_TTL_S, wait_s=0
            ):
                if await erasing.being_erased(org, cns):
                    continue
                await _reconcile_code_namespace(org, ns, cns, result)
        except (leases.LeaseBusy, leases.LeaseUnavailable):
            result.busy += 1


async def _reconcile_code_namespace(
    org: str, ns: str, cns: str, result: RefsReconcileResult
) -> None:
    """Under the lease of `cns`: the namespace's stored refs and rows there read again,
    and every entry's rows made to match, in one insert."""
    with sequential_reads():
        stored = await ontology_store.stored_refs(org, ns)
        live = await store.for_namespace(org, ns, code_namespace=cns)
        kept = await store.for_namespace(org, ns, code_namespace=cns, kept=True)
    trunks = trunks_of(org, [ref for _, held in stored.values() for ref in held])
    by_entry: dict[tuple[str, str], tuple[list[RefRow], list[RefRow]]] = defaultdict(
        lambda: ([], [])
    )
    for r in live:
        by_entry[(r["kind"], r["name"])][0].append(r)
    for r in kept:
        by_entry[(r["kind"], r["name"])][1].append(r)
    for key, (_, held) in stored.items():
        if any(trunks.get(ref) == cns for ref in held):
            by_entry.setdefault(key, ([], []))
    writes: list[RefRow] = []
    for (kind, name), (entry_live, entry_kept) in sorted(by_entry.items()):
        status, held = stored.get((kind, name), ("", ()))
        writes += await _entry_writes(
            org,
            ns,
            kind,
            name,
            cns,
            status=status,
            stored=list(held),
            live=entry_live,
            kept=entry_kept,
            trunks=trunks,
            resolved={},
            actor=REFS_WORKER_ACTOR,
        )
    await store.insert(writes)
    result.inserted += sum(1 for w in writes if w["tombstoned_at"] is None)
    result.tombstoned += sum(1 for w in writes if w["tombstoned_at"] is not None)
