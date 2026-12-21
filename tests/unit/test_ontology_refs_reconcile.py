"""The rows of loom.ontology_code_refs made to match the entries' stored refs: a pending
row per stored ref of an accepted entry, its rows kept for a restore when it leaves
`accepted` and brought back unchanged, a removed ref's row tombstoned, nothing written
while an erasure reaches the code namespace; and the hourly pass, which also deletes the
rows of a repository whose retirement is persisted, and only those."""

from __future__ import annotations

import time
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import ch, governance_journal
from server.identity.app import code_refs
from server.identity.app import ontology_refs as refs
from server.identity.app.code_refs import ResolvedRef
from server.identity.domain.code_refs import ref_key
from server.identity.store import ontology as ontology_store
from server.identity.store import ontology_refs as store
from tests.unit.clock_fake import ManualClock
from tests.unit.ontology_refs_fake import CNS, NS, ORG, RID, T0, Entries, Leases, RefsTable, row

A = f"{RID}:models/customer.py#Customer"
B = f"{RID}:models/account.py#Account"
C = f"{RID}:models/plan.py"
# The store's own delete: the `table` fixture stands a fake in its place.
DELETE_CODE_NAMESPACE = store.delete_code_namespace


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> RefsTable:
    return RefsTable(monkeypatch)


@pytest.fixture
def entries(monkeypatch: pytest.MonkeyPatch) -> Entries:
    return Entries(monkeypatch)


@pytest.fixture
def leases(monkeypatch: pytest.MonkeyPatch) -> Leases:
    return Leases(monkeypatch)


@pytest.fixture
def erased(monkeypatch: pytest.MonkeyPatch) -> set[str]:
    """The code namespaces an unfinished erasure reaches."""
    reached: set[str] = set()

    async def being_erased(_org: str, cns: str) -> bool:
        return cns in reached

    monkeypatch.setattr(refs.erasing, "being_erased", being_erased)
    return reached


@pytest.fixture
def resolved(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """CNS is RID's trunk; each stored ref resolves at head `h1` (a symbol one as a
    method); the refs asked are recorded."""
    asked: list[str] = []
    monkeypatch.setattr(
        refs, "repositories_by_id", lambda _org: {RID: SimpleNamespace(code_namespace=CNS)}
    )

    async def resolve_stored(_org: str, stored: str) -> ResolvedRef:
        asked.append(stored)
        repo_id, _, rest = stored.partition(":")
        path, _, symbol = rest.partition("#")
        return ResolvedRef(
            stored=stored,
            shown=f"acme/billing:{rest}",
            repo_id=repo_id,
            repo_name="acme/billing",
            code_namespace=CNS,
            path=path,
            qualified_name=f"models.customer::{symbol}" if symbol else "",
            symbol_kind="method" if symbol else "",
            def_kind="leaf" if symbol else "file",
            head="h1",
            signature=f"def {symbol}(self)" if symbol else "",
            kept=False,
        )

    monkeypatch.setattr(refs, "resolve_stored", resolve_stored)
    return asked


async def _reconcile(**kw: Any) -> int:
    return await refs.reconcile_entry(ORG, NS, "entity_type", "customer", CNS, actor="a@x", **kw)


async def test_an_accepted_entry_gets_a_pending_row_per_stored_ref(
    table: RefsTable, entries: Entries, erased: set[str], resolved: list[str]
) -> None:
    entries.put([A, C])
    assert await _reconcile() == 2
    by_ref = {r["declared"]: r for r in table.live()}
    symbol = by_ref[A]
    assert symbol["checked_at"] == symbol["state_since"]
    assert {
        k: v for k, v in symbol.items() if k not in ("checked_at", "state_since", "version")
    } == {
        **{
            k: v
            for k, v in store._COLUMNS.items()
            if k not in ("checked_at", "state_since", "version")
        },
        "org": ORG,
        "code_namespace": CNS,
        "path": "models/customer.py",
        "qualified_name": "models.customer::Customer",
        "namespace": NS,
        "kind": "entity_type",
        "name": "customer",
        "ref_key": ref_key(A),
        "declared": A,
        "repo_id": RID,
        "actor": "a@x",
        "symbol_kind": "method",
        "def_kind": "leaf",
        "state": "pending",
        "shown_state": "pending",
        "anchored_commit": "h1",
        "anchored_path": "models/customer.py",
        "anchored_name": "models.customer::Customer",
        "baseline_signature": "def Customer(self)",
        "checked_signature": "def Customer(self)",
    }
    # A file ref's print is constant from the start.
    assert (by_ref[C]["body_hash"], by_ref[C]["checked_hash"]) == ("file", "file")
    # Run again: every stored ref has its row; nothing is written.
    assert await _reconcile() == 0


async def test_undo_of_a_retire_keeps_the_flag(
    table: RefsTable, entries: Entries, erased: set[str], resolved: list[str]
) -> None:
    flagged = row(
        A,
        state="changed",
        shown_state="changed",
        change_kind="signature",
        last_change_commit="c" * 40,
        confirmed_by="b@x",
        confirmed_at=T0,
        confirmed_note="held",
        covered=1,
    )
    table.put(flagged)
    entries.put([A], status="tombstoned")
    assert await _reconcile() == 1
    [kept] = table.final()
    assert (kept["tombstoned_at"] is not None, kept["kept_for_restore"]) == (True, 1)
    assert await table.for_entry(ORG, NS, "entity_type", "customer") == []
    entries.put([A], status="accepted")
    assert await _reconcile() == 1
    [back] = table.live()
    assert back["version"] > kept["version"]
    unchanged = ("version", "tombstoned_at", "kept_for_restore", "covered")
    assert {k: v for k, v in back.items() if k not in unchanged} == {
        k: v for k, v in flagged.items() if k not in unchanged
    }
    # rechecked from its checked commit by the next catch-up
    assert (back["kept_for_restore"], back["covered"]) == (0, 0)
    assert resolved == []  # a kept row comes back as it was, not resolved again


async def test_a_removed_ref_is_tombstoned_and_its_kept_row_loses_its_keep(
    table: RefsTable, entries: Entries, erased: set[str], resolved: list[str]
) -> None:
    at = T0
    table.put(row(A), row(B), *store.tombstones([row(C)], at, keep=True))
    entries.put([A])
    assert await _reconcile() == 2
    assert [r["declared"] for r in table.live()] == [A]
    gone = {r["declared"]: r for r in table.final() if r["tombstoned_at"] is not None}
    assert (gone[B]["kept_for_restore"], gone[C]["kept_for_restore"]) == (0, 0)


async def test_nothing_is_written_while_an_erasure_reaches_the_code_namespace(
    table: RefsTable, entries: Entries, erased: set[str], resolved: list[str]
) -> None:
    entries.put([A])
    erased.add(CNS)
    assert await _reconcile() == 0
    assert table.inserted == []


async def test_a_ref_of_another_or_an_unconfigured_repository_writes_nothing(
    table: RefsTable, entries: Entries, erased: set[str], resolved: list[str]
) -> None:
    entries.put(["bbbbbbbbbb:x.py", A])
    assert await _reconcile() == 1
    assert resolved == [A]


async def test_a_register_resolution_is_used_and_a_kept_one_resolved_again(
    table: RefsTable, entries: Entries, erased: set[str], resolved: list[str]
) -> None:
    entries.put([A, B])
    fresh = ResolvedRef(
        A,
        "s",
        RID,
        "acme/billing",
        CNS,
        "models/customer.py",
        "q::C",
        "class",
        "container",
        "h2",
        "class C",
        False,
    )
    kept = ResolvedRef(
        B, "s", RID, "acme/billing", CNS, "models/account.py", "Account", "", "", "", "", True
    )
    await _reconcile(resolved=[fresh, kept])
    assert resolved == [B]
    by_ref = {r["declared"]: r for r in table.live()}
    assert (by_ref[A]["anchored_commit"], by_ref[A]["def_kind"]) == ("h2", "container")


@pytest.fixture
def plane(
    monkeypatch: pytest.MonkeyPatch, table: RefsTable, entries: Entries, leases: Leases
) -> dict[str, Any]:
    """The reconcile pass's reads: every org takes work, CNS is configured and nothing is
    retired, unless a test says otherwise; `cursors` holds the pass's cursor."""
    state: dict[str, Any] = {
        "configured": {CNS},
        "retired": set(),
        "listed": [],
        "forgot": [],
        "cursors": {},
    }

    async def work_refused() -> list[str]:
        return []

    async def vocabulary_namespaces(**_: Any) -> list[tuple[str, str]]:
        return [(ORG, NS)]

    async def none(**_: Any) -> list[tuple[str, str]]:
        return []

    async def listed(**_: Any) -> list[tuple[str, str]]:
        return state["listed"]

    async def owed() -> set[tuple[str, str]]:
        return set()

    async def forget_owed(org: str, cnss: list[str]) -> int:
        state["forgot"].append((org, list(cnss)))
        return 0

    async def no_refresh(**_: Any) -> list[Any]:
        return []

    async def being_erased(_org: str, _cns: str) -> bool:
        return False

    async def named_cursors(names: list[str], *, namespace: str) -> dict[str, str]:
        assert namespace == refs.CURSOR_NS
        return {n: state["cursors"][n] for n in names if state["cursors"].get(n)}

    async def write_cursors(values: dict[str, str], *, namespace: str) -> None:
        assert namespace == refs.CURSOR_NS
        state["cursors"].update(values)

    from server.code.app.index import repo_registry

    monkeypatch.setattr(refs, "registry_unread", lambda: False)
    monkeypatch.setattr(refs.org_registry, "work_refused", work_refused)
    monkeypatch.setattr(refs.org_registry, "takes_work", lambda _o, _r: True)
    monkeypatch.setattr(ontology_store, "vocabulary_namespaces", vocabulary_namespaces)
    monkeypatch.setattr(store, "held_namespaces", none)
    monkeypatch.setattr(refs.code, "named_worker_cursors", named_cursors)
    monkeypatch.setattr(refs.code, "write_worker_cursors", write_cursors)
    monkeypatch.setattr(store, "code_namespaces", listed)
    monkeypatch.setattr(refs, "owed_code_namespaces", owed)
    monkeypatch.setattr(refs, "forget_owed", forget_owed)
    monkeypatch.setattr(refs, "repo_for_namespace", lambda _o, c: c in state["configured"])
    monkeypatch.setattr(refs, "retired_code_namespace", lambda _o, c: c in state["retired"])
    monkeypatch.setattr(repo_registry, "refresh_db_repos", no_refresh)
    monkeypatch.setattr(refs.erasing, "being_erased", being_erased)
    return state


async def test_the_pass_makes_every_entrys_rows_match_in_one_insert_per_repository(
    plane: dict[str, Any], table: RefsTable, entries: Entries, leases: Leases, resolved: list[str]
) -> None:
    entries.put([A])
    entries.put([B], kind="attribute", name="plan")
    entries.put([C], name="retired", status="tombstoned")
    orphan = row(C, name="gone")  # an entry that stores no ref: an N-1 register's leftover
    table.put(orphan)
    result = refs.RefsReconcileResult()
    await refs.reconcile(result, until=time.monotonic() + 60)
    assert sorted((r["kind"], r["name"]) for r in table.live()) == [
        ("attribute", "plan"),
        ("entity_type", "customer"),
    ]
    assert (result.namespaces, result.inserted, result.tombstoned, result.busy) == (1, 2, 1, 0)
    assert leases.taken == [refs.lease_name(ORG, CNS)]


@pytest.mark.parametrize("held", ["busy", "unavailable"])
async def test_a_busy_or_unanswered_lease_leaves_the_repository_to_the_next_run(
    plane: dict[str, Any],
    table: RefsTable,
    entries: Entries,
    leases: Leases,
    resolved: list[str],
    held: str,
) -> None:
    entries.put([A])
    entries.put([B], name="account")
    getattr(leases, held).add(refs.lease_name(ORG, CNS))
    result = refs.RefsReconcileResult()
    await refs.reconcile(result, until=time.monotonic() + 60)
    # counted busy, not a failed namespace
    assert (result.busy, result.namespaces, result.errors, table.inserted) == (1, 1, [], [])


async def test_a_kept_row_of_a_ref_no_longer_stored_loses_its_keep_where_no_other_row_is(
    plane: dict[str, Any],
    table: RefsTable,
    entries: Entries,
    leases: Leases,
    resolved: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # An earlier build's register removed the ref of a retired entry and left its row kept:
    # the entry stores no ref, and no live row is in the namespace or the code namespace.
    entries.put([], status="tombstoned")
    table.put(*store.tombstones([row(C)], T0, keep=True))

    async def none(**_: Any) -> list[tuple[str, str]]:
        return []

    monkeypatch.setattr(ontology_store, "vocabulary_namespaces", none)
    monkeypatch.setattr(store, "held_namespaces", table.held_namespaces)
    result = refs.RefsReconcileResult()
    await refs.reconcile(result, until=time.monotonic() + 60)
    [gone] = table.final()
    assert (gone["tombstoned_at"], gone["kept_for_restore"]) == (T0, 0)
    assert (result.namespaces, result.tombstoned, leases.taken) == (
        1,
        1,
        [refs.lease_name(ORG, CNS)],
    )
    # a restore of the ref now starts from a new baseline: nothing is kept to revive
    entries.put([C])
    await _reconcile()
    [back] = table.live()
    assert (back["state"], back["fingerprint_version"]) == ("pending", "")


async def test_a_pass_cut_by_its_budget_is_taken_up_where_it_stopped(
    plane: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(refs, "time", SimpleNamespace(monotonic=clock.monotonic))
    names = [(ORG, "a"), (ORG, "b"), (ORG, "c")]

    async def listed(**_: Any) -> list[tuple[str, str]]:
        return names

    reached: list[str] = []

    async def one_second(org: str, ns: str, result: Any) -> None:
        reached.append(ns)
        clock.advance(1.0)

    monkeypatch.setattr(ontology_store, "vocabulary_namespaces", listed)
    monkeypatch.setattr(refs, "_reconcile_namespace", one_second)
    passes = []
    for budget in (1.5, 1.5, 60.0):
        reached.clear()
        await refs.reconcile(refs.RefsReconcileResult(), until=clock.monotonic() + budget)
        passes.append((list(reached), plane["cursors"].get(refs.RECONCILE_START)))
    assert passes == [
        (["a", "b"], f'["{ORG}", "c"]'),
        (["c", "a"], f'["{ORG}", "b"]'),
        (["b", "c", "a"], ""),  # every namespace reached: the next pass starts at the first
    ]


async def test_a_retired_repository_that_holds_only_tombstones_is_emptied(
    plane: dict[str, Any], table: RefsTable, leases: Leases, monkeypatch: pytest.MonkeyPatch
) -> None:
    table.put(*store.tombstones([row(A, code_namespace="code-gone")], T0))
    monkeypatch.setattr(store, "code_namespaces", table.code_namespaces)
    plane["retired"] = {"code-gone"}
    result = refs.RefsReconcileResult()
    await refs._retired(result, [])
    assert (table.final(), result.retired_repositories) == ([], 1)


async def test_only_a_retired_repositorys_rows_are_deleted(
    plane: dict[str, Any], table: RefsTable, entries: Entries, leases: Leases, resolved: list[str]
) -> None:
    table.put(row(A, code_namespace="code-gone"), row(B, code_namespace="code-absent"))
    plane["listed"] = [(ORG, "code-gone"), (ORG, "code-absent")]
    plane["retired"] = {"code-gone"}
    result = refs.RefsReconcileResult()
    await refs._retired(result, [])
    # absent from this replica's configuration but not retired: kept, hidden
    assert [r["code_namespace"] for r in table.final()] == ["code-absent"]
    assert plane["forgot"] == [(ORG, ["code-gone"])]
    assert result.retired_repositories == 1


async def test_a_retired_repositorys_deletes_run_inside_the_removal_that_recorded_it(
    plane: dict[str, Any], leases: Leases, strict_guard: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Both tables hold content, so the guard refuses a delete outside a removal path.
    cursors = "loom.code_index_state"
    monkeypatch.setattr(governance_journal, "_census", frozenset({store.TABLE, cursors}))
    sent: list[tuple[str, bool]] = []

    class Client:  # hands each statement to the guard, as `CHClient.execute` does
        async def execute(self, sql: str, _params: Any = None) -> None:
            governance_journal.observe_statement(sql)
            sent.append((sql.split(" WHERE ")[0], ch.quorum_writes_var.get()))

    async def forget_owed(_org: str, _cnss: list[str]) -> int:
        # Stands in for the owed items' delete: a delete from the cursor table, which
        # the guard refuses unless the pass awaits it inside the path.
        await Client().execute(f"DELETE FROM {cursors} WHERE state_key IN {{keys:Array(String)}}")
        return 1

    monkeypatch.setattr(store, "_default_client", Client)
    monkeypatch.setattr(store, "delete_code_namespace", DELETE_CODE_NAMESPACE)
    monkeypatch.setattr(refs, "forget_owed", forget_owed)
    plane["listed"], plane["retired"] = [(ORG, "code-gone")], {"code-gone"}
    result = refs.RefsReconcileResult()
    await refs._retired(result, [])
    # the store's own statement, then the stand-in, each as a quorum write
    assert sent == [(f"DELETE FROM {store.TABLE}", True), (f"DELETE FROM {cursors}", True)]
    assert result.retired_repositories == 1
    assert governance_journal.scope_tables() == frozenset()  # the path ends with the delete
    assert not ch.quorum_writes_var.get()


async def test_an_unanswered_lease_or_an_erasure_under_it_deletes_nothing(
    plane: dict[str, Any],
    table: RefsTable,
    leases: Leases,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table.put(row(A, code_namespace="code-erasing"), row(B, code_namespace="code-unanswered"))
    plane["listed"] = [(ORG, "code-erasing"), (ORG, "code-unanswered")]
    plane["retired"] = {"code-erasing", "code-unanswered"}
    leases.unavailable.add(refs.lease_name(ORG, "code-unanswered"))
    asked: list[str] = []

    async def being_erased(_org: str, cns: str) -> bool:
        asked.append(cns)
        return cns == "code-erasing"

    monkeypatch.setattr(refs.erasing, "being_erased", being_erased)
    result = refs.RefsReconcileResult()
    await refs._retired(result, [])
    assert len(table.final()) == 2
    assert (result.busy, result.retired_repositories, plane["forgot"]) == (1, 0, [])
    # the erasure is checked once its lease is held, as every other writer checks it
    assert (leases.taken, asked) == ([refs.lease_name(ORG, "code-erasing")], ["code-erasing"])


async def test_a_failed_retirement_sweep_still_reconciles_every_namespace(
    plane: dict[str, Any],
    table: RefsTable,
    entries: Entries,
    leases: Leases,
    resolved: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.app.index import repo_registry

    async def unread(**_: Any) -> list[Any]:
        raise RuntimeError("the registry did not answer")

    monkeypatch.setattr(repo_registry, "refresh_db_repos", unread)
    plane["listed"] = [(ORG, "code-gone")]
    entries.put([A])
    result = refs.RefsReconcileResult()
    await refs.reconcile(result, until=time.monotonic() + 60)
    assert result.errors == ["retired repositories: RuntimeError"]
    assert (result.namespaces, result.inserted) == (1, 1)
    assert [r["declared"] for r in table.live()] == [A]


async def test_nothing_is_deleted_while_the_registry_is_unread(
    plane: dict[str, Any], table: RefsTable, monkeypatch: pytest.MonkeyPatch
) -> None:
    table.put(row(A, code_namespace="code-gone"))
    plane["listed"], plane["retired"] = [(ORG, "code-gone")], {"code-gone"}
    monkeypatch.setattr(refs, "registry_unread", lambda: True)
    await refs.reconcile(refs.RefsReconcileResult(), until=time.monotonic() + 60)
    assert len(table.final()) == 1


def test_the_code_refs_gate_waits_for_the_refs_table(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.identity.domain.vocabulary import CODE_REFS_MIGRATION, VOCABULARY_MIGRATION

    assert CODE_REFS_MIGRATION > VOCABULARY_MIGRATION
    asked: list[int] = []

    async def fleet_at_cached(migration: int) -> bool:
        asked.append(migration)
        return True

    monkeypatch.setattr(code_refs.machines, "fleet_at_cached", fleet_at_cached)
    import asyncio

    assert asyncio.run(code_refs.code_refs_writable())
    assert asked == [CODE_REFS_MIGRATION]
