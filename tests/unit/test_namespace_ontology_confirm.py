"""namespace.confirm_ontology: an admin's confirmation that a possibly stale entry still
matches its code re-baselines each stale ref at what the follow last checked, under the
repositories' refs leases, once every change was read; it is refused, with nothing
written and the leases released at once, for an entry not accepted, a stale ref the
caller cannot read, a Missing ref, a change at a commit not read and an erasure under
way; a held lease answers 503 after its wait, and a repeat confirms nothing."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import context as auth_ctx
from server.core.errors import (
    BackendUnavailableError,
    ErasureRunningError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.api.models_ontology_confirm import NamespaceConfirmOntologyInput
from server.identity.app import code_refs, vocabulary
from server.identity.app import namespace_ontology as onto
from server.identity.app import namespace_ontology_confirm as confirm
from server.identity.app.ontology_refs import lease_name
from server.identity.store.ontology_refs import ref_row
from tests.unit.ontology_refs_fake import CNS, NS, ORG, RID, Entries, Leases, RefsTable, row
from tests.unit.test_ontology_refs_follow import ACCOUNT, _baselined, _followed, _Repo
from tests.unit.test_ontology_refs_follow import repo as repo  # the fixture

A = f"{RID}:models/customer.py#Customer"
B = f"{RID}:models/plan.py"
HIDDEN = "bbbbbbbbbb"
SHA, SHA2 = "3f2a9c1e0b7d" + "0" * 28, "9b1c22e04a7f" + "1" * 28
LEASE = lease_name(ORG, CNS)


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> RefsTable:
    return RefsTable(monkeypatch)


@pytest.fixture
def entries(monkeypatch: pytest.MonkeyPatch) -> Entries:
    found = Entries(monkeypatch)
    found.put([A, B])
    return found


@pytest.fixture
def leases(monkeypatch: pytest.MonkeyPatch) -> Leases:
    return Leases(monkeypatch)


@pytest.fixture
def erased(monkeypatch: pytest.MonkeyPatch) -> set[str]:
    reached: set[str] = set()

    async def refuse_erased(org: str, cns: str, what: str) -> None:
        if cns in reached:
            raise ErasureRunningError(f"{org}/{cns} is being erased; send {what} after that")

    monkeypatch.setattr(confirm.erasing, "refuse_erased", refuse_erased)
    return reached


@pytest.fixture(autouse=True)
def caller(monkeypatch: pytest.MonkeyPatch) -> None:
    """An admin who reads RID (acme/billing) and not HIDDEN (acme/secret)."""
    monkeypatch.setattr(auth_ctx, "current_auth", lambda: SimpleNamespace(subject="a@x"))
    monkeypatch.setattr(
        onto,
        "repositories_by_id",
        lambda _org: {
            RID: SimpleNamespace(name="acme/billing"),
            HIDDEN: SimpleNamespace(name="acme/secret"),
        },
    )

    async def readable(_org: str, ids: Any) -> frozenset[str]:
        return frozenset(i for i in ids if i == RID)

    monkeypatch.setattr(code_refs, "readable_repo_ids", readable)


def _changed(declared: str = A, commit: str = SHA, **fields: Any) -> Any:
    flagged: dict[str, Any] = {
        "state": "changed",
        "shown_state": "changed",
        "change_kind": "signature",
        "last_change_commit": commit,
        "checked_commit": commit,
        "sig_hash": "s0",
        "checked_sig_hash": "s1",
        "doc_blind_hash": "d0",
        "checked_doc_blind_hash": "d1",
        "own_hash": "o0",
        "checked_own_hash": "o1",
        "members_sig_hash": "m0",
        "checked_members_sig_hash": "m1",
        "body_hash": "b0",
        "checked_hash": "b1",
        "baseline_commit": "c" * 40,
        "baseline_signature": "def save(self)",
        "checked_signature": "def save(self, force)",
        "members_before": ["a"],
        "members_now": ["b"],
        "covered": 1,
    }
    return row(declared, **(flagged | fields))


def _confirm(*seen: str, note: str = "") -> Any:
    return confirm.handle_namespace_confirm_ontology(
        NamespaceConfirmOntologyInput(
            org=ORG,
            namespace=NS,
            kind="entity_type",
            name="customer",
            seen_commits=list(seen or [SHA[:12]]),
            note=note,
        )
    )


async def test_a_confirmation_re_baselines_each_stale_ref_at_its_checked_prints(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str]
) -> None:
    stale = _changed()
    table.put(stale, row(B))
    out = await _confirm(SHA[:12], "a" * 7, note="still the paying account")
    assert (out.confirmed, out.commits, out.cleared) == (True, [SHA], 1)
    written = [r for r in table.inserted if r["version"] > 1]
    assert len(written) == 1
    [w] = written
    assert w["version"] > stale["version"] and w["confirmed_at"] == w["state_since"]
    expected = ref_row(
        stale,
        sig_hash="s1",
        doc_blind_hash="d1",
        own_hash="o1",
        members_sig_hash="m1",
        body_hash="b1",
        anchored_path=stale["path"],
        anchored_name=stale["qualified_name"],
        anchored_commit=SHA,
        anchored_hash="b1",
        baseline_commit=SHA,
        baseline_path=stale["path"],
        baseline_name=stale["qualified_name"],
        former=[],
        state="fresh",
        changed_since="",
        change_kind="",
        shown_state="current",
        state_since=w["state_since"],
        last_change_commit="",
        baseline_signature="def save(self, force)",
        members_before=[],
        members_now=[],
        confirmed_by="a@x",
        confirmed_at=w["confirmed_at"],
        confirmed_note="still the paying account",
        covered=0,
    )
    assert {k: v for k, v in w.items() if k != "version"} == {
        k: v for k, v in expected.items() if k != "version"
    }
    assert [(r.ref, r.state, r.confirmed_by) for r in out.refs] == [
        ("acme/billing:models/customer.py#Customer", "current", "a@x"),
        ("acme/billing:models/plan.py", "current", ""),
    ]
    assert (leases.taken, leases.released, leases.expired) == ([LEASE], [LEASE], [])
    assert leases.waits == [confirm.LEASE_WAIT_S]
    # A repeat finds nothing stale: no lease, no write.
    moved = vocabulary.generation(ORG, NS)
    again = await _confirm()
    assert (again.confirmed, again.commits, again.cleared) == (False, [], 0)
    assert leases.taken == [LEASE] and vocabulary.generation(ORG, NS) == moved


async def test_a_confirmation_that_writes_moves_the_namespaces_vocabulary_generation(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str]
) -> None:
    """Fails when this process keeps serving the stale marker of a ref an admin just
    confirmed, until the cache's TTL."""
    table.put(_changed(), row(B))
    before = vocabulary.generation(ORG, NS)
    await _confirm()
    assert vocabulary.generation(ORG, NS) != before


async def test_a_confirmed_member_rename_stays_confirmed(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str], repo: _Repo
) -> None:
    # Fails when a confirmation keeps the members print it was flagged against: the class
    # would read changed again at the next edit of any member.
    c0 = repo.commit({"a.py": ACCOUNT})
    row = await _baselined(table, c0, "a.py", "Account", kind="class", def_kind="container")
    entries.put([row["declared"]])
    renamed = ACCOUNT.replace("def close(", "def close_account(")
    c1 = repo.commit({"a.py": renamed})
    flagged, _ = await _followed(table, c0, c1)
    assert (flagged["shown_state"], flagged["change_kind"]) == ("changed", "members")
    out = await _confirm(c1[:12])
    assert (out.confirmed, out.commits) == (True, [c1])
    edited = renamed.replace("return True", "return 1")
    c2 = repo.commit({"a.py": edited})
    quiet, result = await _followed(table, c1, c2)
    assert (quiet["shown_state"], quiet["confirmed_by"], result.flagged) == ("current", "a@x", 0)
    # a second member rename reads changed again, its members before as confirmed
    c3 = repo.commit({"a.py": edited.replace("def open(", "def open_account(")})
    again, _ = await _followed(table, c2, c3)
    assert (again["shown_state"], again["change_kind"], again["last_change_commit"]) == (
        "changed",
        "members",
        c3,
    )
    assert "def close_account(self):" in again["members_before"]
    assert "def close(self):" not in again["members_before"]
    assert "def open_account(self, owner):" in again["members_now"]


async def test_an_entry_that_is_not_accepted_is_refused(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str]
) -> None:
    entries.put([A], status="pending")
    with pytest.raises(ValidationError) as refused:
        await _confirm()
    assert refused.value.extra == {"reason": "ontology_not_accepted"}
    assert refused.value.message == (
        "Not confirmed: entity type customer is not an accepted term; only an accepted term "
        "is checked against its code."
    )
    assert leases.taken == []


async def test_a_change_not_read_is_refused_and_named(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str]
) -> None:
    table.put(_changed(), _changed(B, SHA2))
    with pytest.raises(PreconditionFailedError) as refused:
        await _confirm(SHA[:12])
    assert refused.value.extra == {
        "current_sha256": "",
        "reason": "ontology_changed_since_seen",
        "unseen": [{"ref": "acme/billing:models/plan.py", "commit": SHA2}],
    }
    assert refused.value.message == (
        "Not confirmed: acme/billing:models/plan.py changed at 9b1c22e04a7f, which is not "
        "among the commits you read; read the change and confirm again."
    )
    assert all(r["version"] == 1 for r in table.inserted)
    # released at once: the next confirm does not wait out the TTL
    assert (leases.released, leases.expired) == ([LEASE], [])
    done = await _confirm(SHA2[:7], SHA)
    assert (done.cleared, done.commits) == (2, sorted([SHA, SHA2]))


async def test_a_missing_ref_is_refused_with_its_remedy(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str]
) -> None:
    table.put(_changed(B, state="missing", shown_state="missing"))
    with pytest.raises(PreconditionFailedError) as refused:
        await _confirm()
    assert refused.value.extra == {
        "current_sha256": "",
        "reason": "ontology_ref_missing",
        "ref": "acme/billing:models/plan.py",
    }
    assert refused.value.message == (
        "Not confirmed: code ref acme/billing:models/plan.py of customer is Missing; remove or "
        "replace it first: edit it in Structure, or run `loom ontology set customer --kind "
        "entity_type --remove-code-ref acme/billing:models/plan.py --namespace eng`."
    )


async def test_a_stale_ref_the_caller_cannot_read_is_refused(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str]
) -> None:
    hidden = f"{HIDDEN}:secret.py#S"
    entries.put([A, hidden])
    table.put(_changed(), _changed(hidden, code_namespace="code-secret"))
    with pytest.raises(PreconditionFailedError) as refused:
        await _confirm()
    assert refused.value.extra == {"current_sha256": "", "reason": "ontology_ref_unreadable"}
    assert "acme/secret" not in refused.value.message
    assert sorted(leases.taken) == sorted([LEASE, lease_name(ORG, "code-secret")])


async def test_an_unread_registry_or_grant_refuses_to_try_again_not_as_unreadable(
    table: RefsTable,
    entries: Entries,
    leases: Leases,
    erased: set[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The admin may read the repository: a failed read is the server's, retried, never
    the 409 that tells them to find another admin."""
    from server.auth import fail_closed
    from server.code.domain.index.repos import RegistryUnread
    from server.core import request_work

    table.put(_changed())

    async def grant_unread(_org: str, _ids: Any) -> frozenset[str]:
        fail_closed.note_answered_unverified()
        return frozenset()

    def registry_unread(_org: str) -> Any:
        raise RegistryUnread("not read yet")

    for target, name, failed in (
        (code_refs, "readable_repo_ids", grant_unread),
        (onto, "repositories_by_id", registry_unread),
    ):
        with monkeypatch.context() as patched:
            patched.setattr(target, name, failed)
            with (
                request_work.bind(request_work.begin()),
                pytest.raises(BackendUnavailableError) as refused,
            ):
                await _confirm()
        assert (refused.value.status_code, refused.value.extra["reason"]) == (
            503,
            "ref_access_unread",
        )
        assert refused.value.message == (
            "Not confirmed: whether you can read the repository of a changed code ref of "
            "customer could not be checked; try again."
        )
    assert all(r["version"] == 1 for r in table.inserted)
    assert (leases.released, leases.expired) == ([LEASE, LEASE], [])


async def test_a_row_of_a_ref_no_longer_stored_is_not_confirmed(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str]
) -> None:
    entries.put([B])
    table.put(_changed())
    out = await _confirm()
    assert (out.confirmed, out.cleared, leases.taken) == (False, 0, [])


async def test_a_held_lease_answers_busy_after_its_wait(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str]
) -> None:
    table.put(_changed())
    leases.busy.add(LEASE)
    with pytest.raises(OverloadedError) as busy:
        await _confirm()
    assert busy.value.extra == {
        "reason": "repository_busy",
        "retry_after_s": 10,
        "repo": "acme/billing",
    }
    assert busy.value.message == (
        "Not confirmed: a check of acme/billing is running; try again in 10 seconds."
    )
    assert all(r["version"] == 1 for r in table.inserted)


async def test_an_erasure_under_way_refuses_with_nothing_written(
    table: RefsTable, entries: Entries, leases: Leases, erased: set[str]
) -> None:
    table.put(_changed())
    erased.add(CNS)
    with pytest.raises(ErasureRunningError):
        await _confirm()
    assert all(r["version"] == 1 for r in table.inserted)
    assert (leases.released, leases.expired) == ([LEASE], [])


async def test_a_failed_insert_leaves_the_leases_to_expire(
    table: RefsTable,
    entries: Entries,
    leases: Leases,
    erased: set[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table.put(_changed())

    async def failed(_rows: Any, **_: Any) -> None:
        raise ConnectionError("cut")

    monkeypatch.setattr(confirm.refs_store, "insert", failed)
    with pytest.raises(ConnectionError):
        await _confirm()
    assert leases.expired == [LEASE]


def test_the_audit_subject_records_no_note_text() -> None:
    input = NamespaceConfirmOntologyInput(
        org=ORG,
        namespace=NS,
        kind="entity_type",
        name="customer",
        seen_commits=[SHA[:12]],
        note="secret reason",
    )
    subject = confirm.confirm_audit_subject(input, {"commits": [SHA], "cleared": 1})
    assert subject == {
        "kind": "entity_type",
        "name": "customer",
        "seen_commits": [SHA[:12]],
        "commits": [SHA],
        "cleared": 1,
        "note_sha256": "16de7f8e21edd3b4847d1d75f1e10b09280f1757f0cf93a477faab9c6ee0ba10",
        "note_chars": len("secret reason"),
    }
    assert "secret reason" not in str(subject)


def test_the_confirm_is_an_admin_op_hidden_from_mcp() -> None:
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.operations.toolsets import _MCP_HIDDEN_OPS

    op = OPERATIONS_BY_NAME["namespace.confirm_ontology"]
    assert (op.required_role.name, op.audit, op.idempotent) == ("ADMIN", True, True)
    assert "namespace.confirm_ontology" in _MCP_HIDDEN_OPS
