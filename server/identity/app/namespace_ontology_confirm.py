"""namespace.confirm_ontology: an admin records that a possibly stale vocabulary entry
still matches its code (docs/architecture/team-vocabulary.md#confirm).

The entry's stale refs (renamed, changed) are re-baselined at what the follow last
checked, provided the admin read every change: each stale ref's newest change commit
must be among the commits they send. The checks and the write run under the refs
leases of the repositories the entry's rows live in, on rows read under them, so the
follow pass cannot move a row between the read and the write.
"""

from __future__ import annotations

import shlex
from collections.abc import Sequence
from datetime import datetime
from hashlib import sha256
from typing import Any, Final

from server.code.app.index import erasing
from server.core import leases
from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now_ms
from server.core.errors import (
    BackendUnavailableError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.api.models_ontology_confirm import (
    NamespaceConfirmOntologyInput,
    NamespaceConfirmOntologyOutput,
)
from server.identity.app import vocabulary
from server.identity.app.namespace_ontology import (
    KIND_WORD,
    RefView,
    ref_states,
    ref_view,
    stale_rows,
)
from server.identity.app.ontology_refs import lease_name, writer_leases
from server.identity.domain.code_refs import shown_ref, split_stored
from server.identity.store import ontology as ontology_store
from server.identity.store import ontology_refs as refs_store
from server.identity.store.ontology_refs import RefRow, ref_row

# not settings: a follow slice holds a repository at most REPO_SLICE_S (20 s) and then
# leaves it free for a few seconds, and a waiting writer polls at most every 2 s, so a
# confirm rarely waits; one retry after a busy answer covers a whole slice
LEASE_WAIT_S: Final = 10.0
BUSY_RETRY_S: Final = 10

_TEXT: Final = {
    "ontology_not_accepted": (
        "Not confirmed: {kind_word} {name} is not an accepted term; only an accepted term "
        "is checked against its code."
    ),
    "ontology_ref_unreadable": (
        "Not confirmed: a changed code ref of {name} is in a repository you cannot read; an "
        "admin who can read it confirms it."
    ),
    "ref_access_unread": (
        "Not confirmed: whether you can read the repository of a changed code ref of {name} "
        "could not be checked; try again."
    ),
    "ontology_ref_missing": (
        "Not confirmed: code ref {ref} of {name} is Missing; remove or replace it first: "
        "edit it in Structure, or run `{command}`."
    ),
    "ontology_changed_since_seen": (
        "Not confirmed: {ref} changed at {commit}, which is not among the commits you read; "
        "read the change and confirm again."
    ),
    "repository_busy": "Not confirmed: a check of {repo} is running; try again in 10 seconds.",
}


async def handle_namespace_confirm_ontology(
    input: NamespaceConfirmOntologyInput,
) -> NamespaceConfirmOntologyOutput:
    from server.auth.context import current_auth

    auth = current_auth()
    actor = auth.subject if auth is not None and auth.subject else ""
    org, ns = input.org, input.namespace
    entry = await _accepted(input)
    with sequential_reads():
        first = await refs_store.for_entry(org, ns, input.kind, input.name)
    view = await ref_view(org, [r["declared"] for r in first], admin=True)
    if not stale_rows(entry, first):  # nothing to confirm: no lease, no write
        return _answer(input, entry, first, view, [])
    # A row's code namespace never changes (its repository is fixed), so the leases of
    # the rows read first are those of every row the write may touch.
    leased = {r["code_namespace"] for r in first}
    try:
        async with writer_leases(
            (lease_name(org, cns) for cns in leased), wait_s=LEASE_WAIT_S
        ) as held:
            for cns in sorted(leased):
                # its rows are being deleted with the repository's index
                await erasing.refuse_erased(org, cns, "the confirmation")
            entry = await _accepted(input)
            with sequential_reads():
                rows = await refs_store.for_entry(org, ns, input.kind, input.name)
            # a row of another repository is newer than the first read (a restore, a new
            # ref): the admin did not read it, and this call holds no lease for it
            live = [r for r in rows if r["code_namespace"] in leased]
            stale = stale_rows(entry, live)
            _check(input, stale, view)
            at = naive_utc_now_ms()
            confirmed = [_confirmed(r, actor=actor, note=input.note, at=at) for r in stale]
            if confirmed:
                held.sending()
                await refs_store.insert(confirmed)
                vocabulary.forget(org, ns)  # this process's next pack drops the marker
    except leases.LeaseBusy as e:
        raise _busy(e.name, org, first, view) from None
    by_ref = {r["declared"]: r for r in confirmed}
    return _answer(input, entry, [by_ref.get(r["declared"], r) for r in live], view, stale)


async def _accepted(input: NamespaceConfirmOntologyInput) -> dict[str, Any]:
    """The stored entry; 422 when it is not accepted: only an accepted term's refs are
    followed."""
    with sequential_reads():
        entry = await ontology_store.read_entry(input.org, input.namespace, input.kind, input.name)
    if entry is None or entry["status"] != "accepted":
        text = _TEXT["ontology_not_accepted"].format(
            kind_word=KIND_WORD[input.kind], name=input.name
        )
        raise ValidationError(text, reason="ontology_not_accepted")
    return entry


def _check(input: NamespaceConfirmOntologyInput, stale: Sequence[RefRow], view: RefView) -> None:
    """409 when a stale ref is in a repository the caller cannot read, is Missing (no
    confirmation brings removed code back), or changed at a commit the caller did not
    read; 503 instead of the first when the registry or a grant could not be read, since
    the caller may read it. A seen commit that matches no stale ref is ignored: the follow
    may have settled the change since it was read."""
    if any(view.repository(r["repo_id"]) is None for r in stale):
        if view.unread:
            text = _TEXT["ref_access_unread"].format(name=input.name)
            raise BackendUnavailableError(text, reason="ref_access_unread")
        text = _TEXT["ontology_ref_unreadable"].format(name=input.name)
        raise PreconditionFailedError(text, reason="ontology_ref_unreadable")
    shown = {r["declared"]: _shown(r, view) for r in stale}
    for r in stale:
        if r["shown_state"] == "missing":
            ref = shown[r["declared"]]
            command = shlex.join(
                ["loom", "ontology", "set", input.name, "--kind", input.kind]
                + ["--remove-code-ref", ref, "--namespace", input.namespace]
            )
            text = _TEXT["ontology_ref_missing"].format(ref=ref, name=input.name, command=command)
            raise PreconditionFailedError(text, reason="ontology_ref_missing", ref=ref)
    unseen = [
        {"ref": shown[r["declared"]], "commit": r["last_change_commit"]}
        for r in stale
        if not any(r["last_change_commit"].startswith(seen) for seen in input.seen_commits)
    ]
    if unseen:
        first = unseen[0]
        text = _TEXT["ontology_changed_since_seen"].format(
            ref=first["ref"], commit=first["commit"][:12]
        )
        raise PreconditionFailedError(text, reason="ontology_changed_since_seen", unseen=unseen)


def _shown(r: RefRow, view: RefView) -> str:
    """The display form of a readable row's declared ref."""
    repo_id, path, symbol = split_stored(r["declared"])
    return shown_ref(view.repository(repo_id) or repo_id, path, symbol)


def _confirmed(r: RefRow, *, actor: str, note: str, at: datetime) -> RefRow:
    """A stale row re-baselined at what the follow last checked: every print it compares
    (the members print among them, or a container confirmed after a member's rename
    would read changed at the next edit of any member), its place and signature, with
    the member lists emptied so the next members change lists them against this
    baseline. `covered` 0 makes the next catch-up check it again from its checked commit,
    so a change that raced the confirmation is found."""
    return ref_row(
        r,
        sig_hash=r["checked_sig_hash"],
        doc_blind_hash=r["checked_doc_blind_hash"],
        own_hash=r["checked_own_hash"],
        members_sig_hash=r["checked_members_sig_hash"],
        body_hash=r["checked_hash"],
        anchored_path=r["path"],
        anchored_name=r["qualified_name"],
        anchored_commit=r["checked_commit"],
        anchored_hash=r["checked_hash"],
        baseline_commit=r["checked_commit"],
        baseline_path=r["path"],
        baseline_name=r["qualified_name"],
        former=[],
        state="fresh",
        changed_since="",
        change_kind="",
        shown_state="current",
        state_since=at,
        last_change_commit="",
        baseline_signature=r["checked_signature"],
        members_before=[],
        members_now=[],
        confirmed_by=actor,
        confirmed_at=at,
        confirmed_note=note,
        covered=0,
    )


def _busy(lease: str, org: str, rows: Sequence[RefRow], view: RefView) -> OverloadedError:
    """503 naming the repository whose lease a follow slice holds, in the message and as
    `repo`, when the caller reads it."""
    cns = lease.removeprefix(lease_name(org, ""))
    names = (view.repository(r["repo_id"]) for r in rows if r["code_namespace"] == cns)
    repo = next((n for n in names if n), None)
    return OverloadedError(
        _TEXT["repository_busy"].format(repo=repo or "a repository this term refers to"),
        reason="repository_busy",
        retry_after_s=BUSY_RETRY_S,
        **({"repo": repo} if repo else {}),
    )


def _answer(
    input: NamespaceConfirmOntologyInput,
    entry: dict[str, Any],
    live: Sequence[RefRow],
    view: RefView,
    stale: Sequence[RefRow],
) -> NamespaceConfirmOntologyOutput:
    return NamespaceConfirmOntologyOutput(
        confirmed=bool(stale),
        kind=input.kind,
        name=input.name,
        commits=sorted({r["last_change_commit"] for r in stale}),
        cleared=len(stale),
        refs=ref_states(entry, live, view),
    )


def confirm_audit_subject(
    input: NamespaceConfirmOntologyInput, response: dict[str, Any]
) -> dict[str, Any]:
    """What a confirmation's audit row records, never the note: the entry, the commits sent
    and covered, the refs cleared, and the note's hash and length."""
    return {
        "kind": input.kind,
        "name": input.name,
        "seen_commits": list(input.seen_commits),
        "commits": list(response.get("commits") or []),
        "cleared": int(response.get("cleared") or 0),
        "note_sha256": sha256(input.note.encode()).hexdigest(),
        "note_chars": len(input.note),
    }
