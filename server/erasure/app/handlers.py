"""Erasure plane handlers — the four `erasure.*` ops. They validate the
request and authorize the caller against its scope, then delegate: the saga
engine (steps, checkpoints, resume, residue census) lives in
`server.erasure.app.saga`; export, status and list read the erasure
store directly.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, cast

import pydantic

from server.auth import authz, machines, pg_service_accounts, sharing
from server.auth import context as auth_context
from server.auth.directory import ClassificationUnavailable, repositories_read_once
from server.auth.fail_closed import note_answered_unverified
from server.auth.jwt import AuthInfo
from server.code.app.groups import listed_members
from server.core import ch, mode_steps, pg
from server.core.ch_params import has_one_of, one_of
from server.core.cursors import decode_bound_cursor, encode_bound_cursor
from server.core.errors import (
    BACKEND_NOT_NOW,
    AuthInsufficientError,
    BackendUnavailableError,
    NamespaceNotFoundError,
    OverloadedError,
    ValidationError,
    unverified_class,
)
from server.core.hashing import valid_unicode
from server.core.listed_names import quoted_name
from server.core.naming import RESERVED_REFUSED, sent_name_refusal
from server.core.principals import COLLECTION_PREFIX, personal_name
from server.erasure.api.erasure import (
    CopyReachedOut,
    ErasureExportInput,
    ErasureExportOutput,
    ErasureExportSection,
    ErasureListInput,
    ErasureListOutput,
    ErasureListRow,
    ErasureRequestInput,
    ErasureRequestOutput,
    ErasureStatus,
    ErasureStatusInput,
    ErasureStatusOutput,
    MemoriesWrittenLeft,
    SourceWithoutReader,
    SpeakerReceiptId,
    SpeakerReceiptMirror,
    WaitingOnHold,
)
from server.erasure.app import hold_waits, speaker_saga
from server.erasure.app.saga import (
    audit_namespace,
    begin_erasure,
    run_erasure_detached,
    run_saga,
    saga_session,
)
from server.erasure.app.saga_steps import folded_spellings
from server.erasure.app.speaker_authz import saga_visible
from server.erasure.domain.failure_reason import caller_audit_subject, shown_reason
from server.erasure.domain.person_hash import person_hash
from server.erasure.domain.receipts import (
    COPIES_REACHED,
    HELD_OUTSIDE,
    REACHED_AT,
    codes_only,
    reached_stamp,
)
from server.erasure.domain.scope_sentences import SCOPE_SENTENCES, UNATTRIBUTED_CLAUSE, View
from server.erasure.domain.scopes import (
    SESSION_ERASURE_MIGRATION,
    SPEAKER_ERASURE_MIGRATION,
    names_ignored_keys,
    names_purge,
    names_reserved,
    only_reserved,
    parse_namespace_list,
    parse_session_scope,
    parse_speaker_scope,
    scope_namespaces,
    shown_scope,
    speaker_summary_of,
)
from server.erasure.store import exports as erasure_exports
from server.erasure.store import ledger as erasure_ledger
from server.erasure.store import writes_left
from server.erasure.store.rows import RequestStatusRow
from server.erasure.store.stamped import may_have_tombstoned
from server.identity.app.policy_gate import gate_row
from server.knowledge.app import removal_requests
from server.knowledge.app.sources_unread import sources_without_reader
from server.memory.app import read_receipts
from server.memory.app.copy_rule_audit import readable_sources, scoped_ledger_row
from server.memory.app.provenance import session_owner, writer_actor
from server.memory.domain.sensitivity import reads_high
from server.observability import audit, degradations
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)


def _scope_for_reader(auth: AuthInfo | None, scope_type: str, scope_value: str) -> str:
    """A saga's scope as its reader gets it: whole to a platform admin, the only reader of
    a mirror's saga; without its mirrors (`shown_scope`) to everyone else; a speaker
    scope as its summary to every reader."""
    if authz.is_platform_admin(auth) and scope_type != "speaker":
        return scope_value
    return shown_scope(scope_type, scope_value)


async def _admin_of_scope_namespace(input: ErasureRequestInput) -> bool:
    """Whether the caller is ADMIN on the one namespace a namespace or session scope names
    (a scoped token's ns_roles entry is its ceiling there); False for another scope."""
    if input.scope_type == "namespace":
        return await authz.row_in_scope(input.org, input.scope_value, Role.ADMIN)
    if input.scope_type == "session":
        namespace = parse_session_scope(input.scope_value).namespace
        return await authz.row_in_scope(input.org, namespace, Role.ADMIN)
    return False


async def _refuse_hidden_namespace(input: ErasureRequestInput, auth: AuthInfo) -> None:
    """An org admin's org-wide view erases a namespace, a session or a namespace list only
    where an org-wide read shows every namespace it names
    (`auth_context.org_wide_read_shows`). One the read hides
    (a restricted namespace it holds no grant and claim for, a repository its reach does
    not cover) refuses the whole request, before any saga, with the 404 `namespace.adopt`
    answers an unknown name with. That 404 names no reason, though an unknown name's
    erasure is admitted, so it tells a hidden name from a missing one. No namespace saga
    is left that its requester cannot read; a session saga's status still asks admin of
    the namespace of anyone but the session's owner. Only the names sent are read, and a
    name refused for sure is refused whatever else could not be read. Otherwise a
    restricted namespace's direct grant or the restricted set that could not be read
    answers a retryable 403 that names no classification, as the gate's own refusal does,
    and the repository registry or a repository's cached grant map that could not be read
    the gate's 503. A user erasure reaches every namespace, and a collection is erased
    though not read."""
    names = scope_namespaces(input.scope_type, input.scope_value)
    gate = authz.CachedGate(auth, input.org)
    unverified = False
    # A store that could not be read: raised once no name is refused for sure, and after
    # the retryable 403 of a name left undecided.
    outage: ClassificationUnavailable | BackendUnavailableError | None = None
    with repositories_read_once(names):
        for ns in names:
            try:
                shown = await auth_context.org_wide_read_shows(gate, ns)
            except (ClassificationUnavailable, BackendUnavailableError) as e:
                outage = e
                continue
            if shown is None:
                unverified = True
            elif not shown:
                raise NamespaceNotFoundError(
                    f"{quoted_name(ns)} is not a namespace of org {quoted_name(input.org)}"
                )
    if unverified:
        note_answered_unverified()
        raise AuthInsufficientError(
            f"cannot erase in {quoted_name(input.org)}: Loom could not tell which namespaces "
            "this caller may read; retry",
            **unverified_class("AUTH_INSUFFICIENT", True),
        )
    if isinstance(outage, ClassificationUnavailable):
        raise BackendUnavailableError(
            "the repository registry could not be read", operation="code_repos"
        ) from outage
    if outage is not None:
        raise outage


async def require_session_rollout() -> None:
    """A `session` scope is written only once every live replica runs the migration that
    knows it: a build before it refuses the scope type on every ledger read (rolling-upgrade
    rule 3). Until then a retryable 503."""
    if not await machines.fleet_at(ch.get_client(), SESSION_ERASURE_MIGRATION):
        raise OverloadedError(
            "not every replica erases a session yet; retry once the rollout is done",
            retry_after_s=30,
        )


async def require_speaker_rollout() -> None:
    """A `speaker` scope is written only once every live replica runs the migration that
    knows it (rolling-upgrade rule): a build before it reads no speaker scope and would
    rewrite the row without its counts. It also waits for the migration of the read
    receipts' person columns and private store: a build before it would resume the saga
    without `speaker.receipts`, and its census would pass with the receipts left. Until
    then a retryable 503."""
    gate = max(SPEAKER_ERASURE_MIGRATION, read_receipts.MIGRATION_V2)
    await machines.require_fleet(ch.get_client(), gate)


async def require_reference_rollout() -> None:
    """A request's `reference` is stored only once every live replica keeps it: a build
    before the migration would drop it on its next checkpoint of the saga."""
    if not await machines.fleet_at(ch.get_client(), SPEAKER_ERASURE_MIGRATION):
        raise OverloadedError(
            "Not every Loom replica stores an erasure's reference yet; retry in a minute, "
            "or send the request without a reference.",
            retry_after_s=30,
        )


def _require_encodable_names(input: ErasureRequestInput) -> None:
    """Refuse a request whose `session` or `namespace_list` scope spells, inside its own
    JSON, a name holding a lone surrogate: no stored row holds one and no statement can
    bind it, so its saga could not finish. The request is checked, not the scope parsers:
    they also read a stored saga's scope, which stays readable so its saga can end."""
    if input.scope_type == "session":
        session = parse_session_scope(input.scope_value)
        names = [session.namespace, session.session_id]
    elif input.scope_type == "namespace_list":
        names = parse_namespace_list(input.scope_value)
    elif input.scope_type == "speaker":
        scope = parse_speaker_scope(input.scope_value)
        names = [
            *scope.namespaces,
            *scope.emails,
            *scope.slack_user_ids,
            *scope.speaker_names,
            *scope.upstream_ids,
            *scope.mirrors,
        ]
        # Every address the scope names: the saga hashes each one before it writes.
        for by_uri in (scope.selection, scope.titles):
            names += [u for docs in by_uri.values() for u in docs]
        names += [
            x for docs in scope.selection.values() for labels in docs.values() for x in labels
        ]
    else:
        return  # the scope value is the name itself, which the model refuses
    if not all(valid_unicode(name) for name in names):
        raise ValidationError(
            "`scope_value` names a namespace or session id holding a lone surrogate (half "
            "of a UTF-16 pair), which UTF-8 cannot encode",
            field="scope_value",
        )


async def handle_erasure_request(input: ErasureRequestInput) -> ErasureRequestOutput:
    _require_encodable_names(input)
    # Scope-specific authz beyond the wire-level WRITER check: erasure needs
    # admin on the target. namespace and session scopes → ADMIN on the namespace;
    # user_id and namespace_list span namespaces → the org-wide view.
    auth = auth_context.current_auth()
    if input.scope_type == "speaker":
        return await _request_speaker(input, auth)
    # Only a platform admin's token names a mirror or a code store; with auth off nobody does.
    if names_reserved(input.scope_type, input.scope_value) and not authz.is_platform_admin(auth):
        refused = f"{RESERVED_REFUSED}: only a platform admin erases one"
        raise AuthInsufficientError(
            authz.unwielded_note(refused, authz.wielding_admits(auth), auth)
        )
    if auth is not None:
        # A platform admin erases any scope: the role alone decides, reading no gate.
        allowed = authz.is_platform_admin(auth) or await _admin_of_scope_namespace(input)
        if not allowed and authz.org_wide_admin(auth, input.org):
            await _refuse_hidden_namespace(input, auth)
            allowed = True
        if not allowed:
            target = ""
            if input.scope_type in ("namespace", "session"):
                named = scope_namespaces(input.scope_type, input.scope_value)[0]
                target = f"admin on the target {quoted_name(named)}, "
            raise AuthInsufficientError(
                authz.unwielded_note(
                    f"erasure on scope_type={input.scope_type!r} requires {target}an org admin "
                    f"of org {quoted_name(input.org)} signed in itself, or a platform admin; "
                    f"principal {quoted_name(auth.subject)} doesn't have it",
                    authz.wielding_admits(auth),
                    auth,
                )
            )
    if input.scope_type == "session":
        await require_session_rollout()
    if input.reference:
        await require_reference_rollout()
    await hold_waits.require_holds_rollout(input.org, input.scope_type, input.scope_value)

    ignored = _removed_purge(input)
    async with saga_session():
        input, row, erasure_id, now = await begin_erasure(input)
        out = await run_saga(
            input=input,
            row=row,
            erasure_id=erasure_id,
            requested_at=now,
            previously_completed=set(),
        )
    out.ignored_args = ignored
    if input.scope_type == "user_id":
        out.memories_written_left, out.memories_written_left_truncated = await _written_left(
            "erasure.request", input.org, input.scope_value
        )
    if row.get("mirror_marked"):
        return ErasureRequestOutput.model_validate(codes_only(out.model_dump()))
    # Sequential: the saga wrote its hold rows moments ago, perhaps on another replica.
    with ch.sequential_reads():
        held = await _hold_fields(
            "erasure.request", input.org, [(erasure_id, input.scope_type, input.scope_value)]
        )
    if (fields := held.get(erasure_id)) is not None:
        _set_hold_fields(out, fields)
    return out


async def _request_speaker(
    input: ErasureRequestInput, auth: AuthInfo | None
) -> ErasureRequestOutput:
    """A speaker erasure: authorized and checked against its preview before anything is
    written, then registered and run detached (it outlives any call); the answer is the
    saga's id, `in_progress`."""
    # Before prepare, which loses model_fields_set and stores the scope without the keys.
    ignored = [*_removed_purge(input), *names_ignored_keys(input.scope_value)]
    reach = await speaker_saga.authorize(input, auth)
    await require_speaker_rollout()
    # Before the request's read: a failed registration hands back what that read found.
    started_s = int(time.time())
    report = None
    if input.report_id:
        namespaces = parse_speaker_scope(input.scope_value).namespaces
        report = await removal_requests.report_for_erasure(input.org, namespaces, input.report_id)
    input = await speaker_saga.prepare(
        input,
        decisions_reach=reach,
        report=("", "") if report is None else (report["namespace"], report["report_id"]),
    )
    erasure_id = await _run_for_report(input, report, started_s)
    with ch.sequential_reads():
        row = await erasure_ledger.fetch_request_status(erasure_id)
    return ErasureRequestOutput(
        erasure_id=erasure_id,
        status="in_progress",
        steps=[],
        requested_at=row["requested_at"] if row is not None else datetime.now(UTC),
        ignored_args=ignored,
    )


async def _run_for_report(
    input: ErasureRequestInput, report: dict[str, Any] | None, started_s: int
) -> str:
    """Register and start the saga; a removal request it answers is taken for it first,
    under the saga's id, and handed back as it was read after `started_s` when the
    registration fails."""
    if report is None:
        return await run_erasure_detached(input)
    erasure_id = str(uuid.uuid4())
    await removal_requests.take_for_erasure(report, erasure_id)
    try:
        return await run_erasure_detached(input, erasure_id=erasure_id)
    except Exception:
        await removal_requests.release_for_erasure(report, erasure_id, started_s)
        raise


async def speaker_status_as_caller(erasure_id: str) -> ErasureStatusOutput | None:
    """`erasure.status` of a speaker saga as the current caller reads it
    (`_authorize_status_read` decides); None when it is not found, not readable to the
    caller, or no speaker saga. Read with sequential consistency: a removal request
    decides on it right after its own write, while the saga may complete on another
    replica."""
    with ch.sequential_reads():
        out = await handle_erasure_status(ErasureStatusInput(erasure_id=erasure_id))
    return out if out.found and out.scope_type == "speaker" else None


def _removed_purge(input: ErasureRequestInput) -> list[str]:
    """`["purge"]` when the request sent the removed field, or a namespace list's object
    carries it: every erasure deletes, whatever it says."""
    in_list = input.scope_type == "namespace_list" and names_purge(input.scope_value)
    return ["purge"] if "purge" in input.model_fields_set or in_list else []


async def erase_session(
    org: str, namespace: str, session_id: str, *, requester: str
) -> ErasureRequestOutput:
    """The erasure of one session's raw turns, for an op that deletes a session (its
    caller authorized the delete). Refused with a retryable 503 until every replica knows
    the scope (`require_session_rollout`)."""
    input = ErasureRequestInput(
        org=org,
        scope_type="session",
        scope_value=json.dumps({"namespace": namespace, "session_id": session_id}, sort_keys=True),
        requester=requester,
    )
    await require_session_rollout()
    async with saga_session():
        input, row, erasure_id, now = await begin_erasure(input)
        return await run_saga(
            input=input,
            row=row,
            erasure_id=erasure_id,
            requested_at=now,
            previously_completed=set(),
        )


async def erase_namespace(org: str, namespace: str, *, requester: str) -> ErasureRequestOutput:
    """An erasure of one namespace, as a one-name `namespace_list` scope, for an op
    that deletes it with what it holds (`collection.delete`, whose transport checked
    admin on it)."""
    input = ErasureRequestInput(
        org=org,
        scope_type="namespace_list",
        scope_value=json.dumps({"namespaces": [namespace]}),
        requester=requester,
    )
    await hold_waits.require_holds_rollout(org, input.scope_type, input.scope_value)
    async with saga_session():
        input, row, erasure_id, now = await begin_erasure(input)
        out = await run_saga(
            input=input,
            row=row,
            erasure_id=erasure_id,
            requested_at=now,
            previously_completed=set(),
        )
    return (
        ErasureRequestOutput.model_validate(codes_only(out.model_dump()))
        if row.get("mirror_marked")
        else out
    )


def _serialize_row(row: Mapping[str, object]) -> dict[str, object]:
    """Bytes decoded; datetimes, UUIDs and Decimals stay for Pydantic's JSON dump."""
    return {
        k: v.decode("utf-8", errors="replace") if isinstance(v, bytes) else v
        for k, v in row.items()
    }


def _page(rows: list[Any], limit: int) -> tuple[list[dict[str, object]], int, bool]:
    """(serialized rows, count, truncated) of a read that asked for `limit + 1`."""
    truncated = len(rows) > limit
    kept = [_serialize_row(r) for r in rows[:limit]]
    return kept, len(kept), truncated


async def _export_memory(
    org: str,
    scope_type: str,
    scope_value: str,
    *,
    include_tombstoned: bool,
    limit: int,
    shown: erasure_exports.Shown,
) -> tuple[list[dict[str, object]], int, bool]:
    # Under Postgres the authority's heads: ClickHouse may trail it.
    read = erasure_exports.export_memory_heads if pg.enabled() else erasure_exports.export_memory
    rows = await read(
        org,
        scope_type,
        scope_value,
        include_tombstoned=include_tombstoned,
        limit=limit + 1,
        shown=shown,
    )
    return _page(rows, limit)


_MEMORY_SUBJECT = ("memory_key", "memory_id", "version")
# Conversation rows carry no label; their text decides, as for raw evidence.
_CONVERSATION_TEXT = ("content", "reasoning", "metadata")
_CONVERSATION_SUBJECT = ("agent", "thread_id", "msg_id")
_THREAD_TEXT = ("title", "metadata")
_THREAD_SUBJECT = ("agent", "thread_id")


async def _audit_high_rows(
    org: str, rows: list[dict[str, object]], subject: tuple[str, ...] = _MEMORY_SUBJECT
) -> None:
    """The export serves high rows on purpose; each one it serves is audited as a key read is."""
    by_ns: dict[str, list[dict[str, object]]] = {}
    for r in rows:
        if r.get("sensitivity") == "high":
            by_ns.setdefault(str(r["namespace"]), []).append({k: r[k] for k in subject})
    for ns, subjects in by_ns.items():
        await audit.emit_many(
            "memory.sensitive_read",
            org=org,
            namespace=ns,
            actor=writer_actor("-"),
            subjects=subjects,
        )


async def _export_knowledge(
    org: str, scope_type: str, scope_value: str, *, limit: int, shown: erasure_exports.Shown
) -> tuple[list[dict[str, object]], int, bool]:
    """The chunks of the scope's namespaces, or every chunk one user wrote."""
    # person-only: an erasure export returns the stored text whole
    rows = await erasure_exports.export_knowledge(
        org, scope_type, scope_value, limit=limit + 1, shown=shown
    )
    return _page(rows, limit)


def _label_high(rows: list[dict[str, object]], fields: tuple[str, ...]) -> None:
    """Set `sensitivity` to 'high' on each row whose text reads as high, as a
    labelled memory row carries it, so the export audits it the same way."""
    for r in rows:
        r["sensitivity"] = "high" if any(reads_high(str(r[f])) for f in fields) else ""


async def _export_agent_events(
    org: str, scope_type: str, scope_value: str, *, limit: int, shown: erasure_exports.Shown
) -> tuple[list[dict[str, object]], int, bool]:
    rows = await erasure_exports.export_agent_events(
        org, scope_type, scope_value, limit=limit + 1, shown=shown
    )
    return _page(rows, limit)


def _recorded_scope(scope_type: str, scope_value: str) -> str:
    """The scope an export's record keeps: a namespace list as the names the export read,
    `{"namespaces": [...]}`, as a saga's record keeps it. The audit filter reads the names
    with ClickHouse JSON functions, which neither strip a name nor take a repeated key's
    last value as Python does, so the list as sent could name a namespace other than one
    the export read."""
    if scope_type != "namespace_list":
        return scope_value
    return json.dumps({"namespaces": scope_namespaces(scope_type, scope_value)})


async def _export_audit_log(
    org: str, scope_type: str, scope_value: str, *, limit: int, shown: erasure_exports.Shown
) -> tuple[list[dict[str, object]], int, bool]:
    """Audit rows about this subject. A namespace scope filters by tag, each name of a
    list's; user_id scope filters by substring over the JSON `subject` blob (no native
    user_id column) — coarse but adequate for an export."""
    if scope_type != "user_id":
        rows = await erasure_exports.export_audit_namespaces(
            org,
            scope_namespaces(scope_type, scope_value),
            limit=limit + 1,
            shown=shown,
        )
    else:
        rows = await erasure_exports.export_audit_by_subject_substring(
            org, scope_value, limit=limit + 1, shown=shown
        )
    return _page(rows, limit)


async def _as_the_caller_reads(
    org: str, evt_rows: list[dict[str, object]], aud_rows: list[dict[str, object]]
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """The ledger and audit sections as the caller reads them: an erasure failure an
    older build wrote with the driver's text is cut, a copy's source is named only to a
    caller who reads it, with one check per source of both sections, and a repository
    group's members only to one `code.repos` lists them to."""
    events = [(str(r.get("event_type")), str(r.get("subject"))) for r in aud_rows]
    readable = await readable_sources(org, events, op="erasure.export", ledger_rows=evt_rows)
    listed = await listed_members(org, events)
    ledger = [scoped_ledger_row(r, readable) for r in evt_rows]
    audited = [
        {
            **r,
            "subject": caller_audit_subject(
                event, subject, readable_sources=readable, listed_members=listed
            ),
        }
        for r, (event, subject) in zip(aud_rows, events, strict=True)
    ]
    return ledger, audited


async def handle_erasure_export(input: ErasureExportInput) -> ErasureExportOutput:
    now = datetime.now(UTC).replace(tzinfo=None)
    if names_reserved(input.scope_type, input.scope_value):
        raise AuthInsufficientError(f"{RESERVED_REFUSED}: no export names one")

    # The input carries no `namespace`, so the transport bound an org-only check. A
    # namespace export is authorized against the namespace itself (a restricted one needs
    # the two-factor ADMIN check). A user export spans every namespace of the org, and a
    # namespace-list export names several: both need the org-wide view, and read less the
    # restricted namespaces, the repositories its reach does not cover and the collections
    # this caller may not read (an org admin may erase what it may not read).
    auth = auth_context.current_auth()
    hidden: set[str] = set()
    # The collections the export may show; None: every one (no auth, a platform admin).
    readable_collections: list[str] | None = None
    if auth is not None:
        if input.scope_type == "namespace":
            try:
                await authz.check_authorized(
                    auth, Role.ADMIN, org=input.org, namespace=input.scope_value
                )
            except PermissionError as e:
                raise AuthInsufficientError(str(e)) from e
            if input.scope_value == "-":
                # The org's own audit rows hold the erasures that span namespaces, shown as
                # an org-wide read shows them (`erasure_audit.erasure_rows_shown`).
                hidden = set(await auth_context.org_wide_read_hidden(input.org))
                readable_collections = await auth_context.readable_collections(input.org)
        else:
            if not authz.org_wide_admin(auth, input.org):
                raise AuthInsufficientError(
                    authz.unwielded_note(
                        f"erasure.export scope_type={input.scope_type!r} needs an org admin "
                        f"of org {quoted_name(input.org)} signed in itself, or a platform admin",
                        authz.wielding_admits(auth),
                        auth,
                    )
                )
            hidden = set(await auth_context.org_wide_read_hidden(input.org))
            if "*" in hidden:  # the restricted set or the registry is unread: an outage
                raise AuthInsufficientError(
                    f"cannot export {quoted_name(input.org)}: Loom could not tell which "
                    "namespaces this caller may read; retry",
                    **unverified_class("AUTH_INSUFFICIENT", True),
                )
            readable_collections = await auth_context.readable_collections(input.org)
            if readable_collections is not None and input.scope_type == "user_id":
                # The subject's own collection is theirs to have exported.
                personal = personal_name(input.org, "user:" + input.scope_value)
                readable_collections = [*readable_collections, personal]

    # Applied in each read, before its LIMIT: a hidden row never takes the
    # place of one the caller may see.
    shown = erasure_exports.Shown(
        hidden=tuple(sorted(hidden)),
        collections=None
        if readable_collections is None
        else tuple(sorted(set(readable_collections))),
    )
    mem_rows, mem_count, mem_trunc = await _export_memory(
        input.org,
        input.scope_type,
        input.scope_value,
        include_tombstoned=input.include_tombstoned,
        limit=input.section_limit,
        shown=shown,
    )
    know_rows, know_count, know_trunc = await _export_knowledge(
        input.org,
        input.scope_type,
        input.scope_value,
        limit=input.section_limit,
        shown=shown,
    )
    turns, conv_trunc = await erasure_exports.export_conversations(
        input.org,
        input.scope_type,
        input.scope_value,
        include_tombstoned=input.include_tombstoned,
        limit=input.section_limit,
        max_bytes=settings.erasure_export_conversation_max_bytes,
        as_of=now,
        shown=shown,
    )
    # The read is already capped at `section_limit` and says whether it cut rows.
    conv_rows = [_serialize_row(r) for r in turns]
    conv_count = len(conv_rows)
    # Under Postgres the thread heads: ClickHouse holds their projection.
    read_threads = (
        erasure_exports.export_conversation_thread_heads
        if pg.enabled()
        else erasure_exports.export_conversation_threads
    )
    threads = await read_threads(
        input.org,
        input.scope_type,
        input.scope_value,
        include_tombstoned=input.include_tombstoned,
        limit=input.section_limit + 1,
        shown=shown,
    )
    thread_rows, thread_count, thread_trunc = _page(threads, input.section_limit)
    # A turn can be megabytes long, so the check runs off the event loop.
    await asyncio.to_thread(_label_high, conv_rows, _CONVERSATION_TEXT)
    await asyncio.to_thread(_label_high, thread_rows, _THREAD_TEXT)
    evt_rows, evt_count, evt_trunc = await _export_agent_events(
        input.org,
        input.scope_type,
        input.scope_value,
        limit=input.section_limit,
        shown=shown,
    )
    aud_rows, aud_count, aud_trunc = await _export_audit_log(
        input.org,
        input.scope_type,
        input.scope_value,
        limit=input.section_limit,
        shown=shown,
    )
    evt_rows, aud_rows = await _as_the_caller_reads(input.org, evt_rows, aud_rows)
    await _audit_high_rows(input.org, mem_rows)
    await _audit_high_rows(input.org, conv_rows, _CONVERSATION_SUBJECT)
    await _audit_high_rows(input.org, thread_rows, _THREAD_SUBJECT)

    counts = {
        "memory": mem_count,
        "knowledge": know_count,
        "conversations": conv_count,
        "conversation_threads": thread_count,
        "agent_events": evt_count,
        "audit_log": aud_count,
    }
    await audit.emit(
        event_type="erasure.exported",
        org=input.org,
        namespace=audit_namespace(input.scope_type, input.scope_value),
        actor=writer_actor(input.requester) or "-",
        subject={
            "scope_type": input.scope_type,
            "scope_value": _recorded_scope(input.scope_type, input.scope_value),
            "requester": input.requester,
            "counts": counts,
        },
        request_id=str(uuid.uuid4()),
    )

    return ErasureExportOutput(
        exported_at=now,
        org=input.org,
        scope_type=input.scope_type,
        scope_value=input.scope_value,
        requester=input.requester,
        counts=counts,
        memory=ErasureExportSection(rows=mem_rows, count=mem_count, truncated=mem_trunc),
        knowledge=ErasureExportSection(rows=know_rows, count=know_count, truncated=know_trunc),
        conversations=ErasureExportSection(rows=conv_rows, count=conv_count, truncated=conv_trunc),
        conversation_threads=ErasureExportSection(
            rows=thread_rows, count=thread_count, truncated=thread_trunc
        ),
        agent_events=ErasureExportSection(rows=evt_rows, count=evt_count, truncated=evt_trunc),
        audit_log=ErasureExportSection(rows=aud_rows, count=aud_count, truncated=aud_trunc),
    )


async def _reads_unnamed(auth: AuthInfo | None, row_org: str, namespace: str) -> bool | None:
    """Who reads the status of an erasure of a namespace no call may name, one past the
    bound a call may send (`sent_name_refusal`), which the row check opens to nobody:
    every caller with auth off, a platform admin, whose role alone requests that erasure,
    and an org-wide admin of the saga's org from whom an org-wide read does not hide the
    namespace (`auth_context.org_wide_read_shows`, the one name decided as a namespace
    list's status and `erasure.request` decide each of theirs). One it hides from that
    admin is an erasure `erasure.request` refuses. Where a grant or the restricted set
    could not be read the refusal is the server's, as the list's is. None for a namespace
    within the bound."""
    if not sent_name_refusal("namespace", namespace):
        return None
    if auth is None or authz.is_platform_admin(auth):
        return True
    if not authz.org_wide_admin(auth, row_org):
        return False
    shown = await auth_context.org_wide_read_shows(authz.CachedGate(auth, row_org), namespace)
    if shown is None:
        note_answered_unverified()
    return bool(shown)


async def _authorize_status_read(row: RequestStatusRow) -> bool:
    """Whether the current principal may read this saga's status.

    The op is addressed by erasure_id alone — no org in the body for the transport authz to
    scope — so the saga row itself is the authority. Namespace-scoped sagas require the
    token to cover (org, scope_value), grant fallback included. A user_id saga's status
    names the erased user, and its id reaches every memory webhook of the org that takes
    `memory.erased`, so it needs the org-wide view that requesting one needs, held by a
    token of the saga's org. A session saga names a namespace, a session and who deleted
    it: its requester reads it while they may read the namespace, and so does an admin of
    the namespace. A namespace list needs flat membership of the saga's org and no
    namespace it names hidden from an org-wide read by the caller, and without the org-wide
    view (an org-wide admin's, or a `*` claim's that is not delegated) every name one the
    gate admits it to. False on refusal, and on a backend failure in any saga's check, so
    the caller answers found=False exactly as for an unknown id — a 403, 503 or 504 would
    confirm the id exists and name its org. With auth disabled (LOOM_AUTH_REQUIRED=false) a
    namespace or a session saga goes through the same row check, which admits a call with no
    principal and notes the saga's namespace, so that namespace's history rules judge the
    read; any other saga is True, but one whose scope names mirrors and code stores only,
    which only a platform admin's token reads. A namespace or a session saga of a namespace
    past the bound a call may send is read with auth off, by a platform admin, and by an
    org-wide admin from whom an org-wide read does not hide the namespace (`_reads_unnamed`).
    """
    auth = auth_context.current_auth()
    scope_type = str(row["scope_type"])
    if only_reserved(scope_type, str(row["scope_value"])):
        return authz.is_platform_admin(auth)
    row_org = str(row["org"])
    if scope_type in ("namespace", "session"):
        if scope_type == "namespace":
            namespace, role = str(row["scope_value"]), Role.VIEWER
        else:
            namespace = parse_session_scope(str(row["scope_value"])).namespace
            # With no principal the row check admits at either role: the viewer's is asked.
            own = auth is None or str(row["requester"]) == session_owner()
            role = Role.VIEWER if own else Role.ADMIN
        try:
            if (verdict := await _reads_unnamed(auth, row_org, namespace)) is not None:
                return verdict
            # An org admin may erase a collection its grants do not open (a deleted
            # one's documents go no other way), so it sees that erasure's status.
            if (
                scope_type == "namespace"
                and auth is not None
                and sharing.is_collection(namespace)
                and authz.org_wide_admin(auth, row_org)
            ):
                return True
            return await authz.row_in_scope(row_org, namespace, role, files_row=True)
        except (ClassificationUnavailable, *BACKEND_NOT_NOW):  # the registry, SCIM, a grant map
            # Refused as the server's, never a 503 or 504 that would tell the id exists.
            note_answered_unverified()
            return False
    if auth is None:
        return True
    if scope_type == "speaker":
        try:
            namespaces: list[str] | None = sorted(
                parse_speaker_scope(str(row["scope_value"])).namespaces
            )
        except ValueError:
            namespaces = None
        try:
            return await saga_visible(auth, row_org, namespaces)
        except (ClassificationUnavailable, *BACKEND_NOT_NOW):  # a grant map, as below
            # Refused as the server's, never a 503 or 504 that would tell the id exists.
            note_answered_unverified()
            return False
    if scope_type == "user_id":
        return auth.org in ("*", row_org) and authz.org_wide_admin(auth, row_org)
    # A namespace list spans namespaces, and a scoped token's authority is its
    # namespaces — org membership is a flat token's gate, never a scoped one's. One that
    # names a namespace an org-wide read hides from the caller is not its to read, as the
    # list leaves it out: its scope would name the namespace.
    if auth.org not in ("*", row_org) or auth.has_ns_roles():
        return False
    try:
        named = parse_namespace_list(str(row["scope_value"]))
    except ValueError:  # a value no ledger row holds: `begin_erasure` stores the parsed list
        return False
    # Every name is read, as the request reads them: one refused for sure refuses unmarked,
    # and otherwise one that could not be decided marks the refusal the server's.
    gate = authz.CachedGate(auth, row_org)
    member = not (authz.org_wide_admin(auth, row_org) or auth_context.flat_star_claim(auth))
    unverified = False
    for ns in named:
        try:
            shown = await auth_context.org_wide_read_shows(gate, ns)
            if shown and member:
                shown = await gate.admits(ns, Role.VIEWER)
        except (ClassificationUnavailable, *BACKEND_NOT_NOW):  # the registry, a grant map
            shown = None
        if shown is False:
            return False
        unverified |= shown is None
    if unverified:
        note_answered_unverified()
    return not unverified


async def handle_erasure_status(input: ErasureStatusInput) -> ErasureStatusOutput:
    with repositories_read_once():  # its views and hold waits read the registry once
        return await _erasure_status(input)


async def _erasure_status(input: ErasureStatusInput) -> ErasureStatusOutput:
    row = await erasure_ledger.fetch_request_status(input.erasure_id)
    if row is None:
        return ErasureStatusOutput(found=False, erasure_id=input.erasure_id)
    if not await _authorize_status_read(row):
        return ErasureStatusOutput(found=False, erasure_id=input.erasure_id)
    await gate_row("erasure.status")
    auth = auth_context.current_auth()
    out = ErasureStatusOutput(
        found=True,
        erasure_id=str(row["id"]),
        org=row["org"],
        scope_type=row["scope_type"],
        scope_value=_scope_for_reader(auth, str(row["scope_type"]), str(row["scope_value"])),
        requester=row["requester"],
        status=cast("ErasureStatus", row["status"]),
        current_step=int(row["current_step"]),
        requested_at=row["requested_at"],
        completed_at=row["completed_at"],
        # A build from before the upgrade stored the driver's text; it is cut here.
        failure_reason=shown_reason(str(row["failure_reason"] or "")) or None,
        residue_count=int(row.get("residue_count") or 0),
        residue=_parse_counts(row.get("residue")) or {},
        verified_at=row.get("verified_at"),
        census=_parse_counts(row.get("census")),
        storage_clear_at=row.get("storage_clear_at"),
        purge=not may_have_tombstoned(row, completed=row["status"] == "completed"),
        reference=str(row.get("reference") or ""),
    )
    out.copies_reached = _detail_copies(
        out.erasure_id, str(row.get("detail") or ""), row.get("completed_at")
    )
    if str(row["scope_type"]) == "speaker":
        _set_speaker_counts(out, _detail_counts(str(row.get("detail") or "")))
        _set_speaker_receipt(out, row, auth)
    if str(row["scope_type"]) == "user_id":
        out.sources_without_reader, out.sources_without_reader_truncated = await _sources_left(
            str(row["org"])
        )
        out.memories_written_left, out.memories_written_left_truncated = await _written_left(
            "erasure.status", str(row["org"]), str(row["scope_value"])
        )
    # `codes_only` keeps the sources: they are the organization's present collections,
    # name no mirror or code store, and are no part of the receipt.
    if row.get("mirror_marked") and not authz.is_platform_admin(auth):
        return ErasureStatusOutput.model_validate(codes_only(out.model_dump()))
    fields = (
        await _hold_fields(
            "erasure.status",
            str(row["org"]),
            [(out.erasure_id, str(row["scope_type"]), str(row["scope_value"]))],
        )
    ).get(out.erasure_id)
    if fields is not None:
        _set_hold_fields(out, fields)
    return out


async def _hold_fields(
    op: str, org: str, erasures: list[tuple[str, str, str]]
) -> dict[str, hold_waits.HoldFields]:
    """The legal-hold fields of the erasures for the caller; none, noted in `degraded`,
    when they cannot be read: an answer never fails on holds."""
    erasures = [
        e for e in erasures if e[1] in ("user_id", "namespace", "namespace_list", "speaker")
    ]
    if not erasures:
        return {}
    try:
        return await hold_waits.hold_fields(org, erasures)
    except Exception as e:  # noqa: BLE001 — an answer never fails on holds
        log.warning("%s: erasure hold fields unread: %s", op, type(e).__name__)
        degradations.partial(op, "hold_fields_unread", e)
        return {}


def _set_hold_fields(
    out: ErasureRequestOutput | ErasureStatusOutput | ErasureListRow,
    fields: hold_waits.HoldFields,
) -> None:
    out.held_skipped = fields.held_skipped
    out.waiting_on_holds = (
        None
        if fields.waiting_on_holds is None
        else [WaitingOnHold(**w) for w in fields.waiting_on_holds]
    )
    out.holds_partial = fields.holds_partial


async def _sources_left(org: str) -> tuple[list[SourceWithoutReader] | None, bool]:
    """The organization's sources in collections no one reads now, and whether more exist
    than are listed; `(None, False)` when a read failed: never a partial list or "none"."""
    try:
        sources, truncated = await sources_without_reader(org)
    except Exception as e:  # noqa: BLE001 — the status answers without the list
        log.warning("erasure.status: sources without a reader unread (%s)", type(e).__name__)
        degradations.partial("erasure.status", "sources_without_reader_unread")
        return None, False
    listed = [SourceWithoutReader(namespace=ns, name=name, kind=kind) for ns, name, kind in sources]
    return listed, truncated


async def _written_left(
    op: str, org: str, user_id: str
) -> tuple[list[MemoriesWrittenLeft] | None, bool]:
    """The memories the user wrote under their own account, deleted ones included, which a
    user erasure's scope (the rows filed under the user id) does not reach, in the
    namespaces an org-wide read shows the caller, and whether more namespaces hold one than
    are listed. Their writers are the user's spellings and every token the person made,
    directly or below a token of theirs, revoked or expired ones included
    (`writes_left.memories_written_left`). `(None, False)` when a read failed: never a
    partial list or "none"."""
    try:
        shown = erasure_exports.Shown()
        if auth_context.current_auth() is not None:
            hidden = set(await auth_context.org_wide_read_hidden(org))
            if "*" in hidden:
                raise BackendUnavailableError("the namespaces this caller may read are unread")
            collections = await auth_context.readable_collections(org)
            shown = erasure_exports.Shown(
                hidden=tuple(sorted(hidden)),
                collections=None if collections is None else tuple(sorted(set(collections))),
            )
        if pg.enabled():
            await mode_steps.ready(pg_service_accounts.STEP)  # the statement reads its tokens
        counts, truncated = await writes_left.memories_written_left(
            org, user_id, await folded_spellings(org, user_id), shown=shown
        )
    except Exception as e:  # noqa: BLE001 — the answer goes out without the counts
        log.warning(
            "%s: memories written under the user's own account unread (%s)", op, type(e).__name__
        )
        degradations.partial(op, "memories_written_left_unread")
        return None, False
    return [MemoriesWrittenLeft(namespace=ns, memories=n) for ns, n in counts], truncated


_SPEAKER_COUNTS = (
    "documents_rewritten",
    "turns_removed",
    "titles_rewritten",
    "titles_kept",
    "decisions_purged",
    "decisions_outside_scope",
    "found_after_preview",
    "name_only_not_erased",
    "deleted_documents_purged",
    "copies_purged",
    "already_removed",
    "code_rows_stripped",
)


def _detail_counts(detail: str) -> dict[str, int]:
    """The counts a speaker saga's `detail` holds; {} for none."""
    try:
        counts = json.loads(detail).get("counts") if detail else None
    except (ValueError, AttributeError):
        return {}
    return {str(k): int(v) for k, v in counts.items()} if isinstance(counts, dict) else {}


def _detail_copies(
    erasure_id: str, detail: str, completed_at: datetime | None
) -> list[CopyReachedOut] | None:
    """The stores a receipt's `detail` names as reached, each labelled, when the run that
    wrote them ended the saga (their stamp is the row's `completed_at`); None when it names
    none (a receipt written without them, a replayed one with no detail), while the saga
    runs, when another run ended it since (an older build's, which keeps the record as it
    was), and when any entry does not read, never a partial list."""
    try:
        parsed = json.loads(detail) if detail else {}
        entries, stamp = parsed.get(COPIES_REACHED), parsed.get(REACHED_AT)
    except (ValueError, AttributeError):
        return None
    if entries is None or completed_at is None or stamp != reached_stamp(completed_at):
        return None
    try:
        return [CopyReachedOut.of(e) for e in entries]
    except (TypeError, AttributeError, pydantic.ValidationError):
        log.warning("erasure.status: unreadable copies_reached on %s", erasure_id)
        return None


def _set_speaker_receipt(
    out: ErasureStatusOutput, row: Mapping[str, Any], auth: AuthInfo | None
) -> None:
    """A speaker erasure's receipt fields, from its stored scope and its saga's detail: the
    upstream ids matched, the listed documents the request left out, its mirror lines (a
    count for a platform admin only), the source kinds whose upstream keeps an original,
    the copies no erasure reaches, and the fixed words for what it leaves and covers: a
    namespace admin's when the requester's decisions reach was its namespaces, else an
    org-wide admin's, worded for the reader's role (the scope stores no other)."""
    try:
        detail = json.loads(str(row.get("detail") or "")) if row.get("detail") else {}
    except ValueError:
        detail = {}
    detail = detail if isinstance(detail, dict) else {}
    try:
        scope = parse_speaker_scope(str(row["scope_value"]))
    except ValueError:
        scope = None
    chosen = scope.mirrors if scope else {}
    if scope:
        out.left_out = sum(
            not labels for docs in scope.narrowed.values() for labels in docs.values()
        )
    platform = auth is None or authz.is_platform_admin(auth)
    erased = detail.get("mirror_lines") or {}
    out.matched_ids = [SpeakerReceiptId.model_validate(i) for i in detail.get("matched_ids") or ()]
    out.mirror_lines = [
        SpeakerReceiptMirror(
            code=code,
            choice=choice,
            count=int(erased.get(code, 0)) if platform and choice == "include" else None,
        )
        for code, choice in sorted(chosen.items())
    ]
    out.upstream_holders = [str(k) for k in detail.get("upstream_holders") or ()]
    out.held_outside = list(HELD_OUTSIDE)
    out.unattributed = UNATTRIBUTED_CLAUSE
    view: View = (
        "namespace_admin"
        if scope is None or scope.decisions_reach != "org"
        else "platform_admin"
        if platform
        else "org_admin"
    )
    out.scope_sentence = SCOPE_SENTENCES[view]


def _set_speaker_counts(
    out: ErasureStatusOutput | ErasureListRow, counts: Mapping[str, int]
) -> None:
    for key in _SPEAKER_COUNTS:
        if hasattr(out, key):
            setattr(out, key, int(counts.get(key, 0)))


def _parse_counts(raw: str | None) -> dict[str, int] | None:
    """A ledger column of per-table counts; None when it is empty or does not parse."""
    try:
        data = json.loads(raw) if raw else None
    except (TypeError, ValueError):
        return None
    return {str(k): int(v) for k, v in data.items()} if isinstance(data, dict) else None


# The namespaces a speaker or a namespace-list scope names, as the ledger holds both.
_SCOPE_NS = "JSONExtract(scope_value, 'namespaces', 'Array(String)')"
# The most namespaces a caller's speaker-saga admin test reads, 16 grants at a time.
_ADMIN_NAMESPACES_MAX = 2000  # not a setting: bounds the grant checks of one read


async def _admin_namespaces(org: str) -> list[str]:
    """The member namespaces the caller administers, the first _ADMIN_NAMESPACES_MAX."""
    names = (await auth_context.rollup_member_namespaces(org))[:_ADMIN_NAMESPACES_MAX]
    out: list[str] = []
    for i in range(0, len(names), 16):
        part = names[i : i + 16]
        held = await asyncio.gather(*(authz.row_in_scope(org, ns, Role.ADMIN) for ns in part))
        out += [ns for ns, ok in zip(part, held, strict=True) if ok]
    return out


async def _speaker_view(
    auth: AuthInfo, org: str, hidden: list[str], params: dict[str, object]
) -> str:
    """The set form of `speaker_authz.saga_visible`'s view test: no speaker saga naming a
    namespace `hidden` from the caller, or a collection it may not read."""
    named, bound = has_one_of(_SCOPE_NS, hidden, "sp_hidden")
    where = f" AND NOT (scope_type = 'speaker' AND {named})"
    params.update(bound)
    if not authz.is_platform_admin(auth):
        where += (
            f" AND NOT (scope_type = 'speaker' AND arrayExists(n -> startsWith(n, "
            f"{{sp_col_prefix:String}}) AND NOT has({{sp_col_readable:Array(String)}}, n), "
            f"{_SCOPE_NS}))"
        )
        params["sp_col_prefix"] = COLLECTION_PREFIX
        params["sp_col_readable"] = await sharing.readable(auth, org)
    return where


async def _list_scope(org: str) -> tuple[str, dict[str, Any]] | None:
    """The erasure.list rows the caller may see, as (WHERE fragment, params); None = none.

    The org-wide view (every scope type, user_id sagas included) is erasure.request's. Even
    that view leaves out the restricted namespaces the caller holds no grant + claim for
    and the repositories an org admin's reach does not cover
    (`auth_context.org_wide_read_hidden`), session sagas in them and namespace-list sagas
    naming one included. A namespace-wildcard flat token sees every namespace's sagas under
    the same restricted rule; everyone else sees the namespace sagas of the namespaces it
    may read (restricted ones only with the grant).
    Outside the org-wide view a caller sees only its own session sagas
    (`session_owner`), in namespaces it may see. Only a platform admin sees a saga
    whose scope names mirrors and code stores only. A speaker saga is listed exactly when
    `speaker_authz.saga_visible` serves it: to an org-wide admin or an admin of one of its
    namespaces, whose view reaches all of them."""
    auth = auth_context.current_auth()
    if auth is None:
        return erasure_ledger.NOT_ONLY_RESERVED, {}
    me = session_owner()
    admin_view = authz.org_wide_admin(auth, org)
    if admin_view or auth_context.flat_star_claim(auth):
        hidden = await auth_context.org_wide_read_hidden(org)
        if hidden == ["*"]:
            return None
        params: dict[str, object] = {}
        where = "" if authz.is_platform_admin(auth) else erasure_ledger.NOT_ONLY_RESERVED
        if not admin_view:
            # Namespace sagas and the caller's own session sagas, and with the admin role
            # (which every namespace grants such a token) speaker sagas whose scope names
            # namespaces: one that does not parse is an org-wide admin's to read. A
            # collection's erasures show only to whom the collection shows, and to an org
            # admin, who may request them.
            speaker = (
                f" OR (scope_type = 'speaker' AND notEmpty({_SCOPE_NS}))"
                if auth.has_role(Role.ADMIN)
                else ""
            )
            where += (
                " AND (scope_type = 'namespace'"
                f" OR (scope_type = 'session' AND requester = {{me:String}}){speaker})"
                " AND (scope_type != 'namespace'"
                " OR NOT startsWith(scope_value, {col_prefix:String})"
                " OR scope_value IN {col_readable:Array(String)})"
            )
            params["me"] = me
            params["col_prefix"] = COLLECTION_PREFIX
            params["col_readable"] = await sharing.readable(auth, org)
        if hidden:
            # The three terms read the one set of parameters.
            named, bound = one_of("scope_value", hidden, "hidden")
            in_session, _ = one_of("JSONExtractString(scope_value, 'namespace')", hidden, "hidden")
            in_list, _ = has_one_of(_SCOPE_NS, hidden, "hidden")
            where += (
                f" AND NOT ((scope_type = 'namespace' AND {named})"
                f" OR (scope_type = 'session' AND {in_session})"
                f" OR (scope_type = 'namespace_list' AND {in_list}))"
            )
            params.update(bound)
        where += await _speaker_view(auth, org, hidden, params)
        return where, params
    ns_list = await auth_context.rollup_member_namespaces(org)
    if not ns_list:
        return None
    hidden = await auth_context.restricted_namespaces_hidden_from(org)
    params = {"nslist": ns_list, "me": me}
    speaker = ""
    if hidden != ["*"]:
        params["admin_ns"] = admin_ns = await _admin_namespaces(org)
        # A speaker saga is listed as `saga_visible` serves it: through the caller's view,
        # which also leaves out the repositories the gate does not admit it to.
        repositories = await auth_context.repositories_hidden(auth, org) if admin_ns else []
        if repositories != ["*"]:
            hidden = sorted({*hidden, *repositories})
            speaker = (
                f" OR (scope_type = 'speaker' AND hasAny({_SCOPE_NS}, {{admin_ns:Array(String)}}))"
            )
    where = (
        " AND ((scope_type = 'namespace' AND scope_value IN {nslist:Array(String)})"
        " OR (scope_type = 'session' AND requester = {me:String}"
        f" AND JSONExtractString(scope_value, 'namespace') IN {{nslist:Array(String)}}){speaker})"
    )
    if speaker:
        where += await _speaker_view(auth, org, hidden, params)
    return where, params


def _person_where(org: str, email: str, org_admin: bool, params: dict[str, Any]) -> str:
    """The rows of one person's erasures: speaker sagas whose stored scope holds the
    email's hash, and (for an org-wide admin) user sagas of that user id."""
    try:
        params["person"] = person_hash(org, "email", email)
    except ValueError:
        params["person"] = ""
    params["person_email"] = email.strip().lower()
    params["org_admin"] = org_admin
    return (
        " AND ((scope_type = 'speaker' AND has(JSONExtract(scope_value, 'identifiers', 'emails',"
        " 'Array(String)'), {person:String}))"
        " OR (scope_type = 'user_id' AND lowerUTF8(scope_value) = {person_email:String}"
        " AND {org_admin:Bool}))"
    )


async def _administers_any(auth: AuthInfo | None, org: str, params: Mapping[str, Any]) -> bool:
    """Whether the caller is admin anywhere in `org`; `params` are `_list_scope`'s, whose
    admin namespaces are not read twice."""
    if auth is None or authz.org_wide_admin(auth, org):
        return True
    if auth_context.flat_star_claim(auth):
        return auth.has_role(Role.ADMIN)
    if "admin_ns" in params:
        return bool(params["admin_ns"])
    return bool(await _admin_namespaces(org))


def _person_key(input: ErasureListInput) -> str:
    """What binds a list cursor to its `person_email`: the email's hash, '' for none."""
    if not input.person_email:
        return ""
    try:
        return person_hash(input.org, "email", input.person_email)
    except ValueError:
        return "-"  # a blank email lists nothing, and its cursor fits no other list


def _shown_scope_of_row(auth: AuthInfo | None, r: Mapping[str, Any]) -> str:
    if str(r["scope_type"]) == "speaker":
        return speaker_summary_of(
            list(r.get("speaker_namespaces") or []),
            int(r.get("n_emails") or 0),
            int(r.get("n_slack") or 0),
            int(r.get("n_names") or 0),
            int(r.get("n_upstream") or 0),
        )
    return _scope_for_reader(auth, str(r["scope_type"]), str(r["scope_value"]))


async def handle_erasure_list(input: ErasureListInput) -> ErasureListOutput:
    """Audit-shaped roll-up of the org's erasures the caller may see: the
    org-wide view for an org admin, the namespace sagas of the caller's own
    namespaces otherwise."""
    with repositories_read_once():  # its scope, views and hold waits read the registry once
        return await _erasure_list(input)


async def _erasure_list(input: ErasureListInput) -> ErasureListOutput:
    # A person's list binds the email's hash too; a list without one keeps the scope a
    # build before `person_email` issued its cursors under.
    person = _person_key(input)
    cursor_scope = ("erasure.list", input.org, input.status or "", *([person] if person else []))
    after = decode_bound_cursor(input.cursor, cursor_scope) if input.cursor else None
    scope = await _list_scope(input.org)
    if scope is None:
        return ErasureListOutput(rows=[])
    auth = auth_context.current_auth()
    where, params = scope[0], dict(scope[1])
    if input.person_email:
        if not await _administers_any(auth, input.org, params):
            return ErasureListOutput(rows=[])
        org_admin = auth is None or authz.org_wide_admin(auth, input.org)
        where += _person_where(input.org, input.person_email, org_admin, params)
    read = await erasure_ledger.list_requests(
        input.org,
        status=input.status or None,
        limit=input.limit + 1,
        scope_where=where,
        scope_params=params,
        after=after,
    )
    rows = read[: input.limit]
    next_cursor = None
    if len(read) > input.limit:
        next_cursor = encode_bound_cursor(
            cursor_scope, rows[-1]["requested_at"], str(rows[-1]["id"])
        )
    if not authz.is_platform_admin(auth):
        rows = [codes_only(r) if r.get("mirror_marked") else r for r in rows]
    # One read of the page's wait rows; a withheld mirror receipt carries no hold field.
    fields = await _hold_fields(
        "erasure.list",
        input.org,
        [
            (str(r["id"]), str(r["scope_type"]), str(r["scope_value"]))
            for r in rows
            if not (r.get("mirror_marked") and not authz.is_platform_admin(auth))
        ],
    )
    out = ErasureListOutput(
        rows=[
            ErasureListRow(
                erasure_id=str(r["id"]),
                scope_type=str(r["scope_type"]),
                scope_value=_shown_scope_of_row(auth, r),
                requester=str(r["requester"]),
                reference=str(r.get("reference") or ""),
                status=cast("ErasureStatus", r["status"]),
                requested_at=r["requested_at"],
                completed_at=r["completed_at"],
                failure_reason=shown_reason(str(r.get("failure_reason") or "")),
                steps_completed_count=int(r.get("steps_completed_count") or 0),
                reversals_count=int(r.get("reversals_count") or 0),
                residue_count=int(r.get("residue_count") or 0),
                verified_at=r.get("verified_at"),
            )
            for r in rows
        ],
        next_cursor=next_cursor,
        truncated=next_cursor is not None,
    )
    for row_out, r in zip(out.rows, rows, strict=True):
        if row_out.scope_type == "speaker":
            _set_speaker_counts(row_out, dict(r.get("speaker_counts") or {}))
        if (f := fields.get(row_out.erasure_id)) is not None:
            _set_hold_fields(row_out, f)
    return out
