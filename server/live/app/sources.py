"""A namespace admin's registration of a live source: add, rotate, remove and list, and
its spec: set it for approval, and approve it by digest.

An add or a rotate runs the engine's checklist on what it would store before it takes the
namespace's claim, and stores nothing when a check fails, so a failed rotate keeps the
working credential. A re-add merges first: every field the caller left out keeps its
stored value, and a field still unset takes the engine's default. A re-add without the
credential may change what the source reads, never where or as whom it connects, so a
stored credential never reaches a host it was not sent for.

A spec is checked and stored pending under its digest, and the answer says what
approving that digest would change, the outbound hosts it would let the org's live calls
reach among them. An approval takes the digest, never the text: it reads the pending rows
back, refuses them unless they still give the digest, runs the golden check, which vets
every host of the source first, on the target before it takes the namespace's claim, and
then activates the spec, raises the registration's generation and lists its hosts for the
org's live calls. A registration is ready only once every check, the golden one included,
passes.

The handlers name no engine: the engine's adapter (`server.live.app.engines`) says which
fields and credential modes it takes, whether it seals a secret, how it checks a
candidate and how it parses and proves a spec.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections.abc import Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import asdict, replace
from typing import Any, Final, Literal

from server.auth import authz
from server.auth.context import current_auth, principal_of
from server.auth.jwt import AuthInfo
from server.core.datetimes import as_aware_utc, naive_utc_now_ms, utc_now
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    ErasureRunningError,
    NotFoundError,
    ValidationError,
)
from server.core.listed_names import quoted_name, quoted_scope
from server.core.secrets_at_rest import resealed, seal, unseal
from server.live.api.models_sources import (
    RESERVED_NAMES,
    LiveOperationCard,
    LiveSourceAddInput,
    LiveSourceApproveInput,
    LiveSourceCheckInput,
    LiveSourceListInput,
    LiveSourceListOutput,
    LiveSourceRemoveInput,
    LiveSourceRemoveOutput,
    LiveSourceRotateInput,
    LiveSourceRow,
    LiveSourceSetSpecInput,
    LiveSourceSetSpecOutput,
)
from server.live.app import (
    broker,
    cards,
    checklist,
    egress_hosts,
    engines,
    notices,
    registrations,
)
from server.live.app.checklist import Candidate
from server.live.app.engines import EngineAdapter, SpecCheck, SpecParser
from server.live.app.reach import LiveReach
from server.live.domain import cards as card_text
from server.live.domain import checks, schema_text, spec
from server.live.domain.checks import CheckResult
from server.live.domain.model import SYSTEM_ACTOR, Limits, SourceRow, Spec, instant
from server.live.store import sources
from server.live.store import specs as spec_store
from server.live.store.remote_clickhouse import CREDENTIAL_PURPOSE
from server.live.store.specs import ActiveOp
from server.memory.app.provenance import writer_actor
from server.memory.domain.provenance import source_class_for
from server.observability import metrics
from server.operations.base import Role
from server.operations.read_projection import project_rows
from server.settings import settings

log = logging.getLogger(__name__)

# The bound of one checklist run as a whole (an add's, a rotate's, a check's), below the
# ops' `client_timeout_s`, so a client never gives up while the server goes on, and the
# re-check worker sizes its claim from it.
# not a setting: tied to the ops' declared client timeout
CHECKLIST_S: Final = 40.0
# The bound of one approval's golden check, below the approve op's `client_timeout_s`.
# not a setting: tied to the op's declared client timeout
APPROVE_CHECK_S: Final = 60.0
# The refusing findings a spec refusal lists at most.
# not a setting: the refusal's wire size is bounded by it
_FINDINGS_MAX: Final = 20
# The principal a re-check runs as: no caller's reads go through it.
_CHECK_PRINCIPAL: Final = "service"
# The `reason` of every add refusal that asks for the credential.
CREDENTIAL_REQUIRED: Final = "credential_required"
_OTHER_ENGINE = "remove this source first to register another engine under its name"
_CHANGED = "the source changed while it was checked; nothing was stored; send it again"
_CHANGED_UNDER_CHECK = "the source changed while it was checked; nothing was stored; check it again"


def audit_subject(input: Any, response: Mapping[str, Any]) -> dict[str, Any]:
    """What an audit row of a registration change records: never the credential or the
    login. `response` is the answer as the transport dumped it, whose ad hoc switch, as
    the change left it, an add or a rotate records whether the caller sent one or not."""
    out: dict[str, Any] = {"org": input.org, "namespace": input.namespace, "name": input.name}
    for f in ("source_id", "engine", "generation", "check_state"):
        if (value := response.get(f)) is not None:
            out[f] = value
    if (switch := response.get("ad_hoc_sql_stored")) is not None:
        out["ad_hoc_sql"] = switch
    return out


# ---- ad hoc SQL: the deployment's switch, and each source's, stored as the role of the
# act that turned it on, so raising the approval role turns off every switch a lower role
# turned on without rewriting a row


_ORG_ADMIN_ONLY = "Only an org admin may turn on ad hoc SQL for a live source here."


def _required() -> int:
    """The role a source's stored switch must hold to serve: live_sql_approval_role."""
    return int(Role.ORG_ADMIN if settings.live_sql_approval_role == "org_admin" else Role.ADMIN)


def _org_admin(auth: AuthInfo | None, org: str) -> bool:
    # With auth off every caller holds every role.
    return auth is None or authz.org_wide_admin(auth, org)


def _approver(auth: AuthInfo | None, org: str) -> bool:
    """Whether the caller holds live_sql_approval_role; every caller of an add or a rotate
    is an admin."""
    return settings.live_sql_approval_role != "org_admin" or _org_admin(auth, org)


def _ad_hoc_value(auth: AuthInfo | None, org: str, wanted: bool | None, stored: int) -> int:
    """The stored switch after an add that sent `wanted` (None: left out) over `stored`:
    left out keeps it, false turns it off, and true keeps a switch already on at the
    required role, else stores the caller's role. Refused when the caller does not hold
    the approval role."""
    if wanted is None:
        return stored
    if not wanted:
        return 0
    if stored >= _required():
        return stored
    if not _approver(auth, org):
        raise AuthInsufficientError(_ORG_ADMIN_ONLY)
    return int(Role.ORG_ADMIN if _org_admin(auth, org) else Role.ADMIN)


def _ad_hoc_switch(
    auth: AuthInfo | None, org: str, wanted: bool | None, live: SourceRow | None, *, moved: bool
) -> tuple[int, str]:
    """(the stored switch, who turned it on) an add or a rotate writes: a kept switch keeps
    who turned it on, a changed one names the caller, and one off names nobody. A switch
    follows a target that moved only for a caller who holds the approval role, as the
    spec waits for approval there again."""
    stored = live.ad_hoc_sql if live is not None and (not moved or _approver(auth, org)) else 0
    value = _ad_hoc_value(auth, org, wanted, stored)
    if value == stored:
        return value, live.ad_hoc_sql_by if live is not None and value else ""
    return value, writer_actor("explicit") if value else ""


def ad_hoc_allowed(row: SourceRow) -> bool:
    """Whether the source runs ad hoc SQL now: the deployment's switch is on and the
    source's is on at the required role."""
    return settings.live_sql_enabled and row.ad_hoc_sql >= _required()


def ad_hoc_off(auth: AuthInfo | None, org: str) -> Literal["deployment", "role"] | None:
    """Why the caller cannot turn a source's switch on; None when it can."""
    if not settings.live_sql_enabled:
        return "deployment"
    return None if _approver(auth, org) else "role"


def input_of(head: SourceRow, a: EngineAdapter) -> dict[str, Any]:
    """The add fields `head` holds, as a re-add that leaves them out keeps them; none its
    engine refuses."""
    c = checklist.candidate_of(head)
    stored = {
        "credential_mode": head.credential_mode,
        "host": c.host or None,
        "port": c.port or None,
        "secure": c.secure,
        "database": c.database or None,
        "login": c.login or None,
        "replica_hosts": list(c.replica_hosts),
        "objects": list(c.objects),
        "cluster_reads": c.cluster_reads,
        "limits": asdict(c.limits),
        "attested_objects": list(head.attested_objects),
        "value_columns": list(head.value_columns),
        "required_filters": head.required_filters,
        **a.option_fields_of(head.engine_json),
    }
    return {f: v for f, v in stored.items() if f not in a.refused}


def view(
    row: SourceRow, *, admin: bool, operations: Sequence[LiveOperationCard] = ()
) -> LiveSourceRow:
    """The row a caller is shown: whether it serves, whether it runs ad hoc SQL and the
    approved `operations` it is shown for every reader; connection details, checks and the
    ad hoc switch's stored state for a namespace admin only."""
    serving, expires = registrations.serving_state(row, utc_now())
    out: dict[str, Any] = {
        "name": row.source_name,
        "source_id": row.source_id,
        "engine": row.engine,
        "credential_mode": row.credential_mode,
        "generation": row.generation,
        "check_state": row.check_state,
        "serving": serving,
        "checked_at": instant(row.checked_at),
        "check_ok_at": instant(row.check_ok_at),
        "check_expires_at": expires,
        "objects": list(row.objects),
        "cluster_reads": row.cluster_reads,
        "active_spec": row.active_spec,
        "pending_spec": row.pending_spec,
        "operations": list(operations),
        "ad_hoc_sql": ad_hoc_allowed(row),
    }
    if admin:
        a = engines.adapter(row.engine)
        out |= {
            "ad_hoc_sql_stored": row.ad_hoc_sql >= _required(),
            "ad_hoc_sql_off": ad_hoc_off(current_auth(), row.org),
            "checks": json.loads(row.check_items or "[]"),
            "host": row.host,
            "login": row.login,
            "port": row.port,
            "secure": row.secure,
            "database": row.database,
            "replica_hosts": list(row.replica_hosts),
            "limits": asdict(row.limits),
            "attested_objects": list(row.attested_objects),
            "value_columns": list(row.value_columns),
            "required_filters": row.required_filters,
            **(a.option_fields_of(row.engine_json) if a is not None else {}),
        }
    return LiveSourceRow.model_validate(out)


def _adapter(engine: str) -> EngineAdapter:
    a = engines.adapter(engine)
    if a is None:
        raise ValidationError(
            f"this deployment does not serve {engine} sources", reason="engine_unavailable"
        )
    return a


async def _checked(
    a: EngineAdapter, candidate: Candidate, secret: str
) -> tuple[list[CheckResult], str, str]:
    """The adapter's checklist on `candidate` within `CHECKLIST_S`: (results, the target's
    version, the objects' description). A failing check or a run past the bound refuses,
    with nothing stored."""
    try:
        async with asyncio.timeout(CHECKLIST_S):
            results, version, objects_json = await a.checklist(
                candidate, secret, principal=principal_of(current_auth())
            )
    except TimeoutError:
        raise ValidationError(
            f"the checklist did not finish within {CHECKLIST_S:.0f} seconds; nothing was stored",
            reason="check_timeout",
        ) from None
    if any(not r.ok for r in results):
        raise ValidationError(
            checks.refusal_text(results),
            reason="checklist",
            checks=checks.items_of(results, login=candidate.login),
        )
    return results, version, objects_json


def _moved(candidate: Candidate, head: SourceRow) -> bool:
    """Whether `candidate` connects to another target than `head`: another host, port,
    TLS, login or replica hosts."""
    return checklist.target(candidate) != checklist.target(head)


def _kept_golden(head: SourceRow, results: list[CheckResult], *, moved: bool) -> list[CheckResult]:
    """`results` with the head's golden check kept when the target did not move: the
    golden check never ran on another target."""
    if moved:
        return results
    golden = [r for r in checks.results_of(head.check_items) if r.code == "golden"]
    return checks.merge(golden, results)


def _checked_fields(
    results: list[CheckResult], login: str, version: str, *, spec_ready: bool
) -> dict[str, Any]:
    """What a passing checklist writes, stamped with one time."""
    now = naive_utc_now_ms()
    return {
        "check_state": checks.registration_state(results, spec_ready=spec_ready),
        "checked_at": now,
        "check_ok_at": now,
        "check_items": json.dumps(checks.items_of(results, login=login)),
        "server_version": version,
        "updated_at": now,
    }


def _merged(
    input: LiveSourceAddInput, sent: AbstractSet[str], old: SourceRow | None, a: EngineAdapter
) -> LiveSourceAddInput:
    """The add a re-add asks for: the fields it sent over the head's stored ones, then the
    engine's default for a field still unset."""
    merged = {
        **(input_of(old, a) if old is not None else {}),
        **input.model_dump(include=set(sent) - {"engine"}),
        "org": input.org,
        "namespace": input.namespace,
        "name": input.name,
    }
    merged |= {f: v for f, v in a.defaults.items() if merged.get(f) is None}
    return LiveSourceAddInput.model_validate(merged)


def _candidate(
    input: LiveSourceAddInput, a: EngineAdapter, engine: str, *, sent: AbstractSet[str]
) -> Candidate:
    """The candidate a merged add would store, refused before any connection when the
    engine does not take it. `sent`: the fields the caller wrote, before the merge."""
    mode: str = input.credential_mode
    if a.mode_of is not None:
        mode = a.mode_of(input)
        if "credential_mode" in sent and input.credential_mode != mode:
            raise ValidationError(
                f"credential_mode {input.credential_mode} does not match this {engine} "
                "source's options; leave it out"
            )
    if mode not in a.modes:
        raise ValidationError(f"credential_mode {mode} is not a mode of a {engine} source")
    for f in sorted(a.required):
        if getattr(input, f) in (None, "", []):
            raise ValidationError(f"`{f}` is required for a {engine} source")
    for col in input.value_columns or []:
        if col.rsplit(".", 1)[0] not in input.objects:
            raise ValidationError(
                f"value column {col}: its table is not one of objects; send value_columns "
                "without it"
            )
    for obj in input.required_filters or {}:
        if obj not in input.objects:
            raise ValidationError(
                f"required filter on {obj}: the table is not one of objects; send "
                "required_filters without it"
            )
    return Candidate(
        org=input.org,
        engine=engine,
        credential_mode=mode,
        engine_json=a.options(input),
        host=input.host or "",
        port=input.port or 0,
        secure=input.secure,
        database=input.database or "",
        login=input.login or "",
        replica_hosts=tuple(input.replica_hosts),
        objects=tuple(input.objects),
        cluster_reads=input.cluster_reads,
        limits=Limits(**input.limits.model_dump()),
        attested_objects=tuple(input.attested_objects or ()),
    )


def _secret(input: LiveSourceAddInput, old: SourceRow | None, needed: bool, *, moved: bool) -> str:
    """The secret the checklist logs in with: the one sent, or a live head's stored one for
    a re-add to the same target (`moved` False)."""
    if not needed:
        return ""
    if input.credential is not None:
        return input.credential
    if old is None:
        raise ValidationError("credential: required on a first add", reason=CREDENTIAL_REQUIRED)
    if moved:
        raise ValidationError(
            "send the credential again to change where or as whom this source connects",
            reason=CREDENTIAL_REQUIRED,
        )
    stored = unseal(CREDENTIAL_PURPOSE, old.credential_enc)
    if not stored:
        raise ValidationError(
            "the stored credential cannot be opened; send it again", reason=CREDENTIAL_REQUIRED
        )
    return stored


def _added_row(
    c: Candidate,
    merged: LiveSourceAddInput,
    kept: SourceRow | None,
    *,
    sealed: str,
    moved: bool,
    checked: dict[str, Any],
    objects_json: str,
    ad_hoc: tuple[int, str],
) -> dict[str, Any]:
    """The registration row an add writes, but its version: from the candidate and the
    merged input, keeping the live head's identity and approval, with the ad hoc switch
    `ad_hoc` (its value, who turned it on). A moved target's active spec waits for
    approval there again."""
    active = kept.active_spec if kept else ""
    pending = kept.pending_spec if kept else ""
    return {
        "org": c.org,
        "namespace": merged.namespace,
        "source_name": merged.name,
        "deleted": 0,
        "source_id": kept.source_id if kept else str(uuid.uuid4()),
        "engine": c.engine,
        "credential_mode": c.credential_mode,
        "host": c.host,
        "port": c.port,
        "secure": c.secure,
        "database": c.database,
        "login": c.login,
        "credential_enc": sealed,
        "generation": kept.generation + 1 if kept else 0,
        "replica_hosts": list(c.replica_hosts),
        "objects": list(c.objects),
        "objects_json": objects_json,
        "attested_objects": list(merged.attested_objects or []),
        "value_columns": list(merged.value_columns or []),
        "ad_hoc_sql": ad_hoc[0],
        "ad_hoc_sql_by": ad_hoc[1],
        "cluster_reads": c.cluster_reads,
        "required_filters_json": json.dumps(merged.required_filters or {}, sort_keys=True),
        "limits_json": json.dumps(asdict(c.limits), sort_keys=True),
        "engine_json": c.engine_json,
        "active_spec": active,
        "pending_spec": (pending or active) if moved else pending,
        **checked,
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "actor": writer_actor("explicit"),
        "source_class": source_class_for(default="asserted"),
        "created_at": kept.created_at if kept else checked["updated_at"],
    }


async def handle_add(input: LiveSourceAddInput) -> LiveSourceRow:
    started = int(time.time())
    await registrations.require_fleet()
    org, ns, name = input.org, input.namespace, input.name
    if name in RESERVED_NAMES:
        raise ValidationError(f"the name {name} is reserved")
    # Read outside the claim, for the merge and the credential decision; the claim reads
    # the head again and refuses when it moved.
    old = await registrations.row(org, ns, name, fresh=True)
    live = old if old is not None and not old.deleted else None
    sent = input.model_fields_set  # what the caller wrote: the merge fills in the rest
    if live is not None and "engine" in sent and input.engine != live.engine:
        raise ValidationError(_OTHER_ENGINE)
    engine = live.engine if live is not None else input.engine
    a = _adapter(engine)
    if refused := sorted(a.refused & sent):
        raise ValidationError(f"`{refused[0]}` is not an option of a {engine} source")
    merged = _merged(input, sent, live, a)
    candidate = _candidate(merged, a, engine, sent=sent)
    # The switch keeps its own rule: left out, it keeps the stored role, which the merge
    # would read back as a bool; sent as null, it takes its default, off. Refused before
    # any connection.
    wanted = bool(input.ad_hoc_sql) if "ad_hoc_sql" in sent else None
    # The claim below refuses a head other than `live`, so this holds for the head too.
    moved = live is not None and _moved(candidate, live)
    ad_hoc = _ad_hoc_switch(current_auth(), org, wanted, live, moved=moved)
    needed = a.needs_secret(candidate)
    secret = _secret(merged, live, needed, moved=moved)
    results, version, objects_json = await _checked(a, candidate, secret)
    async with registrations.writing(org, ns):
        head = await registrations.row(org, ns, name, fresh=True)
        if (head.version if head else None) != (old.version if old else None):
            raise ValidationError(_CHANGED)
        # None: a first add, or one after a remove, which starts afresh.
        kept = head if head is not None and not head.deleted else None
        if kept is not None and kept.engine != engine:
            raise ValidationError(_OTHER_ENGINE)
        if kept is None and await sources.count_namespace(org, ns) >= (
            settings.live_sources_max_per_namespace
        ):
            raise ValidationError("the namespace has reached live_sources_max_per_namespace")
        await registrations.require_fleet()
        if kept is not None:
            results = _kept_golden(kept, results, moved=moved)
        sealed = ""
        if needed:
            sealed = (
                kept.credential_enc
                if kept is not None and merged.credential is None
                else seal(CREDENTIAL_PURPOSE, secret)
            )
        row = _added_row(
            candidate,
            merged,
            kept,
            sealed=sealed,
            moved=moved,
            checked=_checked_fields(
                results, candidate.login, version, spec_ready=bool(kept and kept.active_spec)
            ),
            objects_json=objects_json,
            ad_hoc=ad_hoc,
        )
        row["version"] = await sources.next_version(org, ns, name)
        await registrations.write(org, ns, started, source=row)
    log.info("live source %s/%s add: %s", ns, name, row["check_state"])
    cards.schedule_refresh(org, ns, name)
    return await _answer(SourceRow.of(row))


async def handle_rotate(input: LiveSourceRotateInput) -> LiveSourceRow:
    started = int(time.time())
    await registrations.require_fleet()
    org, ns, name = input.org, input.namespace, input.name
    old = await _live_head(org, ns, name)
    a = _adapter(old.engine)
    candidate = replace(checklist.candidate_of(old), login=input.login or old.login)
    if not a.needs_secret(candidate):
        raise ValidationError("this source holds no credential")
    # The claim below refuses a head other than `old`, so this holds for the head too.
    moved = _moved(candidate, old)
    ad_hoc_sql, ad_hoc_sql_by = _ad_hoc_switch(current_auth(), org, None, old, moved=moved)
    results, version, objects_json = await _checked(a, candidate, input.credential)
    async with registrations.writing(org, ns):
        head = await registrations.row(org, ns, name, fresh=True)
        if head is None or head.version != old.version:
            raise ValidationError(_CHANGED)
        await registrations.require_fleet()
        results = _kept_golden(head, results, moved=moved)
        row = await registrations.write_next(
            head,
            started,
            login=candidate.login,
            credential_enc=seal(CREDENTIAL_PURPOSE, input.credential),
            generation=head.generation + 1,
            objects_json=objects_json,
            ad_hoc_sql=ad_hoc_sql,
            ad_hoc_sql_by=ad_hoc_sql_by,
            pending_spec=(head.pending_spec or head.active_spec) if moved else head.pending_spec,
            **_checked_fields(results, candidate.login, version, spec_ready=bool(head.active_spec)),
        )
    log.info("live source %s/%s rotate: %s", ns, name, row["check_state"])
    cards.schedule_refresh(org, ns, name)
    return await _answer(SourceRow.of(row))


async def _rechecked(
    a: EngineAdapter, head: SourceRow
) -> tuple[list[CheckResult], str, str] | None:
    """The engine's checklist on the stored registration within `CHECKLIST_S`: (results,
    version, objects' description), or None when the run was cut. A stored credential
    that cannot be opened fails the login with no connection."""
    c = checklist.candidate_of(head)
    secret = ""
    if a.needs_secret(c):
        secret = unseal(CREDENTIAL_PURPOSE, head.credential_enc)
        if not secret:
            return [checks.result("login", False, detail=checks.CREDENTIAL_UNOPENED)], "", ""
    try:
        async with asyncio.timeout(CHECKLIST_S):
            return await a.checklist(c, secret, principal=_CHECK_PRINCIPAL)
    except TimeoutError:
        return None


def _timeout_text(row: SourceRow) -> str:
    _, expires = registrations.serving_state(row, utc_now())
    stands = (
        f"the last passing check stands until {as_aware_utc(expires):%Y-%m-%d %H:%M} UTC."
        if expires is not None
        else "this live source has no passing check."
    )
    return f"The checklist did not finish within {CHECKLIST_S:.0f} seconds; {stands}"


async def recheck(org: str, ns: str, name: str, *, notify: bool) -> dict[str, Any] | None:
    """Run the stored registration's checklist again, every item but the golden one, which
    keeps what approval proved, and write the verdict: the row written, or None when the
    registration is gone, or changed or went while it was checked, so nothing was written.
    A failed run keeps the stored `check_ok_at` and objects, so a refused registration's
    age is never restarted; a run cut at `CHECKLIST_S` writes only `checked_at`, which puts
    the registration behind the others due, and refuses with `check_timeout`. With
    `notify`, every run that reads refused tells the owners (`notices.notify_owner`): the
    inbox keeps one notice per registration and UTC day, and the audit row and the metric
    count the turn to refused once. Under `enforce` it refuses before it runs while this
    process has not read the approved live hosts (`egress_hosts.unread`): item 1 would
    refuse a host only they list, and the refused state would stand until the next run.
    A run that stored another description of the tables schedules the registration's
    cards run (`cards.schedule_refresh`), which runs outside the caller and its pass."""
    if egress_hosts.unread():
        raise BackendUnavailableError(
            "the approved live source hosts are not read yet; check again shortly",
            retry_after_s=int(egress_hosts.REFRESH_S),
        )
    started = int(time.time())
    head = await registrations.row(org, ns, name, fresh=True)
    if head is None or head.deleted:
        return None
    a = _adapter(head.engine)
    ran = await _rechecked(a, head)
    async with registrations.writing(org, ns, wait_s=registrations.WRITE_WAIT_S):
        current = await registrations.row(org, ns, name, fresh=True)
        if (
            current is None
            or current.deleted
            or current.source_id != head.source_id
            or current.credential_enc != head.credential_enc
            or checklist.candidate_of(current) != checklist.candidate_of(head)
        ):
            return None
        now = naive_utc_now_ms()
        actor = writer_actor(SYSTEM_ACTOR)
        if ran is None:
            await registrations.write_next(current, started, checked_at=now, actor=actor)
            metrics.record_live_check_failure(reason="timeout")
            raise ValidationError(_timeout_text(current), reason="check_timeout")
        results, version, objects_json = ran
        golden = [r for r in checks.results_of(current.check_items) if r.code == "golden"]
        results = checks.merge(golden, results)
        ok = all(r.ok for r in results)
        row = await registrations.write_next(
            current,
            started,
            actor=actor,
            checked_at=now,
            check_ok_at=now if ok else current.check_ok_at,
            check_items=json.dumps(checks.items_of(results, login=current.login)),
            check_state=checks.registration_state(results, spec_ready=bool(current.active_spec)),
            objects_json=objects_json if ok else current.objects_json,
            server_version=version or current.server_version,
        )
    if row["objects_json"] != current.objects_json:
        # A column, a type, a key or a comment changed on the target: its cards follow.
        cards.schedule_refresh(org, ns, name)
    failing = [r.code for r in results if not r.ok]
    if notify and row["check_state"] == "refused":
        await notices.notify_owner(
            current,
            kind="refused",
            subject={"items": failing},
            turned=current.check_state != "refused",
        )
    for code in failing:
        metrics.record_live_check_failure(reason=code)
    log.info("live source %s/%s check: %s", ns, name, row["check_state"])
    return row


async def handle_check(input: LiveSourceCheckInput) -> LiveSourceRow:
    await registrations.require_fleet()
    org, ns, name = input.org, input.namespace, input.name
    # The admin reads the verdict in the reply: no notice.
    row = await recheck(org, ns, name, notify=False)
    if row is None:
        await _live_head(org, ns, name)
        raise ValidationError(_CHANGED_UNDER_CHECK)
    return await _answer(SourceRow.of(row))


def remove_summary(
    name: str,
    namespace: str,
    *,
    found: bool,
    applied: bool,
    sealed: bool,
    operations: int,
    cards_kept: int = 0,
) -> str:
    """What a remove answers, which the CLI prints as it is: what it removes, then what
    becomes of the source's schema cards, naming those a legal hold kept."""
    if not found:
        return f"No live source named {name} in {namespace}; nothing was removed."
    clauses = ["its stored credential"] if sealed else []
    if operations == 1:
        clauses.append("its operation")
    elif operations > 1:
        clauses.append(f"its {operations} operations")
    what = name
    if len(clauses) == 1:
        what = f"{name} and {clauses[0]}"
    elif clauses:
        what = f"{name}, {clauses[0]} and {clauses[1]}"
    if not applied:
        return f"Removes {what}. Its cards are retired from search."
    kept = f", except {cards_kept} kept under a legal hold" if cards_kept > 0 else ""
    return f"Removed {what}. Its cards were retired from search{kept}."


async def handle_remove(input: LiveSourceRemoveInput) -> LiveSourceRemoveOutput:
    """A dry run reads the head under the namespace's claim and writes nothing. An applied
    remove holds the registration's cards claim, retires every schema card (one a legal
    hold keeps stays, and is counted), then writes the tombstone under the namespace's
    claim and refreshes the namespace's catalogue index. A failed retirement fails the
    remove before the tombstone, so it may be sent again."""
    started = int(time.time())
    org, ns, name = input.org, input.namespace, input.name

    def answer(head: SourceRow | None, operations: int, kept: int = 0) -> LiveSourceRemoveOutput:
        found = head is not None and not head.deleted
        return LiveSourceRemoveOutput(
            removed=found,
            dry_run=not input.apply,
            name=name,
            operations=operations,
            cards_kept=kept,
            summary=remove_summary(
                name,
                ns,
                found=found,
                applied=input.apply,
                sealed=bool(head and head.credential_enc),
                operations=operations,
                cards_kept=kept,
            ),
        )

    if not input.apply:
        async with registrations.writing(org, ns):
            head = await registrations.row(org, ns, name, fresh=True)
            if head is None or head.deleted:
                return answer(None, 0)
            operations = await sources.count_operations(org, ns, name, head.active_spec)
        log.info("live source %s/%s remove: dry run", ns, name)
        return answer(head, operations)
    await registrations.require_fleet()
    async with cards.retiring(org, ns, name):
        head = await registrations.row(org, ns, name, fresh=True)
        if head is None or head.deleted:
            return answer(None, 0)
        kept = await cards.retire_registration(head)
        async with registrations.writing(org, ns):
            # Read again: a re-add or a rotate since is removed as it stands now.
            head = await registrations.row(org, ns, name, fresh=True)
            if head is None or head.deleted:
                return answer(None, 0)
            operations = await sources.count_operations(org, ns, name, head.active_spec)
            await registrations.write_next(
                head, started, deleted=1, credential_enc="", check_state="refused"
            )
    cards.publish(org, ns)
    log.info("live source %s/%s remove: applied", ns, name)
    return answer(head, operations, kept)


async def _cards(
    ns: str, name: str, ops: Iterable[ActiveOp], reach: LiveReach
) -> list[LiveOperationCard]:
    """The approved operations of one registration that the caller's role and subject
    admit: an operation whose audience the caller is not in, or whose verdict could not
    be read, is left out."""
    return [
        _card(ns, name, a) for a in ops if await reach.audience_admits(ns, a.operation.audience)
    ]


def _card(ns: str, name: str, active: ActiveOp) -> LiveOperationCard:
    op = active.operation
    form = spec.canonical_operation(op)
    state = active.probe_state
    return LiveOperationCard.model_validate(
        {
            "id": op.id,
            "address": f"{ns}/{name}/{op.id}",
            "kind": op.kind,
            "title": op.title,
            "description": op.description,
            "tags": form["tags"],
            "params": form["params"],
            "columns": form["columns"],
            "probe_state": state if state in ("ok", "failing") else "unknown",
            "probed_at": active.probed_at,
            "probe_reason": active.probe_reason,
        }
    )


async def _answer(row: SourceRow, ops: Iterable[ActiveOp] | None = None) -> LiveSourceRow:
    """A namespace admin's answer to a change of `row`, with every operation of its
    approved spec: `ops`, or read when the caller does not hold them."""
    ns, name = row.namespace, row.source_name
    if ops is None:
        ops = await spec_store.active_ops(row.org, ns, name, row.active_spec)
    return view(row, admin=True, operations=[_card(ns, name, a) for a in ops])


async def handle_list(input: LiveSourceListInput) -> LiveSourceListOutput:
    # An unverifiable verdict hides what only an admin is shown, and marks the request
    # the server's.
    admin = await authz.row_in_scope(input.org, input.namespace, Role.ADMIN)
    found = await sources.list_namespace(input.org, input.namespace, input.limit)
    rows = [SourceRow.of({**r, "credential_enc": ""}) for r in found]
    # A projection that leaves the operations out reads none.
    keys = [(r.namespace, r.source_name, r.active_spec) for r in rows]
    shows_ops = not input.fields or "operations" in input.fields
    active = await spec_store.active_operations(input.org, keys) if shows_ops else {}
    reach = broker.request_reach(current_auth())
    shown = [
        view(
            r,
            admin=admin,
            operations=await _cards(r.namespace, r.source_name, active.get(r.key[1:], ()), reach),
        )
        for r in rows
    ]
    return LiveSourceListOutput(
        sources=project_rows(
            shown,
            LiveSourceRow,
            input.fields,
            always=frozenset({"name", "source_id"}),
        )
    )


# ---- the spec: set it for approval, approve it by digest

# The fix a spec refusal of a changed registration asks for.
_CHANGED_SPEC = "the source changed while the spec was checked; nothing was stored; send it again"
_CHANGED_APPROVAL = (
    "the source changed while its spec was checked; nothing was stored; approve again"
)


def set_spec_audit_subject(
    input: LiveSourceSetSpecInput, response: Mapping[str, Any]
) -> dict[str, Any]:
    """What an audit row of a spec set records: its digest, how many operations it holds
    and the state it left, never its text, which its stored rows hold. `response` is the
    answer as the transport dumped it."""
    return {
        "org": input.org,
        "namespace": input.namespace,
        "name": input.name,
        "digest": response["digest"],
        "operations": len(input.spec["operations"]),
        "state": response["state"],
    }


def approve_audit_subject(
    input: LiveSourceApproveInput, response: Mapping[str, Any]
) -> dict[str, Any]:
    """What an audit row of an approval records: the digest, how many operations it
    activated (the answer lists every one) and the check state it left."""
    return {
        "org": input.org,
        "namespace": input.namespace,
        "name": input.name,
        "digest": input.digest,
        "operations": len(response["operations"]),
        "state": response["check_state"],
    }


def _spec_engine(engine: str) -> tuple[SpecParser, SpecCheck]:
    """How an engine parses a spec and proves it with golden parameters; an engine
    without both serves no spec."""
    a = engines.adapter(engine)
    if a is None or a.parse_spec is None or a.check_spec is None:
        raise ValidationError(
            f"this deployment does not serve specs for {engine} sources",
            reason="engine_unavailable",
        )
    return a.parse_spec, a.check_spec


async def _live_head(org: str, ns: str, name: str) -> SourceRow:
    head = await registrations.row(org, ns, name, fresh=True)
    if head is None or head.deleted:
        raise NotFoundError(f"no live source named {quoted_name(name)} in {quoted_scope(org, ns)}")
    return head


def _check_card_tables(parsed: Spec, head: SourceRow) -> None:
    """Refuse card text that names a table the registration may not read, or a column
    its table lacks as the last checklist described it (422 `card_unknown`)."""
    described = {o.object: o for o in schema_text.objects_from_json(head.objects_json)}
    refusal = card_text.override_refusal(parsed.header, head.objects, described)
    if refusal is not None:
        raise ValidationError(refusal.sentence, reason="card_unknown", field=refusal.field)


def _lint_cards(parsed: Spec) -> None:
    """The card lint of every agent-facing text of the spec: the source's description,
    each table's card text, each operation's title, description and tags, and each
    parameter's description. A refusing finding answers 422 `description_lint` with every
    refusing finding, and nothing is stored. No link is allowed: a card names no origin a
    link could go to."""
    # Imported here: the live plane loads no knowledge module at import time.
    from server.knowledge.app import catalog_admin
    from server.knowledge.domain import catalog_card as card

    names, phrases = catalog_admin.registry_names(), catalog_admin.phrases()

    def lint(text: str, at: str, most: int) -> list[card.LintFinding]:
        if not text:
            return []
        return card.lint(
            text, field=at, max_chars=most, origins=(), registry_names=names, phrases=phrases
        )

    found: list[card.LintFinding] = []
    described = parsed.header.get("description")
    if isinstance(described, str):
        found += lint(described, "description", card.DESCRIPTION_MAX)
    for obj, text in sorted(card_text.overrides_of(parsed.header).items()):
        at = f"cards.{obj}"
        found += lint(text.description or "", f"{at}.description", card.DESCRIPTION_MAX)
        for column, said in sorted(text.columns.items()):
            found += lint(said, f"{at}.columns.{column}", card_text.COLUMN_TEXT_MAX)
    # A parsed spec holds its operations in the order sent, which each path counts.
    for i, op in enumerate(parsed.operations.values()):
        at = f"operations[{i}]"
        found += lint(op.title, f"{at}.title", card.DESCRIPTION_MAX)
        found += lint(op.description, f"{at}.description", card.DESCRIPTION_MAX)
        found += card.check_tags(op.tags, field=f"{at}.tags")
        for j, p in enumerate(op.params):
            found += lint(p.description, f"{at}.params[{j}].description", card.ITEM_DESCRIPTION_MAX)
    if refused := card.refusing(found):
        first = refused[0]
        raise ValidationError(
            f'{first.field}: {first.rule} ("{first.detail}"); a card describes data and '
            "instructs no agent",
            reason="description_lint",
            findings=[asdict(f) for f in refused[:_FINDINGS_MAX]],
        )


def _spec_refusal(refusals: Sequence[spec.SpecRefusal]) -> ValidationError:
    return ValidationError(
        spec.sentence(refusals[0]),
        reason="spec_invalid",
        findings=[asdict(r) | {"sentence": spec.sentence(r)} for r in refusals[:_FINDINGS_MAX]],
    )


def _diff_output(
    source: SourceRow, digest: str, state: str, active: Spec | None, new: Spec
) -> LiveSourceSetSpecOutput:
    diff = spec.spec_diff(active, new)
    return LiveSourceSetSpecOutput.model_validate(
        {
            "name": source.source_name,
            "digest": digest,
            "state": state,
            "added": list(diff.added),
            "changed": list(diff.changed),
            "removed": list(diff.removed),
            "changes": [asdict(c) for c in diff.changes],
            "header": asdict(diff.header) if diff.header is not None else None,
            "hosts_added": egress_hosts.pending_hosts(source),
        }
    )


def _golden_stands(row: SourceRow) -> bool:
    """Whether the golden check passed on the registration's target as it is: a move to
    another target drops it."""
    return any(r.code == "golden" and r.ok for r in checks.results_of(row.check_items))


async def handle_set_spec(input: LiveSourceSetSpecInput) -> LiveSourceSetSpecOutput:
    started = int(time.time())
    await registrations.require_fleet()
    org, ns, name = input.org, input.namespace, input.name
    head = await _live_head(org, ns, name)
    parse, _ = _spec_engine(head.engine)
    parsed = parse(
        input.spec,
        namespace=ns,
        source_name=name,
        limits=head.limits,
        now=utc_now(),
        cluster_reads=head.cluster_reads,
    )
    if isinstance(parsed, list):
        raise _spec_refusal(parsed)
    _check_card_tables(parsed, head)
    _lint_cards(parsed)
    active = await spec_store.read(org, ns, name, head.active_spec)
    async with registrations.writing(org, ns):
        cur = await registrations.row(org, ns, name, fresh=True)
        if cur is None or cur.deleted or cur.version != head.version:
            raise ValidationError(_CHANGED_SPEC)
        # The approved spec sent again withdraws another pending one, and waits for
        # approval itself only where its golden check does not stand: after a move to
        # another target. Its rows stay active.
        approved = parsed.digest == cur.active_spec
        pending = "" if approved and _golden_stands(cur) else parsed.digest
        state = "pending" if pending else "unchanged"
        if approved and cur.pending_spec == pending:
            return _diff_output(cur, parsed.digest, state, active, parsed)
        await registrations.require_fleet()
        now, actor = naive_utc_now_ms(), writer_actor("explicit")
        rows = [] if approved else spec_store.pending_rows(cur, parsed, actor=actor, now=now)
        # The pending spec replaced retires, unless it is the approved one a move left
        # pending.
        if cur.pending_spec not in ("", pending, cur.active_spec):
            superseded = await spec_store.rows(org, ns, name, cur.pending_spec)
            rows += spec_store.retired_rows(superseded, actor=actor, now=now)
        await registrations.write_next(cur, started, specs=rows, pending_spec=pending)
    log.info("live source %s/%s spec set: %s", ns, name, state)
    return _diff_output(cur, parsed.digest, state, active, parsed)


async def handle_approve(input: LiveSourceApproveInput) -> LiveSourceRow:
    started = int(time.time())
    await registrations.require_fleet()
    org, ns, name = input.org, input.namespace, input.name
    head = await _live_head(org, ns, name)
    parse, check = _spec_engine(head.engine)
    if head.pending_spec != input.digest:
        raise ValidationError(
            "this digest is not the source's pending spec; approve the digest "
            "live.source.set_spec answered",
            reason="digest_mismatch",
        )
    stored = await spec_store.rows(org, ns, name, input.digest)
    pending = spec_store.spec_of(stored, namespace=ns, name=name)
    if pending is None or pending.digest != input.digest:
        raise ValidationError(
            "the pending spec is incomplete; set it again", reason="spec_incomplete"
        )
    # Checked again against the source as it is now: a re-add may have narrowed its limits.
    checked = parse(
        spec.canonical(pending),
        namespace=ns,
        source_name=name,
        limits=head.limits,
        now=utc_now(),
        cluster_reads=head.cluster_reads,
    )
    if isinstance(checked, list):
        raise _spec_refusal(checked)
    result = await check(
        head,
        pending,
        deadline=time.monotonic() + APPROVE_CHECK_S,
        principal=principal_of(current_auth()),
    )
    if not result.ok:
        raise ValidationError(
            checks.refusal_text([result]),
            reason="check_failed",
            checks=checks.items_of([result], login=head.login),
        )
    async with registrations.writing(org, ns):
        cur = await registrations.row(org, ns, name, fresh=True)
        if cur is None or cur.deleted or cur.version != head.version:
            raise ValidationError(_CHANGED_APPROVAL)
        await registrations.require_fleet()
        now, actor = naive_utc_now_ms(), writer_actor("explicit")
        rows = spec_store.activation_rows(stored, approved_by=actor, now=now)
        # Approving the active digest again, after a move to another target, retires
        # nothing.
        if cur.active_spec and cur.active_spec != input.digest:
            prior = await spec_store.rows(org, ns, name, cur.active_spec)
            rows += spec_store.retired_rows(prior, actor=actor, now=now)
        results = checks.merge(checks.results_of(cur.check_items), [result])
        # The golden check proves the operations, not the rest of the checklist: when
        # the checks last ran and last passed stay as they were.
        row = await registrations.write_next(
            cur,
            started,
            specs=rows,
            active_spec=input.digest,
            pending_spec="",
            generation=cur.generation + 1,
            check_items=json.dumps(checks.merge_items(cur.check_items, [result], login=cur.login)),
            check_state=checks.registration_state(results, spec_ready=True),
        )
    approved = SourceRow.of(row)
    egress_hosts.note_approved(approved)
    log.info("live source %s/%s spec approved: %s", ns, name, row["check_state"])
    # The approved card text and operations reach the schema cards and the catalogue.
    cards.schedule_refresh(org, ns, name)
    probed = {str(r["operation"]): str(r["probe_state"]) for r in stored}
    ops = [
        ActiveOp(op, probed.get(op_id, "unknown"))
        for op_id, op in sorted(pending.operations.items())
    ]
    return await _answer(approved, ops)


async def reseal_registry(*, dry_run: bool, ch: Any) -> tuple[int, list[str]]:
    """`loom secrets reseal` of the sealed live source credentials. A namespace erasure
    deletes the namespace's rows, so each row is sealed again from a re-read under its
    namespace's claim, and written only while no erasure has reached the namespace since.
    How many were resealed (with `dry_run`, would be), and the keys of those neither root
    opens."""
    count = 0
    lost: list[str] = []
    for seen in await sources.sealed_keys(ch=ch):
        org, namespace, name = seen["org"], seen["namespace"], seen["source_name"]
        started = int(time.time())
        async with registrations.writing(org, namespace, wait_s=registrations.WRITE_WAIT_S):
            head = await registrations.row(org, namespace, name, fresh=True)
            if head is None or not head.credential_enc:
                continue
            new = resealed(CREDENTIAL_PURPOSE, head.credential_enc)
            if new is None:
                if not unseal(CREDENTIAL_PURPOSE, head.credential_enc, warn=False):
                    lost.append(f"{org}/{namespace}/{name}")
                continue
            if not dry_run:
                try:
                    # The row as it was, its credential sealed under the current root.
                    await registrations.write_next(
                        head,
                        started,
                        credential_enc=new,
                        actor=head.actor,
                        updated_at=head.updated_at,
                    )
                except ErasureRunningError:
                    raise ErasureRunningError(
                        f"an erasure of {quoted_scope(org, namespace)} may still run; "
                        "reseal again once it finishes"
                    ) from None
            count += 1
    return count, lost
