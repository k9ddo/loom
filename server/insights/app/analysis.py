"""`insights.query` and `insights.catalog`, and the analyst user's boot step.

A statement runs as the ClickHouse user `loom_analyst`, whose grants, settings
profile and signed row policies hold it to the allowlist and to the request's
org and namespace (`server.insights.domain.analysis`). This module loads the
user's password and the scope key from `loom.analysis_secrets` (drawing them
once), writes the user under the analysis lease, probes it in the background
of every process, and runs statements.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import secrets
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import date, datetime
from decimal import Decimal
from ipaddress import IPv4Address, IPv6Address
from typing import Any, Literal
from uuid import UUID

from server.core import leases
from server.core.ch import get_client, query_tag_var, statement_timeout
from server.core.ch_errors import (
    error_code,
    error_line,
    error_name,
    is_connection_failure,
    is_passing_state,
    is_transient_network_error,
)
from server.core.ch_request_cost import request_query_id
from server.core.errors import (
    AnalysisUnavailableError,
    BackendTimeoutError,
    OverloadedError,
    RateLimitedError,
    ValidationError,
    error_kind,
)
from server.core.secrets_at_rest import seal, unseal
from server.insights.api.models_analysis import (
    AnalysisColumn,
    CatalogColumn,
    CatalogTable,
    InsightsCatalogInput,
    InsightsCatalogOutput,
    InsightsQueryInput,
    InsightsQueryOutput,
)
from server.insights.app import doc_sets
from server.insights.domain import analysis as boundary
from server.insights.domain.doc_sets import DocSetForm
from server.insights.store import analysis as store
from server.observability.event_args import text_digest
from server.observability.store.event_reads import MASKED_EVENT_COLUMNS
from server.settings import settings

log = logging.getLogger(__name__)


# The ClickHouse codes a statement's own shape causes, answered as a 422 that
# quotes ClickHouse: a refused table, column or function, bad SQL, a missing
# name, a type error, a cap.
_AUTHENTICATION_FAILED = 516
_TOO_MANY_SIMULTANEOUS_QUERIES = 202
_STATEMENT_CODES = frozenset(
    {
        boundary.ACCESS_DENIED,
        1,  # UNSUPPORTED_METHOD
        6,  # CANNOT_PARSE_TEXT
        10,  # NOT_FOUND_COLUMN_IN_BLOCK
        16,  # NO_SUCH_COLUMN_IN_TABLE
        boundary.BAD_ARGUMENTS,
        42,  # NUMBER_OF_ARGUMENTS_DOESNT_MATCH
        43,  # ILLEGAL_TYPE_OF_ARGUMENT
        44,  # ILLEGAL_COLUMN
        46,  # UNKNOWN_FUNCTION
        47,  # UNKNOWN_IDENTIFIER
        48,  # NOT_IMPLEMENTED
        53,  # TYPE_MISMATCH
        60,  # UNKNOWN_TABLE
        62,  # SYNTAX_ERROR
        69,  # ARGUMENT_OUT_OF_BOUND
        70,  # CANNOT_CONVERT_TYPE
        81,  # UNKNOWN_DATABASE
        115,  # UNKNOWN_SETTING
        158,  # TOO_MANY_ROWS
        159,  # TIMEOUT_EXCEEDED
        164,  # READONLY
        179,  # MULTIPLE_EXPRESSIONS_FOR_ALIAS
        184,  # ILLEGAL_AGGREGATION
        215,  # NOT_AN_AGGREGATE
        241,  # MEMORY_LIMIT_EXCEEDED
        291,  # DATABASE_ACCESS_DENIED: a file() path outside user_files
        307,  # TOO_MANY_BYTES
        352,  # AMBIGUOUS_COLUMN_NAME
        386,  # NO_COMMON_TYPE
        396,  # TOO_MANY_ROWS_OR_BYTES
        452,  # SETTING_CONSTRAINT_VIOLATION
        477,  # INVALID_USAGE_OF_INPUT: input() outside an INSERT
    }
)


class SetupRefused(RuntimeError):
    """A refusal Loom wrote, safe to show as is; `shown_cause` words any other error."""


_WRITE_LEASE = "analysis.entities"
_LEASE_TTL_S = 60  # not a setting: the statements under it are bounded by its share
_SECRETS_PURPOSE = "analysis.secrets"
_loaded: tuple[bytes, str] | None = None
# The custom settings under the server's prefix: part of its config, so probed
# once per process.
_setting_names: boundary.SettingNames | None = None

# Whether this process's last probe passed: None = no answer yet, or its last
# probe got no answer (the op answers OVERLOADED); False = a finding.
_ready: bool | None = None
_problem = ""
_fix = ""  # the finding's own fix, or '' for health's default

# Statements each org is running on this replica, so one org's slow
# statements cannot take the analyst user's whole share of ClickHouse. Their sum
# stays within the user's cap, and one under it while the probe waits for a slot
# of that cap in ClickHouse (`_past_the_cap`).
_running: dict[str, int] = {}
# Whether the probe loop's one task waits for ClickHouse to free one of the analyst
# user's statement slots.
_probe_waiting = False
# How this replica's analyst user reads document sets, from the last clean probe: None
# before one answered, "none" when it reads neither form.
_doc_set_form: DocSetForm | Literal["none"] | None = None
# not a setting: how soon a probe step ClickHouse refused for the user's cap is sent again
_CAP_PAUSE_S = 0.25
# A call past the user's cap, counted on this replica or by ClickHouse.
_ANALYST_BUSY = "the analyst user already runs as many statements as it may at once; retry"


def analysis_state() -> tuple[bool | None, str, str]:
    """(ready, why not, its own fix or '' for health's default) for health."""
    return _ready, _problem, _fix


def doc_set_form() -> str:
    """How document sets reach a statement on this replica, for health: `external`,
    `parameter`, `none` (neither form works), or '' before a probe answered."""
    return _doc_set_form or ""


def _password() -> str:
    return _secrets()[1]


def _key() -> bytes:
    return _secrets()[0]


def _names() -> boundary.SettingNames:
    if _setting_names is None:
        raise AnalysisUnavailableError("the server's settings prefix is not known yet")
    return _setting_names


def _secrets() -> tuple[bytes, str]:
    if _loaded is None:
        raise AnalysisUnavailableError("the analyst secrets are not loaded on this replica yet")
    return _loaded


async def load_secrets(*, may_draw: bool) -> None:
    """Read the scope key and the analyst password. They are random and never
    change by themselves: a signing-secret rotation only reseals them (`loom
    secrets reseal`). `may_draw` draws them when there are none: `loom
    ch-setup`, or a boot whose server user can see that no analyst user exists
    yet. The first load in a process also finds the server's custom settings
    prefix (`store.setting_prefix`). Run under the analysis lease, so one caller
    draws them."""
    if refusal := await _secrets_refusal(may_draw=may_draw):
        raise SetupRefused(refusal)


def _drawn_password() -> str:
    """192 random bits behind a fixed prefix that holds a lower and an upper
    case letter, a digit and a symbol, as ClickHouse Cloud requires."""
    return "Aa1-" + secrets.token_hex(24)


async def _secrets_refusal(*, may_draw: bool) -> str:
    """`load_secrets`, answering Loom's own refusal as text ('' once loaded)."""
    global _loaded, _setting_names
    if _setting_names is None:
        prefix = await store.setting_prefix()
        if prefix is None:
            return (
                "ClickHouse takes custom settings under none of "
                f"{', '.join(boundary.SETTING_PREFIXES)}: add one to its custom_settings_prefixes"
            )
        _setting_names = boundary.SettingNames(prefix)
    sealed = await store.sealed_secrets()
    if sealed is None:
        if not may_draw:
            return (
                "loom.analysis_secrets has no row while the analyst user may exist; "
                "`loom ch-setup` draws the secrets"
            )
        drawn = json.dumps({"key": secrets.token_hex(32), "password": _drawn_password()})
        await store.store_secrets(seal(_SECRETS_PURPOSE, drawn))
        sealed = await store.sealed_secrets()
    opened = opened_secrets(sealed)
    if opened is None:
        return (
            "loom.analysis_secrets does not open with LOOM_JWT_SECRET (set "
            "LOOM_JWT_SECRET_PREVIOUS to the secret it was sealed under and run "
            "`loom secrets reseal`)"
        )
    _loaded = opened
    return ""


def opened_secrets(sealed: str | None) -> tuple[bytes, str] | None:
    """The scope key and the analyst password a `loom.analysis_secrets` row
    holds, or None when there is none or it does not open with this process's
    JWT secrets."""
    plain = unseal(_SECRETS_PURPOSE, sealed or "")
    if not plain:
        return None
    found = json.loads(plain)
    return bytes.fromhex(found["key"]), str(found["password"])


def caps() -> boundary.Caps:
    return boundary.Caps(
        max_execution_s=float(settings.ch_analysis_max_execution_s),
        max_rows_to_read=int(settings.ch_analysis_max_rows_to_read),
        max_memory_bytes=int(settings.ch_analysis_max_memory_bytes),
        max_result_rows=int(settings.ch_analysis_max_result_rows),
        max_result_bytes=int(settings.ch_analysis_max_result_bytes),
        max_concurrent=int(settings.ch_analysis_max_concurrent),
        max_threads=int(settings.ch_analysis_max_threads),
    )


def entity_statements(
    granted: frozenset[boundary.Grant] = frozenset(), roles: frozenset[str] = frozenset()
) -> list[str]:
    """The SQL that writes the analyst user for this deployment, password and key included."""
    db = store.target_database()
    return boundary.entity_sql(
        db,
        _names(),
        _password(),
        _key(),
        caps(),
        granted,
        roles,
        event_columns=MASKED_EVENT_COLUMNS,
        inherit=settings.ch_profile_analyst,
    )


def _scope_extra(org: str, namespaces: list[str], key: bytes | None = None) -> dict[str, Any]:
    """The scope one statement carries, signed with `key` (the stored one by
    default). It sends no cap: the caps profile's apply, so a replica whose
    own settings differ from the stored caps (during a roll) still runs."""
    exp = int(time.time()) + scope_ttl_s()
    # The request's own query id where there is one, as every statement Loom
    # sends carries; a retry resends it and replaces its own orphaned attempt.
    query_id = request_query_id(query_tag_var.get()) or str(uuid.uuid4())
    signed = boundary.scope_settings(_names(), key or _key(), org, namespaces, exp, query_id)
    return {**signed, "replace_running_query": 1}


async def provision() -> bool:
    """Load the secrets, write the analyst user when the stored entities
    differ from this build's and are not a newer build's, then probe it. Each
    process runs it in the background of its start (`start_probe_loop`) until
    one run's write step finishes, one at a time under the lease. True once
    that step finished (or there is nothing this user may write); False when a
    policy Loom did not write stopped it or it raised, for the loop to run it
    again."""
    try:
        async with lease():
            await load_secrets(may_draw=await store.analyst_user_absent())
            foreign = await _foreign_problem() if await store.can_manage_access() else None
            if foreign == ("", ""):
                statements = await _current_statements()
                stored = await store.stored_entities(_names())
                if boundary.needs_rewrite(stored, boundary.entity_digest(_names(), statements)):
                    await store.write_entities(statements, names=_names())
                    log.info("analyst user: written (version %s)", boundary.ENTITY_VERSION)
                elif (
                    stored is not None
                    and stored.version <= boundary.ENTITY_VERSION
                    and (await store.stored_caps_digest(_names()) != boundary.caps_digest(caps()))
                ):
                    # The caps are deployment settings, written apart from the version.
                    await store.write_entities(boundary.caps_sql(_names(), caps()), names=_names())
        if foreign and foreign[0]:
            _set_problem(*foreign)
            return False  # nothing written: run again, once the policy is dropped
        await reprobe()
        return True
    except Exception as e:  # noqa: BLE001 — a failed setup is a reported problem, never fatal to boot
        _probe_failed(f"writing or probing {boundary.ANALYST_USER} failed", e)
        return False  # the write may not have finished: run the setup again


async def _current_statements() -> list[str]:
    return entity_statements(await store.granted(), await store.granted_roles())


async def _foreign_problem() -> tuple[str, str]:
    """Why nothing may be written, and the names behind it, or ('', '') when
    nothing stops a write: a second Loom database writing the analyst user, or
    a permissive policy Loom did not write on a table it widens. The names
    go to the log and the CLI, never to `/v1/health`."""
    if others := await store.other_deployments():
        return (
            "another Loom database on this ClickHouse writes the analyst user; analysis "
            "needs one Loom per ClickHouse service",
            f"databases: {', '.join(others)}",
        )
    if foreign := await store.foreign_policies():
        return (
            "row policies Loom did not write are on the analysis tables; Loom's policy for "
            "every other user would widen them, so an admin must drop them or make them "
            "restrictive",
            f"policies: {', '.join(foreign)}",
        )
    return "", ""


async def _write_under_lease() -> tuple[str, str]:
    """Write the entities again to repair what the probe found, unless a newer
    build wrote them meanwhile; a replica whose first boot drew no secrets
    draws them here. Returns why it wrote nothing, and the names behind it,
    when something stops a write."""
    async with lease():
        if _loaded is None and (
            refusal := await _secrets_refusal(may_draw=await store.analyst_user_absent())
        ):
            return refusal, ""  # Loom's own text, which names the fix
        foreign = await _foreign_problem()
        if foreign[0]:
            return foreign
        stored = await store.stored_entities(_names())
        if stored is None or stored.version <= boundary.ENTITY_VERSION:
            await store.write_entities(await _current_statements(), names=_names())
    return "", ""


NOT_MIGRATED = (
    "loom.analysis_secrets does not exist yet: run `loom ch-setup` again once Loom's first "
    "boot has applied its migrations"
)
_LOST_ROW = (
    "loom.analysis_secrets has no row while the analyst user exists, so the key the replicas "
    f"hold is lost: drop the user (`DROP USER {boundary.ANALYST_USER}`) and run `loom ch-setup` "
    "again to draw a new key"
)


async def rewrite() -> None:
    """Write the analyst user whatever is stored (`loom ch-setup`). It draws
    the secrets only while no analyst user exists, so a lost row never puts
    a new key beside replicas that still hold the old one."""
    if not await store.secrets_table_exists():
        raise SetupRefused(NOT_MIGRATED)
    async with lease():
        if not await store.can_manage_access():
            raise SetupRefused(
                "LOOM_CH_USER cannot manage access entities, so `loom ch-setup` cannot write "
                "the analyst user: run `loom ch-setup --apply-analyst-sql` with LOOM_CH_USER "
                "and LOOM_CH_PASSWORD set to a user with access management"
            )
        if await store.sealed_secrets() is None and not await store.analyst_user_absent():
            raise SetupRefused(_LOST_ROW)
        await load_secrets(may_draw=True)
        stored = await store.stored_entities(_names())
        if stored is not None and stored.version > boundary.ENTITY_VERSION:
            raise SetupRefused(
                f"the analyst user was written by a newer build (version {stored.version}, this "
                f"one writes {boundary.ENTITY_VERSION}); run `loom ch-setup` from that build"
            )
        problem, names = await _foreign_problem()
        if problem:
            raise SetupRefused(f"{problem} ({names})")
        await store.write_entities(await _current_statements(), names=_names())


def scope_ttl_s() -> int:
    """How long a signed scope is good for. The client's retry ladder sends one
    statement at most max(2, 1 + ch_replica_bound_retries) times (a transient
    retry and the replica-bound retries never follow one another), each waiting
    up to its time cap and five seconds; the policy judges the expiry when the
    last attempt starts, so every earlier attempt's wait and a margin for the
    reconnects between them are enough. A retry past it would read no rows."""
    attempts = max(2, 1 + int(settings.ch_replica_bound_retries))
    return int((float(settings.ch_analysis_max_execution_s) + 5) * (attempts - 1)) + 30


@contextlib.asynccontextmanager
async def lease(ch: Any = None) -> AsyncIterator[None]:
    """Hold the analysis lease, with every statement sent under it bounded well
    inside the lease, so a holder that lost it has nothing left to land."""
    async with leases.cluster_lease(_WRITE_LEASE, ttl_s=_LEASE_TTL_S, wait_s=120, ch=ch):
        with statement_timeout(leases.statement_bound(_LEASE_TTL_S)):
            yield


async def reprobe() -> None:
    """Probe the analyst user again. It also re-reads the secrets row: a
    replica moves to a new key only once the canary reads under it. A failure
    a write repairs is written again under the lease, by a replica that
    writes the entities itself. Every ClickHouse answer that is not a clean
    probe is a finding, a repair that fails keeps the finding it was for, and
    a probe that got no answer at all leaves the replica answering OVERLOADED:
    no path serves on a check that did not pass."""
    global _loaded
    try:
        stored = opened_secrets(await store.sealed_secrets())
        if stored is not None and stored != _loaded:
            refused, _, _ = await _past_the_cap(functools.partial(_canary_refusal, stored))
            if not refused:
                _loaded = stored
        problem, repairable, detail = await _past_the_cap(_probe)
        manages = await store.can_manage_access()
    except Exception as e:  # noqa: BLE001 — a failed probe is a reported problem
        _probe_failed(f"probing {boundary.ANALYST_USER} failed", e)
        return
    try:
        if problem and repairable and manages:
            blocked, blocked_detail = await _write_under_lease()
            if blocked:
                problem, detail = blocked, blocked_detail
            else:
                problem, _, detail = await _past_the_cap(_probe)
        elif not problem and manages:
            # A policy added since the last write widens other users, not the
            # analyst, so only this check sees it.
            problem, detail = await _foreign_problem()
    except Exception as e:  # noqa: BLE001 — a failed repair or check keeps the finding it was for
        if not problem:
            _probe_failed(f"checking for row policies {_LOOM_DID_NOT_WRITE} failed", e)
            return
        detail = f"{detail}; the repair or its re-check did not finish: {error_line(e)}"
    fix = ""
    if problem and repairable and not manages:
        # The write that repairs it never comes from this server.
        problem, fix = f"{problem}; {_CANNOT_WRITE}", _ADMIN_WRITES
    _set_problem(problem, detail.lstrip("; "), fix)
    if _ready:
        await _probe_doc_set_form()


async def _probe_doc_set_form() -> None:
    """Find how the analyst user reads document sets: an external table, else a
    parameter, else neither (`none`), and log a change once. A probe with no answer from
    ClickHouse leaves the form as it was."""
    global _doc_set_form
    try:
        form = await _past_the_cap(_doc_set_form_answer)
    except Exception as e:  # noqa: BLE001 — statements without sets keep serving whatever this probe meets
        if not _no_answer(e):
            log.warning("the probe of insights.query document sets failed: %s", error_kind(e))
        return
    if form != _doc_set_form:
        log.warning("insights.query document sets travel as %s on this replica", form)
    _doc_set_form = form


async def _doc_set_form_answer() -> DocSetForm | Literal["none"]:
    """The first form whose probe set the analyst counts; `none` when ClickHouse refuses
    both. No answer from ClickHouse is raised."""
    extra = _scope_extra(boundary.CANARY_ORG, [boundary.CANARY_NAMESPACE])
    forms: tuple[DocSetForm, ...] = ("external", "parameter")
    for form in forms:
        try:
            if await store.count_doc_set_probe(form, password=_password(), extra=extra) == 1:
                return form
        except Exception as e:  # a form ClickHouse refuses leaves the next to try
            if _no_answer(e):
                raise
    return "none"


async def _past_the_cap[T](step: Callable[[], Awaitable[T]]) -> T:
    """`step`, sent again while ClickHouse refuses it as past the analyst user's statement
    cap (202). The probe runs as the analyst, and ClickHouse counts the cap per node across
    every process, so a full load of insights.query statements refuses it. While it waits,
    this replica admits one statement fewer, so the next of its own to finish leaves the
    probe that slot. A refusal that lasts a probe interval is raised: no answer."""
    global _probe_waiting
    deadline = 0.0
    try:
        while True:
            try:
                return await step()
            except Exception as e:
                if error_code(e) != _TOO_MANY_SIMULTANEOUS_QUERIES:
                    raise
                now = time.monotonic()
                deadline = deadline or now + _probe_interval_s()
                if now + _CAP_PAUSE_S > deadline:
                    raise
            _probe_waiting = True
            await asyncio.sleep(_CAP_PAUSE_S)
    finally:
        _probe_waiting = False


_LOOM_DID_NOT_WRITE = "Loom did not write"
_CANNOT_WRITE = (
    "LOOM_CH_USER cannot manage access entities, so this server never writes the analyst user"
)
_ADMIN_WRITES = (
    "Give LOOM_CH_USER access management (the bundled ClickHouse's loom user has it): the "
    "next probe writes the analyst user, and later builds keep it current. Or run "
    "`loom ch-setup --apply-analyst-sql` in a server's environment with LOOM_CH_USER and "
    "LOOM_CH_PASSWORD set to a user with access management, now and again after each "
    "upgrade and each change to the insights.query caps: the probe flags neither an "
    "older stored version nor changed caps, so an upgrade or a caps change can need it "
    "with no finding."
)
# ClickHouse's own socket timeout and network error: no answer reached it.
_NETWORK_CODES = frozenset({209, 210})


def _probe_interval_s() -> float:
    """The probe's pace, read on each use: the setting is live."""
    return float(settings.ch_analysis_probe_interval_s)


def _no_answer(e: BaseException) -> bool:
    """An error that carries no answer about the analyst user: no answer from
    ClickHouse at all (a dropped connection, a client-side wait that ran out,
    a proxy's own status), a server state that clears by itself (too many
    queries, a server short of memory, Keeper lost, a read-only replica), or
    the pool or a lease held elsewhere. Every other ClickHouse answer, a
    statement's own cap included, is a finding."""
    if isinstance(
        e, TimeoutError | leases.LeaseBusy | leases.LeaseUnavailable | BackendTimeoutError
    ):
        return True
    if is_connection_failure(e) or is_passing_state(e) or is_transient_network_error(e):
        return True
    # The same answers as text, from a client that keeps no exception type.
    code = error_code(e)
    return code in _NETWORK_CODES or code == _TOO_MANY_SIMULTANEOUS_QUERIES


_unreached_kind = ""
_unreached_since = 0.0


def _probe_failed(what: str, e: BaseException) -> None:
    """Record a probe or setup that raised. A ClickHouse answer, or a refusal
    Loom wrote, is a finding. No answer at all keeps a finding, and leaves a
    replica that was serving or starting unknown, so it answers OVERLOADED,
    which a client resends, until a probe runs; past three probe intervals the
    problem is named for health and `loom doctor`, still as OVERLOADED."""
    global _ready, _problem, _unreached_kind, _unreached_since
    if isinstance(e, SetupRefused):
        _set_problem(f"{what}: {e}")
        return
    if not _no_answer(e):
        cause, fix = shown_cause(e)
        _set_problem(f"{what}: {cause}", error_line(e), fix)
        return
    kind = error_kind(e)
    if kind != _unreached_kind:
        _unreached_kind = kind
        log.warning("the analysis probe got no answer (%s): %s", kind, _scrubbed(error_line(e)))
    if _ready is False:
        return  # a finding stands until a probe that runs clears it
    now = time.monotonic()
    if _ready is True or not _unreached_since:
        _unreached_since = now
    # Still unknown, still refused with OVERLOADED; past three intervals the
    # problem is named, so health and `loom doctor` show it.
    stale = now - _unreached_since >= 3 * _probe_interval_s()
    _ready = None
    _problem = f"the analysis probe has had no answer for three intervals: {kind}" if stale else ""


def start_probe_loop() -> asyncio.Task[None]:
    """Provision until one run's write step finishes, then probe, once every
    `ch_analysis_probe_interval_s`, in this process's background, so no
    request waits on the lease or on a repair."""

    async def _run() -> None:
        from server.core.ch import set_query_tag

        set_query_tag("analysis.probe")  # every process runs it, not a worker
        provisioned = False
        while True:
            # The setup runs until its write step finishes: only it writes a
            # new version's entities and changed caps.
            if provisioned:
                await reprobe()
            else:
                provisioned = await provision()
            await asyncio.sleep(_probe_interval_s())

    return asyncio.get_running_loop().create_task(_run(), name="loom-analysis-probe")


# The canary's login refused on LOOM_CH_ANALYST_HOST while the serving ClickHouse accepts it.
# No write repairs it: the entities are written on the serving ClickHouse, which a host
# without its access entities never sees.
_ANALYST_HOST_LOGIN = (
    f"ClickHouse at LOOM_CH_ANALYST_HOST refused {boundary.ANALYST_USER}'s login: that host "
    "must share the serving ClickHouse's access entities, as a second compute group of the "
    "same service does; with LOOM_CH_ANALYST_HOST empty, the probe reads the serving "
    "ClickHouse and names any other cause"
)


async def _canary_refusal(secrets_: tuple[bytes, str]) -> tuple[str, bool, str]:
    """('', False, '') when a scope signed with this key reads the canary's one
    row, else why not, for `/v1/health`, whether a write of the entities
    repairs it, and ClickHouse's error line, for the log only. Each cause has
    its own fix, so none is reported as another."""
    key, password = secrets_
    extra = _scope_extra(boundary.CANARY_ORG, [boundary.CANARY_NAMESPACE], key)
    try:
        if await store.count_rows(boundary.CANARY_TABLE, password=password, extra=extra) == 1:
            return "", False, ""
    except Exception as e:
        if _no_answer(e):
            raise  # no answer about the key
        if error_code(e) == _AUTHENTICATION_FAILED:
            if settings.ch_analyst_host and await _serving_accepts_login(password, extra):
                return _ANALYST_HOST_LOGIN, False, error_line(e)
            return (
                f"ClickHouse refused {boundary.ANALYST_USER}'s login: the user does not exist, "
                "or its password is not the one this replica holds; a write never changes "
                "an existing user's password, so drop the user "
                f"(`DROP USER IF EXISTS {boundary.ANALYST_USER}`) and the next write creates it",
                True,
                error_line(e),
            )
        cause, _ = shown_cause(e)
        return (
            f"the canary read as {boundary.ANALYST_USER} failed with {cause}",
            True,
            error_line(e),
        )
    return "the analyst's policies do not accept this replica's key", True, ""


async def _serving_accepts_login(password: str, extra: dict[str, Any]) -> bool:
    """Whether the serving ClickHouse accepts the analyst's login that LOOM_CH_ANALYST_HOST
    refused. A compute that shares the access entities refuses it too, for the same cause,
    which the write on the serving ClickHouse repairs on both."""
    try:
        await store.count_rows(
            boundary.CANARY_TABLE, password=password, extra=extra, ch=get_client()
        )
    except Exception as e:
        if _no_answer(e):
            raise  # no answer about the login
        return error_code(e) != _AUTHENTICATION_FAILED
    return True


def shown_cause(e: BaseException) -> tuple[str, str]:
    """(cause, fix) of an error in words `/v1/health` may show: ClickHouse's
    code, error name and known cause (`error_cause`), or the error's kind."""
    code = error_code(e)
    if code is None:
        return error_kind(e), ""
    return boundary.error_cause(code, error_name(e), str(e), profile=settings.ch_profile_analyst)


def _set_problem(problem: str, detail: str = "", fix: str = "") -> None:
    """Record the probe's answer. `problem` is Loom's own text, which
    `/v1/health` shows without a token; `detail` (a driver's text, the names
    of policies or databases) goes only to the log; `fix`, Loom's own text too,
    replaces health's default fix ('' keeps it)."""
    global _ready, _problem, _fix, _unreached_kind, _unreached_since
    _unreached_kind, _unreached_since = "", 0.0  # the probe ran: no answer logs again
    _fix = fix
    scrubbed = _scrubbed(problem)
    changed = scrubbed != _problem
    _problem = scrubbed
    _ready = not _problem
    if _problem and changed:
        # Once per change: health and `loom doctor` carry the standing state.
        log.warning(
            "insights.query is unavailable: %s%s",
            _problem,
            f" ({_scrubbed(detail)})" if detail else "",
        )


def _scrubbed(text: str) -> str:
    """The text with any `unhex('…')` literal cut out: a policy's raw text
    holds the key, and an older policy its pads."""
    return boundary.KEY_LITERAL.sub("unhex(…)", text)


async def _probe() -> tuple[str, bool, str]:
    """('', _, '') when the analyst user is held as the allowlist says, else
    why not, whether a write of the entities repairs it, and the names behind
    it for the log only (`/v1/health` shows the first). It runs as the analyst
    itself, so it needs no access management."""
    if _loaded is None:
        return (
            "this replica holds no analyst secrets: loom.analysis_secrets has no row it can open",
            True,
            "",
        )
    canary, repairable, detail = await _canary_refusal(_loaded)
    if canary:
        return canary, repairable, detail
    if await store.own_version(_names(), password=_password(), extra={}) > boundary.ENTITY_VERSION:
        # The key canary stays mandatory; the newer build owns its changed catalog and grants.
        return "", False, ""
    wanted = settings.ch_profile_analyst
    if wanted and wanted not in await store.own_profiles(password=_password(), extra={}):
        # Written without it: by a replica with another value, or by `loom ch-setup` run
        # where it is unset. A write repairs it.
        return "insights.query does not run under LOOM_CH_PROFILE_ANALYST", True, ""

    def probe_scope() -> dict[str, Any]:
        # One query id per statement: a statement still running past its
        # client deadline must not hold the id the next one is sent with.
        return _scope_extra(boundary.CANARY_ORG, [boundary.PROBE_NAMESPACE])

    for t in boundary.TABLES:
        # Every allowlisted table's sort key leads with (org, namespace), which its
        # policy, or an event view's signed predicate, reads, so this count reads
        # a granule or so, however large the table.
        # The probe's scope holds no row: a row counted here means a policy Loom
        # did not write widens what the analyst reads.
        try:
            admitted = await store.count_rows(t.name, password=_password(), extra=probe_scope())
        except Exception as e:
            if error_code(e) == boundary.ACCESS_DENIED:
                return f"{boundary.ANALYST_USER} lacks its grants on {t.name}", True, ""
            if _no_answer(e):
                raise
            # A cap the count hit: no policy narrows the table to the empty scope.
            cause, _ = shown_cause(e)
            return (
                f"{t.name}'s count in the probe's empty scope failed with {cause}: "
                f"{boundary.ANALYST_USER} may have no scope policy on it",
                True,
                error_line(e),
            )
        if admitted:
            # Seen as the analyst, a missing policy (under the server default a
            # user with none reads every row) and a widening one look alike, so
            # a write is tried; what it leaves is a policy for an admin to drop.
            return (
                f"{t.name} admits rows in the probe's empty scope: {boundary.ANALYST_USER} has no "
                "scope policy on it, or a row policy Loom did not write widens it",
                True,
                "",
            )
    for shown in store.REFUSED_READS:
        try:
            await store.read_refused(shown, password=_password(), extra=probe_scope())
        except Exception as e:  # a refusal (497) is the expected answer
            if error_code(e) == boundary.ACCESS_DENIED:
                continue
            if _no_answer(e):
                raise  # no answer about the grant
            cause, _ = shown_cause(e)
            return (
                f"{boundary.ANALYST_USER} was not refused {shown}: {cause}",
                False,
                error_line(e),
            )
        return f"{boundary.ANALYST_USER} may read {shown}: its grants are too wide", True, ""
    for table in [*(t.name for t in boundary.TABLES), boundary.CANARY_TABLE]:
        if not await _signed_only(table):
            problem = f"{boundary.ANALYST_USER} reads {table} unsigned: it has no scope policy"
            return problem, True, ""
    granted = await store.own_grants(password=_password(), extra={})
    if extra_grants := sorted(granted - boundary.allowed_columns()):
        # The grants can name other databases and tables: they go to the log only.
        return (
            f"{boundary.ANALYST_USER} holds grants outside the allowlist",
            True,
            f"grants: {extra_grants[:5]}",
        )
    return "", False, ""


async def _signed_only(table: str) -> bool:
    """Whether a read of the table fails without the scope settings, as one
    under Loom's scope policy does. Any other failure is raised."""
    try:
        await store.read_unsigned(table, password=_password())
    except Exception as e:
        if error_code(e) == store.UNKNOWN_SETTING:
            return True
        if _no_answer(e):
            raise
        return False  # read, or refused another way: not under the scope policy
    return False


def _json_value(value: Any) -> Any:
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, UUID | Decimal | IPv4Address | IPv6Address):
        return str(value)
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, list | tuple):
        return [_json_value(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _json_value(v) for k, v in value.items()}
    return str(value)


def _refusal(e: BaseException) -> ValidationError | None:
    """A 422 quoting ClickHouse for an error the statement caused, else None.
    A message that names the scope settings may quote a row policy, whose
    text holds the scope key, so it is never quoted."""
    code = error_code(e)
    if code not in _STATEMENT_CODES:
        return None
    # A 241 here is the statement's own memory cap: the client answers the server's or the
    # user's memory running short as OverloadedError.
    text = str(e)
    quotes_scope = any(f"{p}loom_" in text for p in boundary.SETTING_PREFIXES)
    if quotes_scope or boundary.KEY_LITERAL.search(text):
        return ValidationError(
            f"ClickHouse refused the statement (code {code}) while checking the analysis "
            "scope; a statement must not set the scope settings"
        )
    if code in {158, 159, 241, 307, 396}:
        return ValidationError(
            f"the statement needs more rows, time or memory than one analysis may use "
            f"({error_line(e)}); add a time or key filter, aggregate, or lower the limit"
        )
    return ValidationError(f"ClickHouse refused the statement: {error_line(e, 400)}")


async def handle_insights_query(input: InsightsQueryInput) -> InsightsQueryOutput:
    """Run one read-only statement as the analyst user, held to the request's
    org and namespace by ClickHouse's row policies."""
    if (input.org, input.namespace) == (boundary.CANARY_ORG, boundary.CANARY_NAMESPACE):
        raise ValidationError("the empty org and namespace are reserved for the analysis probe")
    if "," in input.namespace:
        raise ValidationError("a namespace name cannot hold a comma")
    if not settings.ch_users_per_statement():
        raise AnalysisUnavailableError(
            "insights.query runs each statement as the analyst ClickHouse user, which chDB "
            "(Loom Lite) cannot do: it needs the full server"
        )
    if _ready is None:
        raise OverloadedError(
            "insights.query has no probe answer on this replica yet, or its last probe got "
            "no answer from ClickHouse",
            retry_after_s=5,
        )
    if _ready is not True:
        raise AnalysisUnavailableError(
            "the analyst ClickHouse user is not ready on this replica; `loom doctor` names "
            "the cause and the fix"
        )
    if _running.get(input.org, 0) >= int(settings.ch_analysis_max_concurrent_per_org):
        raise RateLimitedError(
            "this org already runs as many analysis statements as it may at once; retry"
        )
    if sum(_running.values()) + int(_probe_waiting) >= int(settings.ch_analysis_max_concurrent):
        raise RateLimitedError(_ANALYST_BUSY)
    _running[input.org] = _running.get(input.org, 0) + 1
    try:
        return await _run(input)
    finally:
        _running[input.org] -= 1
        if not _running[input.org]:
            del _running[input.org]


async def _run(input: InsightsQueryInput) -> InsightsQueryOutput:
    limit = min(input.limit, int(settings.ch_analysis_max_result_rows))
    specs = doc_sets.checked(input)
    statement = doc_sets.statement_of(input.sql, specs)
    sets = None
    if specs:
        sets = await doc_sets.resolve(input.org, input.namespace, specs, form=_set_form())
    sql = boundary.wrap_statement(statement, limit, ctes=sets.ctes if sets else ())
    extra = _scope_extra(input.org, [input.namespace])
    try:
        # The client waits a little past this replica's time cap, so ClickHouse's
        # own timeout answers first. During a roll that raises the stored cap,
        # a statement can outlive its call by the difference.
        with statement_timeout(float(settings.ch_analysis_max_execution_s) + 5):
            names, types, rows = await store.run_statement(
                sql,
                password=_password(),
                extra=extra,
                params=sets.params if sets else None,
                external_data=sets.external if sets else None,
            )
    except Exception as e:
        code = error_code(e)
        if code == _AUTHENTICATION_FAILED:
            raise AnalysisUnavailableError(
                "the analyst user refuses this replica's password; `loom doctor` names the fix"
            ) from None
        if code == _TOO_MANY_SIMULTANEOUS_QUERIES:
            raise RateLimitedError(_ANALYST_BUSY) from None
        refusal = _refusal(e)
        if refusal is None:
            raise
        raise refusal from None
    truncated = len(rows) > limit
    rows = rows[:limit]
    return InsightsQueryOutput(
        columns=[AnalysisColumn(name=n, type=t) for n, t in zip(names, types, strict=True)],
        rows=[[_json_value(v) for v in row] for row in rows],
        row_count=len(rows),
        truncated=truncated,
        sql_digest=text_digest(statement),
        doc_sets=sets.reports if sets else [],
        statement=statement if sets else "",
        coverage=sets.coverage if sets else None,
    )


def _set_form() -> DocSetForm:
    """The form this replica's document sets take, or the refusal of a call with sets:
    OVERLOADED before the probe answered, unavailable when the analyst user reads
    neither form."""
    if _doc_set_form is None:
        raise OverloadedError(
            "doc_sets are not ready yet: retry in a few seconds, or run the statement "
            "without doc_sets",
            retry_after_s=5,
        )
    if _doc_set_form == "none":
        raise AnalysisUnavailableError(
            "doc_sets are unavailable here: run the statement without doc_sets, or ask an "
            "operator to act on the health finding analysis_doc_sets_unavailable"
        )
    return _doc_set_form


async def handle_insights_catalog(input: InsightsCatalogInput) -> InsightsCatalogOutput:
    """The allowlisted tables and the caps a statement runs under."""
    del input  # the allowlist is the same for every namespace
    return InsightsCatalogOutput(
        tables=[
            CatalogTable(
                name=t.name,
                comment=t.comment,
                notes=t.notes,
                columns=[
                    CatalogColumn(name=c.name, type=c.type, comment=c.comment) for c in t.columns
                ],
            )
            for t in boundary.TABLES
        ],
        max_result_rows=int(settings.ch_analysis_max_result_rows),
        max_execution_s=float(settings.ch_analysis_max_execution_s),
        max_rows_to_read=int(settings.ch_analysis_max_rows_to_read),
    )


__all__ = [
    "analysis_state",
    "doc_set_form",
    "entity_statements",
    "handle_insights_catalog",
    "handle_insights_query",
    "provision",
    "shown_cause",
    "start_probe_loop",
]
