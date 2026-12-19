"""ops.* handlers: the operator health checks, the projection-failure queue
and the deployment catalogue (server/insights/api/models_ops.py has the wire models)."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Literal

from server.core.errors import caller_text
from server.core.paths import SCHEMA_SQL
from server.core.read_envelope import NextCall
from server.insights.api.models_ops import (
    ExtractorRoute,
    OpCapability,
    OpsCapabilitiesInput,
    OpsCapabilitiesOutput,
    OpsHealthCheck,
    OpsHealthInput,
    OpsHealthOutput,
    OrgRead,
    ProjectionFailureListInput,
    ProjectionFailureListOutput,
    ProjectionFailureResolveInput,
    ProjectionFailureResolveOutput,
    ProjectionFailureRetryInput,
    ProjectionFailureRetryOutput,
    ProjectionFailureRetryRow,
    ProjectionFailureRow,
)
from server.insights.app.incidents import org_whole_read
from server.insights.store import ops as ops_store
from server.knowledge.domain.session_refs import GAP_EXTRACTION_OFF
from server.memory.app.projection_failures import ABANDONED_SEP, TEXT_REASON

if TYPE_CHECKING:
    from server.embedding.embedder import SavedEmbedder

log = logging.getLogger(__name__)

# The parts check fails before inserts do. ClickHouse refuses
# an INSERT at parts_to_throw_insert (3000 by default, the Cloud ceiling too);
# a table at 90 % of it is already in trouble.
PARTS_THROW_DEFAULT = 3000
PARTS_FAIL_AT = int(PARTS_THROW_DEFAULT * 0.9)
PARTS_WARN_AT = int(PARTS_THROW_DEFAULT * 0.5)

REQUIRED_SCHEMA_COLUMNS: dict[str, tuple[str, ...]] = {
    "memory_embeddings": (
        "org",
        "namespace",
        "agent",
        "user_id",
        "session_id",
        "memory_key",
        "memory_type",
        "scope",
        "content_excerpt",
        "embedding_model",
        "embedding_dim",
        "embedding",
        "memory_key_embedding",
        "memory_key_embedding_dim",
        "content_excerpt_lc",
        "content_excerpt_stem",
        "content_excerpt_lemma",
        "tags",
        "status",
        "confidence",
        "temporal_anchor",
        "valid_at",
        "reinforcement_count",
        "last_reinforced_at",
        "mentioned_at",
        "source_resource_id",
    ),
    "memory_chunks": (
        "org",
        "namespace",
        "agent",
        "session_id",
        "chunk_index",
        "content_sha256",
        "content",
        "embedding",
        "embedding_model",
        "embedding_dim",
        "parent_memory_key",
        "line_start",
        "line_end",
        "modality",
        "caption",
        "source_url",
        "source_local_path",
    ),
    "memory_chunk_sources": (
        "org",
        "namespace",
        "agent",
        "session_id",
        "chunk_index",
        "content_sha256",
        "memory_key",
        "evidence_id",
        "line_start",
        "line_end",
        "created_at",
        "tombstoned_at",
    ),
    "entity_edges": (
        "org",
        "namespace",
        "entity_a",
        "entity_b",
        "co_occur",
        "last_seen",
        "valid_from",
        "valid_to",
    ),
    "entity_canonical_map": (
        "org",
        "namespace",
        "mention_text",
        "canonical_text",
        "confidence",
        "strategy",
        "evidence_count",
        "created_at",
        "updated_at",
        "tombstoned_at",
        "version",
    ),
    "entity_triples": (
        "org",
        "namespace",
        "subject",
        "relation",
        "object",
        "co_occur",
        "last_seen",
        "confidence",
        "adapter_name",
        "valid_from",
        "valid_to",
    ),
    "derived_facts": (
        "org",
        "namespace",
        "agent",
        "user_id",
        "memory_key",
        "subject",
        "predicate",
        "object",
        "category",
        "numeric_value",
        "unit",
        "occurred_at",
        "session_id",
        "confidence",
        "created_at",
    ),
    "categories": (
        "org",
        "namespace",
        "category_id",
        "name",
        "description",
        "summary",
        "embedding",
        "embedding_model",
        "embedding_dim",
        "version",
        "created_at",
        "tombstoned_at",
    ),
    "memory_categories": (
        "org",
        "namespace",
        "memory_key",
        "category_id",
        "created_at",
        "tombstoned_at",
    ),
    "memory_evidence": (
        "evidence_id",
        "org",
        "namespace",
        "agent",
        "user_id",
        "session_id",
        "run_id",
        "source_type",
        "role",
        "actor",
        "content",
        "content_sha256",
        "source_resource_id",
        "observed_at",
        "created_at",
        "metadata",
        "tombstoned_at",
    ),
    "memory_belief_sources": (
        "org",
        "namespace",
        "memory_key",
        "memory_id",
        "evidence_id",
        "support_type",
        "char_start",
        "char_end",
        "created_at",
        "tombstoned_at",
    ),
    "working_memory": (
        "org",
        "namespace",
        "agent",
        "user_id",
        "session_id",
        "run_id",
        "block_key",
        "content",
        "char_limit",
        "created_at",
        "updated_at",
        "tombstoned_at",
        "version",
    ),
    "memory_schemas": (
        "schema_id",
        "org",
        "namespace",
        "name",
        "description",
        "status",
        "version",
        "created_at",
        "created_by",
        "tombstoned_at",
    ),
    "memory_schema_fields": (
        "org",
        "namespace",
        "schema_id",
        "field_name",
        "field_type",
        "required",
        "enum_values",
        "description",
        "version",
        "created_at",
        "tombstoned_at",
    ),
    "memory_records": (
        "record_id",
        "org",
        "namespace",
        "schema_id",
        "schema_name",
        "memory_key",
        "memory_id",
        "identity_agent",
        "user_id",
        "session_id",
        "record_json",
        "status",
        "valid_at",
        "valid_to",
        "version",
        "created_at",
        "updated_at",
        "tombstoned_at",
    ),
    "memory_record_conflicts": (
        "org",
        "namespace",
        "schema_name",
        "memory_key",
        "field_name",
        "prior_value",
        "incoming_value",
        "prior_record_id",
        "incoming_record_id",
        "prior_memory_id",
        "incoming_memory_id",
        "detected_at",
        "resolved_at",
        "version",
        "tombstoned_at",
    ),
    "memory_record_fields": (
        "org",
        "namespace",
        "schema_name",
        "record_id",
        "field_name",
        "field_type",
        "value_string",
        "value_number",
        "value_bool",
        "value_state",
        "evidence_id",
        "version",
        "created_at",
        "tombstoned_at",
    ),
    "memory_projection_failures": (
        "failure_id",
        "org",
        "namespace",
        "agent",
        "projection",
        "source_operation",
        "source_resource_id",
        "memory_keys",
        "error_type",
        "error_message",
        "payload",
        "status",
        "created_at",
        "resolved_at",
    ),
}


def _schema_columns(schema: str, table: str) -> set[str]:
    """Extract column names for one `loom.<table>` block in schema.sql."""

    marker = f"-- loom.{table}\n"
    start = schema.find(marker)
    if start < 0:
        return set()
    engine = schema.find("\nENGINE =", start)
    if engine < 0:
        return set()
    block = schema[start:engine]
    columns: set[str] = set()
    for line in block.splitlines():
        stripped = line.strip()
        if stripped.startswith("`"):
            columns.add(stripped.split("`", 2)[1])
    return columns


def _read_schema_sql() -> str:
    """Read the canonical schema dump. Sync; callers wrap in asyncio.to_thread."""

    return SCHEMA_SQL.read_text()


async def _clickhouse_parts_check(ch: Any) -> OpsHealthCheck:
    """Parts and the merges that should be shrinking them.
    A merge that failed in the last quarter hour, or a table within 10 % of
    parts_to_throw_insert, is `fail` with the error code and the repair; half
    of the limit is `warn`; a quiet store is `ok`. A read failure of
    system.parts is `fail` too — the check that cannot run is not a check.
    system.part_log is replica-local and does not exist on a fresh server
    until its first flush, so its read is guarded on its own: absent means
    "no failures seen", said in `data["part_log"]`, never a failure."""

    try:
        parts = await ops_store.active_parts_by_table(ch=ch)
        max_parts = max((int(r["parts"]) for r in parts), default=0)
        # A merge that keeps failing is the failure, the part count is its
        # symptom: merges dying on a skip index the server cannot build only
        # show up as a part-count "warn" until every INSERT is refused. Failed merges in
        # the last quarter hour, or a table within reach of parts_to_throw_insert (3000
        # by default), fail here.
        part_log = "read"
        try:
            failed = await ops_store.failed_merges_15m(ch=ch)
        except Exception as e:  # noqa: BLE001 — a fresh server has no part_log yet (UNKNOWN_TABLE 60)
            failed = []
            log.info("ops.health: system.part_log not read: %s: %s", type(e).__name__, e)
            part_log = f"absent: {caller_text(e)}"
        near_throw = [r for r in parts if int(r["parts"]) >= PARTS_FAIL_AT]
        status: Literal["ok", "warn", "fail"]
        if failed or near_throw:
            status = "fail"
            worst = failed[0] if failed else None
            detail = (
                f"{int(worst['failures'])} failed merges on loom.{worst['table']} in 15 min "
                f"(error code {int(worst['error_code'])})"
                if worst
                else f"{near_throw[0]['table']} has {int(near_throw[0]['parts'])} active parts "
                f"(inserts refused at {PARTS_THROW_DEFAULT})"
            )
            repair = (
                "merges are failing: read system.part_log for the exception; a skip index the "
                "server cannot build is excluded with ALTER TABLE … MODIFY SETTING "
                "exclude_materialize_skip_indexes_on_merge (for loom.chunks' content_text or "
                "context_text, set LOOM_KNOWLEDGE_TEXT_INDEX_MERGES=false and run loom "
                "migrate); parts near the insert limit refuse writes with TOO_MANY_PARTS"
            )
        else:
            status = "ok" if max_parts < PARTS_WARN_AT else "warn"
            detail = f"max active parts per loom table = {max_parts}"
            repair = (
                f"half-way to parts_to_throw_insert ({PARTS_THROW_DEFAULT}): review insert "
                "batching / async inserts for high-part tables, and check system.part_log "
                "for merges that fail"
                if max_parts >= PARTS_WARN_AT
                else ""
            )
        return OpsHealthCheck(
            name="clickhouse_parts",
            status=status,
            detail=detail,
            data={"top_tables": parts, "failed_merges": failed, "part_log": part_log},
            repair=repair,
        )
    except Exception as e:  # noqa: BLE001 — an unreadable system.parts is a fail check, never raised
        return OpsHealthCheck(
            name="clickhouse_parts",
            status="fail",
            detail=_probe_error("clickhouse_parts", e),
            repair="check system.parts permissions",
        )


# Memory search's text indexes (migration 275). Parts written before it lack them until
# scripts/ops/materialize_partitions.py builds them.
MEMORY_TEXT_INDEXES = {
    "content_excerpt_text": "content_excerpt_lc",
    "content_excerpt_stem_text": "content_excerpt_stem",
    "content_excerpt_lemma_text": "content_excerpt_lemma",
}
MEMORY_TEXT_BUILD_COMMAND = (
    "python -P -m scripts.ops.materialize_partitions --table memory_embeddings"
    " --index content_excerpt_text --index content_excerpt_stem_text"
    " --index content_excerpt_lemma_text --yes"
)


async def _memory_text_index_check(ch: Any) -> OpsHealthCheck:
    """`warn` while an active part of loom.memory_embeddings lacks one of memory search's
    text indexes: memory.search's lexical pool reads such a part whole."""
    try:
        lacking = await ops_store.parts_lacking("memory_embeddings", MEMORY_TEXT_INDEXES, ch=ch)
    except Exception as e:  # noqa: BLE001 — a failing probe is a fail check; the others still run
        return OpsHealthCheck(
            name="memory_text_indexes",
            status="fail",
            detail=_probe_error("memory_text_indexes", e),
            repair="check SELECT on loom.memory_embeddings and migration 275",
        )
    gaps = {name: n for name, n in lacking.items() if n}
    return OpsHealthCheck(
        name="memory_text_indexes",
        status="warn" if gaps else "ok",
        detail=(
            "partial: memory word search — old parts of loom.memory_embeddings lack "
            + ", ".join(f"{name} ({n})" for name, n in gaps.items())
            if gaps
            else "every part of loom.memory_embeddings carries memory search's text indexes"
        ),
        data={"parts_lacking": lacking},
        repair=f"build them out of band: {MEMORY_TEXT_BUILD_COMMAND}" if gaps else "",
    )


# Session search's text indexes (migration 199), per table. Parts written before it lack
# them until scripts/ops/materialize_partitions.py builds them.
SESSION_TEXT_INDEXES = {
    "conversations": {"content_text": "lowerUTF8(content)"},
    "memory_evidence": {"content_lc_text": "content_lc"},
}
SESSION_BUILD_COMMANDS = (
    "python -P -m scripts.ops.materialize_partitions --table conversations"
    " --index content_text --yes",
    "python -P -m scripts.ops.materialize_partitions --table memory_evidence"
    " --index content_lc_text --yes",
)


# Where the saved configuration serves and does not open: what the session line says.
UNOPENED_GAP = (
    "not checked: session search by meaning — the configuration saved in Settings → Models "
    "& keys serves, and this environment's LOOM_JWT_SECRET does not open it",
    "run loom doctor with the LOOM_JWT_SECRET that configuration was saved under, which a "
    "server needs to start too",
)


# Where which configuration serves could not be read and the settings read here embed:
# the line's detail names what stopped the read.
UNREAD_REPAIR = "run loom doctor again once it can read the saved model configurations"


def _meaning_gap(
    models_served: bool | None, saved: SavedEmbedder | None, *, unread: str, refused: str
) -> tuple[str, str] | None:
    """The detail and repair of the `session_search` line for no search by meaning, whose
    repair is the fix of the problem that names the cause, or how to check what is not
    checked; None when the served embedder embeds by meaning. The gateway check refuses
    the saved configuration (`refused`): model work is held, whatever the embedder, with
    the fix of `model_configuration_refused`. The settings read here serve
    (`models_served` True): their embedder (`_no_meaning`). A committed saved
    configuration serves instead (False): its embedder as `loom doctor` read it
    (`saved`), or, where its envelope does not open, search by meaning is not checked.
    Which serves could not be read (None, for the reason `unread`): not checked whatever
    the settings read here embed, as a saved configuration may replace them; the repair
    names the problem line where they do not embed by meaning."""
    from server.embedding.embedder import saved_embedder_gap
    from server.observability.problems import MODEL_CONFIGURATION_REFUSED_FIX

    if refused:
        return (
            "unavailable: session search by meaning — the configuration saved in Settings → "
            "Models & keys is not applied, and model work is held "
            "(model_configuration_refused)",
            MODEL_CONFIGURATION_REFUSED_FIX,
        )
    if models_served is False:
        if saved is None:
            return UNOPENED_GAP
        if (gap := saved_embedder_gap(saved)) is None:
            return None
        _, cause, fix = gap
        return f"unavailable: session search by meaning — {cause}", fix
    found = _no_meaning()
    if models_served is None:
        why = f": {unread}" if unread else ""
        return (
            "not checked: session search by meaning — which model configuration serves could "
            f"not be read{why}",
            f"see the problem:{found[0]} line" if found else UNREAD_REPAIR,
        )
    if found is None:
        return None
    _, cause, fix = found
    return f"unavailable: session search by meaning — {cause}", fix


def _no_meaning() -> tuple[str, str, str] | None:
    """Why the configured embedder does not embed by meaning, as the code of the problem
    that names it, the cause and that problem's fix: the fake serves (`embedder_is_fake`),
    or it cannot embed (`cannot_embed`). None when it does, and for a model name no
    provider serves, whose build fails with its own error."""
    from server.embedding.embedder import (
        FAKE_EMBEDDER_FIX,
        LOCAL_EXTRA_FIX,
        KeysMissing,
        LocalExtraMissing,
        cannot_embed,
        embedder_is_fake,
        local_extra_missing_reason,
        missing_key_fix,
        missing_key_reason,
        provider_for,
    )
    from server.settings import settings

    model = settings.embedding_model
    if embedder_is_fake():
        stub = "the fake n-gram stub, which ranks by character overlap"
        return "fake_embedder", f"LOOM_EMBEDDING_MODEL={model} is {stub}", FAKE_EMBEDDER_FIX
    try:
        reason = cannot_embed(provider_for(model))
    except ValueError:
        return None
    if isinstance(reason, KeysMissing):
        cause = f"{missing_key_reason(model, reason.keys)}, which is not set"
        return "embedder_key_missing", cause, missing_key_fix(reason.keys)
    if isinstance(reason, LocalExtraMissing):
        return "local_embedder_extra_missing", local_extra_missing_reason(model), LOCAL_EXTRA_FIX
    return None


async def session_search_checks(
    ch: Any,
    *,
    models_served: bool | None = True,
    saved_embedder: SavedEmbedder | None = None,
    models_unread: str = "",
    refused: str = "",
) -> list[OpsHealthCheck]:
    """The gaps in past-session search, a `warn` check named `session_search` each: the
    extraction worker is off (it writes the turns a client sends with `defer`, the only
    ones a namespace keeps with recording off; a fake LLM still writes them), no search by
    meaning, or old parts without the text indexes (word search reads them whole). One
    `ok` check when there is none. `ops.health` and `loom doctor` print them.

    No search by meaning: the fake embedder serves, with the `fake_embedder` problem's fix,
    or the embedder cannot embed, as its key or the fastembed package is missing, with the
    fix of `embedder_key_missing` or `local_embedder_extra_missing`. A running server can
    serve one that cannot embed, as only the boot refuses it: a replica applies a
    refreshed saved configuration, or a reset another replica accepted, with no such
    check. Each call that builds the embedder then fails: without the key it raises
    `EmbedderKeyMissing`, which a request answers as PROVIDER_REFUSED (503), and without
    the package the local embedder's ImportError, which a request answers as
    INTERNAL_ERROR (500). Each line names the cause, as the settings read here are known;
    a client that sees only `/v1/health`'s `fake_embedding` prints `GAP_NO_EMBEDDER`
    instead.

    `models_served` says whether the settings read here are the ones the deployment
    serves, as a server's are. `loom doctor` grades the environment's and passes what
    `_doctor_models_served()` read, with the saved configuration's embedder
    (`saved_embedder`) where that serves instead, or why it could not read which
    (`models_unread`). `refused` is why the gateway check refuses the saved
    configuration ('' when it does not): `provider_runtime.refused_configuration()` in a
    server, the doctor's own check in `loom doctor`. `_meaning_gap` reads them."""
    from server.settings import settings

    def gap(detail: str, repair: str, **data: Any) -> OpsHealthCheck:
        return OpsHealthCheck(
            name="session_search", status="warn", detail=detail, data=data, repair=repair
        )

    checks = []
    if not settings.extraction_queue_enabled:
        checks.append(gap(GAP_EXTRACTION_OFF, "set LOOM_EXTRACTION_QUEUE_ENABLED=true"))
    if meaning := _meaning_gap(
        models_served, saved_embedder, unread=models_unread, refused=refused
    ):
        checks.append(gap(*meaning))
    try:
        lacking = {
            table: await ops_store.parts_lacking(table, indexes, ch=ch)
            for table, indexes in SESSION_TEXT_INDEXES.items()
        }
    except Exception as e:  # noqa: BLE001 — a failing probe is a fail check; the others still run
        checks.append(
            OpsHealthCheck(
                name="session_search",
                status="fail",
                detail=_probe_error("session_search", e),
                repair="check SELECT on "
                + ", ".join(f"loom.{table}" for table in SESSION_TEXT_INDEXES)
                + " and migration 199",
            )
        )
        return checks
    old_parts = sum(n for by_index in lacking.values() for n in by_index.values())
    if old_parts:
        checks.append(
            gap(
                f"partial: session word search — {old_parts} old parts not indexed yet; "
                "the Loom operator runs scripts/ops/materialize_partitions.py",
                "build them out of band: " + "; then ".join(SESSION_BUILD_COMMANDS),
                parts_lacking=lacking,
            )
        )
    if checks:
        return checks
    return [
        OpsHealthCheck(
            name="session_search",
            status="ok",
            detail="session search reads recorded and kept turns by words and by meaning",
        )
    ]


def _probe_error(check: str, e: Exception) -> str:
    """A failed probe's detail: `caller_text(e)`. The driver's text can carry a
    statement or the server's address, so it is logged."""
    log.warning("ops.health: the %s probe failed: %s: %s", check, type(e).__name__, e)
    return caller_text(e)


def _not_counted(name: str, read: OrgRead) -> OpsHealthCheck:
    """A whole-org count left out for a caller that does not read the org whole
    (`not_permitted`), or whose reach could not be told (`unread`)."""
    return OpsHealthCheck(
        name=name,
        status="warn",
        detail=f"not counted for the whole org ({read})",
        data={"read": read},
        repair="name a namespace" if read == "not_permitted" else "retry",
    )


async def handle_ops_health(input: OpsHealthInput) -> OpsHealthOutput:
    """Run the deployment's self-checks (schema contracts, embedding stubs, ClickHouse parts,
    op mix, procedure plane, workers) and report each as ok, warn or fail. With a
    `namespace`, its counts are that namespace's: read only where the gate admits the
    caller there, so a restricted namespace or a repository needs its own grant. With
    none, they are the whole org's, counted only for a caller that reads the org whole
    (`incidents.org_whole_read`): one that reads part of it could subtract the namespaces
    it reads. Any other caller gets each as not counted (`_not_counted`), which `overall`
    leaves out when the caller may not read the org (`not_permitted`), since its own reach
    is no health problem, and counts as a warning when its reach could not be told
    (`unread`), a read that failed."""
    import asyncio

    from server.auth.authz import check_authorized, is_platform_admin
    from server.auth.context import current_auth
    from server.core.ch import get_client
    from server.core.errors import AuthInsufficientError
    from server.insights.app.provider_runtime import refused_configuration
    from server.memory.app.snapshot_rows import persisted_columns
    from server.operations.base import Role
    from server.workers.status import get_registry, shown_worker_row

    if input.namespace:
        try:
            await check_authorized(current_auth(), Role.VIEWER, input.org, input.namespace)
        except PermissionError as e:
            raise AuthInsufficientError(str(e)) from e
    counted: OrgRead = "read" if input.namespace else (await org_whole_read(input.org))[0]
    ch = get_client()
    checks: list[OpsHealthCheck] = []

    # Schema contract: canonical dump must include every RMT mirror column.
    schema = await asyncio.to_thread(_read_schema_sql)
    memory_columns = _schema_columns(schema, "memory")
    missing = [c for c in persisted_columns() if c not in memory_columns]
    checks.append(
        OpsHealthCheck(
            name="memory_schema_contract",
            status="ok" if not missing else "fail",
            detail="loom.memory persisted columns match schema dump"
            if not missing
            else "schema dump is missing memory mirror columns",
            data={"missing_columns": missing},
            repair="run make schema-dump && make schema-check" if missing else "",
        )
    )

    missing_by_table: dict[str, list[str]] = {}
    for table, columns in REQUIRED_SCHEMA_COLUMNS.items():
        present = _schema_columns(schema, table)
        if not present:
            missing_by_table[table] = list(columns)
            continue
        missing_cols = [c for c in columns if c not in present]
        if missing_cols:
            missing_by_table[table] = missing_cols
    checks.append(
        OpsHealthCheck(
            name="schema_contracts",
            status="ok" if not missing_by_table else "fail",
            detail="high-risk tables/columns match schema dump"
            if not missing_by_table
            else "schema dump is missing high-risk tables or columns",
            data={"missing_by_table": missing_by_table},
            repair="run migrations, then make schema-dump && make schema-check"
            if missing_by_table
            else "",
        )
    )

    if counted != "read":
        checks.append(_not_counted("embedding_stubs", counted))
    else:
        try:
            n_stubs = await ops_store.embedding_stub_count(input.org, input.namespace, ch=ch)
            checks.append(
                OpsHealthCheck(
                    name="embedding_stubs",
                    status="ok" if n_stubs == 0 else "warn",
                    detail=f"{n_stubs} memory embedding stubs pending",
                    data={"pending": n_stubs},
                    repair="check embedding_worker status or run a backfill pass"
                    if n_stubs
                    else "",
                )
            )
        except Exception as e:  # noqa: BLE001 — a failing probe is a fail check; the others still run
            checks.append(
                OpsHealthCheck(
                    name="embedding_stubs",
                    status="fail",
                    detail=_probe_error("embedding_stubs", e),
                    repair="check loom.memory_embeddings schema and worker logs",
                )
            )

    checks.append(await _clickhouse_parts_check(ch))
    checks.append(await _memory_text_index_check(ch))
    checks.extend(await session_search_checks(ch, refused=refused_configuration()))

    if counted != "read":
        checks.append(_not_counted("op_mix", counted))
    else:
        try:
            from server.insights.app import op_mix as _op_mix
            from server.settings import settings as _settings

            mix = await _op_mix.op_mix(
                ch,
                org=input.org,
                namespace=input.namespace,
                window_days=_settings.ops_op_mix_window_days,
            )
            status, detail, repair = _op_mix.assess(
                mix,
                reads_per_write_warn=_settings.ops_op_mix_reads_per_write_warn,
                update_share_warn=_settings.ops_op_mix_update_share_warn,
                min_writes=_settings.ops_op_mix_min_writes,
            )
            checks.append(
                OpsHealthCheck(
                    name="op_mix", status=status, detail=detail, data=mix.as_data(), repair=repair
                )
            )
        except Exception as e:  # noqa: BLE001 — a failing probe is a fail check; the others still run
            checks.append(
                OpsHealthCheck(
                    name="op_mix",
                    status="fail",
                    detail=_probe_error("op_mix", e),
                    repair="check loom.agent_events (operation, success, agent columns)",
                )
            )

    if counted != "read":
        checks.append(_not_counted("procedure_plane", counted))
    else:
        try:
            from server.memory.app import procedure_plane_health as _pp
            from server.settings import settings as _settings

            plane = await _pp.procedure_plane(
                ch,
                org=input.org,
                namespace=input.namespace,
                window_days=_settings.ops_procedure_plane_window_days,
            )
            status, detail, repair = _pp.assess(
                plane,
                min_packs=_settings.ops_procedure_plane_min_packs,
                retention_warn=_settings.ops_procedure_plane_retention_warn,
                min_pairs=_settings.ops_procedure_plane_min_pairs,
            )
            checks.append(
                OpsHealthCheck(
                    name="procedure_plane",
                    status=status,
                    detail=detail,
                    data=plane.as_data(),
                    repair=repair,
                )
            )
        except Exception as e:  # noqa: BLE001 — a failing probe is a fail check; the others still run
            checks.append(
                OpsHealthCheck(
                    name="procedure_plane",
                    status="fail",
                    detail=_probe_error("procedure_plane", e),
                    repair="check loom.procedure_runs and agent_events out_procedure_keys",
                )
            )

    # The registry is the process's, every org's passes in it: an org admin reads each
    # worker's error kind and its outcome's counts, never an error's text or a string
    # that names another org (`/v1/admin/workers.status` has those).
    worker_status = {name: shown_worker_row(row) for name, row in get_registry().snapshot().items()}
    failed_workers = [
        name for name, row in worker_status.items() if row.get("consecutive_failures", 0)
    ]
    checks.append(
        OpsHealthCheck(
            name="workers",
            status="ok" if not failed_workers else "warn",
            detail="workers healthy" if not failed_workers else "workers have recent failures",
            data={"failed_workers": failed_workers},
            repair="inspect worker logs and rerun the failed worker pass" if failed_workers else "",
        )
    )

    if is_platform_admin(current_auth()):
        checks.append(_governance_bypass_check())

    # A caller's own reach is no health problem: a count it may not read stays out.
    graded = [c for c in checks if c.data.get("read") != "not_permitted"]
    if any(c.status == "fail" for c in graded):
        overall: Literal["ok", "warn", "fail"] = "fail"
    elif any(c.status == "warn" for c in graded):
        overall = "warn"
    else:
        overall = "ok"
    return OpsHealthOutput(checks=checks, worker_status=worker_status, overall=overall)


def _governance_bypass_check() -> OpsHealthCheck:
    """This process's governance writes outside `governance_journal.governed_write`, and
    fields and values the inventory does not classify: code sites, table names and enum
    words of every org, so a platform admin's alone."""
    from server.core import governance_journal

    sites = governance_journal.bypasses()
    return OpsHealthCheck(
        name="governance_journal_bypass",
        status="fail" if sites else "ok",
        detail=(
            f"{len(sites)} governance write site(s) bypass the journal or write an "
            "unclassified field or value"
            if sites
            else "every governance write went through the journal"
        ),
        data={"sites": sites},
        repair=(
            "route each site's write through governance_journal.governed_write, or classify "
            "the field in server/core/governance_fields.py; for a value a per_value field "
            "does not list, add it to the field's values with its effect"
            if sites
            else ""
        ),
    )


def _shown_error_message(message: str, status: str, error_type: str) -> str:
    """A projection failure's message as the list shows it: a reason Loom recorded as
    text (`error_type` "-") whole, else only the reason a retry abandoned it with,
    so `""` on a row that is not abandoned. An exception's text can carry a statement
    or the server's address; `error_type` names its kind."""
    if error_type == TEXT_REASON:
        return message
    _, sep, reason = message.rpartition(ABANDONED_SEP)
    if sep and status == "abandoned":
        return f"abandoned: {reason}"
    return ""


def _projection_failure_row(row: Any) -> ProjectionFailureRow:
    return ProjectionFailureRow(
        failure_id=row.failure_id,
        org=row.org,
        namespace=row.namespace,
        agent=row.agent,
        projection=row.projection,
        source_operation=row.source_operation,
        source_resource_id=row.source_resource_id,
        memory_keys=row.memory_keys,
        error_type=row.error_type,
        error_message=_shown_error_message(row.error_message, row.status, row.error_type),
        payload=row.payload,
        status=row.status,
        created_at=row.created_at.isoformat() if row.created_at else None,
        resolved_at=row.resolved_at.isoformat() if row.resolved_at else None,
    )


async def handle_projection_failures_list(
    input: ProjectionFailureListInput,
) -> ProjectionFailureListOutput:
    """List recorded projection failures: derived rows (embeddings, graph edges, summaries) a write
    could not produce."""
    from server.auth.context import resolve_org_scope
    from server.memory.app.projection_failures import list_projection_failures

    # The op skips the transport's namespace gate, so the caller's org scope decides
    # which namespaces it reads: a restricted one it cannot read stays out, admins too.
    scope = await resolve_org_scope(input.org)
    rows = (
        await list_projection_failures(
            org=input.org,
            namespace=input.namespace,
            projection=input.projection,
            status=input.status,
            limit=input.limit,
            scope=scope,
        )
        if scope.accessible
        else []
    )
    out = [_projection_failure_row(row) for row in rows]
    return ProjectionFailureListOutput(rows=out, total=len(out))


async def handle_projection_failures_resolve(
    input: ProjectionFailureResolveInput,
) -> ProjectionFailureResolveOutput:
    """Mark projection failures resolved by id without retrying them."""
    from server.auth.context import resolve_org_scope
    from server.memory.app.projection_failures import mark_projection_failures_resolved

    scope = await resolve_org_scope(input.org)
    resolved = (
        await mark_projection_failures_resolved(
            org=input.org,
            failure_ids=input.failure_ids,
            scope=scope,
        )
        if scope.accessible
        else 0
    )
    return ProjectionFailureResolveOutput(resolved=resolved)


async def handle_projection_failures_retry(
    input: ProjectionFailureRetryInput,
) -> ProjectionFailureRetryOutput:
    """Retry open projection failures for a namespace, optionally one projection kind."""
    from server.auth.context import resolve_org_scope
    from server.memory.app.projection_failures import retry_projection_failures

    scope = await resolve_org_scope(input.org)
    results = (
        await retry_projection_failures(
            org=input.org,
            namespace=input.namespace,
            projection=input.projection,
            limit=input.limit,
            scope=scope,
        )
        if scope.accessible
        else []
    )
    rows = [
        ProjectionFailureRetryRow(
            failure_id=r.failure_id,
            projection=r.projection,
            retried=r.retried,
            resolved=r.resolved,
            abandoned=r.abandoned,
            reason=r.reason,
            error=r.error,
        )
        for r in results
    ]
    return ProjectionFailureRetryOutput(
        results=rows,
        retried=sum(1 for r in rows if r.retried),
        resolved=sum(1 for r in rows if r.resolved),
        abandoned=sum(1 for r in rows if r.abandoned),
    )


async def handle_ops_capabilities(input: OpsCapabilitiesInput) -> OpsCapabilitiesOutput:
    from server.knowledge.app import assigned_sources, extractors
    from server.observability import egress
    from server.observability.budgets import held_budget_ms
    from server.observability.consumer import current_consumer
    from server.operations.capabilities import capability_snapshot

    snap = capability_snapshot()
    routes = extractors.hidden_text_routes() or ()
    # the consumer this request resolves to (token claim, else the body's `consumer`, else
    # the subject class), as enforcement resolves it for every request
    consumer = current_consumer()

    def held(name: str, spec: dict[str, Any]) -> dict[str, Any]:
        shapes = spec["shape_budgets_p99_ms"]
        return {
            "held_budget_ms": held_budget_ms(name, spec["budget_p99_ms"], consumer=consumer),
            "held_shape_budgets_ms": {
                shape: held_budget_ms(name, ms, consumer=consumer) for shape, ms in shapes.items()
            },
        }

    after = input.cursor
    return OpsCapabilitiesOutput(
        build_commit=snap["build_commit"],
        schema_version=snap["schema_version"],
        ops=[
            OpCapability(name=name, **spec, **held(name, spec))
            for name, spec in snap["ops"].items()
            if after is None or name > after
        ],
        extractors=[
            ExtractorRoute(setting=r.setting, formats=list(r.formats), hidden_text=r.hidden_text)
            for r in routes
        ],
        hidden_text_unchecked=sorted(
            {f for r in routes if r.hidden_text is False for f in r.formats}
        ),
        egress=await egress.egress_state(),
        access_lists="enforced" if await assigned_sources.access_lists_stored() else "pending",
    )


def capabilities_resume(
    args: Mapping[str, Any], out: OpsCapabilitiesOutput, kept: int
) -> NextCall | None:
    """The `ops.capabilities` call that lists the ops after the first `kept` of `out`, for a
    reply cut to its budget; None when none was kept."""
    if kept < 1:
        return None
    return NextCall(op="ops.capabilities", arguments={**args, "cursor": out.ops[kept - 1].name})
