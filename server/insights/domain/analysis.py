"""The analysis boundary as data: the tables and columns `insights.query` may
read, and the ClickHouse access entities that hold a statement to them.

The boundary is the database user, never a parse of the statement. The user
`loom_analyst` gets column grants on the allowlist below and nothing else, a
settings profile that pins `readonly`, the caps and the overflow modes, and on
each physical allowlisted table a row policy that admits a row only when its `org`
and `namespace` match the request's signed custom settings. The event views
enforce the same signed scope and mask marked protected values.
Loom signs the scope
with HMAC-SHA256 under a random key the first boot made and every replica
reads (`loom.analysis_secrets`); the policy recomputes the HMAC inside
ClickHouse, so a statement that sets other scope settings reads no rows.
The profile forces `FINAL`, which ClickHouse applies before the row policy, so
a statement sees one live row per key.
docs/architecture/assistant.md has the reasoning and the isolation proof.

Pure: no I/O. `server.insights.store.analysis` runs the statements.
"""

from __future__ import annotations

import hashlib
import hmac
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import NamedTuple

from server.core.event_source import event_source
from server.core.naming import NAMESPACE_MAX_LEN, not_reserved_sql
from server.core.sql_literal import sql_string

# Bumped whenever the allowlist, the profile or the policy shape changes. The
# profile carries it, and a build writes the entities only when its version is
# at least the stored one, so during a rolling upgrade build N-1 never puts
# back its narrower grants over N's (`needs_rewrite`).
ENTITY_VERSION = 11

# ClickHouse server error codes.
BAD_ARGUMENTS = 36
PROFILE_MISSING = 180  # THERE_IS_NO_PROFILE
ACCESS_DENIED = 497

ANALYST_USER = "loom_analyst"
POLICY_NAME = "loom_analyst_scope"
CAPS_PROFILE = "loom_analyst_caps"
# A row policy on a table hides it from every user no policy names, unless the server's
# `users_without_row_policies_can_read_rows` is on; this one keeps every other user reading
# the table as before, whatever the server says. It goes on every table the analyst has a
# policy on: the allowlist, a retired table and the canary, so no table reads short for
# anyone else (the first attach's org scan refuses a table whose rows it cannot all read).
OTHERS_POLICY_NAME = "loom_analyst_others"
# Private physical tables keep a deny policy, so a partial grant reconciliation
# cannot make their rows available to the analyst.
REFUSED_TABLES: tuple[str, ...] = ("agent_events_private",)
EVENT_STORAGE_TABLES = ("agent_events", *REFUSED_TABLES)
EVENTS_VIEW = "analysis_agent_events"
ORDINARY_EVENTS_VIEW = "analysis_ordinary_agent_events"
EVENT_VIEWS = (ORDINARY_EVENTS_VIEW, EVENTS_VIEW)
# One row in a reserved scope, under a policy written last with the same key:
# the probe's signed read of it shows the policies accept this replica's key.
CANARY_TABLE = "analysis_canary"
CANARY_ORG = ""
CANARY_NAMESPACE = ""
# The probe's leak counts are signed for the canary's org and this namespace, one character
# longer than any call may name (`naming.sent_name_refusal`), so no row sits in that scope.
# The canary's own scope holds the deployment's outbound host refusal rows
# (`server/observability/egress.py`), which a count there would read, every one.
PROBE_NAMESPACE = "x" * (NAMESPACE_MAX_LEN + 1)
# Custom settings carry the scope and the profiles' stamps. A server takes
# one only under a prefix it names in custom_settings_prefixes: ClickHouse's
# default config names `SQL_`, ClickHouse Cloud `custom_`. Loom uses the first
# of these the server takes.
SETTING_PREFIXES = ("SQL_", "custom_")


@dataclass(frozen=True)
class SettingNames:
    """The custom settings the analysis uses, under one server's prefix."""

    prefix: str

    @property
    def org(self) -> str:
        return f"{self.prefix}loom_org"

    @property
    def ns(self) -> str:
        return f"{self.prefix}loom_ns"

    @property
    def exp(self) -> str:
        return f"{self.prefix}loom_exp"

    @property
    def sig(self) -> str:
        return f"{self.prefix}loom_sig"

    @property
    def version(self) -> str:
        return f"{self.prefix}loom_analyst_version"

    @property
    def digest(self) -> str:
        return f"{self.prefix}loom_analyst_digest"

    @property
    def caps_digest(self) -> str:
        """The caps profile's own stamp: the digest of the caps it holds."""
        return f"{self.prefix}loom_analyst_caps_digest"


# Logged statement text is cut to "(removed N characters)"; the formatted copy,
# which the cut misses, is not written. Cloud pins log_queries but not these.
LOG_TEXT_CUT = {"log_queries_cut_to_length": 1, "log_formatted_queries": 0}


def provisioning_settings(names: SettingNames) -> dict[str, str | int]:
    """Analyze signed views under an expired empty scope, only for their DDL query."""
    return {
        **LOG_TEXT_CUT,
        names.org: "",
        names.ns: "",
        names.exp: "0",
        names.sig: "",
    }


_BLOCK = 64  # SHA-256 block size, for HMAC's inner and outer pads


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    comment: str


@dataclass(frozen=True)
class Table:
    name: str
    comment: str
    # How to read it correctly: one row per key or per event, a sum to take.
    notes: str
    columns: tuple[Column, ...]
    # The rows the policy admits beside the scope, after FINAL: a row a
    # deletion or an erasure tombstoned is gone, as on every read path.
    live: str = "1"


def _c(name: str, type_: str, comment: str) -> Column:
    return Column(name, type_, comment)


_IDENTITY = (
    _c("org", "LowCardinality(String)", "the tenant; every row read is the caller's org"),
    _c("namespace", "LowCardinality(String)", "the namespace the row belongs to"),
)
_WRITER = (
    _c("agent", "LowCardinality(String)", "the agent that wrote the row"),
    _c("user_id", "String", "the end user the row is about, '-' for none"),
    _c("session_id", "String", "the session that wrote it, '-' for none"),
)

# Metadata only: no memory value, document text, prompt, query or request
# argument is granted. A question about content goes through memory.search,
# memory.ask or knowledge.search, which apply their own scope and sensitivity
# rules. Every table here is deleted from by the erasure saga or listed in the
# census as holding no memory content (tests/unit/test_analysis_boundary.py).
_EVENT_COLUMNS = (
    _c("ts", "DateTime64(3)", "when the call ended"),
    *_IDENTITY,
    *_WRITER,
    _c("run_id", "String", "the run the call belonged to"),
    _c("prompt_id", "String", "the client's prompt id, '' when it declared none"),
    _c("tool_call_id", "String", "the client's tool-call id, '' when it declared none"),
    _c("operation", "LowCardinality(String)", "the op name, e.g. memory.search"),
    _c("request_id", "String", "the request id"),
    _c("latency_ms", "UInt32", "server time in ms"),
    _c("success", "Bool", "whether the call succeeded"),
    _c("error_code", "LowCardinality(String)", "the error code, '' on success"),
    _c("status_class", "LowCardinality(String)", "ok, client_error, server_error, ..."),
    _c("memory_key", "String", "the key the call addressed, '' for none"),
    _c("kind", "LowCardinality(String)", "the row kind: '' for a request, worker, ..."),
    _c("input_tokens", "UInt32", "model input tokens the call spent"),
    _c("output_tokens", "UInt32", "model output tokens the call spent"),
    _c("upstream_cost_usd", "Decimal(18, 6)", "model spend in USD"),
    _c("model", "LowCardinality(String)", "the LLM model with the largest cost share"),
    _c("consumer", "LowCardinality(String)", "the client the call came from"),
    _c("subject", "LowCardinality(String)", "the token subject that called"),
    _c("transport", "LowCardinality(String)", "http or mcp"),
    _c("build_commit", "LowCardinality(String)", "the server build that served it"),
)


TABLES: tuple[Table, ...] = (
    Table(
        "memory",
        "one row per version of every memory",
        "one row per (agent, user_id, session_id, memory_key): its current version; a "
        "deleted or erased memory is absent",
        (
            *_IDENTITY,
            *_WRITER,
            _c("run_id", "String", "the run that wrote it, '-' for none"),
            # A key a query found is cited by the query's fenced sql block: the memory
            # citation form is checked against the keys a memory read returned.
            _c("memory_key", "String", "the key; a fact a query found is cited by its sql block"),
            _c("memory_id", "UUID", "the version's id"),
            _c("memory_type", "LowCardinality(String)", "fact, decision, preference, ..."),
            _c("version", "UInt64", "the version number; higher is newer"),
            _c(
                "status",
                "Enum8",
                "active, conflicted, tombstoned, duplicate, superseded, rejected, proposed",
            ),
            _c("confidence", "Float32", "the writer's confidence, 0 to 1"),
            _c("pinned", "UInt8", "1 when pinned"),
            _c("created_at", "DateTime", "when this version was written"),
            _c("updated_at", "DateTime", "when the row last changed"),
            _c("expires_at", "Nullable(DateTime)", "when it expires, NULL for never"),
            _c("valid_at", "Nullable(DateTime)", "when the fact became true"),
            _c("invalid_at", "Nullable(DateTime)", "when the fact stopped being true"),
            _c(
                "evidence_count",
                "UInt32",
                "the count stored with the row; reads serve the greater of this and "
                "1 + its memory_usage_totals sum",
            ),
            _c(
                "recall_count",
                "UInt32",
                "the count stored with the row; reads serve the greater of this and "
                "its memory_usage_totals sum",
            ),
            _c(
                "last_recalled_at",
                "Nullable(DateTime)",
                "the time stored with the row; reads serve the later of this and "
                "its memory_usage_totals max",
            ),
            _c("reinforcement_count", "UInt32", "how many times it was reinforced"),
            _c("conflict_with", "Array(UUID)", "memory_ids it contradicts"),
            _c("tags", "Array(String)", "the writer's tags"),
            _c("actor", "String", "the token subject that wrote it"),
            _c("source_class", "LowCardinality(String)", "first_party, derived, external, ..."),
            _c("sensitivity", "LowCardinality(String)", "the sensitivity label, '' for none"),
            _c("grounding", "LowCardinality(String)", "how the fact is grounded"),
            _c("value_len", "UInt32", "the value's length in characters (not the value)"),
        ),
        live="tombstoned_at IS NULL",
    ),
    Table(
        "memory_record_conflicts",
        "one row per field two writes of a record disagreed on",
        "one row per (memory_key, field_name) conflict, its current version; resolved_at "
        "NULL is open",
        (
            *_IDENTITY,
            _c("schema_name", "LowCardinality(String)", "the record schema"),
            _c("memory_key", "String", "the record's key"),
            _c("field_name", "String", "the field the two writes disagreed on"),
            _c("prior_memory_id", "Nullable(UUID)", "the earlier version"),
            _c("incoming_memory_id", "Nullable(UUID)", "the later version"),
            _c("detected_at", "DateTime", "when the conflict was found"),
            _c("resolved_at", "Nullable(DateTime)", "when it was resolved, NULL while open"),
            _c("version", "UInt64", "the row version"),
        ),
        live="tombstoned_at IS NULL",
    ),
    Table(
        "memory_usage_totals",
        "how often each memory was recalled and used",
        "one row per memory_id with its summed counts",
        (
            *_IDENTITY,
            _c("memory_id", "UUID", "joins memory.memory_id"),
            _c("evidence_count", "Int64", "writes that supported it"),
            _c("recall_count", "Int64", "reads that returned it"),
            _c("used_count", "Int64", "answers that used it"),
            _c("harm_count", "Int64", "answers it was reported to have hurt"),
            _c("last_recalled_at", "DateTime", "max over rows: the last recall"),
        ),
    ),
    Table(
        "documents",
        "one row per version of every ingested document",
        "one row per live document (source_uri): its current version; a replaced, "
        "deleted or erased version is absent",
        (
            *_IDENTITY,
            *_WRITER,
            _c("source_uri", "String", "the document's address; cite as [doc:<source_uri>]"),
            _c("doc_id", "UUID", "the version's id"),
            _c("title", "String", "the document's title"),
            _c("version", "UInt64", "the version; higher is newer"),
            _c("revision", "UInt64", "the source's revision number"),
            _c("ingested_at", "DateTime", "when this version was ingested"),
            # What a count of documents groups by. The text stays out: `metadata`,
            # `content_preview` and the chunks are not granted.
            _c("tags", "Array(LowCardinality(String))", "the tags; ARRAY JOIN to count per tag"),
            _c("source_link", "String", "the link to the document at its source, '' for none"),
            _c("dated_at", "DateTime", "the source's date; ingested_at when it gave none"),
            _c("blob_size", "UInt64", "the original's size in bytes"),
            _c("blob_content_type", "LowCardinality(String)", "the original's media type"),
            _c("format", "LowCardinality(String)", "the parsed format"),
            _c("actor", "String", "the token subject that ingested it"),
            _c("source_class", "LowCardinality(String)", "first_party, external, imported, ..."),
        ),
        live="superseded_at IS NULL",
    ),
    Table(
        ORDINARY_EVENTS_VIEW,
        "ordinary request and worker events",
        "one ordinary row per call: mirrored source and marked request events are absent",
        _EVENT_COLUMNS,
    ),
    Table(
        EVENTS_VIEW,
        "the request ledger with protected marked fields withheld",
        "one row per call, append only: filter on ts; upstream_cost_usd is model spend in "
        "USD for ordinary calls; marked spend, model work and outcomes are neutral; "
        "an erased end user's rows read user_id '<erased>'",
        _EVENT_COLUMNS,
    ),
)


def allowlisted_tables() -> tuple[str, ...]:
    return tuple(t.name for t in TABLES)


def policy_tables() -> tuple[Table, ...]:
    """Physical allowlisted tables. The event views enforce signed scope themselves."""
    return tuple(t for t in TABLES if t.name not in EVENT_VIEWS)


def others_policy_tables() -> tuple[str, ...]:
    """Every table `entity_sql` puts the every-other-user policy on: the allowlist, the
    private tables and the canary. The event view has its own signed predicate.
    A foreign permissive policy on a physical table would be
    widened by it (`store.analysis.foreign_policies_sql` looks on each)."""
    return (*(t.name for t in policy_tables()), *REFUSED_TABLES, CANARY_TABLE)


def scope_payload(org: str, namespaces: str, exp: int, query_id: str) -> str:
    """Each part but the last prefixed with its length in bytes, as
    ClickHouse's length() counts a String, so no two scopes share a payload.
    The statement's query id comes last: a signature read inside one statement
    (getSetting) and sent with another reads nothing, since the policy signs
    the query id Loom sends with the statement it checks (initialQueryID())."""
    exp_s = str(exp)
    return (
        f"{len(org.encode())}:{org}{len(namespaces.encode())}:{namespaces}"
        f"{len(exp_s)}:{exp_s}{query_id}"
    )


def sign_scope(key: bytes, org: str, namespaces: str, exp: int, query_id: str) -> str:
    """HMAC-SHA256 of the payload, hex in upper case as ClickHouse's hex() prints it."""
    payload = scope_payload(org, namespaces, exp, query_id)
    return hmac.new(key, payload.encode(), hashlib.sha256).hexdigest().upper()


def scope_settings(
    names: SettingNames, key: bytes, org: str, namespaces: list[str], exp: int, query_id: str
) -> dict[str, str]:
    """The settings one statement carries: the four scope settings and the
    query id the signature covers."""
    ns = ",".join(sorted(set(namespaces)))
    return {
        names.org: org,
        names.ns: ns,
        names.exp: str(exp),
        names.sig: sign_scope(key, org, ns, exp, query_id),
        "query_id": query_id,
    }


def _setting(name: str) -> str:
    # toString: a statement can set the setting to a number or an array, and a
    # type error raised inside the policy would quote it, key included.
    return f"toString(getSetting('{name}'))"


def _masked_sql(key: bytes, data: bytes) -> str:
    """`data` as `decrypt(encrypt(data))`: ClickHouse prints every argument of
    `decrypt` as [HIDDEN], so an error that quotes the policy shows neither
    `data` nor `key`. A mask, not a seal: the policy text holds both."""
    k = f"unhex('{key.hex()}')"
    return f"decrypt('aes-256-ecb', encrypt('aes-256-ecb', unhex('{data.hex()}'), {k}), {k})"


def _pads(key: bytes) -> tuple[bytes, bytes]:
    """HMAC's inner and outer pads of `key`."""
    padded = key.ljust(_BLOCK, b"\0")
    return bytes(b ^ 0x36 for b in padded), bytes(b ^ 0x5C for b in padded)


# key_spellings serves the log checks (the isolation tests and the
# mixed-version gate), kept beside the pads it spells.
def key_spellings(key: bytes) -> list[str]:
    """The hex spellings of `key` and its HMAC pads, and the printable runs
    of 0x36 ('6') and 0x5C ('\\') its zero padding XORs to."""
    return [key.hex(), *(p.hex() for p in _pads(key)), "6" * 32, "\\" * 32]


# A hex literal in a policy's text, as written or TSV-escaped: the key and
# its pads are spelled so.
KEY_LITERAL = re.compile(r"unhex\(\\?'([0-9A-Fa-f]+)\\?'\)")


def _hmac_sql(key: bytes, payload: str) -> str:
    """HMAC-SHA256 of `payload` under `key` as ClickHouse computes it, with the
    key's inner and outer pads masked as `decrypt` expressions."""
    inner_pad, outer_pad = _pads(key)
    ipad = _masked_sql(key, inner_pad)
    opad = _masked_sql(key, outer_pad)
    inner = f"SHA256(concat({ipad}, {payload}))"
    return f"hex(SHA256(concat({opad}, {inner})))"


def signature_filter(names: SettingNames, key: bytes) -> str:
    """The expiry is ahead and the scope is signed under `key`."""
    org, ns, exp, sig = map(_setting, (names.org, names.ns, names.exp, names.sig))
    # initialQueryID(): the id of the statement Loom sent, also on any server
    # a query fans out to.
    payload = (
        f"concat(toString(length({org})), ':', {org}, toString(length({ns})), ':', {ns}, "
        f"toString(length({exp})), ':', {exp}, initialQueryID())"
    )
    return f"toUInt64OrZero({exp}) > toUnixTimestamp(now()) AND {sig} = {_hmac_sql(key, payload)}"


def policy_filter(names: SettingNames, key: bytes) -> str:
    """The row policy's condition: the row's org and namespace match the signed scope."""
    org, ns = _setting(names.org), _setting(names.ns)
    signed = signature_filter(names, key)
    return f"org = {org} AND has(splitByChar(',', {ns}), namespace) AND {signed}"


@dataclass(frozen=True)
class Caps:
    """The profile's ceilings; each is pinned as a MAX no statement can raise."""

    max_execution_s: float
    max_rows_to_read: int
    max_memory_bytes: int
    max_result_rows: int
    max_result_bytes: int
    max_concurrent: int
    max_threads: int


def profile_settings() -> list[str]:
    """The main profile's pins: what no statement may change. The version and
    digest join them in the stamp, written last."""
    return [
        "readonly = 2 CONST",
        # One live row per key: ClickHouse applies the row policy after FINAL.
        "final = 1 CONST",
        "apply_row_policy_after_final = 1 CONST",
        # A statement that runs is logged without its text; the ledger keeps its digest.
        *(f"{name} = {value} CONST" for name, value in LOG_TEXT_CUT.items()),
        "read_overflow_mode = 'throw' CONST",
        "result_overflow_mode = 'throw' CONST",
        "timeout_overflow_mode = 'throw' CONST",
        "use_query_cache = 0 CONST",
        "allow_introspection_functions = 0 CONST",
        # Server log lines sent back with a statement can quote the policies.
        "send_logs_level = 'none' CONST",
        "format_display_secrets_in_show_and_select = 0 CONST",
        "use_query_condition_cache = 0 CONST",
    ]


def inherit_settings(name: str) -> list[str]:
    """The operator's profile, first in a SETTINGS list so every later element wins: an
    `ALTER SETTINGS PROFILE … SETTINGS` replaces the whole list, so each one starts with it."""
    return [f"INHERIT {sql_string(name)}"] if name else []


def caps_settings(caps: Caps) -> list[str]:
    """The caps profile: deployment settings, each a MAX no statement can raise."""

    def capped(name: str, value: float, floor: float = 1) -> str:
        v = int(value) if float(value).is_integer() else value
        f = int(floor) if float(floor).is_integer() else floor
        return f"{name} = {v} MIN {f} MAX {v}"

    return [
        capped("max_execution_time", caps.max_execution_s, 0.1),
        capped("max_rows_to_read", caps.max_rows_to_read),
        capped("max_memory_usage", caps.max_memory_bytes),
        # The wrapper asks for one row past the cap to tell a full page from a cut one.
        capped("max_result_rows", caps.max_result_rows + 1),
        capped("max_result_bytes", caps.max_result_bytes),
        capped("max_threads", caps.max_threads),
        f"max_concurrent_queries_for_user = {caps.max_concurrent} CONST",
    ]


def caps_sql(names: SettingNames, caps: Caps) -> list[str]:
    """Apply the caps and inherited main profile to the analyst account."""
    caps_profile = f"`{CAPS_PROFILE}`"
    stamp = f"{names.caps_digest} = {sql_string(caps_digest(caps))} CONST"
    settings_ = ", ".join([f"INHERIT '{ANALYST_USER}'", *caps_settings(caps), stamp])
    settings_ += f" TO `{ANALYST_USER}`"
    return [
        f"CREATE SETTINGS PROFILE IF NOT EXISTS {caps_profile} SETTINGS {settings_}",
        f"ALTER SETTINGS PROFILE {caps_profile} SETTINGS {settings_}",
    ]


def caps_digest(caps: Caps) -> str:
    """What the caps profile holds, so a boot writes it only when a cap changed."""
    return hashlib.sha256("\n".join(caps_settings(caps)).encode()).hexdigest()[:32]


class Grant(NamedTuple):
    """One row of system.grants for the analyst. `home` is whether it names
    Loom's own database; an empty database, table or column is a wildcard."""

    access: str
    database: str
    table: str
    column: str
    home: bool


def _allowed(g: Grant) -> bool:
    return g.access == "SELECT" and g.home and (g.table, g.column) in allowed_columns()


def _revoke(g: Grant, user: str) -> str:
    on = "*.*"
    if g.database:
        on = f"`{g.database}`.`{g.table}`" if g.table else f"`{g.database}`.*"
    what = f"{g.access}(`{g.column}`)" if g.column else g.access
    return f"REVOKE {what} ON {on} FROM {user}"


def policy_sql(db: str, name: str, table: str, using: str, to: str) -> str:
    """One row policy, replaced in place; `db` is already quoted."""
    return (
        f"CREATE ROW POLICY OR REPLACE `{name}` ON {db}.{table} "
        f"AS permissive FOR SELECT USING {using} TO {to}"
    )


def scope_policies_sql(db: str, names: SettingNames, key: bytes) -> dict[str, str]:
    """The analyst's scope policy by table, in the scope `key` signs: a policy
    table's live rows, the canary's every row. `db` is already quoted."""
    condition = policy_filter(names, key)
    user = f"`{ANALYST_USER}`"
    scoped = {
        t.name: policy_sql(db, POLICY_NAME, t.name, f"({t.live}) AND {condition}", user)
        for t in policy_tables()
    }
    return {**scoped, CANARY_TABLE: policy_sql(db, POLICY_NAME, CANARY_TABLE, condition, user)}


def event_views_sql(db: str, names: SettingNames, key: bytes, event_columns: str) -> list[str]:
    """Project signed, masked events without giving the analyst a physical table grant."""
    selected = ", ".join(c.name for c in _EVENT_COLUMNS)
    scope = policy_filter(names, key)
    public_namespace = not_reserved_sql()
    return [
        f"CREATE OR REPLACE VIEW {db}.{view} "
        "DEFINER = CURRENT_USER SQL SECURITY DEFINER AS "
        f"SELECT {selected} FROM (SELECT {event_columns} FROM {source} AS raw {source_filter}) "
        f"WHERE {scope} AND {public_namespace}"
        for view, source, source_filter in (
            (ORDINARY_EVENTS_VIEW, f"{db}.agent_events", "WHERE raw.mirror_marked = 0"),
            (EVENTS_VIEW, event_source(db), ""),
        )
    ]


def entity_sql(
    db: str,
    names: SettingNames,
    password: str,
    key: bytes,
    caps: Caps,
    granted: frozenset[Grant] = frozenset(),
    roles: frozenset[str] = frozenset(),
    *,
    event_columns: str,
    inherit: str = "",
) -> list[str]:
    """Every statement that writes the analyst user, in an order that never
    leaves a granted table without its policy (ClickHouse lets a user with no
    policy on a table read every row of it): each policy is replaced in place,
    every other user's before the analyst's so no user is ever left without
    one, then every grant and role the user holds outside the allowlist
    (`granted` and `roles` are what it holds now) is revoked, and then the
    event views are written, and then the allowlist is granted, since a table's revoke
    also takes the column grants
    under it. The profile's pins come after every policy, so on an upgrade
    the older profile's `log_queries = 0` holds until no policy has the pads
    in clear, and before every grant, so a new pin is in force before the
    grant it guards. A private table keeps a policy that reads nothing. The
    stamp comes last, so a write cut short is written again by the next boot.
    The main profile inherits the operator's profile `inherit` ('' for none) first,
    so Loom's pins and caps win over it. `db` is already quoted."""
    user = f"`{ANALYST_USER}`"
    identified = f"IDENTIFIED WITH sha256_password BY {sql_string(password)}"
    scoped = scope_policies_sql(db, names, key)
    profile = [*inherit_settings(inherit), *profile_settings()]

    out = [
        f"CREATE SETTINGS PROFILE IF NOT EXISTS {user} SETTINGS " + ", ".join(profile),
        f"CREATE USER IF NOT EXISTS {user} {identified}",
        *caps_sql(names, caps),
    ]
    for t in policy_tables():
        out.append(policy_sql(db, OTHERS_POLICY_NAME, t.name, "1", f"ALL EXCEPT {user}"))
        out.append(scoped[t.name])
    for name in REFUSED_TABLES:
        out.append(policy_sql(db, OTHERS_POLICY_NAME, name, "1", f"ALL EXCEPT {user}"))
        out.append(policy_sql(db, POLICY_NAME, name, "0", user))
    out.append(f"INSERT INTO {db}.{CANARY_TABLE} (id) VALUES (0)")
    out.append(policy_sql(db, OTHERS_POLICY_NAME, CANARY_TABLE, "1", f"ALL EXCEPT {user}"))
    # Last of the policies: a canary that reads under the key means all of them do.
    out.append(scoped[CANARY_TABLE])
    out.append(f"ALTER SETTINGS PROFILE {user} SETTINGS " + ", ".join(profile))
    out.extend(f"REVOKE SELECT ON {db}.{table} FROM {user}" for table in EVENT_STORAGE_TABLES)
    out.extend(
        _revoke(g, user)
        for g in sorted(granted)
        if not _allowed(g)
        and not (g.access == "SELECT" and g.home and g.table in EVENT_STORAGE_TABLES)
    )
    out += [f"REVOKE `{role}` FROM {user}" for role in sorted(roles)]
    out.extend(event_views_sql(db, names, key, event_columns))
    out += [
        f"GRANT SELECT({', '.join(c.name for c in t.columns)}) ON {db}.{t.name} TO {user}"
        for t in TABLES
    ]
    out.append(f"GRANT SELECT(id) ON {db}.{CANARY_TABLE} TO {user}")
    stamp = [
        *profile,
        # A string, as ClickHouse stores a number setting as `UInt64_1`.
        f"{names.version} = '{ENTITY_VERSION}' CONST",
        f"{names.digest} = {sql_string(_digest(db, profile, event_columns))} CONST",
    ]
    out.append(f"ALTER SETTINGS PROFILE {user} SETTINGS " + ", ".join(stamp))
    return out


def allowed_columns() -> set[tuple[str, str]]:
    """Every (table, column) the analyst may hold SELECT on."""
    return {(t.name, c.name) for t in TABLES for c in t.columns} | {(CANARY_TABLE, "id")}


@dataclass(frozen=True)
class Stored:
    """What the analyst's settings profile says it holds."""

    version: int
    digest: str


def needs_rewrite(stored: Stored | None, digest: str) -> bool:
    """Whether this build writes the entities at boot: never over a newer
    build's, so during a rolling upgrade N-1 never narrows N's grants."""
    if stored is None or stored.version < ENTITY_VERSION:
        return True
    return stored.version == ENTITY_VERSION and stored.digest != digest


def entity_digest(names: SettingNames, sql: list[str]) -> str:
    """The digest `entity_sql` stored in the profile, read back from its statements."""
    for stmt in sql:
        marker = f"{names.digest} = '"
        if marker in stmt:
            return stmt.split(marker, 1)[1].split("'", 1)[0]
    return ""


def structure_digest(event_columns: str) -> str:
    """The grants and policies a version names, caps aside, spelled with the
    `SQL_` prefix: a server's prefix is not part of a version. A unit test
    pins it to ENTITY_VERSION, so a change to either cannot ship without a
    new version."""
    # Every other user's policy goes on each table the analyst has one on.
    parts = [f"others:{t}" for t in others_policy_tables()]
    parts += [f"refused:{name}" for name in REFUSED_TABLES]
    parts += [f"{t.name}:{t.live}:{','.join(c.name for c in t.columns)}" for t in TABLES]
    parts += [
        policy_filter(SettingNames("SQL_"), b"\0" * 32),
        CANARY_TABLE,
        f"{CAPS_PROFILE}:TO {ANALYST_USER}",
        # The operator's profile, when one is named, comes first in the main profile.
        "inherit:first",
    ]
    parts += event_views_sql("`loom`", SettingNames("SQL_"), b"\0" * 32, event_columns)
    return hashlib.sha256("\n".join(parts).encode()).hexdigest()[:32]


def _digest(db: str, profile: list[str], event_columns: str) -> str:
    """What the entities hold, caps aside (the caps profile has its own), so a
    boot that would write the same leaves them. The key never changes, so it
    is not part of it."""
    parts = [db, structure_digest(event_columns), *profile]
    return hashlib.sha256("\n".join(parts).encode()).hexdigest()[:32]


def wrap_statement(sql: str, limit: int, *, ctes: Sequence[str] = ()) -> str:
    """The caller's statement, less one trailing `;`, as a subquery, so only a
    SELECT or WITH parses; the newline ends a trailing `--` comment before
    the closing parenthesis. `ctes` go in a `WITH` before it, which the
    subquery reads."""
    body = sql.strip().removesuffix(";").rstrip()
    head = f"WITH {', '.join(ctes)}\n" if ctes else ""
    return f"{head}SELECT * FROM (\n{body}\n) LIMIT {int(limit) + 1}"


_PASSWORD_FIX = (
    "Loom draws a password with a lower and an upper case letter, a digit and a symbol; "
    f"a stored one that lacks any of them is refused. Run `DROP USER IF EXISTS {ANALYST_USER}`, "
    "then `DELETE FROM loom.analysis_secrets WHERE id = 0` (`loom` stands for LOOM_CH_DATABASE): "
    "the next setup draws a new pair (Loom's own where its server user has access "
    "management, else `loom ch-setup`). Rules that ask for more refuse a new pair too: on "
    "a self-managed server, relax its password_complexity rules."
)


def profile_missing(code: int | None, text: str, profile: str) -> bool:
    """Whether ClickHouse's error says the operator's profile `profile` does not exist.
    ClickHouse quotes the name; the quotes keep it apart from Loom's own profiles and from a
    word of the message."""
    return (
        code == PROFILE_MISSING
        and bool(profile)
        and (f"`{profile}`" in text or f"'{profile}'" in text)
    )


def error_cause(code: int, name: str | None, text: str, *, profile: str = "") -> tuple[str, str]:
    """(cause, fix) for a ClickHouse error: its code, its error name and, for a
    known cause, what it means. Never the message `text`, which can quote a
    policy; '' is health's default fix. `profile` is the operator's profile the
    main profile inherits, which a missing-profile error may name."""
    shown = f"Code {code} ({name})" if name else f"Code {code}"
    if code == BAD_ARGUMENTS and "Invalid password" in text:
        return f"{shown}: the password does not meet the server's password policy", _PASSWORD_FIX
    if code == ACCESS_DENIED:
        return f"{shown}: a privilege the statement needs is missing", ""
    if profile_missing(code, text, profile):
        return (
            f"{shown}: the settings profile named by LOOM_CH_PROFILE_ANALYST does not exist "
            "in ClickHouse",
            "",
        )
    return shown, ""
