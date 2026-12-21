"""A namespace's live sources: another ClickHouse an agent reads at request time, each
registered by a namespace admin with a sealed credential on a vetted host, and the named
operations of its spec, which an admin approves by digest."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Annotated, Any, Final, Literal

from pydantic import AfterValidator, BaseModel, Field, PrivateAttr, field_validator

from server.core.content_tag import CONTENT
from server.core.input_bounds import ClosedModel
from server.live.domain.model import (
    COLUMN_PATTERN,
    NAME_PATTERN,
    OBJECT_PATTERN,
    OBJECTS_MAX,
    VALUE_COLUMN_PATTERN,
    CheckState,
    CredentialMode,
    OpKind,
    ServingState,
)
from server.live.domain.spec import LiveColumnIn, LiveParamIn
from server.operations.base import CREDENTIAL
from server.operations.read_projection import ProjectedRow
from server.operations.reply_shape import ReplyChars
from server.settings.catalog import ascii_host

# A name another part of the live plane keeps for itself.
RESERVED_NAMES: Final = frozenset({"composite"})
# The most JSON one spec holds.
# not a setting: the stored rows and the diff an approval reads are sized for it
SPEC_MAX_BYTES: Final = 256 * 1024
# Where a person approves a spec, and the command that does it, as the MCP refusal of an
# approval names them; the HTTP refusal names the command too.
APPROVE_PLACE: Final = (
    "over HTTP or an SDK, where a namespace admin approves a live source's spec by its digest"
)
APPROVE_COMMAND: Final = "the CLI's `loom call` with this operation"


def _spelled_host(host: str) -> str:
    """`host` as `ascii_host` spells it, the form `live_private_hosts` lists: a change of
    case or a trailing dot is no other target."""
    try:
        spelled = ascii_host(host)
    except ValueError:  # IDNA cannot encode it
        spelled = ""
    if not spelled:
        raise ValueError(f"{host[:64]!r} is not a host name or IP literal")
    return spelled


_Object = Annotated[str, Field(pattern=OBJECT_PATTERN)]
_Host = Annotated[str, Field(min_length=1, max_length=253), AfterValidator(_spelled_host)]


class LiveLimits(ClosedModel):
    """A live source's limits; an approved operation may only narrow them."""

    estimate_max_rows: int = Field(
        default=1_000_000_000, ge=1, description="Most rows an operation may read; default 1e9."
    )
    max_execution_s: float = Field(
        default=60.0, gt=0, description="Longest one statement may run, in seconds; default 60."
    )
    max_range_s: float = Field(
        default=604_800.0,
        gt=0,
        description="Widest time range one call may ask, in seconds; default 7 days.",
    )
    min_step_s: float = Field(
        default=15.0, gt=0, description="Finest step a series may ask, in seconds; default 15."
    )
    max_points_per_series: int = Field(
        default=11_000, ge=1, description="Most points one series may hold; default 11000."
    )
    max_series: int = Field(
        default=500, ge=1, description="Most series one call may answer; default 500."
    )
    max_in_flight: int = Field(
        default=4,
        ge=1,
        description="Legs of the source one server process runs at once, never divided among "
        "processes, and objects one checklist run reads at once; default 4.",
    )
    permission_lag_s: float = Field(
        default=60.0,
        ge=0,
        description="How long a cached answer may outlive a change of who may read it, in "
        "seconds (0 caches nothing, and each identical read calls the source itself); "
        "default 60.",
    )


class LiveSourceAddInput(BaseModel):
    """Register a ClickHouse database for live reads, or re-add one to change it. Loom runs
    the checklist (the host, TLS, the login and the user's read-only checks) before it
    stores anything, and seals the credential. On a re-add, every field left out keeps its
    stored value."""

    org: str
    namespace: str
    name: str = Field(pattern=NAME_PATTERN, description="The source's name in the namespace.")
    engine: Literal["clickhouse"] = Field(default="clickhouse", description="The database engine.")
    credential_mode: CredentialMode = Field(
        default="service", description="Whose credential the source reads with; default service."
    )
    host: _Host | None = Field(default=None, description="The database's host name or IP literal.")
    # None after a re-add's merge takes the engine's default port (ClickHouse 8443).
    port: int | None = Field(
        default=None, ge=1, le=65535, description="The HTTP interface port; default 8443."
    )
    secure: bool = Field(default=True, description="Whether the connection uses TLS; default true.")
    database: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description="The default database; default `default`.",
    )
    login: str | None = Field(
        default=None, min_length=1, max_length=128, description="The database user Loom logs in as."
    )
    # Sealed at rest and never returned; required on a first add, kept when a re-add leaves
    # it out. The marker keeps the operation off MCP.
    credential: str | None = Field(
        default=None, min_length=1, max_length=4096, repr=False, json_schema_extra=CREDENTIAL
    )
    objects: list[_Object] = Field(
        default_factory=list,
        max_length=OBJECTS_MAX,
        description="The `<db>.<table>` tables and views the source may read.",
    )
    replica_hosts: list[_Host] = Field(
        default_factory=list,
        max_length=16,
        description="Other hosts of the same database a cancel may reach, vetted like `host`.",
    )
    cluster_reads: bool = Field(
        default=False,
        description="Whether an operation may read across the cluster; default false.",
    )
    limits: LiveLimits = Field(default_factory=LiveLimits)
    attested_objects: list[_Object] | None = Field(
        default=None,
        max_length=OBJECTS_MAX,
        description="Tables an admin attests no row policy restricts, so their counts and "
        "sampled values may be shown to every reader.",
    )
    value_columns: list[Annotated[str, Field(pattern=VALUE_COLUMN_PATTERN)]] | None = Field(
        default=None,
        max_length=64,
        description="`<db>.<table>.<column>` columns whose values the table's card lists; "
        "the table must be one of `objects`.",
    )
    required_filters: dict[str, Annotated[str, Field(pattern=COLUMN_PATTERN)]] | None = Field(
        default=None,
        max_length=OBJECTS_MAX,
        fail_fast=True,
        description="`{table: column}` every statement over the table must filter on; the "
        "table must be one of `objects`.",
    )
    ad_hoc_sql: bool | None = Field(
        default=None,
        description="Let readers run read-only SQL on the source; left out keeps the stored "
        "value, null turns it off.",
    )
    # Not on the wire: the ad hoc switch the add stored (0, 30 or 40), for its audit row.
    _ad_hoc_stored: int | None = PrivateAttr(default=None)

    @field_validator("required_filters")
    @classmethod
    def _filter_tables(cls, value: dict[str, str] | None) -> dict[str, str] | None:
        # A key pattern of its own: a typed key would give the wire schema
        # `patternProperties`, which a generated SDK cannot type.
        for table in value or {}:
            if not re.fullmatch(OBJECT_PATTERN, table):
                raise ValueError(f"required_filters: {table[:64]!r} is not a <db>.<table> name")
        return value


class LiveSourceRotateInput(BaseModel):
    """Replace a live source's credential. Loom runs the checklist (the host, TLS, the login
    and the user's read-only checks) with the new credential before it stores anything; a
    failed check keeps the old one."""

    org: str
    namespace: str
    name: str = Field(pattern=NAME_PATTERN, description="The source's name in the namespace.")
    credential: str = Field(min_length=1, max_length=4096, repr=False, json_schema_extra=CREDENTIAL)
    login: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description="Another database user to log in as; default the stored one.",
    )
    # Not on the wire: the ad hoc switch the rotate stored (0, 30 or 40), for its audit row.
    _ad_hoc_stored: int | None = PrivateAttr(default=None)


class LiveSourceRemoveInput(BaseModel):
    """Remove a live source and its stored credential; without `apply`, say what would be
    removed."""

    org: str
    namespace: str
    name: str = Field(pattern=NAME_PATTERN, description="The source's name in the namespace.")
    apply: bool = Field(
        default=False,
        description="Remove it; default false, which only says what would be removed.",
    )


class LiveSourceCheckInput(BaseModel):
    """Run a live source's checklist again with its stored credential, and store what it
    found: a passing run keeps the source serving for live_registration_check_max_age_s,
    a failing one refuses it until a run passes."""

    org: str
    namespace: str
    name: str = Field(pattern=NAME_PATTERN, description="The source's name in the namespace.")


class LiveCheckItem(BaseModel):
    """One check a registration ran."""

    # The item's number in its engine's checklist.
    item: int
    code: str
    ok: bool
    # The item's title when it passed, its refusal when it failed.
    sentence: Annotated[str, CONTENT]
    # The statement or setting the owner runs to fix it; "" when none.
    statement: str = ""
    # The approved operation a golden check failed on.
    operation: str = ""
    # What failed, when the item names it.
    subject: str = ""


class LiveOperationCard(BaseModel):
    """One approved operation of a live source, as `live.query` calls it."""

    id: str
    # `<namespace>/<source>/<operation>`: what a call names.
    address: str
    kind: OpKind
    title: str
    description: Annotated[str, CONTENT]
    tags: list[str] = Field(default_factory=list)
    params: list[LiveParamIn] = Field(default_factory=list)
    columns: list[LiveColumnIn] = Field(default_factory=list)
    # What the operation's last golden-parameter probe found.
    probe_state: Literal["ok", "failing", "unknown"] = "unknown"


class LiveSourceRow(ProjectedRow):
    name: str
    source_id: str
    engine: str
    credential_mode: str
    # Raised by every re-add, rotate and spec approval.
    generation: int
    check_state: CheckState
    # Whether the source answers live calls now: its check state, or stale once its last
    # passing check is older than live_registration_check_max_age_s.
    serving: ServingState
    checked_at: datetime | None = None
    # When every check last passed; null when none has.
    check_ok_at: datetime | None = None
    # When the last passing check stops standing, so the source stops serving unless a
    # check passes before; null with no passing check.
    check_expires_at: datetime | None = None
    objects: list[str] = Field(default_factory=list)
    cluster_reads: bool = False
    # The approved spec's digest, and one waiting for approval; "" with none.
    active_spec: str = ""
    pending_spec: str = ""
    # The approved spec's operations: in a list, those the caller may call; in the
    # answer to an add, rotate, check or approval, every one.
    operations: list[LiveOperationCard] = Field(default_factory=list)
    # Whether a reader may send the source ad hoc SQL now: the deployment's switch and the
    # source's are both on.
    ad_hoc_sql: bool = False
    # The rest is shown to namespace admins only, and null for every other reader.
    checks: list[LiveCheckItem] | None = None
    host: str | None = None
    login: str | None = None
    port: int | None = None
    secure: bool | None = None
    database: str | None = None
    replica_hosts: list[str] | None = None
    limits: LiveLimits | None = None
    attested_objects: list[str] | None = None
    value_columns: list[str] | None = None
    required_filters: dict[str, str] | None = None
    # Whether the source's own ad hoc SQL switch is on at the role this deployment asks,
    # whatever live_sql_enabled says.
    ad_hoc_sql_stored: bool | None = None
    # Why the caller cannot turn the switch on: deployment (live_sql_enabled is off) or
    # role (it needs an org admin); null when the caller can.
    ad_hoc_sql_off: Literal["deployment", "role"] | None = None


class LiveSourceListInput(ReplyChars):
    """List the namespace's live sources. Connection details and checks are shown to
    namespace admins only."""

    fields: list[str] | None = Field(default=None, fail_fast=True)
    org: str
    namespace: str
    limit: int = Field(
        default=50, ge=1, le=1000, description="Sources to return, at most; default 50."
    )


class LiveSourceListOutput(BaseModel):
    sources: list[LiveSourceRow] = Field(default_factory=list)


class LiveSourceRemoveOutput(BaseModel):
    removed: bool
    dry_run: bool
    name: str
    # The approved spec's operations the source held.
    operations: int = 0
    # One sentence saying what was, or would be, removed.
    summary: str


class LiveSourceSetSpecInput(BaseModel):
    """Set a live source's spec, its named operations, for approval. Loom checks each
    operation and its card text, stores the spec under its digest and answers what
    approving that digest would change; nothing serves until a namespace admin approves
    the digest."""

    org: str
    namespace: str
    name: str = Field(pattern=NAME_PATTERN, description="The source's name in the namespace.")
    spec: dict[str, Any] = Field(
        description="The spec: `operations`, each with its statement or view, typed "
        "parameters, declared columns and golden parameters, and the card texts "
        "`description` and `cards`; at most 256 KiB of JSON."
    )

    @field_validator("spec")
    @classmethod
    def _bounded(cls, value: dict[str, Any]) -> dict[str, Any]:
        if len(json.dumps(value, separators=(",", ":")).encode()) > SPEC_MAX_BYTES:
            raise ValueError("spec: at most 256 KiB of JSON")
        return value


class LiveOpChange(BaseModel):
    """One operation that approving the spec adds, changes or removes."""

    id: str
    change: Literal["added", "changed", "removed"]
    # The keys that differ: the audience first, then the statement or view, the
    # parameters, the columns and the rest.
    fields: list[str] = Field(default_factory=list)
    # Those keys' approved values; the whole operation when removed, null when added.
    before: dict[str, Any] | None = None
    # Those keys' new values; the whole operation when added, null when removed.
    after: dict[str, Any] | None = None
    # A changed operation whose new audience may admit someone the approved one did not.
    widens_audience: bool = False


class LiveHeaderChange(BaseModel):
    """The card texts approving the spec changes."""

    # "description", "cards"
    fields: list[str] = Field(default_factory=list)
    before: dict[str, Any] = Field(default_factory=dict)
    after: dict[str, Any] = Field(default_factory=dict)


class LiveSourceSetSpecOutput(BaseModel):
    name: str
    # What `live.source.approve` takes.
    digest: str
    # unchanged: the digest is already the approved one.
    state: Literal["pending", "unchanged"]
    added: list[str] = Field(default_factory=list)
    changed: list[str] = Field(default_factory=list)
    removed: list[str] = Field(default_factory=list)
    # What approving the digest would change, field by field.
    changes: list[LiveOpChange] = Field(default_factory=list)
    header: LiveHeaderChange | None = None
    # The source's hosts that approving the digest lets the org's live calls reach and
    # the outbound host allowlist does not list, sorted (none under `enforce`, where an
    # approval adds no host): read for each answer, never stored.
    hosts_added: list[str] = Field(default_factory=list)


class LiveSourceApproveInput(BaseModel):
    """Approve a live source's pending spec by its digest. Loom runs each operation with
    its golden parameters on the source and checks it returns its declared columns; on a
    pass the spec serves and the source is ready once every other check passes."""

    org: str
    namespace: str
    name: str = Field(pattern=NAME_PATTERN, description="The source's name in the namespace.")
    digest: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        description="The pending spec's digest, as live.source.set_spec answered it.",
    )
