"""Operation dataclass — the load-bearing pattern of the Control Plane.

HTTP/JSON and MCP transports both derive from the same Operation declaration.
Adding an operation = creating one declaration; both transports auto-generate.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import IntEnum
from typing import TYPE_CHECKING, Any, Literal, get_args

from pydantic import BaseModel
from pydantic.config import JsonDict

from server.core.admission import Criticality
from server.operations.wildcard_namespace import ADMITTED
from server.settings.catalog import OP_BUDGETS_P99_MS, OP_SHAPE_BUDGETS_P99_MS

if TYPE_CHECKING:
    from server.core.per_item_scope import CensusClass
    from server.operations.reply_shape import ReplyShape


class Role(IntEnum):
    """Roles in ascending privilege order. Comparison is meaningful."""

    VIEWER = 10
    WRITER = 20
    ADMIN = 30
    ORG_ADMIN = 40
    PLATFORM_ADMIN = 50


# The roles a namespace grant (and a scoped token's `ns_roles` entry) can
# hold, lowest first. ORG_ADMIN and PLATFORM_ADMIN are never per namespace.
GrantRoleStr = Literal["viewer", "writer", "admin"]
GRANT_ROLES: tuple[GrantRoleStr, ...] = get_args(GrantRoleStr)
_GRANT_RANK: dict[str, int] = {r: i for i, r in enumerate(GRANT_ROLES, start=1)}


def grant_rank(role: str | None) -> int:
    """A grant role name's rank (viewer 1, writer 2, admin 3); 0 for any other
    value, so an unknown or blank role never outranks a real one."""
    return _GRANT_RANK.get(role or "", 0)


def rank_role(rank: int) -> Role | None:
    """The role a grant of `rank` gives; None for 0 or any other value."""
    return Role[GRANT_ROLES[rank - 1].upper()] if 1 <= rank <= len(GRANT_ROLES) else None


# A handler takes its own operation's input model, which the transports
# validate before the call. Callable parameters are contravariant, so no
# single model type can name "the op's input" across a mixed registry.
HandlerFn = Callable[[Any], Awaitable[BaseModel]]

# Maturity of an operation on the wire, set by hand from the 30-day reach census.
# ``stable`` ops are listed under MCP ``all`` unless hidden;
# ``op_reach_census.py --check`` fails a stable op with no reach path.
Maturity = Literal["stable", "experimental"]
MATURITIES: tuple[Maturity, ...] = get_args(Maturity)


# An input field an agent never sets — a ranking or bench
# knob, a pipeline switch, provenance a transport stamps — carries this
# marker. The MCP tools/list schema omits it (every listed property is paid
# for on every turn of every session); the op still ACCEPTS it, over MCP by
# name and over HTTP / the SDKs, so a hidden field is unlisted, not removed.
MCP_HIDDEN: JsonDict = {"x-mcp-hidden": True}

# An input field that carries an upstream credential: a password, token or secret. No op
# whose input holds one is served over MCP (tests/unit/test_mcp_credential_ops_hidden.py).
# The marker changes neither validation nor what the HTTP schema means.
CREDENTIAL: JsonDict = {"x-loom-credential": True}


class _ExampleHidden:
    def __repr__(self) -> str:
        return "EXAMPLE_HIDDEN"


# An input field whose value the example of a refused call does not repeat: the example
# shows `…` there (`server.transport.arg_feedback.masked`). Written
# `Annotated[T, EXAMPLE_HIDDEN]` and read by identity from the field's metadata, so the
# mark changes neither validation nor the schema. An optional field writes
# `Annotated[T | None, EXAMPLE_HIDDEN]` and a list field
# `Annotated[list[T], EXAMPLE_HIDDEN]`: a mark inside a union or on a list's items is
# not in the metadata.
EXAMPLE_HIDDEN = _ExampleHidden()

# The `client_timeout_s` of an op that, under the Postgres storage authority, first
# waits until no process can still be copying what it removes into ClickHouse
# (`pg.wait_out`): 110 s for one wait with the server's defaults, 220 s for an
# erasure's two. The worker setup preview's selection proof, up to 242 s inline, takes it
# too. 300 s is also how long Node's built-in `fetch` waits for headers.
# not a setting: the generated TypeScript and Python op tables carry it, out of a setting's reach
PUBLISHER_WAIT_TIMEOUT_S = 300


@dataclass(frozen=True)
class Operation:
    """One declared operation on the Loom wire surface.

    Attributes:
        name: dotted operation name (e.g. ``memory.get``). The HTTP path
            is ``/v1/{name}``; the MCP tool name is ``loom_{name.replace('.', '_')}``.
        input_model: Pydantic input model.
        output_model: Pydantic output model.
        handler: async callable: input model → output model.
        idempotent: if true, safe to retry on transient failure.
        required_role: minimum role required to call this operation.
        audit: if true, success writes one row to audit_log.
        session_content: a hook or client sends session text or derived figures
            without an agent choosing the content, including dual-use operations.
        maturity: ``stable`` | ``experimental`` (MATURITIES).
            Declared per op; the reach census (scripts/codegen/op_reach_census.py,
            tests/unit/test_op_reach_census.py) fails an op that has no
            reach path and is not experimental.
        contract: the op's contract number, 0 until its schema is pinned.
    """

    name: str
    input_model: type[BaseModel]
    output_model: type[BaseModel]
    handler: HandlerFn
    idempotent: bool
    required_role: Role
    audit: bool = False
    # Skip the transport-level namespace-access check. Used by self-service
    # ops where the caller is operating ON a namespace (join, leave, fresh
    # register) rather than IN one, and by ops whose target only the handler
    # can resolve (memory.verify by id, erasure.request by scope, erasure.list
    # by caller role); the handler enforces its own rules. Role check still runs.
    skip_namespace_authz: bool = False
    # The gate has no namespace to check a scoped token (one with a role map) on, and
    # the op's handler decides: either the op reads facts about the DEPLOYMENT or the
    # org (its build, its op registry, its incidents, an org-wide read its handler
    # authorizes), or only its handler can authorize the namespaces it names (a copy's
    # two ends, a repository group's members, a collection created, a namespace
    # registered, restored into, joined or left). A scoped token, which the gate would
    # otherwise refuse with IDENTITY_INCOMPLETE for want of a namespace, passes the gate
    # on its best per-namespace role, in its own org only, and the handler acts for it
    # only on a namespace its map reaches (docs/architecture/security.md, "Operations
    # whose handler checks the namespaces").
    deployment_scoped: bool = False
    # The op is addressed only by an org-wide id (memory_id, erasure_id,
    # pattern_id) and its handler authorizes the row's scope, before the read
    # (`id_namespace.namespace_for_id`) or after it (`row_in_scope`); or it names a
    # namespace only its handler can authorize (`extraction_policy.get`, whose
    # `scope` field says whether the org's row or the namespace's is meant; an op
    # addressed by id or by key, such as `memory.verify`, whose `namespace` a
    # transport may fill on a call by id); or it lists rows of every namespace
    # the caller reads and its handler scopes the statement (`audit.list`,
    # `erasure.list`). A scoped token has no namespace to show the transport, so
    # the gate only asks that it hold the role somewhere in the org; the handler
    # decides, and hides a foreign row as not found.
    row_scoped: bool = False
    # The op changes stored state although a VIEWER may call it and a retry
    # is safe (a feedback row, a watch registration, a seen-marker). Only
    # such ops set it: a WRITER+ role or `audit=True` already says "writes".
    writes: bool = False
    # The op deletes or tombstones stored rows although no word of its name says so
    # (a resolve that tombstones the side that loses). The MCP `destructiveHint` and
    # the action schema's `Destructive` group read a delete-shaped name; this mark
    # says it for an op whose name is not one.
    destructive: bool = False
    session_content: bool = False
    maturity: Maturity = "stable"
    # The op reference and `loom call <op> --help` print it beside the maturity.
    contract: int = 0
    # The MCP tool name when it is not derived from `name`: a name clients already
    # hold (`search.query` is the `loom_search` tool), or a rename, whose former name
    # `RENAMED_TOOLS` in `server/transport/mcp_op.py` still answers.
    mcp_tool: str = ""
    # What an `audit=True` row records, from the input and the response; None records
    # the input as `audit.input_subject` shapes it (naming fields as sent, other text
    # hashed). `loom.audit_log` outlives erasures, so an op whose input carries a
    # credential leaves it out.
    audit_subject: Callable[[Any, Any], dict[str, Any]] | None = None
    # The namespace an `audit=True` row is filed under, from the input and the
    # response, when the op picks it (a collection created from its title); None
    # files it under the namespace the gate authorized.
    audit_namespace: Callable[[Any, Any], str] | None = None
    # The fields of a validated input that only a person may give: MCP refuses a call
    # for which this answers any, with OP_NOT_ON_MCP naming them, and HTTP serves it.
    # None: the op has no such field.
    person_fields: Callable[[Any], tuple[str, ...]] | None = None
    # Who makes this call, and where, as whole sentences: the role gate's refusal of a
    # caller that reads the namespace ends with it (`gates.authorize`, which both transports
    # run), and MCP's refusal of an op it keeps off names it too. "": the refusal says only
    # what the gate says.
    refused_instead: str = ""
    # A function of (detail, status) applied to every coded error detail this op answers,
    # on both transports, before `category` and `retryable` are filled in. None: the
    # detail as raised.
    error_detail: Callable[[dict[str, Any], int], dict[str, Any]] | None = None
    # The op's arguments and answer stay out of every diagnostic, even when the caller
    # opts into capture; its ledger row keeps only a closed outcome status
    # (`server.core.operation_privacy.PRIVATE_STATUSES`). Its answer is fenced per
    # frame, so MCP also refuses it inside a multi-entry batch and drops it unrun as a
    # notification: a payload-free op that needs neither rule must not set this.
    retains_no_payload: bool = False
    # False: the replay cache keeps no answer of this op for a retry sent with its
    # idempotency key, which runs it again (`gates.idempotency_check`). For an answer that
    # must not outlive what it names in `loom.idempotency`, which is filed under the org the
    # call acted in (a bundle's part, a transfer of another org's rows), and for one that
    # carries a credential, a challenge, a live claim, a read under the caller's access
    # now or a status that asks for a retry (`overloaded`). A read-only op stores no answer
    # whatever it declares.
    replays: bool = True
    # The per-attempt timeout, in seconds, the TypeScript and Python SDKs give this op while
    # its caller set none; 0 leaves their own default (60 s). Set it to the longest the
    # handler can take where that outlasts the default: `PUBLISHER_WAIT_TIMEOUT_S` for an
    # op that waits out publishers.
    client_timeout_s: int = 0
    # How the transport cuts the reply to its reply budget; None: a read op's reply is cut
    # in its largest top-level list or longest top-level text, found on the reply
    # (`server.transport.reply_budget.DEFAULT_SHAPE`), and any other op's is not cut.
    reply_shape: ReplyShape | None = None
    # How this op's requests are shed when the process is near its request limit
    # (server/core/admission.py): batch past admission_share_batch of the pool,
    # background past admission_share_background, interactive only when it is full.
    # Bulk writes, imports and re-embeds are batch; the source worker protocol and the
    # work an agent hands off after a session are background; every other op is
    # interactive.
    criticality: Criticality = "interactive"

    @property
    def read_only(self) -> bool:
        """Whether a call changes nothing a reader could observe: idempotent,
        callable at the VIEWER floor, not audited and not marked `writes`.
        The MCP `readOnlyHint` and the `readonly` toolset are this property;
        a client that auto-approves read-only tools relies on it."""
        return (
            self.idempotent
            and self.required_role == Role.VIEWER
            and not self.audit
            and not self.writes
        )

    @property
    def writes_in_namespace(self) -> bool:
        """Whether the op is write-shaped: the writer role or above, below an org admin's,
        whose ops set org-wide controls whatever namespace they name. First-write
        registration (`namespace_autoregister.should_autoregister`) and the refusal of the
        namespace `*` read it."""
        return Role.WRITER <= self.required_role < Role.ORG_ADMIN

    @property
    def refuses_wildcard_namespace(self) -> bool:
        """Whether a call of the op whose namespace is `*` is refused: every write-shaped
        op that `server.operations.wildcard_namespace.ADMITTED` does not admit, so a new
        one is refused on `*` by default."""
        return self.writes_in_namespace and self.name not in ADMITTED

    @property
    def reach(self) -> frozenset[str]:
        """How a caller reaches this op, derived: MCP tier
        membership from ``server.operations.toolsets`` plus the committed
        scan of the SDK, the examples/dev scripts, the plugin hooks and the
        dashboard (``server.operations.reach``). ``{"http_only"}`` means nothing but a
        raw ``/v1/*`` POST reaches it."""
        from server.operations.reach import op_reach

        return op_reach(self.name)

    @property
    def returns_content(self) -> bool:
        """Whether the answer holds a content field (``server.operations.content``): text
        or rows a document, memory, record, code file or upstream wrote. Derived from the
        output model's tags and names, never declared."""
        from server.operations.content import returns_content

        return returns_content(self)

    @property
    def census_class(self) -> CensusClass | None:
        """How a call serves per-item content: the op's class in
        ``server.operations.content.CENSUS``, None for an op that answers no content."""
        from server.operations.content import census_class

        return census_class(self)

    @property
    def budget_p99_ms(self) -> int:
        """The design-target p99 latency in Loom time, from the budgets table in
        `server/settings/catalog.py`. A successful request whose Loom time (its time less
        its waits on model providers and live sources) runs longer emits a
        `budget.violated` event; `effective_budget_ms` applies the deployment's overrides
        and multiplier."""
        return OP_BUDGETS_P99_MS[self.name]

    @property
    def shape_budgets_p99_ms(self) -> dict[str, int]:
        """p99 budgets for the request shapes the handler notes at run time
        (`server.observability.budget_shape`), `{shape: ms}`; the catalogue
        (`/v1/operations`) lists them so a client can size its own timeouts."""
        return dict(OP_SHAPE_BUDGETS_P99_MS.get(self.name, {}))

    @property
    def http_path(self) -> str:
        return f"/v1/{self.name}"

    @property
    def mcp_tool_name(self) -> str:
        return self.mcp_tool or f"loom_{self.name.replace('.', '_')}"
