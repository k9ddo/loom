"""A live source's cards: the schema-card documents of its allowed tables, and the
catalogue cards of the source and its approved operations.

Schema cards (`server.live.domain.cards`) are knowledge documents in the source's
namespace, written as `LIVE_CARDS_ACTOR`, which no token writes as, and the knowledge
plane refuses every other writer at their prefix (`LIVE_CARD_LOCKED`). A cards run builds
them in steps, each under the registration's own `live.cards` claim: a step reads the head
again under its claim, so it sees the latest approval or schema, and writes or retires at
most CARDS_PER_STEP cards whose digest differs from the stored one, so a repeated or
resumed run writes nothing that did not change. A run starts right after an add, a rotate
and an approval, and after a re-check whose checklist stored another description of the
tables (`schedule_refresh`), never inside the check worker's pass. It runs in a task of its
own, with an empty context: it carries neither the caller's token nor a worker's pass.

The value index of a card lists the values of the columns an admin chose, on a table whose
figures the admin attested: an Enum column's from its type, with no statement sent; any
other column's read from a bounded prefix of the table, so the list is a sample and a
value missing from it may still exist. A read that fails, runs past VALUES_S, finds more
values than `live_value_index_max_values` or a value longer than VALUE_MAX_CHARS leaves
its column out, with the reason on the card.

`LiveCards` is the catalogue's provider of live sources (`catalog.register_provider`): one
card per registration with the operations the caller's role and subject admit, read in
three statements whatever the number of registrations, and an index line of each
registration and operation, which holds no probe state.

The live plane loads no knowledge module at import time: each is imported in the
function that uses it.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Literal

from clickhouse_connect.datatypes.registry import get_from_name

from server.auth.context import current_auth, current_auth_var
from server.core import leases
from server.core.background import (
    bounded_gather,
    detached_task,
    gather_or_cancel,
    register_deferred_task,
)
from server.core.ch import set_query_tag
from server.core.ch_errors import error_code
from server.core.datetimes import utc_now
from server.core.errors import OverloadedError
from server.core.read_envelope import NextCall, SourceState
from server.core.ttl_cache import MISS, TtlCache
from server.live.app import broker, registrations
from server.live.app.reach import LiveReach
from server.live.domain import cards, digests, outcomes, schema_text
from server.live.domain.cards import ColumnValues
from server.live.domain.model import Operation, SourceRow
from server.live.store import remote_clickhouse, specs
from server.live.store.specs import ActiveOp
from server.llm import customer
from server.memory.domain.provenance import pipeline_actor
from server.settings import settings

if TYPE_CHECKING:
    from server.knowledge.api.models_catalog import CatalogCard, LiveOperationView
    from server.knowledge.app.catalog import IndexLine

log = logging.getLogger(__name__)

# not a setting: the work of one cards step under its claim
CARDS_STEP_S: Final = 60.0
# not a setting: card writes and retirements in one step; the next step makes the rest
CARDS_PER_STEP: Final = 8
# not a setting: steps in one run, enough for OBJECTS_MAX cards; a longer run resumes at
# the next change
CARDS_RUN_STEPS: Final = 33
# not a setting: the value reads of one run, at most `limits.max_in_flight` at once
VALUES_S: Final = 20.0
# not a setting: the rows a value read scans at most, far below a pinned max_rows_to_read
VALUE_SCAN_ROWS: Final = 100_000
# not a setting: one value read's bound on the target, as a checklist statement's
VALUE_STATEMENT_S: Final = 10
# not a setting: tries to take the live.cards claim after a change, and the wait between
CARDS_LEASE_TRIES: Final = 3
CARDS_LEASE_WAIT_S: Final = 10.0
# not a setting: cards runs one process does at once; a burst of schema changes queues
CARDS_RUNS_AT_ONCE: Final = 2
# not a setting: an applied remove's inline retirement of every schema card, below the
# op's client timeout, and its wait for a cards step that holds the claim
RETIRE_S: Final = 150.0
RETIRE_WAIT_S: Final = 20.0
# not a setting: schema cards one retirement deletes at once
RETIRE_AT_ONCE: Final = 4
# not a setting: a page of the stored cards under a source's prefix, and the pages read
_PAGE: Final = 500
_PAGES_MAX: Final = 4
# not a setting: the catalogue's spec reads are kept as long as a registration head
_OPS_TTL_S: Final = 5.0
# The principal a value read is counted under on the target, as a re-check's.
_PRINCIPAL: Final = "service"
VALUES_SQL: Final = (
    "SELECT DISTINCT toString(v) AS v FROM ("
    "SELECT {col:Identifier} AS v FROM {db:Identifier}.{tbl:Identifier} "
    "LIMIT {scan:UInt32}) LIMIT {n:UInt32}"
)

_RUNS = asyncio.Semaphore(CARDS_RUNS_AT_ONCE)
ProbeState = Literal["ok", "failing", "unknown"]
# A stored probe state a card shows as it is; any other reads unknown.
_PROBE_STATES: Final[dict[str, ProbeState]] = {"ok": "ok", "failing": "failing"}
_Ops = dict[tuple[str, str], tuple[ActiveOp, ...]]
_Headers = dict[tuple[str, str], Mapping[str, Any]]
_OPS: TtlCache[tuple[str, frozenset[tuple[str, str, str]]], tuple[_Ops, _Headers]] = TtlCache(
    _OPS_TTL_S, name="live.card_operations", maxsize=1_000
)


def _claim(org: str, ns: str, name: str) -> str:
    return f"live.cards/{org}/{ns}/{name}"


@contextlib.contextmanager
def _as_cards_writer() -> Iterator[None]:
    """Writes in the block are the cards writer's: `LIVE_CARDS_ACTOR`, and no caller,
    whose token a run never carries anyway."""
    from server.knowledge.domain.sources import LIVE_CARDS_ACTOR

    bound = current_auth_var.set(None)
    try:
        with pipeline_actor(LIVE_CARDS_ACTOR):
            yield
    finally:
        current_auth_var.reset(bound)


# ---- value reads


def enum_values(column_type: str) -> tuple[str, ...] | None:
    """The values of an Enum8 or Enum16 type, also inside Nullable or LowCardinality;
    None for any other type, and for one the driver cannot parse."""
    try:
        parsed = get_from_name(column_type)
    except Exception:  # noqa: BLE001 — a type the driver cannot parse is read from the table
        return None
    if parsed.base_type not in ("Enum8", "Enum16"):
        return None
    return tuple(str(k) for k in parsed.type_def.keys)


def _judged(values: Sequence[str], most: int, *, sampled: bool) -> ColumnValues:
    if len(values) > most:
        return ColumnValues(reason=cards.too_many(most))
    if any(len(v) > cards.VALUE_MAX_CHARS for v in values):
        return ColumnValues(reason=cards.TOO_LONG)
    return ColumnValues(tuple(values), sampled=sampled)


def _value_settings() -> dict[str, Any]:
    """What a value read sends: its bound and its tag on the target, and the transport
    settings, sent as URL parameters, that name the statement and its principal."""
    return {
        "max_execution_time": VALUE_STATEMENT_S,
        "log_comment": json.dumps({"loom_check": "values"}),
        "query_id": f"loom_check_{uuid.uuid4().hex}_values",
        "quota_key": digests.principal_tag(_PRINCIPAL, secret=settings.jwt_secret),
    }


async def _read_column(client: Any, obj: str, column: str, most: int) -> ColumnValues:
    db, table = obj.split(".", 1)
    rows = await remote_clickhouse.query(
        client,
        VALUES_SQL,
        {"col": column, "db": db, "tbl": table, "scan": VALUE_SCAN_ROWS, "n": most + 1},
        settings=_value_settings(),
    )
    return _judged([str(r["v"]) for r in rows], most, sampled=True)


async def read_values(row: SourceRow) -> dict[str, dict[str, ColumnValues]]:
    """{table: {column: values}} of the registration's value columns on its attested
    tables: an Enum column's from its type, any other's read from the table, at most
    `limits.max_in_flight` at once and all within VALUES_S. A column whose read had not
    ended by then reads "the read did not finish". Nothing is read with
    `live_value_index_max_values` at zero."""
    most = int(settings.live_value_index_max_values)
    if most <= 0:
        return {}
    attested = set(row.attested_objects)
    types = {
        o.object: {c.name: c.type for c in o.columns}
        for o in schema_text.objects_from_json(row.objects_json)
    }
    out: dict[str, dict[str, ColumnValues]] = {}
    reads: list[tuple[str, str]] = []
    for value_column in row.value_columns:
        obj, _, column = value_column.rpartition(".")
        column_type = types.get(obj, {}).get(column)
        if obj not in attested or column_type is None:
            continue
        if (listed := enum_values(column_type)) is not None:
            out.setdefault(obj, {})[column] = _judged(listed, most, sampled=False)
        else:
            out.setdefault(obj, {})[column] = ColumnValues(reason=cards.NOT_FINISHED)
            reads.append((obj, column))
    if not reads or row.engine != "clickhouse":
        return out
    # Imported here: the engine loads the broker's runners, which a cards run needs only
    # for its value reads.
    from server.live.app.engines.clickhouse import client_for

    async def one(client: Any, obj: str, column: str) -> None:
        try:
            out[obj][column] = await _read_column(client, obj, column, most)
        except Exception as e:  # noqa: BLE001 — a failed read leaves its column out of the index
            log.info(
                "live cards %s: a value read failed: %s",
                row.source_name,
                outcomes.upstream_class(error_code(e)),
            )

    try:
        async with asyncio.timeout(VALUES_S), client_for(row, row.host) as client:
            await bounded_gather(row.limits.max_in_flight, (one(client, o, c) for o, c in reads))
    except TimeoutError:
        log.info("live cards %s: value reads cut at %.0f s", row.source_name, VALUES_S)
    except Exception as e:  # noqa: BLE001 — an unreachable target leaves every read column out
        log.info("live cards %s: no value read: %s", row.source_name, type(e).__name__)
    return out


# ---- writing and retiring schema cards


@dataclass(frozen=True, slots=True)
class CardsRefresh:
    written: int
    retired: int
    # Retirements a legal hold refused: the card stays.
    kept: int
    # Changes left past the step's limit: the next step makes them.
    more: bool


async def _stored(org: str, ns: str, prefix: str) -> dict[str, Any]:
    """The live documents under `prefix`, by address, whoever wrote them: at most
    _PAGES_MAX pages; a prefix holding more is retired over later runs."""
    from server.knowledge.app import address_copies

    found: dict[str, Any] = {}
    after = ""
    for _ in range(_PAGES_MAX):
        page = await address_copies.page(org, ns, prefix, after, _PAGE)
        found |= {c.source_uri: c for c in page}
        if len(page) < _PAGE:
            break
        after = page[-1].source_uri
    return found


async def _retire(org: str, ns: str, uri: str) -> tuple[int, int]:
    """(retired, kept) of deleting the card at `uri` as the cards writer, with the audit
    row the transport writes for `knowledge.delete`. A legal hold keeps it."""
    from server.core.errors import HoldsUnreadableError, LegalHoldError
    from server.core.pg_lease import PublicationPending
    from server.knowledge.api.models_knowledge import KnowledgeDeleteInput
    from server.knowledge.app import writes
    from server.knowledge.domain.sources import LIVE_CARDS_ACTOR
    from server.observability import audit

    try:
        with _as_cards_writer():
            out = await writes.handle_knowledge_delete(
                KnowledgeDeleteInput(org=org, namespace=ns, source_uri=uri),
                review_route="internal:live-schema-cards",
            )
        deleted = out.deleted
    except PublicationPending:  # committed; the delivery worker publishes it
        deleted = True
    except (LegalHoldError, HoldsUnreadableError):  # a hold wins; the card stays
        log.info("live card %s kept: legal hold", uri)
        return 0, 1
    if deleted:
        await audit.emit(
            "knowledge.delete",
            org=org,
            namespace=ns,
            actor=LIVE_CARDS_ACTOR,
            subject={"source_uri": uri},
        )
    return int(deleted), 0


def _wanted(
    row: SourceRow, header: Mapping[str, Any], values: Mapping[str, Mapping[str, ColumnValues]]
) -> dict[str, cards.TableCard]:
    """The card of each allowed table the stored description holds, by address."""
    described = {o.object: o for o in schema_text.objects_from_json(row.objects_json)}
    overrides = cards.overrides_of(header)
    attested = set(row.attested_objects)
    built = (
        cards.table_card(
            namespace=row.namespace,
            source_name=row.source_name,
            source_id=row.source_id,
            obj=described[o],
            overrides=overrides.get(o),
            attested=o in attested,
            values=values.get(o, {}),
        )
        for o in row.objects
        if o in described
    )
    return {c.address: c for c in built}


async def refresh_schema_cards(
    row: SourceRow,
    header: Mapping[str, Any],
    values: Mapping[str, Mapping[str, ColumnValues]],
    *,
    limit: int,
) -> CardsRefresh:
    """At most `limit` card writes and retirements; the rest wait for the next step, which
    finds the cards already written unchanged by their digest. A retirement a hold
    refuses does not count against `limit`. No `pass_context.check_stop()`: a cards run
    belongs to no pass, and its claim's block ends a step whose claim is lost."""
    from server.core.pg_lease import PublicationPending
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
    from server.knowledge.app import writes
    from server.knowledge.domain.sources import LIVE_CARDS_ACTOR

    want = _wanted(row, header, values)
    have = await _stored(row.org, row.namespace, cards.card_prefix(row.source_name))
    changes = [
        address
        for address, card in want.items()
        if not (
            (stored := have.get(address)) is not None
            and stored.actor == LIVE_CARDS_ACTOR
            and stored.revision == card.digest
        )
    ]
    gone = sorted(a for a in have if a not in want)
    written = retired = kept = tried = 0
    for address in changes[:limit]:
        card = want[address]
        with _as_cards_writer(), contextlib.suppress(PublicationPending):
            # No caller reads the answer, so the write runs no duplicate read.
            await writes.handle_knowledge_upsert(
                KnowledgeUpsertInput(
                    org=row.org,
                    namespace=row.namespace,
                    source_uri=address,
                    content=card.content,
                    title=card.title,
                    description=card.description,
                    tags=list(card.tags),
                    metadata=dict(card.metadata),
                    source_class="derived",
                ),
                duplicate_hints=False,
                review_route="internal:live-schema-cards",
            )
        written += 1
    for address in gone:
        if written + retired >= limit:
            break
        one, held = await _retire(row.org, row.namespace, address)
        retired, kept, tried = retired + one, kept + held, tried + 1
    return CardsRefresh(written, retired, kept, more=len(changes) > written or tried < len(gone))


async def retire_registration(row: SourceRow) -> int:
    """Retire every schema card of `row`, RETIRE_AT_ONCE at a time: how many a legal hold
    kept. A remove calls it under `retiring`, before it writes the tombstone; an error
    fails the remove, which the admin sends again."""
    have = await _stored(row.org, row.namespace, cards.card_prefix(row.source_name))
    done = await bounded_gather(
        RETIRE_AT_ONCE, (_retire(row.org, row.namespace, uri) for uri in sorted(have))
    )
    return sum(held for _, held in done)


@contextlib.asynccontextmanager
async def retiring(org: str, ns: str, name: str) -> AsyncIterator[None]:
    """Hold the registration's cards claim for an applied remove: no cards step runs
    beside its retirement, and one that starts after it reads the tombstone. A step that
    keeps the claim past RETIRE_WAIT_S refuses the remove, which may be sent again."""
    async with leases.holding(
        _claim(org, ns, name), ttl_s=leases.claim_ttl_s(RETIRE_S), wait_s=RETIRE_WAIT_S
    ) as held:
        if not held:
            raise OverloadedError(
                "the live source's cards are being written; remove it again shortly",
                retry_after_s=int(CARDS_LEASE_WAIT_S),
            )
        yield


def publish(org: str, ns: str) -> None:
    """The namespace's catalogue index refreshed beside the caller, which does not wait: a
    failed refresh keeps the old lines, and the next change or governance pass refreshes
    again."""
    from server.knowledge.app import catalog_section

    catalog_section.start_refresh(org, ns)


# ---- the cards run


async def run_cards(org: str, ns: str, name: str, *, publish_always: bool = False) -> bool:
    """Cards steps until none is left to write, each under its own claim: False when
    another process holds the claim, whose run builds the cards. The values are read once
    per run, so every step compares against the same sample. A run ends at a step with
    nothing left, at one that changed nothing (only cards a hold keeps are left), or after
    CARDS_RUN_STEPS steps; the next change resumes it. A refused or removed registration
    is left as it is."""
    values: dict[str, dict[str, ColumnValues]] | None = None
    changed = False
    for _ in range(CARDS_RUN_STEPS):
        async with leases.holding(
            _claim(org, ns, name), ttl_s=leases.claim_ttl_s(CARDS_STEP_S)
        ) as held:
            if not held:
                return False
            # Read under the claim: a step never writes from a stale head.
            row = await registrations.row(org, ns, name, fresh=True)
            if row is None or row.deleted or row.check_state not in ("pending", "ready"):
                return True
            header = await specs.header(org, ns, name, row.active_spec)
            with customer.for_org(org, namespace=ns):
                if values is None:
                    values = await read_values(row)
                out = await refresh_schema_cards(row, header, values, limit=CARDS_PER_STEP)
        changed = changed or bool(out.written or out.retired)
        if not out.more or not (out.written or out.retired):
            break
    if publish_always or changed:
        publish(org, ns)  # an approval changes the operations' lines too
    return True


async def _refresh_soon(org: str, ns: str, name: str) -> None:
    set_query_tag("live.cards")
    for _ in range(CARDS_LEASE_TRIES):
        try:
            # The try holds every claim the run takes: a step cut at its block's end raises
            # ClaimExpired there, which is logged here, never left as a task error.
            async with _RUNS:
                if await run_cards(org, ns, name, publish_always=True):
                    return
        except Exception as e:  # noqa: BLE001 — a failed or cut run leaves the rest to the next change
            log.warning("live cards %s/%s: the run failed: %s", ns, name, type(e).__name__)
            return
        await asyncio.sleep(CARDS_LEASE_WAIT_S)  # another run holds the claim and builds them


def schedule_refresh(org: str, ns: str, name: str) -> None:
    """A cards run for the registration, beside the caller, which does not wait. It runs
    with an empty context: no caller's token, request or worker pass reaches it, so a run
    a worker's re-check scheduled outlives the pass that stopped."""
    register_deferred_task(detached_task(_refresh_soon(org, ns, name), name="live-cards"))


# ---- the catalogue cards


async def _ops_and_headers(org: str, keys: Sequence[tuple[str, str, str]]) -> tuple[_Ops, _Headers]:
    """Every key's operations and spec header, in two statements run together, kept
    _OPS_TTL_S by the keys."""
    cache_key = (org, frozenset(keys))
    if (hit := _OPS.get(cache_key, MISS)) is not MISS:
        return hit
    started = time.monotonic()
    ops_read = asyncio.ensure_future(specs.active_operations(org, keys))
    headers_read = asyncio.ensure_future(specs.headers(org, keys))
    await gather_or_cancel(ops_read, headers_read)
    found = (ops_read.result(), headers_read.result())
    _OPS.put(cache_key, found, started=started)
    return found


def _example(address: str, op: Operation) -> NextCall:
    return NextCall(
        op="live.query", arguments={"calls": [{"op": address, "params": dict(op.golden_params)}]}
    )


def _op_view(row: SourceRow, active: ActiveOp) -> LiveOperationView:
    from server.knowledge.api.models_catalog import LiveOperationView, LiveParamView

    op = active.operation
    address = f"{row.namespace}/{row.source_name}/{op.id}"
    state = _PROBE_STATES.get(active.probe_state, "unknown")
    return LiveOperationView(
        id=op.id,
        address=address,
        kind=op.kind,
        title=op.title,
        description=op.description,
        params=[
            LiveParamView(
                name=p.name,
                type=p.type,
                required=p.required,
                values=list(p.values),
                max_range_s=p.max_range_s,
                pair=p.pair,
                description=p.description,
            )
            for p in op.params
        ],
        columns=[(n, t) for n, t in op.columns],
        probe_state=state,
        probed_at=active.probed_at,
        probe_reason=active.probe_reason,
        example=_example(address, op),
    )


def _state(row: SourceRow) -> SourceState:
    """A registration's state as a catalogue card names it: a ready one serving is
    current, a pending one unknown, and a refused or stale one not syncing."""
    serving, _ = registrations.serving_state(row, utc_now())
    if serving == "ready":
        return "current"
    return "unknown" if serving == "pending" else "not_syncing"


class LiveCards:
    """The catalogue's live sources: a card per registration, and index lines."""

    async def _admitted(
        self, reach: LiveReach, ns: str, ops: Sequence[ActiveOp], seen: dict[Any, bool]
    ) -> list[ActiveOp]:
        out: list[ActiveOp] = []
        for a in ops:
            key = (ns, a.operation.audience)
            if (verdict := seen.get(key)) is None:
                verdict = seen[key] = await reach.audience_admits(ns, a.operation.audience) is True
            if verdict:
                out.append(a)
        return out

    async def cards(self, org: str, namespaces: Sequence[str]) -> list[CatalogCard]:
        """The card of every live registration of `namespaces`, which the caller reads,
        each listing the operations its role and subject admit: one registration read and
        two spec reads, whatever the number of registrations, and one role read per
        namespace and role an audience names."""
        from server.knowledge.api.models_catalog import (
            CatalogCard,
            LiveCardView,
            ModeView,
            RungView,
        )
        from server.live.app.sources import ad_hoc_allowed  # sources imports this module

        rows = await registrations.rows(org, namespaces)
        if not rows:
            return []
        keys = sorted({(r.namespace, r.source_name, r.active_spec) for r in rows if r.active_spec})
        ops_by, headers = await _ops_and_headers(org, keys)
        reach = broker.request_reach(current_auth())
        live = RungView(name="live")
        seen: dict[Any, bool] = {}
        out: list[CatalogCard] = []
        for row in rows:
            where = (row.namespace, row.source_name)
            ops = await self._admitted(reach, row.namespace, ops_by.get(where, ()), seen)
            description = headers.get(where, {}).get("description")
            out.append(
                CatalogCard(
                    type="registration",
                    name=row.source_name,
                    namespace=row.namespace,
                    kind=f"live_{row.engine}",
                    engine="native",
                    owner="namespace",
                    state=_state(row),
                    description=description if isinstance(description, str) else None,
                    date_kind="event",
                    mode=ModeView(computed=live, capability_ceiling=live, terms_ceiling=live),
                    quality_tier="live",
                    live=LiveCardView(
                        source_name=row.source_name,
                        engine=row.engine,
                        active_spec=row.active_spec,
                        operations=[_op_view(row, a) for a in ops],
                        schema_cards=[cards.card_address(row.source_name, o) for o in row.objects],
                        ad_hoc_sql=ad_hoc_allowed(row),
                    ),
                )
            )
        return out

    async def index_lines(self, org: str, namespace: str) -> list[IndexLine]:
        """A line of each registration and one of each operation of its approved spec,
        with no audience applied: the catalogue section serves an operation's line only
        through the card that lists it for its reader."""
        from server.knowledge.app.catalog import IndexLine
        from server.knowledge.domain.catalog_card import index_key, index_line

        rows = await registrations.rows(org, [namespace])
        if not rows:
            return []
        keys = sorted({(r.namespace, r.source_name, r.active_spec) for r in rows if r.active_spec})
        ops_by, headers = await _ops_and_headers(org, keys)
        lines: list[IndexLine] = []
        for row in rows:
            where = (row.namespace, row.source_name)
            description = headers.get(where, {}).get("description")
            line = index_line(
                row.source_name,
                f"live_{row.engine}",
                "live",
                "live",
                description if isinstance(description, str) else None,
            )
            lines.append(
                IndexLine("registration", row.source_name, row.source_name, line, row.source_id)
            )
            for a in ops_by.get(where, ()):
                op = a.operation
                lines.append(
                    IndexLine(
                        "operation",
                        index_key(row.source_name, op.id),
                        op.id,
                        cards.op_line(row.namespace, row.source_name, op),
                        row.source_id,
                        op.id,
                    )
                )
        return lines
