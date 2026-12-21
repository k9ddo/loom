"""`entity.history`: a name's cluster, the decisions people made, the automatic joins and
the joins the upgrade separated; by name (`entity`), by name prefix (`prefix`) or for
the whole namespace.

Three lists page, each with its own position in one cursor
(`server.memory.domain.entity_history_cursor`): `decisions`, `automatic_joins` and
`upgrade_separated`. A call with a cursor answers only the lists it names, so a call
with `only` pages one list without moving another.

Every read of decisions follows the identity-key rule, so a read on any replica that
starts after `entity.decide` answered shows the decision: by name, the decision reads
are sequential when the cluster's were (`EntityIdentity.sequential`); namespace-wide, or
by a name whose cluster could not be read, when the namespace's identity key landed
within the window. Map reads stay plain."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from typing import Any, Final

from server.core.ch import get_client, sequential_reads
from server.core.cursor_envelope import filters_digest
from server.core.datetimes import as_aware_utc
from server.core.errors import BackendUnavailableError, ValidationError
from server.memory.api.models_entity import (
    AutomaticJoin,
    EntityHistoryInput,
    EntityHistoryOutput,
    EntityView,
    NameMatch,
    NameMember,
    UpgradeSeparated,
)
from server.memory.app import identity as identity_app
from server.memory.app.entity_views import (
    by_id,
    by_parts,
    decision_view,
    hidden_ref,
    members,
    ref,
    shown,
    stored_name,
)
from server.memory.app.facts import cluster_types
from server.memory.domain import entity_history_cursor as cursors
from server.memory.domain.entity_history_cursor import Position
from server.memory.domain.entity_identity import (
    HOPS,
    PERSON_KINDS,
    Decision,
    Facts,
    MapRow,
    confidence_band,
    decisions,
    identifiers_differ,
    join_decision,
    star,
    strategy_label,
)
from server.memory.domain.entity_kinds import refuse_entity_addresses
from server.memory.domain.graph_quality import fold_case
from server.memory.store import entity_identity as store
from server.observability import degradations

OP: Final = "entity.history"
# not a setting: the names a prefix answers
MATCHES_SHOWN: Final = 20
# not a setting: the key rows each prefix read answers
PREFIX_ROWS: Final = 2000
# not a setting: the matched names a prefix ranks by degree
DEGREE_READ: Final = 500
# not a setting: the other members a name match lists
MATCH_MEMBERS: Final = 10
# The `decided_by` that selects each list.
_SELECTS: Final = {
    "decisions": "person",
    "automatic_joins": "automatic",
    "upgrade_separated": "automatic",
}


def _decided_by(input: EntityHistoryInput, entity: str) -> str:
    if input.decided_by is not None:
        return input.decided_by
    if input.only in _SELECTS:
        return _SELECTS[input.only]
    return "all" if entity else "person"


def _refuse(input: EntityHistoryInput, entity: str, decided_by: str) -> None:
    """The field combinations no list answers."""

    def refused(message: str, field: str) -> ValidationError:
        return ValidationError(message, reason="field_not_allowed", field=field)

    if entity and input.prefix is not None:
        raise refused("send entity or prefix, not both", "prefix")
    if input.only is None:
        return
    if entity:
        raise refused("only answers one list of the namespace; send it without entity", "only")
    if input.only == "matches":
        if input.prefix is None or input.decided_by is not None:
            raise refused("only: matches needs prefix and takes no decided_by", "only")
        return
    if input.only == "automatic_joins" and input.prefix is not None:
        raise refused("prefix cannot narrow automatic_joins; send it without prefix", "only")
    if decided_by not in ("all", _SELECTS[input.only]):
        raise refused(f"decided_by: {decided_by} leaves {input.only} out", "decided_by")


def _lists(input: EntityHistoryInput, decided_by: str, prefix: str | None) -> set[str]:
    """The lists the request answers."""
    out = set()
    if decided_by in ("person", "all"):
        out.add("decisions")
    if decided_by in ("automatic", "all"):
        out.add("upgrade_separated")
        if prefix is None:
            out.add("automatic_joins")
    if input.only is not None:
        out &= {input.only}
    return out


async def handle_entity_history(input: EntityHistoryInput) -> EntityHistoryOutput:
    refuse_entity_addresses(entity=input.entity)
    entity = stored_name(input.entity or "", "entity")
    prefix = fold_case(input.prefix) if input.prefix is not None else None
    decided_by = _decided_by(input, entity)
    _refuse(input, entity, decided_by)
    lists = _lists(input, decided_by, prefix)
    digest = filters_digest(
        {
            "org": input.org,
            "namespace": input.namespace,
            "entity": entity,
            "prefix": prefix,
            "decided_by": decided_by,
            "gate_reason": input.gate_reason,
            "exclude_restored": input.exclude_restored,
            "exclude_decided": input.exclude_decided,
            "include_revoked": input.include_revoked,
            "only": input.only,
        }
    )
    after: dict[str, Position] = {}
    if input.cursor:
        after = cursors.decode(input.cursor, digest, by_entity=bool(entity))
        lists &= set(after)
    out = EntityHistoryOutput()
    ch = get_client()
    if entity:
        positions = await _by_entity(out, ch, input, entity, lists, after)
    else:
        answers_matches = not input.cursor and input.only in (None, "matches")
        positions, out.matches = await asyncio.gather(
            _namespace(out, ch, input, prefix, lists, after),
            _matches(ch, input, prefix if answers_matches else None),
        )
    out.next_cursor = cursors.encode(positions, digest)
    return out


def _page[T](rows: Sequence[T], limit: int) -> tuple[Sequence[T], bool]:
    """The first `limit` of `rows` read with one more, and whether there were more."""
    return rows[:limit], len(rows) > limit


def _ms(row: store.DecisionRow) -> int:
    return round(as_aware_utc(row.decided_at).timestamp() * 1000)


def _separated(row: store.DecisionRow, restored: Decision | None) -> UpgradeSeparated:
    return UpgradeSeparated(
        decision_id=row.decision_id,
        mention=row.entity,
        former_canonical=row.other,
        gate_reason=row.gate_reason,
        separated_at=row.decided_at,
        joinable=not identifiers_differ(row.entity, row.other),
        restored=ref(restored) if restored else None,
    )


def _join(row: MapRow, decided: Decision | None) -> AutomaticJoin:
    return AutomaticJoin(
        mention=row.mention,
        canonical=row.canonical,
        strategy=row.strategy,
        strategy_label=strategy_label(row.strategy),
        confidence=row.confidence,
        confidence_band=confidence_band(row.confidence),
        created_at=row.created_at,
        person_decision=ref(decided) if decided else None,
    )


def _reads(sequential: bool | None) -> AbstractContextManager[None]:
    return sequential_reads() if sequential else nullcontext()


async def _naming(
    ch: Any, input: EntityHistoryInput, names: Iterable[str], **kw: Any
) -> list[store.DecisionRow]:
    parts = await by_parts(
        lambda part: store.decisions_naming(
            ch, org=input.org, namespace=input.namespace, names=part, detail=True, **kw
        ),
        names,
    )
    return list(by_id(r for part in parts for r in part).values())


async def _by_entity(
    out: EntityHistoryOutput,
    ch: Any,
    input: EntityHistoryInput,
    entity: str,
    lists: set[str],
    after: Mapping[str, Position],
) -> dict[str, Position]:
    """The name's cluster and the lists of it: its decisions newest first, the joins the
    gather read, the upgrade's entries naming its names. A cursor's positions page these
    lists only. When the identity cannot be read, a first page lists the name as
    written: no cluster and no joins, the decisions and entries naming the name itself
    (`degraded` names `identity_unavailable`) and no cursor; a continuation answers 503
    `identity_unavailable` before listing anything, so the same cursor resumes later."""
    identity = await identity_app.resolve_stored(input.org, input.namespace, [entity], op=OP, ch=ch)
    if identity.degraded and after:
        raise BackendUnavailableError(
            "identity could not be read; send the same cursor again",
            operation=OP,
            reason="identity_unavailable",
        )
    facts = identity.facts
    names: Sequence[str] = (entity,)
    sequential = identity.sequential
    if identity.degraded:
        sequential = await identity_app.decisions_in_window(input.org, input.namespace, ch=ch)
    else:
        names = identity.by_name[entity].names
    with _reads(sequential):
        made, separated, types = await asyncio.gather(
            _naming(ch, input, names, include_revoked=input.include_revoked)
            if "decisions" in lists
            else _empty(),
            _naming(ch, input, names, kinds=("upgrade_separated",), include_revoked=True)
            if "upgrade_separated" in lists
            else _empty(),
            cluster_types(ch, input, [entity], identity, op=OP),
        )
        if identity.degraded and separated:
            # The `same` decisions a gather reads, for each entry's `restored`.
            sames = await _naming(ch, input, names, kinds=("same",))
            facts = Facts(decisions=decisions(r.decision() for r in sames))
    reasons = {r.decision_id: r.reason for r in made}
    if identity.degraded:
        out.entity = EntityView(name=entity, display_name=entity, entity_type=types.get(entity, ""))
    else:
        out.entity = _entity_view(identity, entity, types, reasons)
    positions: dict[str, Position] = {}
    limit = input.limit
    if "decisions" in lists:
        newest = sorted(made, key=lambda r: (_ms(r), r.decision_id), reverse=True)
        if "decisions" in after:
            newest = [r for r in newest if (_ms(r), r.decision_id) < after["decisions"]]
        page, more = _page(newest, limit)
        out.decisions = [decision_view(r) for r in page]
        if more:
            positions["decisions"] = (_ms(page[-1]), page[-1].decision_id)
    if "automatic_joins" in lists and not identity.degraded:
        joins = sorted(
            (
                row
                for n in names
                if (row := facts.forward.get(n)) and row.canonical != n and star(facts, n) != n
            ),
            key=lambda row: (row.confidence, row.mention),
        )
        if "automatic_joins" in after:
            _, confidence, mention = after["automatic_joins"]
            joins = [row for row in joins if (row.confidence, row.mention) > (confidence, mention)]
        page_rows, more = _page(joins, limit)
        out.automatic_joins = _decided(facts, page_rows, input.exclude_decided)
        if more:
            last = page_rows[-1]
            positions["automatic_joins"] = ("", last.confidence, last.mention)
    if "upgrade_separated" in lists:
        positions.update(_entity_separated(out, input, facts, set(names), separated, after))
    # The name as written is not the cluster's listing: no cursor continues it.
    return {} if identity.degraded else positions


def _entity_view(
    identity: identity_app.EntityIdentity,
    entity: str,
    types: Mapping[str, str],
    reasons: Mapping[str, str],
) -> EntityView:
    """The cluster of `entity` as the gather read it."""
    facts = identity.facts
    cluster = identity.by_name[entity]
    known = entity in facts.forward
    listed = shown(cluster, [entity], facts.degree) if known or len(cluster.names) > 1 else []
    hidden = cluster.hidden.get(entity)
    return EntityView(
        name=entity,
        display_name=cluster.display_name,
        known=known,
        hidden=hidden_ref(hidden, reasons) if hidden else None,
        entity_type=types.get(entity, ""),
        degree=facts.degree.get(entity, 0),
        members=members(facts, cluster, listed, reasons),
        members_total=len(cluster.names) if listed else 0,
    )


async def _empty() -> list[store.DecisionRow]:
    return []


def _decided(facts: Facts, rows: Iterable[MapRow], exclude_decided: bool) -> list[AutomaticJoin]:
    """Each join with the person decision in force that applies to it; those that have
    one left out under `exclude_decided`."""
    joins = [_join(row, join_decision(facts, row.mention, row.canonical)) for row in rows]
    return [j for j in joins if not (exclude_decided and j.person_decision)]


def _restoring(facts: Facts, row: store.DecisionRow) -> Decision | None:
    """The newest `same` in force on the pair an `upgrade_separated` entry names."""
    pair = {row.entity, row.other}
    sames = (d for d in reversed(facts.decisions.ordered) if d.kind == "same")
    return next((d for d in sames if {d.entity, d.other} == pair), None)


def _entity_separated(
    out: EntityHistoryOutput,
    input: EntityHistoryInput,
    facts: Facts,
    names: set[str],
    rows: Sequence[store.DecisionRow],
    after: Mapping[str, Position],
) -> dict[str, Position]:
    """The upgrade's entries naming the cluster, each once under the cluster name it
    names (the smaller when it names two), in (name, id) order."""
    entries = []
    for row in rows:
        restored = _restoring(facts, row)
        if not (input.exclude_restored and restored):
            name = min(n for n in (row.entity, row.other) if n in names)
            entries.append((name, row.decision_id, row, restored))
    out.upgrade_separated_counts = dict(Counter(e[2].gate_reason for e in entries))
    if input.gate_reason is not None:
        entries = [e for e in entries if e[2].gate_reason == input.gate_reason]
    entries.sort(key=lambda e: (e[0], e[1]))
    if "upgrade_separated" in after:
        entries = [e for e in entries if (e[0], e[1]) > after["upgrade_separated"]]
    page, more = _page(entries, input.limit)
    out.upgrade_separated = [_separated(row, restored) for _, _, row, restored in page]
    return {"upgrade_separated": page[-1][:2]} if more else {}


async def _namespace(
    out: EntityHistoryOutput,
    ch: Any,
    input: EntityHistoryInput,
    prefix: str | None,
    lists: set[str],
    after: Mapping[str, Position],
) -> dict[str, Position]:
    """The namespace's lists, narrowed by `prefix`: decisions and the upgrade's entries
    by name, joins lowest confidence first."""
    if not lists:
        return {}
    sequential = await identity_app.decisions_in_window(input.org, input.namespace, ch=ch)
    tasks = []
    if "decisions" in lists:
        tasks.append(_decisions_page(out, ch, input, prefix, after, sequential))
    if "upgrade_separated" in lists:
        tasks.append(_separated_page(out, ch, input, prefix, after, sequential))
    if "automatic_joins" in lists:
        tasks.append(_joins_page(out, ch, input, after, sequential))
    positions: dict[str, Position] = {}
    for found in await asyncio.gather(*tasks):
        positions.update(found)
    return positions


async def _decisions_page(
    out: EntityHistoryOutput,
    ch: Any,
    input: EntityHistoryInput,
    prefix: str | None,
    after: Mapping[str, Position],
    sequential: bool,
) -> dict[str, Position]:
    position = after.get("decisions")
    with _reads(sequential):
        rows = await store.history_page(
            ch,
            org=input.org,
            namespace=input.namespace,
            kinds=PERSON_KINDS,
            prefix=prefix,
            include_revoked=input.include_revoked,
            after=(position[0], position[1]) if position else None,
            limit=input.limit + 1,
        )
    page, more = _page(rows, input.limit)
    out.decisions = [decision_view(r) for r in page]
    return {"decisions": (page[-1].name, page[-1].decision_id)} if more else {}


async def _separated_page(
    out: EntityHistoryOutput,
    ch: Any,
    input: EntityHistoryInput,
    prefix: str | None,
    after: Mapping[str, Position],
    sequential: bool,
) -> dict[str, Position]:
    position = after.get("upgrade_separated")
    org, ns = input.org, input.namespace
    with _reads(sequential):
        rows, counts = await asyncio.gather(
            store.history_page(
                ch,
                org=org,
                namespace=ns,
                kinds=("upgrade_separated",),
                prefix=prefix,
                include_revoked=True,
                gate_reason=input.gate_reason,
                exclude_restored=input.exclude_restored,
                after=(position[0], position[1]) if position else None,
                limit=input.limit + 1,
            ),
            store.history_counts(
                ch, org=org, namespace=ns, prefix=prefix, exclude_restored=input.exclude_restored
            ),
        )
        page, more = _page(rows, input.limit)
        # The `same` decisions that restore the page's restored pairs, for who and when.
        restored = [r for r in page if r.restored]
        sames = await _naming(
            ch, input, {n for r in restored for n in (r.entity, r.other)}, kinds=("same",)
        )
    facts = Facts(decisions=decisions(r.decision() for r in sames))
    out.upgrade_separated = [_separated(r, _restoring(facts, r)) for r in page]
    out.upgrade_separated_counts = counts
    return {"upgrade_separated": (page[-1].name, page[-1].decision_id)} if more else {}


async def _joins_page(
    out: EntityHistoryOutput,
    ch: Any,
    input: EntityHistoryInput,
    after: Mapping[str, Position],
    sequential: bool,
) -> dict[str, Position]:
    """One page of the namespace's joins in its window, those reads treat as separate
    left out: each page reads the forward rows its canonicals point at, one read per
    hop, and the decisions in force naming its names, so `star` and `join_decision`
    judge each join as reads do."""
    org, ns = input.org, input.namespace
    position = after.get("automatic_joins")
    if position is None:
        end = await store.joins_window_end(ch, org=org, namespace=ns)
    else:
        end = position[0]
    rows = await store.joins_page(
        ch,
        org=org,
        namespace=ns,
        end=end,
        after=(position[1], position[2]) if position else None,
        limit=input.limit + 1,
    )
    page, more = _page(rows, input.limit)
    out.automatic_joins_capped = bool(end)
    forward = {row.mention: row for row in page}
    names = set(forward) | {row.canonical for row in page}

    async def in_force() -> list[store.DecisionRow]:
        with _reads(sequential):
            return await _naming(ch, input, names, include_revoked=False)

    made, _ = await asyncio.gather(in_force(), _hops(ch, input, forward))
    # The far names of the `different` decisions, placed one hop, so `cut` can judge them.
    far = {n for r in made if r.kind == "different" for n in (r.entity, r.other)} - set(forward)
    await _forward(ch, input, forward, far)
    facts = Facts(forward=forward, decisions=decisions(r.decision() for r in made))
    kept = [row for row in page if star(facts, row.mention) != row.mention]
    out.automatic_joins = _decided(facts, kept, input.exclude_decided)
    if not more:
        return {}
    last = page[-1]
    return {"automatic_joins": (end, last.confidence, last.mention)}


async def _forward(
    ch: Any, input: EntityHistoryInput, forward: dict[str, MapRow], names: Iterable[str]
) -> None:
    """Add the map rows of `names` to `forward`."""
    parts = await by_parts(
        lambda part: store.map_rows(ch, org=input.org, namespace=input.namespace, names=part),
        names,
    )
    for found in parts:
        forward.update(found)


async def _hops(ch: Any, input: EntityHistoryInput, forward: dict[str, MapRow]) -> None:
    """The forward rows the page's canonicals point at, one read per hop, `HOPS` at most."""
    read: set[str] = set(forward)
    for _ in range(HOPS):
        need = {row.canonical for row in forward.values()} - read
        if not need:
            return
        read |= need
        await _forward(ch, input, forward, need)


async def _matches(
    ch: Any, input: EntityHistoryInput, prefix: str | None
) -> list[NameMatch] | None:
    """The stored names whose whole name, or a path segment or word of it, starts with
    `prefix`: whole-name matches first, then by graph degree, each with its cluster.
    None without a prefix."""
    if prefix is None:
        return None
    org, ns = input.org, input.namespace
    whole, parts = await asyncio.gather(
        store.prefix_names(ch, org=org, namespace=ns, kind="w", prefix=prefix, limit=PREFIX_ROWS),
        store.prefix_names(ch, org=org, namespace=ns, kind="t", prefix=prefix, limit=PREFIX_ROWS),
    )
    found = list(dict.fromkeys([*whole, *parts]))
    degree: dict[str, int] = {}
    for part in await by_parts(
        lambda part: store.degree(ch, org=org, namespace=ns, names=part), found[:DEGREE_READ]
    ):
        degree.update(part)
    first = set(whole)
    ranked = sorted(found, key=lambda n: (n not in first, -degree.get(n, 0), n))[:MATCHES_SHOWN]
    identity = await identity_app.resolve_stored(
        org, ns, ranked, slice_s=identity_app.SLICE_FRESH_S, op=OP, ch=ch
    )
    if identity.capped:
        degradations.partial(OP, "identity_capped")
    clustered = not (identity.degraded or identity.capped)
    out = []
    for name in ranked:
        match = NameMatch(
            name=name,
            display_name=identity.display(name),
            degree=degree.get(name, 0),
            hidden=identity.hidden(name),
        )
        cluster = identity.by_name.get(name)
        if clustered and cluster is not None:
            by_degree = sorted(
                (n for n in cluster.names if n != name),
                key=lambda n: (-identity.facts.degree.get(n, 0), n),
            )
            match.members = [
                NameMember(name=n, hidden=n in cluster.hidden) for n in by_degree[:MATCH_MEMBERS]
            ]
            match.members_total = len(cluster.names)
        out.append(match)
    return out
