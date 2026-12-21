"""namespace.register_ontology + namespace.list_ontology.

Operator/admin surface for typed entity/relation registration and the team vocabulary
an entry carries: usage notes, code refs (`server/identity/app/code_refs.py`), an entity
type's aliases and a relation verb's transitive flag. The statements are in
`server/identity/store/ontology.py`. A namespace's entries are read once per namespace
and cached (`_snapshot`): the extraction prompt offers the accepted entity types and
verbs, the triple writer reads the verbs' cardinality, `facts.list` and `facts.related`
read the accepted types (`load_ontology`), link writers and readers read the relation
registry, the seed vocabulary merged under the namespace's relation verbs
(`load_relations`), and a closure walk reads the transitive verbs (`load_transitive`).
"""

from __future__ import annotations

import asyncio
import json
import logging
import shlex
import time
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from hashlib import sha256
from typing import Any, NamedTuple

from server.auth import authz, machines
from server.auth.fail_closed import answered_unverified
from server.code.app.repo_scope import repositories_by_id
from server.code.domain.anchor import names_symbol
from server.code.domain.index.repos import RegistryUnread
from server.core.ch import get_client, sequential_reads
from server.core.datetimes import naive_utc_now_seconds, to_naive_utc
from server.core.errors import ValidationError
from server.core.ttl_cache import TtlCache
from server.identity.api.models_namespace_catalog import (
    RELATION_FIELDS,
    NamespaceListOntologyInput,
    NamespaceListOntologyOutput,
    NamespaceRegisterOntologyInput,
    NamespaceRegisterOntologyOutput,
    VocabularyDelivery,
    _OntologyEntry,
    _OntologyRef,
    _RelationAttribute,
)
from server.identity.app import code_refs, ontology_refs, vocabulary
from server.identity.app.code_refs import ResolvedRef
from server.identity.domain import relations
from server.identity.domain.code_refs import shown_ref, split_stored
from server.identity.domain.ontology_refs import STALE_SHOWN
from server.identity.domain.relations import AttributeDef, RelationDef, RelationIndex
from server.identity.domain.vocabulary import (
    CODE_REFS_MAX,
    DESCRIPTION_CHARS,
    DESCRIPTION_WIRE_MAX,
    VOCABULARY_MIGRATION,
    Delivery,
    delivery_of,
    kept,
)
from server.identity.domain.vocabulary_fold import key_text
from server.identity.store import ontology as store
from server.identity.store import ontology_refs as refs_store
from server.identity.store.ontology_refs import RefRow
from server.memory.domain.entity_kinds import (
    ENTITY_RECORDS_MIGRATION,
    KIND_NAME,
    EntitySpec,
    stored_spec,
    validate_spec,
)
from server.observability import degradations
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)

# The update time a seed entry answers: it was never registered here, and older clients
# read the field as a time.
_SEED_UPDATED_AT = datetime(1970, 1, 1)
_SECOND = timedelta(seconds=1)

# A kind as a person reads it, in a sentence.
KIND_WORD = {"entity_type": "entity type", "relation_verb": "relation", "attribute": "attribute"}

_TEXT = {
    "relation_fields_on_kind": (
        "Not registered: inverse, direction, authority_class, from_types, to_types and "
        "attributes apply to a relation only."
    ),
    "transitive_on_kind": (
        "Not registered: transitive applies to a relation only; {kind_word} {name} is not one."
    ),
    "aliases_on_attribute": (
        "Not registered: an attribute takes no aliases; register another spelling as an "
        "attribute of its own."
    ),
    "description_too_long": (
        "Not registered: a description holds at most {max} characters; this one has {n}."
    ),
    "code_refs_max": "Not registered: at most {max} code refs; this term would hold {n}{hidden}.",
    "alias_taken": "Not registered: alias {alias} is already {held} of {kind_word} {other}.",
    "alias_taken_name": (
        "Not registered: {name} is already an alias of {kind_word} {other}; edit {other} "
        "instead, or remove that alias from it first: in Structure, or with `{set}` (add "
        "`--remove-alias {alias}` to remove it)."
    ),
    "name_taken": (
        "Not registered: {name} matches the same words as {kind_word} {other}; edit {other} "
        "instead, or retire it first: in Structure, or with `{set}` or `{retire}`."
    ),
    "relation_unreadable": (
        "Not registered: the stored relation fields of {name} are in a form this server "
        "cannot read; send all seven relation fields to replace them."
    ),
    "relation_name": "Not registered: {field} is not a relation name ({rule}): {detail}.",
    "relation_endpoint": (
        "Not registered: {field} is not an endpoint type (item, item:<kind>, entity or "
        "entity:<kind>): {detail}."
    ),
    "relation_direction": (
        "Not registered: direction is '' or '<from type>-><to type>', each within "
        "from_types and to_types: {detail}."
    ),
    "relation_attribute": "Not registered: {field} {detail}.",
    "relation_attributes_max": (
        "Not registered: {detail} attributes is more than "
        "knowledge_relation_attributes_max ({max})."
    ),
    "relation_alias_conflict": (
        "Not registered: {detail} is already a spelling of the relation {other}."
    ),
    "relations_max": (
        "Not registered: the namespace holds {count} relations, the most "
        "knowledge_relations_max ({max}) allows. Retire one, or ask an operator to raise "
        "the limit."
    ),
}


async def require_registry_fleet() -> None:
    """A relation field is stored only once every live replica runs the registry
    migration: an older build's register would write the row without them."""
    await machines.require_fleet(get_client(), relations.RELATION_REGISTRY_MIGRATION)


async def handle_namespace_register_ontology(
    input: NamespaceRegisterOntologyInput,
) -> NamespaceRegisterOntologyOutput:
    from server.auth.context import current_auth

    auth = current_auth()
    actor = auth.subject if auth is not None and auth.subject else ""
    org, ns, relation = input.org, input.namespace, input.kind == "relation_verb"
    sent = input.relation_fields()
    _refuse_misplaced(input, sent)
    _check_entity(input)
    if sent and relation:
        await require_registry_fleet()
    if input.entity is not None:
        # Uncached: an older build's register would write the row without the spec.
        await machines.require_fleet(get_client(), ENTITY_RECORDS_MIGRATION)
    if input.vocabulary_fields():
        # Uncached, as the registry's gate: a build before the columns would drop them.
        await machines.require_fleet(get_client(), VOCABULARY_MIGRATION)
    if input.code_refs is not None:
        await code_refs.require_code_refs_writable()
    stored, rows, live = await _read_for_register(input)
    _check_description(input, stored)
    now = naive_utc_now_seconds()
    # `version` is the second of `updated_at`: a change in the same second still wins.
    updated_at = now if stored is None else max(now, to_naive_utc(stored["updated_at"]) + _SECOND)
    candidate = RelationDef(input.name)
    if relation:
        candidate = _candidate(input, stored, sent)
        _check_definition(candidate, rows, attributes_sent="attributes" in sent)
        _check_count(input, stored, rows)
    _check_names(input, stored, rows)
    refs = await _final_refs(input, stored, live)
    seed = relations.seed_entry(input.name) if relation else None
    row = {
        "org": org,
        "namespace": ns,
        "kind": input.kind,
        "name": input.name,
        "status": input.status,
        "description": input.description,
        "cardinality": input.cardinality if input.kind in ("relation_verb", "attribute") else "",
        "created_by": actor,
        # Carried, so it is when the entry was first registered.
        "created_at": now if stored is None else stored["created_at"],
        "updated_at": updated_at,
        **_columns(candidate),
        **_vocabulary_columns(input, stored, refs.final, seed),
        "entity_spec": _entity_spec(input, stored),
    }
    # The registry row is the source of truth for the entry's refs: written first, never
    # waiting on a lease; the rows follow it.
    await store.insert_entry(row)
    _forget(org, ns)
    if input.kind == "entity_type":
        _kind_namespaces.pop((org, input.name), None)
    after = live
    if await _write_ref_rows(input, stored, refs, live, actor):
        with sequential_reads():
            after = await _live_rows(org, ns, row)
    previous: _OntologyEntry | None = None
    if stored is not None:
        previous = _served(stored, refs.view, _delivery([stored], unfiltered=False), live)
    elif seed is not None:
        previous = _seed_served(seed)
    return NamespaceRegisterOntologyOutput(
        registered=True,
        org=org,
        namespace=ns,
        kind=input.kind,
        name=input.name,
        status=input.status,
        previous=previous,
        entry=_served(row, refs.view, _delivery([row], unfiltered=False), after),
    )


def _check_description(
    input: NamespaceRegisterOntologyInput, stored: Mapping[str, Any] | None
) -> None:
    """A new or changed description over the bound is refused; a stored one is accepted
    back unchanged whatever its length, so a status write that re-sends it never fails."""
    n = len(input.description)
    if n > DESCRIPTION_WIRE_MAX and input.description != (stored or {}).get("description"):
        text = _TEXT["description_too_long"].format(max=DESCRIPTION_WIRE_MAX, n=n)
        raise ValidationError(text, reason="description_too_long", count=n)


def _check_entity(input: NamespaceRegisterOntologyInput) -> None:
    """An entity spec only on an entity type whose name an entity address can hold, and
    only one the spec checks take: the first refusal answers, every one in `refusals`."""
    if "entity" not in input.model_fields_set:
        return
    if input.kind != "entity_type":
        raise ValidationError(
            "entity is accepted only for entity_type", reason="field_not_allowed", field="entity"
        )
    if input.entity is None:
        return
    if not KIND_NAME.fullmatch(input.name):
        raise ValidationError(
            "an entity kind's name is lower-case letters, digits and underscores, starting "
            "with a letter, at most 64 characters",
            reason="kind_name_invalid",
            field="name",
        )
    refusals = validate_spec(input.entity)
    if refusals:
        first = refusals[0]
        raise ValidationError(
            first.message,
            reason=first.reason,
            field=first.field,
            refusals=[
                {"field": r.field, "reason": r.reason, "message": r.message} for r in refusals
            ],
        )


def _entity_spec(input: NamespaceRegisterOntologyInput, stored: Mapping[str, Any] | None) -> str:
    """The spec the row stores: the one sent, '' for an explicit null, else the stored
    text as it is, so a register that sends no spec (a status or description change, an
    older client) keeps one, fields a later build added included."""
    if "entity" not in input.model_fields_set:
        return str((stored or {}).get("entity_spec") or "")
    return input.entity.model_dump_json() if input.entity is not None else ""


async def preview_entry(
    input: NamespaceRegisterOntologyInput, *, status: str | None, description: str | None
) -> tuple[dict[str, Any], RefView, list[RefRow]]:
    """The vocabulary fields of the row a register of `input` would store, how the caller
    sees its refs, and the stored entry's live ref rows: `status` and `description` None
    keep the stored ones, and the register's own checks of fields, names and refs run,
    with the same refusals. Nothing is written. The relation fields are not checked: a
    preview sends none."""
    _refuse_misplaced(input, {})
    org, ns = input.org, input.namespace
    with sequential_reads():
        stored = await store.read_entry(org, ns, input.kind, input.name)
        held = stored or {}
        input = input.model_copy(
            update={
                "status": status or held.get("status") or "accepted",
                "description": (held.get("description") or "")
                if description is None
                else description,
            }
        )
        rows = []
        if input.aliases is not None or _name_checked(input, stored):
            rows = await store.read_snapshot(org, ns, chars=DESCRIPTION_CHARS)
        live = await _live_rows(org, ns, stored)
    _check_description(input, stored)
    _check_names(input, stored, rows)
    refs = await _final_refs(input, stored, live)
    row = {
        "kind": input.kind,
        "name": input.name,
        "status": input.status,
        "description": input.description,
        "aliases": list(dict.fromkeys(kept(input.aliases, held.get("aliases"), []))),
        "usage_notes": kept(input.usage_notes, held.get("usage_notes"), ""),
        "code_refs": refs.final,
        "transitive": kept(input.transitive, held.get("transitive"), False),
    }
    return row, refs.view, live


def _delivery(rows: Iterable[Mapping[str, Any]], *, unfiltered: bool) -> Delivery:
    """Which of `rows` agents are told; the entry cap is checked only when `rows` holds
    every accepted entry of the namespace (`unfiltered`)."""
    return delivery_of(
        rows,
        section_tokens=settings.vocabulary_section_tokens,
        entries_max=settings.vocabulary_entries_max if unfiltered else None,
    )


def _refuse_misplaced(input: NamespaceRegisterOntologyInput, sent: Mapping[str, Any]) -> None:
    """A field the entry's kind does not take, refused before anything is read: transitive
    off a relation verb, aliases on an attribute, and the other relation fields off a
    relation verb (an entity type's aliases are other names of the type)."""
    if input.transitive is not None and input.kind != "relation_verb":
        text = _TEXT["transitive_on_kind"].format(kind_word=KIND_WORD[input.kind], name=input.name)
        raise ValidationError(text, reason="transitive_on_kind")
    if input.aliases is not None and input.kind == "attribute":
        raise ValidationError(_TEXT["aliases_on_attribute"], reason="aliases_on_attribute")
    allowed = "aliases" if input.kind == "entity_type" else ""
    if input.kind != "relation_verb" and set(sent) - {allowed}:
        raise ValidationError(_TEXT["relation_fields_on_kind"], reason="relation_fields_on_kind")


async def _read_for_register(
    input: NamespaceRegisterOntologyInput,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], list[RefRow]]:
    """The stored entry, the namespace's snapshot rows where a check reads them (a
    relation's definition and count checks, and the name check of sent aliases and of the
    entry's name, `_name_checked`), and the entry's live ref rows. Uncached: the checks
    must see what another replica just stored."""
    org, ns = input.org, input.namespace
    with sequential_reads():
        rows: list[dict[str, Any]] = []
        if input.kind == "relation_verb" or input.aliases is not None:
            stored, rows = await asyncio.gather(
                store.read_entry(org, ns, input.kind, input.name),
                store.read_snapshot(org, ns, chars=DESCRIPTION_CHARS),
            )
        else:
            stored = await store.read_entry(org, ns, input.kind, input.name)
            if _name_checked(input, stored):
                rows = await store.read_snapshot(org, ns, chars=DESCRIPTION_CHARS)
        return stored, rows, await _live_rows(org, ns, stored)


async def _live_rows(org: str, ns: str, entry: Mapping[str, Any] | None) -> list[RefRow]:
    """The entry's live ref rows, those of refs it no longer stores included (a register
    tombstones them); no read for an entry that stores no ref."""
    if not entry or not entry.get("code_refs"):
        return []
    return await refs_store.for_entry(org, ns, str(entry["kind"]), str(entry["name"]))


def _name_checked(input: NamespaceRegisterOntologyInput, stored: Mapping[str, Any] | None) -> bool:
    """Whether the write checks the entry's own name: a new entry not written retired, or
    one never accepted that this write accepts. A retired entry matches no words, so a
    draft can always be rejected and is checked once accepted; the status change of an
    entry accepted before is not checked, so a collision stored before the check never
    blocks a retire or a restore."""
    if input.status == "tombstoned":
        return False
    return stored is None or (input.status == "accepted" and not stored.get("ever_accepted", 1))


def _check_names(
    input: NamespaceRegisterOntologyInput,
    stored: Mapping[str, Any] | None,
    rows: list[dict[str, Any]],
) -> None:
    """Sent aliases, and the entry's name where `_name_checked`, against the names and
    aliases of every other accepted entry of any kind, compared in the vocabulary's one
    space (`key_text`): two terms that fold alike would match the same words in every
    prompt and file. A write that stores the entry retired checks nothing."""
    named = _name_checked(input, stored)
    if input.status == "tombstoned" or (not named and input.aliases is None):
        return
    names: dict[str, Mapping[str, Any]] = {}
    aliases: dict[str, tuple[str, Mapping[str, Any]]] = {}
    for r in rows:
        if r["status"] != "accepted" or (r["kind"], r["name"]) == (input.kind, input.name):
            continue
        names.setdefault(key_text(r["name"]), r)
        for alias in r.get("aliases") or ():
            aliases.setdefault(key_text(alias), (alias, r))
    for i, alias in enumerate(input.aliases or ()):
        key = key_text(alias)
        held, other = ("the name", names[key]) if key in names else ("", None)
        if other is None and key in aliases:
            held, other = "an alias", aliases[key][1]
        if other is not None:
            text = _TEXT["alias_taken"].format(alias=alias, held=held, **_other(other))
            raise ValidationError(text, reason="alias_taken", field=f"aliases[{i}]", **_who(other))
    if not named:
        return
    key = key_text(input.name)
    if key in aliases:
        alias, other = aliases[key]
        commands = _commands(other, input.namespace)
        quoted = shlex.quote(alias)
        text = _TEXT["alias_taken_name"].format(
            name=input.name, alias=quoted, set=commands["set"], **_other(other)
        )
        raise ValidationError(text, reason="alias_taken", field="name", **_who(other))
    if key in names:
        other = names[key]
        text = _TEXT["name_taken"].format(
            name=input.name, **_commands(other, input.namespace), **_other(other)
        )
        raise ValidationError(text, reason="name_taken", field="name", **_who(other))


def _other(row: Mapping[str, Any]) -> dict[str, str]:
    return {"kind_word": KIND_WORD.get(row["kind"], row["kind"]), "other": row["name"]}


def _who(row: Mapping[str, Any]) -> dict[str, str]:
    """The detail that names the entry a refusal points at."""
    return {"other_kind": row["kind"], "other": row["name"]}


def _commands(row: Mapping[str, Any], namespace: str) -> dict[str, str]:
    """The `loom ontology` commands that edit and retire the entry `row`, each value
    quoted for a shell: a name may hold a space."""
    tail = ["--kind", row["kind"], "--namespace", namespace]
    return {
        verb: shlex.join(["loom", "ontology", verb, row["name"], *tail])
        for verb in ("set", "retire")
    }


@dataclass(frozen=True, slots=True)
class RefView:
    """What a reader may see of an entry's code refs: the repositories it may read, every
    configured repository's owner/name by id, and whether it is an admin of the
    namespace, the only reader told a ref is unresolved. `unread`: the registry or a
    grant could not be read, so a repository left out may be one the reader reads."""

    readable: frozenset[str] = frozenset()
    names: Mapping[str, str] = field(default_factory=dict)
    admin: bool = False
    unread: bool = False

    def repository(self, repo_id: str) -> str | None:
        """The owner/name of a repository the reader may read; None for any other."""
        return self.names.get(repo_id) if repo_id in self.readable else None


@dataclass(frozen=True, slots=True)
class _Refs:
    final: list[str]  # the refs the entry stores after the write, id form
    view: RefView  # how the writer sees them, and the refs stored before
    resolved: list[ResolvedRef] = field(default_factory=list)  # the sent refs, resolved


async def _final_refs(
    input: NamespaceRegisterOntologyInput, stored: Mapping[str, Any] | None, live: Sequence[RefRow]
) -> _Refs:
    """The refs the entry stores after the write: those sent, resolved, then the stored
    ones the writer cannot read, which a write never drops; the stored ones when none are
    sent. A sent ref equal to a stored one whose live row is not Missing is kept as
    stored, unresolved."""
    org, ns = input.org, input.namespace
    stored_refs = list((stored or {}).get("code_refs") or [])
    if input.code_refs is None:
        return _Refs(stored_refs, await ref_view(org, stored_refs, admin=True))
    resolved = []
    if input.code_refs:
        shown = {r["declared"]: r["shown_state"] for r in live}
        resolved = await code_refs.resolve_refs(
            org, ns, input.code_refs, stored={ref: shown.get(ref, "") for ref in stored_refs}
        )
    sent = [r.stored for r in resolved]
    view = await ref_view(org, [*stored_refs, *sent], admin=True)
    hidden = [r for r in stored_refs if split_stored(r)[0] not in view.readable]
    final = list(dict.fromkeys([*sent, *hidden]))
    if len(final) > CODE_REFS_MAX:
        clause = f", {len(hidden)} of them in repositories you cannot read" if hidden else ""
        text = _TEXT["code_refs_max"].format(max=CODE_REFS_MAX, n=len(final), hidden=clause)
        raise ValidationError(text, reason="code_refs_max", count=len(final), hidden=len(hidden))
    return _Refs(final, view, resolved)


async def _write_ref_rows(
    input: NamespaceRegisterOntologyInput,
    stored: Mapping[str, Any] | None,
    refs: _Refs,
    live: Sequence[RefRow],
    actor: str,
) -> bool:
    """Make the entry's ref rows follow the write when its refs or whether it is accepted
    changed: in every code namespace of the refs before and after and of its live rows,
    under their leases, or left owed when one is held (`write_entry_rows`). True when
    rows were written or left owed; a write that changes no row takes no lease."""
    before = list((stored or {}).get("code_refs") or [])
    was_accepted = stored is not None and stored["status"] == "accepted"
    if not (refs.final or before):
        return False
    if set(refs.final) == set(before) and (input.status == "accepted") == was_accepted:
        return False
    affected = {r["code_namespace"] for r in live}
    try:
        affected |= set(ontology_refs.trunks_of(input.org, [*refs.final, *before]).values())
    except RegistryUnread as e:  # the hourly reconcile writes the rows of these refs
        degradations.partial("identity", "repo_registry_unread", e)
    await ontology_refs.write_entry_rows(
        input.org,
        input.namespace,
        input.kind,
        input.name,
        resolved=refs.resolved,
        actor=actor,
        affected=affected,
    )
    return True


def _vocabulary_columns(
    input: NamespaceRegisterOntologyInput,
    stored: Mapping[str, Any] | None,
    refs: list[str],
    seed: RelationDef | None,
) -> dict[str, Any]:
    """The vocabulary columns of the row: a field not sent keeps the stored value, an
    entity type's aliases among them; `ever_accepted` is 1 once the entry was accepted,
    which a seed relation was before the namespace first stores it."""
    held = stored or {}
    if input.status == "accepted":
        ever = 1
    elif stored is None:
        ever = int(seed is not None and seed.status == "accepted")
    else:  # a row a build before the column wrote reads 1: its history is unknown
        ever = int(held.get("ever_accepted", 1))
    columns = {
        "usage_notes": kept(input.usage_notes, held.get("usage_notes"), ""),
        "code_refs": refs,
        "transitive": int(kept(input.transitive, held.get("transitive"), False)),
        "ever_accepted": ever,
    }
    if input.kind == "entity_type":
        aliases = kept(input.aliases, held.get("aliases"), [])
        columns["aliases"] = list(dict.fromkeys(aliases))
    return columns


async def ref_view(org: str, refs: Sequence[str], *, admin: bool = False) -> RefView:
    """How the caller sees `refs`: the repositories among theirs it may read, and the
    org's repository names. No read for no refs. An unread registry leaves every ref
    unreadable, and a grant read that failed leaves its repository so, so each counts as
    hidden (closed); both are noted, so a client that sends the list back knows it is
    short."""
    if not refs:
        return RefView(admin=admin)
    try:
        names = {rid: r.name for rid, r in repositories_by_id(org).items()}
    except RegistryUnread as e:
        degradations.partial("identity", "repo_registry_unread", e)
        return RefView(admin=admin, unread=True)
    readable = await code_refs.readable_repo_ids(org, (split_stored(r)[0] for r in refs))
    unread = answered_unverified()
    if unread:
        degradations.partial("identity", "repo_gate_unverified")
    return RefView(readable, names, admin, unread)


def _candidate(
    input: NamespaceRegisterOntologyInput, stored: Mapping[str, Any] | None, sent: dict[str, Any]
) -> RelationDef:
    """The entry this call stores, under the call's name, status, description and
    cardinality. Without a relation field it keeps the stored ones, so an entry at their
    defaults goes on following the seed. Each one sent replaces its own over the fields
    the list serves for the name: the stored entry's, or the seed's when the namespace
    has none, which this call then copies."""
    kept = RelationDef(input.name)
    if stored is not None:
        parsed = relations.from_row(stored)
        if parsed is None and len(sent) < len(RELATION_FIELDS):
            raise ValidationError(
                _TEXT["relation_unreadable"].format(name=input.name), reason="relation_unreadable"
            )
        kept = parsed or kept
    if sent:
        kept = relations.inherited(kept)
    changed: dict[str, Any] = {}
    for name, value in sent.items():
        if name == "direction":
            value = relations.split_direction(value)
        elif name == "attributes":
            value = tuple(AttributeDef(a.name, a.type, tuple(a.enum), a.required) for a in value)
        elif isinstance(value, list):
            value = tuple(value)
        changed[name] = value
    return replace(
        kept,
        name=input.name,
        status=input.status,
        description=input.description,
        cardinality=input.cardinality,
        **changed,
    )


def _check_definition(
    candidate: RelationDef, rows: list[dict[str, Any]], *, attributes_sent: bool
) -> None:
    """Refuses a definition the registry does not take, checked against the namespace's
    other relations and the seed. An entry this build cannot read keeps the seed entry of
    its name here, so no new spelling takes one of the seed's. The attribute limit holds
    for attributes the call sends, so an entry stored with more before the limit was
    lowered can still be retired."""
    defs, _unreadable = _relation_defs(r for r in rows if r["name"] != candidate.name)
    others = relations.index(defs)
    limit = settings.knowledge_relation_attributes_max if attributes_sent else None
    refused = relations.check_definition(candidate, others, attributes_max=limit)
    if refused is not None:
        text = _TEXT[refused.reason].format(
            field=refused.field,
            detail=refused.detail,
            other=refused.other,
            max=limit,
            rule=relations.NAME_RULE,
        )
        raise ValidationError(text, reason=refused.reason, field=refused.field)


def _check_count(
    input: NamespaceRegisterOntologyInput,
    stored: Mapping[str, Any] | None,
    rows: list[dict[str, Any]],
) -> None:
    """A relation that becomes live past `knowledge_relations_max` is refused; an edit or
    a retire of a live one is not. Memory verbs count, as they share the kind."""
    if input.status == "tombstoned" or (stored is not None and stored["status"] != "tombstoned"):
        return
    limit = settings.knowledge_relations_max
    live = sum(1 for r in rows if r["kind"] == "relation_verb" and r["status"] != "tombstoned")
    if live >= limit:
        raise ValidationError(
            _TEXT["relations_max"].format(count=live, max=limit),
            reason="relations_max",
            count=live,
            limit=limit,
        )


def _columns(rel: RelationDef) -> dict[str, Any]:
    """The stored relation columns of a definition, each list without repeats: the checks
    ran on the lists as sent, so a refusal named the request's path."""
    return {
        "inverse": rel.inverse,
        "direction": relations.direction_text(rel.direction),
        "authority_class": rel.authority_class,
        "from_types": list(dict.fromkeys(rel.from_types)),
        "to_types": list(dict.fromkeys(rel.to_types)),
        "attributes": relations.attributes_json(rel.attributes),
        "aliases": list(dict.fromkeys(rel.aliases)),
    }


def _relation_defs(rows: Iterable[Mapping[str, Any]]) -> tuple[list[RelationDef], list[str]]:
    """The relation verbs among stored rows as definitions, and the names of those this
    build cannot parse, with one warning for the read."""
    defs: list[RelationDef] = []
    unread: list[str] = []
    for r in rows:
        if r["kind"] != "relation_verb":
            continue
        d = relations.from_row(r)
        if d is None:
            unread.append(str(r["name"]))
        else:
            defs.append(d)
    if unread:
        log.warning(
            "%d relation entries cannot be read and are left out, links under them are "
            "refused (first: %s)",
            len(unread),
            unread[0],
        )
    return defs, unread


def _relation_wire(rel: RelationDef) -> dict[str, Any]:
    """The relation fields as an entry serves them, the attributes as objects."""
    return {
        "inverse": rel.inverse,
        "direction": relations.direction_text(rel.direction),
        "authority_class": rel.authority_class,
        "from_types": list(rel.from_types),
        "to_types": list(rel.to_types),
        "attributes": [
            _RelationAttribute(name=a.name, type=a.type, enum=list(a.enum), required=a.required)
            for a in rel.attributes
        ],
        "aliases": list(rel.aliases),
    }


def shown_refs(refs: Iterable[str], view: RefView) -> tuple[list[str], list[str]]:
    """The refs in repositories `view` reads, in display and in id form, in order."""
    shown: list[str] = []
    declared: list[str] = []
    for ref in refs:
        repo_id, path, symbol = split_stored(ref)
        if name := view.repository(repo_id):
            shown.append(shown_ref(name, path, symbol))
            declared.append(ref)
    return shown, declared


def _served(
    row: Mapping[str, Any], view: RefView, delivery: Delivery, live: Sequence[RefRow] = ()
) -> _OntologyEntry:
    """A stored entry as the list serves it: a relation verb with its relation fields, an
    entry of a seed name with every one at its default taking the seed's, an entity type
    with its aliases, the code refs in repositories `view` reads, in display and in id
    form, each with its state from the entry's `live` rows (the others only counted, and
    only said to be stale), and whether agents are told it."""
    fields = _kind_fields(row)
    shown, declared = shown_refs(row.get("code_refs") or (), view)
    stale = stale_rows(row, live)
    status = str(row["status"])
    return _OntologyEntry(
        kind=str(row["kind"]),
        name=str(row["name"]),
        status=status,
        description=str(row.get("description") or ""),
        cardinality=str(row.get("cardinality") or ""),
        created_by=str(row.get("created_by") or ""),
        updated_at=row["updated_at"],
        usage_notes=str(row.get("usage_notes") or ""),
        code_refs=shown,
        code_refs_declared=declared,
        code_refs_hidden=len(row.get("code_refs") or ()) - len(declared),
        transitive=bool(row.get("transitive")),
        refs=ref_states(row, live, view),
        possibly_stale=bool(stale),
        stale_hidden=any(view.repository(r["repo_id"]) is None for r in stale),
        rejected=status == "tombstoned" and not row.get("ever_accepted", 1),
        delivered=(str(row["kind"]), str(row["name"])) in delivery.delivered,
        **fields,
    )


def stale_rows(entry: Mapping[str, Any], live: Iterable[RefRow]) -> list[RefRow]:
    """The live rows of an accepted entry that read renamed, changed or missing, of refs
    it still stores: a row of a ref removed or of an entry retired a moment ago (by a
    register whose rows follow it) flags nothing."""
    if entry["status"] != "accepted":
        return []
    held = set(entry.get("code_refs") or ())
    return [r for r in live if r["declared"] in held and r["shown_state"] in STALE_SHOWN]


def ref_states(
    entry: Mapping[str, Any], live: Iterable[RefRow], view: RefView
) -> list[_OntologyRef]:
    """An accepted entry's refs in repositories `view` reads, in the entry's order, each
    with the state of its live row; a ref with no row yet reads pending. None for an
    entry not accepted, whose refs are not followed."""
    if entry["status"] != "accepted":
        return []
    by_ref = {r["declared"]: r for r in live}
    out: list[_OntologyRef] = []
    for ref in entry.get("code_refs") or ():
        repo_id, path, symbol = split_stored(ref)
        if (name := view.repository(repo_id)) is None:
            continue
        shown = shown_ref(name, path, symbol)
        if (r := by_ref.get(ref)) is None:
            out.append(_OntologyRef(ref=shown, declared=ref, state="pending"))
            continue
        state = r["shown_state"]
        moved = state in ("current", "renamed", "changed") and (
            r["path"] != path
            or (bool(symbol) and not names_symbol(symbol, r["qualified_name"], path))
        )
        stale = state in STALE_SHOWN
        # the stored words, checked by the model
        fields = {
            "ref": shown,
            "declared": ref,
            # nothing a reader who is not an admin can do completes the check
            "state": "current" if state == "unresolved" and not view.admin else state,
            "now": shown_ref(name, r["path"], r["qualified_name"]) if moved else "",
            "change": r["change_kind"] if state == "changed" else "",
            "commit": r["last_change_commit"] if stale else "",
            "signature_before": r["baseline_signature"] if stale else "",
            "signature_now": r["checked_signature"] if stale else "",
            "members_before": r["members_before"],
            "members_now": r["members_now"],
            "since": r["state_since"],
            "confirmed_by": r["confirmed_by"],
            "confirmed_at": r["confirmed_at"],
            "confirmed_note": r["confirmed_note"],
        }
        out.append(_OntologyRef.model_validate(fields))
    return out


def _kind_fields(row: Mapping[str, Any]) -> dict[str, Any]:
    """The fields an entry serves by its kind: a relation verb's relation fields, the
    seed's where the entry follows it, and an entity type's aliases."""
    if row["kind"] == "relation_verb" and (rel := relations.from_row(row)) is not None:
        return _relation_wire(relations.inherited(rel))
    if row["kind"] == "entity_type":
        return {
            "aliases": list(row.get("aliases") or []),
            "entity": stored_spec(str(row.get("entity_spec") or "")),
        }
    return {}


def _folds_to(wanted: set[str], name: str, aliases: Iterable[str]) -> bool:
    """Whether the name or one of the aliases folds to a key of `wanted` (`key_text`). A
    filter: two entries that fold alike are both kept, and the client chooses."""
    return any(key_text(n) in wanted for n in (name, *aliases))


def _seed_served(rel: RelationDef) -> _OntologyEntry:
    return _OntologyEntry(
        kind="relation_verb",
        name=rel.name,
        status=rel.status,
        description=rel.description,
        cardinality=rel.cardinality,
        created_by="",
        updated_at=_SEED_UPDATED_AT,
        origin="seed",
        **_relation_wire(rel),
    )


async def _listed_rows(
    org: str, ns: str, entries: Sequence[Mapping[str, Any]]
) -> dict[tuple[str, str], list[RefRow]]:
    """(kind, name) -> live ref rows, in one read of the namespace's, when any of the
    accepted `entries` stores refs; only an accepted entry's rows are live."""
    if not any(e["status"] == "accepted" and e.get("code_refs") for e in entries):
        return {}
    by_entry: dict[tuple[str, str], list[RefRow]] = defaultdict(list)
    for r in await refs_store.for_namespace(org, ns):
        by_entry[(r["kind"], r["name"])].append(r)
    return by_entry


async def handle_namespace_list_ontology(
    input: NamespaceListOntologyInput,
) -> NamespaceListOntologyOutput:
    """List the ontology terms (entity and relation kinds) registered for a namespace,
    with the seed relations the namespace does not register itself; with `names`, those
    with one of the names or aliases, compared in `key_text` space."""
    seeds = input.origin != "namespace" and input.kind in (None, "relation_verb")
    if input.origin == "seed" and not seeds:
        rows: list[dict[str, Any]] = []
    else:
        kind = "relation_verb" if input.origin == "seed" else input.kind
        rows = await store.read_entries(input.org, input.namespace, kind=kind, status=input.status)
    wanted = {key_text(n) for n in input.names}
    entries: list[_OntologyEntry] = []
    # A read of every accepted entry decides the entry cap; under a kind or another status
    # it is not checked, and the answer says nothing of the namespace's delivery.
    unfiltered = (
        input.origin != "seed" and input.kind is None and input.status in (None, "accepted")
    )
    delivery = _delivery(rows, unfiltered=unfiltered)
    if input.origin != "seed":
        # Filtered by name before the view, so a lookup of one term checks only the
        # repositories of its own refs.
        shown = [
            r
            for r in rows
            if not wanted or _folds_to(wanted, r["name"], _kind_fields(r).get("aliases", ()))
        ]
        view = await ref_view(input.org, [ref for r in shown for ref in r.get("code_refs") or ()])
        live = await _listed_rows(input.org, input.namespace, shown)
        if any(r["shown_state"] == "unresolved" for rows in live.values() for r in rows):
            admin = await authz.row_in_scope(
                input.org, input.namespace, Role.ADMIN, hides_answer=False
            )
            view = replace(view, admin=admin)
        entries = [_served(r, view, delivery, live.get((r["kind"], r["name"]), ())) for r in shown]
    if seeds:
        registered = {r["name"] for r in rows if r["kind"] == "relation_verb"}
        entries += [
            _seed_served(d)
            for d in relations.seed()
            if d.name not in registered and (not wanted or _folds_to(wanted, d.name, d.aliases))
        ]
    if input.status is not None:
        entries = [e for e in entries if e.status == input.status]
    entries.sort(key=lambda e: (e.kind, e.name))
    return NamespaceListOntologyOutput(
        entries=entries,
        org=input.org,
        namespace=input.namespace,
        delivery=VocabularyDelivery(
            enabled=delivery.enabled, deliverable=delivery.deliverable, capped=delivery.capped
        )
        if unfiltered
        else None,
    )


def register_audit_subject(
    input: NamespaceRegisterOntologyInput, response: dict[str, Any]
) -> dict[str, Any]:
    """Before and after of the entry, never its free text, a code path or a writer's name:
    loom.audit_log outlives erasures. The description and usage notes as their sha256 and
    length, the attributes as their shape and a digest, and the code refs as their count
    and a digest of the id forms the writer reads beside the count of the others. A write
    never changes the refs its writer cannot read, so an equal digest means the refs were
    kept, and none of a repository the writer may not read can be guessed from it."""
    return {
        "kind": input.kind,
        "name": input.name,
        "before": _audited(response.get("previous")),
        "after": _audited(response.get("entry")),
    }


def _audited(entry: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if entry is None:
        return None
    description = str(entry.get("description") or "")
    notes = str(entry.get("usage_notes") or "")
    declared = sorted(entry.get("code_refs_declared") or [])
    hidden = int(entry.get("code_refs_hidden") or 0)
    attributes = list(entry.get("attributes") or [])
    shape = [
        [a["name"], a["type"], bool(a.get("required")), len(a.get("enum") or [])]
        for a in attributes
    ]
    canonical = relations.attributes_json(
        AttributeDef(a["name"], a["type"], tuple(a.get("enum") or ()), bool(a.get("required")))
        for a in attributes
    )
    return {
        "status": entry.get("status", ""),
        "cardinality": entry.get("cardinality", ""),
        "origin": entry.get("origin", "namespace"),
        "inverse": entry.get("inverse", ""),
        "direction": entry.get("direction", ""),
        "authority_class": entry.get("authority_class", ""),
        "from_types": list(entry.get("from_types") or []),
        "to_types": list(entry.get("to_types") or []),
        "aliases": list(entry.get("aliases") or []),
        "attributes": shape,
        "attributes_sha256": sha256(canonical.encode()).hexdigest(),
        "description_sha256": sha256(description.encode()).hexdigest(),
        "description_chars": len(description),
        "usage_notes_sha256": sha256(notes.encode()).hexdigest(),
        "usage_notes_chars": len(notes),
        "code_refs_count": len(declared) + hidden,
        "code_refs_sha256": sha256("\n".join([*declared, f"hidden={hidden}"]).encode()).hexdigest(),
        "transitive": bool(entry.get("transitive")),
        "entity_sha256": _spec_digest(entry.get("entity")),
    }


def _spec_digest(spec: Mapping[str, Any] | None) -> str:
    """The sha256 of an entity spec's canonical JSON; '' for none."""
    if spec is None:
        return ""
    return sha256(json.dumps(spec, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class OntologyEntry(NamedTuple):
    kind: str
    name: str
    description: str
    cardinality: str


@dataclass(frozen=True, slots=True)
class OntologySnapshot:
    # accepted entries of every kind, the seed left out: what load_ontology answers
    entries: tuple[OntologyEntry, ...]
    # the seed merged under the namespace's relation verbs, pending and retired ones kept
    relations: RelationIndex
    # the accepted entity types whose spec this build reads: the namespace's entity kinds
    entity_kinds: Mapping[str, EntitySpec] = field(default_factory=dict)


# (org, namespace) -> (loaded_at_monotonic, snapshot), kept the TTL read at the put; the
# setting is live, so a reader checks the age too.
_ontology_cache: TtlCache[tuple[str, str], tuple[float, OntologySnapshot]] = TtlCache(
    lambda: settings.namespace_ontology_cardinality_ttl_s,
    # `LOOM_PROCESS_CACHE_ENTRIES` sizes caches by name; renaming this one would drop an
    # operator's configured size.
    name="identity.ontology_cardinality",
    maxsize=50_000,
)
# Moved by each registration: a snapshot read under way across one is not kept. One count
# for every namespace: a registration is rare, and a read it voids costs one more read.
_registrations = 0


def _forget(org: str, namespace: str) -> None:
    """Drop the namespace's snapshot and void the reads under way, and move the
    namespace's vocabulary generation."""
    global _registrations
    _registrations += 1
    _ontology_cache.pop((org, namespace), None)
    vocabulary.forget(org, namespace)


async def _snapshot(org: str, namespace: str) -> OntologySnapshot:
    """The namespace's entries, cached per process (`namespace_ontology_cardinality_ttl_s`);
    register_ontology drops the entry so a fresh registration reaches this process's next
    read. A failed read raises and is not cached, so the next call reads again."""
    key = (org, namespace)
    now = time.monotonic()
    hit = _ontology_cache.get(key)
    if hit is not None and now - hit[0] < settings.namespace_ontology_cardinality_ttl_s:
        return hit[1]
    registrations = _registrations
    # Sequential: the read after a registration may reach a replica its insert has not.
    with sequential_reads():
        rows = await store.read_snapshot(org, namespace, chars=DESCRIPTION_CHARS)
    defs, unreadable = _relation_defs(rows)
    snapshot = OntologySnapshot(
        entries=tuple(
            OntologyEntry(
                str(r.get("kind") or ""),
                str(r.get("name") or ""),
                str(r.get("description") or ""),
                str(r.get("cardinality") or ""),
            )
            for r in rows
            if r["status"] == "accepted"
        ),
        relations=relations.index(defs, unreadable=unreadable),
        entity_kinds=_entity_kinds(org, namespace, rows),
    )
    if _registrations == registrations:
        _ontology_cache.put(key, (now, snapshot), started=now)
    return snapshot


def _entity_kinds(
    org: str, namespace: str, rows: Iterable[Mapping[str, Any]]
) -> dict[str, EntitySpec]:
    """The accepted entity types' specs by kind. A spec this build cannot read leaves its
    kind out, as one with no spec: no record of it is written, and resolution reads only
    the alias rows it has. One warning per snapshot build names them, so the line repeats
    at most once per cache lifetime."""
    out: dict[str, EntitySpec] = {}
    unread: list[str] = []
    for r in rows:
        raw = str(r.get("entity_spec") or "")
        if r["kind"] != "entity_type" or r["status"] != "accepted" or not raw:
            continue
        name = str(r["name"])
        spec = stored_spec(raw)
        if spec is not None:
            out[name] = spec
        else:
            unread.append(name)
    if unread:
        log.warning(
            "the entity specs of kinds %s in %s/%s cannot be read by this build; the kinds "
            "are left out",
            ", ".join(sorted(unread)),
            org,
            namespace,
        )
    return out


async def load_ontology(org: str, namespace: str) -> tuple[OntologyEntry, ...]:
    """The namespace's accepted ontology entries, by kind and name; empty on a cold
    namespace. Seed relations are not entries: the memory extraction prompt, the triple
    writer and the typed facts reads see only what the namespace registered."""
    return (await _snapshot(org, namespace)).entries


async def load_relations(org: str, namespace: str) -> RelationIndex:
    """The namespace's relation registry: the seed merged under its relation verbs, every
    status kept, so a retired relation still renders stored links."""
    return (await _snapshot(org, namespace)).relations


async def load_entity_kinds(org: str, namespace: str) -> Mapping[str, EntitySpec]:
    """The namespace's entity kinds: its accepted entity types with a spec, by name,
    cached as the ontology is. A failed read raises."""
    return (await _snapshot(org, namespace)).entity_kinds


async def entity_kind(org: str, namespace: str, kind: str) -> EntitySpec | None:
    """The spec of entity kind `kind` in the namespace; None when it is none."""
    return (await load_entity_kinds(org, namespace)).get(kind)


# not a setting: the namespaces of one entity kind a resolution reads
KIND_NAMESPACES_MAX = 100
# (org, kind) -> (namespaces, capped); a register of the kind drops its entry.
_kind_namespaces: TtlCache[tuple[str, str], tuple[tuple[str, ...], bool]] = TtlCache(
    lambda: settings.namespace_ontology_cardinality_ttl_s,
    name="identity.entity_kind_namespaces",
    maxsize=10_000,
)


async def kind_namespaces(org: str, kind: str) -> tuple[str, ...]:
    """The namespaces of the org with an accepted spec for entity kind `kind`, by name:
    every alias row an address of the kind can hit lives in one of them. Cached per
    process for `namespace_ontology_cardinality_ttl_s`; past KIND_NAMESPACES_MAX the first
    ones, noted `entity_namespaces_capped`. A failed read raises and is not cached."""
    key = (org, kind)
    hit = _kind_namespaces.get(key)
    if hit is None:
        started, generation = time.monotonic(), _kind_namespaces.generation
        with sequential_reads():
            names = await store.entity_kind_namespaces(org, kind, limit=KIND_NAMESPACES_MAX + 1)
        hit = (tuple(names[:KIND_NAMESPACES_MAX]), len(names) > KIND_NAMESPACES_MAX)
        _kind_namespaces.put(key, hit, started=started, generation=generation)
    if hit[1]:
        degradations.partial("identity", "entity_namespaces_capped")
    return hit[0]


async def load_transitive(org: str, namespace: str) -> frozenset[str]:
    """The accepted relation verbs marked transitive, as their lemma (the triple writer's
    stored form, `graph_quality.lemma_relation`). A failed read raises: a closure walk
    refuses rather than guess."""
    from server.memory.domain.graph_quality import lemma_relation

    index = (await _snapshot(org, namespace)).relations
    return frozenset(
        lemma_relation(r.name)
        for r in index.relations.values()
        if r.transitive and r.status == "accepted"
    )


async def load_namespace_ontology(org: str, namespace: str) -> dict[str, list[str]]:
    """{kind: [accepted names]} for the namespace; empty lists on a cold one. A failed read
    raises, for the warnings check that reports it."""
    out: dict[str, list[str]] = {"entity_type": [], "relation_verb": []}
    for entry in await load_ontology(org, namespace):
        out.setdefault(entry.kind, []).append(entry.name)
    return out


async def load_relation_cardinality(org: str, namespace: str) -> dict[str, str]:
    """{lemma relation: "one" | "many"} declared for the namespace, read by the triple
    writer before its seed list on every write; empty when the read fails, so the writer
    falls through to its seed list, never to a guess."""
    from server.memory.domain.graph_quality import declared_cardinality

    try:
        entries = await load_ontology(org, namespace)
    except Exception:  # noqa: BLE001 — a cardinality read never blocks a write
        return {}
    return declared_cardinality(
        (e.name, e.cardinality) for e in entries if e.kind == "relation_verb" and e.cardinality
    )
