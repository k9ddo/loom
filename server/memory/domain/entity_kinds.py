"""Entity kinds as namespace data, and the records of a kind
(docs/architecture/entity-identity.md#entity-kinds-and-records).

A kind is an accepted `entity_type` ontology row that carries an `EntitySpec`: the
pattern its keys match, its match keys, the attributes that identify a record, the
context a tie between records is broken by, and whether its records are people. A
record (`RecordInput`) holds the kind's declared identity attributes only. Each
match-key value is stored as a keyed hash (`server.core.keyed_hash`), so no plain contact
identifier reaches an entity table: a contact value becomes a person key, any other a
match key and the lookup alias `entity:<kind>/<value>`, the address a mention of that
value names. An entity address is `entity:<kind>/<key>`, built and parsed by
`server.knowledge.domain.addresses`.

Pure: no I/O. `record_input` hashes, so its caller loads the entity hash key first
(`server.memory.app.entity_key.ensure`).
"""

from __future__ import annotations

import functools
import hashlib
import json
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Final

from pydantic import ConfigDict, Field
from pydantic import ValidationError as SpecUnread

from server.core.caller_regex import compile_caller_regex
from server.core.errors import ValidationError
from server.core.input_bounds import ClosedModel
from server.core.keyed_hash import (
    contact_keys,
    contact_match_key,
    contains_contact,
    match_key,
)
from server.erasure.domain.person_hash import person_hash
from server.knowledge.domain.addresses import (
    ENTITY_KEY_CHARS_MAX,
    ENTITY_SCHEME,
    KIND_RE,
    EntityRef,
    canonical,
    entity_address,
    parse_entity,
)
from server.knowledge.domain.discussion import normalize_name
from server.memory.domain.entity_blocking import name_keys

# schemas/migrations/321_entity_records.sql: no record or spec is written until every live
# replica runs it.
ENTITY_RECORDS_MIGRATION: Final = 321
KIND_NAME: Final = KIND_RE
FIELD_NAME: Final = re.compile(r"[a-z][a-z0-9_]{0,31}")
_FIELD: Final = r"^[a-z][a-z0-9_]{0,31}$"
# not settings: each bounds one record's row
KEY_CHARS_MAX: Final = ENTITY_KEY_CHARS_MAX
NAMES_MAX: Final = 16
NAME_CHARS_MAX: Final = 256
ALIASES_MAX: Final = 32
MATCH_VALUES_MAX: Final = 16
ATTRIBUTE_CHARS_MAX: Final = 1_024
PARTITION_CHARS_MAX: Final = 128
PUT_ROWS_MAX: Final = 50_000  # not a setting: the records one write takes
# The one origin that owns a key: a catalogue's operation or an identity stream.
ORIGIN_RE: Final = re.compile(
    r"(catalog:[A-Za-z0-9_.-]{1,128}/[A-Za-z0-9_.-]{1,128}|stream:[A-Za-z0-9_.-]{1,128})"
)


class MatchKeySpec(ClosedModel):
    # A field name: lower-case letters, digits and underscores, starting with a letter.
    name: str = Field(pattern=_FIELD)
    # An email-like contact identifier, stored as a person key; a person kind's only.
    contact: bool = False


class TieRule(ClosedModel):
    # A context attribute: among tied records, the one whose value equals the mentioning
    # item's field of that name wins.
    context: str | None = Field(default=None, pattern=_FIELD)
    # Seconds by which the newest tied record must be newer than every other to win; 0
    # breaks no tie by recency.
    window_s: int = Field(default=0, ge=0, le=86_400)


class EntitySpec(ClosedModel):
    """An entity kind's identity spec: what a record of the kind holds and how it
    matches."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    # The RE2 pattern every key of the kind matches in full.
    key_pattern: str = Field(min_length=1, max_length=256)
    # The record fields that hold display names.
    names: list[str] = Field(default_factory=list, max_length=8)
    # The verified keys records are joined by; each value is stored as a keyed hash.
    match_keys: list[MatchKeySpec] = Field(default_factory=list, max_length=8)
    # The attributes a tie between records is broken by.
    context: list[str] = Field(default_factory=list, max_length=4)
    # The other attributes that identify a record; nothing else is stored.
    identity_attributes: list[str] = Field(default_factory=list, max_length=32)
    tie_rule: TieRule = Field(default_factory=TieRule)
    # The lowest name score a suggestion is made at, 0.5 to 1.
    suggest_min_score: float = Field(default=0.8, ge=0.5, le=1.0)
    # The kind's records are people: a person's erasure reaches them.
    person: bool = False


@dataclass(frozen=True, slots=True)
class SpecRefusal:
    field: str
    reason: str
    message: str


def validate_spec(spec: EntitySpec) -> list[SpecRefusal]:
    """Every refusal of `spec`, in the order of its fields: a key pattern RE2 refuses, a
    name that is no field name or is declared twice, a contact key stored as an attribute
    too or off a person kind, a tie context not among the context attributes, and a
    person kind with no contact key."""
    out: list[SpecRefusal] = []
    try:
        compile_caller_regex(spec.key_pattern)
    except ValidationError as e:
        out.append(
            SpecRefusal(
                "entity.key_pattern",
                "key_pattern_invalid",
                f"key_pattern is not a valid RE2 pattern: {e.message}",
            )
        )
    seen: set[str] = set()
    stored = set(spec.identity_attributes) | set(spec.context)

    def named(path: str, value: str, *, checked: bool = True) -> None:
        if checked and not FIELD_NAME.fullmatch(value):
            out.append(
                SpecRefusal(
                    path,
                    "field_name_invalid",
                    f"{value} is not a field name ([a-z][a-z0-9_]{{0,31}})",
                )
            )
        elif value in seen:
            out.append(SpecRefusal(path, "duplicate_name", f"{value} is declared twice"))
        seen.add(value)

    for i, n in enumerate(spec.names):
        named(f"entity.names[{i}]", n)
    for i, m in enumerate(spec.match_keys):
        path = f"entity.match_keys[{i}]"
        named(path, m.name, checked=False)  # the model checks the name's form
        if m.contact and m.name in stored:
            out.append(
                SpecRefusal(
                    path,
                    "contact_attribute",
                    f"contact key {m.name} cannot also be stored as an attribute",
                )
            )
        if m.contact and not spec.person:
            out.append(
                SpecRefusal(
                    path,
                    "contact_needs_person_kind",
                    "a contact key is allowed only on a person kind",
                )
            )
    for i, c in enumerate(spec.context):
        named(f"entity.context[{i}]", c)
    for i, a in enumerate(spec.identity_attributes):
        named(f"entity.identity_attributes[{i}]", a)
    context = spec.tie_rule.context
    if context is not None and context not in spec.context:
        out.append(
            SpecRefusal(
                "entity.tie_rule.context",
                "tie_context_undeclared",
                "tie_rule.context must be one of context",
            )
        )
    if spec.person and not any(m.contact for m in spec.match_keys):
        out.append(
            SpecRefusal(
                "entity.person",
                "person_needs_contact_key",
                "a person kind needs a contact match key, so erasure can find its records",
            )
        )
    return out


def stored_spec(raw: str) -> EntitySpec | None:
    """The spec an ontology row stores: None for '' and for one this build cannot read.
    A field a later build added is ignored."""
    if not raw:
        return None
    try:
        doc = json.loads(raw)
        if not isinstance(doc, dict):
            return None
        return EntitySpec.model_validate({k: v for k, v in doc.items() if k in _SPEC_FIELDS})
    except (ValueError, SpecUnread):
        return None


_SPEC_FIELDS: Final = frozenset(EntitySpec.model_fields)


def address_of(kind: str, key: str) -> str:
    """`entity:<kind>/<key>`; ValueError for a key no address holds (`contact_in_clear`
    for a contact)."""
    return entity_address(kind, key)


def parse_address(address: str) -> EntityRef | None:
    """The kind and key of an entity address in its canonical form; None for any other
    address, or one no entity address can be."""
    try:
        return parse_entity(canonical(address))
    except ValueError:
        return None


# What a build answers an `entity:` value of `entity.decide` or `entity.history`: it decides
# on stored names only, and no fleet wait clears that.
ADDRESS_DECISIONS_UNSUPPORTED: Final = (
    "this build does not decide on entity addresses; that needs every replica upgraded to "
    "a release with entity address decisions"
)


def refuse_entity_addresses(**values: str | None) -> None:
    """ValidationError (`entity_address_unsupported`, the field) for an entity address
    among `values`, the name fields of an entity decision or history read."""
    for name, value in values.items():
        if value and value.lstrip()[: len(ENTITY_SCHEME)].lower() == ENTITY_SCHEME:
            raise ValidationError(
                ADDRESS_DECISIONS_UNSUPPORTED, reason="entity_address_unsupported", field=name
            )


class RecordRefused(ValueError):
    """A record `record_input` does not take: `reason` and the input `field` at fault."""

    def __init__(self, reason: str, field: str) -> None:
        super().__init__(reason)
        self.reason, self.field = reason, field


@dataclass(frozen=True, slots=True)
class RecordInput:
    """One record as it is stored, built by `record_input`. `keep_out_hashes` (the person
    hash of each contact value) and `dropped` are never stored and are not in the digest;
    `lookup_aliases` are asserted as aliases, never stored on the row."""

    key: str
    names: tuple[str, ...] = ()
    name_keys: tuple[str, ...] = ()
    aliases: tuple[str, ...] = ()
    lookup_aliases: tuple[str, ...] = ()
    match_keys: tuple[str, ...] = ()
    person_keys: tuple[str, ...] = ()
    attributes: tuple[tuple[str, str], ...] = ()
    partition: str = ""
    keep_out_hashes: tuple[str, ...] = ()
    dropped: Mapping[str, int] = field(default_factory=dict)


@functools.lru_cache(maxsize=256)
def _key_matcher(pattern: str) -> Any:
    return compile_caller_regex(pattern)


def record_input(
    org: str,
    kind: str,
    spec: EntitySpec,
    *,
    key: str,
    names: Sequence[str] = (),
    aliases: Sequence[str] = (),
    match_values: Mapping[str, Sequence[str]] | None = None,
    attributes: Mapping[str, str] | None = None,
    partition: str = "",
) -> RecordInput:
    """The record of `kind` that the values give, or RecordRefused. A name, an alias or a
    non-contact match value holding a contact is dropped and counted (`contact`); a
    non-contact match value no address holds keeps its match key but gets no lookup alias
    (`address_invalid`). A contact value is kept only as its person key and match key."""
    k = key.strip()
    if not k or len(k) > KEY_CHARS_MAX:
        raise RecordRefused("key_invalid", "key")
    if contains_contact(k):
        raise RecordRefused("contact_in_clear", "key")
    try:
        own = address_of(kind, k)
    except ValueError:
        raise RecordRefused("key_invalid", "key") from None
    k = own.removeprefix(f"{ENTITY_SCHEME}{kind}/")  # as its address holds it: a person's folded
    if _key_matcher(spec.key_pattern).fullmatch(k) is None:
        raise RecordRefused("key_invalid", "key")
    if len(partition) > PARTITION_CHARS_MAX:
        raise RecordRefused("limit", "partition")
    if contains_contact(partition):
        raise RecordRefused("contact_in_clear", "partition")
    dropped: Counter[str] = Counter()
    kept_attributes = _attributes(spec, attributes or {})
    kept_names = _names(names, dropped)
    kept_aliases = _aliases(kind, own, aliases, dropped)
    hashes: list[str] = []
    keys: set[str] = set()
    lookups: dict[str, None] = {}
    declared = {m.name: m for m in spec.match_keys}
    for name, values in (match_values or {}).items():
        m = declared.get(name)
        if m is None:
            raise RecordRefused("match_key_undeclared", f"match_values.{name}")
        if len(values) > MATCH_VALUES_MAX:
            raise RecordRefused("limit", f"match_values.{name}")
        for value in values:
            v = value.strip()
            if not v:
                continue
            if m.contact:
                h = person_hash(org, "email", v)
                hashes.append(h)
                keys.add(contact_match_key(name, h))
                continue
            if contains_contact(v):
                dropped["contact"] += 1
                continue
            keys.add(match_key(org, name, v))
            try:
                alias = address_of(kind, v)
            except ValueError:
                dropped["address_invalid"] += 1
                continue
            if alias != own:
                lookups[alias] = None
    held = tuple(dict.fromkeys(hashes))
    return RecordInput(
        key=k,
        names=kept_names,
        name_keys=tuple(
            dict.fromkeys(
                f"{nk.kind}:{nk.key}" for n in kept_names for nk in name_keys(normalize_name(n))
            )
        ),
        aliases=kept_aliases,
        lookup_aliases=tuple(lookups),
        match_keys=tuple(sorted(keys)),
        person_keys=tuple(contact_keys(held)),
        attributes=kept_attributes,
        partition=partition,
        keep_out_hashes=held,
        dropped=dict(dropped),
    )


def _attributes(spec: EntitySpec, attributes: Mapping[str, str]) -> tuple[tuple[str, str], ...]:
    allowed = set(spec.identity_attributes) | set(spec.context)
    kept: dict[str, str] = {}
    for name, value in attributes.items():
        if name not in allowed:
            raise RecordRefused("attribute_undeclared", f"attributes.{name}")
        if len(value) > ATTRIBUTE_CHARS_MAX:
            raise RecordRefused("limit", f"attributes.{name}")
        if contains_contact(value):
            raise RecordRefused("contact_in_clear", f"attributes.{name}")
        if value:
            kept[name] = value
    return tuple(sorted(kept.items()))


def _names(names: Sequence[str], dropped: Counter[str]) -> tuple[str, ...]:
    if len(names) > NAMES_MAX:
        raise RecordRefused("limit", "names")
    kept: dict[str, None] = {}
    for name in names:
        n = name.strip()
        if len(n) > NAME_CHARS_MAX:
            raise RecordRefused("limit", "names")
        if contains_contact(n):
            dropped["contact"] += 1
        elif n:
            kept[n] = None
    return tuple(kept)


def _aliases(kind: str, own: str, aliases: Sequence[str], dropped: Counter[str]) -> tuple[str, ...]:
    """The declared aliases in canonical form, the record's own address left out. An
    entity alias names its own kind, so every alias of a record lives in a namespace of
    the kind, which resolution reads."""
    if len(aliases) > ALIASES_MAX:
        raise RecordRefused("limit", "aliases")
    kept: dict[str, None] = {}
    for alias in aliases:
        if contains_contact(alias):
            dropped["contact"] += 1
            continue
        try:
            a = canonical(alias)
        except ValueError:
            raise RecordRefused("alias_invalid", "aliases") from None
        ref = parse_entity(a)
        if ref is not None and ref.kind != kind:
            raise RecordRefused("alias_invalid", "aliases")
        if a != own:
            kept[a] = None
    return tuple(kept)


def digest(record: RecordInput) -> str:
    """The first 16 hex characters of the sha256 of the record's identity content. Its
    lookup aliases count: a value that changes only in case keeps its match key but
    changes its alias's address."""
    content = [
        record.key,
        list(record.names),
        list(record.aliases),
        list(record.lookup_aliases),
        list(record.match_keys),
        [list(a) for a in record.attributes],
        record.partition,
    ]
    text = json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


@dataclass(frozen=True, slots=True)
class EntityRecord:
    """A stored record as reads see it."""

    namespace: str
    kind: str
    key: str
    origin: str
    partition: str
    names: tuple[str, ...]
    name_keys: tuple[str, ...]
    aliases: tuple[str, ...]
    match_keys: tuple[str, ...]
    attributes: Mapping[str, str]
    state: str
    retired_at: datetime | None
    first_seen: datetime
    last_seen: datetime
    version: int

    @property
    def address(self) -> str:
        return address_of(self.kind, self.key)


@dataclass(frozen=True, slots=True)
class TieOutcome:
    chosen: EntityRecord | None
    rule: str | None  # "context:<attribute>" or "recency:<window_s>"


def tie_break(
    candidates: Sequence[EntityRecord], spec: EntitySpec, context: Mapping[str, str]
) -> TieOutcome:
    """The one record a tie rule picks among `candidates`: the only one whose tie
    context attribute equals the mentioning item's, else, among those that equal it (all
    when none does), the newest when it is newer than every other by more than the
    rule's window; no pick otherwise."""
    pool: Sequence[EntityRecord] = candidates
    attr = spec.tie_rule.context
    if attr is not None and (want := context.get(attr)):
        hits = [c for c in candidates if c.attributes.get(attr) == want]
        if len(hits) == 1:
            return TieOutcome(hits[0], f"context:{attr}")
        if hits:
            pool = hits
    window = spec.tie_rule.window_s
    if window > 0 and len(pool) > 1:
        newest, *rest = sorted(pool, key=lambda c: c.last_seen, reverse=True)
        if all((newest.last_seen - c.last_seen).total_seconds() > window for c in rest):
            return TieOutcome(newest, f"recency:{window}")
    return TieOutcome(None, None)
