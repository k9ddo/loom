"""Namespace wire models for the reads that describe what a namespace holds:
its taxonomy, categories and ontology, and the summary, validate and audit
reports. The registry and membership models are in models.py."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field

from server.core.content_tag import CONTENT
from server.core.input_bounds import ClosedModel
from server.identity.api.models_findings import FindingContract, ReportCoverage
from server.identity.domain.code_refs import REF_TEXT_MAX
from server.identity.domain.relations import (
    ALIASES_MAX,
    ENUM_VALUE_CHARS,
    ENUM_VALUES_MAX,
    TYPES_MAX,
)
from server.identity.domain.vocabulary import (
    CODE_REFS_MAX,
    NAMES_FILTER_MAX,
    USAGE_NOTES_MAX,
    VOCABULARY_FIELDS,
)
from server.memory.domain.entity_kinds import EntitySpec
from server.operations.reply_shape import ReplyChars
from server.settings.catalog import RELATION_ATTRIBUTES_CEILING


class NamespaceTaxonomyInput(ReplyChars):
    """The de-facto taxonomy of a namespace — tags + entities across its
    memories. Lets a writing agent reuse existing vocabulary instead of
    inventing new tags, reducing topic drift across sessions.
    """

    org: str
    namespace: str
    # Top-N by frequency descending; rare values are cut.
    top_n_tags: int = Field(default=50, ge=1, le=500)
    # Most frequent entities to return; write-path sentinel values are left out.
    top_n_entities: int = Field(default=50, ge=1, le=500)
    # Largest entity communities to return (0 = skip the lookup).
    top_n_communities: int = Field(default=12, ge=0, le=100)


class _TaxonomyEntry(BaseModel):
    value: str
    count: int


class _TaxonomyCommunity(BaseModel):
    """One cluster of the namespace's entity co-occurrence graph: a topic the namespace
    is about, named by its highest-degree member until a summary exists. Empty list =
    the entity_communities worker has not run for this namespace."""

    community_id: int
    label: Annotated[str, CONTENT]
    size: int
    top_entities: Annotated[list[str], CONTENT] = Field(default_factory=list)


class NamespaceTaxonomyOutput(BaseModel):
    # The most frequent tags on live rows, most used first, at most `top_n_tags`.
    tags: list[_TaxonomyEntry]
    # The most frequent entities on live rows, most used first, at most `top_n_entities`.
    entities: list[_TaxonomyEntry]
    # Live (non-tombstoned) rows in the namespace.
    memory_count: int
    # memory_types present in the namespace, with counts.
    memory_types: list[_TaxonomyEntry]
    # Topic clusters from the entity graph, largest first; [] until the
    # entity_communities worker has run.
    communities: list[_TaxonomyCommunity] = Field(default_factory=list)
    # When the returned communities were computed; empty when none were returned.
    communities_computed_at: str = ""


class NamespaceRegisterCategoryInput(BaseModel):
    """Register a category in a namespace. Its description + summary are
    embedded at registration so agents can cosine-search the registry via
    `namespace.search_categories`. Re-registering by name replaces the category, unless
    `if_match_sha256` names what the caller read and it no longer holds."""

    org: str
    namespace: str
    # The category's name; its id derives from it, so registering a name again updates it.
    name: str
    # One line on what belongs in the category; embedded with the name and summary.
    description: str = ""
    # Longer text embedded with the name; search hits show its first 280 characters.
    summary: str = ""
    # Refuse the write (409) unless what the caller read still holds: 'absent' for no live
    # category of this name, or the SHA-256 of the description read; the summary is not
    # compared, and empty checks nothing.
    if_match_sha256: str = Field(default="", pattern=r"^(absent|[0-9a-f]{64})?$")


class NamespaceRegisterCategoryOutput(BaseModel):
    # Stable 32-hex id derived from org, namespace and name; the live category's when
    # nothing was written.
    category_id: str
    # False when the embedder failed: the category is stored but `search_categories`
    # never returns it.
    embedded: bool
    # True when the call wrote a row; false when the live category already holds a guarded
    # call's description and summary; absent when the server that answered does not check
    # `if_match_sha256`.
    written: bool | None = None


class NamespaceListCategoriesInput(ReplyChars):
    org: str
    namespace: str


class _CategoryEntry(BaseModel):
    category_id: str
    name: str
    description: Annotated[str, CONTENT]
    item_count: int


class NamespaceListCategoriesOutput(BaseModel):
    # Live categories, most linked memories first, then by name.
    categories: list[_CategoryEntry]


class NamespaceSearchCategoriesInput(ReplyChars):
    org: str
    namespace: str
    # Text embedded and compared with each category's embedding.
    query: str
    # At most this many categories, nearest first; 1 to 20.
    top_k: int = Field(default=5, ge=1, le=20)


class _CategoryHit(BaseModel):
    category_id: str
    name: str
    description: Annotated[str, CONTENT]
    summary_excerpt: Annotated[str, CONTENT]
    distance: float
    similarity: float


class NamespaceSearchCategoriesOutput(BaseModel):
    # Embedded categories nearest to the query first; empty when the query could not be
    # embedded.
    results: list[_CategoryHit]


class NamespaceSummaryInput(ReplyChars):
    """Aggregated read-only metadata for one namespace, for a single-shot
    dashboard tile (category/memory counts, top entities, recent activity)."""

    org: str
    namespace: str
    # At most this many entities in `top_entities`; 0 skips the lookup.
    top_entities_limit: int = Field(default=10, ge=0, le=100)
    # The window the activity counts cover, in seconds; 1 minute to 30 days.
    activity_seconds: int = Field(default=86400, ge=60, le=30 * 24 * 3600)


class _NamespaceTypeCount(BaseModel):
    memory_type: str
    n: int


class _NamespaceTopEntity(BaseModel):
    entity: Annotated[str, CONTENT]
    degree: int


class NamespaceSummaryOutput(BaseModel):
    org: str
    namespace: str
    # Live (non-tombstoned) rows in the namespace.
    total_memories: int
    # Live rows per memory type, most first.
    type_counts: list[_NamespaceTypeCount]
    # Entities with the highest co-occurrence degree over live graph edges.
    top_entities: list[_NamespaceTopEntity]
    recent_writes: int  # memory write calls in the activity window
    recent_recalls: int  # memory.search calls in the window
    # Distinct agents with a ledger row in the activity window; the dashboard's and the
    # assistant toolset's calls are left out, as they are of the recalls above, except a
    # change to a memory (a set, a delete, a pin).
    distinct_agents: int
    # Time of the newest ledger row in the activity window, the same calls left out.
    last_activity_at: datetime | None
    # Memories this namespace served to agents in the last seven days: one for each
    # memory an agent's read returned, context packs included. The dashboard's and the
    # assistant's reads are not counted. Not bound by `activity_seconds`. None when the
    # read failed or passed its time limit.
    served_7d: int | None = None


# `attribute`: a memory-key attribute (`pet`, `employer`, `pet_name`); with
# `cardinality` it says whether a subject holds one value or many for it.
_OntologyKind = Literal["entity_type", "relation_verb", "attribute"]


_OntologyStatus = Literal["accepted", "pending", "tombstoned"]


_RelationCardinality = Literal["", "one", "many"]


_Authority = Literal["", "strong", "lead"]
_Endpoint = Annotated[str, Field(min_length=4, max_length=72)]
_Spelling = Annotated[str, Field(min_length=1, max_length=64)]
_Origin = Literal["seed", "namespace"]


class RelationAttributeIn(ClosedModel):
    # The attribute's name: lower-case letters, digits and underscores.
    name: str = Field(min_length=1, max_length=64)
    # keyword, enum, number, datetime, boolean or address.
    type: Literal["keyword", "enum", "number", "datetime", "boolean", "address"]
    # The allowed values of an `enum` attribute; empty for any other type.
    enum: list[Annotated[str, Field(min_length=1, max_length=ENUM_VALUE_CHARS)]] = Field(
        default_factory=list, max_length=ENUM_VALUES_MAX
    )
    # True refuses a link of this relation that leaves the attribute out.
    required: bool = False


class NamespaceRegisterOntologyInput(BaseModel):
    """Register an entity type or relation verb for a namespace.

    The extractor reads the accepted set and prefers registered names (cuts
    synonym sprawl). Names outside the set surface as soft `ontology_warnings`
    on the write — never reject, so the discovery flow keeps working.

    A relation verb also describes links: its inverse, direction, authority class,
    endpoint types, typed attributes and upstream spellings. Those relation fields apply
    to a relation_verb only, each left out (null) keeps the stored value, and memory verbs
    ignore them."""

    org: str
    namespace: str
    # `entity_type`, `relation_verb` or `attribute` (a memory-key attribute).
    kind: _OntologyKind
    # The name the extractor should prefer; registering it again replaces the entry.
    name: str = Field(min_length=1, max_length=200)
    # Free text on what the name means, at most 4000 characters (a stored description is
    # accepted back unchanged whatever its length); the extraction prompt shows an
    # accepted entity type's first 160 characters, and agents its first 160 when the entry
    # is delivered.
    description: str = ""
    # Operational facts agents are told in full with the entry: units, canonical filters,
    # the other sense of the word. At most 300 characters; null keeps the stored notes, ""
    # clears them. Write facts, not instructions.
    usage_notes: str | None = Field(default=None, max_length=USAGE_NOTES_MAX)
    # Up to 8 refs to the code that implements the term, each '<repo>:<path>#<Symbol>'
    # (repo optional when the namespace has one repository; symbol optional). Each must
    # resolve in the index of a repository you can read; a ref equal to one the entry
    # stores is kept as stored while its code is not Missing, even after the code moved;
    # send a ref you keep in the id form list_ontology serves (code_refs_declared).
    # Null keeps the stored refs, [] clears the ones you can read.
    code_refs: list[Annotated[str, Field(min_length=1, max_length=REF_TEXT_MAX)]] | None = Field(
        default=None, max_length=CODE_REFS_MAX
    )
    # relation_verb only: A r B and B r C imply A r C. Null keeps the stored value.
    transitive: bool | None = None
    # `accepted` names are read by the extractor; `pending` ones are on file only;
    # `tombstoned` retires a name.
    status: _OntologyStatus = "accepted"
    # relation_verb and attribute. "one": a subject holds ONE current object — a newer
    # value closes the older interval on write (employer, location, status).
    # "many": never auto-closed, even if the seed list would ("addresses" the
    # verb vs the postal address). "" (default): the seed list decides.
    cardinality: _RelationCardinality = ""
    # The relation's name as read from the other end: '' for none, its own name if
    # symmetric.
    inverse: str | None = Field(default=None, max_length=64)
    # '' (links stored as stated) or '<from type>-><to type>'; a link stated the other
    # way round is stored this way.
    direction: str | None = Field(default=None, max_length=150)
    # '' lets the source's trust policy decide; `lead` keeps every link a lead; `strong`
    # makes a declared link strong without a policy entry.
    authority_class: _Authority | None = None
    # Endpoint types allowed at the from end: item, item:<kind>, entity or
    # entity:<kind>; [] allows any.
    from_types: list[_Endpoint] | None = Field(default=None, max_length=TYPES_MAX)
    # Endpoint types allowed at the to end, as from_types.
    to_types: list[_Endpoint] | None = Field(default=None, max_length=TYPES_MAX)
    # Typed attributes a link of this relation carries, at most
    # knowledge_relation_attributes_max.
    attributes: list[RelationAttributeIn] | None = Field(
        default=None, max_length=RELATION_ATTRIBUTES_CEILING
    )
    # Other spellings of the name. On a relation verb, upstream spellings stored under it.
    # On an entity type, spellings that trigger delivery to agents (not used by
    # extraction). Not on an attribute. At most 16.
    aliases: list[_Spelling] | None = Field(default=None, max_length=ALIASES_MAX)
    # entity_type only: the entity kind's identity spec (key pattern, match keys, name
    # fields, context, tie rule). Omitted keeps the stored spec; null clears it.
    entity: EntitySpec | None = None

    def relation_fields(self) -> dict[str, Any]:
        """The relation fields sent, by name."""
        return {
            name: getattr(self, name) for name in RELATION_FIELDS if getattr(self, name) is not None
        }

    def vocabulary_fields(self) -> dict[str, Any]:
        """The vocabulary fields sent, by name, with an entity type's aliases: the fields a
        build before the vocabulary migration ignores or refuses."""
        names = (*VOCABULARY_FIELDS, *(("aliases",) if self.kind == "entity_type" else ()))
        return {name: getattr(self, name) for name in names if getattr(self, name) is not None}


# The fields of a relation_verb entry that describe links.
RELATION_FIELDS = (
    "inverse",
    "direction",
    "authority_class",
    "from_types",
    "to_types",
    "attributes",
    "aliases",
)


class _RelationAttribute(BaseModel):
    name: str
    type: str
    enum: list[str] = Field(default_factory=list)
    required: bool = False


class _OntologyRef(BaseModel):
    # The ref as declared, '<owner/name>:<path>[#<Symbol>]'.
    ref: Annotated[str, CONTENT]
    # The same ref in id form, '<repo_id>:<path>[#<Symbol>]', as code_refs_declared holds it.
    declared: Annotated[str, CONTENT]
    # current | renamed | changed | missing | unresolved (a check, the first or a later
    # one, could not tell where the code is; served to admins only, others read current) |
    # pending (not checked yet).
    state: Literal["pending", "current", "renamed", "changed", "missing", "unresolved"]
    # Where the code is now when it moved or was renamed, in the same form; "" otherwise.
    now: Annotated[str, CONTENT] = ""
    # changed: "signature" when the declaration head changed; else "columns" for a SQL
    # table or view whose columns changed, and "members" for a container or a model whose
    # members changed. A method-body edit is never a change.
    change: Literal["", "signature", "members", "columns"] = ""
    # The commit of the newest change since the entry was accepted or confirmed.
    commit: str = ""
    signature_before: Annotated[str, CONTENT] = ""
    signature_now: Annotated[str, CONTENT] = ""
    # change "members" or "columns" (the signature did not change): the line naming each
    # direct member or column at the baseline and now, at most 30 each.
    members_before: Annotated[list[str], CONTENT] = Field(default_factory=list)
    members_now: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # When the ref took this state.
    since: datetime | None = None
    confirmed_by: str = ""
    confirmed_at: datetime | None = None
    confirmed_note: Annotated[str, CONTENT] = ""


class _OntologyEntry(BaseModel):
    kind: str
    name: str
    status: str
    description: Annotated[str, CONTENT]
    cardinality: str = ""
    # Who made the entry's last change; "" for a seed entry.
    created_by: str
    # The entry's last change; 1970-01-01T00:00:00Z for a seed entry.
    updated_at: datetime
    inverse: str = ""
    direction: str = ""
    authority_class: str = ""
    from_types: list[str] = Field(default_factory=list)
    to_types: list[str] = Field(default_factory=list)
    attributes: list[_RelationAttribute] = Field(default_factory=list)
    aliases: list[str] = Field(default_factory=list)
    # `seed`: Loom's vocabulary, not stored for the namespace; `namespace`: registered
    # here.
    origin: _Origin = "namespace"
    # Operational facts about the term, delivered to agents in full.
    usage_notes: Annotated[str, CONTENT] = ""
    # The entry's code refs in repositories you can read, '<owner/name>:<path>[#<Symbol>]'.
    code_refs: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # The same refs in id form, '<repo_id>:<path>[#<Symbol>]', in the same order. Send a
    # ref you keep back in this form: two repositories can share an owner/name.
    code_refs_declared: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # How many of its refs point into repositories you cannot read (not named).
    code_refs_hidden: int = 0
    # relation_verb: A r B and B r C imply A r C.
    transitive: bool = False
    # An accepted entry's refs in repositories you can read, each with its state.
    refs: list[_OntologyRef] = Field(default_factory=list)
    # A ref is renamed, changed or missing since the entry was accepted or confirmed; true
    # also when that ref is one you cannot read.
    possibly_stale: bool = False
    # One of those refs is in a repository you cannot read (not named, as
    # code_refs_hidden): a confirm by you would be refused, so an admin who can read it
    # confirms it.
    stale_hidden: bool = False
    # Tombstoned and never accepted (a rejected draft, or a pending entry retired):
    # restore it as pending, not accepted.
    rejected: bool = False
    # Agents are told this entry when its name or code comes up: accepted, with notes or
    # refs, delivery on (vocabulary_section_tokens above 0) and, in a list of every
    # accepted entry, within vocabulary_entries_max.
    delivered: bool = False
    # entity_type: the entity kind's identity spec; null for a type that is no entity
    # kind.
    entity: EntitySpec | None = None


class NamespaceRegisterOntologyOutput(BaseModel):
    # Always true once the entry is written.
    registered: bool
    org: str
    namespace: str
    # The kind registered (echoes the request).
    kind: str
    # The name registered (echoes the request).
    name: str
    # The status stored (echoes the request).
    status: str
    # The entry before this call: the stored one, the seed entry of the name, or null.
    previous: _OntologyEntry | None = None
    # The entry as list_ontology now serves it; null from a server a release behind.
    entry: _OntologyEntry | None = None


class NamespaceListOntologyInput(ReplyChars):
    org: str
    namespace: str
    kind: _OntologyKind | None = None  # None = both
    # Only entries with this status; None lists every status.
    status: _OntologyStatus | None = "accepted"
    # Only `seed` or only `namespace` entries; None lists both.
    origin: _Origin | None = None
    # Only the entries with one of these names or aliases, compared with case, '-', '_',
    # spaces, CamelCase and plurals folded. At most 50.
    names: list[Annotated[str, Field(min_length=1, max_length=200)]] = Field(
        default_factory=list, max_length=NAMES_FILTER_MAX
    )


class VocabularyDelivery(BaseModel):
    # False when vocabulary_section_tokens is 0: agents are told no entry.
    enabled: bool
    # The accepted entries with usage notes or code refs.
    deliverable: int
    # How many of them are past vocabulary_entries_max, in kind and name order, and not
    # delivered.
    capped: int


class NamespaceListOntologyOutput(BaseModel):
    # The matching entries, ordered by kind, then name.
    entries: list[_OntologyEntry]
    org: str
    namespace: str
    # Whether agents are told this namespace's entries, once per answer; null under a
    # `kind`, a `status` other than accepted, or `origin` seed, which read only some of
    # them.
    delivery: VocabularyDelivery | None = None


_ValidateSeverity = Literal["error", "warning", "info"]


class NamespaceValidateInput(ReplyChars):
    """Integrity report for one namespace, in one call, shaped for the agent
    that just wrote to it.

    Every check is a query over existing tables (no new storage, no
    mutation). Each returns a count and up to `sample_limit` sample rows so
    the caller can act on a finding without a second round-trip. A check
    that cannot run (table absent, query error) is listed in `skipped`, never
    raised — the report is advisory and must not fail the task it closes.

    `strict=True` makes `healthy` require zero warnings as well as zero
    errors (a CI gate); the default treats warnings as advisory.
    """

    org: str
    namespace: str
    # Sample rows per finding, 0 to 50; 0 lists none and still counts every finding.
    sample_limit: int = Field(default=5, ge=0, le=50)
    # A conflicted row older than this is a review that never happened.
    conflict_age_seconds: int = Field(default=7 * 86400, ge=0, le=365 * 86400)
    # Rows below this confidence with no source pointer are the agent's own
    # unqualified inferences — reported as info, not error.
    confidence_floor: float = Field(default=0.5, ge=0.0, le=1.0)
    # A memory without a vector younger than this is the embedding worker's
    # normal lag, not a finding.
    embed_grace_seconds: int = Field(default=600, ge=0, le=86400)
    # True makes `healthy` require zero warnings as well as zero errors.
    strict: bool = False
    # Scope every check to these memory keys — the keys one
    # session wrote — so a Stop hook can run the report per task at O(session)
    # cost; a list that renders past 64 KiB as one bound parameter is refused with
    # 422. Empty (the default) is the whole-namespace report.
    keys: list[str] = Field(default_factory=list, max_length=200)


class _NamespaceValidateFinding(FindingContract):
    check: str
    severity: _ValidateSeverity
    count: int
    # Up to `sample_limit` rows; keys vary per check (memory_key always present).
    samples: Annotated[list[dict[str, Any]], CONTENT] = Field(default_factory=list)
    # One sentence: what the check means and what to do about a hit.
    detail: str
    # `count` by the check's own classes, for a check that names them in its `detail`
    # (`code_rename_edits`: `edits`, or the reason no edit is offered); empty otherwise.
    totals: dict[str, int] = Field(default_factory=dict)


class NamespaceValidateOutput(BaseModel):
    org: str
    namespace: str
    # errors == 0 (and warnings == 0 when strict).
    healthy: bool
    # Rows flagged by error-severity checks, summed across findings.
    errors: int
    # Rows flagged by warning-severity checks, summed across findings.
    warnings: int
    # Rows flagged by info-severity checks, summed across findings.
    infos: int
    # One entry per check that ran, including checks whose count is 0.
    findings: list[_NamespaceValidateFinding]
    # Rules that could not run (checks, the evidence read), then rules that do not apply
    # here (`event_stale` where no reference can mark), as "name: reason". Only those that
    # could not run are in `coverage.rules_skipped` and make the report incomplete.
    skipped: list[str] = Field(default_factory=list)
    # How many keys the report was scoped to (0 = whole
    # namespace), so a caller can tell a per-task report from a full one.
    keys_scoped: int = 0
    # Which rules ran and which were skipped: the checks and the evidence read.
    coverage: ReportCoverage
    # When the report started (UTC, to the second): a cited revision updated at or after
    # it may have changed mid-report.
    checked_at: datetime


_AuditSeverity = Literal["info", "warning", "critical"]


class NamespaceAuditInput(ReplyChars):
    """Usage report for one namespace: is it being used as a memory, or as an
    object store? Every check is one read over existing tables (loom.memory,
    loom.memory_embeddings, loom.memory_versions, loom.search_trace_log,
    loom.agent_events); nothing is written. A check that cannot run lands in
    `skipped`, never raises. Each finding names the anti-pattern, how much of
    the namespace it covers, and the recipe remedy.
    """

    org: str
    namespace: str
    # Ledger window for the read/search counts and the hot-key join.
    window_seconds: int = Field(default=7 * 86400, ge=60, le=90 * 86400)
    # Sample rows per finding, 0 to 50; samples carry keys and counts, never values.
    sample_limit: int = Field(default=5, ge=0, le=50)


class NamespaceAuditSummary(BaseModel):
    live_rows: int = 0
    live_bytes: int = 0
    # Bytes of content_excerpt the embedding rows carry (a copy of each value's head).
    excerpt_bytes: int = 0
    # The versions that rewrite the row (a new value, or a restatement that bumps the
    # reinforcement count: a set or pin of the same value), not a copy that keeps both (a
    # status change, a tags edit by id, a lock, the server's own copies); and their bytes.
    version_rows: int = 0
    version_bytes: int = 0
    # Searchable-type embedding rows the worker gave up on with an error of their own (a
    # row still being retried, or whose model call was held or unbilled, is index_backlog).
    unembedded_rows: int = 0
    # Ledger counts over `window_seconds`. `gets` leaves out the reads of a repository's test
    # cost row (key `repo:<id>/test-cost/pytest`), command conventions row (key
    # `repo:<id>/command-flags/shell`) and command cost row (key
    # `repo:<id>/command-cost/shell`), which a coding-agent plugin's prompt hook sends in a
    # session whatever its agent does.
    gets: int = 0
    searches: int = 0
    sets: int = 0
    # (gets - typed_gets) / max(searches, 1): the object-store gauge; reads of procedures
    # are left out.
    get_search_ratio: float = 0.0
    # The gets and searches in the window from the dashboard and the assistant
    # toolset (consumers `loom-ui`, `loom-assistant`), left out of the counts above.
    inspector_calls: int = 0
    # Exact-key reads of rows whose type is structured by design (procedures): counted in
    # `gets`, left out of the object-store gauge.
    typed_gets: int = 0
    # Rows created in the window (not copied in, not in its last minute), and the ledger's
    # calls for the namespace in it, leaving out reports on it, inspector calls that change
    # nothing and a worker's own rows. Rows created with no calls were not recorded.
    written_in_window: int = 0
    ledger_calls: int = 0


class NamespaceAuditFinding(FindingContract):
    code: str
    severity: _AuditSeverity
    count: int
    # 0..1 of the population the check looked at (live rows, searchable rows,
    # searches in the window, ...).
    share: float = Field(ge=0.0, le=1.0)
    bytes: int = 0
    # Keys and counts only — never a value. For queries, the redacted shape
    # (`sha256:<hex>/<n>`).
    samples: list[dict[str, Any]] = Field(default_factory=list)
    detail: str
    remedy: str


class NamespaceAuditOutput(BaseModel):
    org: str
    namespace: str
    # When the report started (UTC, to the second): a cited revision updated at or after
    # it may have changed mid-report.
    computed_at: datetime
    # The ledger window the counts cover, in seconds (echoes the request).
    window_seconds: int
    # Size and access totals of the namespace the findings are measured against.
    summary: NamespaceAuditSummary
    # One entry per check that ran; a clean check is an `info` finding with count 0.
    findings: list[NamespaceAuditFinding]
    # Rules that could not run (checks, summary reads, the evidence read), as "name: reason".
    skipped: list[str] = Field(default_factory=list)
    # Which rules ran and which were skipped: checks, summary reads, the evidence read.
    coverage: ReportCoverage
    # No critical finding.
    healthy: bool
    # Findings graded `critical`.
    criticals: int
    # Findings graded `warning`.
    warnings: int
    # Findings graded `info`, clean checks included.
    infos: int
