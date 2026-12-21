"""Wire models of a source card: the admin description and tags of a document source or a
repository document set (`knowledge.source.add`, `.update`, `.list`, `.inspect` and
`code.repo.set_documents`; docs/features/knowledge.md, Source cards), and the catalogue's
card of each source (`knowledge.catalog`; docs/features/knowledge.md, Catalogue)."""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import date, datetime
from typing import Annotated, Any, Literal, get_args

from pydantic import (
    AfterValidator,
    BaseModel,
    Field,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    StringConstraints,
    model_serializer,
)

from server.core.content_tag import CONTENT
from server.core.naming import NAMESPACE_MAX_LEN
from server.core.read_envelope import Envelope, NextCall, SourceState
from server.knowledge.domain.catalog_card import (
    COST_WINDOW_DAYS,
    DESCRIPTION_MAX,
    EXAMPLES_MAX,
    ITEM_CARD_ENTRIES_MAX,
    ITEM_DESCRIPTION_MAX,
    ITEM_KEY_MAX,
    ITEM_KEY_RE,
    REPO_ITEM_KEY_RE,
    TAG_CHARS_MAX,
    TAGS_MAX,
    CardExample,
    ProbeOutcome,
    SourceAuthority,
    hidden_char,
)
from server.knowledge.domain.catalog_fill import MAX_CURSOR_CHARS
from server.knowledge.domain.lifecycle import PREFERRED_MAX
from server.knowledge.domain.modes import ClockState, QualityTier, RungName
from server.operations.reply_shape import ReplyChars


def _key(key: str, shape: re.Pattern[str], form: str) -> str:
    """An item key of its shape. It is stored and answered as sent, so it holds no character
    a reader cannot see: the lint reads only the texts."""
    if not shape.fullmatch(key):
        raise ValueError(f"an item key is {form}, its id holding no space")
    if hidden := hidden_char(key, prose=False):
        raise ValueError(
            f"an item key holds no control character or character that renders as nothing "
            f"({hidden})"
        )
    return key


CardTag = Annotated[str, StringConstraints(min_length=3, max_length=TAG_CHARS_MAX)]
# The shape is checked after the bounds, not as a schema pattern: a pattern on a map's key
# turns the map's schema into pattern properties, which the SDKs' types do not take.
ItemKey = Annotated[
    str,
    StringConstraints(min_length=3, max_length=ITEM_KEY_MAX),
    AfterValidator(lambda key: _key(key, ITEM_KEY_RE, "<type>:<id>")),
]
RepoItemKey = Annotated[
    str,
    StringConstraints(min_length=3, max_length=ITEM_KEY_MAX),
    AfterValidator(lambda key: _key(key, REPO_ITEM_KEY_RE, "path:<directory>")),
]
ItemText = Annotated[str, StringConstraints(max_length=ITEM_DESCRIPTION_MAX)]
NamespaceName = Annotated[str, StringConstraints(min_length=1, max_length=NAMESPACE_MAX_LEN)]
FilterName = Annotated[str, StringConstraints(min_length=1, max_length=64)]


class CardLintFinding(BaseModel):
    # A lint rule, such as agent_phrase or missing_date_meaning.
    rule: str
    # refuse: the text is not saved, or not served once stored; advise: saved as it is.
    action: Literal["refuse", "advise"]
    # The field: description, item_descriptions.<key>, tags[<i>] or item_tags.<key>[<i>].
    field: str
    # The matched word, phrase, prefix or host; never the whole text.
    detail: Annotated[str, CONTENT]


class CardLifecycle(BaseModel):
    # archived from the date an admin set (UTC) on; current before it and with no date.
    status: Literal["current", "archived"] = "current"
    # The date the source is archived from; null when none is set.
    archived_on: date | None = None
    # The sources that replace it, as namespace/name, only those the caller reaches.
    preferred: list[str] = Field(default_factory=list)
    _named: tuple[str, ...] = PrivateAttr(default=())

    @classmethod
    def of_card(
        cls,
        status: Literal["current", "archived"],
        archived_on: date,
        preferred: list[str],
        named: Sequence[str],
    ) -> CardLifecycle:
        """The lifecycle a card row holds, serving the replacements the caller reaches in
        `preferred` and keeping every one the row names in `named`."""
        out = cls(status=status, archived_on=archived_on, preferred=preferred)
        out._named = tuple(named)
        return out

    @property
    def named(self) -> tuple[str, ...]:
        """Every replacement the card row names, the caller's reach aside: with
        `archived_on`, what an edit of the card changes of its lifecycle. Never served."""
        return self._named


class SourceCardSummary(BaseModel):
    # The admin's description; None when none is set or a refusing finding holds now.
    description: Annotated[str | None, CONTENT] = None
    # The admin's tags of the source.
    tags: list[str] = Field(default_factory=list)
    # Item descriptions by item key; inspect, to a namespace admin only.
    item_descriptions: Annotated[dict[str, str] | None, CONTENT] = None
    # Item tags by item key; inspect, to a namespace admin only.
    item_tags: dict[str, list[str]] | None = None
    # Findings on the stored card, and this call's advice; to a namespace admin only. A
    # list names the description's and the examples' alone; inspect and a card write add
    # the item descriptions'.
    card_lint: list[CardLintFinding] | None = None
    # The admin's grade of the source: primary, authoritative, corroborating or unrated.
    authority: SourceAuthority = "unrated"
    # Whether some of the source's copies may not carry the card's tags yet: a card edit
    # reaches every copy over the next governance passes. Any card edit sets it, one that
    # changes no tag too, until a pass has scanned the copies again. A list and
    # inspect answer it for a source shown to every reader of its namespace; None for a
    # mirrored source, in a card write's answer and when it could not be read.
    tags_pending: bool | None = None
    # Questions the source answers, which the catalogue runs as a plain reader of the
    # namespace on a change and daily; one a refusing lint finding holds now is left out.
    examples: list[CardExample] = Field(default_factory=list)
    # The source's archive; null when no archive date is set.
    lifecycle: CardLifecycle | None = None


# The card fields of `knowledge.source.add` and `.update`: None keeps a field.
CardDescriptionField = Annotated[
    str | None,
    Field(
        max_length=DESCRIPTION_MAX,
        description="What the source holds, what its dates mean and where it stops, at most "
        "500 characters; '' clears it and null keeps it.",
    ),
]
CardTagsField = Annotated[
    list[CardTag] | None,
    Field(
        max_length=TAGS_MAX,
        description="The admin's tags of the source, at most 8, each <prefix>:<value>; [] "
        "clears them and null keeps them.",
    ),
]
ItemDescriptionsField = Annotated[
    dict[ItemKey, ItemText] | None,
    Field(
        max_length=ITEM_CARD_ENTRIES_MAX,
        fail_fast=True,
        description="Item descriptions by item key such as channel:<id>, each at most 300 "
        "characters; '' removes one and null keeps all.",
    ),
]
ItemTagsField = Annotated[
    dict[ItemKey, Annotated[list[CardTag], Field(max_length=TAGS_MAX)]] | None,
    Field(
        max_length=ITEM_CARD_ENTRIES_MAX,
        fail_fast=True,
        description="An item's tags by item key such as channel:<id>, at most 8 each; [] "
        "removes an item's and null keeps all.",
    ),
]
ExamplesField = Annotated[
    list[CardExample] | None,
    Field(
        max_length=EXAMPLES_MAX,
        fail_fast=True,
        description="Questions the source answers, at most 5, each run as a plain reader of "
        "the namespace on a change and daily; [] clears them and null keeps them.",
    ),
]
AuthorityField = Annotated[
    SourceAuthority | None,
    Field(
        description="How far readers may rely on the source: primary, authoritative, "
        "corroborating or unrated (the default); null keeps it.",
    ),
]
ArchivedOnField = Annotated[
    date | Literal[""] | None,
    Field(
        description="The date the source is archived from: searches label its hits "
        "archived and name its replacements; '' clears it and null keeps it. Sync continues.",
    ),
]
PreferredSourcesField = Annotated[
    list[Annotated[str, StringConstraints(min_length=1, max_length=200)]] | None,
    Field(
        max_length=PREFERRED_MAX,
        description="The sources that replace this one, at most 8: a bare name, or this "
        "namespace's namespace/name, must be an active source of this namespace, an entry "
        "of another namespace is not checked; [] clears them and null keeps them. Readers "
        "see only those they can reach.",
    ),
]


# ---- knowledge.catalog

CATALOG_NAMESPACES_MAX = 20  # not a setting: the op's wire contract
CATALOG_SOURCES_MAX = 200  # not a setting: the op's wire contract
CATALOG_KINDS_MAX = 20  # not a setting: the op's wire contract
# Every optional part of a card a request can name in `fields`, declared whole so a later
# change adds no value an older replica refuses. A part this build does not fill answers
# its default; `mode` covers `quality_tier`.
CatalogField = Literal[
    "items",
    "mode",
    "capabilities",
    "clocks",
    "data_sets",
    "card_lint",
    "lifecycle",
    "pending_notice",
    "rate",
    "cost_30d",
    "contract",
    "progress",
    "probe",
    "mode_advice",
]
CATALOG_FIELDS: tuple[CatalogField, ...] = get_args(CatalogField)


class WordView(BaseModel):
    # Whether the source's reader declares the capability word.
    declared: bool
    # Whether a live qualification report of the source's current spec proves it, or for
    # a native kind its release.
    proven: bool
    # When the proving report ran; null while unproven and for a native kind's word.
    proven_at: datetime | None = None
    # Why it is unproven (no_report, unreadable, other_digest, not_claimed, live_pending,
    # no_release_proof, failed:<rule>), or partial when it holds with a limit; '' otherwise,
    # and always '' for a caller who is no admin of the namespace.
    reason: str = ""


class RungView(BaseModel):
    # A rung of the mode ladder: none, live, cache, rolling, index (delegated is reserved).
    name: RungName
    # rolling(N): the window in days; null with no bound.
    days: int | None = None
    # cache(ttl): the TTL in seconds; null with no bound.
    ttl_s: int | None = None


class ModeView(BaseModel):
    # The rung the source is read at: the lowest of the three ceilings it can prove.
    computed: RungView
    # The highest rung the source's proven capability words allow.
    capability_ceiling: RungView
    # The highest rung the upstream's terms allow.
    terms_ceiling: RungView
    # The rung a namespace admin chose; null for none.
    admin_choice: RungView | None = None
    # The unproven capability words of the cheapest way one rung above the capability
    # ceiling.
    missing: list[str] = Field(default_factory=list)


class ClockView(BaseModel):
    # When the clock's evidence was last seen; null when it could not be read or the clock
    # does not apply.
    at: datetime | None = None
    # Seconds the clock may lag before its state changes.
    bound_s: int
    # current, behind, withheld (its copies are not served past the bound) or
    # not_applicable, judged when read from `at` and `bound_s`.
    state: ClockState


class ClocksView(BaseModel):
    # How current the copies' content is: the last complete turn. Of a mirrored source,
    # only a platform admin reads that clock; every other caller reads one from the last
    # sync.
    content: ClockView | None = None
    # How current a mirrored source's access lists are: its last complete listing. Of a
    # mirrored source, only its admins read this clock, and its time is shown to platform
    # admins only; every other admin reads a null time.
    permissions: ClockView | None = None
    # How current the reach of shared links is; no source reads it yet.
    discoverability: ClockView | None = None
    # How soon an upstream deletion leaves the copies: the last complete listing. Of a
    # mirrored source, only its admins read this clock, and its time is shown to platform
    # admins only; every other admin reads a null time.
    deletion: ClockView | None = None


class DataSetView(BaseModel):
    # The data set: `documents` for a document source.
    name: str
    # Its mode.
    mode: ModeView


class CatalogItem(BaseModel):
    # The item's key, such as channel:<id> or folder:<id>.
    key: str
    # Its name as the source reads it.
    name: str
    # full, or name_only for a namespace admin whom a mirrored item's access lists do not
    # admit: its name, confirmation, follow state and listing state, nothing counted.
    visibility: Literal["full", "name_only"]
    # How the source follows it, such as ok or not_in_channel for a chat channel; '' for
    # none.
    follow_state: str = ""
    # confirmed, or pending_notice while a channel waits for its notice.
    confirmation: str = ""
    # A mirrored item's access listing: fresh, stale or unknown, judged when read; '' for
    # an item shown to every reader.
    listing_state: str = ""
    # The admin's description of the item; null when none is set, a refusing lint finding
    # holds now, or the item is name_only.
    description: Annotated[str | None, CONTENT] = None
    # The admin's tags of the item, then for a chat channel the channel:<name> facet its
    # copies carry, which knowledge.search filters by; [] when name_only.
    tags: list[str] = Field(default_factory=list)
    # Its copies the caller may read; null when name_only, when they were not counted, or
    # for an item no copy's address names, such as a folder, whose copies count on the
    # card alone.
    documents: int | None = None
    # The oldest date of those copies; null when name_only or not counted.
    oldest_at: datetime | None = None
    # The newest date of those copies; null when name_only or not counted.
    newest_at: datetime | None = None
    # current or behind (past the source's content bound), judged when read; null when
    # name_only.
    content_state: str | None = None


class PendingItem(BaseModel):
    # The namespace of the source.
    namespace: str
    # The source's name.
    source: str
    # The channel's item key, channel:<id>.
    item_key: str
    # Its name as the source reads it.
    name: str
    # Whether only admins see it: its source's copies are kept from other readers, or its
    # source reads private channels.
    private: bool = False
    # When it began to wait for its notice; null when that was not recorded.
    pending_since: datetime | None = None
    # Seconds it has waited, judged when read; null when its start was not recorded.
    age_s: int | None = None


class ExampleResult(BaseModel):
    # The example's place in the list the card shows, from 0.
    example: int
    # ok (it found a copy), no_hit (it found none, which flags the card) or unknown (the
    # probe could not run it, which flags nothing).
    outcome: ProbeOutcome
    # Why it is unknown: an error's kind, or `partial` for a search that found nothing while
    # it noted a part it could not read; '' otherwise.
    reason: str = ""


class ProbeView(BaseModel):
    # When the probe ran.
    ran_at: datetime
    # Whether it flags the card: an example found nothing, or `missing_fields` names one.
    failing: bool
    # Each example's outcome, in the card's order.
    examples: list[ExampleResult] = Field(default_factory=list)


class KnowledgeSourceRate(BaseModel):
    """A source's upstream budget as the budget store holds it, shown to namespace admins:
    on `knowledge.source.list` entries, `knowledge.source.inspect` and the catalogue
    card. A connected source's budget is its account connection's: only an admin who owns
    the source reads it, on the list and inspect."""

    # ok, throttled (rate-limit answers in the last 24 hours), paused or unknown (no
    # budget recorded yet).
    state: Literal["ok", "throttled", "paused", "unknown"] = "unknown"
    # Requests a second declared for the source's calls, the lowest over its method
    # classes: an admin's rate_budget, else the upstream's documented rate; null for none.
    declared_rps: float | None = None
    # Requests a second learned from the upstream's rate-limit answers, the lowest over
    # its method classes; null for none.
    learned_rps: float | None = None
    # Requests a second the budget lets out now: the declared or learned limit, else the
    # upstream's stated one, else upstream_budget_unknown_rps.
    rate_rps: float | None = None
    # When the budget lets the next request out, ISO UTC to the second on the store's
    # clock: the same instant on every surface. Empty when not paused.
    paused_until: str = ""
    # Rate-limit answers in the last 24 hours.
    rate_limited_24h: int = Field(default=0, ge=0)


class CostView(BaseModel):
    """A source's spend over the window, from the ledger rows booked to it, shown to
    namespace admins on the catalogue card."""

    # Dollars its embedding calls cost.
    embedding_usd: float = Field(..., ge=0)
    # Dollars its model calls cost: extracting decisions and other records.
    extraction_usd: float = Field(..., ge=0)
    # Whether the spend on its mirrored copies is counted: true for a source shown to every
    # reader of its namespace and to a platform admin, false otherwise.
    includes_mirrors: bool
    # The days summed.
    window_days: int = COST_WINDOW_DAYS


class CatalogCard(BaseModel):
    # source, repository_set or registration.
    type: Literal["source", "repository_set", "registration"] = "source"
    # The source's name, unique in its namespace.
    name: str
    # The namespace that registers the source.
    namespace: str
    # The source's kind, such as slack, gdrive or an MCP worker's source kind.
    kind: str
    # native (Loom's own reader) or worker (an MCP source worker's).
    engine: Literal["native", "worker"]
    # The admin's grade of how far readers may rely on the source: primary,
    # authoritative, corroborating or unrated.
    authority: SourceAuthority = "unrated"
    # What kind of owner the copies have: namespace, person or worker; never who.
    owner: Literal["namespace", "person", "worker"]
    # How current the source's copy is: current, behind, not_syncing, paused or unknown,
    # as a read's coverage names it.
    state: SourceState
    # The admin's description; null when none is set or a refusing lint finding holds now.
    description: Annotated[str | None, CONTENT] = None
    # The admin's tags of the source.
    tags: list[str] = Field(default_factory=list)
    # What a hit's date means: updated.
    date_kind: str = "updated"
    # The source's copies the caller may read; null where none may be counted or they were
    # not counted.
    documents: int | None = None
    # The tag prefixes the source's copies carry, the facets a search filters on, such as
    # created: and author:; [] for a worker source.
    facet_prefixes: list[str] = Field(default_factory=list)
    # How the source is read; null when `fields` leaves `mode` out.
    mode: ModeView | None = None
    # The source's quality tier, from its computed mode; null when `fields` leaves `mode`
    # out or no tier applies.
    quality_tier: QualityTier | None = None
    # Each capability word's state; {} when `fields` leaves it out.
    capabilities: dict[str, WordView] = Field(default_factory=dict)
    # The four clocks; null when `fields` leaves them out or none was computed yet.
    clocks: ClocksView | None = None
    # The source's data sets and their modes; [] when `fields` leaves them out.
    data_sets: list[DataSetView] = Field(default_factory=list)
    # The items the caller may see, described ones first; [] when `include_items` is
    # false or `fields` leaves `items` out. A follow-mode chat source lists the followed
    # channels a description names and leaves the others out; its `summary` line counts
    # every followed channel the caller may see. A request whose `sources` names that
    # source alone lists them all and has no line.
    items: list[CatalogItem] = Field(default_factory=list)
    # The channels waiting for their notice, the longest waiting first: a public one to
    # every reader, a private one to admins only; [] when `fields` leaves `pending_notice`
    # out.
    pending_notice: list[PendingItem] = Field(default_factory=list)
    # Whether some copies may not carry the card's tags yet; null for a mirrored source or
    # when it could not be read.
    tags_pending: bool | None = None
    # Whether the source is archived, from when and what replaces it; null when `fields`
    # leaves `lifecycle` out.
    lifecycle: CardLifecycle | None = None
    # Findings on the stored card, to a namespace admin who asked with `lint`.
    card_lint: list[CardLintFinding] | None = None
    # Questions the source answers, as the card stores them, less one a refusing lint
    # finding holds now; [] when `fields` leaves `probe` out.
    examples: list[CardExample] = Field(default_factory=list)
    # The last run of the examples, each as a plain reader of the namespace; null before
    # the examples shown first ran or when `fields` leaves `probe` out.
    probe: ProbeView | None = None
    # Fields the examples rely on that the source's last complete listing did not
    # provide, which flag the card; [] before a complete listing was read, for a mirrored
    # source, or when `fields` leaves `probe` out.
    missing_fields: list[str] = Field(default_factory=list)
    # The source's upstream budget, to a namespace admin; null for anyone else, for a
    # connected source, when `fields` leaves `rate` out, or when the budget store did not
    # answer.
    rate: KnowledgeSourceRate | None = None
    # The source's spend over the last 30 days, to a namespace admin; null for anyone
    # else, when `fields` leaves `cost_30d` out, or when the ledger did not answer.
    cost_30d: CostView | None = None
    # True on the header of a card an earlier page served (the fields that name it, every
    # other at its default), carrying this page's items or waiting channels of it; left
    # out when false.
    continued: bool = False

    @model_serializer(mode="wrap")
    def _continued_when_set(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out: dict[str, Any] = handler(self)
        if not self.continued:
            out.pop("continued", None)
        return out


class KnowledgeCatalogInput(ReplyChars):
    """Each source's card in the namespaces you read: what it holds, its items, how it is
    read and how current it is, then the repository and pushed document sets. A mirrored
    item shows only to readers its copies admit. A cut answer's `next` reads on."""

    org: str
    # The namespace to read.
    namespace: str
    # More namespaces to read, at most 20; one you cannot read is left out.
    namespaces: list[NamespaceName] = Field(default_factory=list, max_length=CATALOG_NAMESPACES_MAX)
    # Source names to keep, at most 200; [] keeps every source.
    sources: list[FilterName] = Field(default_factory=list, max_length=CATALOG_SOURCES_MAX)
    # Source kinds to keep, such as slack; [] keeps every kind.
    kinds: list[FilterName] = Field(default_factory=list, max_length=CATALOG_KINDS_MAX)
    # Optional card parts to fill; [] fills every part, and a part left out is not read.
    fields: list[CatalogField] = Field(default_factory=list, max_length=len(CATALOG_FIELDS))
    # Whether each card lists its items; true by default.
    include_items: bool = True
    # Namespace admins only: add the stored card's lint findings to each card.
    lint: bool = False
    # The `cursor` of an earlier answer's `next`: reads on after the last entry it served.
    cursor: str | None = Field(default=None, min_length=1, max_length=MAX_CURSOR_CHARS)


class PushedSet(BaseModel):
    # The namespace whose documents carry the tag.
    namespace: str
    # The tag: a set of documents written to the namespace that no source or repository
    # wrote. A writer chose it, so it is content.
    tag: Annotated[str, CONTENT]
    # Its documents every reader of the namespace may read.
    documents: int
    # The newest date of those documents, a document's ingest time standing for the date
    # it does not record.
    newest_at: datetime


class KnowledgeCatalogOutput(Envelope):
    # One card a source, then a registration, in namespace and name order.
    sources: list[CatalogCard] = Field(default_factory=list)
    # One card a repository's document set, in namespace and name order; [] when
    # `sources` names any, `kinds` names kinds but not `repository`, or `fields` leaves
    # `items` out.
    repository_sets: list[CatalogCard] = Field(default_factory=list)
    # Each namespace's largest pushed sets, the most documents first; [] when `sources` or
    # `kinds` names any or `fields` leaves `items` out.
    pushed_sets: list[PushedSet] = Field(default_factory=list)
    # One line a source whose items are not listed one by one, such as
    # "<namespace>/<source>: follows 500 channels".
    summary: list[str] = Field(default_factory=list)
    # The call that reads on when the answer was cut; the same as `cut.next`.
    next: NextCall | None = None
