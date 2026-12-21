"""search.query — one question over memory, profile, knowledge, conversations and
authorized tracker records. A scoped defect report gets a duplicate verdict.

The same fan-out the MCP `loom_search` tool answers with (the op's tool name
is `loom_search`; MCP serves it through a synthetic descriptor that keeps its
hand-written schema and renders a text summary and a lean result). Over HTTP
and the SDKs the op returns the assembled sections as they are.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    StrictBool,
    StrictInt,
    ValidatorFunctionWrapHandler,
    WrapValidator,
    field_validator,
    model_serializer,
    with_config,
)
from typing_extensions import TypedDict

from server.core.content_tag import CONTENT
from server.core.read_envelope import Applied, Coverage, CoverageView, Cut, NextCall
from server.core.tag_sql import BlankFreeTags
from server.knowledge.api.models_discussion import DiscussionHit
from server.knowledge.api.models_docset import (
    EXCLUDE_WIRE_MAX,
    SOURCE_FILTER_WIRE_MAX,
    URI_PREFIXES_MAX,
    DateBasis,
    LiteralPass,
    LiteralText,
    Preference,
    Rewrite,
    SeenRef,
    SourceName,
    WholeIdentifier,
    clean_uri_prefixes,
)
from server.knowledge.domain.documents import SEARCH_TOP_K_WIRE_MAX
from server.knowledge.domain.lifecycle import LifecycleOption
from server.live.domain.model import LegResult
from server.memory.domain.quote_turns import LinkKind
from server.memory.domain.use_guidance import UseGuidance
from server.operations.base import MCP_HIDDEN
from server.operations.reply_shape import ReplyChars

# The corpora `search.query` searches; the live sources are asked for by `live`.
SectionName = Literal["memory", "knowledge", "profile", "conversations", "tracker"]


class SearchInput(ReplyChars):
    """Search every plane of the caller's Loom content in one call.

    Knowledge hits under the similarity floor are counted in
    `coverage.trimmed.below_floor`; send `min_similarity: 0` to serve them.

    `namespace` is the namespace the search addresses (and is authorized
    against); `namespace_scope="all_mine"` also reads the caller's own
    memory-kind namespaces, see
    docs/concepts/identities-and-namespaces.md#reading-several-namespaces. `page` is the
    handle of an earlier answer's `cut.next` or `memory.cut.next`."""

    org: str
    namespace: str
    agent: str = "-"
    # The question, searched in every plane at once. Empty lists documents newest first
    # under `contains` or a filter (`order`).
    query: str
    # Keep only hits whose text holds this exact string, in any case (1-200 characters):
    # an error code, an id, a quoted line. The knowledge section filters by it, and the
    # conversation section lists the past-session turns holding it, newest first; memory,
    # profile, tracker and live sources are skipped (`coverage.legs[].reason`
    # `filtered_out`). Unset or blank = no such filter.
    contains: LiteralText = None
    contains_whole: WholeIdentifier = False
    # all: keep only knowledge chunks whose text or context holds every word of the query;
    # the other sections are skipped. Default any.
    match: Literal["any", "all"] = "any"
    # Keep only documents whose address starts with one of these prefixes (at most 8);
    # the other sections are skipped. Empty = no such filter.
    uri_prefix: list[str] = Field(
        default_factory=list, max_length=URI_PREFIXES_MAX, json_schema_extra=MCP_HIDDEN
    )
    # auto: identifier-shaped words of the query (ids, symbols, file names, quoted text)
    # also run as whole-identifier passes over the documents, and their hits rank first;
    # off: no such passes. Default off.
    literal: LiteralPass = Field(default="off", json_schema_extra=MCP_HIDDEN)
    # Knowledge hits under this similarity are left out and counted in
    # `coverage.trimmed.below_floor`; 0 turns the floor off. A literal match is never left
    # out, nor under `literal: "auto"` a match by words or by key. Unset = the
    # deployment's floor.
    min_similarity: float | None = Field(default=None, ge=0.0, le=1.0, json_schema_extra=MCP_HIDDEN)
    # At most this many hits per section (1 to `search_top_k_max`, 100 by default);
    # conversations cap it at 200, tracker search at 50, duplicate checks at 10.
    top_k: int = Field(default=5, ge=1, le=SEARCH_TOP_K_WIRE_MAX)
    # Tag filter for the memory and knowledge legs, any one of these (every one under
    # `tags_every`); profile, conversations and tracker search ignore it.
    tags: BlankFreeTags = Field(default_factory=list, fail_fast=True)
    # Require every one of `tags` instead of any one, in the memory and knowledge legs;
    # default off.
    tags_every: bool = False
    # Leave out memory rows and documents carrying any one of these tags, as written (at
    # most 64, default none); profile, conversations and tracker search ignore it, and
    # live sources are not searched with it.
    exclude_tags: BlankFreeTags = Field(default_factory=list, max_length=64)
    # The first page's memory rows whose `kind:<name>` tag names one of these come first,
    # around the rows that keep their places (the home fact that leads, rows placed by
    # something other than rank), each group in rank order; empty = rank order.
    kinds_first: list[str] = Field(default_factory=list, max_length=16)
    # Memory, knowledge, profile and conversation scope: `this` reads the addressed
    # namespace (for knowledge, a collection and the collections inside it the caller
    # reads), `all_mine` adds readable memory-kind namespaces; unset is `all_mine`, or
    # `this` with a time field. Tracker search independently reads authorized tracker
    # namespaces.
    namespace_scope: Literal["this", "all_mine"] | None = None
    # ISO time: answer from what was recorded by then.
    known_as_of: datetime | None = None
    # ISO date: answer about what held on that date.
    as_of: datetime | None = None
    # Keep only memory rows and documents dated at or after this time, ISO 8601 with an
    # offset: a row's valid_at (a meeting decision's said time), a document's date by
    # `date`, else the write time. Profile, conversations and tracker ignore it; live
    # sources are not searched with it. Unset = no bound.
    since: AwareDatetime | None = None
    # Keep only memory rows and documents dated at or before this time, by the date `since`
    # compares; one earlier than `since` is refused (DATE_RANGE_EMPTY). Unset = no bound.
    until: AwareDatetime | None = None
    # The date of a document `since` and `until` compare: modified (the source's last
    # change, else the write time) or created (when the document was created at its
    # source; a document with no creation time is left out and counted in
    # `coverage.trimmed.no_created_at`). Default modified.
    date: DateBasis = "modified"
    # Keep only documents from these sources, by name, their mirrored copies included;
    # memory, profile, conversations and tracker are skipped (`filtered_out`). A name the
    # caller cannot read is refused (`unknown_source`). At most `search_sources_max`
    # names. Empty = every source.
    sources: list[SourceName] = Field(default_factory=list, max_length=SOURCE_FILTER_WIRE_MAX)
    # Keep only documents from sources of these kinds (a source's `kind`); with `sources`,
    # both must hold. At most `search_sources_max` kinds. Empty = every kind.
    kinds: list[SourceName] = Field(default_factory=list, max_length=SOURCE_FILTER_WIRE_MAX)
    # relevance: best first. recent: newest first by last change; the knowledge section
    # reads by words in date order with no reranker and pages past `top_k` by its
    # `cut.next`, conversations list newest first, and memory, profile and tracker are
    # skipped (`order_recent`). Unset: relevance when the query holds a word; with none,
    # recent when `contains` or a filter (`sources`, `kinds`, `uri_prefix`, `tags`,
    # `since`, `until`) is sent, else refused (ORDER_RECENT_NEEDS_A_WORD).
    order: Literal["relevance", "recent"] | None = None
    # Named `memory.search` preset for the memory leg (`fast`, `balanced`, `quality`, ...);
    # empty = the server's defaults.
    recipe: Literal["", "fast", "balanced", "quality", "verbatim", "code", "temporal", "graph"] = ""
    # What each memory hit carries: `excerpt` (the first 200 characters; a decision or a
    # constraint as stored), `full` (the stored clip; a `kind:summary` row its head, `next`
    # reads the rest), `none` (keys and scores only) or `unit` (whole values within a budget).
    bodies: Literal["full", "excerpt", "none", "unit"] = "excerpt"
    # Every section unwithheld, and the ranking terms of each memory hit.
    explain: bool = False
    # Search the asker's connected sources without storing their results; off by default.
    # Not run with tags, `exclude_tags`, `since`, `until`, `reviewed_only` or a page.
    live: StrictBool = False
    # Milliseconds the live sources may take, default `knowledge_live_search_timeout_s`,
    # clamped to `knowledge_live_search_timeout_max_s` and named in `applied` when clamped.
    live_deadline_ms: StrictInt | None = Field(default=None, ge=1, le=600_000)
    # Keep only memory rows that a person other than their writer attested at their current
    # content. Only the memory section answers; `knowledge`, `profile` and `conversations`
    # answer `{"results": [], "skipped": "reviewed_only"}`, and the tracker section and live
    # sources are not run. Send it on every page call. Not combinable with `bodies: "unit"`
    # or a time field.
    reviewed_only: bool = False
    include_scoped: bool = Field(
        default=False,
        description=(
            "True also returns memories kept for one session, branch or person, each "
            "labelled; pass true when the user refers to this task, session or branch; "
            "default false leaves them out."
        ),
    )
    # A page handle from an earlier answer, to read the hits it left out: the `page` of a
    # cut reply's `cut.next`, or of the memory section's `cut.next`, which reads the memory
    # leg's next page, or of the knowledge section's `cut.next`, which reads the next
    # documents of a search ordered by date. A cut reply's page runs no search: each hit
    # is read again under the caller's current access, in its first place, and one that
    # changed or that the caller may no longer read is counted in
    # `coverage.withheld.changed_since_page`; a page of a search ordered by date then reads
    # the documents after the last one listed. One unknown,
    # expired (after `search_page_ttl_s`) or parked for another caller answers no hits with
    # `abstain_code: "page_expired"`: run the search again. Empty = the first page.
    page: str = Field(default="", max_length=120)
    # List every cited turn of a meeting or chat knowledge hit, up to 20; default false.
    include_turns: bool = False
    # The corpora to search, each named once; unset searches every one. A corpus left
    # out is not searched, its section answers `{"results": [], "skipped": "sections"}`
    # and coverage does not list it.
    sections: list[SectionName] | None = Field(default=None, min_length=1, max_length=8)
    # How much the coverage block lists: `summary` keeps it within 1,000 characters,
    # `full` lists every leg, source and namespace; default `summary`.
    coverage: CoverageView = "summary"
    # How knowledge hits of archived sources and namespaces rank, as on knowledge.search:
    # `include` (the default) keeps their rank, `down_rank` multiplies their score by the
    # namespace's factor, `exclude_archived` leaves them out and counts them in coverage.
    lifecycle: LifecycleOption = Field(default="include", json_schema_extra=MCP_HIDDEN)
    # Refs not to serve again, such as those of an earlier answer: a document hit's or a
    # conversation turn's `ref`, or a memory key. A knowledge hit one of whose
    # `alternates` is excluded is left out too. At most `search_exclude_max`. Empty = none.
    exclude: list[SeenRef] = Field(
        default_factory=list,
        max_length=EXCLUDE_WIRE_MAX,
        fail_fast=True,
        json_schema_extra=MCP_HIDDEN,
    )
    # Fold copies of one passage (the same text, the same link at its source at the same
    # chunk, or a document another hit's document replaces) into one knowledge hit that
    # lists the others in `alternates`; default true.
    dedupe: bool = Field(default=True, json_schema_extra=MCP_HIDDEN)
    # Keep at most one knowledge hit per document, its best-ranked passage, which counts
    # the others in `siblings_folded`; default false.
    collapse_documents: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # Bounded ranking preferences of the knowledge hits ranked by relevance: recent (a newer
    # passage ranks higher, by a decay on its age; never a filter), current (a passage of a
    # document neither replaced nor archived), authoritative (a passage of a source graded
    # primary or authoritative). Not applied to an order by date. Empty = none.
    prefer: list[Preference] = Field(
        default_factory=list, max_length=3, json_schema_extra=MCP_HIDDEN
    )
    # on: also rank knowledge hits by a model's hypothetical answer to the query, when the
    # deployment allows it (`search_rewrite_enabled`); served off otherwise, and named in
    # `applied`. Default off.
    rewrite: Rewrite = Field(default="off", json_schema_extra=MCP_HIDDEN)

    @field_validator("contains")
    @classmethod
    def _blank_contains_is_none(cls, v: str | None) -> str | None:
        return v if v is None or v.strip() else None

    @field_validator("uri_prefix")
    @classmethod
    def _clean_prefixes(cls, v: list[str]) -> list[str]:
        return clean_uri_prefixes(v)

    @field_validator("sections")
    @classmethod
    def _each_section_once(cls, v: list[SectionName] | None) -> list[SectionName] | None:
        return list(dict.fromkeys(v)) if v is not None else None


class LiveSearchHit(BaseModel):
    """One ephemeral result from the asker's connected source."""

    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, max_length=1024)
    title: str = Field(max_length=1024)
    url: str = Field(min_length=1, max_length=4096)
    provider: Literal["gdrive", "notion", "linear"]
    content: str = Field(default="", max_length=200)
    live: Literal[True] = True


class LiveSearchResults(BaseModel):
    """Connected-source results returned only in this response."""

    model_config = ConfigDict(extra="forbid")

    live: Literal[True] = True
    results: list[LiveSearchHit] = Field(default_factory=list)


def _preserve_section_order(value: Any, handler: ValidatorFunctionWrapHandler) -> dict[str, Any]:
    parsed: dict[str, Any] = handler(value)
    # Match the assembled response's wire order after validating newly typed fields.
    return {key: parsed[key] for key in value if key in parsed}


# The characters of a quoted document's title a search hit serves.
SOURCE_TITLE_CHARS = 200


class DecisionQuoteHit(BaseModel):
    """Where a mined decision's outcome quote was said, without the quoted words."""

    # The quoted document's title: the meeting, thread, ticket or page, cut at
    # SOURCE_TITLE_CHARS characters.
    source_title: Annotated[str, CONTENT] = ""
    # Who said the quoted words, as the transcript or chat labels them; '' when unknown.
    speaker: Annotated[str, CONTENT] = ""
    # When the quoted turn was said, ISO 8601 UTC; null when unknown.
    said_at: datetime | None = None
    # Milliseconds from the start of the turn's recording file to the turn; null for chat.
    offset_start_ms: int | None = None
    # The recording file the turn is in, from 1; 0 for chat and a quote with no turn.
    recording_file: int = 0
    # Where the quote starts, for people: "12:34 into the recording"; '' with no offset.
    offset_text: str = ""
    # Where the quote can be opened: the recording, the transcript or the chat message;
    # '' when none is known.
    link: str = ""
    # What `link` opens: recording, transcript or chat; '' with no link.
    link_kind: LinkKind = ""
    # The read of the quoted document, whole.
    next: NextCall | None = None


@with_config(ConfigDict(extra="allow", json_schema_extra={"additionalProperties": {}}))
class SearchSectionHit(  # type: ignore[call-arg]  # mypy does not read PEP 728 `extra_items`
    TypedDict, total=False, extra_items=Annotated[Any, CONTENT]
):
    """A plane's hit with guidance for the maintained revision it serves. Its other keys
    are the plane's own hit, text included."""

    use_guidance: UseGuidance | None
    # A knowledge hit of a meeting or chat: who said the cited text and when.
    discussion: DiscussionHit | None
    quote: Annotated[
        DecisionQuoteHit | None,
        Field(
            description="Where a mined decision's quote was said; first page only, absent at "
            "another time, for an unreadable document or past the guidance bound; memory.get "
            "reads it."
        ),
    ]


@with_config(ConfigDict(extra="allow", json_schema_extra={"additionalProperties": {}}))
class SearchSection(  # type: ignore[call-arg]  # mypy does not read PEP 728 `extra_items`
    TypedDict, total=False, extra_items=Annotated[Any, CONTENT]
):
    """A sparse plane result including its own fields, hits and leg errors. Its other
    keys are the plane's own answer, which may hold text."""

    results: list[Annotated[SearchSectionHit, WrapValidator(_preserve_section_order)]]
    error: str
    # Where the section's own list stops short: the memory section's `cut.next` reads the
    # memory leg's next page, and under `order: "recent"` the knowledge section's reads
    # the next documents. Absent when the section holds every hit it found.
    cut: Cut


class SearchOutput(BaseModel):
    """The sections, each `{"results": [...], ...}` as its plane's search
    returns it, `{"error": ..., "results": []}` when that leg failed, or
    `{"results": [], "cut_off": "deadline"}` when the search's deadline cut it.
    `tracker` carries similar issues and PRs; a duplicate-check verdict leads for a
    defect report. `coverage` says what each section's leg did, the hits the
    answer-first rules held back and why, and the namespaces the fan-out did not read."""

    # The search models of `memory.results`, in their order. A dumped row has lost the
    # stored version its text came from, which the read receipt records. Private, never
    # on the wire.
    _memory_hits: list[Any] = PrivateAttr(default_factory=list)
    # The live legs of the `live` section, as served: its read receipts. Private, never on
    # the wire.
    _live_legs: tuple[LegResult, ...] = PrivateAttr(default=())
    # On a parked page, the blob it was read from, the index in it of each served hit's
    # ref and of the first ref the page did not read (None at the list's end): where a
    # further cut continues (`parked.park`). Private, never on the wire.
    _parked_page: tuple[str, list[int], int | None] | None = PrivateAttr(default=None)
    # The repository namespace whose documents a code scope added to the knowledge
    # section ("" for none): a cut parks it, and its pages read those documents' refs
    # as that leg searched them (`parked.park`). Private, never on the wire.
    _repo_namespace: str = PrivateAttr(default="")
    # Under `order: "recent"`, where the listing continues (`parked.RecentNote`): a cut
    # parks the hits it left out with it. Private, never on the wire.
    _recent: Any = PrivateAttr(default=None)

    @model_serializer(mode="wrap")
    def _drop_absent_sections(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        for key in ("tracker", "live", "set_changed"):
            if data.get(key) is None:
                data.pop(key, None)
        if not data.get("applied"):
            data.pop("applied", None)
        if data.get("abstain_code") is None:
            data.pop("abstain_code", None)
        return data

    # What the answer covers: each section's leg (searched, partly searched past a
    # namespace limit, cut off by the deadline, unavailable, or skipped by the request),
    # the hits held back behind a leading answer, and one sentence. An answer for another
    # time carries the past-time block instead: only memory of the addressed namespace is
    # searched then. Set on every answer; the null default lets a client of this build
    # decode a previous build's answer, which has a block only for another time.
    coverage: Coverage | None = None
    # Issue/PR matches, less the `duplicate_dropped` rows that a served knowledge hit
    # names, or a scoped defect report's duplicate-check verdict even with no matches;
    # absent for empty general search or an unavailable, failed or timed-out leg. A match
    # is left out when its `url` is the hit's `source_link`; `duplicate_dropped` is absent
    # when none was.
    tracker: Annotated[dict[str, Any] | None, CONTENT] = None
    # Ephemeral connected-source hits; absent unless the optional live leg answered.
    live: LiveSearchResults | None = None
    # Request options served differently from how they were asked, such as a
    # `live_deadline_ms` past its ceiling; absent when every option was served as sent.
    applied: list[Applied] = Field(default_factory=list)
    # `page_expired` when the request's `page` is unknown, expired or parked for another
    # caller, with no hits: run the search again. Absent otherwise.
    abstain_code: str | None = None
    # On a later page of a search ordered by date: true when a document it lists was
    # written, or its scope (namespaces, sources) changed, since the first page was read,
    # so the pages may miss or repeat a document; false when neither. Absent otherwise.
    set_changed: bool | None = None
    # The `memory.search` result plus the scoped repository's decisions, rendered as a
    # reader block, without the hits the calibration flagged below its threshold
    # (unless every hit is flagged).
    memory: Annotated[SearchSection, WrapValidator(_preserve_section_order)] = {}
    # The `knowledge.search` result plus the scoped repository's documents, hits below
    # the knowledge similarity floor (`min_similarity`) dropped and counted in
    # `below_floor_dropped` (absent when none was), a literal match never among them.
    # Its coverage is the answer's `knowledge` leg.
    knowledge: Annotated[SearchSection, WrapValidator(_preserve_section_order)] = {}
    # Profile sections whose label or text matches the query words, then by meaning.
    profile: Annotated[dict[str, Any], CONTENT] = Field(default_factory=dict)
    # The `conversation.search` hits under `results`.
    conversations: Annotated[dict[str, Any], CONTENT] = Field(default_factory=dict)
