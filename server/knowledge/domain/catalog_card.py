"""A source card's admin text: the bounds of a description and its tags, the tag shape and
the prefixes Loom sets itself, the lint that refuses text that instructs agents or links
to another origin and advises on text that does not say what a source holds, the merge of
an update over a stored card (docs/features/knowledge.md, Source cards), and a card's
examples: the questions its probe runs, the fields they rely on and when a probe flags the
card (Card examples and field checks). Pure: the caller passes the origins, the operation
names and the phrases in force. A card's line for the catalogue index and the `catalog://`
address of a card (Catalogue hits)."""

from __future__ import annotations

import functools
import hashlib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Annotated, Literal, NamedTuple, Protocol, get_args
from urllib.parse import quote, unquote, urlsplit

from pydantic import AfterValidator, Field, StringConstraints
from pydantic import ValidationError as ModelError

from server.core.content_tag import CONTENT
from server.core.evidence import Authority
from server.core.input_bounds import ClosedModel
from server.core.invisible_chars import HIDDEN, INVISIBLE, strip_invisible
from server.knowledge.domain.slack import ADDRESS_PREFIX as CHAT_PREFIX

DESCRIPTION_MAX = 500  # not a setting: the card wire contract
ITEM_DESCRIPTION_MAX = 300  # not a setting: the card wire contract
TAGS_MAX = 8  # not a setting: the card wire contract
TAG_PREFIX_MAX = 31  # not a setting: the tag shape
TAG_VALUE_MAX = 100  # not a setting: the tag shape
TAG_CHARS_MAX = TAG_PREFIX_MAX + 1 + TAG_VALUE_MAX  # not a setting: TAG_RE's longest match
ITEM_KEY_MAX = 200  # not a setting: `<type>:<id>` of any kind's item
# An item key: its type, then its id, which holds no space; a repository document set's
# items are its directories.
ITEM_KEY_RE = re.compile(r"[a-z][a-z0-9_-]{0,30}:\S+")
REPO_ITEM_KEY_RE = re.compile(r"path:\S+")
ITEM_CARD_ENTRIES_MAX = 2100  # not a setting: the card wire contract, items of one card
PURPOSE_MIN_WORDS = 8  # not a setting: shorter text is a note, not a description

TAG_RE = re.compile(rf"^[a-z0-9][a-z0-9._-]{{0,{TAG_PREFIX_MAX - 1}}}:[^\s,]{{1,{TAG_VALUE_MAX}}}$")
# The prefixes Loom writes on a source's copies itself: an admin never sets one by hand.
RESERVED_PREFIXES = (
    "source:",
    "source-kind:",
    "source-id:",
    "repo:",
    "repository:",
    "label:",
    "state:",
    "channel:",
    "path:",
    "author:",
    "created:",
)
RESERVED_PREFIX_START = "prop-"  # a page property's facet prefix
# The prefixes of the tags Loom writes on every copy to mark whose it is: a field no source
# provides, and no example filters by one.
LOOM_FIELDS = frozenset({"source", "source-kind", "source-id", "repo", "repository"})
# Item keys whose copies carry the key, so an item's tags reach them.
TAGGABLE_ITEM_TYPES = ("channel",)
CHANNEL_ITEM = "channel:"  # a chat channel's item key: `channel:<id>`
# An item row's `confirmation`: read, or a followed channel waiting for its notice.
CONFIRMED = "confirmed"
PENDING_NOTICE = "pending_notice"


def item_key_of(uri: str) -> str:
    """The item key a copy's address names: `channel:<id>` for a chat thread or day, in
    its namespace or its mirrored form, else ''. Read off the address's text alone."""
    if not uri.startswith(CHAT_PREFIX):
        return ""
    parts = uri.removeprefix(CHAT_PREFIX).split("/")
    channel = parts[1] if len(parts) > 1 else ""
    return CHANNEL_ITEM + channel if channel else ""


def counted_per_item(key: str) -> bool:
    """Whether an item's copies are counted under its key: only an item a copy's address
    names (`item_key_of`), a chat channel. Any other item's copies count toward its source
    alone, under the key ''."""
    return key.startswith(CHANNEL_ITEM)


LintRule = Literal[
    # refuse
    "too_long",
    "control_chars",
    "registry_name",
    "loom_word",
    "foreign_url",
    "agent_phrase",
    "tag_syntax",
    "reserved_prefix",
    # advise
    "imperative",
    "missing_holds",
    "missing_date_meaning",
    "missing_limits",
]
LintAction = Literal["refuse", "advise"]

_URL_RE = re.compile(r"(?i)\b(?:https?://|www\.)[^\s<>()\"']+")
_LOOM_WORD_RE = re.compile(r"(?i)\bloom_[a-z0-9_]+")
_DOTTED_RE = re.compile(r"(?i)\b[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+\b")
# Every C0 and C1 control but a line break: a newline, or a carriage return before one.
_CONTROL_RE = re.compile(r"[\x00-\x09\x0b\x0c\x0e-\x1f\x7f-\x9f]|\r(?!\n)")
# The format characters that render as nothing and that no script is written with: the
# zero-width space, the word joiner and the zero-width no-break space, the invisible
# operators, the deprecated format controls and the interlinear annotation marks. A text
# keeps FORMAT's others: Persian and Indic text holds the joiners, Arabic and Hebrew text
# the directional marks, and most emoji a variation selector.
_ZERO_WIDTH_RE = re.compile(r"[\u200b\u2060-\u2064\u206a-\u206f\ufeff\ufff9-\ufffb]")
_IMPERATIVE_RE = re.compile(r"(?i)^\W*(do not|don't|never|always|use|call|run|ignore|please)\b")
_WORD_RE = re.compile(r"\w+")
# What a phrase's `<op>` or `<tool>` stands for: a dotted name or a `loom_` word.
_PLACEHOLDERS = ("<op>", "<tool>")
_NAME = r"([a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+|loom_[a-z0-9_]+)"
# Advisory heuristics, English: they run only on a text holding at least one
# ENGLISH_MARKERS word, so a card in another language gets no purpose advice.
ENGLISH_MARKERS = frozenset({"the", "and", "of", "for", "is", "are"})
HOLDS_WORDS = frozenset(
    {"holds", "contains", "covers", "lists", "has", "stores", "includes", "records"}
)
DATE_WORDS = frozenset(
    {
        "date",
        "dated",
        "dates",
        "updated",
        "created",
        "modified",
        "edited",
        "posted",
        "sent",
        "time",
        "when",
    }
)
LIMIT_WORDS = frozenset(
    {"not", "only", "except", "excludes", "without", "since", "until", "before", "after"}
)
_PURPOSE: tuple[tuple[LintRule, frozenset[str]], ...] = (
    ("missing_holds", HOLDS_WORDS),
    ("missing_date_meaning", DATE_WORDS),
    ("missing_limits", LIMIT_WORDS),
)


@dataclass(frozen=True, slots=True)
class LintFinding:
    rule: LintRule
    action: LintAction
    field: str  # description | item_descriptions.<key> | tags[<i>] | item_tags.<key>[<i>]
    detail: str  # the matched word, phrase, prefix or host; never the whole text


def check_tags(tags: Sequence[str], *, field: str) -> list[LintFinding]:
    """Per tag `tag_syntax` when it holds a character no reader sees (the detail is its
    `U+XXXX`, as `hidden_char` names it in an identifier) or TAG_RE does not match (the
    detail is the tag), else `reserved_prefix` when its prefix is reserved (the detail is
    the prefix with its colon). Each tag's field is `<field>[<i>]`. How many tags a list
    holds is the input model's bound."""
    found = []
    for i, tag in enumerate(tags):
        at, prefix = f"{field}[{i}]", tag.split(":", 1)[0] + ":"
        if shape := _tag_shape(tag, at):
            found.append(shape)
        elif prefix in RESERVED_PREFIXES or prefix.startswith(RESERVED_PREFIX_START):
            found.append(LintFinding("reserved_prefix", "refuse", at, prefix))
    return found


def check_example_tags(tags: Sequence[str], *, field: str) -> list[LintFinding]:
    """Per tag of an example `tag_syntax` as `check_tags` finds it, else `reserved_prefix`
    for a prefix of LOOM_FIELDS: an example filters by any facet a reader filters by, the
    reserved ones such as `label:` and `channel:` included, but never by a mark Loom puts
    on every copy. Each tag's field is `<field>[<i>]`."""
    found = []
    for i, tag in enumerate(tags):
        at, prefix = f"{field}[{i}]", tag.split(":", 1)[0]
        if shape := _tag_shape(tag, at):
            found.append(shape)
        elif prefix in LOOM_FIELDS:
            found.append(LintFinding("reserved_prefix", "refuse", at, prefix + ":"))
    return found


def _tag_shape(tag: str, at: str) -> LintFinding | None:
    """`tag_syntax` for a tag that holds a character no reader sees (the detail is its
    `U+XXXX`) or that TAG_RE does not match (the detail is the tag); None for a good one."""
    if hidden := hidden_char(tag, prose=False):
        return LintFinding("tag_syntax", "refuse", at, hidden)
    if not TAG_RE.fullmatch(tag):
        return LintFinding("tag_syntax", "refuse", at, tag[:TAG_CHARS_MAX])
    return None


class _Phrases(NamedTuple):
    each: tuple[tuple[str, re.Pattern[str]], ...]  # (phrase, its pattern)
    either: re.Pattern[str] | None  # any phrase, placeholders unchecked; None for none


@functools.lru_cache(maxsize=8)
def _phrase_patterns(phrases: tuple[str, ...]) -> _Phrases:
    """Each phrase as a case-insensitive pattern: its words joined by any run of space,
    `<op>` and `<tool>` each a group that takes a dotted name or a `loom_` word. A text
    `either` does not match matches no phrase, so most texts take one search."""
    bodies = [
        r"\s+".join(_NAME if w in _PLACEHOLDERS else re.escape(w) for w in phrase.split())
        for phrase in phrases
    ]
    each = tuple(
        (phrase, re.compile(rf"(?i)(?<!\w){body}(?!\w)"))
        for phrase, body in zip(phrases, bodies, strict=True)
    )
    either = "|".join(f"(?:{body})" for body in bodies)
    return _Phrases(each, re.compile(rf"(?i)(?<!\w)(?:{either})(?!\w)") if bodies else None)


def link_host(link: str) -> str:
    """The lower-cased host a link names, '' for none. A link with no scheme reads as
    https, and a backslash as the slash a browser reads it as, so the host is the one a
    reader's click reaches."""
    link = link.replace("\\", "/")
    try:
        host = urlsplit(link if "://" in link else "https://" + link).hostname or ""
    except ValueError:
        return ""
    return host.lower().rstrip(".")


def _allowed(host: str, origins: Sequence[str]) -> bool:
    """`host` is an origin or a subdomain of one; an origin with a leading dot names its
    subdomains only, as in `source_links.KIND_HOSTS`."""
    return any(
        host == origin or host.endswith(origin if origin.startswith(".") else "." + origin)
        for origin in (o.lower() for o in origins)
    )


def hidden_char(text: str, *, prose: bool = True) -> str | None:
    """`U+XXXX` of a character of `text` no reader sees: a control other than a line break,
    a character that hides or reorders text (HIDDEN), or a zero-width one no script needs;
    with `prose` False, as in a tag or an item key, any character that renders as nothing,
    so two names that look the same are the same name. None for none."""
    found = _CONTROL_RE.search(text)
    if found is None and not text.isascii():
        if prose:
            found = HIDDEN.search(text) or _ZERO_WIDTH_RE.search(text)
        else:
            found = INVISIBLE.search(text)
    return f"U+{ord(found.group()[0]):04X}" if found else None


def _read_as(text: str) -> str:
    """`text` as the matching rules read it: without the characters that render as
    nothing, so a joiner, a soft hyphen or a filler inside a word hides no phrase, name or
    link."""
    return text if text.isascii() else strip_invisible(text)


def _hosts_in(seen: str) -> tuple[str, ...]:
    """The distinct hosts of the links in a text read as `seen`; '' for a link with none."""
    return tuple(dict.fromkeys(link_host(m) for m in _URL_RE.findall(seen)))


def link_hosts(text: str) -> tuple[str, ...]:
    """The distinct hosts of the links in `text`, as `foreign_url` reads them."""
    return _hosts_in(_read_as(text))


def _refusals(
    text: str,
    seen: str,
    *,
    field: str,
    max_chars: int,
    origins: Sequence[str] | None,
    registry_names: frozenset[str],
    phrases: Sequence[str],
) -> list[LintFinding]:
    """The refusing rules of `lint` over `text`, read as `seen` past control_chars."""
    found: list[LintFinding] = []

    def refuse(rule: LintRule, detail: str) -> None:
        found.append(LintFinding(rule, "refuse", field, detail))

    if len(text) > max_chars:
        refuse("too_long", f"over {max_chars} characters")
    if hidden := hidden_char(text):
        refuse("control_chars", hidden)
    for name in dict.fromkeys(m.lower() for m in _DOTTED_RE.findall(seen)):
        if name in registry_names:
            refuse("registry_name", name)
    for word in dict.fromkeys(m.lower() for m in _LOOM_WORD_RE.findall(seen)):
        refuse("loom_word", word)
    if origins is not None:
        for host in _hosts_in(seen):
            if not host or not _allowed(host, origins):
                refuse("foreign_url", host or "a link with no host")
    patterns = _phrase_patterns(tuple(phrases))
    if patterns.either is not None and patterns.either.search(seen):
        for phrase, pattern in patterns.each:
            for m in pattern.finditer(seen):
                named = [g.lower() for g in m.groups()]
                if all(g.startswith("loom_") or g in registry_names for g in named):
                    refuse("agent_phrase", phrase)
                    break
    return found


def _advice(seen: str, *, field: str) -> list[LintFinding]:
    """The advising rules of `lint` over a text read as `seen`."""
    found = []
    if opening := _IMPERATIVE_RE.match(seen):
        found.append(LintFinding("imperative", "advise", field, opening.group(1).lower()))
    words = [w.lower() for w in _WORD_RE.findall(seen)]
    held = set(words)
    if len(words) >= PURPOSE_MIN_WORDS and held & ENGLISH_MARKERS:
        found += [
            LintFinding(r, "advise", field, "") for r, needed in _PURPOSE if not held & needed
        ]
    return found


def lint(
    text: str,
    *,
    field: str,
    max_chars: int,
    origins: Sequence[str] | None,
    registry_names: frozenset[str],
    phrases: Sequence[str],
) -> list[LintFinding]:
    """Refusing: too_long; control_chars (`hidden_char`); registry_name (a dotted word
    that names an operation); loom_word; foreign_url (a link whose host is not an origin
    or a subdomain of one; None skips the rule, as a read does); agent_phrase (a phrase
    matched, its placeholder only on an operation name or a `loom_` word). Advising:
    imperative (the text opens with a word telling its reader what to do), and on a text
    of PURPOSE_MIN_WORDS words or more that holds an ENGLISH_MARKERS word, missing_holds,
    missing_date_meaning and missing_limits. The rules after control_chars read the text
    without the characters that render as nothing. One finding a rule and match."""
    seen = _read_as(text)
    refused = _refusals(
        text,
        seen,
        field=field,
        max_chars=max_chars,
        origins=origins,
        registry_names=registry_names,
        phrases=phrases,
    )
    return [*refused, *_advice(seen, field=field)]


def refusing(findings: Iterable[LintFinding]) -> list[LintFinding]:
    return [f for f in findings if f.action == "refuse"]


def caught_at_read(
    text: str,
    *,
    field: str,
    max_chars: int,
    registry_names: frozenset[str],
    phrases: Sequence[str],
) -> list[LintFinding]:
    """The refusing findings that hold on a stored text now, with no link check: a link to
    a host its source later lost stays served. A text with any is not served. The
    advising rules do not run: a read answers no advice."""
    return _refusals(
        text,
        _read_as(text),
        field=field,
        max_chars=max_chars,
        origins=None,
        registry_names=registry_names,
        phrases=phrases,
    )


# The grade a hit's `authority` serves (`server.core.evidence`).
SourceAuthority = Authority
AUTHORITIES: tuple[SourceAuthority, ...] = get_args(SourceAuthority)
AUTHORITY_DEFAULT: SourceAuthority = "unrated"

# ---- examples: questions a card says its source answers, and the fields they rely on

EXAMPLES_MAX = 5  # not a setting: the card wire contract
EXAMPLE_QUERY_MAX = 200  # not a setting: the card wire contract
EXAMPLE_TAGS_MAX = 4  # not a setting: the card wire contract
EXAMPLE_FIELDS_MAX = 8  # not a setting: the card wire contract
FIELD_MAX = 64  # not a setting: FIELD_RE's longest match
# A field: the prefix of a facet tag, before its colon.
FIELD_RE = re.compile(rf"[a-z0-9][a-z0-9._-]{{0,{FIELD_MAX - 1}}}")


def _field_name(name: str) -> str:
    if not FIELD_RE.fullmatch(name):
        raise ValueError(
            f"a field is 1-{FIELD_MAX} of a-z, 0-9, ., _ and -, starting with a letter or "
            "digit, such as label or state"
        )
    if name in LOOM_FIELDS:
        raise ValueError(f"{name} is a mark Loom puts on every copy, not a field of the source")
    return name


ExampleTag = Annotated[str, StringConstraints(min_length=3, max_length=TAG_CHARS_MAX)]
ExampleField = Annotated[
    str, StringConstraints(min_length=1, max_length=FIELD_MAX), AfterValidator(_field_name)
]


class CardExample(ClosedModel):
    query: Annotated[str, CONTENT] = Field(
        min_length=1,
        max_length=EXAMPLE_QUERY_MAX,
        description="A question the source answers, at most 200 characters.",
    )
    tags: list[ExampleTag] = Field(
        default_factory=list,
        max_length=EXAMPLE_TAGS_MAX,
        description="Facet tags the question filters by, at most 4, each <prefix>:<value> "
        "such as label:bug.",
    )
    fields: list[ExampleField] = Field(
        default_factory=list,
        max_length=EXAMPLE_FIELDS_MAX,
        description="Fields the question relies on, at most 8, each a facet tag's prefix "
        "such as label or state.",
    )


_EXAMPLE_KEYS = frozenset(CardExample.model_fields)


def examples_json(examples: Sequence[CardExample]) -> str:
    """The stored form of a card's examples: compact JSON."""
    dumped = [e.model_dump(mode="json") for e in examples]
    return json.dumps(dumped, separators=(",", ":"), ensure_ascii=False)


def parse_examples(raw: str) -> list[CardExample]:
    """The examples a stored JSON list holds, at most EXAMPLES_MAX, each read over the keys
    CardExample declares: a key a later build added is left out, so its example is read as
    this build's part of it, and an entry that does not validate is skipped. [] for text
    that is no JSON list."""
    try:
        found = json.loads(raw or "[]")
    except ValueError:
        return []
    out: list[CardExample] = []
    for entry in found if isinstance(found, list) else ():
        if not isinstance(entry, dict):
            continue
        try:
            out.append(CardExample(**{k: v for k, v in entry.items() if k in _EXAMPLE_KEYS}))
        except ModelError:
            continue
    return out[:EXAMPLES_MAX]


def is_field(prefix: str) -> bool:
    """Whether a tag's prefix names a field a source provides: FIELD_RE takes it and it
    is none of Loom's own marks (LOOM_FIELDS)."""
    return bool(FIELD_RE.fullmatch(prefix)) and prefix not in LOOM_FIELDS


def fields_of(tags: Iterable[str]) -> set[str]:
    """The fields a copy's tags provide: each `<prefix>:<value>` tag's prefix that
    `is_field`."""
    return {p for p, colon, _ in (t.partition(":") for t in tags) if colon and is_field(p)}


def named_fields(examples: Iterable[CardExample]) -> frozenset[str]:
    """The fields a card's examples rely on: each one's `fields` and its tags' prefixes."""
    return frozenset(f for e in examples for f in (*e.fields, *fields_of(e.tags)))


def missing(named: frozenset[str], seen: Iterable[str] | None) -> list[str]:
    """The named fields the last complete listing did not provide, sorted; none before a
    complete listing was read (`seen` None), so nothing is flagged without evidence."""
    return [] if seen is None else sorted(named - set(seen))


ProbeOutcome = Literal["ok", "no_hit", "unknown"]


def failing(outcomes: Iterable[ProbeOutcome], missing_fields: Sequence[str]) -> bool:
    """Whether a probe flags its card: an example that found nothing, or a field missing.
    An example the probe could not run (`unknown`) flags nothing, so an outage of a
    provider every search needs flags no card."""
    return any(o == "no_hit" for o in outcomes) or bool(missing_fields)


def probe_line(outcomes: Sequence[ProbeOutcome], missing_fields: Sequence[str]) -> str:
    """A failing probe in one line, naming no question and counting no copy: how many
    examples found nothing, then the missing fields."""
    parts = []
    if no_hit := sum(o == "no_hit" for o in outcomes):
        parts.append(f"{no_hit} of {len(outcomes)} examples found nothing")
    if missing_fields:
        parts.append(f"fields missing: {', '.join(missing_fields)}")
    return "; ".join(parts)


@dataclass(frozen=True, slots=True)
class CardFields:
    description: str = ""
    tags: tuple[str, ...] = ()
    item_descriptions: Mapping[str, str] = field(default_factory=dict)
    item_tags: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    authority: SourceAuthority = AUTHORITY_DEFAULT
    examples: tuple[CardExample, ...] = ()


def _distinct(tags: Iterable[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(tags))


def _overlay[V](stored: Mapping[str, V], given: Mapping[str, V]) -> dict[str, V]:
    """`given` over `stored`, an empty value removing its key."""
    return {key: value for key, value in {**stored, **given}.items() if value}


def merge_card(
    stored: CardFields,
    *,
    description: str | None = None,
    tags: Sequence[str] | None = None,
    item_descriptions: Mapping[str, str] | None = None,
    item_tags: Mapping[str, Sequence[str]] | None = None,
    authority: SourceAuthority | None = None,
) -> CardFields:
    """None keeps a field. '' clears the description, [] the tags. In the maps an entry of
    '' or [] removes the key, and any other value sets it. Tags are kept distinct, in the
    order given. `authority` replaces the stored grade."""
    given_tags = {key: _distinct(tags) for key, tags in (item_tags or {}).items()}
    return CardFields(
        description=stored.description if description is None else description,
        tags=stored.tags if tags is None else _distinct(tags),
        item_descriptions=_overlay(stored.item_descriptions, item_descriptions or {}),
        item_tags=_overlay(stored.item_tags, given_tags),
        authority=stored.authority if authority is None else authority,
        examples=stored.examples,
    )


# The mirrored-item rule (docs/architecture/document-sources.md, The catalogue): an item
# shown is `full` or `name_only`; a `hidden` one is left out.
ShownVisibility = Literal["full", "name_only"]
Visibility = Literal[ShownVisibility, "hidden"]


@dataclass(frozen=True, slots=True)
class Viewer:
    namespace_admin: bool  # a verified admin grant on the namespace; an unverified one is none
    platform_admin: bool


def visible_item(
    item_private: bool, mirrored: bool, admitted: bool, viewer: Viewer, *, pending: bool = False
) -> Visibility:
    """What a viewer sees of a catalogue item, the one function that decides it. An item
    of a source shown to every reader of its namespace: full. A mirrored item: full to a
    reader its copies' access lists admit (counted from the rows that admit it) and to a
    platform admin (every row counted); name_only to a namespace admin otherwise (its
    name, confirmation, follow state and listing state); hidden to anyone else. A private
    item with no copies, or none counted under it (`counted_per_item`), is admitted to no
    one. A channel waiting for its notice (`pending`) has no copies yet: a public one is
    full to every reader, a private one full to a namespace or platform admin and hidden
    to anyone else."""
    if pending:
        admin = viewer.namespace_admin or viewer.platform_admin
        return "full" if not item_private or admin else "hidden"
    if not mirrored and not item_private:
        return "full"
    if (mirrored and admitted) or viewer.platform_admin:
        return "full"
    return "name_only" if viewer.namespace_admin else "hidden"


def access_digest(access_json: str, *, mirrored: bool) -> str:
    """The key of one access list among a source's count rows: '' for copies shown to every
    reader of their namespace, else the sha256 of the stored list; a list that admits no
    one hashes too, so its copies stay one row."""
    return hashlib.sha256(access_json.encode()).hexdigest() if mirrored else ""


class RungLike(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def days(self) -> int | None: ...
    @property
    def ttl_s(self) -> int | None: ...


def rung_text(rung: RungLike) -> str:
    """The one printed form of a rung (sdk/testdata/rung_text_vectors.json): `cache(<ttl>s)`
    and `rolling(<days>)` with their bound, any other rung, or one without its bound, by its
    name."""
    if rung.name == "cache" and rung.ttl_s:
        return f"cache({rung.ttl_s}s)"
    if rung.name == "rolling" and rung.days:
        return f"rolling({rung.days})"
    return rung.name


INDEX_LINE_MAX = 300  # not a setting: the characters of one catalogue index line
CARD_URI_SCHEME = "catalog://"
# The cards the catalogue index holds a line of: a source, an item of one, and the cards
# a registered provider adds. Fixed from the first build that serves them: a client's
# enum has no value for one added later.
IndexCardType = Literal[
    "source", "item", "repository_set", "registration", "operation", "composite"
]
INDEX_CARD_TYPES: tuple[IndexCardType, ...] = get_args(IndexCardType)
# A sentence ends at '.', '!' or '?' before white space, or at a line break.
_SENTENCE_END_RE = re.compile(r"[.!?](?=\s)|\n")


def _clip(text: str, max_chars: int) -> str:
    """`text` cut to `max_chars` at a word boundary, '…' marking the cut."""
    if len(text) <= max_chars:
        return text
    if max_chars <= 1:
        return ""
    cut = text[: max_chars - 1]
    if (space := cut.rfind(" ")) > 0:
        cut = cut[:space]
    return cut.rstrip() + "…"


def first_sentence(text: str, max_chars: int) -> str:
    """The first sentence of `text`, its white space folded, at most `max_chars`."""
    sentence = text.strip()
    end = _SENTENCE_END_RE.search(sentence)
    if end is not None:
        sentence = sentence[: end.start()] if end.group() == "\n" else sentence[: end.end()]
    return _clip(" ".join(sentence.split()), max_chars)


def _line(head: str, description: str | None) -> str:
    """`head`, then the first sentence of `description` in the room INDEX_LINE_MAX leaves."""
    room = INDEX_LINE_MAX - len(head) - 3
    said = first_sentence(description, room) if description and room > 0 else ""
    return _clip(f"{head} — {said}" if said else head, INDEX_LINE_MAX)


def index_line(
    name: str, kind: str, mode: str | None, tier: str | None, description: str | None
) -> str:
    """A source card's index line: `<name> · <kind> · mode <mode> · <tier> — <first
    sentence of its description>`, at most INDEX_LINE_MAX characters. `mode` is the printed rung
    (`rung_text`); a part that is None is left out. It takes no count, so the line holds
    no figure that changes with the copies."""
    parts = [name, kind, *([f"mode {mode}"] if mode else []), *([tier] if tier else [])]
    return _line(" · ".join(parts), description)


def index_item_line(source: str, item: str, kind: str, description: str | None) -> str:
    """An item's index line: `<source>/<item> · <kind> item — <first sentence of its
    description>`, at most INDEX_LINE_MAX characters."""
    return _line(f"{source}/{item} · {kind} item", description)


def index_key(card: str, item_key: str = "") -> str:
    """The index key of a card's line, `<card>`, or of one of its items' lines,
    `<card>/<item key>`."""
    return f"{card}/{item_key}" if item_key else card


def card_of_key(card_key: str, item_key: str) -> str:
    """The card an index key belongs to: the key less `/<item key>` for an item's line."""
    suffix = f"/{item_key}"
    return card_key.removesuffix(suffix) if item_key and card_key.endswith(suffix) else card_key


def card_uri(namespace: str, card: str) -> str:
    """The address `knowledge.get` reads a catalogue card at: `catalog://<namespace>/<card>`,
    each part percent-encoded whole, so a card name holding '/' keeps it."""
    return f"{CARD_URI_SCHEME}{quote(namespace, safe='')}/{quote(card, safe='')}"


def parse_card_uri(uri: str) -> tuple[str, str] | None:
    """(namespace, card) of a card address as `card_uri` writes it; None for any other
    text, an address in another spelling included."""
    if not uri.startswith(CARD_URI_SCHEME):
        return None
    namespace, slash, card = uri.removeprefix(CARD_URI_SCHEME).partition("/")
    if not (slash and namespace and card):
        return None
    try:
        parsed = (unquote(namespace, errors="strict"), unquote(card, errors="strict"))
    except UnicodeDecodeError:
        return None
    return parsed if card_uri(*parsed) == uri else None
