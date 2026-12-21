"""Which turns of a meeting or chat are one person's, and the facts a speaker preview
answers about them. Pure: no I/O.

The clear form (a preview's identifiers) and the hashed form (stored keys) run through
one matcher, so the preview and every later reader agree on what matched. A name matches
only where the participant list ties it to no other person's email (R-G11): two people of
one name are never merged by name.
"""

from __future__ import annotations

import difflib
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, Protocol

from server.core.hashing import sha256_text, sha256_value
from server.core.principals import UNMAPPED, USER
from server.erasure.domain.person_hash import (
    HashedNeedles,
    Needles,
    key_prefix,
    local_part_tokens,
    name_tokens,
    normalize_identifier,
    normalize_name,
    person_hash,
    text_names_person,
)
from server.erasure.domain.scopes import SpeakerScope, hashed_identifiers
from server.knowledge.domain.discussion import (
    SLACK_ITEM_TYPES,
    Participant,
    Turn,
    TurnMap,
    speaker_key,
)
from server.memory.domain import refusals

QUOTE_RUN = refusals.ANCHOR  # consecutive words that make a decision a quote
SAMPLE_CHARS = 120  # not a setting: a suggestion's sample turn
MAX_SUGGESTIONS = 20  # not a setting: per namespace
SIMILAR_RATIO = 0.85  # not a setting: difflib ratio of a similar spelling
_MIN_SIMILAR_CHARS = 5  # not a setting: a shorter name is never "similar"
_TURN_HASH_VERSION = "loom-turn:v1"
# What a match names the person by, strongest first, before a name alone: an email, an
# upstream id, a chat member id.
STRONG_BASES = ("email", "uid", "slack_id")
# The chat source kind: a preview takes its member ids as chat member ids, not upstream ids.
CHAT_KIND = "slack"
# The kind of the logins a repository's change history names its authors by: a keep-out
# entry holds each as the upstream id `uid:github:<login>`.
CODE_HOST_KIND = "github"
# The kinds an upstream id given to a preview may be of: the code host's logins. A chat
# member id is given as a chat member id.
UPSTREAM_KINDS = (CODE_HOST_KIND,)
# How one of the person's upstream ids was found: beside the person's email on a stored
# item, by a chat workspace's member lookup of the email, or given in the request.
Step = Literal["email", "slack_id", "supplied"]
# What the person is to a listed document: a speaker of a meeting or chat, the author of a
# written item's body, a commenter on it, or a participant with no turn of their own.
DocRole = Literal["authored", "commented", "spoke", "participant"]


@dataclass(frozen=True, slots=True)
class MatchedId:
    """One of the person's upstream ids in one source kind, and the step that found it."""

    kind: str
    id: str  # as the stored items write it: a login, a member id, an account id
    step: Step


def resolve(
    emails: Iterable[str],
    looked_up: Mapping[str, Collection[str]],
    supplied: Iterable[str],
    stored: Mapping[str, Collection[str]],
) -> dict[str, MatchedId]:
    """The person's chat member ids, keyed by id, each with the step that found it: every
    id a chat map stores beside one of `emails` (`stored`, step `email`), every id a chat
    workspace's lookup answered for one of them (`looked_up`, step `slack_id`), an id both
    found keeping `email`, then each id given (`supplied`), which keeps `supplied` even
    where an email also resolved it. An email's stored id never hides the lookup's others:
    an account made again, or one of another workspace, is the person's too. `stored` and
    `looked_up` are keyed by lower-cased email."""
    wanted = sorted({e.strip().lower() for e in emails})
    steps: tuple[tuple[Mapping[str, Collection[str]], Step], ...] = (
        (stored, "email"),
        (looked_up, "slack_id"),
    )
    found: dict[str, MatchedId] = {}
    for by_email, step in steps:
        for email in wanted:
            for ident in sorted(by_email.get(email, ())):
                found.setdefault(ident, MatchedId(CHAT_KIND, ident, step))
    for ident in supplied:
        found[ident] = MatchedId(CHAT_KIND, ident, "supplied")
    return found


class PersonKeys(Protocol):
    """One person's keys, clear or hashed."""

    def has_email(self, email: str) -> bool: ...

    def has_slack(self, slack_id: str) -> bool: ...

    def has_name(self, label: str) -> bool: ...

    def has_uid(self, kind: str, ident: str) -> bool:
        """Whether `ident` is one of the person's upstream ids in source kind `kind`."""
        ...

    def selection_key(self, label: str) -> str:
        """The key a selection names `label` by; '' for a blank label."""
        ...


def _normalized(kind: str, values: Iterable[str]) -> frozenset[str]:
    out = {normalize_identifier(kind, v) for v in values}  # type: ignore[arg-type]
    out.discard("")
    return frozenset(out)


@dataclass(frozen=True, slots=True)
class ClearPerson:
    """A person's identifiers as a request names them, normalized."""

    emails: frozenset[str]
    slack_ids: frozenset[str]
    names: frozenset[str]
    uids: frozenset[str] = frozenset()  # upstream ids, each `<kind>:<id>`

    @classmethod
    def of(
        cls, emails: Iterable[str], slack_ids: Iterable[str], names: Iterable[str]
    ) -> ClearPerson:
        return cls(
            _normalized("email", emails),
            _normalized("slack_id", slack_ids),
            _normalized("name", names),
        )

    def with_slack(self, slack_ids: Iterable[str]) -> ClearPerson:
        """The person with more Slack member ids (found from an email)."""
        return ClearPerson(
            self.emails, self.slack_ids | _normalized("slack_id", slack_ids), self.names, self.uids
        )

    def with_uids(self, uids: Iterable[str]) -> ClearPerson:
        """The person with more upstream ids, each `<kind>:<id>` (a code-host login the
        request gives, as the change histories searched write it)."""
        return ClearPerson(
            self.emails, self.slack_ids, self.names, self.uids | _normalized("uid", uids)
        )

    def has_email(self, email: str) -> bool:
        return normalize_identifier("email", email) in self.emails

    def has_slack(self, slack_id: str) -> bool:
        return normalize_identifier("slack_id", slack_id) in self.slack_ids

    def has_name(self, label: str) -> bool:
        return normalize_name(label) in self.names

    def has_uid(self, kind: str, ident: str) -> bool:
        return normalize_identifier("uid", f"{kind}:{ident}") in self.uids

    def selection_key(self, label: str) -> str:
        return normalize_name(label)

    def speaker_keys(self) -> list[str]:
        """The speaker keys a turn map holds for this person, sorted: what S1 binds."""
        keys = {speaker_key("email", v) for v in self.emails}
        keys |= {speaker_key("slack_id", v) for v in self.slack_ids}
        keys |= {speaker_key("name", v) for v in self.names}
        keys |= {speaker_key("uid", v) for v in self.uids}
        keys.discard("")
        return sorted(keys)


@dataclass(frozen=True, slots=True)
class HashedPerson:
    """A person's identifiers as stored: `person_hash` of each, and the hashes of the
    token sequences a title or a decision is searched for (`title_token_hashes`)."""

    org: str
    emails: frozenset[str]
    slack_ids: frozenset[str]
    names: frozenset[str]
    title_tokens: frozenset[str] = frozenset()
    uids: frozenset[str] = frozenset()  # person_hash of each upstream id, `<kind>:<id>`

    @classmethod
    def of_scope(cls, org: str, scope: SpeakerScope) -> HashedPerson:
        """The person a stored speaker scope names."""
        if not scope.hashed:
            raise ValueError("a speaker scope is hashed before it names a stored person")
        return cls(
            org,
            frozenset(scope.emails),
            frozenset(scope.slack_user_ids),
            frozenset(scope.speaker_names),
            frozenset(scope.title_tokens),
            frozenset(scope.upstream_ids),
        )

    @classmethod
    def of_request(cls, org: str, scope: SpeakerScope) -> HashedPerson:
        """The person a request's scope names, hashed as its stored form will hold them."""
        ids = hashed_identifiers(org, scope)
        return cls(
            org,
            frozenset(ids["emails"]),
            frozenset(ids["slack_user_ids"]),
            frozenset(ids["speaker_names"]),
            uids=frozenset(ids["upstream_ids"]),
        )

    @classmethod
    def of_entry(cls, org: str, row: Mapping[str, object]) -> HashedPerson:
        """The person a `loom.speaker_suppressions` row names."""
        return cls(
            org,
            _hash_set(row.get("email_sha256")),
            _hash_set(row.get("slack_id_sha256")),
            _hash_set(row.get("name_sha256")),
            _hash_set(row.get("title_token_sha256")),
            _hash_set(row.get("uid_sha256", ())),
        )

    @property
    def needles(self) -> HashedNeedles:
        """What a text is searched with for the person's names."""
        return HashedNeedles(self.org, self.title_tokens)

    def has_email(self, email: str) -> bool:
        return _hashed(self.org, "email", email) in self.emails

    def has_slack(self, slack_id: str) -> bool:
        return _hashed(self.org, "slack_id", slack_id) in self.slack_ids

    def has_name(self, label: str) -> bool:
        return _hashed(self.org, "name", label) in self.names

    def has_uid(self, kind: str, ident: str) -> bool:
        return _hashed(self.org, "uid", f"{kind}:{ident}") in self.uids

    def selection_key(self, label: str) -> str:
        return label_hash(self.org, label)


def _hash_set(value: object) -> frozenset[str]:
    if not isinstance(value, (list, tuple)) or not all(isinstance(h, str) for h in value):
        raise ValueError("a stored hash column is a list of strings")
    return frozenset(value)


def _hashed(org: str, kind: str, value: str) -> str:
    """`person_hash`, '' for a blank value (which no stored hash equals)."""
    try:
        return person_hash(org, kind, value)  # type: ignore[arg-type]
    except ValueError:
        return ""


def receipt_spellings(
    person: PersonKeys, values: Iterable[str]
) -> tuple[frozenset[str], frozenset[str]]:
    """(unmapped, addresses): of the values receipts and ledger rows name people by, the
    person's, lower-cased as the erasure predicates bind them. An `unmapped:<id>` value is
    the person's when its id is one of their chat member ids or addresses; another value,
    a `user:` audience entry's included, when it is one of their addresses. An address
    may still be a Loom principal's, which the caller checks."""
    unmapped: set[str] = set()
    addresses: set[str] = set()
    for v in values:
        if v.lower().startswith(USER):
            v = v[len(USER) :]
        if v.lower().startswith(UNMAPPED):
            ident = v[len(UNMAPPED) :]
            if ident and (person.has_slack(ident) or person.has_email(ident)):
                unmapped.add(v.lower())
        elif "@" in v and person.has_email(v):
            addresses.add(v.lower())
    return frozenset(unmapped), frozenset(addresses)


@dataclass(frozen=True, slots=True)
class DocMatch:
    turn_ids: tuple[int, ...]  # matched turns, after the selection narrowed them
    # Matched labels before the selection: turn labels, then the names of matched
    # participants not among them, each in its first spelling.
    labels: tuple[str, ...]
    basis: str  # "email" | "uid" | "slack_id" | "name_only" | ""
    participants: tuple[int, ...]  # participant indexes to remove, after the selection
    turn_hashes: tuple[str, ...]  # turn_sha256 of turn_ids, sorted, distinct


def _basis(found: Collection[str]) -> str:
    for strong in STRONG_BASES:
        if strong in found:
            return strong
    return "name_only" if "name" in found else ""


def _uid_match(person: PersonKeys, p: Participant | None) -> bool:
    """Whether `p`'s upstream id (`Participant.upstream_id`) is one of the person's."""
    return p is not None and bool(p.upstream_id) and person.has_uid(p.store_kind, p.store_id)


def _ties(turn_map: TurnMap) -> dict[str, set[str]]:
    """normalized name -> the emails of every participant of that name."""
    out: dict[str, set[str]] = {}
    for q in turn_map.participants:
        if q.email and (name := normalize_name(q.name)):
            out.setdefault(name, set()).add(q.email)
    return out


def _participant_basis(
    person: PersonKeys, turn_map: TurnMap, ties: Mapping[str, set[str]]
) -> list[str]:
    """Per participant: how it matches the person ('email', 'uid', 'slack_id', 'name') or
    ''."""
    slack = turn_map.slack_keyed()
    out: list[str] = []
    for q in turn_map.participants:
        if q.email and person.has_email(q.email):
            out.append("email")
        elif _uid_match(person, q):
            out.append("uid")
        elif slack and q.store_id and person.has_slack(q.store_id):
            out.append("slack_id")
        elif (
            not q.email
            and person.has_name(q.name)
            and not _foreign(person, ties, normalize_name(q.name))
        ):
            out.append("name")
        else:
            out.append("")
    return out


def _foreign(person: PersonKeys, ties: Mapping[str, set[str]], name: str) -> bool:
    """Whether the list ties `name` to an email that is not the person's."""
    return any(not person.has_email(e) for e in ties.get(name, ()))


def _turn_basis(
    person: PersonKeys, turn_map: TurnMap, turn: Turn, ties: Mapping[str, set[str]]
) -> str:
    parts = turn_map.participants
    p = parts[turn.speaker_ref] if 0 <= turn.speaker_ref < len(parts) else None
    if p is not None and p.email and person.has_email(p.email):
        return "email"
    if _uid_match(person, p):
        return "uid"
    if turn_map.slack_keyed() and p is not None and p.store_id and person.has_slack(p.store_id):
        return "slack_id"
    tied_elsewhere = (p is not None and bool(p.email)) or _foreign(
        person, ties, normalize_name(turn.speaker)
    )
    return "name" if person.has_name(turn.speaker) and not tied_elsewhere else ""


def match_turn_map(
    person: PersonKeys, turn_map: TurnMap, text: str, *, selected: frozenset[str] | None
) -> DocMatch:
    """The person's turns and participants in one document. `selected`: the selection
    keys of the labels to erase, None when the selection does not name the document (every
    matched turn and participant); an empty set removes nothing."""
    ties = _ties(turn_map)
    found: set[str] = set()
    labels: dict[str, str] = {}
    kept: list[Turn] = []
    for turn in turn_map.turns:
        basis = _turn_basis(person, turn_map, turn, ties)
        if not basis:
            continue
        found.add(basis)
        labels.setdefault(normalize_name(turn.speaker), turn.speaker)
        if selected is None or person.selection_key(turn.speaker) in selected:
            kept.append(turn)
    kept_refs = {t.speaker_ref for t in kept}
    removed: list[int] = []
    for i, basis in enumerate(_participant_basis(person, turn_map, ties)):
        if not basis:
            continue
        q = turn_map.participants[i]
        found.add(basis)
        if (key := normalize_name(q.name)) and key not in labels:
            labels[key] = q.name
        if selected is None or person.selection_key(q.name) in selected or i in kept_refs:
            removed.append(i)
    hashes = {turn_sha256(t.speaker, turn_body(text, t)) for t in kept}
    return DocMatch(
        turn_ids=tuple(t.turn_id for t in kept),
        labels=tuple(v for v in labels.values() if v.strip()),
        basis=_basis(found),
        participants=tuple(removed),
        turn_hashes=tuple(sorted(hashes)),
    )


def key_basis(person: PersonKeys, keys: Iterable[str]) -> str:
    """How a map's speaker keys name the person, as S1 and S6 judge it in SQL: "email",
    "uid", "slack_id", "name_only" or ''. The kind is read from the key's prefix."""
    found: set[str] = set()
    for key in keys:
        kind, _, value = key.partition(":")
        if kind == "email" and person.has_email(value):
            found.add("email")
        elif kind == "uid":
            source, _, ident = value.partition(":")
            if person.has_uid(source, ident):
                found.add("uid")
        elif kind == "slack_id" and person.has_slack(value):
            found.add("slack_id")
        elif kind == "name" and person.has_name(value):
            found.add("name")
    return _basis(found)


def role_of(turn_map: TurnMap, turn_ids: Collection[int]) -> DocRole:
    """What the person is to a document: `participant` when no turn of it is theirs (an
    attendee, a mail thread's recipient); else `spoke` in a meeting or a chat conversation,
    and in a written item (an issue, a mail thread, a page) `authored` when its body is
    theirs, else `commented`."""
    if not turn_ids:
        return "participant"
    if turn_map.kind == "meeting" or turn_map.item_type in SLACK_ITEM_TYPES:
        return "spoke"
    return "authored" if _body_turn(turn_map) in turn_ids else "commented"


def _body_turn(turn_map: TurnMap) -> int | None:
    """The turn id of a written item's body: its first turn. An issue's map lists its
    author first and holds no body turn when the body is empty (`issues.compose_issue`):
    its first turn counts only when that author wrote it, so a first comment by someone
    else never makes them its author."""
    if not turn_map.turns:
        return None
    first = turn_map.turns[0]
    if turn_map.item_type == "issue_thread" and first.speaker_ref != 0:
        return None
    return first.turn_id


def upstream_id_of(turn_map: TurnMap, p: Participant) -> str:
    """`p`'s upstream id, `<kind>:<id>`: the one its map's builder keyed, else in a chat
    conversation its store id as a member id of the chat kind; '' when it has none."""
    if p.upstream_id:
        return p.upstream_id
    return f"{CHAT_KIND}:{p.store_id}" if turn_map.slack_keyed() and p.store_id else ""


def labels_by_id(turn_map: TurnMap, turn_ids: Collection[int]) -> dict[str, set[str]]:
    """upstream id -> the speaker labels the turns of `turn_ids` are written under, for
    each turn whose participant has an upstream id (`upstream_id_of`)."""
    wanted, people = set(turn_ids), turn_map.participants
    out: dict[str, set[str]] = {}
    for t in turn_map.turns:
        if t.turn_id in wanted and t.speaker.strip() and 0 <= t.speaker_ref < len(people):
            if ident := upstream_id_of(turn_map, people[t.speaker_ref]):
                out.setdefault(ident, set()).add(t.speaker)
    return out


def edits_unattributed(person: PersonKeys, turn_map: TurnMap) -> bool:
    """Whether one of the person's participants is marked as the last editor of a passage
    another author created: the source attributes the edit to that author, so it is no
    unit of the person's."""
    return any(
        p.edits_unattributed and ((p.email and person.has_email(p.email)) or _uid_match(person, p))
        for p in turn_map.participants
    )


def turn_body(text: str, turn: Turn) -> str:
    """The words of a turn: its paragraph without a leading `<speaker>: `."""
    body = text[turn.char_start : turn.char_end]
    head = f"{turn.speaker}: "
    return body[len(head) :] if turn.speaker and body.startswith(head) else body


def turn_sha256(label: str, body: str) -> str:
    """A turn's hash: its speaker and its words, spacing and case ignored."""
    return sha256_value([_TURN_HASH_VERSION, normalize_name(label), refusals.tokens(body)])


def label_hash(org: str, label: str) -> str:
    """A speaker label's name hash, as a stored selection and a preview record keep it;
    '' for a blank label, which selects nothing."""
    return _hashed(org, "name", label)


def preview_namespace_sha256(
    selection: Mapping[str, Sequence[str]], turns: Mapping[str, Sequence[str]]
) -> str:
    """One namespace's part of `preview_sha256`: per document, the selected labels' name
    hashes (`label_hash`) and the selected turns' hashes. Order free; an empty turn list
    counts as none."""
    return sha256_value(
        {
            "selection": {uri: sorted(set(labels)) for uri, labels in selection.items()},
            "turns": {uri: sorted(set(hashes)) for uri, hashes in turns.items() if hashes},
        }
    )


def preview_sha256(parts: Mapping[str, str]) -> str:
    """The hash an erasure request is checked against: each namespace the preview answered
    with its part (`preview_namespace_sha256`). The preview computes it over its answer,
    the request over the preview record and its narrowing, one namespace at a time."""
    return sha256_value({"v": 2, "namespaces": dict(parts)})


def _windows(words: Sequence[str]) -> Iterable[tuple[str, ...]]:
    return (tuple(words[i : i + QUOTE_RUN]) for i in range(len(words) - QUOTE_RUN + 1))


def quote_runs(bodies: Sequence[str]) -> set[tuple[str, ...]]:
    """Every run of QUOTE_RUN consecutive words of the bodies."""
    runs: set[tuple[str, ...]] = set()
    for body in bodies:
        runs.update(_windows(refusals.tokens(body)))
    return runs


def quote_run_hashes(org: str, runs: Iterable[tuple[str, ...]]) -> frozenset[str]:
    """Keyed hashes, salted by the org as `person_hash` is, of runs of QUOTE_RUN words
    (`quote_runs` of the person's words in one item): what a preview record keeps of
    those words, never the words."""
    prefix = f"{key_prefix(org)}quote_run:"
    return frozenset(sha256_text(prefix + " ".join(run)) for run in runs)


def quotes_person(texts: Sequence[str], runs: Collection[tuple[str, ...]]) -> bool:
    """Whether a text holds one of the person's runs of QUOTE_RUN words."""
    if not runs:
        return False
    return any(w in runs for t in texts for w in _windows(refusals.tokens(t)))


def names_person(texts: Sequence[str], needles: Needles) -> bool:
    """Whether a text names the person (`text_names_person`)."""
    return any(text_names_person(t, needles) is not None for t in texts)


def mention_count(
    turn_map: TurnMap,
    text: str,
    matched: Collection[int],
    needles: Needles,
) -> int:
    """How many turns of other speakers name the person: what an erasure keeps."""
    return sum(
        1
        for t in turn_map.turns
        if t.turn_id not in matched and text_names_person(turn_body(text, t), needles) is not None
    )


def leaked_windows(texts: Sequence[str], removed: Sequence[str], kept: Sequence[str]) -> int:
    """How many runs of QUOTE_RUN words of `texts` (a rewrite's text, title and topic)
    are runs of a `removed` turn's body and of no `kept` body: another speaker's mention
    or quote stays. 0 when no 8-word run of a removed turn survives."""
    runs = quote_runs(removed) - quote_runs(kept)
    if not runs:
        return 0
    return sum(1 for t in texts for w in _windows(refusals.tokens(t)) if w in runs)


# What a confirmation finds of one passage of the person the preview listed (`gone`).
Gone = Literal["kept", "changed", "moved", "already_removed", "erased"]
# The findings that refuse a confirmation `preview_stale`: the person's passage is there
# with other words, or its words moved into another author's turn.
STALE = frozenset({"changed", "moved"})
IDENTITY_CHARS = 16  # not a setting: 64 bits tell one item's passages apart


def passage_identity(turn_map: TurnMap, turn: Turn) -> str:
    """What names a turn across revisions, hashed so a record keeps no address: its link
    (a chat message's, an issue comment's), else a meeting turn's recording file and start
    offset, else its time, else the body of a written item; '' for a turn with none of
    these (a `<label>: ` paragraph map), whose absence reads as a change."""
    if turn.permalink:
        key = f"link:{turn.permalink}"
    elif turn_map.kind == "meeting" and turn.offset_start_ms is not None:
        key = f"at:{turn.recording_file}:{turn.offset_start_ms}"
    elif turn.said_at is not None:
        key = f"said:{turn.said_at.isoformat()}"
    elif turn_map.kind != "meeting" and turn.turn_id == _body_turn(turn_map):
        key = "body"
    else:
        return ""
    return sha256_text(key)[:IDENTITY_CHARS]


@dataclass(frozen=True, slots=True)
class Passage:
    """One passage of the person a preview listed, as its record keeps it."""

    turn_sha256: str
    identity: str  # `passage_identity`; '' when the record holds none
    runs: frozenset[str]  # `quote_run_hashes` of its words; empty under QUOTE_RUN words


@dataclass(frozen=True, slots=True)
class ItemNow:
    """What a confirmation reads of a previewed item's head: the person's turns by
    identity and hash, and the runs other authors' turns hold."""

    mine: Mapping[str, str]  # identity -> turn_sha256, of each turn with an identity
    hashes: frozenset[str]  # turn_sha256 of every turn of the person
    other_runs: frozenset[str]  # `quote_run_hashes` of every other author's turn


@dataclass(frozen=True, slots=True)
class Copies:
    """What the item's retained revisions and its restorable head hold, as run hashes."""

    runs: frozenset[str] = frozenset()
    any: bool = False  # whether any copy holds text at all
    # The read stopped short of every copy: one not read may hold the passage.
    partial: bool = False

    @classmethod
    def of(cls, org: str, texts: Iterable[str], *, partial: bool = False) -> Copies:
        held = [t for t in texts if t.strip()]
        return cls(quote_run_hashes(org, quote_runs(held)), bool(held), partial)


def item_now(org: str, turn_map: TurnMap, text: str, m: DocMatch) -> ItemNow:
    """`ItemNow` of a head, `m` every turn of the person there (`match_turn_map` with no
    selection)."""
    mine_ids = set(m.turn_ids)
    mine: dict[str, str] = {}
    hashes: set[str] = set()
    others: list[str] = []
    for t in turn_map.turns:
        body = turn_body(text, t)
        if t.turn_id not in mine_ids:
            others.append(body)
            continue
        h = turn_sha256(t.speaker, body)
        hashes.add(h)
        if ident := passage_identity(turn_map, t):
            mine[ident] = h
    return ItemNow(mine, frozenset(hashes), quote_run_hashes(org, quote_runs(others)))


def gone(passage: Passage, now: ItemNow | None, copies: Copies) -> Gone:
    """Whether a passage the preview listed is still in its item (`now`, None when the
    item has no head), and when it is not, where its words are: `changed` when the
    person's turn of its identity holds other words (or it has no identity), `moved`
    when another author's turn holds one of its runs, `erased` when a retained revision
    or the restorable head still holds one (a passage too short for a run: when any copy
    holds text) or a copy was not read, else `already_removed`. Decided by the passage's
    identity and its recorded runs, never by a revision number or by who made the
    change."""
    if now is not None:
        if passage.turn_sha256 in now.hashes:
            return "kept"
        if not passage.identity or passage.identity in now.mine:
            return "changed"
        if passage.runs & now.other_runs:
            return "moved"
    held = bool(passage.runs & copies.runs) if passage.runs else copies.any
    return "erased" if held or copies.partial else "already_removed"


def passages_of(doc: Mapping[str, Any], runs: Mapping[str, Any]) -> list[Passage]:
    """The passages of one document's preview record row (`turns`, each `{hash, id}`) with
    its run row's (`runs`, and `by_turn`: a turn hash -> indexes into `runs`). A record an
    earlier build wrote holds no `id` and no `by_turn`: its passages have no identity, so
    an absent one reads as changed."""
    pool = list(runs.get("runs") or ())
    by_turn = runs.get("by_turn") or {}
    out: list[Passage] = []
    for t in doc.get("turns") or ():
        h = str(t["hash"])
        picks = by_turn.get(h) or ()
        out.append(
            Passage(
                h,
                str(t.get("id") or ""),
                frozenset(pool[i] for i in picks if 0 <= i < len(pool)),
            )
        )
    return out


def runs_record(org: str, bodies: Mapping[str, str]) -> dict[str, Any]:
    """A document's run row: `runs`, the keyed hashes of every run of the person's words
    there, and `by_turn`, each turn hash's runs as indexes into `runs`. `bodies`: turn
    hash -> the turn's words."""
    per_turn = {h: quote_run_hashes(org, quote_runs([b])) for h, b in bodies.items()}
    pool = sorted(set().union(*per_turn.values())) if per_turn else []
    index = {r: i for i, r in enumerate(pool)}
    return {
        "runs": pool,
        "by_turn": {h: sorted(index[r] for r in rs) for h, rs in sorted(per_turn.items()) if rs},
    }


REMOVED_KEY_CHARS = 16  # not a setting: 64 bits bound the items; a false match reopens a step


def removed_turn_keys(turn_map: TurnMap, text: str, turn_ids: Collection[int]) -> tuple[str, ...]:
    """The prefix of each removed turn's `turn_sha256`, sorted and distinct: what a
    census looks for in a later head, never the words."""
    wanted = set(turn_ids)
    return tuple(
        sorted(
            {
                turn_sha256(t.speaker, turn_body(text, t))[:REMOVED_KEY_CHARS]
                for t in turn_map.turns
                if t.turn_id in wanted
            }
        )
    )


@dataclass(frozen=True, slots=True)
class SuppressionEntry:
    """One `loom.speaker_suppressions` row, read back."""

    entry_id: str
    erasure_id: str
    reference: str
    person: HashedPerson
    retitle_later: bool
    retitled: frozenset[str]  # address_sha256 of the documents the erasure retitled
    selected: Mapping[str, frozenset[str]]  # address_sha256 -> name hashes: narrowed ones
    kept_titles: frozenset[str]  # address_sha256 of the titles kept
    decision_reach: tuple[str, ...] | None  # ("*",): every namespace; None: not read
    include_naming_decisions: bool | None  # None as decision_reach
    state: str  # active | removed
    # address_sha256 of the synced documents erased whole: a later version at one of them
    # is kept out while its title or text holds one of `forms` (`keep_out.version_held`).
    added: frozenset[str] = frozenset()
    forms: frozenset[str] = frozenset()  # keep_out.form_sha256 of the person's forms
    # address_sha256 of the person's items in a namespace the erasure did not search.
    units: frozenset[str] = frozenset()
    # Applies only at `added` and `units`: written for a namespace the preview did not
    # search, so a turn of the person elsewhere there is stored.
    limited: bool = False

    def reaches(self, namespace: str) -> bool:
        """Whether the erasure purges the decisions of `namespace`."""
        if self.decision_reach is None:
            raise ValueError("an entry read without its decision reach")
        return "*" in self.decision_reach or namespace in self.decision_reach

    def selected_for(self, address_hash: str) -> frozenset[str] | None:
        """The name hashes the admin kept selected in a narrowed document; None when the
        document was not narrowed (every matched turn goes)."""
        return self.selected.get(address_hash)


def resembles(label: str, given: Sequence[tuple[str, ...]]) -> bool:
    """Whether a speaker label may be the person under another spelling: the same first
    word and one name of one word or second words with one first letter ("Ana R." and
    "Ana Ruiz"), the words of an email's local part, or a spelling at least SIMILAR_RATIO
    alike ("Ana Ruíz" and "Ana Ruiz")."""
    words = name_tokens(label)
    if not words:
        return False
    flat = normalize_name(label)
    for g in given:
        if not g:
            continue
        if words == g:
            return True
        if words[0] == g[0] and (len(words) == 1 or len(g) == 1 or words[1][:1] == g[1][:1]):
            return True
        joined = " ".join(g)
        if (
            len(joined) >= _MIN_SIMILAR_CHARS
            and difflib.SequenceMatcher(None, flat, joined).ratio() >= SIMILAR_RATIO
        ):
            return True
    return False


def given_tokens(names: Iterable[str], emails: Iterable[str]) -> list[tuple[str, ...]]:
    """What `resembles` compares a label with: the words of each name and local part."""
    found = [name_tokens(n) for n in names] + [local_part_tokens(e) for e in emails]
    return [t for t in found if t]


@dataclass(frozen=True, slots=True)
class ChangeDoc:
    """A document the preview lists now, as `change_lines` compares it."""

    title: str
    kind: str  # meeting | chat
    revision: int
    # every matched turn's hash, before the selection -> its speaker's normalized label
    labels: Mapping[str, str]
    selected: frozenset[str]  # the selected turns' hashes


@dataclass(frozen=True, slots=True)
class GoneDoc:
    """The newest row of a document an earlier preview listed that the preview lists no
    more."""

    title: str
    revision: int
    item_time: datetime | None
    deleted: bool


def _plural(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


def change_lines(
    earlier: Mapping[str, Sequence[str]],
    earlier_revisions: Mapping[str, int],
    now: Mapping[str, ChangeDoc],
    gone: Mapping[str, GoneDoc | None],
) -> list[str]:
    """What changed in one namespace's sources since an earlier preview, as sentences.
    `gone` holds each address of `earlier` that `now` lacks, None for one with no row
    left. A live document at the revision the earlier preview read did not change: a turn
    matched or selected only now, or the document left off the list, comes from the
    request (its identifiers, its selection, the list's cap). In one that moved, a turn
    selected only now is new when the earlier preview selected turns of its label that
    are still there; else a name added
    since may select it, and the line says only that it is selected. The turns the
    selection leaves out are never compared, so a moved document that holds some is never
    said to have new turns by others only."""
    if not earlier and not earlier_revisions:
        return []
    lines: list[str] = []
    replied = {"meeting": 0, "chat": 0}
    for uri in sorted(set(earlier) | set(earlier_revisions)):
        before = frozenset(earlier.get(uri, ()))
        doc = now.get(uri)
        if doc is None:
            lines.extend(_gone_line(uri, gone.get(uri), len(before), earlier_revisions.get(uri)))
            continue
        if earlier_revisions.get(uri) == doc.revision:
            continue
        if not before and doc.labels:
            # Left out or participant only then: no earlier turn to compare with.
            lines.append(f"{doc.title} changed since the preview")
            continue
        kept = before & doc.labels.keys()
        changed = len(before) - len(kept)
        spoke = {doc.labels[h] for h in kept}
        selected_now = doc.selected - before
        added = sum(doc.labels.get(h) in spoke for h in selected_now)
        more = len(selected_now) - added
        if changed:
            lines.append(f"{doc.title}: {changed} of this person's turns changed since the preview")
        if added:
            lines.append(f"{doc.title}: {_plural(added, 'new turn', 'new turns')} by this person")
        if more:
            turns = _plural(more, "more turn of this person is", "more turns of this person are")
            lines.append(f"{doc.title}: {turns} selected")
        if uri in earlier_revisions and not (changed or added or more):
            if doc.labels.keys() - doc.selected:
                # A new turn of a label left out would be unseen: "none by this person"
                # could be false.
                lines.append(f"{doc.title} changed since the preview")
            else:
                replied["chat" if doc.kind == "chat" else "meeting"] += 1
    if replied["chat"]:
        n = replied["chat"]
        lines.append(f"{_plural(n, 'thread has', 'threads have')} new replies, none by this person")
    if replied["meeting"]:
        n = replied["meeting"]
        lines.append(
            f"{_plural(n, 'transcript has', 'transcripts have')} new turns, none by this person"
        )
    fresh = len(set(now) - set(earlier) - set(earlier_revisions))
    if fresh:
        lines.append(_plural(fresh, "new document matches", "new documents match"))
    return lines


def _gone_line(uri: str, doc: GoneDoc | None, turns: int, revision: int | None) -> list[str]:
    if doc is None:
        return [f"The document at {uri} was deleted"]
    if doc.deleted:
        day = doc.item_time.strftime("%Y-%m-%d") if doc.item_time else "no date"
        return [f"{doc.title} · {day} was deleted"]
    if doc.revision == revision:
        return []
    if not turns:
        return [f"{doc.title} changed since the preview"]
    return [f"{doc.title}: {turns} of this person's turns changed since the preview"]


__all__ = [
    "CHAT_KIND",
    "CODE_HOST_KIND",
    "IDENTITY_CHARS",
    "MAX_SUGGESTIONS",
    "QUOTE_RUN",
    "SAMPLE_CHARS",
    "SIMILAR_RATIO",
    "STALE",
    "STRONG_BASES",
    "UPSTREAM_KINDS",
    "ChangeDoc",
    "ClearPerson",
    "Copies",
    "DocMatch",
    "DocRole",
    "Gone",
    "GoneDoc",
    "HashedPerson",
    "ItemNow",
    "MatchedId",
    "Passage",
    "PersonKeys",
    "Step",
    "SuppressionEntry",
    "change_lines",
    "edits_unattributed",
    "given_tokens",
    "gone",
    "item_now",
    "key_basis",
    "label_hash",
    "labels_by_id",
    "leaked_windows",
    "match_turn_map",
    "mention_count",
    "names_person",
    "passage_identity",
    "passages_of",
    "preview_namespace_sha256",
    "preview_sha256",
    "quote_run_hashes",
    "quote_runs",
    "quotes_person",
    "removed_turn_keys",
    "resembles",
    "resolve",
    "role_of",
    "runs_record",
    "turn_body",
    "turn_sha256",
    "upstream_id_of",
]
