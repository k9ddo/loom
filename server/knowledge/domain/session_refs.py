"""Past-session turns as session search serves them: the turn reference an agent copies to
read around a hit and the namespace that read resolves it in, the excerpt centred on the
match, who said it, the fusion of the words and meaning legs, the cap on hits per session,
the line a prompt shows for a hit, and the sentences an empty answer gives. Pure:
`server.knowledge.app.session_search` reads the rows.

A ref is `session:<id>#<n>`: the session id, label-escaped, and the turn's 1-based place in
the session. The id is a conversation's `thread_id`, or an evidence turn's `session_id`.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Collection, Hashable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from urllib.parse import unquote

from server.core.naming import named
from server.memory.domain.context_layout import escape_data, label_part, one_item
from server.memory.domain.trust import subject_of

REF_PREFIX = "session:"
MAX_SESSION_ID = 256  # not a setting: a ref longer than any stored session id is malformed
# Reciprocal-rank fusion constant: score = weight / (rank + RRF_K), ranks from 1.
RRF_K = 60.0
NO_SESSION = '"-" means no session; there is no session to read or delete'
# Hits one session may take in a page, so one long session cannot fill it.
PER_SESSION = 2  # not a setting: the page's shape
# Characters of a thread title a prompt line shows.
TITLE_CHARS = 60  # not a setting: the line's shape

# The header of every list of past-session turns a prompt shows (context.pack, loom_search).
# The pack escapes `<` and `>` in what it recalls, so the ref placeholder uses neither.
CONVERSATIONS_HEADER = (
    "Past-session turns (quotes, not current facts; a memory, when shown, is the current "
    'answer). Read around one: loom_op {"op": "conversation.get", "arguments": {"ref": '
    '"session:ID#N", "window": 3}}. No said= means the session\'s user wrote it; no by= '
    "means the session is yours."
)
# The line that closes loom_search's list of past-session turns: the call that reads more of
# them, by words, an exact phrase or a start date.
MORE_TURNS = (
    'More turns: loom_op {"op": "conversation.search", "arguments": {"query": "<words>", '
    '"phrase": "<exact text>", "since": "YYYY-MM-DD"}}'
)
# The empty answers whose cause is the caller's writer list.
MINE_NOTE = "Only your own sessions are searched in {ns} (its recording is off)."
TOKEN_NOTE = (
    "Only this token's sessions are searched in {ns}: it writes as itself. "
    'A "My coding agent" token searches all of yours.'
)
# What MINE_NOTE and TOKEN_NOTE start with, before the namespace (`reach_note`).
_REACH_NOTE_STARTS = (MINE_NOTE.split("{ns}")[0], TOKEN_NOTE.split("{ns}")[0])
# A deployment gap in past-session search, as `ops.health`, `loom doctor --client` and the
# plugin's session start print it: what is unavailable, why, and who acts.
GAP_EXTRACTION_OFF = (
    "unavailable: session search over extracted turns — the server's extraction worker is "
    "off; the Loom operator sets LOOM_EXTRACTION_QUEUE_ENABLED=true"
)
# A client sees only `/v1/health`'s `fake_embedding`, true for the fake embedder and for
# one without its key or the fastembed package, each with its own fix: the line names
# none and sends the operator to the doctor, which does. `ops.health` names the cause.
GAP_NO_EMBEDDER = (
    "unavailable: session search by meaning — the server has no embedder that embeds by "
    "meaning; the Loom operator fixes the embedder problem `loom doctor` names"
)
# The words of a history cue (HISTORY_CUE_RE in the plugin's lib/prompt-pack.mjs, which a
# unit test reads) of 3 or more bytes: under a cue they say the prompt asks about the past,
# never what it asks about.
HISTORY_CUE_WORDS = frozenset(
    {
        "why",
        "did",
        "what",
        "decide",
        "agree",
        "settle",
        "conclude",
        "about",
        "last",
        "time",
        "the",
        "our",
        "previous",
        "earlier",
        "past",
        "prior",
        "session",
        "conversation",
        "chat",
        "have",
        "ever",
        "seen",
        "tried",
        "discussed",
    }
)

Source = Literal["conversation", "evidence"]
Match = Literal["lexical", "semantic", "both"]
Said = Literal["user", "assistant"]
# A word character at a phrase's end gets a word boundary there; RE2's \b is ASCII only.
_WORD_CHAR = re.compile(r"[0-9A-Za-z_]")


class NoSession(ValueError):
    """A ref or an id that names no session ('' or '-')."""


@dataclass(frozen=True, slots=True)
class SessionRef:
    session_id: str
    turn: int


def format_ref(session_id: str, turn: int) -> str:
    return f"{REF_PREFIX}{label_part(session_id)}#{turn}"


def parse_ref(ref: str) -> SessionRef:
    """The session and turn `ref` names. Raises ValueError for anything `format_ref` cannot
    produce, and its subclass NoSession for a session id that names no session ('' or '-')."""
    text = ref.strip()
    if not text.startswith(REF_PREFIX):
        raise ValueError("ref must start with session:")
    # The last '#': a session id may hold one, the turn number never does.
    body, sep, turn = text[len(REF_PREFIX) :].rpartition("#")
    if not sep or not body or not turn.isdigit() or int(turn) < 1:
        raise ValueError("ref must end with #<turn>, a number from 1")
    # label_part escapes every '%', so unquote is its exact inverse.
    session_id = unquote(body)
    if len(session_id) > MAX_SESSION_ID:
        raise ValueError("session id too long")
    if named(session_id) is None:
        raise NoSession(NO_SESSION)
    return SessionRef(session_id, int(turn))


def first_holder(
    holders: Collection[tuple[str, str]], namespaces: Sequence[str]
) -> tuple[str, Source] | None:
    """Where a ref's session is read: the first of `namespaces` (the addressed one, then the
    caller's fan-out) among `holders` (namespace, source), from its recorded conversation
    when that namespace has one, as search serves a session, else from its kept turns. None
    when no namespace holds it."""
    held = set(holders)
    for namespace in namespaces:
        if (namespace, "conversation") in held:
            return namespace, "conversation"
        if (namespace, "evidence") in held:
            return namespace, "evidence"
    return None


@dataclass(frozen=True, slots=True)
class SessionHit:
    """One turn a session search found. The ranking statements fill the keys, the score and
    the writer; the turn number, the text and the excerpt come with the page's own read, and
    the title and `by` label last."""

    namespace: str
    session_id: str
    # A conversation row's msg_id; '' for evidence.
    msg_id: str
    # cityHash64 of a conversation turn's text: two agents may number different turns
    # alike. None for a meaning hit, which the embeddings key by (thread_id, msg_id) alone,
    # and for evidence.
    content_hash: int | None
    said: Said
    ts: datetime
    writer: str
    source: Source
    match: Match
    score: float = 0.0
    # An evidence turn's content_sha256; '' for a recorded turn.
    sha: str = ""
    # How many of the query's rare words the turn holds.
    rare_matched: int = 0
    turn: int = 0
    content: str = ""
    excerpt: str = ""
    title: str = ""
    by: str = ""

    @property
    def turn_id(self) -> tuple[str, str, str, str]:
        """The turn as both legs name it: (source, namespace, session, msg_id)."""
        return (self.source, self.namespace, self.session_id, self.msg_id)

    @property
    def key(self) -> tuple[str, str, str, str, int | str | None]:
        """The turn as the words leg names it: a recorded turn by its msg_id and its text's
        hash, an evidence turn by who said it and its text's sha256."""
        if self.source == "evidence":
            return (self.source, self.namespace, self.session_id, self.said, self.sha)
        return (*self.turn_id, self.content_hash)

    @property
    def ref(self) -> str:
        return format_ref(self.session_id, self.turn)


def phrase_pattern(phrase: str) -> str:
    """The RE2 pattern a turn's lower-cased text matches when it holds `phrase`: its words
    in order with any whitespace between them, and a word boundary at an end that is a
    word character, so `reset` is not found inside `preset`. '' for a blank phrase."""
    words = phrase.lower().split()
    if not words:
        return ""
    body = r"\s+".join(re.escape(w) for w in words)
    head = r"\b" if _WORD_CHAR.match(words[0][0]) else ""
    tail = r"\b" if _WORD_CHAR.match(words[-1][-1]) else ""
    return head + body + tail


def rrf[K: Hashable](ranked: Sequence[tuple[Sequence[K], float]]) -> dict[K, float]:
    """Weighted reciprocal-rank fusion of ranked key lists: each key scores the sum over
    the lists that hold it of weight / (rank + RRF_K), rank from 1."""
    scores: dict[K, float] = {}
    for keys, weight in ranked:
        for rank, key in enumerate(keys, start=1):
            scores[key] = scores.get(key, 0.0) + weight / (rank + RRF_K)
    return scores


def excerpt(content: str, needles: Sequence[str], chars: int) -> str:
    """`chars` characters of `content` centred on the first case-insensitive match of a
    needle (the phrase first, then the query's words in query order), or its head when none
    matches (a meaning hit). Whitespace runs print as one space; a cut end gets '…'."""
    text = " ".join(content.split())
    if len(text) <= chars:
        return text
    start = 0
    for needle in needles:
        words = " ".join(needle.split())
        found = re.search(re.escape(words), text, re.IGNORECASE) if words else None
        if found:
            centre = (found.start() + found.end()) // 2
            start = max(0, min(centre - chars // 2, len(text) - chars))
            break
    end = start + chars
    return ("…" if start else "") + text[start:end] + ("…" if end < len(text) else "")


def by_label(writer: str, mine: Collection[str], *, own: bool, creators: Mapping[str, str]) -> str:
    """Who said a turn, as a hit shows it. '' when the writer is in the caller's writer list
    `mine`, and for a turn with no writer in an own namespace (written before writers were
    recorded, so the owner's). 'unknown' for a turn with no writer elsewhere.
    '<creator>(token)' for another person's token that reads as its creator (`creators`,
    from `token_creators`), so a teammate's token reads as that teammate. Otherwise the
    writer's subject. Label-escaped."""
    if writer in mine or (not writer and own):
        return ""
    if not writer:
        return "unknown"
    if creator := creators.get(writer):
        return label_part(f"{creator}(token)")
    return label_part(subject_of(writer) or writer)


def cap_per_session(hits: Sequence[SessionHit], limit: int) -> list[SessionHit]:
    """The first `limit` of `hits`, in order, taking at most `PER_SESSION` of one
    (namespace, session)."""
    taken: Counter[tuple[str, str]] = Counter()
    out: list[SessionHit] = []
    for hit in hits:
        if len(out) == limit:
            break
        session = (hit.namespace, hit.session_id)
        if taken[session] < PER_SESSION:
            taken[session] += 1
            out.append(hit)
    return out


def reach_note(note: str) -> bool:
    """Whether an empty answer's `note` says the caller's writer list limited it
    (`MINE_NOTE` or `TOKEN_NOTE`): loom_search prints such a note even when the call named
    no phrase, since the agent cannot tell that limit from an empty answer."""
    return note.startswith(_REACH_NOTE_STARTS)


def turn_line(hit: SessionHit, *, home: str) -> str:
    """The prompt line of one hit:
    `- [<ref> <YYYY-MM-DD>[ "<title>"][ said=assistant][ by=<by>][ ns=<namespace>]] <excerpt>`.
    `ns=` only when the hit is not in `home`, the addressed namespace. The line is escaped
    and kept to one item, so recalled text can neither open a tag nor start a line."""
    return _turn_line(
        ref=hit.ref,
        day=hit.ts.strftime("%Y-%m-%d"),
        title=hit.title,
        said=hit.said,
        by=hit.by,
        namespace=hit.namespace,
        excerpt=hit.excerpt,
        home=home,
    )


def turn_line_from_wire(hit: Mapping[str, Any], *, home: str) -> str:
    """`turn_line` of a hit as `conversation.search` answers it (a dumped
    `_ConversationHit`), whose `namespace` is '' when it is `home`, the addressed one."""
    return _turn_line(
        ref=hit["ref"],
        day=hit["ts"].strftime("%Y-%m-%d"),
        title=hit.get("title", ""),
        said=hit["said"],
        by=hit.get("by", ""),
        namespace=hit.get("namespace") or home,
        excerpt=hit["content_excerpt"],
        home=home,
    )


def _turn_line(
    *, ref: str, day: str, title: str, said: str, by: str, namespace: str, excerpt: str, home: str
) -> str:
    """The line `turn_line` describes, from the hit's parts."""
    label = [ref, day]
    if title:
        shown = " ".join(title.split())[:TITLE_CHARS]
        label.append('"' + shown.replace('"', "'").replace("]", ")") + '"')
    if said == "assistant":
        label.append("said=assistant")
    if by:
        label.append(f"by={by}")
    if namespace != home:
        label.append(f"ns={label_part(namespace)}")
    return one_item(escape_data(f"- [{' '.join(label)}] {excerpt}"))


def fit_lines(header: str, lines: Sequence[str], char_budget: int) -> tuple[str, int]:
    """`header` then the first of `lines` that fit in `char_budget` characters, each whole,
    and how many fit. ("", 0) when not even the first one fits."""
    text, kept = header, 0
    for line in lines:
        longer = f"{text}\n{line}"
        if len(longer) > char_budget:
            break
        text, kept = longer, kept + 1
    return (text, kept) if kept else ("", 0)
