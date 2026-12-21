"""Which team vocabulary terms a text names: every word folded as names are folded
(`vocabulary_fold`), then looked up in a first-token index of every term's keys, the
longest key that fits a span winning it (docs/architecture/team-vocabulary.md#matching).

A span starts at a word's start and ends at a word's end, so `account` never matches
inside `BillingAccount` while `billing_account` matches it. A key of one common word
(`vocabulary_fold.code_only`) matches only a word written as code: in backticks, with
`_`, a digit or a capital past its first letter, next to code punctuation, split from
another word by a `.`, or capitalised away from a sentence's start.

Pure: no I/O. The plugins hold the same rules (`lib/vocabulary.mjs`), and both sides read
`integrations/claude-code-plugin/tests/fixtures/vocabulary-match.json`.
"""

from __future__ import annotations

import bisect
import math
import re
import unicodedata
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from server.identity.domain.vocabulary_fold import singular, subtokens

# not a setting: the most text one match reads. The plugins send at most 2000 characters;
# a pack's `vocabulary_query` holds at most this.
MATCH_TEXT_CHARS: Final = 20_000

# A written word: a run of letters, digits, `_`, `-` and `.`.
_RUN: Final = re.compile(r"[\w\-.]+")
_RUN_EDGES: Final = ".-"
_BACKTICKS: Final = re.compile(r"`+")
# What a word written as code follows or is followed by.
_CODE_BEFORE: Final = (".", "#", "/", "@", "::")
_CODE_AFTER: Final = ("(", "[", "::")
# What ends a sentence, and the openers a sentence's first word may follow (a quote, a
# bracket, a list bullet, emphasis, a heading).
_SENTENCE_ENDS: Final = ".!?\n"
_OPENERS: Final = "\"'“‘«([{*>#-"


def match_text(text: str) -> str:
    """The first `MATCH_TEXT_CHARS` characters of `text`, less the word the cut splits, so
    a cut word never matches a shorter key."""
    if len(text) <= MATCH_TEXT_CHARS:
        return text
    start = MATCH_TEXT_CHARS
    if _in_word(text[start]):
        while start and _in_word(text[start - 1]):
            start -= 1
    return text[:start]


def _in_word(c: str) -> bool:
    """Whether `c` belongs to a written word: what `_RUN` matches."""
    return c.isalnum() or c in "_-."


@dataclass(frozen=True, slots=True)
class Word:
    tokens: tuple[str, ...]  # the word's subtokens, each singular: the fold of names
    start: int  # character offsets in the NFKC form of the text
    end: int
    code: bool  # in backticks, `_`/digit/inner capital, next to code punctuation, or split at `.`
    capital: bool  # its first letter upper case, away from a sentence's start


def words(text: str) -> list[Word]:
    """The written words of `text` with their folded tokens, in order. The text is
    NFKC-normalised first, as names are; offsets are in that form."""
    text = unicodedata.normalize("NFKC", text)
    spans = _code_spans(text)
    out: list[Word] = []
    for run in _RUN.finditer(text):
        start, end = run.span()
        while start < end and text[start] in _RUN_EDGES:
            start += 1
        while end > start and text[end - 1] in _RUN_EDGES:
            end -= 1
        parts = _split_at_dots(text, start, end)
        for part_start, part_end in parts:
            word = _word(text, part_start, part_end, spans, split=len(parts) > 1)
            if word is not None:
                out.append(word)
    return out


def _split_at_dots(text: str, start: int, end: int) -> list[tuple[int, int]]:
    """The run `text[start:end]` cut at each `.` with a letter on both sides
    (`Customer.close`)."""
    parts: list[tuple[int, int]] = []
    dot = text.find(".", start + 1, end - 1)
    while dot != -1:
        if text[dot - 1].isalpha() and text[dot + 1].isalpha():
            parts.append((start, dot))
            start = dot + 1
        dot = text.find(".", dot + 1, end - 1)
    parts.append((start, end))
    return parts


def _word(
    text: str, start: int, end: int, spans: Sequence[tuple[int, int]], *, split: bool
) -> Word | None:
    written = text[start:end]
    tokens = tuple(singular(t) for t in subtokens(written))
    if not tokens:
        return None
    code = (
        split
        or _in_backticks(spans, start)
        or any(c.isupper() for c in written[1:])
        or "_" in written
        or any(c.isdigit() for c in written)
        or text.endswith(_CODE_BEFORE, 0, start)
        or text.startswith(_CODE_AFTER, end)
    )
    capital = written[0].isupper() and not _sentence_start(text, start)
    return Word(tokens, start, end, code, capital)


def _code_spans(text: str) -> list[tuple[int, int]]:
    """The spans between a run of backticks and the next run of as many: inline code and
    fenced blocks. A run left open marks nothing."""
    spans: list[tuple[int, int]] = []
    opened: re.Match[str] | None = None
    for run in _BACKTICKS.finditer(text):
        if opened is None:
            opened = run
        elif len(run[0]) == len(opened[0]):
            spans.append((opened.end(), run.start()))
            opened = None
    return spans


def _in_backticks(spans: Sequence[tuple[int, int]], at: int) -> bool:
    i = bisect.bisect_right(spans, (at, math.inf)) - 1
    return i >= 0 and at < spans[i][1]


def _sentence_start(text: str, at: int) -> bool:
    """Whether a sentence starts at `at`: at the text's start, or after `.`, `!`, `?` or a
    newline, past spaces and openers."""
    i = at - 1
    while i >= 0 and text[i] != "\n" and (text[i].isspace() or text[i] in _OPENERS):
        i -= 1
    return i < 0 or text[i] in _SENTENCE_ENDS


@dataclass(frozen=True, slots=True)
class MatchKey:
    tokens: tuple[str, ...]  # the fold of a name or an alias
    code_only: bool  # one common word: it matches only written as code
    entry: int  # the entry's index in its vocabulary
    alias: str  # "" for the name


@dataclass(frozen=True, slots=True)
class Match:
    entry: int
    alias: str  # the alias that matched, "" for the name
    start: int  # where its span starts in the text's NFKC form


@dataclass(frozen=True, slots=True)
class Scan:
    found: tuple[Match, ...]  # one per entry, in text order
    # one per entry the common-word guard held and no later span matched: the first
    held: tuple[Match, ...]


class Matcher:
    """Every key of a vocabulary by its first token, longest first: one tuple per key, no
    trie, so a vocabulary of 85 000 keys stays one small object per key."""

    __slots__ = ("by_first",)

    def __init__(self, keys: Sequence[MatchKey]) -> None:
        grouped: dict[str, list[MatchKey]] = {}
        for key in keys:
            grouped.setdefault(key.tokens[0], []).append(key)
        self.by_first: Mapping[str, tuple[MatchKey, ...]] = {
            token: tuple(sorted(group, key=lambda k: (-len(k.tokens), k.entry)))
            for token, group in grouped.items()
        }

    def match(self, text: str, *, limit: int) -> list[Match]:
        """The first `limit` entries `text` names, in text order."""
        return list(self.scan(text, limit=limit).found)

    def scan(self, text: str, *, limit: int | None = None) -> Scan:
        """The entries `text` names and those the common-word guard held. Only a word's
        first token probes the index. The longest key that fits a span wins it whatever
        happens to it then: an entry matched before, or a guard that refuses the span,
        leaves it to no shorter key and to no key starting inside it."""
        ws = words(text)
        tokens = tuple(t for w in ws for t in w.tokens)
        last = [False] * len(tokens)  # whether the token ends its word
        word_of: list[int] = []
        firsts: list[int] = []
        for i, w in enumerate(ws):
            firsts.append(len(word_of))
            word_of.extend([i] * len(w.tokens))
            last[len(word_of) - 1] = True
        found: dict[int, Match] = {}
        held: dict[int, Match] = {}
        i = 0
        while i < len(ws):
            at = firsts[i]
            span_end = -1
            for key in self.by_first.get(tokens[at], ()):
                end = at + len(key.tokens) - 1
                if end >= len(tokens) or not last[end] or tokens[at : end + 1] != key.tokens:
                    continue
                if span_end < 0:
                    span_end = end
                elif end < span_end:
                    break  # only keys as long as the one that won the span are tried
                if key.entry in found:
                    continue
                if key.code_only and not (ws[i].code or ws[i].capital):
                    held.setdefault(key.entry, Match(key.entry, key.alias, ws[i].start))
                    continue
                found[key.entry] = Match(key.entry, key.alias, ws[i].start)
                if limit is not None and len(found) >= limit:
                    return Scan(tuple(found.values()), _still_held(held, found))
            i = word_of[span_end] + 1 if span_end >= 0 else i + 1
        return Scan(tuple(found.values()), _still_held(held, found))


def _still_held(held: Mapping[int, Match], found: Mapping[int, Match]) -> tuple[Match, ...]:
    return tuple(m for entry, m in held.items() if entry not in found)
