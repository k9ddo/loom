"""A document's lines, as knowledge.get `lines` numbers them. Pure: no I/O.

`split_lines` is the one definition of a line: every surface that numbers a document's
lines counts them with it."""

from __future__ import annotations

from array import array
from bisect import bisect_left
from collections.abc import Sequence

from server.core.errors import ValidationError

# The refusal of a range of the text, `lines` or `chars`, at a past time the document is
# held at as passages of an earlier ingestion, not as one text.
PASSAGES_PAST_TIME = (
    "knowledge.get holds this document at that time as passages of an earlier ingestion, "
    "not as text: send it without lines or chars, and follow cut.next for the remaining "
    "passages"
)


def split_lines(text: str) -> list[str]:
    """`text` split on '\\n'. A '\\r' that ends a line belongs to its line break, not to
    the line; a text that ends with a line break has no empty last line; '' has no line.
    A '\\r' inside a line stays. Never `str.splitlines()`, which also splits on '\\v',
    '\\f', '\\x1c'-'\\x1e', '\\x85' and the Unicode line and paragraph separators."""
    if not text:
        return []
    parts = text.split("\n")
    if parts[-1] == "":
        parts.pop()
    if "\r" not in text:  # one scan in C; the strip below costs about as much as the split
        return parts
    return [p[:-1] if p.endswith("\r") else p for p in parts]


def line_feeds(text: str) -> array[int]:
    """The offsets of `text`'s line feeds, in order, which `line_of` numbers its lines by:
    found once for a text whose lines are numbered at many offsets."""
    feeds = array("I")
    at = text.find("\n")
    while at != -1:
        feeds.append(at)
        at = text.find("\n", at + 1)
    return feeds


def line_of(feeds: Sequence[int], offset: int) -> int:
    """The number, from 1, of the line that holds offset `offset` of a text whose line
    feeds are at `feeds` (`line_feeds`), as `split_lines` counts lines: a line feed
    belongs to the line it ends."""
    return bisect_left(feeds, offset) + 1


def line_at(text: str, offset: int, start: int = 0, line: int = 1) -> int:
    """The number, from 1, of the line that holds offset `offset` of `text`, as `line_of`
    numbers it: line `line`, which holds offset `start`, and one more for each line feed
    from `start` to `offset`. A text numbered at one or two offsets is counted so, without
    finding all its line feeds."""
    return line + text.count("\n", start, offset)


def line_count(text: str) -> int:
    """How many lines `split_lines` splits `text` into, counted without splitting it."""
    return text.count("\n") + (1 if text and not text.endswith("\n") else 0)


def line_span(feeds: Sequence[int], total: int, first: int, last: int) -> tuple[int, int]:
    """The offsets `[start, end)` of lines `first` to `last` (from 1, both included) of a
    text of `total` characters whose line feeds are at `feeds`: `end` is after the last
    line's break. A line past the text's last stops at its end."""

    def start_of(line: int) -> int:
        return 0 if line == 1 else feeds[line - 2] + 1 if line - 2 < len(feeds) else total

    return start_of(first), max(start_of(first), start_of(last + 1))


class LineIndex:
    """The lines of a UTF-8 text as `split_lines` counts them, held as the offsets of its
    line feeds: a line is decoded when it is read, so no list of lines and no `str` of the
    whole text exists. Lines are numbered from 1 by `line_of` and `end_of`, and read from 0
    by index, as a list is."""

    __slots__ = ("_data", "_feeds", "_count")

    def __init__(self, data: bytes) -> None:
        self._data = data
        feeds = array("I")
        at = data.find(b"\n")
        while at != -1:
            feeds.append(at)
            at = data.find(b"\n", at + 1)
        self._feeds = feeds
        # Text after the last line feed is one more line.
        self._count = len(feeds) + (1 if data and not data.endswith(b"\n") else 0)

    def __len__(self) -> int:
        return self._count

    def __getitem__(self, i: int) -> str:
        """Line `i + 1`, without its line break."""
        if not 0 <= i < self._count:
            raise IndexError(i)
        start = self._feeds[i - 1] + 1 if i else 0
        line = self._data[start : self.end_of(i + 1)]
        return (line[:-1] if line.endswith(b"\r") else line).decode("utf-8")

    def line_of(self, offset: int) -> int:
        """The number of the line that holds the byte at `offset` (`line_of`)."""
        return line_of(self._feeds, offset)

    def end_of(self, line: int) -> int:
        """The offset of line `line`'s line feed, or the text's length for a last line
        without one."""
        return self._feeds[line - 1] if line <= len(self._feeds) else len(self._data)


def check_range(start: int, end: int) -> None:
    """ValidationError (422, reason `bad_lines`) for a range that ends before it starts."""
    if end < start:
        raise ValidationError("lines.end must be at least lines.start", reason="bad_lines")


__all__ = [
    "PASSAGES_PAST_TIME",
    "LineIndex",
    "check_range",
    "line_at",
    "line_count",
    "line_feeds",
    "line_of",
    "line_span",
    "split_lines",
]
