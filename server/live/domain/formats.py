"""How a live call's rows are written in its reply: `objects` (one object per row, keyed
by column), `table` (one array per row, with the columns whose value every row shares
lifted once into `constants`) or `csv` (one text, a header line then a line per row).

The planner sizes a reply before it renders one: `row_sizes` answers what each row adds
to the reply as `units.reply_chars` measures it, from the size each row's JSON had when
it was read (`ResultTable.sizes`), so no row is written twice to be measured; only csv,
whose cells are no JSON values, writes its lines to size them. `render` then writes only
the rows the reply carries.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

from server.live.domain.model import JsonValue, ResultTable

Format = Literal["objects", "table", "csv"]

# The characters after an item of a JSON list or object, as `units.reply_chars` writes it.
_SEPARATOR: Final = 2
# What a csv cell is quoted for (RFC 4180).
_QUOTED: Final = frozenset(',"\r\n')


@dataclass(frozen=True, slots=True)
class Rendered:
    """A call's rows as its reply writes them."""

    # One object or array per row, or the csv text.
    rows: list[Any] | str
    # The columns lifted out of a table's rows, by name; None when there are none.
    constants: dict[str, JsonValue] | None


def constants_of(table: ResultTable) -> dict[str, JsonValue]:
    """The columns whose value is the same on every row of a table of two rows or more,
    by name, in column order: one pass over the rows for each column, which ends at its
    first different value. A value equals another of its own type only, so `1`, `1.0` and
    `true` stay apart."""
    rows = table.rows
    if len(rows) < 2:
        return {}
    first = rows[0]
    out: dict[str, JsonValue] = {}
    for at, (name, _) in enumerate(table.columns):
        value, kind = first[at], type(first[at])
        if all(type(row[at]) is kind and row[at] == value for row in rows):
            out[name] = value
    return out


def row_sizes(table: ResultTable, fmt: Format, constants: Mapping[str, JsonValue]) -> list[int]:
    """The characters each row adds to the reply of a call in `fmt`, the separator before
    it included, with `constants` lifted out of a table's rows: summed over the first n
    rows, what n rows add to the reply with none."""
    if fmt == "csv":
        return [len(json.dumps(line)) - 2 for line in _csv_lines(table.rows)]
    if fmt == "objects":
        # Each row repeats every column's key.
        extra = sum(len(json.dumps(name)) + _SEPARATOR for name, _ in table.columns)
        sizes: Iterable[int] = (size + extra for size in table.sizes)
    elif constants and len(constants) == len(table.columns):
        sizes = (2 for _ in table.sizes)  # every value lifted: each row is []
    else:
        # A lifted value leaves its row with its separator.
        lifted = sum(len(json.dumps(v)) + _SEPARATOR for v in constants.values())
        sizes = (size - lifted for size in table.sizes)
    return [size + (_SEPARATOR if at else 0) for at, size in enumerate(sizes)]


def render(
    table: ResultTable, fmt: Format, inline: int, constants: Mapping[str, JsonValue]
) -> Rendered:
    """The first `inline` rows of `table` in `fmt`. A table's rows leave out the columns
    of `constants`, which putting back at their places rebuilds; csv writes the header
    line, then each row, cells as their JSON text (a text as itself, null as nothing),
    quoted as RFC 4180 says, lines ending in `\\n`."""
    rows = table.rows[:inline]
    names = [name for name, _ in table.columns]
    if fmt == "objects":
        return Rendered([dict(zip(names, row, strict=True)) for row in rows], None)
    if fmt == "csv":
        return Rendered("".join(_csv_lines(rows, header=names)), None)
    if not constants:
        return Rendered([list(row) for row in rows], None)
    kept = [at for at, name in enumerate(names) if name not in constants]
    return Rendered([[row[at] for at in kept] for row in rows], dict(constants))


def _csv_lines(
    rows: Iterable[Sequence[JsonValue]], *, header: Sequence[str] | None = None
) -> Iterable[str]:
    if header is not None:
        yield _csv_line(header)
    for row in rows:
        yield _csv_line(row)


def _csv_line(values: Sequence[JsonValue]) -> str:
    cells = [_cell(v) for v in values]
    # One empty cell is quoted, or the line would read as no row at all.
    return ('""' if cells == [""] else ",".join(cells)) + "\n"


def _cell(value: JsonValue) -> str:
    if value is None:
        return ""
    text = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
    if _QUOTED.isdisjoint(text):
        return text
    return '"' + text.replace('"', '""') + '"'
