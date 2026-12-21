"""The schema of a live source's allowed tables, as its checklist stored it
(`objects_json`), and the text a reader is shown of it: a table's first comment sentence
and its columns as a Markdown table, bounded in columns and comment length.

No I/O.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Final

_SENTENCE: Final = re.compile(r"(.+?[.!?])(?:\s|$)", re.S)
# The characters a column's name or type cell keeps at most.
_NAME_CHARS: Final = 128


@dataclass(frozen=True, slots=True)
class ColumnSchema:
    name: str
    type: str
    comment: str = ""
    # "primary", "sorting" or "".
    key: str = ""


@dataclass(frozen=True, slots=True)
class ObjectSchema:
    # `<db>.<table>`
    object: str
    comment: str = ""
    engine: str = ""
    sorting_key: str = ""
    primary_key: str = ""
    partition_key: str = ""
    # Only for an attested table.
    total_rows: int | None = None
    columns: tuple[ColumnSchema, ...] = ()
    # Some columns were left out of the stored description.
    columns_capped: bool = False


def _text(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _column(raw: Any) -> ColumnSchema | None:
    if not isinstance(raw, dict) or not _text(raw.get("name")):
        return None
    return ColumnSchema(
        _text(raw["name"]), _text(raw.get("type")), _text(raw.get("comment")), _text(raw.get("key"))
    )


def objects_from_json(text: str) -> tuple[ObjectSchema, ...]:
    """Every object a stored `objects_json` describes, in stored order; an entry or a
    column that is not of the stored shape is left out, and text that is no JSON list
    describes none."""
    try:
        raw = json.loads(text or "[]")
    except ValueError:
        return ()
    out: list[ObjectSchema] = []
    for obj in raw if isinstance(raw, list) else ():
        if not isinstance(obj, dict) or not _text(obj.get("object")):
            continue
        rows = obj.get("total_rows")
        columns = obj.get("columns")
        out.append(
            ObjectSchema(
                object=_text(obj["object"]),
                comment=_text(obj.get("comment")),
                engine=_text(obj.get("engine")),
                sorting_key=_text(obj.get("sorting_key")),
                primary_key=_text(obj.get("primary_key")),
                partition_key=_text(obj.get("partition_key")),
                total_rows=rows if isinstance(rows, int) and not isinstance(rows, bool) else None,
                columns=tuple(
                    c for c in map(_column, columns if isinstance(columns, list) else ()) if c
                ),
                columns_capped=obj.get("columns_capped") is True,
            )
        )
    return tuple(out)


def _flat(text: str, chars: int) -> str:
    """`text` on one line, cut to `chars` with an ellipsis."""
    flat = " ".join(text.split())
    if len(flat) > chars:
        flat = flat[: max(0, chars - 1)].rstrip() + "…"
    return flat


def _cell(text: str, chars: int) -> str:
    """`text` as one Markdown table cell, `|` escaped."""
    return _flat(text, chars).replace("|", "\\|")


def column_table(columns: Sequence[ColumnSchema], *, max_columns: int, comment_chars: int) -> str:
    """The first `max_columns` columns as a Markdown table `| column | type | comment |`,
    in declaration order, each comment cut to `comment_chars`, then a line naming how many
    more columns there are."""
    shown = columns[: max(0, max_columns)]
    lines = []
    if shown:
        lines = ["| column | type | comment |", "| --- | --- | --- |"]
        lines += [
            f"| {_cell(c.name, _NAME_CHARS)} | {_cell(c.type, _NAME_CHARS)} "
            f"| {_cell(c.comment, comment_chars)} |"
            for c in shown
        ]
    if (more := len(columns) - len(shown)) > 0:
        lines.append(f"… and {more} more column{'s' if more > 1 else ''}")
    return "\n".join(lines)


def first_sentence(comment: str, chars: int) -> str:
    """A comment's first sentence, on one line and cut to `chars`."""
    found = _SENTENCE.match(comment.strip())
    return _flat(found.group(1) if found else comment, chars)


def excerpt(obj: ObjectSchema, *, max_columns: int, comment_chars: int, card: str = "") -> str:
    """`Table <db>.<table>: <the first sentence of its comment>`, then `Schema card:
    <card>` when one is named, then its columns (`column_table`)."""
    sentence = first_sentence(obj.comment, comment_chars)
    head = f"Table {obj.object}: {sentence}" if sentence else f"Table {obj.object}"
    if card:
        head += f"\nSchema card: {card}"
    table = column_table(obj.columns, max_columns=max_columns, comment_chars=comment_chars)
    return f"{head}\n{table}" if table else head
