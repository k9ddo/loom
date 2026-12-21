"""A live source's schema cards and the catalogue lines of its operations.

A schema card is one knowledge document per allowed table, at
`live-card:<source>:<db.table>`: a title, a description, and Markdown that names the
table's keys, a band of its row count, how many of its columns carry a comment, every
column, and the values of the columns an admin chose. Its text comes from the table's
comments as the checklist stored them (`objects_json`) and from the card text of the
approved spec, which replaces a table's description or a column's comment, so it changes
only through a new spec a namespace admin approves or a change on the target.

An operation's catalogue line names it, its title, the first sentence of its description,
its parameters and its tags. It holds no probe state: a probe that flips changes no line,
so nothing is embedded again.

No I/O.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Final
from urllib.parse import quote

from server.live.domain import schema_text
from server.live.domain.model import Operation
from server.live.domain.schema_text import ColumnSchema, ObjectSchema

# The address prefix of every schema card. The knowledge plane's write lock names the
# same prefix (`server.knowledge.domain.sources.LIVE_CARD_ROOT`) without importing this
# plane.
CARD_ROOT: Final = "live-card:"
# The tag every schema card carries, beside `live:<source>`.
CARD_TAG: Final = "live-card"
# not a setting: a card description's characters, as a catalogue card's
DESCRIPTION_MAX: Final = 500
# not a setting: an operation's catalogue line, as every catalogue index line
LINE_MAX: Final = 300
# not a setting: one column's text in a card's column table
COLUMN_TEXT_MAX: Final = 300
# not a setting: a longer value is no category, and its column is left out of the index
VALUE_MAX_CHARS: Final = 256
NO_DESCRIPTION: Final = "No description."
# What a column's values are when they were read from the table rather than its type.
SAMPLED: Final = "values seen in a sample of the table"
# Why a value column is not indexed.
NOT_FINISHED: Final = "the read did not finish"
TOO_LONG: Final = f"values longer than {VALUE_MAX_CHARS} characters"


def too_many(most: int) -> str:
    return f"more than {most} distinct values"


def card_address(source_name: str, obj: str) -> str:
    """The address of the schema card of `obj` (`<db>.<table>`) of a live source."""
    return f"{CARD_ROOT}{source_name}:{quote(obj, safe='.')}"


def card_prefix(source_name: str) -> str:
    """The prefix of every schema card of a live source."""
    return f"{CARD_ROOT}{source_name}:"


@dataclass(frozen=True, slots=True)
class CardOverrides:
    """One allowed table's card text from the approved spec: its description, and the text
    that replaces each named column's comment."""

    description: str | None = None
    columns: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class OverrideRefusal:
    # The spec field, such as `cards.db.events.columns.level`.
    field: str
    sentence: str


def overrides_of(header: Mapping[str, Any]) -> dict[str, CardOverrides]:
    """Each table's card text in a stored spec header (`{"cards": {"<db.table>":
    {"description", "columns"}}}`); an entry of another shape is left out. The spec model
    bounded every text when the spec was set."""
    cards = header.get("cards")
    out: dict[str, CardOverrides] = {}
    for obj, raw in cards.items() if isinstance(cards, Mapping) else ():
        if not isinstance(obj, str) or not isinstance(raw, Mapping):
            continue
        description = raw.get("description")
        columns = raw.get("columns")
        out[obj] = CardOverrides(
            description=description if isinstance(description, str) and description else None,
            columns={
                str(c): t
                for c, t in (columns.items() if isinstance(columns, Mapping) else ())
                if isinstance(t, str)
            },
        )
    return out


def override_refusal(
    header: Mapping[str, Any], allowed: Sequence[str], objects: Mapping[str, ObjectSchema]
) -> OverrideRefusal | None:
    """The first card text of `header` that names a table outside `allowed`, or a column
    its table lacks; None when every one names what the registration reads. A table whose
    stored description leaves columns out (`columns_capped`), or has none, has its columns
    taken as named."""
    allowed_set = set(allowed)
    for obj, card in sorted(overrides_of(header).items()):
        if obj not in allowed_set:
            return OverrideRefusal(
                f"cards.{obj}", f"cards names {obj}, which is not an allowed table"
            )
        described = objects.get(obj)
        if described is None or described.columns_capped:
            continue
        names = {c.name for c in described.columns}
        for column in sorted(card.columns):
            if column not in names:
                return OverrideRefusal(
                    f"cards.{obj}.columns.{column}",
                    f"cards names a column {column} that {obj} lacks",
                )
    return None


def row_band(total_rows: int | None, attested: bool) -> str | None:
    """The band of a table's row count a card shows: only for a table whose figures an
    admin attested may be shown, and never the count itself."""
    if not attested or total_rows is None:
        return None
    if total_rows < 1_000:
        return "under 1 thousand"
    if total_rows < 1_000_000:
        return "1 thousand to 1 million"
    if total_rows < 1_000_000_000:
        return "1 million to 1 billion"
    return "over 1 billion"


@dataclass(frozen=True, slots=True)
class ColumnValues:
    """The values of one value column a card lists, or why it lists none."""

    values: tuple[str, ...] = ()
    # Read from the table's first rows rather than from the column's type.
    sampled: bool = False
    # Why the column is not indexed; "" when it is.
    reason: str = ""


@dataclass(frozen=True, slots=True)
class TableCard:
    address: str
    title: str
    description: str
    content: str
    tags: tuple[str, ...]
    metadata: Mapping[str, str]
    # The SHA-256 hex of `content`, stored as the document's `source_revision`, so an
    # unchanged card is told apart without reading its text.
    digest: str


def _with_overrides(columns: Sequence[ColumnSchema], text: Mapping[str, str]) -> list[ColumnSchema]:
    return [replace(c, comment=text[c.name]) if text.get(c.name) else c for c in columns]


def _value_line(column: str, found: ColumnValues) -> str:
    if found.reason:
        return f"- {column}: not indexed: {found.reason}"
    # Quoted: a value may hold a comma, a bar or a line break.
    listed = ", ".join(json.dumps(v, ensure_ascii=False) for v in sorted(found.values))
    how = f" ({SAMPLED})" if found.sampled else ""
    return f"- {column}{how}: {listed or 'none'}"


def table_card(
    *,
    namespace: str,
    source_name: str,
    source_id: str,
    obj: ObjectSchema,
    overrides: CardOverrides | None,
    attested: bool,
    values: Mapping[str, ColumnValues],
) -> TableCard:
    """The schema card of `obj`. The description is the card text's, else the first
    sentence of the table's comment, else "No description."; a column's card text replaces
    its comment. `values`, by column, join the card only when `attested`."""
    table = obj.object.rpartition(".")[2]
    text = overrides or CardOverrides()
    columns = _with_overrides(obj.columns, text.columns)
    description = (
        text.description or schema_text.first_sentence(obj.comment, DESCRIPTION_MAX)
    ) or NO_DESCRIPTION
    commented = sum(1 for c in columns if c.comment.strip())
    keys = [f"Live registration {namespace}/{source_name}."]
    if obj.sorting_key:
        keys.append(f"Sort key: {obj.sorting_key}.")
    if obj.partition_key:
        keys.append(f"Partition key: {obj.partition_key}.")
    facts = [" ".join(keys)]
    if (band := row_band(obj.total_rows, attested)) is not None:
        facts.append(f"Rows: {band}.")
    facts.append(f"Columns with a comment: {commented} of {len(columns)}.")
    blocks = [f"# {obj.object}", description, "\n".join(facts)]
    if listed := schema_text.column_table(
        columns, max_columns=len(columns), comment_chars=COLUMN_TEXT_MAX
    ):
        blocks.append(listed)
    if obj.columns_capped:
        blocks.append("The table has more columns than this card lists.")
    shown = sorted(values.items()) if attested else []
    if shown:
        blocks.append("\n".join(["## Values", *(_value_line(c, v) for c, v in shown)]))
    content = "\n\n".join(blocks) + "\n"
    digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
    return TableCard(
        address=card_address(source_name, obj.object),
        title=f"{table} (live table of {source_name})",
        description=description,
        content=content,
        tags=(CARD_TAG, f"live:{source_name}"),
        metadata={
            "source_kind": "live_table",
            "source_revision": digest,
            "live_source": source_name,
            "live_source_id": source_id,
            "live_object": obj.object,
            "comment_coverage": f"{commented}/{len(columns)}",
        },
        digest=digest,
    )


def _clip(text: str, most: int) -> str:
    """`text` on one line, cut to `most` at a word, '…' marking the cut."""
    flat = " ".join(text.split())
    if len(flat) <= most:
        return flat
    cut = flat[: most - 1]
    if (space := cut.rfind(" ")) > 0:
        cut = cut[:space]
    return cut.rstrip() + "…"


def op_line(namespace: str, source_name: str, op: Operation) -> str:
    """An operation's catalogue line: `<ns>/<source>/<op> · live operation — <title>.
    <first sentence of its description> · parameters: <names> · tags: <tags>`, at most
    LINE_MAX characters, the parts left out that it lacks."""
    said = " ".join(
        p
        for p in (
            op.title.rstrip(".") + "." if op.title else "",
            schema_text.first_sentence(op.description, LINE_MAX) if op.description else "",
        )
        if p
    )
    head = f"{namespace}/{source_name}/{op.id} · live operation"
    parts = [f"{head} — {said}" if said else head]
    if op.params:
        parts.append("parameters: " + ", ".join(p.name for p in op.params))
    if op.tags:
        parts.append("tags: " + ", ".join(op.tags))
    return _clip(" · ".join(parts), LINE_MAX)


def drift_text(identifier: str, address: str, obj: str) -> str:
    """The sentence of a call the target refused for a name it no longer knows."""
    return (
        f"{identifier} is not known to the source any more; the schema card {address} lists "
        f"{obj} as of the last check."
    )


def section_for(objects: Sequence[ObjectSchema], identifier: str) -> str | None:
    """The table whose card covers `identifier` as of the last check: the table of that
    name (`<db>.<table>` or `<table>`), else the first whose columns held it; None when
    none did."""
    for obj in objects:
        if identifier in (obj.object, obj.object.rpartition(".")[2]):
            return obj.object
    for obj in objects:
        if any(c.name == identifier for c in obj.columns):
            return obj.object
    return None
