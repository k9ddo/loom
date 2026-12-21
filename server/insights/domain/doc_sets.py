"""Named document sets as an `insights.query` statement reads them: one table per set,
`docs_<name>`, with no text column.

A set travels with its statement as an external table (`external_line`, one JSONEachRow
line a member), or where the analyst user may not read one, as a parameter the
statement's `WITH` unrolls (`param_cte`). Both forms give the same six columns. The
statement the answer reports, and digests, is the caller's SQL headed by one comment
line per set that says what the set selects (`statement_of`), so a digest names the sets
as well as the SQL.

Pure: no I/O.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Any, Literal

from server.knowledge.domain.docset import DocSetRow

# How a request's sets travel: as external tables, or as parameters.
DocSetForm = Literal["external", "parameter"]

# The columns of every `docs_<name>` table, in order, with their types.
DOC_SET_COLUMNS: tuple[tuple[str, str], ...] = (
    ("source_uri", "String"),
    ("title", "String"),
    ("tags", "Array(String)"),
    ("source_link", "String"),
    ("dated_at", "Nullable(DateTime)"),
    ("created_at", "Nullable(DateTime)"),
)
DOC_SET_STRUCTURE = ", ".join(f"{name} {kind}" for name, kind in DOC_SET_COLUMNS)
_TUPLE = f"Array(Tuple({', '.join(kind for _, kind in DOC_SET_COLUMNS)}))"

# The most documents one set holds in the parameter form.
PARAM_MAX_DOCUMENTS = 1_500  # not a setting: what one parameter carries at its byte bound
# The encoded rows of one request's sets together, in bytes; each set has an equal share.
DOC_SETS_MAX_BYTES = 64 * 2**20  # not a setting: bounds a request's memory and its body
# The table a set is read as, without its name.
TABLE_PREFIX = "docs_"
# The set the probe of the forms reads.
PROBE_SET = "probe"

# What a reference skips: a string literal (backslash and doubled-quote escapes), a
# heredoc literal and a comment, each read as one space; a quoted identifier is kept.
_SKIPPED = re.compile(
    r"(?P<skip>'(?:[^'\\]|\\.|'')*'"
    r"|\$(?P<tag>[A-Za-z0-9_]*)\$.*?\$(?P=tag)\$"
    r"|(?:--|#!|# )[^\n]*"
    r"|/\*.*?\*/)"
    r"|`(?:[^`\\]|\\.|``)*`"
    r'|"(?:[^"\\]|\\.|"")*"',
    re.DOTALL,
)
# A set's table right after FROM or JOIN, bare or quoted; a qualified name is another table.
_REFERENCE = re.compile(
    r"(?<![A-Za-z0-9_])(?i:FROM|JOIN)\s+(?P<q>[`\"]?)"
    + TABLE_PREFIX
    + r"(?P<name>[a-z][a-z0-9_]{0,30})(?P=q)(?![A-Za-z0-9_.`\"])"
)


def referenced_sets(sql: str) -> frozenset[str]:
    """The `<name>` of every `docs_<name>` table `sql` reads: an identifier right after
    FROM or JOIN, so an alias (`count() AS docs_n`), a column or a CTE's own name
    (`WITH docs_a AS (...)`) is no reference, and a CTE of that name read after FROM is
    one. Literals and comments are skipped; backtick- and double-quoted identifiers
    count. The keywords match in any case and the name's case matters, as it does for a
    table. A comma join (`FROM t, docs_a`) is not read as one."""
    code = _SKIPPED.sub(lambda m: " " if m.group("skip") else m.group(0), sql)
    return frozenset(m.group("name") for m in _REFERENCE.finditer(code))


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return value


def canonical_line(name: str, fields: Mapping[str, Any]) -> str:
    """`-- doc_set <name>: <json>`: the fields a set sent, defaults left out, as one line
    of JSON with sorted keys, ASCII only and times in UTC, so no value can end the
    comment and one set always reads the same."""
    data = {key: _json_value(value) for key, value in fields.items()}
    text = json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return f"-- doc_set {name}: {text}"


def statement_of(sql: str, sets: Mapping[str, Mapping[str, Any]]) -> str:
    """The statement an answer reports and digests: one `canonical_line` per set in name
    order, then `sql`; `sql` itself with no set, so its digest is the SQL's."""
    if not sets:
        return sql
    return "\n".join([*(canonical_line(n, sets[n]) for n in sorted(sets)), sql])


def table(name: str) -> str:
    """The table set `name` is read as."""
    return TABLE_PREFIX + name


def param_cte(name: str) -> str:
    """The `WITH` entry that reads set `name`'s parameter as its table."""
    columns = ", ".join(f"t.{i} AS {col}" for i, (col, _) in enumerate(DOC_SET_COLUMNS, 1))
    return (
        f"{table(name)} AS (SELECT {columns} FROM "
        f"(SELECT arrayJoin({{{table(name)}:{_TUPLE}}}) AS t))"
    )


def param_value(row: DocSetRow) -> tuple[Any, ...]:
    """A member as one tuple of its set's parameter."""
    return (
        row.source_uri,
        row.title,
        list(row.tags),
        row.source_link,
        row.dated_at,
        row.created_at,
    )


def external_line(row: DocSetRow) -> bytes:
    """A member as one JSONEachRow line of its set's external table, newline included;
    times as epoch seconds, so no session time zone reads them."""
    data = {
        "source_uri": row.source_uri,
        "title": row.title,
        "tags": row.tags,
        "source_link": row.source_link,
        "dated_at": row.dated_at,
        "created_at": row.created_at,
    }
    line = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return line.encode("utf-8", "replace") + b"\n"


def external_data(rows: Iterable[DocSetRow]) -> bytes:
    """A set's external table: its members' lines."""
    return b"".join(external_line(r) for r in rows)


def set_byte_share(sets: int) -> int:
    """Each set's share of `DOC_SETS_MAX_BYTES`: a fixed share rather than a pool the
    sets race for, so the same request always cuts the same rows."""
    return DOC_SETS_MAX_BYTES // max(1, sets)


# One member the probe of the forms sends.
PROBE_ROW = DocSetRow(
    source_uri="probe", title="", tags=(), source_link="", dated_at=None, created_at=None
)


def probe_statement(form: DocSetForm) -> str:
    """The statement that reads the probe set in `form`: one row when the form works."""
    count = f"SELECT count() FROM {table(PROBE_SET)}"
    return count if form == "external" else f"WITH {param_cte(PROBE_SET)}\n{count}"


__all__ = [
    "DOC_SETS_MAX_BYTES",
    "DOC_SET_COLUMNS",
    "DOC_SET_STRUCTURE",
    "PARAM_MAX_DOCUMENTS",
    "PROBE_ROW",
    "PROBE_SET",
    "TABLE_PREFIX",
    "DocSetForm",
    "canonical_line",
    "external_data",
    "external_line",
    "param_cte",
    "param_value",
    "probe_statement",
    "referenced_sets",
    "set_byte_share",
    "statement_of",
    "table",
]
