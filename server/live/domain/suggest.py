"""What an ad hoc SQL refusal offers instead: the live source's named operations, the
ones that read the tables the statement names first, and an excerpt of the schema of
the tables it most likely meant, so an agent needs no further lookup.

No I/O.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from server.live.domain.model import Operation
from server.live.domain.schema_text import ObjectSchema, excerpt
from server.live.domain.sqltext import Token, lex_or_empty, qualify, tables_named, words

# not a setting: the operations a refusal lists at most
OPERATIONS_MAX: Final = 3
# not a setting: the tables a refusal's schema excerpt shows at most
EXCERPT_TABLES_MAX: Final = 2
# not a setting: the columns one table's excerpt lists at most
EXCERPT_COLUMNS_MAX: Final = 40
# not a setting: a comment's characters an excerpt keeps at most
EXCERPT_COMMENT_CHARS: Final = 80
# not a setting: the JSON characters of a whole refusal's rewrite, at most
REWRITE_MAX_CHARS: Final = 4_000
# The columns an excerpt is cut to, in turn, while the rewrite is over its bound.
_COLUMN_STEPS: Final = (EXCERPT_COLUMNS_MAX, 20, 10, 5, 0)


@dataclass(frozen=True, slots=True)
class Asked:
    """What a statement names, read once for every suggestion of its refusal."""

    # The tables it reads, as `tables_named` gives them.
    tables: tuple[str, ...]
    # Its words (`words`).
    words: frozenset[str]


def asked(sql: str, tokens: Sequence[Token], default_db: str) -> Asked:
    """What `sql`, lexed as `tokens` (none for text `lex` refuses), names."""
    return Asked(tables_named(tokens, default_db), words(sql))


def operation_tables(ops: Iterable[Operation], default_db: str) -> dict[str, frozenset[str]]:
    """The lower-case `db.table` names each of `ops` reads, as `tables_named` gives them,
    a view operation's view included, by operation id. An operation's statement may be as
    long as an ad hoc one, so a caller reads them once per approved spec."""
    out: dict[str, frozenset[str]] = {}
    for op in ops:
        tables = set(tables_named(lex_or_empty(op.body.get("sql", ""), strict=False), default_db))
        if (view := op.body.get("view")) is not None:
            tables.add(qualify(view, default_db).lower())
        out[op.id] = frozenset(tables)
    return out


def rank_operations(
    statement: Asked, ops: Sequence[Operation], tables: Mapping[str, frozenset[str]]
) -> list[Operation]:
    """`ops`, those that read more of the tables the statement names first (`tables`: each
    operation's, by id, from `operation_tables`), then those whose id, title, description
    and tags share more words with it, then by id."""
    named = set(statement.tables)

    def key(op: Operation) -> tuple[int, int, str]:
        text = " ".join([op.id, op.title, op.description, *op.tags])
        return (-len(named & tables[op.id]), -len(statement.words & words(text)), op.id)

    return sorted(ops, key=key)


def excerpt_tables(
    statement: Asked, first_tables: Iterable[str], objects: Sequence[str]
) -> list[str]:
    """The allowed tables an excerpt shows, as `objects` names them: those the statement
    names, then `first_tables`, those the first suggested operation reads, then the rest
    of `objects` by name; the first `EXCERPT_TABLES_MAX` distinct ones."""
    by_lower = {o.lower(): o for o in objects}
    named = [*statement.tables, *sorted(first_tables)]
    out = dict.fromkeys(by_lower[t] for t in named if t in by_lower)
    out |= dict.fromkeys(sorted(objects))
    return list(out)[:EXCERPT_TABLES_MAX]


def _chars(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")))


def bounded_rewrite(
    base: Mapping[str, Any],
    operations: Sequence[Mapping[str, Any]],
    objects: Sequence[ObjectSchema],
) -> dict[str, Any]:
    """`base` with the `operations` and the schema `excerpt` of `objects`, within
    `REWRITE_MAX_CHARS` of JSON: the excerpt lists fewer columns first, then leaves out
    its second table, then its first, and only then are operations left out, from the
    last."""
    for kept in range(len(operations), -1, -1):
        for shown in range(len(objects), -1, -1):
            for columns in _COLUMN_STEPS if shown else (0,):
                out = {
                    **base,
                    "operations": list(operations[:kept]),
                    "excerpt": [
                        excerpt(o, max_columns=columns, comment_chars=EXCERPT_COMMENT_CHARS)
                        for o in objects[:shown]
                    ],
                }
                if _chars(out) <= REWRITE_MAX_CHARS:
                    return out
    return {**base, "operations": [], "excerpt": []}
