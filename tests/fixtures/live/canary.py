"""Where a canary value may not be: every text column of every Loom table, outside the
tables a test allows, the log records a test captured, and the spans it exported."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from typing import Any

# Engines that hold no rows of their own to scan.
_NO_ROWS = ("View", "MaterializedView", "Dictionary", "Null", "LiveView", "WindowView")


def text_columns(
    ch: Any, databases: Sequence[str] = ("loom", "loom_telemetry")
) -> dict[str, list[str]]:
    """Each table's columns whose type holds text, by `<database>.<table>`."""
    result = ch.query(
        "SELECT c.database, c.table, groupArray(c.name) FROM system.columns AS c "
        "INNER JOIN system.tables AS t ON t.database = c.database AND t.name = c.table "
        "WHERE c.database IN {dbs:Array(String)} AND c.type LIKE '%String%' "
        "AND t.engine NOT IN {skip:Array(String)} GROUP BY c.database, c.table",
        parameters={"dbs": list(databases), "skip": list(_NO_ROWS)},
    )
    return {f"{db}.{table}": list(names) for db, table, names in result.result_rows}


def tables_holding(ch: Any, canary: str, *, skip: Iterable[str] = ()) -> list[str]:
    """The tables a row of which holds `canary` in a text column, nested ones included."""
    left_out = set(skip)
    found = []
    for table, names in sorted(text_columns(ch).items()):
        if table in left_out:
            continue
        where = " OR ".join(f"position(toString(`{n}`), {{c:String}}) > 0" for n in names)
        hits = ch.query(f"SELECT count() FROM {table} WHERE {where}", parameters={"c": canary})
        if hits.result_rows[0][0]:
            found.append(table)
    return found


def _record_text(record: logging.LogRecord) -> str:
    return f"{record.getMessage()} {record.__dict__!r}"


def _span_text(span: Any) -> str:
    events = [(e.name, dict(e.attributes or {})) for e in getattr(span, "events", ())]
    return f"{span.name} {dict(span.attributes or {})!r} {events!r}"


def assert_canary_absent(
    ch: Any,
    canary: str,
    *,
    logs: Iterable[logging.LogRecord],
    spans: Iterable[Any],
    allow: Sequence[str] = ("loom.live_handles",),
) -> None:
    """`canary` is in no Loom table outside `allow`, no captured log record and no span."""
    in_logs = [r.name for r in logs if canary in _record_text(r)]
    assert not in_logs, f"the canary is in log records of {in_logs}"
    in_spans = [s.name for s in spans if canary in _span_text(s)]
    assert not in_spans, f"the canary is in spans {in_spans}"
    in_tables = tables_holding(ch, canary, skip=allow)
    assert not in_tables, f"the canary is in {in_tables}"
