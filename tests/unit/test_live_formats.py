"""A live call's rows in its format: objects (the default), a table whose shared columns
are lifted into `constants`, or csv. Each rendering carries the same rows, `table` is the
smaller, and `row_sizes` is exactly what each row adds to the reply as the reply budget
measures it."""

from __future__ import annotations

import csv
import io
import json
from pathlib import Path
from typing import Any

import pytest

from server.code.domain import units
from server.live.api.models import LiveCallIn, LiveQueryInput
from server.live.domain import formats
from server.live.domain.jsonrows import row_text, rows_sha256
from server.live.domain.model import ResultTable

_REFERENCE = Path(__file__).resolve().parents[1] / "fixtures/live/reference_results.json"
_RESULTS: list[dict[str, Any]] = json.loads(_REFERENCE.read_text())["results"]
_FORMATS: tuple[formats.Format, ...] = ("objects", "table", "csv")


def _table(columns: Any, rows: Any) -> ResultTable:
    held = tuple(tuple(r) for r in rows)
    return ResultTable(
        columns=tuple((str(n), str(t)) for n, t in columns),
        rows=held,
        total=len(held),
        total_exact=True,
        sizes=tuple(len(row_text(r)) for r in held),
        rows_sha256=rows_sha256(held),
    )


def _reference(name: str) -> ResultTable:
    [found] = [r for r in _RESULTS if r["name"] == name]
    return _table(found["columns"], found["rows"])


def _rendered(table: ResultTable, fmt: formats.Format, inline: int) -> formats.Rendered:
    constants = formats.constants_of(table) if fmt == "table" else {}
    return formats.render(table, fmt, inline, constants)


def _reply(r: formats.Rendered) -> int:
    return units.reply_chars({"rows": r.rows, "constants": r.constants})


def _rebuilt(table: ResultTable, r: formats.Rendered) -> list[list[Any]]:
    """A table rendering's rows with its constants put back at their places."""
    constants = r.constants or {}
    rows: list[list[Any]] = []
    for kept in r.rows or []:
        values = iter(kept)
        rows.append([constants[n] if n in constants else next(values) for n, _ in table.columns])
    return rows


def test_the_reference_set_holds_each_shape() -> None:
    names = {r["name"] for r in _RESULTS}
    assert len(_RESULTS) >= 6
    assert {"time_series", "logs_constant_service", "wide_accounts", "sparse"} <= names
    assert {len(r["rows"]) for r in _RESULTS} >= {0, 1}


def test_objects_are_one_mapping_per_row_keyed_by_column() -> None:
    table = _reference("single_row")
    r = _rendered(table, "objects", 1)
    assert r.rows == [{"total": 48213, "since": "2026-01-01T00:00:00Z", "label": "all services"}]
    assert r.constants is None


def test_a_table_lifts_the_columns_every_row_shares() -> None:
    table = _reference("logs_constant_service")
    r = _rendered(table, "table", len(table.rows))
    assert r.constants == {"service": "api", "host": "api-1.example.com"}
    assert isinstance(r.rows, list)
    assert all(len(row) == 3 for row in r.rows)
    assert _rebuilt(table, r) == [list(row) for row in table.rows]


@pytest.mark.parametrize("result", _RESULTS, ids=lambda r: r["name"])
def test_constants_put_back_rebuild_every_row(result: dict[str, Any]) -> None:
    table = _table(result["columns"], result["rows"])
    r = _rendered(table, "table", len(table.rows))
    assert _rebuilt(table, r) == [list(row) for row in table.rows]


def test_a_value_equals_only_its_own_type() -> None:
    table = _table(
        [["a", "Int64"], ["b", "Bool"], ["c", "Nullable(String)"]], [[1, True, None]] * 2
    )
    assert formats.constants_of(table) == {"a": 1, "b": True, "c": None}
    mixed = _table([["a", "Float64"]], [[1], [1.0]])
    assert formats.constants_of(mixed) == {}
    flags = _table([["a", "String"]], [[1], [True]])
    assert formats.constants_of(flags) == {}


def test_one_row_lifts_nothing() -> None:
    table = _reference("single_row")
    assert formats.constants_of(table) == {}
    assert _rendered(table, "table", 1).rows == [list(table.rows[0])]


def test_a_table_whose_every_column_is_shared_keeps_one_empty_row_each() -> None:
    table = _table([["a", "String"], ["b", "UInt8"]], [["x", 1]] * 3)
    r = _rendered(table, "table", 3)
    assert r.rows == [[], [], []] and r.constants == {"a": "x", "b": 1}
    assert _rebuilt(table, r) == [["x", 1]] * 3


def test_csv_quotes_commas_quotes_and_line_breaks() -> None:
    table = _table(
        [
            ["id", "UInt64"],
            ["text", "String"],
            ["n", "Nullable(Float64)"],
            ["tags", "Array(String)"],
        ],
        [
            [1, "plain", 1.5, ["a"]],
            [2, "with, comma", None, []],
            [3, 'say "hi"', 0.25, ["x", "y"]],
            [4, "two\nlines", -2, []],
            [5, "carriage\rreturn", None, []],
        ],
    )
    text = _rendered(table, "csv", 5).rows
    assert isinstance(text, str)
    assert text.splitlines()[0] == "id,text,n,tags"
    assert '2,"with, comma",,[]\n' in text
    assert '3,"say ""hi""",0.25,"[""x"",""y""]"\n' in text
    parsed = list(csv.reader(io.StringIO(text, newline="")))
    assert parsed == [
        ["id", "text", "n", "tags"],
        ["1", "plain", "1.5", '["a"]'],
        ["2", "with, comma", "", "[]"],
        ["3", 'say "hi"', "0.25", '["x","y"]'],
        ["4", "two\nlines", "-2", "[]"],
        ["5", "carriage\rreturn", "", "[]"],
    ]


def test_csv_quotes_a_row_of_one_empty_cell() -> None:
    table = _table([["note", "Nullable(String)"]], [[None], [""]])
    text = _rendered(table, "csv", 2).rows
    assert text == 'note\n""\n""\n'
    assert list(csv.reader(io.StringIO(str(text), newline=""))) == [["note"], [""], [""]]


def test_an_unset_format_is_objects() -> None:
    call = LiveCallIn(op="team/events/daily", params={})
    assert call.format == "objects"
    page = LiveQueryInput(org="acme", handle="lh_t5m2k0_" + "0" * 32)
    assert page.format == "objects"


def test_a_table_needs_well_under_the_characters_of_objects() -> None:
    sizes: dict[str, int] = {}
    for fmt in ("objects", "table"):
        sizes[fmt] = sum(
            _reply(_rendered(t, fmt, len(t.rows)))
            for t in (_table(r["columns"], r["rows"]) for r in _RESULTS)
        )
    assert sizes["table"] <= 0.70 * sizes["objects"], sizes


@pytest.mark.parametrize("fmt", _FORMATS)
@pytest.mark.parametrize("result", _RESULTS, ids=lambda r: r["name"])
def test_row_sizes_are_what_each_row_adds_to_the_reply(
    result: dict[str, Any], fmt: formats.Format
) -> None:
    table = _table(result["columns"], result["rows"])
    constants = formats.constants_of(table) if fmt == "table" else {}
    sizes = formats.row_sizes(table, fmt, constants)
    assert len(sizes) == len(table.rows)
    empty = _reply(formats.render(table, fmt, 0, constants))
    for n in range(len(table.rows) + 1):
        added = _reply(formats.render(table, fmt, n, constants)) - empty
        assert added == sum(sizes[:n]), (n, fmt)


def test_row_sizes_count_escaped_text_in_csv() -> None:
    table = _table([["s", "String"]], [['quote " and \\ slash'], ["naïve ✓"], ["tab\there"]])
    sizes = formats.row_sizes(table, "csv", {})
    empty = _reply(formats.render(table, "csv", 0, {}))
    assert _reply(formats.render(table, "csv", 3, {})) - empty == sum(sizes)
