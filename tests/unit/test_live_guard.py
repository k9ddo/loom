"""The target's plan of an ad hoc statement passes only when every table it reads is
allowed, each read of a table with a required filter filters on that column in the query
that reads it, and no table function or by-name lookup appears; a plan the guard cannot
read refuses. The plan is judged line by line as it arrives, and the first refusal ends
the reading. The plans are `tests/fixtures/live/query_trees/`, captured from the oldest
and newest supported ClickHouse (`tests.fixtures.live.capture_trees`)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path

import pytest

from server.live.domain import guard
from server.live.domain.guard import GuardPass, GuardRefusal

TREES = Path(__file__).resolve().parents[1] / "fixtures" / "live" / "query_trees"
ALLOWED = frozenset({"db.events", "db.daily"})
REQUIRED = {"db.events": "day"}

# Case: the verdict on every version's plan of it.
EXPECTED: dict[str, GuardPass | GuardRefusal] = {
    "table_function": GuardRefusal("table_function", "numbers"),
    "table_function_after_alias": GuardRefusal("table_function", "numbers"),
    "parameterized_view": GuardRefusal("table_function", "db.by_service"),
    "dict_get": GuardRefusal("by_name_lookup", "dictGetString"),
    "join_get": GuardRefusal("by_name_lookup", "joinGet"),
    "get_setting": GuardRefusal("by_name_lookup", "getSetting"),
    "current_user": GuardRefusal("connection_detail", "currentUser"),
    "table_not_allowed": GuardRefusal("table_not_allowed", "db.private_notes"),
    "select_one": GuardPass(frozenset()),
    "filter_where": GuardPass(frozenset({"db.events"})),
    "filter_prewhere": GuardPass(frozenset({"db.events"})),
    "filter_join_on": GuardPass(frozenset({"db.events", "db.daily"})),
    "filter_in_cte": GuardPass(frozenset({"db.events"})),
    "filter_join_in_cross_join": GuardPass(frozenset({"db.events", "db.daily"})),
    "filter_join_in_array_join": GuardPass(frozenset({"db.events", "db.daily"})),
    "filter_only_projected": GuardRefusal("required_filter", "db.events", "day"),
    "filter_on_other_table": GuardRefusal("required_filter", "db.events", "day"),
    "filter_on_outer_query": GuardRefusal("required_filter", "db.events", "day"),
    # The quoted alias prints a `PROJECTION COLUMNS` line of its own at the root's indent.
    "alias_line_break": GuardRefusal("unparsed", ""),
}


def _captures() -> list[tuple[str, str]]:
    return sorted((path.name.split(".", 1)[0], path.name) for path in TREES.glob("*.txt"))


def _read(lines: Iterable[str], required: Mapping[str, str] = REQUIRED) -> GuardPass | GuardRefusal:
    reader = guard.PlanReader(allowed=ALLOWED, required=required)
    for line in lines:
        if reader.read(line) is not None:
            break
    return reader.verdict()


def _judge(text: str) -> GuardPass | GuardRefusal:
    return _read(text.split("\n"))


def test_every_case_is_captured_on_two_versions() -> None:
    versions: dict[str, set[str]] = {}
    for case, name in _captures():
        versions.setdefault(case, set()).add(name.split(".", 1)[1])
    assert set(versions) == set(EXPECTED)
    assert all(len(v) == 2 for v in versions.values()), versions


@pytest.mark.parametrize(("case", "name"), _captures())
def test_each_captured_plan_is_judged(case: str, name: str) -> None:
    assert _judge((TREES / name).read_text()) == EXPECTED[case]


def test_a_required_filter_on_a_table_without_one_is_not_asked() -> None:
    text = (TREES / "filter_only_projected.26.12.txt").read_text()
    assert _read(text.split("\n"), required={}) == GuardPass(frozenset({"db.events"}))


@pytest.mark.parametrize(
    "name", ["getSettingOrDefault", "getServerSetting", "getMergeTreeSetting", "current_setting"]
)
def test_every_function_that_reads_a_setting_by_name_is_refused(name: str) -> None:
    text = (TREES / "get_setting.26.12.txt").read_text().replace("getSetting", name)
    assert _judge(text) == GuardRefusal("by_name_lookup", name)


@pytest.mark.parametrize(
    "name",
    [
        "authenticatedUser",
        "pgGetUserById",
        "hostName",
        "FQDN",
        "displayName",
        "tcpPort",
        "getServerPort",
    ],
)
def test_every_function_that_answers_the_login_host_or_port_is_refused(name: str) -> None:
    """The plan names each function by its own name, whatever alias the text used."""
    text = (TREES / "current_user.26.12.txt").read_text().replace("currentUser", name)
    assert _judge(text) == GuardRefusal("connection_detail", name)


def test_a_system_table_other_than_system_one_is_refused() -> None:
    text = (TREES / "table_not_allowed.26.12.txt").read_text()
    other = text.replace("db.private_notes", "system.tables")
    assert _judge(other) == GuardRefusal("table_not_allowed", "system.tables")


_ONE = """QUERY id: 0
  PROJECTION COLUMNS
    1 UInt8
  PROJECTION
    LIST id: 1, nodes: 1
      CONSTANT id: 2, constant_value: UInt64_1, constant_value_type: UInt8
  JOIN TREE
    TABLE id: 3, alias: __table1, table_name: system.one
"""


# Two reads of db.events in one query; the WHERE filters the first on day, and the second
# on `{second}`.
_TWO_READS = """QUERY id: 0
  PROJECTION COLUMNS
    count() UInt64
  PROJECTION
    LIST id: 1, nodes: 1
      FUNCTION id: 2, function_name: count, function_type: aggregate, result_type: UInt64
  JOIN TREE
    CROSS JOIN id: 3
      TABLE EXPRESSION
        TABLE id: 4, alias: __table1, table_name: db.events
      TABLE EXPRESSION
        TABLE id: 5, alias: __table2, table_name: db.events
  WHERE
    FUNCTION id: 6, function_name: equals, function_type: ordinary, result_type: UInt8
      ARGUMENTS
        LIST id: 7, nodes: 2
          COLUMN id: 8, column_name: day, result_type: Date, source_id: 4
          COLUMN id: 9, column_name: {second}, result_type: Date, source_id: 5
"""


def test_each_read_of_a_table_is_held_to_its_own_filter() -> None:
    assert _judge(_TWO_READS.format(second="day")) == GuardPass(frozenset({"db.events"}))
    refused = _TWO_READS.format(second="service")
    assert _judge(refused) == GuardRefusal("required_filter", "db.events", "day")


def test_a_node_line_holding_a_line_break_is_unparsed() -> None:
    lines = _ONE.split("\n")
    lines[7] += "\n    TABLE id: 9, alias: __table2, table_name: db.events"
    assert _read(lines) == GuardRefusal("unparsed", "")


def test_a_plan_with_no_query_line_is_unparsed() -> None:
    assert _judge("TABLE id: 3, table_name: db.events\n") == GuardRefusal("unparsed", "")
    assert _judge("") == GuardRefusal("unparsed", "")


def test_a_node_line_naming_a_key_twice_is_unparsed() -> None:
    forged = _ONE.replace(
        "alias: __table1, table_name: system.one",
        "alias: x, table_name: db.private_notes, table_name: system.one",
    )
    assert _judge(forged) == GuardRefusal("unparsed", "")


def test_a_second_root_is_unparsed() -> None:
    assert _judge(_ONE + _ONE) == GuardRefusal("unparsed", "")


@pytest.mark.parametrize(
    "forged",
    [
        # A header at the root's indent would end the root and hide every line after it.
        _ONE.replace("  JOIN TREE\n", "PROJECTION COLUMNS\n  JOIN TREE\n"),
        _ONE.replace("  JOIN TREE\n", "  JOIN TREE\nPROJECTION COLUMNS\n"),
        _ONE.replace("  JOIN TREE\n", "  NOT A SECTION\n  JOIN TREE\n"),
        "  PROJECTION\n" + _ONE,
    ],
)
def test_a_line_out_of_the_plans_shape_is_unparsed(forged: str) -> None:
    assert _judge(forged) == GuardRefusal("unparsed", "")


def test_a_sort_expression_header_may_name_its_expression() -> None:
    text = _ONE + (
        "  ORDER BY\n"
        "    LIST id: 4, nodes: 1\n"
        "      SORT id: 5, sort_direction: ASCENDING, with_fill: 0\n"
        "        EXPRESSION n\n"
        "          CONSTANT id: 6, constant_value: UInt64_1, constant_value_type: UInt8\n"
    )
    assert _judge(text) == GuardPass(frozenset())


@pytest.mark.parametrize(
    "refusal",
    [
        GuardRefusal("required_filter", "db.events", "day"),
        GuardRefusal("syntax", "a $ outside a heredoc", pos=12),
    ],
)
def test_a_refusal_reads_back_from_a_legs_detail(refusal: GuardRefusal) -> None:
    assert GuardRefusal.of_detail(refusal.detail()) == refusal
    assert GuardRefusal.of_detail({"rule": "drop_table", "pos": "x"}) == GuardRefusal(
        "unparsed", ""
    )


def test_projection_column_lines_are_data_never_nodes() -> None:
    forged = _ONE.replace(
        "    1 UInt8\n",
        "    1 UInt8\n    TABLE_FUNCTION id: 9, table_function_name: url UInt8\n",
    )
    assert _judge(forged) == GuardPass(frozenset())


def test_an_unknown_node_kind_is_read_and_left_alone() -> None:
    text = _ONE.replace("  JOIN TREE\n", "  INTERPOLATE\n    NEWKIND id: 7, x: y\n  JOIN TREE\n")
    assert _judge(text) == GuardPass(frozenset())


def test_the_first_refusal_ends_the_reading() -> None:
    """A refused line is the verdict: the lines after it are not read, so a plan that
    would close well never outweighs it."""
    reader = guard.PlanReader(allowed=ALLOWED, required=REQUIRED)
    refusal = GuardRefusal("table_not_allowed", "db.private_notes")
    for line in _ONE.replace("system.one", "db.private_notes").split("\n"):
        reader.read(line)
    assert reader.read("  WHERE") == refusal
    assert reader.verdict() == refusal


def test_a_missing_filter_refuses_once_its_query_ends() -> None:
    """A filter is printed after the table it filters, so a read waits for the end of its
    query: the next line at the query's indent, or the plan's end."""
    reader = guard.PlanReader(allowed=ALLOWED, required=REQUIRED)
    for line in _TWO_READS.format(second="service").split("\n"):
        assert reader.read(line) is None
    assert reader.verdict() == GuardRefusal("required_filter", "db.events", "day")
