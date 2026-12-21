"""The second half of the ad hoc SQL guard: the target's own plan of a statement
(`EXPLAIN QUERY TREE`) judged line by line as the target sends it (`PlanReader`). A
statement passes when every table it reads is one the live source allows, each read of a
table with a required filter filters on that column in the query that reads it, and it
reads no table function and calls no function that looks a table, dictionary or setting
up by name or answers the source's login, host or port.

The guard is defence in depth: the database user's grants and pinned limits stay the
boundary. A plan text this module cannot read refuses.

No I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Final, cast

from server.live.domain.outcomes import GUARD_SENTENCES, GuardRule

# Functions that reach a table, a dictionary, a setting or a file by a name in their
# arguments, which no allowed-table check sees.
BY_NAME_FUNCTIONS: Final = frozenset(
    {
        "joinget",
        "joingetornull",
        "dicthas",
        "dictisin",
        "getmacro",
        "current_setting",
        "hascolumnintable",
        "globalvariable",
        "catboostevaluate",
        "file",
    }
)
# dictGet and its family (dictGetString, dictGetOrDefault, dictGetHierarchy, ...), and
# each function that reads a setting by name (getSetting, getSettingOrDefault,
# getServerSetting, getMergeTreeSetting), those a later release adds included.
BY_NAME_PREFIXES: Final = ("dictget", "getsetting", "getserversetting", "getmergetreesetting")
# Functions that answer the live source's login, host or port, which `live.source.list`
# shows to admins only, under each name ClickHouse knows them by.
CONNECTION_FUNCTIONS: Final = frozenset(
    {
        "currentuser",
        "current_user",
        "session_user",
        "user",
        "authenticateduser",
        "authuser",
        "pggetuserbyid",
        "pg_get_userbyid",
        "hostname",
        "fqdn",
        "fullhostname",
        "displayname",
        "tcpport",
        "getserverport",
    }
)
# The table a SELECT with no FROM reads.
IMPLICIT_TABLES: Final = frozenset({"system.one"})
# Lines under this header are a query's output columns, written as the statement names
# them: data, never nodes.
_DATA_SECTION: Final = "PROJECTION COLUMNS"
# The section headers the plan's nodes print, as ClickHouse 26.8 to 26.12 write them. A
# sort's or an interpolation's `EXPRESSION` may name its expression after the word.
_SECTIONS: Final = frozenset(
    {
        "ARGUMENTS",
        "CORRELATED COLUMNS",
        "EXPRESSION",
        "FILL FROM",
        "FILL STALENESS",
        "FILL STEP",
        "FILL TO",
        "FRAME BEGIN OFFSET",
        "FRAME END OFFSET",
        "GROUP BY",
        "HAVING",
        "INTERPOLATE",
        "INTERPOLATE_EXPRESSION",
        "JOIN EXPRESSION",
        "JOIN EXPRESSIONS",
        "JOIN TREE",
        "LEFT TABLE EXPRESSION",
        "LIMIT",
        "LIMIT BY",
        "LIMIT BY LIMIT",
        "LIMIT BY OFFSET",
        "OFFSET",
        "ORDER BY",
        "PARAMETERS",
        "PARTITION BY",
        "PREWHERE",
        "PROJECTION",
        _DATA_SECTION,
        "QUALIFY",
        "QUERIES",
        "RIGHT TABLE EXPRESSION",
        "TABLE EXPRESSION",
        "WHERE",
        "WINDOW",
        "WITH",
    }
)
_NAMED_SECTION: Final = "EXPRESSION "
# A node's kind is one upper-case word, or `CROSS JOIN`.
_NODE_LINE: Final = re.compile(r"(CROSS JOIN|[A-Z][A-Z_]*) (id: \d+(?:, .*)?)$")
# Each pair runs to the next ", key: ".
_PAIRS: Final = re.compile(r", (?=[a-z_]+: )")
_FILTER_SECTIONS: Final = frozenset({"WHERE", "PREWHERE"})
# The nodes a join tree nests tables and joins in, and the sections they hold them under.
_JOIN_KINDS: Final = frozenset({"JOIN", "CROSS JOIN", "ARRAY_JOIN"})
_TABLE_SECTIONS: Final = frozenset(
    {"LEFT TABLE EXPRESSION", "RIGHT TABLE EXPRESSION", "TABLE EXPRESSION"}
)


@dataclass(frozen=True, slots=True)
class GuardPass:
    # The allowed tables the statement reads, the implicit one left out.
    tables: frozenset[str]


@dataclass(frozen=True, slots=True)
class GuardRefusal:
    """A rule of the guard that an ad hoc statement broke, in its text or in its plan."""

    rule: GuardRule
    subject: str
    # A required filter's column.
    column: str = ""
    # The character of the statement the text's rule found, or a syntax error's.
    pos: int = 0

    def detail(self) -> dict[str, str]:
        """The refusal as a leg's `detail`, which holds text only; `of_detail` reads it
        back."""
        return {
            "rule": self.rule,
            "subject": self.subject,
            "column": self.column,
            "pos": str(self.pos),
        }

    @classmethod
    def of_detail(cls, detail: Mapping[str, str]) -> GuardRefusal:
        """The refusal a leg's `detail` holds; a rule the guard does not name reads as
        `unparsed`."""
        rule = detail.get("rule", "")
        pos = detail.get("pos", "")
        return cls(
            cast(GuardRule, rule) if rule in GUARD_SENTENCES else "unparsed",
            detail.get("subject", ""),
            detail.get("column", ""),
            int(pos) if pos.isdigit() else 0,
        )


def function_rule(name: str) -> GuardRule | None:
    """The rule a call of function `name` breaks, whatever its case: a lookup by name, or
    an answer of the live source's login, host or port; None for any other function."""
    lower = name.lower()
    if lower in BY_NAME_FUNCTIONS or lower.startswith(BY_NAME_PREFIXES):
        return "by_name_lookup"
    return "connection_detail" if lower in CONNECTION_FUNCTIONS else None


def _attrs(text: str) -> dict[str, str] | None:
    """The `key: value` pairs of a node line after its kind; None when a key repeats,
    which only a name written to look like a pair can do."""
    out: dict[str, str] = {}
    for pair in _PAIRS.split(text):
        key, _, value = pair.partition(": ")
        if key in out:
            return None
        out[key] = value
    return out


def _section(line: str) -> bool:
    return line in _SECTIONS or line.startswith(_NAMED_SECTION)


_UNPARSED: Final = GuardRefusal("unparsed", "")


@dataclass(slots=True, eq=False)
class _Query:
    """A QUERY node of the plan while it is open."""

    # The node id of each read of a table with a required filter, by table.
    reads: dict[str, list[str]] = field(default_factory=dict)
    # (column, source id) of each COLUMN on a required column under the query's WHERE,
    # PREWHERE or the join condition of a join in its join tree, a subquery's included.
    filters: set[tuple[str, str]] = field(default_factory=set)


@dataclass(frozen=True, slots=True)
class _Node:
    """A node on the open path from the plan's root: what the nodes under it inherit."""

    kind: str
    # Its own when a QUERY, else the nearest one above it.
    query: _Query | None
    # The query whose join tree holds it: directly, or in a join's table expression.
    joined: _Query | None
    # The queries whose WHERE, PREWHERE or join condition holds it.
    filtering: tuple[_Query, ...]

    def child(self, kind: str, section: str) -> _Node:
        """The node of `kind` under this one, below the header `section` ('' for none)."""
        own = self.query if self.kind == "QUERY" else None
        joined = scope = None
        if own is not None:
            joined = own if section == "JOIN TREE" else None
            scope = own if section in _FILTER_SECTIONS else None
        elif self.kind in _JOIN_KINDS:
            joined = self.joined if section in _TABLE_SECTIONS else None
            scope = self.joined if self.kind == "JOIN" and section == "JOIN EXPRESSION" else None
        return _Node(
            kind,
            _Query() if kind == "QUERY" else self.query,
            joined,
            self.filtering if scope is None else (*self.filtering, scope),
        )


class PlanReader:
    """The guard's verdict on the plan of a statement, read one line at a time as the
    target sends it, so a plan is judged without being held: only the open path from the
    root to the last line is kept, with each open query's reads that need a filter and
    the filters it holds on their columns. The first refusal ends the reading.

    Indentation builds the tree: a line `<KIND> id: <n>, key: value, …` is a node, a known
    section header (`_SECTIONS`) holds the deeper lines under it, and the lines under
    `PROJECTION COLUMNS` are skipped as data. A table function, a by-name lookup or a
    table the live source does not allow refuses at its line; a read of a table with a
    required filter refuses when its query ends with no filter on the column under the
    query's WHERE, PREWHERE or the join condition of a join in its join tree, matched by
    the read's node id, so a filter on another table or on an outer query does not count.
    The plan refuses as `unparsed` when its first line is no node, a later line is no
    deeper than it, a line is neither a node nor a known header, a node line names one
    key twice, or no QUERY node is found."""

    def __init__(self, *, allowed: frozenset[str], required: Mapping[str, str]) -> None:
        self._allowed = allowed
        self._required = required
        # Each required column, to itself: a filter on it keeps one string of its name.
        self._columns = {c: c for c in required.values()}
        self._tables: set[str] = set()
        # (indent, the section header, or '' for a node, and the nearest node at or above
        # it), outermost first. No line under the data section is pushed, so while they
        # last it is the top.
        self._path: list[tuple[int, str, _Node]] = []
        self._rooted = False
        self._queried = False
        self._refusal: GuardRefusal | None = None

    def read(self, line: str) -> GuardRefusal | None:
        """Judge the plan's next line: the refusal the lines read so far hold, after which
        every later line is ignored."""
        if self._refusal is None:
            self._refusal = self._line(line)
        return self._refusal

    def verdict(self) -> GuardPass | GuardRefusal:
        """The verdict on the plan once its last line is read."""
        if self._refusal is None:
            self._refusal = self._close(0) or (None if self._queried else _UNPARSED)
        return self._refusal or GuardPass(frozenset(self._tables - IMPLICIT_TABLES))

    def _line(self, line: str) -> GuardRefusal | None:
        content = line.lstrip(" ")
        stripped = content.rstrip()
        if not stripped:
            return None
        indent = len(line) - len(content)
        if (refusal := self._close(indent)) is not None:
            return refusal
        if self._rooted and not self._path:
            return _UNPARSED
        top = self._path[-1] if self._path else None
        if top is not None and top[1] == _DATA_SECTION:
            return None
        match = _NODE_LINE.match(stripped)
        if match is None:
            if top is None or not _section(stripped):
                return _UNPARSED
            self._path.append((indent, stripped, top[2]))
            return None
        attrs = _attrs(match.group(2))
        if attrs is None:
            return _UNPARSED
        kind = match.group(1)
        if top is None:
            self._rooted = True
            node = _Node(kind, _Query() if kind == "QUERY" else None, None, ())
        else:
            node = top[2].child(kind, top[1])
        self._queried = self._queried or kind == "QUERY"
        self._path.append((indent, "", node))
        return self._judge(node, attrs)

    def _judge(self, node: _Node, attrs: Mapping[str, str]) -> GuardRefusal | None:
        """The refusal one node's line holds, noting a read that needs a filter in its
        query and a filter on a required column in each query it filters."""
        if node.kind == "TABLE_FUNCTION":
            return GuardRefusal("table_function", attrs.get("table_function_name", ""))
        if node.kind == "FUNCTION":
            name = attrs.get("function_name", "")
            if (rule := function_rule(name)) is not None:
                return GuardRefusal(rule, name)
        elif node.kind == "TABLE":
            table = attrs.get("table_name", "")
            if table not in self._allowed and table not in IMPLICIT_TABLES:
                return GuardRefusal("table_not_allowed", table)
            self._tables.add(table)
            if self._required.get(table):
                # A read outside every query is no plan ClickHouse prints.
                if node.query is None:
                    return _UNPARSED
                node.query.reads.setdefault(table, []).append(attrs["id"])
        elif (
            node.kind == "COLUMN"
            and node.filtering
            and (column := self._columns.get(attrs.get("column_name", ""))) is not None
        ):
            pair = (column, attrs.get("source_id", ""))
            for query in node.filtering:
                query.filters.add(pair)
        return None

    def _close(self, indent: int) -> GuardRefusal | None:
        """Leave each open line at `indent` or deeper: a query left refuses when a read of
        a table in it has no filter on the required column."""
        while self._path and self._path[-1][0] >= indent:
            _, header, node = self._path.pop()
            if header or node.kind != "QUERY" or node.query is None:
                continue
            filters = node.query.filters
            for table, ids in node.query.reads.items():
                column = self._required[table]
                if any((column, i) not in filters for i in ids):
                    return GuardRefusal("required_filter", table, column)
        return None
