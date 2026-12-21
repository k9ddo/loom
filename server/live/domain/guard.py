"""The second half of the ad hoc SQL guard: the target's own plan of a statement
(`EXPLAIN QUERY TREE`) read as a tree and judged. A statement passes when every table it
reads is one the live source allows, each read of a table with a required filter
filters on that column in the query that reads it, and it reads no table function and
calls no function that looks a table, dictionary or setting up by name.

The guard is defence in depth: the database user's grants and pinned limits stay the
boundary. A plan text this module cannot read refuses.

No I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator, Mapping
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


@dataclass(slots=True, eq=False)
class Node:
    # QUERY, TABLE, TABLE_FUNCTION, FUNCTION, COLUMN, JOIN, ...
    kind: str
    # id, table_name, function_name, column_name, source_id, ...
    attrs: dict[str, str]
    # The section header it sits under in its parent; '' at the root.
    section: str
    children: list[Node] = field(default_factory=list)
    parent: Node | None = field(default=None, repr=False)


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


def parse_tree(lines: Iterable[str]) -> Node | None:
    """The plan, one row of it a line, as a tree. Indentation builds it: a line
    `<KIND> id: <n>, key: value, …` is a node, a known section header (`_SECTIONS`) holds
    the deeper lines under it, and the lines under `PROJECTION COLUMNS` are skipped as
    data. None, so that the plan refuses, when the first line is no node, a later line is
    no deeper than it, a line is neither a node nor a known header, a node line names one
    key twice, or no QUERY node is found."""
    root: Node | None = None
    found_query = False
    # (indent, node or section header, the nearest node at or above it), outermost first.
    # No line under the data section is pushed, so while they last it is the top.
    stack: list[tuple[int, Node | str, Node | None]] = []
    for line in lines:
        content = line.lstrip(" ")
        stripped = content.rstrip()
        if not stripped:
            continue
        indent = len(line) - len(content)
        while stack and stack[-1][0] >= indent:
            stack.pop()
        if root is not None and not stack:
            return None
        top = stack[-1] if stack else None
        if top is not None and top[1] == _DATA_SECTION:
            continue
        owner = top[2] if top is not None else None
        match = _NODE_LINE.match(stripped)
        if match is None:
            if root is None or not _section(stripped):
                return None
            stack.append((indent, stripped, owner))
            continue
        attrs = _attrs(match.group(2))
        if attrs is None:
            return None
        section = top[1] if top is not None and isinstance(top[1], str) else ""
        node = Node(match.group(1), attrs, section, parent=owner)
        if owner is not None:
            owner.children.append(node)
        else:
            root = node
        found_query = found_query or node.kind == "QUERY"
        stack.append((indent, node, node))
    return root if found_query else None


def walk(node: Node) -> Iterator[Node]:
    """`node` and every node under it, depth first, without recursion."""
    pending = [node]
    while pending:
        n = pending.pop()
        yield n
        pending.extend(reversed(n.children))


def _joins(query: Node) -> Iterator[Node]:
    """The JOIN nodes of `query`'s own join tree, those nested in a join, a cross join or
    an ARRAY JOIN's table expression included, never those of a subquery."""
    pending = [n for n in query.children if n.section == "JOIN TREE"]
    while pending:
        n = pending.pop()
        if n.kind == "JOIN":
            yield n
        if n.kind in _JOIN_KINDS:
            pending.extend(c for c in n.children if c.section in _TABLE_SECTIONS)


def _filters(query: Node) -> frozenset[tuple[str, str]]:
    """The (column name, source id) of each COLUMN under `query`'s WHERE or PREWHERE, or
    under the join condition of a join in its join tree: what a read of a table in that
    query filters on. A filter on a subquery's output names the subquery as its source,
    so it never counts for the table the subquery reads."""
    scopes = [n for n in query.children if n.section in _FILTER_SECTIONS]
    scopes += [c for j in _joins(query) for c in j.children if c.section == "JOIN EXPRESSION"]
    return frozenset(
        (n.attrs.get("column_name", ""), n.attrs.get("source_id", ""))
        for scope in scopes
        for n in walk(scope)
        if n.kind == "COLUMN"
    )


def judge(
    tree: Node | None, *, allowed: frozenset[str], required: Mapping[str, str]
) -> GuardPass | GuardRefusal:
    """Whether the planned statement `tree` may run on a live source whose tables are
    `allowed` and whose `required` filters are `{table: column}`: the first table
    function, by-name lookup, table not allowed or required filter missing, in plan
    order, refuses; a plan that could not be read refuses as `unparsed`. Each query's
    filters are read once, for its first table with a required filter."""
    if tree is None:
        return GuardRefusal("unparsed", "")
    tables: set[str] = set()
    filters: dict[Node, frozenset[tuple[str, str]]] = {}
    # Depth first, each node with the query it sits in.
    pending: list[tuple[Node, Node | None]] = [(tree, None)]
    while pending:
        n, query = pending.pop()
        if n.kind == "TABLE_FUNCTION":
            return GuardRefusal("table_function", n.attrs.get("table_function_name", ""))
        if n.kind == "FUNCTION":
            name = n.attrs.get("function_name", "")
            if name.lower() in BY_NAME_FUNCTIONS or name.lower().startswith(BY_NAME_PREFIXES):
                return GuardRefusal("by_name_lookup", name)
        if n.kind == "TABLE":
            table = n.attrs.get("table_name", "")
            if table not in allowed and table not in IMPLICIT_TABLES:
                return GuardRefusal("table_not_allowed", table)
            tables.add(table)
            if column := required.get(table):
                if query is not None and query not in filters:
                    filters[query] = _filters(query)
                if query is None or (column, n.attrs["id"]) not in filters[query]:
                    return GuardRefusal("required_filter", table, column)
        inner = n if n.kind == "QUERY" else query
        pending.extend((c, inner) for c in reversed(n.children))
    return GuardPass(frozenset(tables - IMPLICIT_TABLES))
