"""An ad hoc statement's text, read as ClickHouse reads it: strings, quoted names,
heredocs and comments are found first, so a `;`, a keyword or a placeholder inside one is
never taken for the statement's own.

`check` is the first half of the ad hoc SQL guard: one statement, of a form that only
reads, with no SETTINGS or FORMAT clause, no query parameter, no table function, by-name
lookup or connection detail that the text names, and no subquery the target runs while it
plans the statement (a scalar one, an EXISTS, an EXPLAIN in brackets), which would read a
table before the plan is judged.
The target's plan of the statement is judged next (`guard.PlanReader`), and the database
user stays the boundary. A named operation's statement is read with the same functions.

No I/O; each function is linear in the text.
"""

from __future__ import annotations

import re
from collections.abc import Container, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Literal

from server.live.domain.guard import GuardRefusal, function_rule

TokenKind = Literal["word", "quoted_ident", "string", "number", "punct", "semicolon", "param"]
Leading = Literal[
    "select",
    "with",
    "describe",
    "show_tables",
    "show_databases",
    "show_columns",
    "show_create",
    "explain_estimate",
]

# A C0 control character other than tab, line feed and carriage return.
_CONTROL: Final = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
# Digits with a `_` only between two of them, as ClickHouse reads a number's.
_DIGITS: Final = r"\d(?:_?\d)*"
# ASCII only, as ClickHouse reads a bare word: a letter that is not ASCII ends one. A
# number that starts with a digit is read whole, never shortened, and a word character
# right after it makes the run one bare word (`1where`, `0x1g`, `1e5x`), as in ClickHouse.
_PLAIN: Final = re.compile(
    r"(?P<space>[ \t\r\n]+)"
    r"|(?P<number>(?>0[xX][0-9a-fA-F](?:_?[0-9a-fA-F])*|0[bB][01](?:_?[01])*"
    rf"|{_DIGITS}(?:\.(?:{_DIGITS})?)?(?:[eE][+-]?{_DIGITS})?)(?!\w)"
    r"|\.\d+(?:[eE][+-]?\d+)?)"
    r"|(?P<word>\w+)"
    r"|(?P<param>\{\s*[^\W\d]\w*\s*:[^{}]*\})",
    re.ASCII,
)
# After a name, a number or a closing bracket ClickHouse reads a `.` as a dot even when a
# digit follows (`t .5where` is the name `t.5where`), never as a number's start.
_DOT_AFTER: Final = frozenset({"word", "quoted_ident", "number"})
# Right after a dot, the digits a number holds, or the run of word characters a name holds.
_AFTER_DOT: Final = re.compile(r"\w+", re.ASCII)
# A heredoc's tag, as ClickHouse reads one: ASCII letters, digits and `_` between two `$`.
_HEREDOC: Final = re.compile(r"\$[0-9A-Za-z_]*\$")
# The rest of a name from a `$` that opens no heredoc, as ClickHouse reads it.
_DOLLAR_NAME: Final = re.compile(r"[\w$]+", re.ASCII)
_BLOCK: Final = re.compile(r"/\*|\*/")
_ENDS: Final = {q: re.compile(rf"[\\{q}]") for q in "'\"`"}
_UNTERMINATED: Final = {
    "'": "an unterminated string",
    '"': "an unterminated quoted name",
    "`": "an unterminated quoted name",
}
_NAMES: Final = ("word", "quoted_ident")
# The words that end a FROM list at its depth: a table reference never follows them.
_CLAUSES: Final = frozenset(
    {
        "WHERE",
        "PREWHERE",
        "GROUP",
        "ORDER",
        "LIMIT",
        "HAVING",
        "UNION",
        "EXCEPT",
        "INTERSECT",
        "SETTINGS",
        "FORMAT",
        "WINDOW",
        "QUALIFY",
        "SELECT",
        "WITH",
        "OFFSET",
    }
)
_OPENS: Final = frozenset({"(", "["})
_CLOSES: Final = frozenset({")", "]"})
_SET_OPERATIONS: Final = frozenset({"UNION", "EXCEPT", "INTERSECT"})
# The words a statement's query opens with; a subquery may also open with its FROM list
# (`(FROM t SELECT …)`).
_QUERY_WORDS: Final = frozenset({"SELECT", "WITH"})
_SUBQUERY_WORDS: Final = _QUERY_WORDS | {"FROM"}
# ClickHouse reads `(EXPLAIN …)` as a query of the `viewExplain` table function and runs
# the EXPLAIN while it plans the statement, wherever the brackets stand.
_EXPLAIN_WORDS: Final = frozenset({"EXPLAIN"})
# The words after a column's WITH (`ORDER BY parallel WITH FILL`): never the second
# statement of a `PARALLEL WITH`.
_WITH_MODIFIERS: Final = frozenset({"FILL", "TOTALS", "ROLLUP", "CUBE", "TIES"})
# The words right before a FROM that an expression holds, never a FROM list's:
# `x IS [NOT] DISTINCT FROM y` and `ORDER BY x WITH FILL FROM y`.
_EXPRESSION_FROMS: Final = (("IS", "DISTINCT"), ("IS", "NOT", "DISTINCT"), ("WITH", "FILL"))
# The words that sort an ORDER BY key: never a format's name.
_ORDERINGS: Final = frozenset({"ASC", "DESC", "ASCENDING", "DESCENDING"})
# The words ClickHouse reads after SHOW CREATE as an access entity's kind before a table's
# name (`SHOW CREATE user` shows the current user's definition): SHOW CREATE TABLE names a
# table spelled as one.
_ACCESS_ENTITIES: Final = frozenset(
    {
        "MASKING",
        "POLICIES",
        "POLICY",
        "PROFILE",
        "PROFILES",
        "QUOTA",
        "QUOTAS",
        "ROLE",
        "ROLES",
        "ROW",
        "SETTINGS",
        "USER",
        "USERS",
    }
)
# Words that are no table, column or operation name: `words` leaves them out.
_KEYWORDS: Final = frozenset(
    {
        "all",
        "and",
        "any",
        "array",
        "asc",
        "between",
        "by",
        "case",
        "cross",
        "desc",
        "describe",
        "distinct",
        "else",
        "end",
        "estimate",
        "explain",
        "final",
        "from",
        "full",
        "global",
        "group",
        "having",
        "ilike",
        "inner",
        "interval",
        "join",
        "left",
        "like",
        "limit",
        "not",
        "null",
        "offset",
        "order",
        "outer",
        "prewhere",
        "right",
        "sample",
        "select",
        "show",
        "tables",
        "then",
        "union",
        "using",
        "when",
        "where",
        "with",
    }
)
_WORD: Final = re.compile(r"[^\W\d]\w*")
# The statement's text a refusal names as its leading words, at most.
_LEADING_CHARS: Final = 64


@dataclass(frozen=True, slots=True)
class Token:
    kind: TokenKind
    # As written: a quoted name or string with its quotes.
    text: str
    # A word upper-cased; any other token as written.
    upper: str
    # The character it starts at.
    pos: int


@dataclass(frozen=True, slots=True)
class Lexed:
    # Comments and whitespace dropped; no trailing `;`.
    tokens: tuple[Token, ...]
    leading: Leading
    # The table a DESCRIBE, SHOW COLUMNS or SHOW CREATE names, unquoted: `<db>.<table>`
    # or `<table>`; as written, quotes and all, when a part holds a dot of its own.
    target: str | None
    # The text without a trailing `;`: what runs.
    statement: str
    # The query the target plans: `statement` without EXPLAIN ESTIMATE for that form.
    body: str


def _closing(text: str, start: int, quote: str) -> int:
    """The end of the quoted text that opens at `start`, past `\\x` escapes and doubled
    quotes; -1 when it never closes."""
    ends = _ENDS[quote]
    at = start + 1
    while (found := ends.search(text, at)) is not None:
        k = found.start()
        if text[k] == "\\" or text.startswith(quote, k + 1):
            at = k + 2
            continue
        return k + 1
    return -1


def _comment_end(text: str, start: int) -> int:
    """The end of the block comment that opens at `start`, nested ones included; -1 when
    it never closes."""
    depth = 0
    for mark in _BLOCK.finditer(text, start):
        depth += 1 if mark.group() == "/*" else -1
        if depth == 0:
            return mark.end()
    return -1


def lex(text: str, *, strict: bool = True) -> tuple[Token, ...] | GuardRefusal:
    """The tokens of `text`, comments and whitespace dropped, or a `syntax` refusal at the
    character of an unterminated string, quoted name, heredoc or comment, a control
    character, a quoted name that holds a line break or a backslash, a `$` that opens
    no heredoc, or a character outside ASCII anywhere but in a string, quoted name,
    heredoc or comment.

    `strict` False reads an admin's named operation, which the target runs to check it
    and whose plan the guard never reads: only an unterminated string, quoted name or
    comment and a control character are refused. A Unicode space between tokens is
    skipped and any other character outside ASCII is punctuation, a quoted name may hold
    a line break or a backslash, and a `$` that opens no heredoc is part of a name.

    ClickHouse reads a bare word in ASCII only, and between tokens it skips Unicode
    spaces (U+00A0, U+3000 and the like) as it skips ASCII ones. Read as punctuation,
    such a space would hide a subquery's `(SELECT` or a call's `name (` from the rules
    that look at the next token, so the text is refused instead.

    The plan's text prints a quoted name as ClickHouse decodes it, `\\n` and `\\x0A` as a
    line break, so a name that could print a line of its own is refused. ClickHouse reads a
    `$` right after a name as part of the name, never as a heredoc's start, so a `$` is
    read only where it starts a token and opens a heredoc that closes.

    A number is read as ClickHouse reads one, so a name never reads as a keyword: a number
    a word character follows is one bare word (`1where`), a `.` right after a name, a
    number or a closing bracket is a dot (`t .5where` is the name `t.5where`), and right
    after a dot only digits are a number (in `t.1. where`, `where` is a name)."""
    if (control := _CONTROL.search(text)) is not None:
        return GuardRefusal("syntax", "a control character", pos=control.start())
    out: list[Token] = []
    at, n = 0, len(text)
    while at < n:
        c = text[at]
        if c in _ENDS:
            end = _closing(text, at, c)
            if end < 0:
                return GuardRefusal("syntax", _UNTERMINATED[c], pos=at)
            raw = text[at:end]
            if strict and c != "'" and "\\" in raw:
                return GuardRefusal("syntax", "a backslash in a quoted name", pos=at)
            if strict and c != "'" and ("\n" in raw or "\r" in raw):
                return GuardRefusal("syntax", "a line break in a quoted name", pos=at)
            out.append(Token("string" if c == "'" else "quoted_ident", raw, raw, at))
            at = end
        elif c == "#" or text.startswith("--", at):
            line_end = text.find("\n", at)
            at = n if line_end < 0 else line_end + 1
        elif text.startswith("/*", at):
            end = _comment_end(text, at)
            if end < 0:
                return GuardRefusal("syntax", "an unterminated comment", pos=at)
            at = end
        elif c == "$":
            glued = at > 0 and (text[at - 1].isalnum() or text[at - 1] == "_")
            tag = None if glued else _HEREDOC.match(text, at)
            if tag is not None and (close := text.find(tag.group(), tag.end())) >= 0:
                end = close + len(tag.group())
                out.append(Token("string", text[at:end], text[at:end], at))
                at = end
            elif not strict and (name := _DOLLAR_NAME.match(text, at)) is not None:
                start = out.pop().pos if glued and out and out[-1].kind == "word" else at
                at = name.end()
                out.append(Token("word", text[start:at], text[start:at].upper(), start))
            else:
                found = "a $ outside a heredoc" if tag is None else "an unterminated heredoc"
                return GuardRefusal("syntax", found, pos=at)
        elif c == ";":
            out.append(Token("semicolon", c, c, at))
            at += 1
        elif not c.isascii():
            if strict:
                return GuardRefusal("syntax", "a character outside ASCII", pos=at)
            if not c.isspace():
                out.append(Token("punct", c, c, at))
            at += 1
        elif c == "." and out and (out[-1].kind in _DOT_AFTER or out[-1].text in _CLOSES):
            out.append(Token("punct", c, c, at))
            at += 1
        elif c.isdigit() and out and out[-1].text == "." and (run := _AFTER_DOT.match(text, at)):
            word = run.group()
            out.append(Token("number" if word.isdigit() else "word", word, word.upper(), at))
            at = run.end()
        elif (plain := _PLAIN.match(text, at)) is not None:
            kind = plain.lastgroup
            word = plain.group()
            if kind == "word":
                out.append(Token("word", word, word.upper(), at))
            elif kind in ("number", "param"):
                out.append(Token(kind, word, word, at))  # type: ignore[arg-type]
            at = plain.end()
        else:
            out.append(Token("punct", c, c, at))
            at += 1
    return tuple(out)


def lex_or_empty(text: str, *, strict: bool = True) -> tuple[Token, ...]:
    """`lex(text, strict=strict)`, or no tokens for text it refuses."""
    tokens = lex(text, strict=strict)
    return () if isinstance(tokens, GuardRefusal) else tokens


def name_of(token: Token) -> str:
    """A word as written, or a quoted name without its quotes, any backslash escape kept as
    written (a strict `lex` refuses a name that holds one)."""
    if token.kind != "quoted_ident":
        return token.text
    quote = token.text[0]
    return token.text[1:-1].replace(quote * 2, quote)


def qualify(name: str, default_db: str) -> str:
    """`name` as `db.table`, an unqualified one in `default_db`; its case kept, as
    ClickHouse matches table names."""
    return name if "." in name else f"{default_db}.{name}"


def _dotted_name(tokens: Sequence[Token], at: int) -> tuple[list[str], int]:
    """The dotted name that starts at `at`, its parts unquoted, and the index after it."""
    parts = [name_of(tokens[at])]
    at += 1
    while at + 1 < len(tokens) and tokens[at].text == "." and tokens[at + 1].kind in _NAMES:
        parts.append(name_of(tokens[at + 1]))
        at += 2
    return parts, at


def _in_dotted_name(tokens: Sequence[Token], at: int) -> bool:
    """Whether the word at `at` is a part of a dotted name, which ClickHouse reads as a
    name whatever it spells (`t.from`, `from.x`)."""
    return (at > 0 and tokens[at - 1].text == ".") or (
        at + 1 < len(tokens) and tokens[at + 1].text == "."
    )


def _table_keyword(tokens: Sequence[Token], at: int) -> bool:
    """Whether the word at `at` is a FROM or a JOIN that a table follows: not an ARRAY
    JOIN's, an expression's (`_EXPRESSION_FROMS`), a word after AS or one of a dotted
    name, any of which ClickHouse may read as a name or an expression."""
    t = tokens[at]
    if t.kind != "word" or _follows(tokens, at, "AS") or _in_dotted_name(tokens, at):
        return False
    if t.upper == "JOIN":
        return not _follows(tokens, at, "ARRAY")
    return t.upper == "FROM" and not any(_follows(tokens, at, *w) for w in _EXPRESSION_FROMS)


def _references(tokens: Sequence[Token]) -> Iterator[int]:
    """The index of each token that may start a table reference, a name or a subquery's
    `(`: the first after a FROM or JOIN of a query at the same depth, and the first after
    a comma of such a FROM list, an ON condition's included. An ARRAY JOIN, and a USING
    list without brackets, hold expressions up to the next JOIN or clause. A query opens
    with SELECT, WITH or its FROM list (`FROM t SELECT …`, after a WITH list too); the
    FROM of an expression (`_EXPRESSION_FROMS`) or of a call (`extract(day FROM ts)`) is
    none, nor is a word of a dotted name (`t.from`).

    The table function rule reads these, so where ClickHouse may read a keyword as a name
    they err towards more references, never fewer: a word after AS (`1 AS from`, but also
    `SELECT DISTINCT as FROM t`, where `as` is a column) may start a FROM list and never
    ends one, and each FROM of a query starts one, so a name spelled FROM before it never
    hides the query's own."""
    depth = 0
    # The depths that hold a query, and those in a FROM list.
    queries: set[int] = set()
    listing: set[int] = set()
    expect = False
    for i, t in enumerate(tokens):
        if expect and (t.text == "(" or (t.kind in _NAMES and t.upper not in _CLAUSES)):
            yield i
        expect = False
        if t.text in _OPENS or t.text in _CLOSES:
            depth += t.text in _OPENS
            # A depth opens with no query of its own and closes with none.
            queries.discard(depth)
            listing.discard(depth)
            depth -= t.text in _CLOSES
        elif t.text == ",":
            expect = depth in listing
        elif t.kind != "word" or _in_dotted_name(tokens, i):
            continue
        elif t.upper in _CLAUSES:
            if not _follows(tokens, i, "AS"):
                listing.discard(depth)
            if t.upper == "SELECT" or (t.upper == "WITH" and _at_query_start(tokens, i)):
                queries.add(depth)
        elif depth in queries or (t.upper == "FROM" and _at_query_start(tokens, i)):
            queries.add(depth)
            # `t AS array JOIN u` and `db.array JOIN u` join tables, as ARRAY JOIN does not.
            array = _follows(tokens, i, "ARRAY") and not (
                _follows(tokens, i - 1, "AS") or _in_dotted_name(tokens, i - 1)
            )
            if (t.upper == "JOIN" and not array) or (
                t.upper == "FROM"
                and not any(_follows(tokens, i, *words) for words in _EXPRESSION_FROMS)
            ):
                listing.add(depth)
                expect = True
            elif t.upper == "JOIN" or (
                t.upper == "USING" and not _calls(tokens, i + 1) and not _follows(tokens, i, "AS")
            ):
                listing.discard(depth)


def _follows(tokens: Sequence[Token], at: int, *keywords: str) -> bool:
    """Whether the words just before token `at` are `keywords`."""
    start = at - len(keywords)
    return start >= 0 and all(
        t.kind == "word" and t.upper == k for t, k in zip(tokens[start:at], keywords, strict=True)
    )


def _calls(tokens: Sequence[Token], at: int) -> bool:
    return at < len(tokens) and tokens[at].text == "("


def _starts_query(tokens: Sequence[Token], at: int, words: Container[str] = _QUERY_WORDS) -> bool:
    return at < len(tokens) and tokens[at].kind == "word" and tokens[at].upper in words


def _closers(tokens: Sequence[Token]) -> dict[int, int]:
    """The index of the bracket that closes each opening one, by index."""
    out: dict[int, int] = {}
    opened: list[int] = []
    for i, t in enumerate(tokens):
        if t.text in _OPENS:
            opened.append(i)
        elif t.text in _CLOSES and opened:
            out[opened.pop()] = i
    return out


def _after_set_operation(tokens: Sequence[Token], at: int) -> bool:
    """Whether token `at` follows UNION, EXCEPT or INTERSECT, or one of them and ALL or
    DISTINCT."""
    if _follows(tokens, at, "ALL") or _follows(tokens, at, "DISTINCT"):
        at -= 1
    return any(_follows(tokens, at, w) for w in _SET_OPERATIONS)


def _at_query_start(tokens: Sequence[Token], at: int) -> bool:
    """Whether token `at` stands where a query opens: the statement's start, right after
    `(`, or after a set operation."""
    return at == 0 or tokens[at - 1].text == "(" or _after_set_operation(tokens, at)


def _run_while_planned(tokens: Sequence[Token]) -> int | None:
    """The index of the first `(` that opens a query, `(SELECT`, `(WITH` or `(FROM`, the
    target runs while it plans the statement: a scalar subquery, an EXISTS, a quantified
    comparison. A query is planned without being run at the statement's start, as a table
    right after the FROM or a JOIN of a query (`_table_keyword`), as the set of an IN (not
    POSITION's `IN`), as a common table expression's body in the WITH list that opens a
    query, as a set operation's operand, and directly inside the brackets of one of those
    as a set operation's first operand (`FROM ((SELECT …) UNION ALL …)`). An `(EXPLAIN`
    runs wherever it stands.

    ClickHouse reads each of those words as a name after AS, in a dotted name and where an
    operand starts, and parses no call `name (SELECT …`, so only a query right after the
    word is planned for sure: never one after a comma, whose FROM list may open at a name
    (`SELECT 1 AS from, (SELECT …)`), nor one filling brackets of its own
    (`-in((SELECT …))` calls a function named in). A FROM or a JOIN counts only at the
    statement's top or in the brackets of a query: `substring(1 + select FROM (SELECT …))`
    reads a column named select and passes the subquery to substring."""
    closers = _closers(tokens)
    # Each open bracket: its index, whether a query it holds directly is planned, and
    # whether a query opens in it.
    opened: list[tuple[int, bool, bool]] = []
    # The depths in the WITH list that opens their query, until its SELECT or FROM.
    with_lists: set[int] = set()
    for i, t in enumerate(tokens):
        depth = len(opened)
        if t.text in _CLOSES:
            with_lists.discard(depth)
            if opened:
                opened.pop()
            continue
        if t.kind == "word":
            if t.upper == "WITH" and _at_query_start(tokens, i):
                with_lists.add(depth)
            elif t.upper in ("SELECT", "FROM"):
                with_lists.discard(depth)
            continue
        if t.text not in _OPENS:
            continue
        before = tokens[i - 1] if i else None
        query = t.text == "(" and _starts_query(tokens, i + 1, _SUBQUERY_WORDS)
        ok = t.text == "(" and (
            before is None
            or ((not opened or opened[-1][2]) and _table_keyword(tokens, i - 1))
            or _after_set_operation(tokens, i)
            or (before.text == "(" and opened[-1][1] and _first_operand(tokens, closers, i))
            or (_follows(tokens, i, "IN") and not _in_position(tokens, opened))
            or (_follows(tokens, i, "AS") and depth in with_lists)
        )
        if (t.text == "(" and _starts_query(tokens, i + 1, _EXPLAIN_WORDS)) or (not ok and query):
            return i
        opened.append((i, ok, query))
    return None


def _first_operand(tokens: Sequence[Token], closers: Mapping[int, int], at: int) -> bool:
    """Whether the bracket opened at `at` ends right before a set operation: a query in it
    is the first operand of the query around it."""
    end = closers.get(at)
    if end is None or end + 1 >= len(tokens):
        return False
    after = tokens[end + 1]
    return after.kind == "word" and after.upper in _SET_OPERATIONS


def _in_position(tokens: Sequence[Token], opened: Sequence[tuple[int, bool, bool]]) -> bool:
    """Whether the innermost open bracket is a POSITION call's, whose `IN` takes a string."""
    return bool(opened) and _follows(tokens, opened[-1][0], "POSITION")


def _text_refusal(tokens: Sequence[Token]) -> GuardRefusal | None:
    """A table function the query reads from, a by-name lookup or connection detail it
    calls (`guard.function_rule`), or a subquery the target would run while it plans the
    query: refused from the text, before the target plans it."""
    for i in _references(tokens):
        if tokens[i].text == "(":
            continue
        parts, after = _dotted_name(tokens, i)
        if _calls(tokens, after):
            return GuardRefusal("table_function", ".".join(parts), pos=tokens[i].pos)
    for i, t in enumerate(tokens):
        if t.kind in _NAMES and _calls(tokens, i + 1):
            name = name_of(t)
            if (rule := function_rule(name)) is not None:
                return GuardRefusal(rule, name, pos=t.pos)
    if (at := _run_while_planned(tokens)) is not None:
        return GuardRefusal("subquery", "", pos=tokens[at].pos)
    return None


def _leading_subject(tokens: Sequence[Token], upto: int) -> str:
    return " ".join(t.text for t in tokens[: upto + 1])[:_LEADING_CHARS]


def _target(tokens: Sequence[Token], at: int) -> str | GuardRefusal:
    """The one table name a DESCRIBE or SHOW form ends with, from `at`."""
    if at >= len(tokens) or tokens[at].kind not in _NAMES:
        pos = tokens[at].pos if at < len(tokens) else tokens[-1].pos
        return GuardRefusal("show_target", "", pos=pos)
    parts, after = _dotted_name(tokens, at)
    if after < len(tokens) or len(parts) > 2:
        return GuardRefusal("show_target", "", pos=tokens[min(after, len(tokens) - 1)].pos)
    if any("." in p for p in parts):
        return "".join(t.text for t in tokens[at:after])
    return ".".join(parts)


def _form(tokens: Sequence[Token]) -> tuple[Leading, str | None, int] | GuardRefusal:
    """The statement's form, the table a DESCRIBE or SHOW form names, and the index of
    the token its planned query starts at."""
    words = [t.upper if t.kind == "word" else t.text for t in tokens[:4]]
    if (query := query_form(tokens)) is not None:
        return query, None, 0
    head = words[0] if words else ""
    if head in ("DESCRIBE", "DESC"):
        at = 2 if words[1:2] == ["TABLE"] else 1
        target = _target(tokens, at)
        return target if isinstance(target, GuardRefusal) else ("describe", target, 0)
    if head == "SHOW" and words[1:2] == ["TABLES"]:
        listed = words[2:3] in (["FROM"], ["IN"])
        if len(tokens) != (4 if listed else 2) or (listed and tokens[3].kind not in _NAMES):
            upto = min(len(tokens) - 1, 4 if listed else 2)
            return GuardRefusal(
                "leading_keyword", _leading_subject(tokens, upto), pos=tokens[0].pos
            )
        return "show_tables", None, 0
    if words[:2] == ["SHOW", "DATABASES"]:
        if len(tokens) > 2:
            return GuardRefusal("leading_keyword", _leading_subject(tokens, 2), pos=tokens[0].pos)
        return "show_databases", None, 0
    if head == "SHOW" and words[1:3] in (["COLUMNS", "FROM"], ["COLUMNS", "IN"]):
        target = _target(tokens, 3)
        return target if isinstance(target, GuardRefusal) else ("show_columns", target, 0)
    if words[:2] == ["SHOW", "CREATE"]:
        at = 3 if words[2:3] in (["TABLE"], ["VIEW"]) else 2
        # A table spelled as an access entity's kind needs TABLE before it.
        if words[2:3] and words[2] in _ACCESS_ENTITIES:
            return GuardRefusal("show_target", "", pos=tokens[2].pos)
        target = _target(tokens, at)
        return target if isinstance(target, GuardRefusal) else ("show_create", target, 0)
    if words[:2] == ["EXPLAIN", "ESTIMATE"] and query_form(tokens, 2) is not None:
        return "explain_estimate", None, 2
    upto = 1 if head in ("SHOW", "EXPLAIN") else 0
    subject = _leading_subject(tokens, upto) if tokens else "no keyword"
    return GuardRefusal("leading_keyword", subject, pos=tokens[0].pos if tokens else 0)


def one_statement(
    text: str, tokens: tuple[Token, ...] | GuardRefusal | None = None
) -> tuple[tuple[Token, ...], int] | GuardRefusal:
    """The tokens of `text` as one statement, without a trailing `;`, and the character
    the statement ends at: that `;`, else the text's end. The `syntax` refusal of text
    `lex` refuses, or `multiple_statements` for a token after a `;` or for a
    `PARALLEL WITH`, which joins two statements. `tokens`: `lex(text)`, when the caller
    holds it."""
    if tokens is None:
        tokens = lex(text)
    if isinstance(tokens, GuardRefusal):
        return tokens
    for i, t in enumerate(tokens):
        if t.kind == "semicolon":
            if i + 1 < len(tokens):
                return GuardRefusal("multiple_statements", "", pos=tokens[i + 1].pos)
            return tokens[:i], t.pos
        if _joins_statements(tokens, i):
            return GuardRefusal("multiple_statements", "", pos=tokens[i - 1].pos)
    return tokens, len(text)


def _joins_statements(tokens: Sequence[Token], at: int) -> bool:
    """Whether token `at` is the WITH of a `PARALLEL WITH`; a column named parallel before
    a WITH FILL, TOTALS, ROLLUP, CUBE or TIES joins nothing."""
    t = tokens[at]
    if t.kind != "word" or t.upper != "WITH" or not _follows(tokens, at, "PARALLEL"):
        return False
    after = tokens[at + 1] if at + 1 < len(tokens) else None
    return after is None or after.kind != "word" or after.upper not in _WITH_MODIFIERS


def query_form(tokens: Sequence[Token], at: int = 0) -> Literal["select", "with"] | None:
    """The query that starts at token `at`, past any opening brackets: SELECT or WITH;
    None for any other start."""
    while at < len(tokens) and tokens[at].text == "(":
        at += 1
    if not _starts_query(tokens, at):
        return None
    return "select" if tokens[at].upper == "SELECT" else "with"


def clause_refusal(tokens: Sequence[Token]) -> GuardRefusal | None:
    """A SETTINGS word, else a FORMAT clause, the FORMAT word and one name that end the
    statement (a column named format sorted ASC or DESC is none): Loom sets what a
    statement runs with and the format its reply comes in."""
    for t in tokens:
        if t.kind == "word" and t.upper == "SETTINGS":
            return GuardRefusal("settings_clause", t.text, pos=t.pos)
    if (
        _follows(tokens, len(tokens) - 1, "FORMAT")
        and tokens[-1].kind in _NAMES
        and tokens[-1].upper not in _ORDERINGS
    ):
        return GuardRefusal("format_clause", tokens[-2].text, pos=tokens[-2].pos)
    return None


def check(
    text: str, tokens: tuple[Token, ...] | GuardRefusal | None = None
) -> Lexed | GuardRefusal:
    """`text` as one ad hoc statement, or the first rule it breaks: more than one
    statement (one trailing `;` is allowed), a form other than SELECT, WITH, DESCRIBE,
    SHOW TABLES, SHOW DATABASES, SHOW COLUMNS, SHOW CREATE and EXPLAIN ESTIMATE of a
    query, a DESCRIBE or SHOW form whose table name is not one plain name with nothing
    after it, a SETTINGS word, a FORMAT clause, a query parameter, then a table
    function, a by-name lookup, a connection detail or a subquery run while planned that
    a query holds.
    `tokens`: `lex(text)`, when the caller holds it."""
    found = one_statement(text, tokens)
    if isinstance(found, GuardRefusal):
        return found
    tokens, end = found
    form = _form(tokens)
    if isinstance(form, GuardRefusal):
        return form
    leading, target, start = form
    if (refusal := clause_refusal(tokens)) is not None:
        return refusal
    for t in tokens:
        if t.kind == "param":
            return GuardRefusal("parameter", t.text, pos=t.pos)
    if target is None and (refusal := _text_refusal(tokens[start:])) is not None:
        return refusal
    statement = text[:end]
    body = statement[tokens[start].pos :] if start else statement
    return Lexed(tokens, leading, target, statement, body)


def tables_named(tokens: Sequence[Token], default_db: str) -> tuple[str, ...]:
    """The tables after FROM and JOIN, as lower-case qualified `db.table` names, an
    unqualified name taking `default_db` (the live source's database); a common table
    expression's name, a table function and a subquery left out; distinct, in first-seen
    order."""
    ctes = {
        name_of(t).lower()
        for i, t in enumerate(tokens[:-2])
        if t.kind in _NAMES and tokens[i + 1].upper == "AS" and tokens[i + 2].text == "("
    }
    out: dict[str, None] = {}
    for i in _references(tokens):
        if tokens[i].text == "(":
            continue
        parts, after = _dotted_name(tokens, i)
        if _calls(tokens, after) or len(parts) > 2:
            continue
        if len(parts) == 1:
            if parts[0].lower() in ctes:
                continue
            parts = [default_db, parts[0]]
        out.setdefault(".".join(parts).lower(), None)
    return tuple(out)


def words(text: str) -> frozenset[str]:
    """The lower-case names of 3 or more characters in `text`, SQL keywords left out,
    each `a_b` name also by its parts: what a statement and an operation's text share."""
    out: set[str] = set()
    for found in _WORD.findall(text):
        name = found.lower()
        for w in (name, *name.split("_")):
            if len(w) >= 3 and w not in _KEYWORDS:
                out.add(w)
    return frozenset(out)
