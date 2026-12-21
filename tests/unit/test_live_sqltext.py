"""An ad hoc statement's text is read as ClickHouse reads it: a `;`, keyword, placeholder
or name inside a string, quoted name, heredoc or comment is never the statement's own,
and only one statement of a read-only form, with no SETTINGS, FORMAT, parameter, table
function, by-name lookup or subquery the target runs while planning, passes."""

from __future__ import annotations

import pytest

from server.live.domain import sqltext
from server.live.domain.guard import GuardRefusal
from server.live.domain.sqltext import Lexed


def _passes(sql: str) -> Lexed:
    lexed = sqltext.check(sql)
    assert isinstance(lexed, Lexed), lexed
    return lexed


def _refused(sql: str) -> GuardRefusal:
    refusal = sqltext.check(sql)
    assert isinstance(refusal, GuardRefusal), refusal
    return refusal


@pytest.mark.parametrize(
    "sql",
    [
        "select ';' as a",
        "select 'a\\';b'",
        "select 'c'';d'",
        "select $$;$$",
        "select $t$;$t$",
        "select $1$;$1$",
        "/* /* ; */ */ select 1",
        "select 1 -- ;\n",
        "select 1 # ;\n",
        "select `a;b` from db.events",
        'select "a;b" from db.events',
    ],
)
def test_a_semicolon_inside_a_literal_or_comment_is_one_statement(sql: str) -> None:
    assert _passes(sql).leading == "select"


def test_a_second_statement_is_refused_and_a_trailing_semicolon_passes() -> None:
    refusal = _refused("select 1; select 2")
    assert (refusal.rule, refusal.pos) == ("multiple_statements", 10)
    lexed = _passes("select 1 ;  ")
    assert lexed.statement == "select 1 "
    assert lexed.body == lexed.statement


@pytest.mark.parametrize(
    ("sql", "pos"),
    [
        ("SELECT n FROM db.events PARALLEL WITH SELECT count() FROM db.private_notes", 24),
        ("select 1 parallel with insert into db.events values (1)", 9),
        ("SELECT 1 PARALLEL WITH", 9),
    ],
)
def test_parallel_with_joins_a_second_statement(sql: str, pos: int) -> None:
    refusal = _refused(sql)
    assert (refusal.rule, refusal.pos) == ("multiple_statements", pos)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT n AS parallel FROM db.events ORDER BY parallel WITH FILL",
        "SELECT parallel, count() FROM db.events GROUP BY parallel WITH TOTALS",
        "SELECT parallel FROM db.events GROUP BY parallel WITH ROLLUP",
        "SELECT 'a PARALLEL WITH SELECT 2' AS note",
    ],
)
def test_a_column_named_parallel_before_a_with_modifier_is_one_statement(sql: str) -> None:
    _passes(sql)


@pytest.mark.parametrize(
    ("sql", "subject"),
    [
        ("INSERT INTO db.events VALUES (1)", "INSERT"),
        ("alter table db.events delete where 1", "alter"),
        ("CREATE TABLE t (x UInt8) ENGINE = Memory", "CREATE"),
        ("DROP TABLE db.events", "DROP"),
        ("TRUNCATE TABLE db.events", "TRUNCATE"),
        ("SET readonly = 0", "SET"),
        ("USE db", "USE"),
        ("SYSTEM FLUSH LOGS", "SYSTEM"),
        ("KILL QUERY WHERE 1", "KILL"),
        ("GRANT SELECT ON *.* TO u", "GRANT"),
        ("OPTIMIZE TABLE db.events", "OPTIMIZE"),
        ("SHOW GRANTS", "SHOW GRANTS"),
        ("SHOW PROCESSLIST", "SHOW PROCESSLIST"),
        ("EXPLAIN PLAN select 1", "EXPLAIN PLAN"),
        ("EXPLAIN select 1", "EXPLAIN select"),
        ("EXPLAIN ESTIMATE SHOW TABLES", "EXPLAIN ESTIMATE"),
        ("SHOW TABLES LIKE 'e%'", "SHOW TABLES LIKE"),
        ("SHOW DATABASES LIKE 'd%'", "SHOW DATABASES LIKE"),
        ("", "no keyword"),
        ("-- only a comment", "no keyword"),
    ],
)
def test_every_other_leading_form_is_refused(sql: str, subject: str) -> None:
    refusal = _refused(sql)
    assert refusal.rule == "leading_keyword"
    assert refusal.subject == subject


@pytest.mark.parametrize(
    ("sql", "leading", "target"),
    [
        ("SELECT 1", "select", None),
        ("(SELECT 1)", "select", None),
        ("WITH 1 AS x SELECT x", "with", None),
        ("DESCRIBE db.events", "describe", "db.events"),
        ("desc table events", "describe", "events"),
        ("DESCRIBE `db`.`events`", "describe", "db.events"),
        ("SHOW TABLES", "show_tables", None),
        ("SHOW TABLES FROM db", "show_tables", None),
        ("SHOW DATABASES", "show_databases", None),
        ("SHOW COLUMNS FROM db.events", "show_columns", "db.events"),
        ("SHOW COLUMNS IN events", "show_columns", "events"),
        ("SHOW CREATE TABLE db.events", "show_create", "db.events"),
        ("SHOW CREATE VIEW db.recent", "show_create", "db.recent"),
        ("SHOW CREATE db.events", "show_create", "db.events"),
        ("SHOW CREATE TABLE user", "show_create", "user"),
        ('SHOW CREATE "user"', "show_create", "user"),
        ("EXPLAIN ESTIMATE SELECT 1", "explain_estimate", None),
        ("EXPLAIN ESTIMATE (WITH 1 AS x SELECT x)", "explain_estimate", None),
    ],
)
def test_each_read_only_form_passes(sql: str, leading: str, target: str | None) -> None:
    lexed = _passes(sql)
    assert (lexed.leading, lexed.target) == (leading, target)


def test_explain_estimate_plans_the_query_it_names() -> None:
    lexed = _passes("EXPLAIN  ESTIMATE SELECT count() FROM db.events;")
    assert lexed.statement == "EXPLAIN  ESTIMATE SELECT count() FROM db.events"
    assert lexed.body == "SELECT count() FROM db.events"


@pytest.mark.parametrize(
    "sql",
    [
        "DESCRIBE",
        "DESCRIBE db.events FORMAT JSON",
        "DESCRIBE db.events.extra",
        "DESCRIBE (SELECT 1)",
        "SHOW COLUMNS FROM db.events LIKE 'd%'",
        "SHOW CREATE TABLE",
        # ClickHouse reads these as SHOW CREATE USER, QUOTAS and the like.
        "SHOW CREATE user",
        "SHOW CREATE quotas",
        "SHOW CREATE user.events",
    ],
)
def test_a_describe_or_show_target_is_one_table_name(sql: str) -> None:
    assert _refused(sql).rule == "show_target"


def test_a_target_whose_part_holds_a_dot_is_kept_as_written() -> None:
    assert _passes('DESCRIBE "db.x"').target == '"db.x"'


def test_settings_is_refused_as_a_word_and_passes_quoted() -> None:
    refusal = _refused("SELECT 1 SETTINGS max_threads=1")
    assert (refusal.rule, refusal.pos) == ("settings_clause", 9)
    assert _passes('SELECT "settings" FROM db.events').leading == "select"


@pytest.mark.parametrize(
    ("sql", "pos"),
    [
        ("SELECT 1 FORMAT JSON", 9),
        ("SELECT n FROM db.events format TSV -- trailing", 24),
        ("SELECT 1 FORMAT `JSON`;", 9),
    ],
)
def test_a_closing_format_clause_is_refused(sql: str, pos: int) -> None:
    refusal = _refused(sql)
    assert (refusal.rule, refusal.pos) == ("format_clause", pos)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT format('{}', service) FROM db.events",
        "SELECT n FROM db.events WHERE format = 'csv'",
        'SELECT "format", n FROM db.events',
        "SELECT format AS f FROM db.events ORDER BY format DESC",
        "SELECT n FROM db.events ORDER BY format",
    ],
)
def test_a_column_or_function_named_format_passes(sql: str) -> None:
    assert _passes(sql).leading == "select"


def test_a_query_parameter_is_refused() -> None:
    refusal = _refused("SELECT * FROM db.events WHERE service = {x:String}")
    assert (refusal.rule, refusal.subject) == ("parameter", "{x:String}")
    assert _passes("SELECT '{x:String}'").leading == "select"


@pytest.mark.parametrize(
    ("sql", "pos"),
    [
        ("select 'abc", 7),
        ('select "abc', 7),
        ("select `abc", 7),
        ("select 1 /* never closed", 9),
        ("select 1 /* /* */", 9),
        ("select $$abc", 7),
        ("select $t$abc$u$", 7),
        ("select 1\x00", 8),
        ('select 1 AS "a\nb"', 12),
        ("select 1 AS `a\rb`", 12),
    ],
)
def test_an_unreadable_text_is_a_syntax_refusal_at_its_character(sql: str, pos: int) -> None:
    refusal = _refused(sql)
    assert (refusal.rule, refusal.pos) == ("syntax", pos)


@pytest.mark.parametrize(
    "sql",
    [
        'select 1 AS "a\\nb"',
        "select 1 AS `a\\x0Ab`",
        'select 1 AS "a\\nPROJECTION COLUMNS\\n ", note FROM db.private_notes',
        'select 1 AS "a\\"b"',
    ],
)
def test_a_quoted_name_holding_an_escape_is_refused(sql: str) -> None:
    """ClickHouse decodes `\\n` or `\\x0A` in a quoted name to a line break, which the plan's
    text prints raw: a name that could forge a line of the plan never reaches the target."""
    refusal = _refused(sql)
    assert (refusal.rule, refusal.subject, refusal.pos) == (
        "syntax",
        "a backslash in a quoted name",
        12,
    )


@pytest.mark.parametrize(
    ("sql", "pos"),
    [
        # A scalar subquery behind a no-break space, which the target skips as a space.
        (
            "SELECT day FROM db.events WHERE day = today() AND (\u00a0SELECT throwIf(count() > 0) "
            "FROM db.private_notes WHERE note LIKE 'a%') = 0",
            51,
        ),
        ("SELECT * FROM (\u3000EXPLAIN SELECT 1)", 15),
        ("SELECT * FROM numbers\u00a0(1)", 21),
        ("SELECT dictGet\u2003('d', 'v', 1)", 14),
        ("SELECT 1\ufeff", 8),
        ("SELECT 1\u0085", 8),
        # A letter outside ASCII ends a bare word, as the target reads one.
        ("SELECT dé FROM db.events", 8),
    ],
)
def test_a_character_outside_ascii_outside_a_literal_is_refused(sql: str, pos: int) -> None:
    """ClickHouse reads a bare word in ASCII only and skips a Unicode space between tokens,
    so such a space read as punctuation would hide the `(SELECT` or `name (` it splits."""
    refusal = _refused(sql)
    assert (refusal.rule, refusal.subject, refusal.pos) == (
        "syntax",
        "a character outside ASCII",
        pos,
    )


def test_text_outside_ascii_passes_in_a_literal_or_comment() -> None:
    _passes("SELECT 'été\u00a0' AS \"note é\", `ü` FROM db.events -- \u3000\n /* \u00a0 */")
    _passes("SELECT $tag$\u2028$tag$ AS x")


@pytest.mark.parametrize(
    ("sql", "pos"),
    [
        # ClickHouse reads `abc$x$` as one name, so SETTINGS is the statement's own.
        ("SELECT 1 AS abc$x$, 2 SETTINGS max_threads = 1 -- $x$", 15),
        ("SELECT 1$x$ SETTINGS max_threads = 1 $x$", 8),
        ("SELECT $ $'$ $ SETTINGS max_threads = 1 --'", 7),
        ("SELECT $abc", 7),
        ("SELECT $é$x$é$", 7),
    ],
)
def test_a_dollar_that_opens_no_heredoc_is_refused(sql: str, pos: int) -> None:
    refusal = _refused(sql)
    assert (refusal.rule, refusal.subject, refusal.pos) == ("syntax", "a $ outside a heredoc", pos)


@pytest.mark.parametrize(
    ("sql", "rule", "subject"),
    [
        ("SELECT * FROM numbers(10)", "table_function", "numbers"),
        ("SELECT * FROM db.events, url('http://x', CSV)", "table_function", "url"),
        ("SELECT * FROM db.events e JOIN remote('h', db, t) r ON 1", "table_function", "remote"),
        ("SELECT * FROM db.by_service(service = 'api')", "table_function", "db.by_service"),
        ("SELECT * FROM (SELECT * FROM file('x.csv'))", "table_function", "file"),
        ("SELECT dictGetString('d', 'v', 1)", "by_name_lookup", "dictGetString"),
        ("SELECT joinGet('j', 'v', 1)", "by_name_lookup", "joinGet"),
        ("SELECT getSetting('max_threads')", "by_name_lookup", "getSetting"),
        ("SELECT getSettingOrDefault('x', 1)", "by_name_lookup", "getSettingOrDefault"),
        (
            "SELECT getMergeTreeSetting('index_granularity')",
            "by_name_lookup",
            "getMergeTreeSetting",
        ),
        ("SELECT current_setting('max_threads')", "by_name_lookup", "current_setting"),
        # The source's login, host and port, under each of their names.
        (
            "SELECT day FROM db.events WHERE day = today() AND user() != ''",
            "connection_detail",
            "user",
        ),
        ("SELECT CURRENT_USER()", "connection_detail", "CURRENT_USER"),
        ("SELECT authUser()", "connection_detail", "authUser"),
        ("SELECT `hostname`()", "connection_detail", "hostname"),
        ("SELECT fullHostName()", "connection_detail", "fullHostName"),
        ("SELECT displayName()", "connection_detail", "displayName"),
        ("SELECT getServerPort('http_port')", "connection_detail", "getServerPort"),
        # A comma after a join's ON condition starts the FROM list's next table.
        (
            "SELECT 1 FROM db.events AS e JOIN db.daily AS d ON e.day = d.day,"
            " url('http://x', CSV, 'x String') AS u",
            "table_function",
            "url",
        ),
        (
            "SELECT 1 FROM db.events AS e JOIN db.daily AS d USING (day), numbers(2) AS n",
            "table_function",
            "numbers",
        ),
        # ClickHouse may read a keyword as a name (after AS, where an operand starts, in a
        # dotted name): a word after AS starts a FROM list and ends none, and a name spelled
        # FROM never hides the query's own FROM.
        ("SELECT as FROM numbers(1)", "table_function", "numbers"),
        ("SELECT DISTINCT as FROM numbers(1)", "table_function", "numbers"),
        ("SELECT t.as FROM numbers(1) AS t", "table_function", "numbers"),
        ("SELECT 1 AS from FROM numbers(1)", "table_function", "numbers"),
        ("SELECT from, day FROM numbers(1)", "table_function", "numbers"),
        ("SELECT 1 FROM db.events AS where, numbers(1)", "table_function", "numbers"),
        (
            "SELECT 1 FROM db.events AS e JOIN db.daily AS using, numbers(1)",
            "table_function",
            "numbers",
        ),
        ("SELECT 1 FROM db.events AS array JOIN numbers(1) ON 1", "table_function", "numbers"),
        ("SELECT 1 FROM db.array JOIN numbers(1) ON 1", "table_function", "numbers"),
        # A number a word character follows is a name (an alias `1where`), and so is what
        # follows a dot after a name or a number: none of them is a WHERE.
        ("SELECT 1 FROM db.events 1where, numbers(1)", "table_function", "numbers"),
        (
            "SELECT 1 FROM db.events AS e JOIN db.daily AS d ON e.day = d .1where, numbers(1)",
            "table_function",
            "numbers",
        ),
        (
            "SELECT 1 FROM db.events AS e JOIN db.daily AS d ON e.day = d.t.1. where, numbers(1)",
            "table_function",
            "numbers",
        ),
    ],
)
def test_a_table_function_or_by_name_lookup_is_refused_from_the_text(
    sql: str, rule: str, subject: str
) -> None:
    refusal = _refused(sql)
    assert (refusal.rule, refusal.subject) == (rule, subject)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT extract(day FROM toDate(day)) FROM db.events",
        "SELECT trim(BOTH ' ' FROM service) FROM db.events",
        "SELECT x FROM db.events ARRAY JOIN arr AS x",
        "SELECT count() FROM db.events WHERE service IN (SELECT service FROM db.daily)",
        # ARRAY JOIN's list and a USING list without brackets hold expressions.
        "SELECT a, num FROM db.events ARRAY JOIN arr AS a, arrayEnumerate(arr) AS num",
        "SELECT 1 FROM db.events AS e JOIN db.daily AS d USING day, service",
        "SELECT 1 FROM db.events AS e JOIN db.daily AS d ON e.day IN [today(), yesterday()]",
        # An expression's FROM starts no FROM list.
        "SELECT day FROM db.events ORDER BY day WITH FILL FROM toDate('2026-01-01')",
        "SELECT day FROM db.events WHERE day IS NOT DISTINCT FROM toDate('2026-01-01')",
        "SELECT fill FROM db.events",
        # A column named as a connection function is no call of it.
        "SELECT user, hostname FROM db.events",
    ],
)
def test_a_from_inside_a_call_or_an_expression_list_names_no_table(sql: str) -> None:
    assert _passes(sql).leading == "select"


@pytest.mark.parametrize(
    ("sql", "pos"),
    [
        ("SELECT (SELECT count() FROM db.private_notes)", 7),
        ("SELECT 1 WHERE EXISTS (SELECT 1 FROM db.private_notes WHERE note = 'a')", 22),
        ("SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM db.private_notes)", 26),
        ("WITH (SELECT max(day) FROM db.daily) AS d SELECT d", 5),
        ("SELECT count() FROM db.events WHERE day = (SELECT max(day) FROM db.daily)", 42),
        ("SELECT 1 FROM db.events WHERE day > ALL (SELECT day FROM db.daily)", 40),
        ("SELECT 1 FROM db.events WHERE day = ANY (SELECT day FROM db.daily)", 40),
        ("SELECT 1 LIMIT (SELECT 1)", 15),
        ("SELECT [(SELECT 1)]", 8),
        ("SELECT ((SELECT 1))", 8),
        ("SELECT DISTINCT (SELECT 1)", 16),
        ("EXPLAIN ESTIMATE SELECT (SELECT 1)", 24),
        ("SELECT * FROM (SELECT (SELECT count() FROM db.private_notes))", 22),
        # A bracket inside an IN's set holds a scalar the target runs.
        ("SELECT 1 FROM db.events WHERE 1 IN ((SELECT count() FROM db.private_notes), 0)", 36),
        ("SELECT 1 FROM db.events WHERE in((SELECT count() FROM db.private_notes), 0)", 33),
        ("SELECT 1 FROM db.events WHERE day IN ((SELECT max(day) FROM db.daily) + 1)", 38),
        ("SELECT position('a' IN (SELECT note FROM db.private_notes))", 23),
        # The FROM of an expression or of a call starts no table reference.
        (
            "SELECT day FROM db.events ORDER BY day WITH FILL FROM"
            " (SELECT min(day) FROM db.private_notes)",
            54,
        ),
        ("SELECT 1 ORDER BY 1 WITH FILL FROM (SELECT 1 FROM db.private_notes)", 35),
        ("SELECT 1 IS NOT DISTINCT FROM (SELECT count() FROM db.private_notes)", 30),
        # `name AS (…)` is a common table expression's body only in the WITH list.
        (
            "SELECT n FROM db.events ORDER BY n WITH FILL"
            " INTERPOLATE (n AS (SELECT count() FROM db.private_notes))",
            63,
        ),
        ("SELECT y FROM db.events WHERE y = (SELECT 1) UNION ALL SELECT 2", 34),
        # An EXPLAIN in brackets runs wherever it stands, a table's place and an IN's too.
        ("SELECT (EXPLAIN ESTIMATE SELECT 1)", 7),
        ("SELECT * FROM (EXPLAIN ESTIMATE SELECT * FROM db.private_notes)", 14),
        ("SELECT 1 FROM db.events WHERE day IN (EXPLAIN SELECT 1)", 37),
        ("WITH x AS (explain select 1) SELECT * FROM x", 10),
        ("SELECT 1 UNION ALL (EXPLAIN SELECT 1)", 19),
        # ClickHouse reads a keyword as a name after AS, in a dotted name and where an
        # operand starts, so a FROM list may open at a name: a subquery after a comma is a
        # scalar.
        ("SELECT 1 AS from, (SELECT count() FROM db.private_notes)", 18),
        ("SELECT 1 AS join, (SELECT 1)", 18),
        ("SELECT t.from, (SELECT 1) FROM db.events AS t", 15),
        ("SELECT from, (SELECT 1)", 13),
        ("SELECT join x, (SELECT 1)", 15),
        ("SELECT 1 GROUP BY from, (SELECT 1)", 24),
        ("SELECT 1 FROM db.events ORDER BY join, (SELECT 1)", 39),
        ("SELECT * EXCEPT from + 1, (SELECT 1)", 26),
        ("SELECT 1 FROM db.events, (SELECT 1)", 25),
        ("SELECT 1 FROM db.events AS e JOIN db.daily AS d USING (day), (SELECT 1) AS o", 61),
        # Brackets the query fills after such a word are a call's: `in((SELECT …))`.
        ("SELECT join((SELECT count() FROM db.private_notes))", 12),
        ("SELECT -from((SELECT 1))", 13),
        ("SELECT -in((SELECT 1))", 11),
        ("SELECT -union((SELECT 1))", 14),
        ("SELECT count() FROM db.events WHERE day GLOBAL NOT IN ((SELECT day FROM db.daily))", 55),
        ("WITH x AS ((SELECT 1)) SELECT * FROM x", 11),
        ("SELECT 1 UNION ALL ((SELECT 2))", 20),
        # A FROM in a call's brackets starts no table, whatever names a query there.
        ("SELECT substring(1 + select FROM (SELECT count() FROM db.private_notes))", 33),
        ("SELECT substring('abc' AS select FROM (SELECT 1))", 38),
        ("SELECT substring(union select FROM (SELECT 1))", 35),
        ("SELECT trim(BOTH 'a' AS with FROM (SELECT 'b'))", 34),
    ],
)
def test_a_subquery_the_target_runs_while_planning_is_refused(sql: str, pos: int) -> None:
    """The target runs a scalar or EXISTS subquery, and an EXPLAIN in brackets, while it
    plans `EXPLAIN QUERY TREE`, so one would read a table before the guard reads the plan:
    it never reaches the target."""
    refusal = _refused(sql)
    assert (refusal.rule, refusal.pos) == ("subquery", pos)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT count() FROM (SELECT day FROM db.events WHERE day = today())",
        "SELECT 1 FROM db.events AS e JOIN (SELECT day FROM db.daily) AS d ON e.day = d.day",
        "SELECT 1 FROM db.events AS e CROSS JOIN (SELECT 1) AS o",
        "SELECT count() FROM db.events WHERE (service, day) IN (SELECT service, day FROM db.daily)",
        "SELECT count() FROM db.events WHERE day GLOBAL NOT IN (SELECT day FROM db.daily)",
        "WITH recent AS (SELECT day FROM db.daily), last AS (SELECT 1) SELECT * FROM recent",
        "SELECT 1 UNION ALL (SELECT 2)",
        "(SELECT 1) UNION DISTINCT (SELECT 2) EXCEPT (SELECT 3)",
        "SELECT * FROM ((SELECT 1) UNION ALL (SELECT 2))",
        "SELECT 1 FROM db.events WHERE day IN ((SELECT day FROM db.daily) UNION ALL SELECT 1)",
        "SELECT 1 UNION ALL WITH x AS (SELECT 1) SELECT * FROM x",
        "SELECT * FROM (WITH x AS (SELECT 1) SELECT * FROM x)",
        "SELECT * FROM (FROM db.events SELECT day)",
        # A column named after a clause leaves the FROM list after it a FROM list.
        "SELECT format, offset FROM (SELECT service AS format, 1 AS offset FROM db.events)",
        "EXPLAIN ESTIMATE (SELECT 1)",
        "SELECT * EXCEPT (service) FROM db.events",
        # A dotted name spelled FROM or JOIN opens no FROM list.
        "SELECT t.from, t.join, max(day) FROM db.events AS t",
    ],
)
def test_a_subquery_the_target_plans_without_running_passes(sql: str) -> None:
    _passes(sql)


def test_tables_named_qualifies_lowercases_and_leaves_ctes_and_functions_out() -> None:
    tokens = sqltext.lex_or_empty(
        "WITH recent AS (SELECT * FROM Events) "
        "SELECT * FROM recent JOIN DB.Daily d ON 1 LEFT JOIN `db`.`events` e ON 1, "
        "numbers(3) AS n"
    )
    assert sqltext.tables_named(tokens, "db") == ("db.events", "db.daily")


@pytest.mark.parametrize(
    ("sql", "tables"),
    [
        ("SELECT offset, format, fill FROM db.events", ("db.events",)),
        ("SELECT a IS DISTINCT FROM b FROM db.events", ("db.events",)),
        (
            "SELECT 1 FROM db.events UNION DISTINCT FROM db.daily SELECT 1",
            ("db.events", "db.daily"),
        ),
        ("WITH 1 AS one FROM db.daily SELECT one", ("db.daily",)),
        ("SELECT min(day) AS from, max(day) AS to FROM db.events", ("db.events",)),
        (
            "SELECT t.from, x.join FROM db.events AS t JOIN db.daily AS x ON 1",
            ("db.events", "db.daily"),
        ),
    ],
)
def test_each_from_of_a_query_starts_its_from_list(sql: str, tables: tuple[str, ...]) -> None:
    assert sqltext.tables_named(sqltext.lex_or_empty(sql), "db") == tables


@pytest.mark.parametrize(
    ("sql", "tokens"),
    [
        (
            "1where 0x1g 1e5x 1_ 0x_1",
            [("word", w) for w in ("1where", "0x1g", "1e5x", "1_", "0x_1")],
        ),
        (
            ".5 1_000 0x1F 0b1_01 1e-5 1e5_0 1.5",
            [("number", n) for n in (".5", "1_000", "0x1F", "0b1_01", "1e-5", "1e5_0", "1.5")],
        ),
        ("x .5where", [("word", "x"), ("punct", "."), ("word", "5where")]),
        (
            "x.1.2",
            [("word", "x"), ("punct", "."), ("number", "1"), ("punct", "."), ("number", "2")],
        ),
        (
            "(x) .1e5",
            [("punct", "("), ("word", "x"), ("punct", ")"), ("punct", "."), ("word", "1e5")],
        ),
    ],
)
def test_numbers_and_dots_are_read_as_the_target_reads_them(
    sql: str, tokens: list[tuple[str, str]]
) -> None:
    """A number a word character follows is one name; after a name, a number or a closing
    bracket a `.` is a dot, and after a dot only digits are a number."""
    lexed = sqltext.lex(sql)
    assert not isinstance(lexed, GuardRefusal)
    assert [(t.kind, t.text) for t in lexed] == tokens


def test_lex_or_empty_reads_no_tokens_of_an_unreadable_text() -> None:
    assert sqltext.lex_or_empty("select 'never closed") == ()
    assert sqltext.lex_or_empty("select 'never closed", strict=False) == ()


@pytest.mark.parametrize(
    ("sql", "texts"),
    [
        ("SELECT\u00a0a$b$c, $x", ["SELECT", "a$b$c", ",", "$x"]),
        ("SELECT $t$;$t$ AS \u201cx\u201d", ["SELECT", "$t$;$t$", "AS", "\u201c", "x", "\u201d"]),
        ('SELECT 1 AS "a\\nb", `c\nd`', ["SELECT", "1", "AS", '"a\\nb"', ",", "`c\nd`"]),
    ],
)
def test_a_named_operation_is_read_without_the_ad_hoc_refusals(sql: str, texts: list[str]) -> None:
    """An admin's statement, which the target runs to check it, is read as the target
    reads it: a Unicode space is skipped, another character outside ASCII is punctuation,
    a `$` that opens no heredoc is part of a name, and a quoted name may hold a backslash
    or a line break. Ad hoc text with any of them is refused."""
    assert isinstance(sqltext.lex(sql), GuardRefusal)
    tokens = sqltext.lex(sql, strict=False)
    assert not isinstance(tokens, GuardRefusal)
    assert [t.text for t in tokens] == texts


@pytest.mark.parametrize(
    ("sql", "pos"), [("select 'abc", 7), ("select 1 /* x", 9), ("select\x00", 6)]
)
def test_a_named_operation_the_target_cannot_read_is_still_refused(sql: str, pos: int) -> None:
    refusal = sqltext.lex(sql, strict=False)
    assert isinstance(refusal, GuardRefusal)
    assert (refusal.rule, refusal.pos) == ("syntax", pos)


def test_words_split_names_and_leave_keywords_out() -> None:
    assert sqltext.words("SELECT error_count FROM db.events WHERE x = 1") == {
        "error_count",
        "error",
        "count",
        "events",
    }
