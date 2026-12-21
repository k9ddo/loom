"""Writes the query-tree texts of `query_trees/` that `tests/unit/test_live_guard.py`
judges: each case's `EXPLAIN QUERY TREE` as one ClickHouse version prints it, in
`<case>.<major>.<minor>.txt`. Run by hand against a ClickHouse you started for it, once on
the oldest and once on the newest supported image:

    python -m tests.fixtures.live.capture_trees --ch-url http://localhost:<port>

It creates the database `db` with the tables the cases read, writes the texts and drops
the database again; a server that already holds a `db` stops it before anything is
written. Never point it at a server you found listening.
"""

from __future__ import annotations

import argparse
import base64
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent / "query_trees"

# The tables the cases read, in the database `main` creates.
SETUP = (
    "CREATE TABLE db.events (day Date, service String, n UInt64)"
    " ENGINE = MergeTree ORDER BY (day, service)",
    "CREATE TABLE db.daily (day Date, service String, total UInt64)"
    " ENGINE = MergeTree ORDER BY (day, service)",
    "CREATE TABLE db.private_notes (note String) ENGINE = MergeTree ORDER BY note",
    "CREATE TABLE db.lookup (k UInt64, v String) ENGINE = Join(ANY, LEFT, k)",
    "CREATE VIEW db.by_service AS SELECT day, n FROM db.events WHERE service = {service:String}",
    "CREATE DICTIONARY db.names (id UInt64, name String) PRIMARY KEY id"
    " SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)",
)

# Case name: the statement whose plan the case holds.
CASES = {
    "table_function": "SELECT number FROM numbers(10)",
    "parameterized_view": "SELECT day FROM db.by_service(service = 'api')",
    "dict_get": "SELECT dictGetString('db.names', 'name', toUInt64(1))",
    "join_get": "SELECT joinGet('db.lookup', 'v', toUInt64(1))",
    "get_setting": "SELECT getSetting('max_threads')",
    "current_user": "SELECT currentUser()",
    "table_not_allowed": "SELECT note FROM db.private_notes",
    "select_one": "SELECT 1",
    "filter_where": "SELECT count() FROM db.events WHERE day = today()",
    "filter_prewhere": "SELECT count() FROM db.events PREWHERE day = today()",
    "filter_join_on": "SELECT count() FROM db.daily AS d"
    " JOIN db.events AS e ON e.service = d.service AND e.day = d.day",
    "filter_only_projected": "SELECT day, service FROM db.events",
    "filter_on_other_table": "SELECT count() FROM db.events AS e"
    " JOIN db.daily AS d ON e.service = d.service WHERE d.day = today()",
    "filter_on_outer_query": "SELECT count() FROM (SELECT day FROM db.events) WHERE day = today()",
    "filter_in_cte": "WITH recent AS (SELECT service FROM db.events WHERE day = today())"
    " SELECT count() FROM recent",
    "filter_join_in_cross_join": "SELECT count() FROM db.events AS e"
    " JOIN db.daily AS d ON e.day = d.day, db.daily AS other",
    "filter_join_in_array_join": "SELECT count() FROM db.daily AS d"
    " JOIN db.events AS e ON e.service = d.service AND e.day = d.day"
    " ARRAY JOIN splitByChar(',', e.service) AS part",
    # A quoted alias whose escapes decode to line breaks, which the plan prints raw: the
    # text guard refuses it, and the plan's forged header refuses it again.
    "alias_line_break": 'SELECT 1 AS "a\\nPROJECTION COLUMNS\\n ", note FROM db.private_notes',
    # An alias that starts with a digit and spells a keyword, then a table function in the
    # FROM list: the text guard refuses it, and the plan's TABLE_FUNCTION refuses it again.
    "table_function_after_alias": "SELECT 1 FROM db.events 1where, numbers(1) AS n",
}


def _request(url: str, sql: str) -> str:
    """`sql`'s answer text from the HTTP interface at `url`, whose user and password,
    when the URL names them, go in the request's headers."""
    parts = urllib.parse.urlsplit(url)
    base = parts._replace(netloc=parts.hostname + (f":{parts.port}" if parts.port else ""))
    request = urllib.request.Request(urllib.parse.urlunsplit(base), data=sql.encode())
    if parts.username:
        login = f"{parts.username}:{parts.password or ''}".encode()
        request.add_header("Authorization", "Basic " + base64.b64encode(login).decode())
    with urllib.request.urlopen(request, timeout=30) as answer:
        return answer.read().decode()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ch-url", required=True, help="the HTTP interface, http://host:port")
    url = parser.parse_args().ch_url
    major, minor = _request(url, "SELECT version()").strip().split(".")[:2]
    HERE.mkdir(exist_ok=True)
    # Without IF NOT EXISTS: a `db` the run did not create ends it here, untouched.
    _request(url, "CREATE DATABASE db")
    try:
        for sql in SETUP:
            _request(url, sql)
        for case, sql in CASES.items():
            text = _request(url, f"EXPLAIN QUERY TREE {sql} FORMAT TSVRaw")
            (HERE / f"{case}.{major}.{minor}.txt").write_text(text)
    finally:
        _request(url, "DROP DATABASE db SYNC")
    print(f"wrote {len(CASES)} trees for {major}.{minor} in {HERE}")


if __name__ == "__main__":
    main()
