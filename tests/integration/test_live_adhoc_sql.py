# ruff: noqa: F811 — the fixtures are imported and named in signatures
"""Ad hoc SQL on a registered ClickHouse, against real users on the test's own server,
through the real HTTP router in this process: it runs only where the deployment and an
admin holding the approval role turned it on; a statement whose text breaks a guard rule
sends nothing, and one whose plan reads a table outside the source or skips a required
filter sends only its plan; every refusal names operations whose example runs and the
schema of the tables; a guarded read is estimated, then runs marked `generated`; a
DESCRIBE asked for its estimate alone sends nothing; and with the guard bypassed the
database user refuses every write and table function on its own."""

from __future__ import annotations

import secrets
import time
from typing import Any

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from tests.integration._live_targets import (  # noqa: F401 — fixture reuse
    LiveTargets,
    head,
    live_targets,
    post,
    served,
    store,
    token,
)
from tests.integration.test_live_registration_ready import _approved, _registered, _spec

pytestmark = pytest.mark.lite_differs(
    "creates ClickHouse users; chDB runs every statement as its one user"
)

NS = "analytics"
SOURCE = f"{NS}/events"


@pytest.fixture
def switched_on(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    from server.settings import settings

    monkeypatch.setattr(settings, "live_sql_enabled", True)
    monkeypatch.setattr(settings, "live_sql_approval_role", "admin")
    return monkeypatch


async def _source(served: Any, mint: Any, targets: LiveTargets) -> tuple[str, str, dict[str, Any]]:
    """An approved source over the run's events and error events, whose user may also
    read `private_notes`, a table the source does not allow: (org, admin token, user)."""
    org, admin, user = await _registered(served, mint, targets, "readonly_one")
    db = targets.database
    targets.ch.command(
        f"CREATE TABLE {db}.private_notes (note String) ENGINE = MergeTree ORDER BY note"
    )
    targets.ch.command(f"GRANT SELECT ON {db}.private_notes TO {user['login']}")
    targets.ch.command(f"INSERT INTO {db}.events VALUES (today(), 7)")
    _, approved = await _approved(served, admin, org, _spec(targets))
    assert approved.status_code == 200, approved.text[:800]
    assert approved.json()["check_state"] == "ready"
    return org, admin, user


async def _enabled(served: Any, admin: str, org: str, targets: LiveTargets) -> dict[str, Any]:
    """The source re-added with ad hoc SQL on and `events` bound to filter on `day`."""
    readd = await post(
        served,
        admin,
        "live.source.add",
        {
            "org": org,
            "namespace": NS,
            "name": "events",
            "required_filters": {f"{targets.database}.events": "day"},
            "ad_hoc_sql": True,
        },
    )
    assert readd.status_code == 200, readd.text[:800]
    assert readd.json()["check_state"] == "ready"
    return readd.json()


async def _ask(served: Any, bearer: str, org: str, *calls: dict[str, Any]) -> dict[str, Any]:
    answered = await post(served, bearer, "live.query", {"org": org, "calls": list(calls)})
    assert answered.status_code == 200, answered.text[:800]
    return answered.json()


def _parts(targets: LiveTargets, request_id: str) -> list[str]:
    """The part of each statement the request sent the target (`guard`, `estimate`,
    `run`)."""
    targets.ch.command("SYSTEM FLUSH LOGS query_log")
    rows = targets.ch.query(
        "SELECT query_id FROM system.query_log WHERE query_id LIKE {prefix:String} "
        "AND type != 'QueryStart' ORDER BY event_time_microseconds",
        parameters={"prefix": f"loom\\_{request_id}\\_%"},
    )
    return [qid.rsplit("_", 1)[1] for (qid,) in rows.result_rows]


async def test_sql_without_ad_hoc_names_an_operation_and_a_schema_excerpt(
    served: Any, live_targets: LiveTargets, mint_test_token: Any, switched_on: Any
) -> None:
    org, _, _ = await _source(served, mint_test_token, live_targets)
    viewer = token(mint_test_token, org, NS, "viewer")
    db = live_targets.database
    out = await _ask(
        served, viewer, org, {"source": SOURCE, "sql": "SELECT day, n FROM events LIMIT 5"}
    )
    [call] = out["calls"]
    assert (call["status"], call["reason"], call["generated"]) == (
        "refused",
        "sql_disabled",
        True,
    )
    rewrite = call["rewrite"]
    assert rewrite["rule"] is None and rewrite["operations"]
    events = rewrite["excerpt"][0]
    assert events.startswith(f"Table {db}.events: events by day\n")
    assert "| day | Date | the day |" in events
    assert "| n | UInt64 | events that day |" in events
    assert _parts(live_targets, out["request_id"]) == []

    example = rewrite["operations"][0]["example"]
    ran = await _ask(served, viewer, org, example)
    assert ran["calls"][0]["status"] == "ok", ran


async def test_the_guard_refuses_each_unsafe_shape(
    served: Any, live_targets: LiveTargets, mint_test_token: Any, switched_on: Any
) -> None:
    org, admin, _ = await _source(served, mint_test_token, live_targets)
    await _enabled(served, admin, org, live_targets)
    viewer = token(mint_test_token, org, NS, "viewer")
    db = live_targets.database
    filtered = f"SELECT day, n FROM {db}.events WHERE day = today()"
    # (statement, rule, the parts the target saw)
    cases = [
        (f"{filtered}; SELECT 2", "multiple_statements", []),
        (
            f"{filtered} PARALLEL WITH SELECT count() FROM {db}.private_notes",
            "multiple_statements",
            [],
        ),
        (f"{filtered} SETTINGS max_threads = 1", "settings_clause", []),
        (f"{filtered} FORMAT JSON", "format_clause", []),
        ("SELECT number FROM numbers(10)", "table_function", []),
        ("SELECT * FROM url('http://127.0.0.1:1/', CSV, 'x String')", "table_function", []),
        (f"SELECT * FROM remote('127.0.0.1', {db}, events)", "table_function", []),
        # A comma after a join's ON condition starts the FROM list's next table.
        (
            f"SELECT 1 FROM {db}.events AS e JOIN {db}.events AS f ON e.day = f.day,"
            " url('http://127.0.0.1:1/', CSV, 'x String') AS u",
            "table_function",
            [],
        ),
        ("SELECT dictGet('d', 'v', toUInt64(1))", "by_name_lookup", []),
        ("SELECT joinGet('j', 'v', toUInt64(1))", "by_name_lookup", []),
        ("SELECT getSettingOrDefault('max_threads', 1)", "by_name_lookup", []),
        ("SELECT currentUser(), hostName()", "connection_detail", []),
        # The target runs a scalar or EXISTS subquery while it plans the statement, so not
        # even the plan statement is sent.
        (f"SELECT (SELECT count() FROM {db}.private_notes)", "subquery", []),
        (
            f"SELECT day FROM {db}.events WHERE day = today()"
            f" AND EXISTS (SELECT 1 FROM {db}.private_notes WHERE note LIKE 'a%')",
            "subquery",
            [],
        ),
        # A bracket in an IN's set that does not fill it holds a scalar subquery.
        (f"{filtered} AND 1 IN ((SELECT count() FROM {db}.private_notes), 0)", "subquery", []),
        # An alias spelled FROM opens no FROM list: the bracket after its comma is a scalar.
        (
            f"SELECT 1 AS from, (SELECT throwIf(count() > 0) FROM {db}.private_notes"
            " WHERE note LIKE 'a%')",
            "subquery",
            [],
        ),
        # A column named select opens no query: the bracket is substring's argument.
        (
            f"SELECT substring(1 + select FROM (SELECT throwIf(count() > 0)"
            f" FROM {db}.private_notes WHERE note LIKE 'a%'))",
            "subquery",
            [],
        ),
        # The target runs an EXPLAIN in brackets while it plans, as a table too.
        (
            f"{filtered} AND throwIf((EXPLAIN ESTIMATE SELECT * FROM {db}.private_notes"
            " WHERE note = 'a') IS NULL) = 0",
            "subquery",
            [],
        ),
        (f"SELECT * FROM (EXPLAIN ESTIMATE SELECT * FROM {db}.private_notes)", "subquery", []),
        # The target skips a no-break space between tokens: refused before the subquery it
        # would hide from the text rules is sent, not even as the plan statement.
        (
            f"{filtered} AND (\u00a0SELECT throwIf(count() > 0) FROM {db}.private_notes"
            " WHERE note LIKE 'a%') = 0",
            "syntax",
            [],
        ),
        (f"SELECT note FROM {db}.private_notes", "table_not_allowed", ["guard"]),
        (f"SELECT count() FROM {db}.events", "required_filter", ["guard"]),
        # Escapes the target decodes to line breaks, which its plan would print raw.
        (f'SELECT 1 AS "a\\nPROJECTION COLUMNS\\n ", note FROM {db}.private_notes', "syntax", []),
        (f"SELECT 1 AS `a\\x0Ab`, note FROM {db}.private_notes", "syntax", []),
        # The target reads `a$x$` as one name, so the SETTINGS clause is the statement's.
        (
            f"SELECT n AS a$x$ FROM {db}.events WHERE day = today()"
            " SETTINGS max_threads = 1 -- $x$",
            "syntax",
            [],
        ),
        # The target's own error on the plan, of no class, refuses with the rewrite.
        (f"SELECT 1 + 'a' FROM {db}.events WHERE day = today()", "unparsed", ["guard"]),
    ]
    for sql, rule, parts in cases:
        out = await _ask(served, viewer, org, {"source": SOURCE, "sql": sql})
        [call] = out["calls"]
        assert (call["status"], call["reason"], call["rewrite"]["rule"]) == (
            "refused",
            "sql_refused",
            rule,
        ), sql
        assert call["rewrite"]["operations"], sql
        assert _parts(live_targets, out["request_id"]) == parts, sql


# Each must fail on the database user alone, with the code it names. A generator such as
# `numbers` reads no data and needs no grant, so only the guard refuses it.
_BYPASS = (
    "INSERT INTO {db}.events VALUES ('2026-01-01', 1)",
    "ALTER TABLE {db}.events DELETE WHERE 1",
    "ALTER TABLE {db}.events ADD COLUMN x UInt8",
    "CREATE TABLE {db}.t (x UInt8) ENGINE = Memory",
    "DROP TABLE {db}.events",
    "TRUNCATE TABLE {db}.events",
    "OPTIMIZE TABLE {db}.events",
    "SYSTEM FLUSH LOGS query_log",
    "SET readonly = 0",
    "GRANT SELECT ON *.* TO {login}",
    "SELECT * FROM url('http://127.0.0.1:1/', CSV, 'x String')",
    "SELECT * FROM file('x.csv')",
    "SELECT * FROM remote('127.0.0.1', system.one)",
    "INSERT INTO FUNCTION file('y.csv') SELECT 1",
)
_REFUSED_CODES = {164, 497, 392, 36, 48}


@pytest.mark.parametrize("kind", ["readonly_one", "readonly_two"])
async def test_with_the_guard_bypassed_the_database_refuses_writes_and_table_functions(
    served: Any, live_targets: LiveTargets, mint_test_token: Any, kind: str
) -> None:
    from server.core.ch_errors import error_code
    from server.live.app.engines.clickhouse import client_for, statement_settings
    from server.live.domain.model import LegContext, SourceRow

    org, _, _ = await _registered(served, mint_test_token, live_targets, kind)
    stored = await head(org, NS, "events")
    assert stored is not None
    row = SourceRow.of(stored)
    db = live_targets.database
    before = live_targets.ch.query(f"SELECT count() FROM {db}.events").result_rows
    schema = live_targets.ch.query(f"DESCRIBE TABLE {db}.events").result_rows
    ctx = LegContext(
        org=org,
        request_id="bypass",
        index=0,
        deadline=time.monotonic() + 30,
        request_deadline=time.monotonic() + 31,
        principal="p-bypass",
        traceparent="",
        nonce=secrets.token_hex(4),
    )
    # None: the statement ran.
    codes: dict[str, int | None] = {}
    async with client_for(row, row.host) as client:
        for i, template in enumerate(_BYPASS):
            sql = template.format(db=db, login=row.login)
            sent = statement_settings(row, ctx, ctx.deadline, f"run{i}", op="adhoc")
            try:
                await client.command(sql, settings=sent)
                codes[sql] = None
            except DatabaseError as e:
                codes[sql] = error_code(e)
    wrong = {sql: code for sql, code in codes.items() if code not in _REFUSED_CODES}
    assert not wrong, wrong
    assert live_targets.ch.query(f"SELECT count() FROM {db}.events").result_rows == before
    assert live_targets.ch.query(f"DESCRIBE TABLE {db}.events").result_rows == schema
    assert not live_targets.ch.command(f"EXISTS TABLE {db}.t")


async def test_enabling_needs_the_approval_role(
    served: Any, live_targets: LiveTargets, mint_test_token: Any, switched_on: Any
) -> None:
    from server.settings import settings

    org, admin, _ = await _source(served, mint_test_token, live_targets)
    viewer = token(mint_test_token, org, NS, "viewer")
    filtered = f"SELECT day, n FROM {live_targets.database}.events WHERE day = today()"
    await _enabled(served, admin, org, live_targets)
    ran = await _ask(served, viewer, org, {"source": SOURCE, "sql": filtered})
    assert ran["calls"][0]["status"] == "ok", ran

    # Raised, the role turns off the switch a namespace admin turned on, without a write.
    switched_on.setattr(settings, "live_sql_approval_role", "org_admin")
    off = await _ask(served, viewer, org, {"source": SOURCE, "sql": filtered})
    assert off["calls"][0]["reason"] == "sql_disabled"
    where = {"org": org, "namespace": NS, "name": "events"}
    refused = await post(served, admin, "live.source.add", {**where, "ad_hoc_sql": True})
    assert refused.status_code == 403, refused.text[:500]
    assert refused.json()["detail"]["code"] == "AUTH_INSUFFICIENT"

    org_admin = mint_test_token(
        org=org, namespaces=["*"], roles=["org_admin"], subject="org-admin@example.com"
    )
    enabled = await post(served, org_admin, "live.source.add", {**where, "ad_hoc_sql": True})
    assert enabled.status_code == 200, enabled.text[:800]
    stored = await head(org, NS, "events")
    assert stored is not None and stored["ad_hoc_sql"] == 40
    listed = await post(served, viewer, "live.source.list", {"org": org, "namespace": NS})
    assert listed.json()["sources"][0]["ad_hoc_sql"] is True
    again = await _ask(served, viewer, org, {"source": SOURCE, "sql": filtered})
    assert again["calls"][0]["status"] == "ok", again


async def test_a_guarded_select_runs_and_is_marked_generated(
    served: Any, live_targets: LiveTargets, mint_test_token: Any, switched_on: Any
) -> None:
    from server.live.domain import digests

    org, admin, _ = await _source(served, mint_test_token, live_targets)
    await _enabled(served, admin, org, live_targets)
    viewer = token(mint_test_token, org, NS, "viewer")
    sql = f"SELECT n FROM {live_targets.database}.events WHERE day = today()"
    out = await _ask(served, viewer, org, {"source": SOURCE, "sql": sql})
    [call] = out["calls"]
    assert (call["status"], call["generated"], call["op"]) == ("ok", True, SOURCE)
    assert call["statement_digest"] == digests.statement_digest(sql)
    assert call["operation_digest"] is None
    assert call["rows"] == [{"n": 7}]
    assert call["estimate"]["ceiling"] > 0
    assert _parts(live_targets, out["request_id"]) == ["guard", "estimate", "run"]

    described = await _ask(served, viewer, org, {"source": SOURCE, "sql": "DESCRIBE events"})
    assert described["calls"][0]["status"] == "ok", described
    assert [r["name"] for r in described["calls"][0]["rows"]] == ["day", "n"]
    assert _parts(live_targets, described["request_id"]) == ["run"]


async def test_describe_estimate_only_sends_nothing(
    served: Any, live_targets: LiveTargets, mint_test_token: Any, switched_on: Any
) -> None:
    org, admin, _ = await _source(served, mint_test_token, live_targets)
    await _enabled(served, admin, org, live_targets)
    viewer = token(mint_test_token, org, NS, "viewer")
    out = await _ask(
        served, viewer, org, {"source": SOURCE, "sql": "DESCRIBE events", "estimate_only": True}
    )
    [call] = out["calls"]
    assert (call["status"], call["estimate"]["estimable"]) == ("ok", False)
    assert call["stats"]["upstream_calls"] == 0
    assert _parts(live_targets, out["request_id"]) == []


async def test_sql_is_off_when_the_deployment_switch_is_off(
    served: Any, live_targets: LiveTargets, mint_test_token: Any, switched_on: Any
) -> None:
    from server.settings import settings

    org, admin, _ = await _source(served, mint_test_token, live_targets)
    listed = await _enabled(served, admin, org, live_targets)
    assert listed["ad_hoc_sql"] is True
    switched_on.setattr(settings, "live_sql_enabled", False)
    viewer = token(mint_test_token, org, NS, "viewer")
    sql = f"SELECT n FROM {live_targets.database}.events WHERE day = today()"
    out = await _ask(served, viewer, org, {"source": SOURCE, "sql": sql})
    [call] = out["calls"]
    assert (call["status"], call["reason"]) == ("refused", "sql_disabled")
    assert _parts(live_targets, out["request_id"]) == []
    seen = await post(served, admin, "live.source.list", {"org": org, "namespace": NS})
    [row] = seen.json()["sources"]
    assert (row["ad_hoc_sql"], row["ad_hoc_sql_stored"], row["ad_hoc_sql_off"]) == (
        False,
        True,
        "deployment",
    )


async def test_another_namespaces_token_reads_a_missing_name(
    served: Any, live_targets: LiveTargets, mint_test_token: Any, switched_on: Any
) -> None:
    org, admin, _ = await _source(served, mint_test_token, live_targets)
    await _enabled(served, admin, org, live_targets)
    outsider = token(mint_test_token, org, "elsewhere", "admin")
    sql = f"SELECT n FROM {live_targets.database}.events WHERE day = today()"
    out = await _ask(
        served,
        outsider,
        org,
        {"source": SOURCE, "sql": sql},
        {"source": f"{NS}/nothing", "sql": sql},
    )
    hidden, missing = out["calls"]
    assert hidden["status"] == "not_found" and hidden["reason"] == "unknown_operation"
    same = {**missing, "id": hidden["id"], "op": SOURCE}
    same["rewrite"] = {**missing["rewrite"], "text": f"No operation {SOURCE} that you can read."}
    assert hidden == same
    assert _parts(live_targets, out["request_id"]) == []
