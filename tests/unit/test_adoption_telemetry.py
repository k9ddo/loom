import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import httpx
import pytest
from asyncpg import InvalidPasswordError
from clickhouse_connect.driver.exceptions import DatabaseError

from server.auth.revocation import SCIM_PREFIX
from server.core.errors import BackendTimeoutError
from server.insights.store import adoption_telemetry as adoption_store
from server.insights.workers import adoption_telemetry
from server.settings import Settings, settings
from server.workers import pass_context, status_store, supervisor
from server.workers.registry import enabled_workers
from tests.unit.clickhouse_local import CLICKHOUSE, ROOT, LocalCH, ddl, run

# The pass's own send: the fixture `due_pass` records sends in its place.
_SEND_REPORT = adoption_telemetry._send_report


def test_adoption_is_enabled_with_automatic_postgres_hosting_by_default() -> None:
    assert Settings.model_fields["adoption_telemetry_enabled"].default is True
    assert Settings.model_fields["adoption_telemetry_postgres_hosting"].default == "auto"


@pytest.mark.parametrize(
    ("dsn", "hosting"),
    [
        ("postgresql://user:secret@db.pg.clickhouse.cloud:5432/loom", "cloud"),
        ("postgresql:///loom?host=db.pg.clickhouse.cloud", "cloud"),
        ("postgresql:///loom?host=local&host=db.pg.clickhouse.cloud", "cloud"),
        ("postgresql://primary.neon.tech,secondary.neon.tech/loom", "cloud"),
        ("postgresql://localhost/loom", "oss"),
        ("postgresql://loom@/loom", None),
        ("postgresql://db.pg.clickhouse.cloud.example/loom", "oss"),
        ("postgresql://db.neon.tech,self-hosted.example/loom", "oss"),
    ],
)
def test_postgres_hosting_checks_managed_endpoint_suffix(dsn: str, hosting: str | None) -> None:
    assert adoption_telemetry._postgres_hosting(dsn) == hosting


@pytest.mark.parametrize("error", [TimeoutError, InvalidPasswordError])
async def test_postgres_version_failure_keeps_the_reportable_hosting_label(
    monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "adoption_telemetry_postgres_hosting", "cloud")
    monkeypatch.setattr(adoption_telemetry.pg, "fetchval", AsyncMock(side_effect=error))
    assert await adoption_telemetry._postgres_metadata() == {"postgres_hosting": "cloud"}


async def test_postgres_version_is_reported_with_implicit_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "adoption_telemetry_postgres_hosting", "auto")
    monkeypatch.setattr(settings, "pg_dsn", "postgresql:///loom")
    monkeypatch.setattr(adoption_telemetry.pg, "fetchval", AsyncMock(return_value="17.5"))
    assert await adoption_telemetry._postgres_metadata() == {"postgres_version": "17.5"}


@pytest.mark.parametrize(
    "error",
    [
        BackendTimeoutError(),
        DatabaseError("Code: 159. Timeout exceeded."),
        DatabaseError("Code: 241. Memory limit exceeded."),
    ],
)
async def test_registered_user_count_limit_preserves_daily_report(error: Exception) -> None:
    ch = AsyncMock()
    ch.query_all.side_effect = [[], error]
    ch.query_one.return_value = {"daily_successful_requests": 3, "active_accounts": 2}
    end = datetime(2026, 11, 27, tzinfo=UTC)

    report = await adoption_store.window_report(
        end - timedelta(hours=12), end, uuid4(), restricted=set(), scim_prefix=SCIM_PREFIX, ch=ch
    )

    assert report["schema_version"] == 3
    assert report["daily_successful_requests"] == 3
    assert report["active_accounts"] == 2
    assert "registered_users" not in report


async def test_half_day_report_omits_registered_users() -> None:
    ch = AsyncMock()
    ch.query_all.return_value = []
    ch.query_one.return_value = {name: 0 for name in adoption_store._DAILY_COUNTS}
    start = datetime(2026, 11, 27, tzinfo=UTC)

    report = await adoption_store.window_report(
        start,
        start + timedelta(hours=12),
        uuid4(),
        restricted=set(),
        scim_prefix=SCIM_PREFIX,
        ch=ch,
    )

    assert report["schema_version"] == 2
    assert "registered_users" not in report
    assert ch.query_all.await_count == 1


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_completed_report_counts_signed_up_users() -> None:
    """Each person with an active account naming a contact address counts once per org:
    a second namespace they own does not add one. Agent, personal, released and
    SCIM-deactivated accounts and private mirrors do not count; a SCIM revocation narrowed
    by a reactivation leaves its owner counted."""
    end = datetime(2026, 11, 27, tzinfo=UTC)
    ch = LocalCH(
        ddl("agent_events"),
        ddl("namespaces"),
        ddl("revoked_tokens"),
        """
        INSERT INTO loom.namespaces (org, namespace, owner_email, contact_email, active, tags)
        VALUES
            ('a', 'alex', 'alex', 'alex@example.com', 1, []),
            ('a', 'alex-team', 'alex', 'alex@example.com', 1, []),
            ('a', 'robin', 'robin', 'robin@example.com', 1, ['sso']),
            ('b', 'alex', 'alex', 'alex@example.com', 1, []),
            ('a', 'casey', 'casey', 'casey@example.com', 1, ['sso']),
            ('a', 'drew', 'drew', 'drew@example.com', 1, ['sso']),
            ('a', 'helper', 'helper', '', 1, ['agent']),
            ('a', 'personal-sam', 'sam', '', 1, []),
            ('a', 'gone', 'gone', 'gone@example.com', 0, []),
            ('a', 'acl-0123456789abcdef01234567', 'alex2', 'alex2@example.com', 1, [])
        """,
        """
        INSERT INTO loom.revoked_tokens (jti, expires_at, issued_before)
        VALUES
            (concat(char(0), 'scim:casey'), '2100-01-01 00:00:00', NULL),
            (concat(char(0), 'scim:drew'), '2100-01-01 00:00:00', '2026-11-01 00:00:00'),
            ('robin', '2100-01-01 00:00:00', NULL)
        """,
    )
    report = await adoption_store.window_report(
        end - timedelta(hours=12), end, uuid4(), restricted=set(), scim_prefix=SCIM_PREFIX, ch=ch
    )
    assert report["registered_users"] == 4
    assert not [name for name in report if name.startswith("active_accounts_")]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_completed_report_names_only_contact_domains_with_requests_that_day() -> None:
    """The complete day's contact counts cover domains with successful requests that day:
    an idle domain's contacts are not in `user_domains`, so the warehouse's contact
    fallback counts only the addresses at domains with requests."""
    end = datetime(2026, 11, 27, tzinfo=UTC)
    ch = LocalCH(
        ddl("agent_events"),
        ddl("namespaces"),
        ddl("revoked_tokens"),
        """
        INSERT INTO loom.namespaces (org, namespace, owner_email, contact_email)
        VALUES
            ('a', 'busy-1', 'one', 'one@busy.example'),
            ('a', 'busy-2', 'two', 'two@busy.example'),
            ('a', 'idle', 'three', 'three@idle.example')
        """,
        """
        INSERT INTO loom.agent_events (ts, org, namespace, subject, status_class, kind, slo_class)
        VALUES ('2026-11-26 10:00:00', 'a', 'busy-1', 'one', 'ok', 'request', 'interactive')
        """,
    )
    report = await adoption_store.window_report(
        end - timedelta(hours=12), end, uuid4(), restricted=set(), scim_prefix=SCIM_PREFIX, ch=ch
    )
    assert report["user_domains"] == [
        {"domain": "busy.example", "user_count": 2, "successful_requests": 1}
    ]
    assert report["registered_users"] == 3


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_public_adoption_query_covers_current_and_complete_periods() -> None:
    telemetry = ROOT / "deploy" / "telemetry"
    clock = "toDateTime('2026-11-27 18:00:00', 'UTC')"
    warehouse = (telemetry / "warehouse.sql").read_text().strip().removesuffix(";")
    setup = [
        warehouse.replace("now('UTC')", clock),
        """
        INSERT INTO loom_product_analytics.adoption_enrollments (installation_id, is_internal)
        VALUES ('internal', 1)
        """,
        """
        INSERT INTO loom_product_analytics.adoption_reports
            (installation_id, window_start, window_end, day, schema_version, loom_version,
             clickhouse_version, auth_required, requests, successful_requests, memory_requests, user_domains)
        WITH
            toDate('2026-11-27') - days_ago AS report_day,
            toDateTime(report_day, 'UTC') + toIntervalHour(if(instance = 'unfinished', 12, 0)) AS report_start
        SELECT
            instance, report_start, report_start + INTERVAL 12 HOUR,
            report_day, version, if(instance = 'smoke', '0.0.0-smoke', '1.0.0'),
            if(instance = 'smoke', '0.0.0-smoke', '26.0.0'), if(version = 1, NULL, true),
            request_count, request_count, request_count,
            [(domain, toUInt64(1), request_count)]
        FROM VALUES(
            'instance String, days_ago Int16, version UInt8, domain String, request_count UInt64',
            ('present', 1, 2, 'active.example', 1),
            ('present', 3, 2, 'zeta.example', 8),
            ('present', 30, 2, 'near-cutoff.example', 1),
            ('present', 31, 2, 'midrange.example', 1),
            ('duplicate', 2, 2, 'active.example', 2),
            ('previous', 31, 2, 'previous.example', 3),
            ('boundary', 90, 2, 'boundary.example', 1),
            ('boundary', 57, 2, 'boundary.example', 8),
            ('boundary', 1, 2, 'boundary.example', 0),
            ('expired', 91, 2, 'old.example', 1),
            ('today', 0, 2, 'today.example', 5),
            ('unfinished', 0, 2, 'unfinished.example', 99),
            ('future', -1, 2, 'future.example', 1),
            ('legacy', 1, 1, 'private.example', 1),
            ('idle', 1, 2, 'idle.example', 0),
            ('internal', 1, 2, 'internal.example', 1),
            ('smoke', 1, 2, 'smoke.example', 1)
        )
        """,
        """
        INSERT INTO loom_product_analytics.oss_metrics (day, source, artifact, metric, value)
        VALUES
            (toDate('2026-11-26'), 'crates.io', 'clickhouse-loom', 'sdk_downloads', 2),
            (toDate('2026-11-26'), 'crates.io', 'unrelated', 'sdk_downloads', 9)
        """,
    ]

    [report] = run(setup, (telemetry / "public-adoption.sql").read_text())

    totals = {
        row["comparison"]: row
        for row in map(json.loads, report["totals"])
        if row["range_days"] == 30
    }
    assert set(totals) == {"current", "current_complete", "previous_complete"}
    assert totals["current"]["memory_requests"] == 18
    assert totals["current"]["last_reported"] == "2026-11-27"
    assert totals["current_complete"]["memory_requests"] == 13
    assert totals["current_complete"]["operations"] == 13
    assert totals["current_complete"]["attributed_operations"] == 12
    assert totals["current"]["attributed_operations"] == 17
    assert totals["previous_complete"]["attributed_operations"] == 12
    assert totals["current_complete"]["last_reported"] == "2026-11-26"
    assert totals["current"]["days_reported"] == totals["current_complete"]["days_reported"] == 4
    assert totals["previous_complete"]["memory_requests"] == 12

    directories = [json.loads(row) for row in report["domain_directories"]]
    assert [
        {"range_days": row["range_days"], "domains": row["domains"]} for row in directories
    ] == [
        {"range_days": 30, "domains": ["active.example", "-"]},
        {
            "range_days": 90,
            "domains": [
                "boundary.example",
                "previous.example",
                "active.example",
                "-",
            ],
        },
        {
            "range_days": 365,
            "domains": [
                "boundary.example",
                "previous.example",
                "active.example",
                "old.example",
                "-",
            ],
        },
    ]
    [current] = [row for row in directories if row["range_days"] == 30]
    days = {
        row["period"]: row
        for row in map(json.loads, current["active_domain_trends"])
        if row["grain"] == "day"
    }
    assert days["2026-11-25"] == {
        "grain": "day",
        "period": "2026-11-25",
        "period_end": "2026-11-26",
        "companies": 1,
        "days_reported": 1,
        "complete_days_reported": 0,
    }
    assert days["2026-11-24"]["companies"] == 0
    assert "2026-11-27" not in days
    directory_rows = list(map(json.loads, report["domain_accounts"]))
    totals_by_range = {
        row["range_days"]: row
        for row in map(json.loads, report["totals"])
        if row["comparison"] == "current_complete"
    }
    version_rows = list(map(json.loads, report["versions"]))
    for range_days, total in totals_by_range.items():
        rows = [row for row in directory_rows if row["range_days"] == range_days]
        assert sum(row["successful_requests"] for row in rows) == total["operations"]
        assert sum(row["active_installations"] for row in rows) == total["active"]
        assert (
            sum(
                row["active_installations"]
                for row in version_rows
                if row["range_days"] == range_days
            )
            == total["active"]
        )
    [rust] = [json.loads(row) for row in report["oss"]]
    assert (rust["source"], rust["artifact"], rust["metric"], rust["value"]) == (
        "crates.io",
        "clickhouse-loom",
        "sdk_downloads",
        2,
    )

    growth = [json.loads(row) for row in report["growth"]]
    for grain in ("day", "week", "month"):
        bucketed = sorted(
            (row for row in growth if row["grain"] == grain), key=lambda row: row["period"]
        )
        assert sum(row["first_active"] for row in bucketed) == 6
        assert bucketed[-1]["cumulative_active"] == 6
    assert max(row["period"] for row in growth if row["grain"] == "day") == "2026-11-26"

    activity = [row for row in map(json.loads, report["activity"]) if row["range_days"] == 365]
    assert sum(row["memory_requests"] for row in activity if row["grain"] == "day") == 27
    opening = {
        row["range_days"]: (row["active"], row["operations"])
        for row in map(json.loads, report["activity"])
        if row["grain"] == "month" and row["period"] == "2026-10-01"
    }
    assert opening[30] == (1, 1)
    assert opening[90] == (3, 13)
    contacts = {
        row["range_days"]: row["companies"]
        for row in map(json.loads, report["company_trends"])
        if row["grain"] == "month" and row["period"] == "2026-10-01"
    }
    assert contacts[30] == 1
    assert contacts[90] == 4
    reported = {(row["grain"], row["period"]) for row in activity}
    observed = {(row["grain"], row["period"]) for row in growth}
    assert reported <= observed
    assert any(row["grain"] == "week" and row["first_active"] == 0 for row in growth)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_adoption_request_attribution_uses_one_complete_report_per_installation_day() -> None:
    warehouse = (
        (ROOT / "deploy" / "telemetry" / "warehouse.sql").read_text().strip().removesuffix(";")
    )
    clock = "toDateTime('2026-11-27 18:00:00', 'UTC')"
    [total] = run(
        [
            warehouse.replace("now('UTC')", clock),
            """
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version, loom_version,
                 clickhouse_version, requests, successful_requests, daily_successful_requests, user_domains)
            VALUES
                ('reported', '2026-11-26 00:00:00', '2026-11-26 12:00:00', '2026-11-26',
                 2, '1.0.0', '26.0.0', 10, 10, NULL, [('old.example', 1, 10)]),
                ('reported', '2026-11-26 12:00:00', '2026-11-27 00:00:00', '2026-11-26',
                 3, '1.0.0', '26.0.0', 5, 5, 15, [('new.example', 1, 15)]),
                ('other', '2026-11-26 00:00:00', '2026-11-26 12:00:00', '2026-11-26',
                 2, '1.0.0', '26.0.0', 10, 10, NULL, [('old.example', 1, 10)]),
                ('other', '2026-11-26 12:00:00', '2026-11-27 00:00:00', '2026-11-26',
                 3, '1.0.0', '26.0.0', 0, 0, 10, [])
            """,
        ],
        """
        SELECT operations, attributed_operations
        FROM loom_product_analytics.public_adoption_totals
        WHERE range_days = 30 AND comparison = 'current_complete'
        """,
    )
    assert total == {"operations": 25, "attributed_operations": 15}


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_complete_adoption_day_adds_missing_successful_requests_to_reported_attempts() -> None:
    warehouse = (
        (ROOT / "deploy" / "telemetry" / "warehouse.sql").read_text().strip().removesuffix(";")
    )
    rows = run(
        [
            warehouse.replace("now('UTC')", "toDateTime('2026-11-27 18:00:00', 'UTC')"),
            """
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version, loom_version, clickhouse_version,
                 requests, successful_requests, server_errors, daily_successful_requests)
            VALUES
                ('missing-half', '2026-11-26 12:00:00', '2026-11-27 00:00:00', '2026-11-26',
                 3, '1.2.3', '26.1.0', 20, 10, 10, 25),
                ('both-halves', '2026-11-26 00:00:00', '2026-11-26 12:00:00', '2026-11-26',
                 2, '1.2.3', '26.1.0', 20, 10, 10, NULL),
                ('both-halves', '2026-11-26 12:00:00', '2026-11-27 00:00:00', '2026-11-26',
                 3, '1.2.3', '26.1.0', 20, 12, 3, 20),
                ('legacy', '2026-11-26 00:00:00', '2026-11-26 12:00:00', '2026-11-26',
                 2, '1.2.3', '26.1.0', 5, 3, 1, NULL)
            """,
        ],
        """
        SELECT installation_id, requests, successful_requests, server_errors
        FROM loom_product_analytics.loom_external_adoption_daily
        """,
    )

    assert {
        row["installation_id"]: (row["requests"], row["successful_requests"], row["server_errors"])
        for row in rows
    } == {"both-halves": (40, 22, 13), "legacy": (5, 3, 1), "missing-half": (35, 25, 10)}


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_domain_lifecycle_survives_installation_changes_and_reports_only_comparable_periods() -> (
    None
):
    warehouse = (
        (ROOT / "deploy" / "telemetry" / "warehouse.sql").read_text().strip().removesuffix(";")
    )
    setup = [
        warehouse.replace("now('UTC')", "toDateTime('2026-06-08 06:00:00', 'UTC')"),
        """
        INSERT INTO loom_product_analytics.adoption_reports
            (installation_id, window_start, window_end, day, schema_version, loom_version,
             clickhouse_version, requests, successful_requests, user_domains, daily_successful_requests)
        WITH toDateTime('2026-04-27', 'UTC') + toIntervalHour(number * 12) AS start
        SELECT 'coverage', start, start + INTERVAL 12 HOUR, toDate(start), multiIf(number = 44, 1, number = 17, 3, 2),
               '1.0.0', '26.0.0', 0, 0, [], if(number = 17, 0, NULL)
        FROM numbers(84)
        WHERE number != 16
        """,
        """
        INSERT INTO loom_product_analytics.adoption_reports
            (installation_id, window_start, window_end, day, schema_version, loom_version,
             clickhouse_version, requests, successful_requests, user_domains)
        WITH toDateTime(report_day, 'UTC') + toIntervalHour(hours) AS start
        SELECT installation, start, start + INTERVAL 12 HOUR, toDate(start), schema,
               '1.0.0', '26.0.0', volume, volume, [(domain, toUInt64(1), volume)]
        FROM VALUES(
            'installation String, report_day String, domain String, volume UInt64, hours UInt8, schema UInt8',
            ('old-team', '2026-05-04', 'gmail.com', 12000, 0, 2),
            ('new-team', '2026-05-11', 'gmail.com', 12000, 0, 2),
            ('new-team', '2026-05-11', 'gmail.com', 1000000, 12, 1),
            ('returning', '2026-05-04', 'returning.example', 1, 0, 2),
            ('returning', '2026-06-01', 'returning.example', 1, 0, 2),
            ('new', '2026-06-01', 'new.example', 1, 0, 2)
        )
        """,
    ]
    rows = run(
        setup,
        "SELECT * FROM loom_product_analytics.public_adoption_lifecycle WHERE grain = 'week'",
    )
    by_period = {(row["entity"], int(row["min_requests"]), row["bucket"]): row for row in rows}

    def activity(entity: str, threshold: int, period: str) -> tuple[int, ...]:
        row = by_period[entity, threshold, period]
        assert row["complete_coverage"] == 1
        return tuple(int(row[state]) for state in ("new", "retained", "reactivated", "inactive"))

    assert activity("deployment", 0, "2026-05-11") == (1, 0, 0, 2)
    assert activity("domain", 0, "2026-05-11") == (0, 1, 0, 1)
    assert activity("domain", 50_000, "2026-05-11") == (0, 1, 0, 0)
    assert activity("domain", 1_000_000, "2026-05-11") == (0, 0, 0, 0)
    assert activity("domain", 0, "2026-06-01") == (1, 0, 1, 0)
    assert {row["bucket"] for row in rows if row["entity"] == "domain"} == {
        "2026-05-04",
        "2026-05-11",
        "2026-06-01",
    }
    assert {row["bucket"] for row in rows if row["entity"] == "deployment"} == {
        "2026-05-04",
        "2026-05-11",
        "2026-05-18",
        "2026-05-25",
        "2026-06-01",
    }


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_public_adoption_query_preserves_attribution_without_daily_measurements() -> None:
    telemetry = ROOT / "deploy" / "telemetry"
    clock = "toDateTime('2026-11-27 18:00:00', 'UTC')"
    warehouse = (telemetry / "warehouse.sql").read_text().strip().removesuffix(";")
    setup = [
        warehouse.replace("now('UTC')", clock),
        """
        INSERT INTO loom_product_analytics.adoption_enrollments (installation_id, is_internal)
        VALUES ('internal', 1)
        """,
        """
        INSERT INTO loom_product_analytics.adoption_reports
            (installation_id, window_start, window_end, day, schema_version, loom_version,
             clickhouse_version, clickhouse_hosting, postgres_hosting, postgres_version,
             requests, successful_requests, user_domains, auth_required,
             active_accounts, serving_processes, daily_successful_requests, domain_activity)
        WITH
            toDate('2026-11-27') - days_ago AS report_day,
            toDateTime(report_day, 'UTC') + toIntervalHour(hours) AS report_start,
            if(instance = 'previous', NULL, measured) AS processes,
            multiIf(instance = 'morning-only', 63, instance = 'old-id' AND days_ago = 1 AND hours = 12,
                    request_count + 5, request_count) AS domain_requests
        SELECT
            instance, report_start, report_start + INTERVAL 12 HOUR, report_day, schema,
            loom, clickhouse,
            if(instance = 'names-only', 'cloud', ''),
            if(instance = 'names-only', 'oss', ''),
            if(instance = 'names-only', '17.5', ''),
            request_count, request_count,
            if(instance = 'quiet' AND schema = 3, [], [(domain, toUInt64(87), domain_requests)]),
            if(schema = 1, NULL, true), measured, processes, if(schema = 3, domain_requests, NULL),
            if(isNull(published), [], [(domain, assumeNotNull(published), domain_requests, processes)])
        FROM VALUES(
            'instance String, days_ago Int16, schema UInt8, hours UInt8, loom String,
             clickhouse String, domain String, request_count UInt64, measured Nullable(UInt64), published Nullable(UInt64)',
            ('internal', 372, 2, 0, '0.1.0', '25.11', 'internal.example', 3, NULL, NULL),
            ('smoke-loom', 371, 2, 0, '0.0.0-smoke', '25.11', 'smoke.example', 3, NULL, NULL),
            ('smoke-ch', 371, 2, 0, '0.1.0', '0.0.0-smoke', 'smoke.example', 3, NULL, NULL),
            ('old-id', 370, 1, 0, '1.0.0', '25.12', 'private.example', 3, NULL, NULL),
            ('old-id', 100, 3, 12, '1.0.0', '25.12', 'long-running.example', 100, 1, 1),
            ('previous', 51, 3, 12, '1.1.0', '26.1.0', 'previous.example', 50, 2, 2),
            ('legacy-overlap', 9, 1, 0, '1.1.0', '26.1.0', 'legacy-only.example', 99, NULL, NULL),
            ('legacy-overlap', 9, 2, 12, '1.1.0', '26.1.0', 'legacy-only.example', 0, NULL, NULL),
            ('quiet', 7, 2, 0, '1.1.0', '26.1.0', 'quiet.example', 8, NULL, NULL),
            ('morning-only', 6, 3, 12, '1.1.0', '26.1.0', 'gmail.com', 0, 1, 1),
            ('legacy', 4, 1, 0, '1.0.0', '25.12', 'private.example', 3, NULL, NULL),
            ('old-id', 3, 3, 12, '1.0.1', '25.12.1', 'long-running.example', 25, 4, 4),
            ('names-only', 3, 2, 12, '1.1.0', '26.1.0', 'names-only.example', 3, 999, 999),
            ('quiet', 2, 3, 12, '1.1.0', '26.1.0', 'quiet.example', 0, 0, NULL),
            ('old-id', 1, 2, 0, '1.1.0', '26.1.0', 'long-running.example', 5, NULL, NULL),
            ('old-id', 1, 3, 12, '1.1.0', '26.1.0', 'long-running.example', 12, 4, 4),
            ('second-id', 1, 3, 12, '1.1.0', '26.0.0', 'long-running.example', 20, 7, 7),
            ('names-only', 1, 2, 12, '1.1.0', '26.1.0', 'names-only.example', 17, NULL, NULL),
            ('legacy', 1, 1, 0, '1.0.2', '26.1.5', 'private.example', 0, NULL, NULL),
            ('noon', 1, 3, 0, '1.2.0', '26.1.0', 'long-running.example', 0, 999, 999),
            ('internal', 1, 3, 12, '1.2.0', '26.1.0', 'long-running.example', 99, 99, 99),
            ('smoke-ch', 1, 3, 12, '1.2.0', '0.0.0-smoke', 'long-running.example', 99, 99, 99),
            ('old-id', 0, 2, 0, '1.2.3', '26.3.0', 'long-running.example', 1, NULL, NULL),
            ('unfinished', 0, 3, 12, '1.2.0', '26.1.0', 'long-running.example', 99, 99, 99)
        )
        """,
    ]

    [report] = run(setup, (telemetry / "public-adoption.sql").read_text())

    [first_observation] = map(json.loads, report["first_observation"])
    assert first_observation == {
        "day": "2025-11-22",
        "loom_version": "1.0.0",
        "clickhouse_version": "25.12",
    }
    assert all("verified_companies" not in json.loads(row) for row in report["totals"])
    [morning_activity] = [
        row
        for row in map(json.loads, report["activity"])
        if row["range_days"] == 30 and row["grain"] == "day" and row["period"] == "2026-11-21"
    ]
    assert (morning_activity["operations"], morning_activity["active"]) == (63, 1)

    directory_rows = {
        row["range_days"]: row for row in map(json.loads, report["domain_directories"])
    }
    directories = {days: row["domains"] for days, row in directory_rows.items()}
    assert directories[30] == [
        "gmail.com",
        "long-running.example",
        "names-only.example",
        "quiet.example",
        "-",
    ]
    assert directories[90] == [
        "gmail.com",
        "long-running.example",
        "previous.example",
        "names-only.example",
        "quiet.example",
        "-",
    ]
    [week] = [
        row
        for row in map(json.loads, directory_rows[30]["active_domain_trends"])
        if row["grain"] == "week" and row["period"] == "2026-11-23"
    ]
    assert week["companies"] == 2
    [personal_domain_day] = [
        row
        for row in map(json.loads, directory_rows[30]["active_domain_trends"])
        if row["grain"] == "day" and row["period"] == "2026-11-21"
    ]
    assert personal_domain_day["companies"] == 1
    company_metrics = {
        (row["range_days"], row["domain"]): (
            row["day"],
            row["active_accounts"],
            row["successful_requests"],
            row["active_installations"],
            row["loom_version"],
            row["first_seen"],
            row["last_seen"],
        )
        for row in map(json.loads, report["domain_accounts"])
    }
    # No report carries signed-up users, so an installation with a complete day in the window
    # counts the 87 contacts it names there. quiet's complete day names no domain and
    # names-only sends no complete day, so their users stay unknown.
    long_running = ("2026-11-26", 174, 62, 2, "1.1.0", "2026-08-19", "2026-11-26")
    names_only = (None, None, 20, 1, "1.1.0", "2026-11-24", "2026-11-26")
    quiet = (None, None, 8, 1, "1.1.0", "2026-11-20", "2026-11-20")
    personal = ("2026-11-26", 87, 63, 1, "1.1.0", "2026-11-21", "2026-11-21")
    assert {key: value for key, value in company_metrics.items() if key[0] != 365} == {
        (30, "long-running.example"): long_running,
        (90, "long-running.example"): long_running,
        (30, "names-only.example"): names_only,
        (90, "names-only.example"): names_only,
        (30, "quiet.example"): quiet,
        (90, "quiet.example"): quiet,
        (30, "gmail.com"): personal,
        (90, "gmail.com"): personal,
        (30, "-"): (None, None, 102, 2, "1.0.0", "2026-10-07", "2026-11-23"),
        (90, "-"): (None, None, 102, 2, "1.0.0", "2026-11-18", "2026-11-23"),
        (90, "previous.example"): ("2026-11-26", 87, 50, 1, "1.1.0", "2026-10-07", "2026-10-07"),
    }
    version_only_rows = [
        row
        for row in map(json.loads, report["domain_accounts"])
        if row["domain"] == "names-only.example"
    ]
    assert len(version_only_rows) == 3
    for row in version_only_rows:
        assert row["clickhouse_versions"] == [["cloud", "26.1.0"]]
        assert row["postgres_versions"] == [["oss", "17.5"]]
    companies = {
        (row["grain"], row["period"]): (row["companies"], row["days_reported"])
        for row in map(json.loads, report["company_trends"])
        if row["range_days"] == 30
    }
    assert companies["day", "2026-11-21"] == (1, 1)
    assert ("day", "2026-11-23") not in companies
    assert companies["day", "2026-11-24"] == (2, 1)
    assert companies["day", "2026-11-25"] == (0, 1)
    assert companies["week", "2026-11-23"] == (2, 3)

    accounts = {
        (row["grain"], row["period"]): (
            row["active_accounts"],
            row["accounts_days_reported"],
            row["account_reporting_installations"],
        )
        for row in map(json.loads, report["activity"])
        if row["range_days"] == 365
    }
    assert accounts["day", "2026-11-23"] == (None, 0, 0)
    assert accounts["day", "2026-11-25"] == (0, 1, 1)
    assert accounts["day", "2026-11-26"] == (11, 1, 2)
    assert accounts["week", "2026-11-23"] == (11, 3, 2)
    processes = {
        (row["grain"], row["period"]): (
            row["serving_processes"],
            row["processes_days_reported"],
            row["process_reporting_installations"],
        )
        for row in map(json.loads, report["activity"])
        if row["range_days"] == 365
    }
    assert processes["day", "2026-10-07"] == (None, 0, 0)
    assert processes["day", "2026-11-25"] == (0, 1, 1)
    assert processes["week", "2026-11-23"] == (11, 3, 2)

    current_versions = [
        (row["loom_version"], row["clickhouse_version"], row["active_installations"])
        for row in map(json.loads, report["versions"])
        if row["range_days"] == 30
    ]
    assert current_versions == [
        ("1.1.0", "26.1.0", 5),
        ("1.0.0", "25.12", 1),
        ("1.1.0", "26.0.0", 1),
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_public_adoption_coverage_distinguishes_observed_days_from_complete_days() -> None:
    warehouse = (
        (ROOT / "deploy" / "telemetry" / "warehouse.sql").read_text().strip().removesuffix(";")
    )
    rows = run(
        [
            warehouse.replace("now('UTC')", "toDateTime('2026-11-24 18:00:00', 'UTC')"),
            """
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version, loom_version, clickhouse_version)
            WITH toDateTime('2026-11-09', 'UTC') + toIntervalDay(number) + toIntervalHour(hours) AS start
            SELECT if(hours = 0, 'morning', 'afternoon'), start, start + INTERVAL 12 HOUR,
                   toDate(start), 2, '1.2.3', '26.1.0'
            FROM numbers(14)
            ARRAY JOIN [0, 12] AS hours
            WHERE hours = 0 OR number >= 7
            """,
            """
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version, loom_version, clickhouse_version,
                 daily_successful_requests)
            VALUES ('final-only', '2026-11-23 12:00:00', '2026-11-24 00:00:00', '2026-11-23',
                    3, '1.2.3', '26.1.0', 0)
            """,
        ],
        """
        SELECT * FROM (
            SELECT 'activity' AS series, grain, period, days_reported, complete_days_reported
            FROM loom_product_analytics.public_adoption_activity WHERE range_days = 30
            UNION ALL
            SELECT 'domain' AS series, grain, period, days_reported, complete_days_reported
            FROM loom_product_analytics.public_adoption_company_activity WHERE range_days = 30
        )
        WHERE (grain = 'week' AND period < toDate('2026-11-23'))
           OR (grain = 'day' AND period = toDate('2026-11-23'))
        """,
    )

    assert {
        (row["series"], row["grain"], row["period"]): (
            row["days_reported"],
            row["complete_days_reported"],
        )
        for row in rows
    } == {
        ("activity", "week", "2026-11-09"): (7, 0),
        ("activity", "week", "2026-11-16"): (7, 7),
        ("activity", "day", "2026-11-23"): (1, 0),
        ("domain", "week", "2026-11-09"): (7, 0),
        ("domain", "week", "2026-11-16"): (7, 7),
        ("domain", "day", "2026-11-23"): (1, 1),
    }


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_public_adoption_activity_keeps_sparse_closed_opening_periods() -> None:
    warehouse = (
        (ROOT / "deploy" / "telemetry" / "warehouse.sql").read_text().strip().removesuffix(";")
    )
    clock = "toDateTime('2026-12-01 18:00:00', 'UTC')"
    rows = run(
        [
            warehouse.replace("now('UTC')", clock),
            """
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version, loom_version, clickhouse_version)
            VALUES
                ('external', '2026-11-25 00:00:00', '2026-11-25 12:00:00', '2026-11-25', 2, '1.2.3', '26.1.0'),
                ('external', '2026-11-26 00:00:00', '2026-11-26 12:00:00', '2026-11-26', 2, '1.2.3', '26.1.0')
            """,
        ],
        """
        SELECT grain, period, period_end, days_reported, forecast_eligible, operations
        FROM loom_product_analytics.public_adoption_activity
        WHERE range_days = 30 AND grain IN ('month', 'week')
        ORDER BY period
        """,
    )

    assert rows == [
        {
            "grain": grain,
            "period": period,
            "period_end": period_end,
            "days_reported": 2,
            "forecast_eligible": 0,
            "operations": 0,
        }
        for grain, period, period_end in [
            ("month", "2026-11-01", "2026-12-01"),
            ("week", "2026-11-23", "2026-11-30"),
        ]
    ]


async def test_explicit_opt_out_skips_adoption_collection(monkeypatch: pytest.MonkeyPatch) -> None:
    assert Settings.model_fields["adoption_telemetry_enabled"].default is True
    monkeypatch.setattr(settings, "adoption_telemetry_enabled", False)
    ch = AsyncMock()
    http = AsyncMock()
    monkeypatch.setattr(adoption_telemetry, "get_client", ch)
    monkeypatch.setattr(adoption_telemetry, "get_http_client", http)

    assert "adoption_telemetry" not in {worker.name for worker in enabled_workers()}
    assert not await adoption_telemetry.first_pass_due()
    await adoption_telemetry.run_pass()
    ch.assert_not_called()
    http.assert_not_called()


def test_adoption_worker_checks_every_five_minutes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "adoption_telemetry_enabled", True)
    worker = next(worker for worker in enabled_workers() if worker.name == "adoption_telemetry")
    assert worker.interval_seconds == 300


@pytest.mark.parametrize(
    ("cursor", "due"),
    [
        ("", True),
        ("/2026-11-24T12:50:00+00:00", True),
        ("2026-11-23T00:00:00+00:00", True),
        ("2026-11-23T12:00:00+00:00", False),
        ("2026-11-23T12:00:00+00:00/2026-11-24T12:50:00+00:00", False),
    ],
)
async def test_boot_reports_unacknowledged_windows_without_a_stagger(
    monkeypatch: pytest.MonkeyPatch, cursor: str, due: bool
) -> None:
    monkeypatch.setattr(settings, "adoption_telemetry_enabled", True)
    monkeypatch.setattr(
        adoption_telemetry, "utc_now", lambda: datetime(2026, 11, 24, 12, 59, tzinfo=UTC)
    )
    monkeypatch.setattr(status_store, "resume_cursor", AsyncMock(return_value=cursor))
    monkeypatch.setattr(status_store, "last_pass_finished", AsyncMock(return_value=None))
    worker = next(worker for worker in enabled_workers() if worker.name == "adoption_telemetry")

    delay, state = await supervisor._begin_loop(worker)

    assert state.cursor == cursor
    assert (delay, state.trigger) == (
        (0, "first_pass") if due else (supervisor.first_pass_delay(worker), "boot")
    )


async def test_missing_deployment_id_surfaces_status_without_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "adoption_telemetry_enabled", True)
    monkeypatch.setattr(adoption_telemetry, "get_client", object)
    monkeypatch.setattr(adoption_telemetry, "recorded_authority", AsyncMock(return_value=None))
    http = AsyncMock()
    monkeypatch.setattr(adoption_telemetry, "get_http_client", http)

    with pass_context.ensure_pass("adoption_telemetry") as ctx:
        await adoption_telemetry.run_pass()
        assert ctx.outcome == {"status": "missing_deployment_id"}
        assert ctx.cursor == ""
    http.assert_not_called()


@pytest.fixture
def due_pass(monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, Mock]]:
    """A pass with a window and a snapshot due, whose reports and sends are recorded, and
    the hosts the outbound host check tells its observers. The allowlist is built afresh
    for the test and dropped after it."""
    from server.core import hosts

    monkeypatch.setattr(settings, "adoption_telemetry_enabled", True)
    monkeypatch.setattr(
        adoption_telemetry, "utc_now", lambda: datetime(2026, 11, 24, 3, tzinfo=UTC)
    )
    monkeypatch.setattr(
        adoption_telemetry,
        "recorded_authority",
        AsyncMock(return_value={"deployment_id": str(uuid4())}),
    )
    monkeypatch.setattr(adoption_telemetry, "get_client", object)
    made = {
        "window": AsyncMock(return_value={}),
        "snapshot": AsyncMock(return_value={}),
        "send": AsyncMock(return_value=True),
        "told": Mock(),
    }
    monkeypatch.setattr(adoption_telemetry, "window_report", made["window"])
    monkeypatch.setattr(adoption_telemetry, "domain_snapshot", made["snapshot"])
    monkeypatch.setattr(adoption_telemetry, "_send_report", made["send"])
    monkeypatch.setattr(hosts, "_observers", [lambda h, c, m: made["told"](h, m)])
    monkeypatch.setattr(settings, "outbound_hosts_implicit", True)
    hosts._allow_cache.clear()
    yield made
    hosts._allow_cache.clear()


async def test_under_enforce_an_unlisted_collector_is_not_sent_and_the_pass_does_not_fail(
    monkeypatch: pytest.MonkeyPatch, due_pass: dict[str, Mock]
) -> None:
    """The refused report is recorded as not sent: no report is built, nothing is sent,
    the observers hear of the collector once, no failure is noted and the cursor stays, so
    the window is reported once the host is listed."""
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "api.example.com")
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")

    with pass_context.ensure_pass("adoption_telemetry") as ctx:
        await adoption_telemetry.run_pass()
        assert ctx.outcome["status"] == "egress_refused"
        assert UUID(ctx.outcome["installation_id"]).version == 5
        assert ctx.cursor == "" and ctx.count == 0 and ctx.failures == []
    for unused in ("window", "snapshot", "send"):
        due_pass[unused].assert_not_called()
    due_pass["told"].assert_called_once_with("loom.clickhouse.com", "enforce")


@pytest.mark.parametrize(
    ("mode", "allowlist", "implicit"),
    [
        pytest.param("enforce", "loom.clickhouse.com", True, id="listed"),
        pytest.param("enforce", "loom.clickhouse.com", False, id="listed-with-the-listing-off"),
        pytest.param("report", "api.example.com", True, id="report"),
        pytest.param("off", "", True, id="off"),
    ],
)
async def test_a_collector_the_check_lets_go_is_sent_as_before(
    monkeypatch: pytest.MonkeyPatch,
    due_pass: dict[str, Mock],
    mode: str,
    allowlist: str,
    implicit: bool,
) -> None:
    """Only enforce asks before the reports are built: under report the send itself tells
    the observers, so the pass asks nothing here and tells them nothing twice."""
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", allowlist)
    monkeypatch.setattr(settings, "outbound_hosts_mode", mode)
    monkeypatch.setattr(settings, "outbound_hosts_implicit", implicit)

    with pass_context.ensure_pass("adoption_telemetry") as ctx:
        await adoption_telemetry.run_pass()
        assert "status" not in ctx.outcome
        assert ctx.cursor == "2026-11-23T12:00:00+00:00/2026-11-24T02:55:00+00:00"
    assert [call.args[1] for call in due_pass["send"].await_args_list] == [
        "window_start",
        "observed_at",
    ]
    due_pass["told"].assert_not_called()


@pytest.fixture
def collector(monkeypatch: pytest.MonkeyPatch, due_pass: dict[str, Mock]) -> list[httpx.Request]:
    """The pass's own send in place of the recorded one, through the outbound host hook
    to a collector that acknowledges what it is sent: the requests that reached it."""
    from server.core import hosts

    reached: list[httpx.Request] = []

    def acknowledge(request: httpx.Request) -> httpx.Response:
        reached.append(request)
        return httpx.Response(200, json={"stored": True, **json.loads(request.content)})

    client = hosts.egress_client(transport=httpx.MockTransport(acknowledge))
    monkeypatch.setattr(adoption_telemetry, "get_http_client", lambda: client)
    monkeypatch.setattr(adoption_telemetry, "_send_report", _SEND_REPORT)
    due_pass["window"].return_value = {"installation_id": "i-1", "window_start": "w-1"}
    due_pass["snapshot"].return_value = {"installation_id": "i-1", "observed_at": "o-1"}
    return reached


async def test_under_report_the_send_itself_tells_the_observers_once(
    monkeypatch: pytest.MonkeyPatch, due_pass: dict[str, Mock], collector: list[httpx.Request]
) -> None:
    """The pass asks nothing under report: a send goes through the hook, which tells
    the observers of the unlisted collector and lets the report go. One report is due
    here (the snapshot read answers its limit), so they are told once."""
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "api.example.com")
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    due_pass["snapshot"].return_value = None

    with pass_context.ensure_pass("adoption_telemetry") as ctx:
        await adoption_telemetry.run_pass()
        assert ctx.cursor.startswith("2026-11-23T12:00:00+00:00/") and ctx.failures == []
    assert [str(request.url) for request in collector] == [adoption_telemetry._COLLECTOR_URL]
    due_pass["told"].assert_called_once_with("loom.clickhouse.com", "report")


async def test_a_send_refused_after_the_pass_asked_does_not_fail_the_pass(
    monkeypatch: pytest.MonkeyPatch, due_pass: dict[str, Mock], collector: list[httpx.Request]
) -> None:
    """The mode is saved as enforce while the pass builds its first report: the pass
    asked nothing under report, the hook refuses its send and tells the observers once,
    and the pass ends there as its own refusal does: the snapshot due after it is not
    read, nothing is sent, no failure is noted and the cursor is left for the next pass."""
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "api.example.com")
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    report = due_pass["window"].return_value

    async def built_while_the_mode_is_saved(*args: Any, **kwargs: Any) -> dict[str, Any]:
        monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
        return dict(report)

    due_pass["window"].side_effect = built_while_the_mode_is_saved

    with pass_context.ensure_pass("adoption_telemetry") as ctx:
        await adoption_telemetry.run_pass()
        assert ctx.outcome["status"] == "egress_refused"
        assert UUID(ctx.outcome["installation_id"]).version == 5
        assert ctx.cursor == "" and ctx.count == 0 and ctx.failures == []
    assert collector == []
    due_pass["snapshot"].assert_not_called()
    due_pass["told"].assert_called_once_with("loom.clickhouse.com", "enforce")


async def test_with_the_listing_off_and_no_list_the_collector_is_refused(
    monkeypatch: pytest.MonkeyPatch, due_pass: dict[str, Mock]
) -> None:
    """Loopback only (enforce, the listing off, an empty allowlist) with adoption reports
    left on: the pass records the refusal and goes on to its next interval."""
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "")
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)

    with pass_context.ensure_pass("adoption_telemetry") as ctx:
        await adoption_telemetry.run_pass()
        assert ctx.outcome["status"] == "egress_refused" and ctx.failures == []
    due_pass["send"].assert_not_called()


async def test_snapshot_read_limit_skips_only_the_live_report(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "adoption_telemetry_enabled", True)
    now = datetime(2026, 11, 24, 3, tzinfo=UTC)
    monkeypatch.setattr(adoption_telemetry, "utc_now", lambda: now)
    deployment_id = uuid4()
    monkeypatch.setattr(
        adoption_telemetry,
        "recorded_authority",
        AsyncMock(return_value={"deployment_id": str(deployment_id)}),
    )
    ch = AsyncMock()
    ch.query_all.side_effect = DatabaseError("Code: 158. Limit for rows to read exceeded.")
    monkeypatch.setattr(adoption_telemetry, "get_client", lambda: ch)
    monkeypatch.setattr(adoption_telemetry, "window_report", AsyncMock(return_value={}))
    send = AsyncMock(return_value=True)
    monkeypatch.setattr(adoption_telemetry, "_send_report", send)

    with pass_context.ensure_pass("adoption_telemetry") as ctx:
        await adoption_telemetry.run_pass()
        assert ctx.cursor == "2026-11-23T12:00:00+00:00/2026-11-24T02:55:00+00:00"
        assert ctx.outcome["snapshot"] == "read_limit"
    send.assert_awaited_once_with(
        {"auth_required": settings.auth_actually_required()}, "window_start"
    )
    assert ch.query_all.await_args.kwargs["settings"] == adoption_store._SNAPSHOT_READ_LIMITS
    assert ch.query_all.await_count == 1


async def test_loom_lite_reports_chdb_hosting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "adoption_telemetry_enabled", True)
    monkeypatch.setattr(settings, "storage", "chdb")
    monkeypatch.setattr(
        adoption_telemetry, "utc_now", lambda: datetime(2026, 11, 24, 3, tzinfo=UTC)
    )
    monkeypatch.setattr(
        adoption_telemetry,
        "recorded_authority",
        AsyncMock(return_value={"deployment_id": str(uuid4())}),
    )
    monkeypatch.setattr(adoption_telemetry, "get_client", object)
    window = {"clickhouse_version": "26.11.1.1", "clickhouse_hosting": "oss"}
    monkeypatch.setattr(adoption_telemetry, "window_report", AsyncMock(return_value=window))
    monkeypatch.setattr(adoption_telemetry, "domain_snapshot", AsyncMock(return_value=None))
    send = AsyncMock(return_value=True)
    monkeypatch.setattr(adoption_telemetry, "_send_report", send)

    with pass_context.ensure_pass("adoption_telemetry"):
        await adoption_telemetry.run_pass()
    report = send.await_args.args[0]
    assert (report["clickhouse_hosting"], report["clickhouse_version"]) == ("chdb", "26.11.1.1")


async def test_live_snapshot_carries_installation_activity_without_a_domain() -> None:
    ch = AsyncMock()
    totals = {
        "clickhouse_version": "26.1.0",
        "clickhouse_hosting": "oss",
        "successful_requests": 38,
        "active_accounts": 2,
    }
    ch.query_all.side_effect = [[], [totals]]
    end = datetime(2026, 11, 27, 15, tzinfo=UTC)
    snapshot = await adoption_store.domain_snapshot(end, uuid4(), restricted=set(), ch=ch)
    assert snapshot is not None
    assert {name: snapshot[name] for name in totals} == totals
    assert snapshot["domain_activity"] == []
    assert all(
        call.kwargs["settings"] == adoption_store._SNAPSHOT_READ_LIMITS
        for call in ch.query_all.await_args_list
    )


@pytest.mark.parametrize(
    "rejection",
    [
        httpx.Response(302, headers={"Location": "https://other.example/adoption"}),
        httpx.Response(200, json={"stored": True, "window_start": "not-this-window"}),
        None,
    ],
    ids=["redirect", "wrong-acknowledgement", "oversized-acknowledgement"],
)
async def test_delivery_retries_without_recounting_after_ack(
    monkeypatch: pytest.MonkeyPatch,
    rejection: httpx.Response | None,
) -> None:
    monkeypatch.setattr(settings, "adoption_telemetry_enabled", True)
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "adoption_telemetry_postgres_hosting", "auto")
    monkeypatch.setattr(settings, "pg_dsn", "postgresql://user:secret@db.pg.clickhouse.cloud/loom")
    version = AsyncMock(return_value="17.5 (Debian 17.5-1.pgdg120+1)")
    monkeypatch.setattr(adoption_telemetry.pg, "fetchval", version)
    monkeypatch.setattr(
        adoption_telemetry, "utc_now", lambda: datetime(2026, 11, 24, 3, tzinfo=UTC)
    )
    deployment_id = uuid4()
    authority = AsyncMock(return_value={"deployment_id": str(deployment_id)})
    monkeypatch.setattr(adoption_telemetry, "recorded_authority", authority)
    monkeypatch.setattr(adoption_telemetry, "get_client", object)
    restricted_pairs = {("test", "restricted")}

    monkeypatch.setattr(adoption_telemetry, "configured_restricted_pairs", lambda: restricted_pairs)

    async def report(
        start: datetime,
        end: datetime,
        installation_id: UUID,
        *,
        restricted: set[tuple[str, str]],
        scim_prefix: str,
        ch: object,
    ) -> dict[str, str]:
        assert installation_id != deployment_id
        assert scim_prefix == SCIM_PREFIX
        assert start == datetime(2026, 11, 23, 12, tzinfo=UTC)
        assert end == datetime(2026, 11, 24, tzinfo=UTC)
        assert restricted == restricted_pairs
        return {"installation_id": str(installation_id), "window_start": start.isoformat()}

    aggregate = AsyncMock(side_effect=report)
    monkeypatch.setattr(adoption_telemetry, "window_report", aggregate)

    async def snapshot(
        end: datetime,
        installation_id: UUID,
        *,
        restricted: set[tuple[str, str]],
        ch: object,
    ) -> dict[str, str]:
        assert restricted == restricted_pairs
        assert end == datetime(2026, 11, 24, 2, 55, tzinfo=UTC)
        return {"installation_id": str(installation_id), "observed_at": end.isoformat()}

    snapshots = AsyncMock(side_effect=snapshot)
    monkeypatch.setattr(adoption_telemetry, "domain_snapshot", snapshots)
    completed: list[httpx.Request] = []

    def collect(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.host == "loom.clickhouse.com"
        assert request.url.path == "/api/v1/adoption"
        payload = json.loads(request.content)
        assert payload["postgres_hosting"] == "cloud"
        assert payload["postgres_version"] == "17.5"
        assert "db.pg.clickhouse.cloud" not in request.content.decode()
        acknowledgement = {"stored": True, **payload}
        if "observed_at" in payload:
            return httpx.Response(200, json=acknowledgement)
        completed.append(request)
        if len(completed) > 1:
            return httpx.Response(200, json=acknowledgement)
        if rejection is not None:
            return rejection
        padded = json.dumps(acknowledgement).encode().ljust(4097, b" ")
        return httpx.Response(200, content=padded)

    async with httpx.AsyncClient(transport=httpx.MockTransport(collect)) as client:
        monkeypatch.setattr(adoption_telemetry, "get_http_client", lambda: client)
        with pass_context.ensure_pass("adoption_telemetry") as ctx:
            await adoption_telemetry.run_pass()
            assert ctx.outcome == {"installation_id": str(aggregate.await_args.args[2])}
            assert ctx.cursor == "/2026-11-24T02:55:00+00:00" and ctx.count == 1
            ctx.resume_cursor = ctx.cursor
            await adoption_telemetry.run_pass()
            assert ctx.cursor == "2026-11-23T12:00:00+00:00/2026-11-24T02:55:00+00:00"
            ctx.resume_cursor = ctx.cursor
            await adoption_telemetry.run_pass()

    assert len(completed) == 2 and aggregate.await_count == 2
    snapshots.assert_awaited_once()
    assert version.await_count == 2
    assert completed[0].content == completed[1].content
    payload = json.loads(completed[0].content)
    assert UUID(payload["installation_id"]).version == 5
    assert payload["window_start"] == "2026-11-23T12:00:00+00:00"


async def test_snapshot_spacing_survives_a_new_pass_and_retries_missing_ack(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "adoption_telemetry_enabled", True)
    monkeypatch.setattr(adoption_telemetry, "get_client", object)
    monkeypatch.setattr(
        adoption_telemetry,
        "recorded_authority",
        AsyncMock(return_value={"deployment_id": str(uuid4())}),
    )
    snapshot = AsyncMock(return_value={})
    monkeypatch.setattr(adoption_telemetry, "domain_snapshot", snapshot)
    send = AsyncMock(side_effect=[False, True])
    monkeypatch.setattr(adoption_telemetry, "_send_report", send)
    last_window = "2026-11-23T12:00:00+00:00"
    previous_cursor = f"{last_window}/2026-11-24T02:55:00+00:00"
    passes = [(3, 25, ""), (3, 30, ""), (3, 35, f"{last_window}/2026-11-24T03:30:00+00:00")]
    for hour, minute, expected_cursor in passes:
        now = datetime(2026, 11, 24, hour, minute, tzinfo=UTC)
        monkeypatch.setattr(adoption_telemetry, "utc_now", lambda now=now: now)
        with pass_context.ensure_pass("adoption_telemetry") as ctx:
            ctx.resume_cursor = previous_cursor
            await adoption_telemetry.run_pass()
            assert ctx.cursor == expected_cursor

    assert [call.args[0].minute for call in snapshot.await_args_list] == [25, 30]
    assert [call.args[1] for call in send.await_args_list] == ["observed_at", "observed_at"]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_public_directory_assigns_each_installation_to_one_company_or_unassigned_row(
    tmp_path: Path,
) -> None:
    telemetry = ROOT / "deploy" / "telemetry"
    today = datetime.now(UTC).date()
    yesterday = today - timedelta(days=1)
    earlier = yesterday - timedelta(days=1)
    older = today - timedelta(days=40)
    clock = f"toDateTime('{today} 01:30:00', 'UTC')"
    warehouse = (telemetry / "warehouse.sql").read_text().strip().removesuffix(";")
    rows = run(
        [
            warehouse.replace("now('UTC')", clock),
            f"""
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version, loom_version,
                 clickhouse_version, auth_required, requests, successful_requests, user_domains,
                 active_accounts, daily_successful_requests, registered_users)
            VALUES
                ('company', '{yesterday} 12:00:00', '{today} 00:00:00', '{yesterday}',
                 3, '1.3.0', '26.1.0', true, 15, 15,
                 [('company.example', 1, 20), ('gmail.com', 1, 2)], 2, 100, 3),
                ('company', '{today} 00:00:00', '{today} 12:00:00', '{yesterday}',
                 2, '1.3.0', '26.1.0', true, 20, 20, [('company.example', 1, 7)], NULL, NULL,
                 NULL),
                ('mixed', '{yesterday} 00:00:00', '{yesterday} 12:00:00', '{yesterday}',
                 2, '1.3.0', '26.1.0', NULL, 11, 11, [('mixed.example', 1, 1)], NULL, NULL,
                 NULL),
                ('mixed', '{earlier} 00:00:00', '{earlier} 12:00:00', '{earlier}',
                 1, '1.3.0', '26.1.0', NULL, 100, 100, [], NULL, NULL, NULL),
                ('no-domain', '{yesterday} 00:00:00', '{yesterday} 12:00:00', '{yesterday}',
                 2, '1.3.0', '26.1.0', true, 8, 8, [], NULL, NULL, NULL),
                ('no-domain', '{older} 00:00:00', '{older} 12:00:00', '{older}',
                 2, '1.3.0', '26.1.0', true, 4, 4, [], NULL, NULL, NULL)
            """,
            f"""
            INSERT INTO loom_product_analytics.adoption_domain_snapshots
                (schema_version, installation_id, day, observed_at, loom_version, clickhouse_version,
                 auth_required, successful_requests, active_accounts, domain_activity)
            VALUES
                (4, 'company', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', '26.1.0', true, 40, 4,
                 [('company.example', 2, 24, NULL), ('hotmail.com', 2, 5, NULL)]),
                (4, 'ambiguous', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', '26.1.0', true, 70, 5,
                 [('company.example', 1, 4, NULL), ('other.example', 2, 56, NULL)]),
                (4, 'local', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', '26.1.0', false, 90, 1,
                 [('local.example', 1, 12, NULL)]),
                (4, 'personal', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', '26.1.0', true, 36, 2,
                 [('gmail.com', 2, 36, NULL)]),
                (4, 'hotmail-only', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', '26.1.0', true, 12, 1,
                 [('hotmail.com', 1, 12, NULL)]),
                (4, 'personal-mixed', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', '26.1.0', true, 18, 2,
                 [('gmail.com', 1, 7, NULL), ('hotmail.com', 1, 10, NULL)]),
                (4, 'mixed', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', '26.1.0', true, 15, 2,
                 [('mixed.example', 2, 9, NULL)]),
                (4, 'auth-changed', '{yesterday}', '{yesterday} 23:50:00', '1.3.0', '26.1.0', false, 100, 0, []),
                (4, 'auth-changed', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', '26.1.0', true, 101, 1,
                 [('auth-changed.example', 1, 1, NULL)])
            """,
        ],
        """
        SELECT domain, successful_requests, active_installations, active_accounts, length(installations) AS details
        FROM loom_product_analytics.public_adoption_domain_accounts
        WHERE range_days = 30 ORDER BY domain
        """,
        path=tmp_path,
    )
    assert rows == [
        {
            "domain": "-",
            "successful_requests": 402,
            "active_installations": 6,
            "active_accounts": None,
            "details": 0,
        },
        {
            "domain": "company.example",
            "successful_requests": 100,
            "active_installations": 1,
            "active_accounts": 3,
            "details": 1,
        },
        {
            "domain": "gmail.com",
            "successful_requests": 36,
            "active_installations": 1,
            "active_accounts": None,
            "details": 1,
        },
        {
            "domain": "hotmail.com",
            "successful_requests": 12,
            "active_installations": 1,
            "active_accounts": None,
            "details": 1,
        },
    ]
    reasons = run(
        [],
        """
        SELECT * FROM loom_product_analytics.loom_adoption_unassigned_reasons
        ORDER BY range_days, reason
        """,
        path=tmp_path,
    )
    assert reasons == [
        {
            "range_days": days,
            "reason": reason,
            "active_installations": installations,
            "successful_requests": requests,
        }
        for days in (30, 90, 365)
        for reason, installations, requests in [
            ("ambiguous_domain", 2, 88),
            ("ineligible_activity", 3, 306),
            ("no_reported_domain", 1, 8 if days == 30 else 12),
        ]
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_public_directory_counts_users_and_reports_coverage_and_versions() -> None:
    telemetry = ROOT / "deploy" / "telemetry"
    # The warehouse view uses the fixture clock, while the snapshot TTL uses real UTC.
    today = datetime.now(UTC).date()
    yesterday = today - timedelta(days=1)
    earlier = yesterday - timedelta(days=1)
    clock = f"toDateTime('{today} 01:30:00', 'UTC')"
    warehouse = (telemetry / "warehouse.sql").read_text().strip().removesuffix(";")
    [report] = run(
        [
            warehouse.replace("now('UTC')", clock),
            """
            INSERT INTO loom_product_analytics.adoption_enrollments (installation_id, is_internal)
            VALUES ('internal', 1)
            """,
            f"""
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version,
                 loom_version, clickhouse_hosting, clickhouse_version, postgres_hosting, postgres_version,
                 requests, successful_requests,
                 daily_successful_requests, auth_required, active_accounts, user_domains, domain_activity,
                 registered_users)
            VALUES
                ('measured', '{yesterday} 12:00:00', '{today} 00:00:00', '{yesterday}',
                 3, '1.2.0', 'oss', '26.1.0', 'cloud', '17.5', 23, 23, 23, true, 3, [('live.example', 1, 23)],
                 [('live.example', 3, 23, 2)], 9),
                ('capped', '{yesterday} 12:00:00', '{today} 00:00:00', '{yesterday}',
                 3, '1.2.0', 'oss', '26.1.1', 'oss', '16.8', 4, 4, 4, true, NULL, [('capped.example', 1, 4)], [], NULL),
                ('stale', '{yesterday} 12:00:00', '{today} 00:00:00', '{yesterday}',
                 3, '1.2.0', '', '26.1.0', '', '', 1, 1, 1, true, NULL, [('stale.example', 1, 1)], [], NULL),
                ('v2-only', '{earlier} 00:00:00', '{earlier} 12:00:00', '{earlier}',
                 2, '1.1.0', 'cloud', '25.12.0', 'oss', '16.8', 6, 6, NULL, true, NULL, [('live.example', 1, 6)], [], NULL),
                ('v2-only', '{earlier - timedelta(days=1)} 12:00:00', '{earlier} 00:00:00',
                 '{earlier - timedelta(days=1)}', 3, '1.2.0', '', '26.1.0', '', '', 0, 0, 0, true, 0, [], [], 4)
            """,
            f"""
            INSERT INTO loom_product_analytics.adoption_domain_snapshots
                (schema_version, installation_id, day, observed_at, loom_version,
                 clickhouse_hosting, clickhouse_version, postgres_hosting, postgres_version,
                 auth_required, successful_requests, active_accounts, domain_activity)
            VALUES
                (4, 'measured', '{today}', '{today} 01:25:00', '1.3.0', 'cloud', '26.2.0', 'cloud', '18.1',
                 true, 9, 4,
                 [('live.example', 2, 7, 2), ('new.example', 1, 2, NULL)]),
                (4, 'measured', '{today}', '{today} 01:20:00', '1.3.0', 'oss', '26.1.0', 'cloud', '17.5',
                 true, 5, 3,
                 [('live.example', 3, 5, 1)]),
                (4, 'a', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', 'cloud', '26.1.1', 'oss', '18.1',
                 true, 3, 1,
                 [('shared.example', 1, 3, 1)]),
                (4, 'z', '{yesterday}', '{yesterday} 23:50:00', '1.2.0', '', '26.1.0', '', '16.8',
                 true, 2, 1,
                 [('shared.example', 1, 2, 1)]),
                (4, 'measured', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', 'oss', '26.1.0', 'cloud', '17.5',
                 true, 20, 3,
                 [('live.example', 3, 20, 2)]),
                (4, 'capped', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', 'cloud', '26.1.0', 'cloud', '17.5',
                 true, 11, 3,
                 [('capped.example', 1, 3, 1), ('removed.example', 2, 8, 1)]),
                (4, 'internal', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', 'oss', '26.1.9', 'oss', '14.1',
                 true, 30, 1,
                 [('internal.example', 1, 30, 1)]),
                (4, 'smoke', '{yesterday}', '{yesterday} 23:55:00', '1.3.0', 'oss', '0.0.0-smoke', 'oss', '14.1',
                 true, 50, 1,
                 [('smoke.example', 1, 50, 1)]),
                (4, 'stale', '{yesterday}', '{yesterday} 23:25:00', '1.3.0', 'oss', '26.1.0', '', '',
                 true, 30, 1,
                 [('stale.example', 1, 30, 1)])
            """,
        ],
        (telemetry / "public-adoption.sql").read_text(),
    )

    directories = [json.loads(row) for row in report["domain_directories"]]
    assert [row["range_days"] for row in directories] == [30, 90, 365]
    for directory in directories:
        assert directory["domains"] == [
            "live.example",
            "shared.example",
            "capped.example",
            "stale.example",
        ]
    accounts = {
        (row["range_days"], row["domain"]): row
        for row in map(json.loads, report["domain_accounts"])
    }
    # The two installations contribute their own latest versions and signed-up user counts.
    for range_days, count in [(30, 13), (90, 13), (365, 13)]:
        assert accounts[range_days, "live.example"] == {
            "range_days": range_days,
            "domain": "live.example",
            "active_installations": 2,
            "successful_requests": 29,
            "active_accounts": count,
            "account_reporting_installations": 2,
            "loom_version": "1.2.0",
            "clickhouse_versions": [["cloud", "25.12.0"], ["oss", "26.1.0"]],
            "postgres_versions": [["cloud", "17.5"], ["oss", "16.8"]],
            "day": yesterday.isoformat(),
            "first_seen": earlier.isoformat(),
            "last_seen": yesterday.isoformat(),
            "installations": [
                {
                    "successful_requests": 23,
                    "active_accounts": 9,
                    "loom_version": "1.2.0",
                    "clickhouse": ["oss", "26.1.0"],
                    "postgres": ["cloud", "17.5"],
                    "first_seen": yesterday.isoformat(),
                    "last_seen": yesterday.isoformat(),
                },
                {
                    "successful_requests": 6,
                    "active_accounts": 4,
                    "loom_version": "1.1.0",
                    "clickhouse": ["cloud", "25.12.0"],
                    "postgres": ["oss", "16.8"],
                    "first_seen": earlier.isoformat(),
                    "last_seen": earlier.isoformat(),
                },
            ],
        }
    # Without signed-up users, capped and stale count the contact addresses they report.
    capped = accounts[30, "capped.example"]
    assert capped["successful_requests"] == 4
    assert capped["active_accounts"] == 1
    assert capped["account_reporting_installations"] == 1
    assert capped["loom_version"] == "1.2.0"
    assert capped["clickhouse_versions"] == [["oss", "26.1.1"]]
    assert capped["postgres_versions"] == [["oss", "16.8"]]
    stale = accounts[30, "stale.example"]
    assert stale["successful_requests"] == 1
    assert stale["active_installations"] == 1
    assert stale["active_accounts"] == 1
    assert stale["day"] == yesterday.isoformat()
    assert stale["clickhouse_versions"] == [["", "26.1.0"]]
    shared = accounts[30, "shared.example"]
    assert shared["active_installations"] == 2
    assert shared["loom_version"] == "1.3.0"
    assert shared["clickhouse_versions"] == [["", "26.1.0"], ["cloud", "26.1.1"]]
    assert shared["postgres_versions"] == [["", "16.8"], ["oss", "18.1"]]
    assert [row["active_accounts"] for row in shared["installations"]] == [None, None]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_directory_users_are_signed_up_users_else_contact_addresses() -> None:
    """Each installation's users are its signed-up users from its latest complete day in the
    window that reports them, else the distinct contact addresses of its latest complete day
    that names any, else unknown."""
    telemetry = ROOT / "deploy" / "telemetry"
    today = datetime.now(UTC).date()
    old, earlier, yesterday = (today - timedelta(days=d) for d in (40, 2, 1))
    clock = f"toDateTime('{today} 01:30:00', 'UTC')"
    warehouse = (telemetry / "warehouse.sql").read_text().strip().removesuffix(";")

    def complete(installation: str, day: object, domains: str, registered: str) -> str:
        return (
            f"('{installation}', '{day} 12:00:00', '{day} 12:00:00' + INTERVAL 12 HOUR, '{day}',"
            f" 3, '1.3.0', 'oss', '26.1.0', 9, 9, 9, true, 2, {domains}, {registered})"
        )

    def half_day(installation: str, day: object) -> str:
        return (
            f"('{installation}', '{day} 00:00:00', '{day} 12:00:00', '{day}',"
            f" 2, '1.3.0', 'oss', '26.1.0', 9, 9, NULL, true, NULL,"
            f" [('{installation}.example', 6, 9)], NULL)"
        )

    rows = ", ".join(
        [
            complete("signed", earlier, "[('signed.example', 2, 9)]", "7"),
            complete("signed", yesterday, "[('signed.example', 2, 9)]", "8"),
            complete("late", earlier, "[('late.example', 2, 9)]", "6"),
            complete("late", yesterday, "[('late.example', 2, 9)]", "NULL"),
            complete("contacts", earlier, "[('contacts.example', 3, 9)]", "NULL"),
            complete(
                "contacts", yesterday, "[('contacts.example', 4, 8), ('gmail.com', 1, 1)]", "NULL"
            ),
            complete("quiet", earlier, "[('quiet.example', 3, 9)]", "NULL"),
            complete("quiet", yesterday, "[]", "NULL"),
            half_day("unknown", yesterday),
            complete("expired", old, "[('expired.example', 5, 9)]", "50"),
            half_day("expired", yesterday),
        ]
    )
    [report] = run(
        [
            warehouse.replace("now('UTC')", clock),
            f"""
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version,
                 loom_version, clickhouse_hosting, clickhouse_version,
                 requests, successful_requests, daily_successful_requests, auth_required,
                 active_accounts, user_domains, registered_users)
            VALUES {rows}
            """,
        ],
        (telemetry / "public-adoption.sql").read_text(),
    )
    users = {
        (row["range_days"], row["domain"]): (
            row["active_accounts"],
            row["account_reporting_installations"],
        )
        for row in map(json.loads, report["domain_accounts"])
    }
    for range_days in (30, 90, 365):
        assert users[range_days, "signed.example"] == (8, 1)
        assert users[range_days, "late.example"] == (6, 1)
        assert users[range_days, "contacts.example"] == (5, 1)
        # A complete day that names no domain reports no contacts, not zero.
        assert users[range_days, "quiet.example"] == (3, 1)
        assert users[range_days, "unknown.example"] == (None, 0)
    # Signed-up users from a day outside the window do not count in it.
    assert users[30, "expired.example"] == (None, 0)
    assert users[90, "expired.example"] == (50, 1)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_directory_attributes_reports_that_do_not_say_whether_auth_is_required() -> None:
    """A build from before `auth_required` reports NULL; its reported domain still names it.
    An installation that says auth is off stays in the unassigned row."""
    telemetry = ROOT / "deploy" / "telemetry"
    today = datetime.now(UTC).date()
    day = today - timedelta(days=2)
    clock = f"toDateTime('{today} 01:30:00', 'UTC')"
    warehouse = (telemetry / "warehouse.sql").read_text().strip().removesuffix(";")

    def complete(installation: str, auth: str, domain: str) -> str:
        return (
            f"('{installation}', '{day} 12:00:00', '{day + timedelta(days=1)} 00:00:00', '{day}',"
            f" 3, '1.3.0', 'oss', '26.1.0', 'cloud', '17.5', 9, 9, 9, {auth}, 2,"
            f" [('{domain}', 2, 9)], [('{domain}', 2, 9, 1)])"
        )

    [report] = run(
        [
            warehouse.replace("now('UTC')", clock),
            f"""
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version,
                 loom_version, clickhouse_hosting, clickhouse_version, postgres_hosting, postgres_version,
                 requests, successful_requests,
                 daily_successful_requests, auth_required, active_accounts, user_domains, domain_activity)
            VALUES {complete("legacy", "NULL", "legacy.example")},
                   {complete("open", "false", "open.example")}
            """,
            f"""
            INSERT INTO loom_product_analytics.adoption_domain_snapshots
                (schema_version, installation_id, day, observed_at, loom_version,
                 clickhouse_hosting, clickhouse_version, postgres_hosting, postgres_version,
                 auth_required, successful_requests, active_accounts, domain_activity)
            VALUES (4, 'legacy', '{day}', '{day} 23:50:00', '1.3.0', 'oss', '26.1.0', 'cloud', '17.5',
                    NULL, NULL, NULL, [('legacy.example', 2, 9, 1)])
            """,
        ],
        (telemetry / "public-adoption.sql").read_text(),
    )
    domains = {
        (row["range_days"], row["domain"]): row["active_installations"]
        for row in map(json.loads, report["domain_accounts"])
    }
    for range_days in (30, 90, 365):
        assert domains[range_days, "legacy.example"] == 1
        assert domains[range_days, "-"] == 1
        assert (range_days, "open.example") not in domains


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_reapplying_the_warehouse_replaces_the_unassigned_snapshot_rule() -> None:
    """A warehouse built with the earlier rule (a NULL auth snapshot is unassigned) takes the
    current one when `warehouse.sql` is applied again, so a legacy snapshot is attributed."""
    telemetry = ROOT / "deploy" / "telemetry"
    today = datetime.now(UTC).date()
    day = today - timedelta(days=2)
    clock = f"toDateTime('{today} 01:30:00', 'UTC')"
    warehouse = (telemetry / "warehouse.sql").read_text().strip().removesuffix(";")
    rule = "if(isNull(auth_required), false, NOT auth_required OR successful_requests IS NULL)"
    assert warehouse.count(rule) == 2
    earlier = warehouse.replace(
        rule, "(NOT ifNull(auth_required, false) OR successful_requests IS NULL)"
    )
    [report] = run(
        [
            earlier.replace("now('UTC')", clock),
            warehouse.replace("now('UTC')", clock),
            f"""
            INSERT INTO loom_product_analytics.adoption_reports
                (installation_id, window_start, window_end, day, schema_version,
                 loom_version, clickhouse_hosting, clickhouse_version, postgres_hosting, postgres_version,
                 requests, successful_requests,
                 daily_successful_requests, auth_required, active_accounts, user_domains, domain_activity)
            VALUES ('legacy', '{day} 12:00:00', '{day + timedelta(days=1)} 00:00:00', '{day}',
                    3, '1.3.0', 'oss', '26.1.0', 'cloud', '17.5', 9, 9, 9, NULL, 2,
                    [('legacy.example', 2, 9)], [('legacy.example', 2, 9, 1)])
            """,
            f"""
            INSERT INTO loom_product_analytics.adoption_domain_snapshots
                (schema_version, installation_id, day, observed_at, loom_version,
                 clickhouse_hosting, clickhouse_version, postgres_hosting, postgres_version,
                 auth_required, successful_requests, active_accounts, domain_activity)
            VALUES (4, 'legacy', '{day}', '{day} 23:50:00', '1.3.0', 'oss', '26.1.0', 'cloud', '17.5',
                    NULL, NULL, NULL, [('legacy.example', 2, 9, 1)])
            """,
        ],
        (telemetry / "public-adoption.sql").read_text(),
    )
    domains = {
        (row["range_days"], row["domain"]) for row in map(json.loads, report["domain_accounts"])
    }
    assert (30, "legacy.example") in domains
