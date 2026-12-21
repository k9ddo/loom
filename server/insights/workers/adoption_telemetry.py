"""Send live domain snapshots and completed adoption reports to the event collector."""

from __future__ import annotations

import asyncio
import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit
from uuid import NAMESPACE_URL, UUID, uuid5

import httpx

from server.auth.revocation import SCIM_PREFIX
from server.clients._http import get_client as get_http_client
from server.core import pg
from server.core.ch import get_client
from server.core.datetimes import utc_now
from server.core.errors import EgressRefused
from server.core.hosts import egress_check
from server.core.pg_profile import recorded_authority
from server.identity.app.directory import configured_restricted_pairs
from server.insights.store.adoption_telemetry import domain_snapshot, window_report
from server.settings import settings
from server.settings.catalog import url_host
from server.workers import pass_context, status_store

_COLLECTOR_URL = "https://loom.clickhouse.com/api/v1/adoption"
_WINDOW = timedelta(hours=12)
_SNAPSHOT_INTERVAL = timedelta(minutes=30)
# not a setting: the collector accepts only five-minute snapshot timestamps.
_SNAPSHOT_BUCKET_SECONDS = 300
# not a setting: the collector accepts reports up to one MiB.
_MAX_REPORT_BYTES = 1_048_576
# not a setting: bounds reads of the collector acknowledgement record.
_MAX_ACK_BYTES = 4096
_MANAGED_POSTGRES_SUFFIXES = (
    ".pg.clickhouse.cloud",
    ".rds.amazonaws.com",
    ".rds.amazonaws.com.cn",
    ".postgres.database.azure.com",
    ".neon.tech",
    ".supabase.co",
    ".pooler.supabase.com",
)
_POSTGRES_VERSION = re.compile(r"^\d+(?:\.\d+){0,2}(?:(?:beta|rc)\d+|devel)?(?=\s|$)")


def _postgres_hosting(dsn: str) -> str | None:
    parsed = urlsplit(dsn)
    host_spec = parsed.netloc.rsplit("@", 1)[-1] or parse_qs(parsed.query).get("host", [""])[-1]
    if not host_spec:
        return None
    hosts = (
        unquote(endpoint).partition(":")[0].lower().rstrip(".") for endpoint in host_spec.split(",")
    )
    return "cloud" if all(host.endswith(_MANAGED_POSTGRES_SUFFIXES) for host in hosts) else "oss"


async def _postgres_metadata() -> dict[str, str]:
    if not pg.enabled():
        return {}
    configured = settings.adoption_telemetry_postgres_hosting
    hosting = _postgres_hosting(settings.pg_dsn) if configured == "auto" else configured
    metadata = {"postgres_hosting": hosting} if hosting else {}
    try:
        # not a setting: this optional version lookup gets two seconds of the reporting budget.
        async with asyncio.timeout(2):
            version = await pg.fetchval("SHOW server_version")
    except Exception:  # noqa: BLE001 — ClickHouse activity can still be reported without a Postgres version
        return metadata
    if isinstance(version, str) and (match := _POSTGRES_VERSION.match(version)):
        metadata["postgres_version"] = match[0]
    return metadata


def _report_body(report: dict[str, Any]) -> bytes:
    encoder = json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    body = bytearray()
    for part in encoder.iterencode(report):
        chunk = part.encode("utf-8")
        if len(body) + len(chunk) > _MAX_REPORT_BYTES:
            break
        body.extend(chunk)
    else:
        return bytes(body)

    if "observed_at" in report:
        raise ValueError("adoption snapshot exceeds the collector report size limit")
    # Preserve totals and prioritise names over optional activity details.
    totals = {name: value for name, value in report.items() if name != "user_domains"}
    if "domain_activity" in totals:
        totals["domain_activity"] = []
    body = bytearray(encoder.encode(totals).encode("utf-8")[:-1])
    body.extend(b',"user_domains":[')
    if len(body) + 2 > _MAX_REPORT_BYTES:
        raise ValueError("adoption totals exceed the collector report size limit")
    names = sorted(
        report["user_domains"],
        key=lambda row: (-row["successful_requests"], -row["user_count"], row["domain"]),
    )
    for index, row in enumerate(names):
        chunk = encoder.encode(row).encode("utf-8")
        if len(body) + len(chunk) + bool(index) + 2 > _MAX_REPORT_BYTES:
            break
        if index:
            body.extend(b",")
        body.extend(chunk)
    body.extend(b"]}")
    return bytes(body)


def _reporting_window() -> tuple[datetime, datetime]:
    # Give the ledger time to flush before reading the previous window.
    cutoff = utc_now() - timedelta(hours=1)
    end = cutoff.replace(hour=cutoff.hour // 12 * 12, minute=0, second=0, microsecond=0)
    return end - _WINDOW, end


async def first_pass_due() -> bool:
    """Give the latest unacknowledged window a chance on each lease acquisition."""
    if not settings.adoption_telemetry_enabled:
        return False
    start, _ = _reporting_window()
    cursor = await status_store.resume_cursor("adoption_telemetry")
    return cursor.partition("/")[0] < start.isoformat()


async def run_pass() -> None:
    if not settings.adoption_telemetry_enabled:
        return

    ch = get_client()
    authority = await recorded_authority(ch)
    if authority is None:
        pass_context.record_outcome("adoption_telemetry", {"status": "missing_deployment_id"})
        return
    # Use a separate identifier from the storage authority used for routing.
    installation_id = uuid5(NAMESPACE_URL, f"loom/adoption/v1/{UUID(authority['deployment_id'])}")
    pass_context.record_outcome("adoption_telemetry", {"installation_id": str(installation_id)})

    # Keep the report timestamp first so the cursor sorts by window during rolling upgrades.
    window_cursor, _, snapshot_cursor = pass_context.resume_cursor().partition("/")
    start, end = _reporting_window()
    window_due = window_cursor < start.isoformat()
    # Round down to a shared bucket and leave time for ledger rows to flush.
    cutoff = int((utc_now() - timedelta(minutes=1)).timestamp())
    observed_at = datetime.fromtimestamp(cutoff - cutoff % _SNAPSHOT_BUCKET_SECONDS, tz=UTC)
    snapshot_due = snapshot_cursor <= (observed_at - _SNAPSHOT_INTERVAL).isoformat()
    if not (window_due or snapshot_due):
        return
    refused = {"installation_id": str(installation_id), "status": "egress_refused"}
    # Under enforce a collector the allowlist does not list is refused at the send: asked
    # here, the pass builds no report it cannot send and tells the observers once. Under
    # report the send itself tells them, so asking here would tell them twice.
    if settings.outbound_hosts_mode == "enforce" and egress_check(url_host(_COLLECTOR_URL)):
        pass_context.record_outcome("adoption_telemetry", refused)
        return

    metadata = {"auth_required": settings.auth_actually_required(), **await _postgres_metadata()}
    if settings.storage == "chdb":
        # Loom Lite: `clickhouse_version` is then the engine chDB embeds.
        metadata["clickhouse_hosting"] = "chdb"
    restricted = configured_restricted_pairs()
    try:
        if window_due:
            report = await window_report(
                start, end, installation_id, restricted=restricted, scim_prefix=SCIM_PREFIX, ch=ch
            )
            report.update(metadata)
            if await _send_report(report, "window_start"):
                window_cursor = start.isoformat()
                pass_context.set_cursor(f"{window_cursor}/{snapshot_cursor}")

        if not snapshot_due:
            return
        snapshot = await domain_snapshot(observed_at, installation_id, restricted=restricted, ch=ch)
        if snapshot is None:
            # Wait for the next snapshot interval before repeating a bounded read.
            pass_context.record_outcome(
                "adoption_telemetry",
                {"installation_id": str(installation_id), "snapshot": "read_limit"},
            )
        else:
            snapshot.update(metadata)
            if not await _send_report(snapshot, "observed_at"):
                return
        pass_context.set_cursor(f"{window_cursor}/{observed_at.isoformat()}")
    except EgressRefused:
        # The check's answer changed after the pass asked: the send's hook told the
        # observers, and the pass ends as its own refusal does, with no report built after.
        pass_context.record_outcome("adoption_telemetry", refused)


async def _send_report(report: dict[str, Any], timestamp_field: str) -> bool:
    pass_context.check_stop()
    try:
        async with get_http_client().stream(
            "POST",
            _COLLECTOR_URL,
            content=_report_body(report),
            headers={"Content-Type": "application/json"},
            follow_redirects=False,
            timeout=8.0,  # not a setting: allows the collector's six-second insert budget.
        ) as response:
            await _require_acknowledgement(
                response, report["installation_id"], report[timestamp_field], timestamp_field
            )
            return True
    except httpx.RequestError as exc:
        pass_context.note_failure(RuntimeError(type(exc).__name__), "adoption report")
    except ValueError as exc:
        pass_context.note_failure(exc, "adoption report")
    return False


async def _require_acknowledgement(
    response: httpx.Response, installation_id: str, timestamp: str, timestamp_field: str
) -> None:
    if not response.is_success:
        raise ValueError(f"collector returned HTTP {response.status_code}")
    body = bytearray()
    async for chunk in response.aiter_bytes(chunk_size=_MAX_ACK_BYTES):
        if len(body) + len(chunk) > _MAX_ACK_BYTES:
            raise ValueError("collector acknowledgement was too large")
        body.extend(chunk)
    try:
        result = json.loads(body)
    except ValueError:
        raise ValueError("collector returned an invalid acknowledgement") from None
    if (
        not isinstance(result, dict)
        or result.get("stored") is not True
        or result.get("installation_id") != installation_id
        or result.get(timestamp_field) != timestamp
    ):
        raise ValueError("collector returned an invalid acknowledgement")
