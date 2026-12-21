"""`live.query` in one process with scripted rows: an engine that answers each operation
the rows a test sets, read through the real row builder, and an in-memory store of live
handles that filters as `server/live/store/handles.py`'s statements do."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import machines
from server.clients import upstream_draw
from server.core.datetimes import utc_now
from server.live.app import broker, query, registrations
from server.live.domain import jsonrows
from server.live.domain.model import (
    EngineAnswer,
    JsonValue,
    Leg,
    LegContext,
    LegStats,
    Operation,
    Registration,
    Spec,
)
from server.live.store import handles as handles_store
from server.live.store import sources
from tests.fixtures.live.clickhouse import clickhouse_registration
from tests.fixtures.live.registrations import ScriptedReach, reach

NOW = datetime(2026, 1, 1, tzinfo=UTC)


@dataclass
class RowsEngine:
    """Answers each leg the rows set for its operation, read one by one through
    `jsonrows.TableBuilder` under the leg's `max_rows`, as the ClickHouse engine reads a
    stream. `decode` turns each raw row into JSON values (None: normalised); `max_bytes`
    is the bytes of row JSON a read keeps at most."""

    results: dict[str, list[list[Any]]] = field(default_factory=dict)
    decode: Callable[[Sequence[Any]], tuple[JsonValue, ...]] | None = None
    max_bytes: int = 1 << 30
    calls: list[Leg] = field(default_factory=list)
    # The raw rows each leg read, by leg id.
    read: dict[str, int] = field(default_factory=dict)

    async def __call__(self, leg: Leg, ctx: LegContext, /) -> EngineAnswer:
        await upstream_draw.draw()
        self.calls.append(leg)
        assert leg.operation is not None
        builder = jsonrows.TableBuilder(
            leg.operation.columns,
            fields=leg.fields,
            max_bytes=self.max_bytes,
            max_rows=leg.max_rows,
            reserve=broker.reserve_result_bytes,
            decode=self.decode,
        )
        n = 0
        for raw in self.results[leg.operation.id]:
            n += 1
            if not builder.add(raw):
                break
        self.read[leg.id] = n
        return EngineAnswer(
            table=builder.build(exact=builder.stopped is None),
            bytes=builder.bytes,
            stats=LegStats(elapsed_ms=1, upstream_calls=1),
            as_of=NOW,
        )


def serve(
    monkeypatch: pytest.MonkeyPatch,
    engine: RowsEngine,
    operations: Sequence[Operation],
    *,
    namespaces: Sequence[str] = ("team",),
    who: ScriptedReach | None = None,
) -> ScriptedReach:
    """Serve `operations` on a ClickHouse source `events` in each namespace, read by
    `engine`, to the caller `who` (a namespace reader by default)."""
    held: dict[tuple[str, str], Registration] = {
        (ns, "events"): clickhouse_registration("events", namespace=ns) for ns in namespaces
    }
    ops = {op.id: op for op in operations}
    caller = who or reach(hidden=False)

    async def head(org: str, namespace: str, name: str, *, fresh: bool = False) -> Any:
        return held.get((namespace, name))

    async def active_spec(reg: Registration) -> Spec:
        return Spec(reg.active_spec, reg.namespace, reg.source_name, ops)

    async def no_namespaces(org: str, *, limit: int, ch: Any = None) -> list[str]:
        return []

    monkeypatch.setattr(registrations, "head", head)
    monkeypatch.setattr(registrations, "active_spec", active_spec)
    monkeypatch.setattr(sources, "ready_namespaces", no_namespaces)
    monkeypatch.setattr(
        query.engines,
        "adapter",
        lambda e: SimpleNamespace(runner=engine) if e == "clickhouse" else None,
    )
    monkeypatch.setattr(query, "current_auth", lambda: None)
    monkeypatch.setattr(broker, "request_reach", lambda auth: caller)
    return caller


@dataclass
class MemoryHandles:
    """`loom.live_handles` in memory: every stored page row, read back with the filters
    the store's statements apply. `fail` makes the next inserts raise; `fleet` is whether
    every replica runs the table's migration."""

    rows: list[dict[str, Any]] = field(default_factory=list)
    # The deduplication token of each insert.
    inserted: list[str] = field(default_factory=list)
    fail: BaseException | None = None
    fleet: bool = True
    # Moves the store's clock, to expire what it holds.
    skew: timedelta = timedelta(0)

    def now(self) -> datetime:
        return utc_now() + self.skew

    def install(self, monkeypatch: pytest.MonkeyPatch) -> MemoryHandles:
        monkeypatch.setattr(handles_store, "insert_pages", self.insert_pages)
        monkeypatch.setattr(handles_store, "pages", self.pages)
        monkeypatch.setattr(handles_store, "page_rows", self.page_rows)
        monkeypatch.setattr(handles_store, "head", self.head)
        monkeypatch.setattr(handles_store, "org_bytes", self.org_bytes)

        async def fleet_at_cached(migration: int) -> bool:
            return self.fleet

        monkeypatch.setattr(machines, "fleet_at_cached", fleet_at_cached)
        return self

    async def insert_pages(self, rows: Sequence[Mapping[str, Any]], token: str) -> None:
        if self.fail is not None:
            raise self.fail
        self.inserted.append(token)
        self.rows.extend(dict(r) for r in rows)

    def _owned(self, org: str, handle_id: str, principal: str) -> list[dict[str, Any]]:
        now = self.now()
        return sorted(
            (
                r
                for r in self.rows
                if r["org"] == org
                and r["handle_id"] == handle_id
                and r["principal"] == principal
                and r["expires_at"] > now
            ),
            key=lambda r: r["page"],
        )

    async def pages(
        self, org: str, handle_id: str, principal: str, offset: int, end: int
    ) -> list[dict[str, Any]]:
        out = []
        for r in self._owned(org, handle_id, principal):
            within = r["first_row"] < end and r["first_row"] + r["row_count"] > offset
            if r["page"] == 0 or within:
                listed = {k: v for k, v in r.items() if k != "rows"}
                listed["page_columns"] = r["columns"] if r["page"] == 0 else ""
                listed["in_window"] = within
                out.append(listed)
        return out[: end - offset + 1]

    async def page_rows(
        self, org: str, handle_id: str, principal: str, pages: Sequence[int]
    ) -> list[str]:
        wanted = set(pages)
        return [r["rows"] for r in self._owned(org, handle_id, principal) if r["page"] in wanted]

    async def head(self, org: str, handle_id: str, grace_s: int) -> dict[str, Any] | None:
        since = self.now() - timedelta(seconds=grace_s)
        for r in self.rows:
            if (
                r["org"] == org
                and r["handle_id"] == handle_id
                and r["page"] == 0
                and r["expires_at"] > since
            ):
                return r
        return None

    async def org_bytes(self, org: str) -> int:
        now = self.now()
        return sum(r["bytes"] for r in self.rows if r["org"] == org and r["expires_at"] > now)

    def of(self, handle_id: str) -> list[dict[str, Any]]:
        return sorted(
            (r for r in self.rows if r["handle_id"] == handle_id), key=lambda r: r["page"]
        )
