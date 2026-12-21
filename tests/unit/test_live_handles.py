"""Live handles: a cut result's rows stored in pages of at most 1 MiB, read back by the
principal set that stored them and by no one else, while that caller still reads the
namespace and is in the operation's audience. An unknown handle and another caller's
answer alike; an expired one names its expiry, and the call that makes it again only for
the caller that made it."""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from server.core import ch
from server.core.datetimes import utc_now
from server.core.errors import OverloadedError, ValidationError
from server.live.api.models import HANDLE_ID_PATTERN, LiveCallIn, LiveQueryInput
from server.live.app import handles, query
from server.live.app.handles import (
    HandleExpired,
    HandleMissing,
    HandleOrigin,
    HandlePageRead,
    HandleRows,
)
from server.live.domain import outcomes
from server.live.store import handles as handles_store
from server.operations.base import Role
from server.settings import settings
from tests.fixtures.live.clickhouse import ch_operation
from tests.fixtures.live.handles import MemoryHandles, RowsEngine, serve
from tests.fixtures.live.registrations import ScriptedReach, reach

ROOT = Path(__file__).resolve().parents[2]
_COLUMNS = (("id", "UInt64"), ("pad", "String"))
# An id no handle has, whose expiry is a day away.
_UNKNOWN = f"lh_{handles._b36(int(utc_now().timestamp()) + 86_400)}_" + "0" * 32


@dataclass(eq=False)
class RoleReach(ScriptedReach):
    """A reach whose verdict a test sets per namespace and role: `roles[(namespace,
    role)]`, else the namespace's verdict."""

    roles: dict[tuple[str, Role], bool | None] = field(default_factory=dict)

    async def admits(self, namespace: str, role: Role = Role.VIEWER) -> bool | None:
        if (namespace, role) in self.roles:
            return self.roles[(namespace, role)]
        return await super().admits(namespace, role)


def _reach(subject: str = "alice@example.com", **kw: Any) -> RoleReach:
    base = reach(subject=subject)
    return RoleReach(org=base.org, subject=subject, principal=base.principal, headless=False, **kw)


@pytest.fixture
def held(monkeypatch: pytest.MonkeyPatch) -> MemoryHandles:
    store = MemoryHandles().install(monkeypatch)
    monkeypatch.setattr(handles, "utc_now", store.now)
    return store


def _result(
    rows: Any,
    *,
    audience: tuple[str, ...] = (),
    call: dict[str, Any] | None = None,
    namespace: str = "team",
    columns: Any = _COLUMNS,
) -> HandleRows:
    return HandleRows(
        rows_by_namespace={namespace: rows} if not isinstance(rows, dict) else rows,
        columns=columns,
        origin=HandleOrigin(
            source_id="src-team-events",
            source_name="events",
            op_address="team/events/daily",
            audience=audience,
            call=call if call is not None else {"op": "team/events/daily", "params": {}},
        ),
    )


async def _store(
    rows: Any, *, who: RoleReach | None = None, ttl_s: float = 900, **kw: Any
) -> handles.HandleRef | None:
    [ref] = await handles.store(
        "acme", [_result(rows, **kw)], owner=handles.owner_of(who or _reach()), ttl_s=ttl_s
    )
    return ref


def _granted(n: int) -> bool:
    """A process that grants every page's bytes."""
    return True


async def _read(
    handle_id: str,
    who: RoleReach,
    *,
    org: str = "acme",
    offset: int = 0,
    limit: int = 10,
    reserve: Callable[[int], bool] = _granted,
) -> HandlePageRead | HandleMissing | HandleExpired:
    return await handles.read(org, handle_id, who, offset=offset, limit=limit, reserve=reserve)


def _rows(n: int, pad: int = 10) -> list[list[Any]]:
    return [[i, "x" * pad] for i in range(n)]


# ---- storing


async def test_pages_hold_at_most_a_mebibyte_numbered_with_the_call_on_the_first(
    held: MemoryHandles,
) -> None:
    rows = _rows(9000, 400)  # about 3.7 MB of row JSON
    ref = await _store(rows)
    assert ref is not None
    pages = held.of(ref.handle_id)
    assert len(pages) >= 4
    assert [p["page"] for p in pages] == list(range(len(pages)))
    assert all(p["bytes"] <= handles.PAGE_BYTES for p in pages)
    assert all(p["bytes"] == len(p["rows"]) for p in pages)
    assert [p["call"] != "" for p in pages] == [True] + [False] * (len(pages) - 1)
    assert json.loads(pages[0]["call"]) == {"op": "team/events/daily", "params": {}}
    starts = [p["first_row"] for p in pages]
    assert starts == [sum(p["row_count"] for p in pages[:i]) for i in range(len(pages))]
    stored = [r for p in pages for r in json.loads(p["rows"])]
    assert stored == rows
    assert ref.bytes == sum(p["bytes"] for p in pages)
    assert ref.rows_total == 9000 and ref.total_exact


async def test_a_row_past_a_page_is_a_page_alone(held: MemoryHandles) -> None:
    rows = [[0, "a"], [1, "x" * (handles.PAGE_BYTES + 10)], [2, "b"]]
    ref = await _store(rows)
    assert ref is not None
    assert [p["row_count"] for p in held.of(ref.handle_id)] == [1, 1, 1]


async def test_each_namespace_has_pages_of_its_own(held: MemoryHandles) -> None:
    ref = await _store({"team": _rows(3), "ops": _rows(2)})
    assert ref is not None
    pages = held.of(ref.handle_id)
    assert [(p["namespace"], p["page"], p["first_row"]) for p in pages] == [
        ("team", 0, 0),
        ("ops", 1, 3),
    ]


async def test_the_id_names_its_expiry(held: MemoryHandles) -> None:
    before = utc_now()
    ref = await _store(_rows(3), ttl_s=300)
    assert ref is not None
    m = re.fullmatch(HANDLE_ID_PATTERN, ref.handle_id)
    assert m is not None
    assert int(m[1], 36) == int(ref.expires_at.timestamp())
    assert timedelta(seconds=299) < ref.expires_at - before <= timedelta(seconds=301)
    assert all(p["expires_at"] == ref.expires_at for p in held.of(ref.handle_id))


async def test_a_life_past_the_setting_is_the_setting(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "live_handle_ttl_s", 120)
    ref = await _store(_rows(3), ttl_s=3600)
    assert ref is not None
    assert (ref.expires_at - utc_now()).total_seconds() <= 120


async def test_nothing_is_stored_behind_the_fleet(held: MemoryHandles) -> None:
    held.fleet = False
    assert await _store(_rows(3)) is None
    assert not held.rows


async def test_nothing_is_stored_past_the_org_bound(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "live_handle_max_bytes_per_org", 1024 * 1024)
    first = await _store(_rows(2000, 300))  # about 0.6 MB
    assert first is not None
    assert await _store(_rows(2000, 300)) is None
    # Expired handles no longer count.
    held.skew = timedelta(seconds=901)
    assert await _store(_rows(2000, 300)) is not None


async def test_a_request_stores_its_cuts_in_one_insert_under_one_bound(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One org read and one insert for every result of a store, and the bound counts the
    results stored before each: a request cannot pass it with cuts stored side by side."""
    monkeypatch.setattr(settings, "live_handle_max_bytes_per_org", 1024 * 1024)
    reads: list[str] = []
    counted = held.org_bytes

    async def org_bytes(org: str) -> int:
        reads.append(org)
        return await counted(org)

    monkeypatch.setattr(handles_store, "org_bytes", org_bytes)
    big, small, again = await handles.store(
        "acme",
        [_result(_rows(2000, 300)), _result(_rows(10)), _result(_rows(2000, 300))],
        owner=handles.owner_of(_reach()),
        ttl_s=900,
    )
    assert big is not None and small is not None and again is None
    assert reads == ["acme"]
    assert held.inserted == [big.handle_id]
    assert {r["handle_id"] for r in held.rows} == {big.handle_id, small.handle_id}
    assert [r["page"] for r in held.of(small.handle_id)] == [0]


async def test_mapping_rows_and_bare_names_store_as_text_columns(held: MemoryHandles) -> None:
    ref = await _store(
        [{"title": "Q3 plan", "count": 3}, {"count": 4, "title": None}],
        columns=["title", "count"],
    )
    assert ref is not None
    [page] = held.of(ref.handle_id)
    assert json.loads(page["columns"]) == [["title", "String"], ["count", "String"]]
    assert json.loads(page["rows"]) == [["Q3 plan", 3], [None, 4]]


async def test_a_row_carries_its_owner(held: MemoryHandles) -> None:
    who = _reach("bob@example.com")
    ref = await _store(_rows(2), who=who, audience=("role:admin",))
    assert ref is not None
    [page] = held.of(ref.handle_id)
    assert page["principal"] == who.principal == handles.owner_of(who).principal
    assert (page["agent"], page["user_id"], page["session_id"]) == ("-", "-", "-")
    assert page["source_class"] == "external" and page["actor"]
    assert json.loads(page["audience"]) == ["role:admin"]


async def test_nothing_to_store_is_no_handle(held: MemoryHandles) -> None:
    assert await _store([]) is None


# ---- reading


async def test_the_caller_that_stored_a_handle_pages_it_in_order(held: MemoryHandles) -> None:
    who = _reach()
    rows = _rows(9000, 400)
    ref = await _store(rows, who=who)
    assert ref is not None
    got: list[list[Any]] = []
    offset = 0
    while True:
        page = await _read(ref.handle_id, who, offset=offset, limit=2500)
        assert isinstance(page, HandlePageRead)
        assert page.offset == offset and page.rows_total == 9000 and page.total_exact
        assert page.sizes == tuple(len(json.dumps(list(r))) for r in page.rows)
        got.extend(list(r) for r in page.rows)
        offset += len(page.rows)
        if not page.more:
            break
    assert got == rows


async def test_a_read_loads_the_rows_of_only_the_pages_the_process_grants(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The window's pages are listed without their rows; each page's bytes are asked of
    the process first, and only the rows of the pages it grants are read."""
    who = _reach()
    ref = await _store(_rows(9000, 400), who=who)
    assert ref is not None
    pages = held.of(ref.handle_id)
    asked: list[int] = []
    loaded: list[list[int]] = []
    listed = held.pages
    rows_of = held.page_rows

    async def listing(*args: Any) -> list[dict[str, Any]]:
        got = await listed(*args)
        assert all("rows" not in p for p in got)
        return got

    async def loading(org: str, handle_id: str, principal: str, numbers: Any) -> list[str]:
        loaded.append(list(numbers))
        return await rows_of(org, handle_id, principal, numbers)

    monkeypatch.setattr(handles_store, "pages", listing)
    monkeypatch.setattr(handles_store, "page_rows", loading)

    def first_only(n: int) -> bool:
        asked.append(n)
        return len(asked) == 1

    page = await _read(ref.handle_id, who, limit=5000, reserve=first_only)
    assert isinstance(page, HandlePageRead)
    assert asked == [pages[0]["bytes"], pages[1]["bytes"]]
    assert loaded == [[0]]
    assert len(page.rows) == pages[0]["row_count"] < 5000
    assert page.more and page.held_back

    loaded.clear()
    refused = await _read(ref.handle_id, who, reserve=lambda n: False)
    assert isinstance(refused, HandlePageRead)
    assert refused.rows == () and refused.more and refused.held_back
    assert loaded == []

    # A window the granted pages fill is not held back: the page refused past it held
    # only the row that says more follow.
    asked.clear()
    full = await _read(ref.handle_id, who, limit=pages[0]["row_count"], reserve=first_only)
    assert isinstance(full, HandlePageRead)
    assert asked == [pages[0]["bytes"], pages[1]["bytes"]]
    assert len(full.rows) == pages[0]["row_count"] and full.more and not full.held_back


async def test_rows_gone_after_their_pages_were_listed_answer_as_the_handle_now_is(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rows erased between the listing and the row read answer as an unknown handle;
    rows that expired in between answer as an expired one."""
    who = _reach()
    ref = await _store(_rows(3), who=who)
    assert ref is not None

    async def erased(*args: Any) -> list[str]:
        return []

    monkeypatch.setattr(handles_store, "page_rows", erased)
    assert await _read(ref.handle_id, who) == HandleMissing()

    async def expired(*args: Any) -> list[str]:
        held.skew = timedelta(seconds=901)
        return []

    monkeypatch.setattr(handles_store, "page_rows", expired)
    got = await _read(ref.handle_id, who)
    assert isinstance(got, HandleExpired)
    assert got.call == {"op": "team/events/daily", "params": {}}


async def test_another_principal_reads_as_an_unknown_handle(held: MemoryHandles) -> None:
    ref = await _store(_rows(3), who=_reach("alice@example.com"))
    assert ref is not None
    # Equal roles on the namespace; another subject is another principal set.
    other = _reach("bob@example.com")
    assert other.principal != _reach("alice@example.com").principal
    missing = await _read(ref.handle_id, other)
    unknown = await _read(_UNKNOWN, other)
    assert missing == unknown == HandleMissing()
    malformed = await _read("lh_nope", other)
    assert malformed == HandleMissing()


async def test_rows_read_for_another_principal_are_never_served(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The statement reads only the caller's rows; should it return another caller's,
    the read still answers as for an unknown id."""
    alice = _reach("alice@example.com")
    ref = await _store(_rows(3), who=alice)
    assert ref is not None
    filtered = held.pages

    async def unfiltered(org: str, handle_id: str, _: str, offset: int, end: int) -> Any:
        return await filtered(org, handle_id, alice.principal, offset, end)

    monkeypatch.setattr(handles_store, "pages", unfiltered)
    got = await _read(ref.handle_id, _reach("bob@example.com"))
    assert got == HandleMissing()


async def test_another_org_reads_as_an_unknown_handle(held: MemoryHandles) -> None:
    who = _reach()
    ref = await _store(_rows(3), who=who)
    assert ref is not None
    assert await _read(ref.handle_id, who, org="beta") == HandleMissing()


async def test_a_caller_who_lost_the_namespace_reads_as_an_unknown_handle(
    held: MemoryHandles,
) -> None:
    who = _reach()
    ref = await _store(_rows(3), who=who)
    assert ref is not None
    who.verdicts["team"] = False
    assert await _read(ref.handle_id, who) == HandleMissing()
    who.verdicts["team"] = None
    with pytest.raises(OverloadedError) as raised:
        await _read(ref.handle_id, who)
    assert raised.value.extra["reason"] == "reach_unverified"
    assert raised.value.extra["retry_after_s"] == 5


async def test_handle_read_rechecks_the_operation_audience(held: MemoryHandles) -> None:
    admin = _reach("admin@example.com")
    ref = await _store(_rows(3), who=admin, audience=("role:admin",))
    assert ref is not None
    page = await _read(ref.handle_id, admin)
    assert isinstance(page, HandlePageRead) and len(page.rows) == 3

    # The admin grant removed, the viewer kept.
    admin.roles[("team", Role.ADMIN)] = False
    assert await admin.admits("team") is True
    assert await _read(ref.handle_id, admin) == HandleMissing()

    admin.roles[("team", Role.ADMIN)] = None
    with pytest.raises(OverloadedError):
        await _read(ref.handle_id, admin)

    # Past its expiry, no call for a caller outside the audience.
    admin.roles[("team", Role.ADMIN)] = False
    held.skew = timedelta(seconds=901)
    expired = await _read(ref.handle_id, admin)
    assert isinstance(expired, HandleExpired) and expired.call is None


async def test_a_handle_with_no_audience_pages_for_a_reader(held: MemoryHandles) -> None:
    viewer = _reach()
    viewer.roles[("team", Role.ADMIN)] = False
    ref = await _store([{"a": 1}], who=viewer, columns=["a"], audience=())
    assert ref is not None
    page = await _read(ref.handle_id, viewer)
    assert isinstance(page, HandlePageRead) and page.rows == ((1,),)


async def test_an_expired_handle_names_the_call_only_for_its_caller(
    held: MemoryHandles,
) -> None:
    who = _reach()
    ref = await _store(_rows(3), who=who, ttl_s=60)
    assert ref is not None
    held.skew = timedelta(seconds=61)
    mine = await _read(ref.handle_id, who)
    assert isinstance(mine, HandleExpired)
    assert mine.expired_at == ref.expires_at.replace(microsecond=0)
    assert mine.call == {"op": "team/events/daily", "params": {}}

    theirs = await _read(ref.handle_id, _reach("bob@example.com"))
    assert theirs == HandleExpired(mine.expired_at, None)

    # Past the grace the rows are gone, and so is the call.
    held.skew = timedelta(seconds=60 + handles.EXPIRY_GRACE_S + 2)
    gone = await _read(ref.handle_id, who)
    assert gone == HandleExpired(mine.expired_at, None)


async def test_an_expired_id_with_no_rows_names_no_call(held: MemoryHandles) -> None:
    past = int((utc_now() - timedelta(seconds=5)).timestamp())
    handle_id = f"lh_{handles._b36(past)}_" + "a" * 32
    got = await _read(handle_id, _reach())
    assert isinstance(got, HandleExpired) and got.call is None


async def test_an_id_past_any_time_reads_as_unknown(held: MemoryHandles) -> None:
    got = await _read("lh_zzzzzzzzzz_" + "0" * 32, _reach())
    assert got == HandleMissing()


def test_every_page_read_filters_expired_rows() -> None:
    for sql in (handles_store._PAGES, handles_store._ROWS):
        assert "expires_at > now64(3)" in sql
        # Another caller's id loads no row.
        assert "principal = {principal:String}" in sql
    # The listing reads no page's rows, and the window carries its own bound.
    listed = handles_store._PAGES.split("FROM", 1)[0]
    assert re.search(r"\brows\b", listed) is None
    assert f"({handles_store._IN_WINDOW}) AS in_window" in listed
    assert "LIMIT {pages:UInt32}" in handles_store._PAGES
    assert "page IN {pages:Array(UInt32)}" in handles_store._ROWS
    assert "expires_at > now64(3)" in handles_store._ORG_BYTES
    assert "expires_at > now64(3) - toIntervalSecond({grace_s:UInt32})" in handles_store._HEAD


async def test_a_handle_is_read_with_sequential_consistency() -> None:
    """A `next` often reaches another replica than the insert that stored its pages, so
    each read of a handle waits for every insert acknowledged before it."""
    sent: list[dict[str, Any]] = []

    class Recorder:
        async def query_all(
            self, sql: str, params: Any = None, settings: dict[str, Any] | None = None
        ) -> list[dict[str, Any]]:
            sent.append(ch.statement_settings(sql, settings))
            return []

    await handles_store.pages("acme", _UNKNOWN, "p" * 64, 0, 11, ch=Recorder())  # type: ignore[arg-type]
    await handles_store.page_rows("acme", _UNKNOWN, "p" * 64, [0], ch=Recorder())  # type: ignore[arg-type]
    await handles_store.head("acme", _UNKNOWN, 900, ch=Recorder())  # type: ignore[arg-type]
    assert [s.get("select_sequential_consistency") for s in sent] == [1, 1, 1]
    assert [s.get("use_query_condition_cache") for s in sent] == [0, 0, 0]


def test_the_handles_migration_exists() -> None:
    name = f"{handles.HANDLES_MIGRATION:03d}_live_handles.sql"
    path = ROOT / "schemas" / "migrations" / name
    sql = path.read_text()
    assert f"INTERVAL {handles.EXPIRY_GRACE_S} SECOND" in sql
    # The bound the docs give a row's drop: a partition's TTL drop every 900 s, not 4 h.
    assert "merge_with_ttl_timeout = 900," in sql


def test_the_owner_is_the_reach_principal() -> None:
    who = _reach("carol@example.com")
    assert handles.owner_of(who).principal == who.principal


# ---- through live.query


@pytest.fixture
def engine(monkeypatch: pytest.MonkeyPatch) -> RowsEngine:
    engine = RowsEngine(results={"daily": [[i, f"{i:05d}" + "x" * 180] for i in range(400)]})
    return engine


def _page(handle_id: str, **kw: Any) -> LiveQueryInput:
    return LiveQueryInput(org="acme", handle=handle_id, **kw)


async def test_a_page_read_answers_unknown_and_foreign_handles_alike(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch, engine: RowsEngine
) -> None:
    alice = _reach("alice@example.com")
    serve(monkeypatch, engine, [ch_operation(columns=_COLUMNS, params=())], who=alice)
    ref = await _store(_rows(3), who=alice)
    assert ref is not None
    monkeypatch.setattr(query.broker, "request_reach", lambda auth: _reach("bob@example.com"))
    foreign = await query.handle_live_query(_page(ref.handle_id))
    unknown = await query.handle_live_query(_page(_UNKNOWN))
    for out in (foreign, unknown):
        [c] = out.calls
        assert (c.status, c.reason) == ("not_found", "handle_not_found")
        assert c.rewrite == {"text": outcomes.HANDLE_NOT_FOUND}
    assert foreign.model_dump(exclude={"request_id"}) == unknown.model_dump(exclude={"request_id"})


async def test_following_next_returns_the_whole_result_with_no_new_read(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch, engine: RowsEngine
) -> None:
    from server.core import read_envelope
    from server.core.read_envelope import ReplyBudget

    serve(monkeypatch, engine, [ch_operation(columns=_COLUMNS, params=())])
    call = LiveCallIn(op="team/events/daily", params={}, format="table")
    with read_envelope.bind_budget(ReplyBudget(chars=20_000, bound_by="call")):
        first = await query.handle_live_query(LiveQueryInput(org="acme", calls=[call]))
        [c] = first.calls
        assert c.receipt is not None and c.cut is not None and c.cut.next is not None
        rows = [*c.rows] if isinstance(c.rows, list) else []
        nxt = c.cut.next
        reads = len(engine.calls)
        while nxt is not None:
            assert nxt.arguments["format"] == "table"
            out = await query.handle_live_query(LiveQueryInput(org="acme", **nxt.arguments))
            [p] = out.calls
            assert p.status == "ok" and p.receipt is None and p.handle is None
            assert isinstance(p.rows, list)
            rows.extend(p.rows)
            nxt = p.cut.next if p.cut is not None else None
    assert len(engine.calls) == reads
    assert [r[0] for r in rows] == list(range(400))


async def test_a_read_its_byte_bound_stopped_pages_every_row_it_kept(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch, engine: RowsEngine
) -> None:
    """A read the byte bound stopped proves a lower bound only: the call and its handle
    say `rows_total_at_least`, following `next` returns every row kept, in order, and the
    last page, with nothing stored past it, is truncated with no cut."""
    from server.core import read_envelope
    from server.core.read_envelope import ReplyBudget

    engine.max_bytes = 50_000
    serve(monkeypatch, engine, [ch_operation(columns=_COLUMNS, params=())])
    call = LiveCallIn(op="team/events/daily", params={})
    with read_envelope.bind_budget(ReplyBudget(chars=20_000, bound_by="call")):
        first = await query.handle_live_query(LiveQueryInput(org="acme", calls=[call]))
        [c] = first.calls
        assert c.receipt is not None and c.handle is not None and c.cut is not None
        kept = c.receipt.rows
        assert 0 < c.row_count < kept < 400
        assert c.rows_total is None and c.rows_total_at_least == kept + 1
        assert c.handle.rows_total is None and c.handle.rows_total_at_least == kept + 1
        assert c.cut.remaining == kept - c.row_count
        rows = [r["id"] for r in c.rows or ()]
        nxt, last = c.cut.next, c
        while nxt is not None:
            out = await query.handle_live_query(LiveQueryInput(org="acme", **nxt.arguments))
            [last] = out.calls
            assert last.status == "ok" and last.rows_total_at_least == kept + 1
            rows.extend(r["id"] for r in last.rows or ())
            nxt = last.cut.next if last.cut is not None else None
    assert rows == list(range(kept))
    assert last is not c and last.truncated and last.cut is None and last.rows_total is None


async def test_the_cuts_of_a_request_are_stored_in_one_insert(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch, engine: RowsEngine
) -> None:
    from server.core import read_envelope
    from server.core.read_envelope import ReplyBudget

    engine.results["weekly"] = engine.results["daily"]
    operations = [ch_operation(op, columns=_COLUMNS, params=()) for op in ("daily", "weekly")]
    serve(monkeypatch, engine, operations)
    calls = [LiveCallIn(op=f"team/events/{op}", params={}) for op in ("daily", "weekly")]
    with read_envelope.bind_budget(ReplyBudget(chars=20_000, bound_by="call")):
        out = await query.handle_live_query(LiveQueryInput(org="acme", calls=calls))
    refs = [c.handle for c in out.calls]
    assert all(r is not None for r in refs) and len(held.inserted) == 1
    assert {r["handle_id"] for r in held.rows} == {r.id for r in refs if r is not None}


async def test_a_page_read_holds_its_rows_under_the_process_bound(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch, engine: RowsEngine
) -> None:
    """A page's rows count against the live rows a process holds, as a call's do: a
    window the bound cuts short names the next offset, and one it grants no row of is
    skipped, and the lease gives every byte back."""
    who = serve(monkeypatch, engine, [ch_operation(columns=_COLUMNS, params=())], who=_reach())
    ref = await _store(_rows(9000, 400), who=who)
    assert ref is not None
    first = held.of(ref.handle_id)[0]
    monkeypatch.setattr(query.broker, "result_bytes_per_process", lambda: first["bytes"])
    [c] = (await query.handle_live_query(_page(ref.handle_id, limit=5000))).calls
    assert c.status == "ok" and c.row_count == first["row_count"]
    assert c.cut is not None and c.cut.reason == "cap" and c.cut.next is not None
    assert c.cut.next.arguments["offset"] == first["row_count"]
    assert query.broker._RESULTS.reserved == 0

    monkeypatch.setattr(query.broker, "result_bytes_per_process", lambda: first["bytes"] - 1)
    [skipped] = (await query.handle_live_query(_page(ref.handle_id))).calls
    assert (skipped.status, skipped.reason) == ("skipped", "budget") and skipped.rows is None
    assert query.broker._RESULTS.reserved == 0


async def test_an_expired_handle_is_a_tool_error_naming_the_call_again(
    held: MemoryHandles, monkeypatch: pytest.MonkeyPatch, engine: RowsEngine
) -> None:
    who = serve(monkeypatch, engine, [ch_operation(columns=_COLUMNS, params=())], who=_reach())
    ref = await _store(_rows(3), who=who, ttl_s=60, call={"op": "team/events/daily", "params": {}})
    assert ref is not None
    held.skew = timedelta(seconds=61)
    with pytest.raises(ValidationError) as raised:
        await query.handle_live_query(_page(ref.handle_id))
    extra = raised.value.extra
    assert extra["reason"] == "handle_expired"
    assert extra["expired_at"] in raised.value.message
    assert extra["next"]["op"] == "live.query"
    assert extra["next"]["arguments"]["calls"][0]["op"] == "team/events/daily"


@pytest.mark.parametrize(
    ("body", "word"),
    [
        (
            {
                "calls": [{"op": "team/events/daily", "params": {}}],
                "handle": _UNKNOWN,
            },
            "exactly one",
        ),
        ({}, "exactly one"),
        ({"calls": [{"op": "team/events/daily", "params": {}}], "offset": 5}, "offset"),
        ({"calls": [{"op": "team/events/daily", "params": {}}], "format": "csv"}, "format"),
        ({"handle": _UNKNOWN, "handle_ttl_s": 600}, "handle_ttl_s"),
        # A page read runs nothing upstream: a deadline or a cache age would do nothing.
        ({"handle": _UNKNOWN, "deadline_ms": 5000}, "deadline_ms"),
        ({"handle": _UNKNOWN, "max_age_s": 0}, "max_age_s"),
        ({"handle": _UNKNOWN, "limit": 10_001}, "limit"),
        ({"handle": _UNKNOWN, "offset": 2**53}, "offset"),
        ({"handle": "lh_bad"}, "handle"),
    ],
)
def test_a_request_is_calls_or_a_page(body: dict[str, Any], word: str) -> None:
    with pytest.raises(ValueError, match=word):
        LiveQueryInput(org="acme", **body)
