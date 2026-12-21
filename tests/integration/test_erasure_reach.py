"""An erasure receipt names every store its saga reached: each census key with what is
left there, the server's caches with when they are gone, the mirrors it reached and,
for a document bucket, its earlier versions. The status repeats the request's answer, a
caller of another org reads no receipt, and a mirror's receipt names its stores to a
platform admin only. A failed erasure and one in progress past a day raise the gauges
`LoomErasureBehind` reads, until the recovery pass completes them."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.auth.context import current_auth_var
from server.auth.jwt import AuthInfo
from server.core.ch import get_client
from server.core.naming import new_mirror_name
from server.erasure.api.erasure import ErasureRequestInput, ErasureStatusInput
from server.erasure.app import saga
from server.erasure.app.handlers import handle_erasure_status
from server.erasure.domain.receipts import MIRRORS
from server.erasure.store import census as erasure_census
from server.erasure.store import ledger as erasure_ledger
from server.erasure.workers import recovery
from server.observability import metrics_gauges
from server.operations.base import Role
from tests.integration._resources import unique_org

pytestmark = [pytest.mark.slow, pytest.mark.asyncio]
# Stores a namespace's census counts whatever the namespace held: the private read
# receipts, the values the secret screen held out of its documents, and the live result
# pages.
_ALWAYS_COUNTED = {"loom.read_receipts_private", "loom.knowledge_held_items", "loom.live_handles"}


@pytest.fixture
async def admin(control_plane_url: str, mint_test_token: Any) -> AsyncIterator[Any]:
    from loom import Agent

    org = unique_org("erasure-reach")
    tok = mint_test_token(org=org, namespaces=["*"], roles=["org_admin", "admin", "writer"])
    ns = f"reach-{uuid.uuid4().hex[:6]}"
    async with Agent(
        org=org, namespace=ns, agent="ops", base_url=control_plane_url, api_key=tok
    ) as a:
        yield a


def _check_reach(answer: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The answer's stores by key: every census key once, each with nothing left."""
    reached = answer["copies_reached"]
    stores = [r["store"] for r in reached]
    assert len(stores) == len(set(stores)), stores
    by_store = {r["store"]: r for r in reached}
    for key in answer["census"]:
        assert by_store[key]["residue"] == 0, by_store[key]
    assert all(r["label"] for r in reached)
    caches = by_store["process_caches"]
    assert caches["note"] == "ttl" and caches["gone_by"] is not None
    return by_store


def _seed_always_counted(ch: Any, org: str, ns: str) -> None:
    """One row of the namespace in each store of `_ALWAYS_COUNTED`: a private read
    receipt, a value the secret screen held out of a document, and a live result page."""
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    ch.insert(
        "loom.read_receipts_private",
        [[org, ns, "memory", "k1", now, "memory.get", "ops"]],
        column_names=["org", "namespace", "kind", "item_key", "ts", "operation", "actor"],
    )
    held = {
        "org": org,
        "namespace": ns,
        "source_uri": f"src://{ns}",
        "match_hmac": "a" * 64,
        "item_id": "held-1",
        "placeholder_ref": "ph-1",
        "kind": "credential",
    }
    ch.insert("loom.knowledge_held_items", [list(held.values())], column_names=list(held))
    page = {
        "org": org,
        "namespace": ns,
        "handle_id": f"lh_{uuid.uuid4().hex}",
        "page": 0,
        "actor": "ops",
        "principal": "ops",
        "source_id": "s1",
        "source_name": "analytics",
        "op_address": "analytics/events/wide",
        "digest": "d",
        "params_digest": "p",
        "columns": "[]",
        "rows": "[]",
        "first_row": 0,
        "row_count": 0,
        "rows_total": 0,
        "total_exact": 1,
        "bytes": 0,
        "expires_at": now + timedelta(days=1),
    }
    ch.insert("loom.live_handles", [list(page.values())], column_names=list(page))


def _rows_of(ch: Any, table: str, org: str, ns: str) -> int:
    return int(
        ch.query(
            f"SELECT count() FROM {table} WHERE org = {{org:String}} AND namespace = {{ns:String}}",
            parameters={"org": org, "ns": ns},
        ).result_rows[0][0]
    )


async def test_a_namespace_erasure_names_every_store_it_reached(admin: Any, ch_client: Any) -> None:
    org, ns = admin.org, admin.namespace
    await admin.memory.set("k1", {"data": "acme"}, memory_type="semantic")
    await admin.memory.get("k1")  # a receipted read
    await admin.knowledge.add("Some content for the namespace", source_uri=f"src://{ns}")
    _seed_always_counted(ch_client, org, ns)
    assert all(_rows_of(ch_client, t, org, ns) >= 1 for t in _ALWAYS_COUNTED)

    result = await admin.erasure.request_namespace(ns, requester="ops@example.com")
    assert result["status"] == "completed"
    by_store = _check_reach(result)
    assert {"loom.memory", "loom.chunks", "loom.documents", *_ALWAYS_COUNTED} <= set(by_store)
    assert set(erasure_census.census_tables("namespace")) <= set(by_store)
    assert by_store["loom.memory"]["step"]
    # Each seeded store is reached by the step that owns it, and holds nothing after.
    for table in _ALWAYS_COUNTED:
        assert by_store[table]["step"] and by_store[table]["residue"] == 0, by_store[table]
        assert _rows_of(ch_client, table, org, ns) == 0, table
    assert by_store["loom.live_handles"]["rows"] == 1  # its step owns it alone

    status = await admin.erasure.status(result["erasure_id"])
    assert status["copies_reached"] == result["copies_reached"]


async def test_a_user_erasure_names_every_store_it_reached(admin: Any) -> None:
    target = f"rita-{uuid.uuid4().hex[:6]}"
    await admin.memory.set("diet", "rita is vegetarian", memory_type="preference", user_id=target)

    result = await admin.erasure.request_user_id(target, requester="ops@example.com")
    assert result["status"] == "completed"
    assert "loom.memory" in _check_reach(result)
    status = await admin.erasure.status(result["erasure_id"])
    assert status["copies_reached"] == result["copies_reached"]


async def test_another_orgs_caller_reads_no_receipt(
    admin: Any, control_plane_url: str, mint_test_token: Any
) -> None:
    from loom import Agent

    result = await admin.erasure.request_namespace(admin.namespace, requester="ops@example.com")
    other = unique_org("erasure-reach-other")
    tok = mint_test_token(org=other, namespaces=["*"], roles=["org_admin", "admin"])
    async with Agent(
        org=other, namespace="ops", agent="ops", base_url=control_plane_url, api_key=tok
    ) as stranger:
        assert await stranger.erasure.status(result["erasure_id"]) is None


@pytest.fixture
async def ch(ch_client: Any) -> AsyncIterator[Any]:
    """The server's client, connected, for the sagas these cases run in this process."""
    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


def _as(auth: AuthInfo) -> Any:
    return current_auth_var.set(auth)


async def _erase(org: str, ns: str) -> str:
    """A namespace erasure run in this process; its id."""
    request, row, erasure_id, now = await saga.begin_erasure(
        ErasureRequestInput(org=org, scope_type="namespace", scope_value=ns, requester="it")
    )
    out = await saga.run_saga(
        input=request, row=row, erasure_id=erasure_id, requested_at=now, previously_completed=set()
    )
    assert out.status == "completed", out.failure_reason
    return erasure_id


async def test_a_mirror_receipt_names_its_stores_to_a_platform_admin_only(
    ch_client: Any, ch: Any
) -> None:
    org, ns = unique_org("erasure-reach-mirror"), "docs"
    ch_client.insert(
        "loom.knowledge_mirrors",
        [[org, ns, new_mirror_name()]],
        column_names=["org", "namespace", "mirror"],
    )
    erasure_id = await _erase(org, ns)
    status = ErasureStatusInput(erasure_id=erasure_id)
    roles = (Role.ORG_ADMIN, Role.ADMIN)
    token = _as(
        AuthInfo(subject="ops", org=org, namespaces=("*",), roles=roles, is_service_account=True)
    )
    try:
        assert (await handle_erasure_status(status)).copies_reached == []
    finally:
        current_auth_var.reset(token)
    platform = (Role.PLATFORM_ADMIN,)
    token = _as(
        AuthInfo(subject="ops", org=org, namespaces=("*",), roles=platform, is_service_account=True)
    )
    try:
        reached = (await handle_erasure_status(status)).copies_reached
    finally:
        current_auth_var.reset(token)
    assert reached is not None
    [mirrors] = [c for c in reached if c.store == MIRRORS]
    assert mirrors.rows is not None and mirrors.rows >= 1 and mirrors.note == "codes_only"


@pytest.fixture
def org_ledger(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """An org whose erasures alone the recovery pass and the saga gauges read: both read
    every org's live sagas, and other tests' sagas share the ledger."""
    org = unique_org("erasure-behind")
    live = f"{erasure_ledger.LIVE_LEDGER} AND org = '{org}'"
    monkeypatch.setattr(erasure_ledger, "LIVE_LEDGER", live)
    monkeypatch.setattr(metrics_gauges, "_erasure_sagas", {})
    yield org


def _gauges() -> tuple[int, float]:
    """The namespace scope's failed sagas and its oldest in-flight saga's age."""
    failed = {
        o.attributes["state"]: o.value
        for o in metrics_gauges._erasure_saga_counts(None)
        if o.attributes["scope_type"] == "namespace"
    }["failed"]
    oldest = {
        o.attributes["scope_type"]: o.value for o in metrics_gauges._erasure_oldest_in_flight(None)
    }["namespace"]
    return failed, oldest


async def test_a_failed_and_an_overdue_erasure_raise_the_gauges_until_resumed(
    ch: Any, org_ledger: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = org_ledger
    census = erasure_census.residue_census

    async def faulty(*args: Any, **kw: Any) -> dict[str, int]:
        monkeypatch.setattr(erasure_census, "residue_census", census)  # the first run only
        return {**await census(*args, **kw), "loom.memory": 1}

    monkeypatch.setattr(erasure_census, "residue_census", faulty)
    request, row, failed_id, now = await saga.begin_erasure(
        ErasureRequestInput(org=org, scope_type="namespace", scope_value="nsf", requester="it")
    )
    out = await saga.run_saga(
        input=request, row=row, erasure_id=failed_id, requested_at=now, previously_completed=set()
    )
    assert out.status == "failed"
    # One left in progress since a request of 25 hours ago, as a crashed run leaves it.
    _, overdue, overdue_id, now = await saga.begin_erasure(
        ErasureRequestInput(org=org, scope_type="namespace", scope_value="nso", requester="it")
    )
    overdue["requested_at"] = now - timedelta(hours=25)
    await saga.checkpoint(row=overdue, status="in_progress", steps_completed=[], current_step=0)

    await recovery._publish_saga_states()
    failed, oldest = _gauges()
    assert failed == 1 and oldest >= 25 * 3600

    await asyncio.sleep(1.1)  # the checkpoints keep whole seconds
    result = await recovery.run_pass(recovery.RecoveryConfig(stale_threshold_seconds=0))
    assert result.completed == 2, result.errors
    assert _gauges() == (0, 0.0)
    for erasure_id in (failed_id, overdue_id):
        status = await handle_erasure_status(ErasureStatusInput(erasure_id=erasure_id))
        assert status.status == "completed"
