# ruff: noqa: F811 — the fixtures are imported and named in signatures
"""Live source registration on the test's own ClickHouse, through the real HTTP router in
this process: a read-only user registers `pending` and is listed without its credential, a
wrong password stores nothing, another namespace's admin reads a registered name as one
nobody registered (a check too), a namespace erasure leaves no row in either table, and
the approved hosts come only from a target whose spec passed there."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from tests.integration._live_targets import head as _head
from tests.integration._live_targets import (  # noqa: F401 — fixture reuse
    live_targets,
    live_user,
    served,
    store,
)
from tests.integration._live_targets import post as _post
from tests.integration._live_targets import token as _token
from tests.integration._resources import unique_org

pytestmark = pytest.mark.lite_differs(
    "creates ClickHouse users; chDB runs every statement as its one user"
)


async def test_a_good_user_registers_pending_and_is_listed_without_its_credential(
    served: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    from server.core.secrets_at_rest import unseal
    from server.live.store.remote_clickhouse import CREDENTIAL_PURPOSE
    from server.memory.domain import trust

    org, ns = unique_org("live-add"), "analytics"
    admin, viewer = (
        _token(mint_test_token, org, ns, "admin"),
        _token(mint_test_token, org, ns, "viewer"),
    )
    body = {"org": org, "namespace": ns, "name": "events", **live_user}
    added = await _post(served, admin, "live.source.add", body)
    assert added.status_code == 200, added.text[:500]
    answer = added.json()
    assert answer["check_state"] == "pending" and answer["generation"] == 0
    assert [(c["item"], c["ok"]) for c in answer["checks"]] == [(n, True) for n in range(1, 11)]
    assert answer["serving"] == "pending" and answer["check_expires_at"]
    assert live_user["credential"] not in added.text

    row = await _head(org, ns, "events")
    assert row is not None
    assert unseal(CREDENTIAL_PURPOSE, row["credential_enc"]) == live_user["credential"]
    items = json.loads(row["check_items"])
    assert row["created_at"] == row["updated_at"] == row["checked_at"] == row["check_ok_at"]
    assert {
        k: v
        for k, v in row.items()
        if k
        not in (
            "credential_enc",
            "version",
            "created_at",
            "updated_at",
            "checked_at",
            "check_ok_at",
            "limits_json",
            "server_version",
        )
    } == {
        "org": org,
        "namespace": ns,
        "source_name": "events",
        "deleted": 0,
        "source_id": answer["source_id"],
        "engine": "clickhouse",
        "credential_mode": "service",
        "host": live_user["host"],
        "port": live_user["port"],
        "secure": int(live_user["secure"]),
        "database": live_user["database"],
        "login": live_user["login"],
        "generation": 0,
        "replica_hosts": [],
        "objects": live_user["objects"],
        "objects_json": row["objects_json"],
        "attested_objects": [],
        "value_columns": [],
        "ad_hoc_sql": 0,
        "ad_hoc_sql_by": "",
        "cluster_reads": 0,
        "required_filters_json": "{}",
        "engine_json": "{}",
        "active_spec": "",
        "pending_spec": "",
        "check_state": "pending",
        "check_items": json.dumps(items),
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "actor": trust.actor_for(f"admin-{ns}@example.com", is_service_account=True),
        "source_class": "asserted",
    }
    assert json.loads(row["limits_json"])["max_series"] == 500
    [described] = json.loads(row["objects_json"])
    assert described["object"] == live_user["objects"][0] and described["total_rows"] is None
    assert [(c["name"], c["comment"]) for c in described["columns"]] == [
        ("day", "the day"),
        ("n", "events that day"),
    ]
    assert row["server_version"] and int(row["version"]) > 0

    listed = await _post(served, admin, "live.source.list", {"org": org, "namespace": ns})
    assert listed.status_code == 200, listed.text[:500]
    [source] = listed.json()["sources"]
    assert source["host"] == live_user["host"] and source["login"] == live_user["login"]
    assert "credential_enc" not in listed.text and live_user["credential"] not in listed.text
    seen = await _post(served, viewer, "live.source.list", {"org": org, "namespace": ns})
    assert seen.status_code == 200, seen.text[:500]
    [hidden] = seen.json()["sources"]
    assert hidden["source_id"] == answer["source_id"] and hidden.get("host") is None
    assert live_user["login"] not in seen.text


async def test_a_wrong_password_is_refused_and_stores_nothing(
    served: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    org, ns = unique_org("live-wrong"), "analytics"
    admin = _token(mint_test_token, org, ns, "admin")
    body = {"org": org, "namespace": ns, "name": "events", **live_user, "credential": "wrong"}
    refused = await _post(served, admin, "live.source.add", body)
    assert refused.status_code == 422, refused.text[:500]
    detail = refused.json()["detail"]
    assert detail["message"] == "The target refused the login."
    assert detail["reason"] == "checklist" and detail["checks"][-1]["item"] == 3
    assert live_user["login"] not in detail["message"]
    assert await _head(org, ns, "events") is None


async def _registered(
    served: Any, mint: Any, live_user: dict[str, Any], label: str
) -> tuple[str, str, str]:
    """An org whose namespace A holds the live source `events`, and a namespace B beside it:
    (org, A, B)."""
    org, tag = unique_org(label), uuid.uuid4().hex[:6]
    ns_a, ns_b = f"live-a-{tag}", f"live-b-{tag}"
    body = {"org": org, "namespace": ns_a, "name": "events", **live_user}
    added = await _post(served, _token(mint, org, ns_a, "admin"), "live.source.add", body)
    assert added.status_code == 200, added.text[:500]
    return org, ns_a, ns_b


async def _same_as_missing(
    served: Any, token: str, op: str, body: dict[str, Any], org: str, ns: str
) -> None:
    """`op` from `token` on A's registered name answers as on a name nobody registered,
    and A's row is unchanged."""
    before = await _head(org, ns, "events")
    theirs = await _post(served, token, op, body)
    absent = await _post(served, token, op, {**body, "name": "never-registered"})
    assert theirs.status_code == absent.status_code == 403, theirs.text[:300]
    assert theirs.json()["detail"]["code"] == absent.json()["detail"]["code"]
    assert theirs.json()["detail"]["message"] == absent.json()["detail"]["message"]
    after = await _head(org, ns, "events")
    assert before is not None and after is not None and after["version"] == before["version"]


async def test_live_source_add_out_of_reach_answers_as_missing(
    served: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    """The admin of namespace B re-adding A's source is refused as for a name nobody
    registered there, and A's registration stays as it was."""
    org, ns_a, ns_b = await _registered(served, mint_test_token, live_user, "live-leak-add")
    body = {"org": org, "namespace": ns_a, "name": "events", **live_user}
    await _same_as_missing(
        served, _token(mint_test_token, org, ns_b, "admin"), "live.source.add", body, org, ns_a
    )


async def test_live_source_rotate_out_of_reach_answers_as_missing(
    served: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    org, ns_a, ns_b = await _registered(served, mint_test_token, live_user, "live-leak-rotate")
    body = {"org": org, "namespace": ns_a, "name": "events", "credential": "other"}
    await _same_as_missing(
        served, _token(mint_test_token, org, ns_b, "admin"), "live.source.rotate", body, org, ns_a
    )


async def test_live_source_remove_out_of_reach_answers_as_missing(
    served: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    org, ns_a, ns_b = await _registered(served, mint_test_token, live_user, "live-leak-remove")
    body = {"org": org, "namespace": ns_a, "name": "events", "apply": True}
    await _same_as_missing(
        served, _token(mint_test_token, org, ns_b, "admin"), "live.source.remove", body, org, ns_a
    )
    # A's own admin removes it: the positive control.
    done = await _post(
        served, _token(mint_test_token, org, ns_a, "admin"), "live.source.remove", body
    )
    assert done.status_code == 200 and done.json()["removed"] is True, done.text[:300]


async def test_live_source_check_out_of_reach_answers_as_missing(
    served: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    """B's admin checking A's source is refused as for a name nobody registered there, and
    A's registration stays as it was; A's admin checks it."""
    org, ns_a, ns_b = await _registered(served, mint_test_token, live_user, "live-leak-check")
    body = {"org": org, "namespace": ns_a, "name": "events"}
    await _same_as_missing(
        served, _token(mint_test_token, org, ns_b, "admin"), "live.source.check", body, org, ns_a
    )
    own = await _post(
        served, _token(mint_test_token, org, ns_a, "admin"), "live.source.check", body
    )
    assert own.status_code == 200, own.text[:300]
    assert (own.json()["check_state"], own.json()["serving"]) == ("pending", "pending")


async def test_live_source_list_out_of_reach_answers_as_missing(
    served: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    """B's admin listing A is refused as for a namespace that holds no source; A's
    viewer sees the source."""
    org, ns_a, ns_b = await _registered(served, mint_test_token, live_user, "live-leak-list")
    admin_b = _token(mint_test_token, org, ns_b, "admin")
    theirs = await _post(served, admin_b, "live.source.list", {"org": org, "namespace": ns_a})
    empty = f"live-c-{uuid.uuid4().hex[:6]}"
    absent = await _post(served, admin_b, "live.source.list", {"org": org, "namespace": empty})
    assert theirs.status_code == absent.status_code == 403, theirs.text[:300]
    assert theirs.text.replace(ns_a, "<ns>") == absent.text.replace(empty, "<ns>")
    assert live_user["host"] not in theirs.text
    own = await _post(
        served,
        _token(mint_test_token, org, ns_a, "viewer"),
        "live.source.list",
        {"org": org, "namespace": ns_a},
    )
    assert [s["name"] for s in own.json()["sources"]] == ["events"], own.text[:300]


def _spec() -> dict[str, Any]:
    """The fixture spec: its operations name a table only the test registration reads. It
    carries no card text, which may name only a table the registration reads."""
    path = Path(__file__).resolve().parents[1] / "fixtures/live/spec_events.json"
    raw = json.loads(path.read_text())
    raw.pop("cards")
    return raw


async def test_live_source_set_spec_out_of_reach_answers_as_missing(
    served: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    """B's admin setting a spec on A's source is refused as for a name nobody registered
    there, and A's registration stays as it was."""
    org, ns_a, ns_b = await _registered(served, mint_test_token, live_user, "live-leak-spec")
    body = {"org": org, "namespace": ns_a, "name": "events", "spec": _spec()}
    await _same_as_missing(
        served, _token(mint_test_token, org, ns_b, "admin"), "live.source.set_spec", body, org, ns_a
    )


async def test_live_source_approve_out_of_reach_answers_as_missing(
    served: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    """B's admin approving A's pending digest is refused as for a name nobody registered
    there, and A's spec stays pending."""
    org, ns_a, ns_b = await _registered(served, mint_test_token, live_user, "live-leak-approve")
    where = {"org": org, "namespace": ns_a, "name": "events"}
    admin_a = _token(mint_test_token, org, ns_a, "admin")
    pending = await _post(served, admin_a, "live.source.set_spec", {**where, "spec": _spec()})
    assert pending.status_code == 200, pending.text[:300]
    digest = pending.json()["digest"]
    await _same_as_missing(
        served,
        _token(mint_test_token, org, ns_b, "admin"),
        "live.source.approve",
        {**where, "digest": digest},
        org,
        ns_a,
    )
    row = await _head(org, ns_a, "events")
    assert row is not None and (row["pending_spec"], row["active_spec"]) == (digest, "")


async def test_a_namespace_erasure_leaves_no_row_in_either_table(
    served: Any, store: Any, live_user: dict[str, Any], mint_test_token: Any
) -> None:
    from server.core.ch import own_write_reads
    from server.erasure.store.steps_ledgers import delete_live_sources_by_namespace
    from server.identity.store.namespace_census import in_use
    from server.live.store import sources

    org, ns_a, ns_b = await _registered(served, mint_test_token, live_user, "live-erase")
    at = datetime.now(UTC)
    await sources.insert_specs(
        [
            {
                "org": org,
                "namespace": ns_a,
                "source_name": "events",
                "spec_digest": "d1",
                "operation": "by_day",
                "version": 1,
                "deleted": 0,
                "state": "pending",
                "definition": "{}",
                "title": "Events by day",
                "description": "",
                "tags": [],
                "probe_state": "unknown",
                "probed_at": at,
                "probe_reason": "",
                "consecutive_failures": 0,
                "set_by": "ada",
                "approved_by": "",
                "approved_at": at,
                "agent": "-",
                "user_id": "-",
                "session_id": "-",
                "actor": "ada",
                "source_class": "asserted",
                "updated_at": at,
            }
        ]
    )
    other = {"org": org, "namespace": ns_b, "name": "events", **live_user}
    kept = await _post(
        served, _token(mint_test_token, org, ns_b, "admin"), "live.source.add", other
    )
    assert kept.status_code == 200, kept.text[:300]

    async def name_in_use(ns: str) -> bool:
        # The in-use check of a new namespace name, over the state tables alone.
        with own_write_reads():
            return await in_use(org, ns, [])

    assert await name_in_use(ns_a)
    assert await delete_live_sources_by_namespace(org, ns_a) > 0
    assert not await name_in_use(ns_a) and await name_in_use(ns_b)

    async def count(table: str, ns: str) -> int:
        with own_write_reads():
            row = await store.query_one(
                f"SELECT count() AS n FROM {table} WHERE org = {{org:String}} AND namespace = {{ns:String}}",
                params={"org": org, "ns": ns},
            )
        return int(row["n"]) if row else 0

    assert [await count(t, ns_a) for t in (sources.TABLE, sources.SPECS)] == [0, 0]
    assert await count(sources.TABLE, ns_b) == 1


async def test_approved_hosts_come_from_a_target_whose_spec_passed_there(store: Any) -> None:
    from server.core.ch import own_write_reads
    from server.live.app import registrations
    from server.live.domain import checks
    from server.live.store import sources

    golden = json.dumps(
        checks.items_of([checks.result("login", True), checks.result("golden", True)])
    )
    plain = json.dumps(checks.items_of([checks.result("login", True)]))
    orgs = {k: unique_org(f"live-hosts-{k}") for k in ("approved", "moved", "gone", "mapped")}

    async def put(org: str, version: int, **changes: Any) -> None:
        row = (
            {c: _DEFAULTS[c] for c in sources.COLUMNS} | {"org": org, "version": version} | changes
        )
        await sources.insert(row)

    await put(
        orgs["approved"],
        1,
        host="h1.example.com",
        replica_hosts=["r1.example.com"],
        active_spec="d1",
        check_items=golden,
    )
    await put(orgs["moved"], 1, host="h1.example.com", active_spec="d1", check_items=golden)
    await put(
        orgs["moved"],
        2,
        host="h2.example.com",
        active_spec="d1",
        pending_spec="d1",
        check_items=plain,
    )
    await put(
        orgs["gone"], 1, host="h3.example.com", active_spec="d1", check_items=golden, deleted=1
    )
    await put(orgs["mapped"], 1, host="", active_spec="d1", check_items=golden)
    with own_write_reads():
        hosts = await registrations.approved_hosts()
    assert hosts.get(orgs["approved"]) == frozenset({"h1.example.com", "r1.example.com"})
    assert {o for o in (orgs["moved"], orgs["gone"], orgs["mapped"]) if o in hosts} == set()


_AT = datetime(2026, 1, 2)
_DEFAULTS: dict[str, Any] = {
    "org": "",
    "namespace": "team",
    "source_name": "events",
    "version": 1,
    "deleted": 0,
    "source_id": "src-1",
    "engine": "clickhouse",
    "credential_mode": "service",
    "host": "",
    "port": 8443,
    "secure": 1,
    "database": "default",
    "login": "reader",
    "credential_enc": "",
    "generation": 0,
    "replica_hosts": [],
    "objects": ["db.events"],
    "objects_json": "[]",
    "attested_objects": [],
    "value_columns": [],
    "ad_hoc_sql": 0,
    "ad_hoc_sql_by": "",
    "cluster_reads": 0,
    "required_filters_json": "{}",
    "limits_json": "{}",
    "engine_json": "{}",
    "active_spec": "",
    "pending_spec": "",
    "check_state": "pending",
    "checked_at": _AT,
    "check_ok_at": _AT,
    "check_items": "[]",
    "server_version": "",
    "agent": "-",
    "user_id": "-",
    "session_id": "-",
    "actor": "it",
    "source_class": "asserted",
    "created_at": _AT,
    "updated_at": _AT,
}
