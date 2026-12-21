"""The ClickHouse authority sends the registry, push setup and mirror statements it sent
before they had a Postgres twin, byte for byte, and opens no Postgres pool: every store
function that branches on `pg.enabled()` (`server/knowledge/store/sources.py`,
`source_push.py`, `mirrors.py`, `source_access.active_sources`, the census's counts of
registry rows, the namespace census, an instance export's registry reads and the reseal of
the registry's credentials) runs against a recorder, and what it sent is compared with
`fixtures/knowledge_sources_ch_statements.json`.

Regenerate the golden file with
`python -m tests.unit.test_knowledge_sources_ch_path --capture` only when a ClickHouse
statement of these functions changes on purpose."""

from __future__ import annotations

import asyncio
import json
import sys
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from clickhouse_connect.driver.binding import format_bind_value

from server.auth.context import OrgScopeFilter
from server.cli import instance_export, secrets
from server.core import pg
from server.core.ch_params import FIELD_BYTES
from server.erasure.app import ledger_reads
from server.erasure.store import census
from server.identity.store import namespace_census
from server.knowledge.domain.source_push import PushRegistration
from server.knowledge.domain.sources import KnowledgeSource
from server.knowledge.store import mirrors, source_access, source_push, sources
from tests.unit.ch_fake import RecordingCH

GOLDEN = Path(__file__).parent / "fixtures" / "knowledge_sources_ch_statements.json"
ORG, NS = "acme", "team"
AT = datetime(2026, 1, 2, 3, 4, 5)

SOURCE = KnowledgeSource(
    org=ORG,
    namespace=NS,
    name="docs",
    kind="gdrive",
    source_id="00000000-0000-4000-8000-000000000001",
    items=[{"type": "folder", "id": "f1"}],
    credential_enc="sealed",
    created_by="ana",
    created_at=AT,
)
PUSH = PushRegistration(ORG, NS, "docs", SOURCE.source_id, "gdrive", "g1", "fp")
# A member's org scope, as `resolve_org_scope` returns it.
MEMBER = OrgScopeFilter(
    accessible=True,
    where=" AND namespace IN {ns_list:Array(String)}",
    params={"ns_list": [NS]},
    names=(NS,),
)

Call = Callable[[RecordingCH], Awaitable[Any]]

CALLS: dict[str, Call] = {
    "crawl_approval_page": lambda ch: sources.crawl_approval_page(("", "", ""), maximum=5, ch=ch),
    "crawl_approval_values": lambda ch: sources.crawl_approval_values(
        ORG, NS, "docs", maximum=5, ch=ch
    ),
    "reseal_crawl_approval": lambda ch: sources.reseal_crawl_approval(
        ORG, NS, SOURCE.source_id, "old", "new", ch=ch
    ),
    "crawl_history": lambda ch: sources.crawl_history(ORG, maximum=5, ch=ch),
    "crawl_orgs": lambda ch: sources.crawl_orgs(maximum=5, ch=ch),
    "invalidate_crawl_approvals": lambda ch: sources.invalidate_crawl_approvals(ORG, ch=ch),
    "list_sources": lambda ch: sources.list_sources(ORG, NS, ch=ch),
    "reads_through": lambda ch: sources.reads_through(ORG, NS, ["c1"], ch=ch),
    "sources_in": lambda ch: sources.sources_in(ORG, [NS], ch=ch),
    "names_by_id": lambda ch: sources.names_by_id(
        ORG, [SOURCE.source_id, "00000000-0000-4000-8000-0000000000ff"], ch=ch
    ),
    "active_sources_in": lambda ch: sources.active_sources_in(ORG, [NS], ch=ch),
    "coverage_sources_in": lambda ch: sources.coverage_sources_in(ORG, [NS], limit=5, ch=ch),
    "collection_sources": lambda ch: sources.collection_sources(
        ORG, hidden=["c/x"], limit=5, ch=ch
    ),
    "connected_sources": lambda ch: sources.connected_sources(ORG, "sub", ch=ch),
    "all_active_sources": lambda ch: sources.all_active_sources(ch=ch),
    "pending_delete_sources": lambda ch: sources.pending_delete_sources(ch=ch),
    "get_source": lambda ch: sources.get_source(ORG, NS, "docs", ch=ch),
    "latest_source": lambda ch: sources.latest_source(ORG, NS, "docs", ch=ch),
    "active_count": lambda ch: sources.active_count(ORG, NS, ch=ch),
    "active_count_owner": lambda ch: sources.active_count(
        ORG, NS, connected=True, owner_subject="sub", ch=ch
    ),
    "connected_owner_namespaces": lambda ch: sources.connected_owner_namespaces(
        ORG, "sub", "gdrive", ch=ch
    ),
    "erase_connected_owner": lambda ch: sources.erase_connected_owner(
        ORG, NS, "sub", "gdrive", ch=ch
    ),
    "worker_owner_namespaces": lambda ch: sources.worker_owner_namespaces(
        ORG, "sub", before=None, ch=ch
    ),
    "worker_owner_namespaces_before": lambda ch: sources.worker_owner_namespaces(
        ORG, "sub", before=100, ch=ch
    ),
    "worker_owner_sources": lambda ch: sources.worker_owner_sources(
        ORG, NS, "sub", before=100, ch=ch
    ),
    "erase_worker_owner": lambda ch: sources.erase_worker_owner(ORG, NS, "sub", before=None, ch=ch),
    "holds_assigned": lambda ch: sources.holds_assigned(ORG, NS, ch=ch),
    "assigned_in": lambda ch: sources.assigned_in(ORG, [NS], limit=5, ch=ch),
    "assigned_to": lambda ch: sources.assigned_to(ORG, NS, "w", limit=5, ch=ch),
    "assigned_across": lambda ch: sources.assigned_across(ORG, "w", ch=ch),
    "assigned_sources_page": lambda ch: sources.assigned_sources_page(("", "", ""), ch=ch),
    "insert_source": lambda ch: sources.insert_source(SOURCE, ch=ch),
    "sources_with_gap_above": lambda ch: sources.sources_with_gap_above(5, limit=3, ch=ch),
    "count_bound_above": lambda ch: sources.count_bound_above(21_600, ch=ch),
    "failing_sources": lambda ch: sources.failing_sources(
        ORG, sample=3, scope="", scope_params={}, ch=ch
    ),
    "org_sources_page": lambda ch: sources.org_sources_page(ORG, MEMBER, ("", ""), limit=5, ch=ch),
    "notice_waiting_sources": lambda ch: sources.notice_waiting_sources(
        ORG, sample=3, cutoff="2026-01-02T03:04:05+00:00", scope="", scope_params={}, ch=ch
    ),
    "read_follow_states": lambda ch: sources.read_follow_states(
        ORG, NS, {"chat": SOURCE.source_id}, ch=ch
    ),
    "sources_changed_since": lambda ch: sources.sources_changed_since(AT, ch=ch),
    "slack_team_ids": lambda ch: sources.slack_team_ids(ORG, NS, ch=ch),
    "worker_restore_inventory": lambda ch: sources.worker_restore_inventory(ch=ch),
    "worker_account_sources": lambda ch: sources.worker_account_sources(ORG, ["c1"], ch=ch),
    "erase_worker_accounts": lambda ch: sources.erase_worker_accounts(ORG, NS, ["c1"], ch=ch),
    "worker_history_owners": lambda ch: sources.worker_history_owners(ch=ch),
    "worker_history_owners_org": lambda ch: sources.worker_history_owners(org=ORG, ch=ch),
    "connected_history": lambda ch: sources.connected_history(ch=ch),
    "connected_history_owner": lambda ch: sources.connected_history(
        owner=(ORG, "sub", "gdrive"), ch=ch
    ),
    "push_get": lambda ch: source_push.get(ORG, NS, SOURCE.source_id, ch=ch),
    "push_put": lambda ch: source_push.put(PUSH, ch=ch),
    "push_drive_page": lambda ch: source_push.drive_page(("", "", ""), ch=ch),
    "push_sealed_page": lambda ch: source_push.sealed_page(("", "", ""), ch=ch),
    "mirrors_of": lambda ch: mirrors.mirrors_of(ORG, [NS], ch=ch),
    "mirrors_of_live": lambda ch: mirrors.mirrors_of(ORG, [NS], live_only=True, ch=ch),
    "mirrors_any_live": lambda ch: mirrors.any_live(ch=ch),
    "mirror_owners": lambda ch: mirrors.owners_of([(ORG, "acl-1")], ch=ch),
    "forget_mirrors": lambda ch: mirrors.forget_mirrors(ORG, {"acl-1": NS}, ch=ch),
    "add_mirror": lambda ch: mirrors.add_mirror(ORG, NS, "acl-1", ch=ch),
    "active_sources": lambda ch: source_access.active_sources(ORG, [NS], ch=ch),
    "active_sources_workers": lambda ch: source_access.active_sources(
        ORG, [NS], workers=True, ch=ch
    ),
    "connected_source_residue": lambda ch: census.connected_source_residue(
        ORG, NS, "sub", "gdrive", ch=ch
    ),
    "worker_source_residue": lambda ch: census.worker_source_residue(
        ORG, "sub", before=None, ch=ch
    ),
    "worker_account_residue": lambda ch: census.worker_account_residue(ORG, ["c1"], ch=ch),
    "connected_restore_residue": lambda ch: census.connected_restore_residue(ch=ch),
    # As the directory calls it, with the tables Postgres answers for under its authority.
    "namespace_in_use": lambda ch: namespace_census.in_use(
        ORG,
        NS,
        ["loom.knowledge_source_push"],
        ch=ch,
        pg_answered=ledger_reads.pg_answered_tables(),
    ),
    "export_left_behind": lambda ch: instance_export._left_behind(ch, [ORG], None),
    "export_left_behind_only": lambda ch: instance_export._left_behind(ch, [ORG], {ORG: [NS]}),
    "reseal_credentials": lambda ch: secrets._reseal_registry(
        "loom.knowledge_sources",
        "credential_enc",
        "knowledge_sources.credential",
        dry_run=True,
        ch=ch,
    ),
    "reseal_push": lambda ch: secrets._reseal_registry(
        "loom.knowledge_source_push",
        "secret_enc",
        "knowledge_source_push.secret",
        dry_run=True,
        ch=ch,
    ),
}


def _plain(value: Any) -> Any:
    return value.isoformat() if isinstance(value, datetime) else value


def _sent(ch: RecordingCH) -> list[Any]:
    return [
        [s.kind, s.sql, s.table or "", {k: _plain(v) for k, v in sorted(s.params.items())}]
        + ([[{k: _plain(v) for k, v in sorted(r.items())} for r in s.rows]] if s.rows else [])
        for s in ch.calls
    ]


def _recorded() -> dict[str, list[Any]]:
    out: dict[str, list[Any]] = {}
    for label, call in CALLS.items():
        ch = RecordingCH(strict=False).on("count() AS n", [{"n": 0}])
        asyncio.run(call(ch))
        out[label] = json.loads(json.dumps(_sent(ch), default=str))
    return out


def _clickhouse_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)

    def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("the ClickHouse authority sent a Postgres statement")

    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction", "dedicated"):
        monkeypatch.setattr(pg, name, refuse)
    monkeypatch.setattr(sources, "naive_utc_now_seconds", lambda: AT)


# `assigned_in` runs as itself, not as the stand-in other unit tests read it through.
@pytest.mark.copy_stamps
def test_each_function_sends_the_recorded_statements_and_no_postgres_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clickhouse_alone(monkeypatch)
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    recorded = _recorded()
    assert recorded.keys() == golden.keys()
    for label, sent in recorded.items():
        assert sent == golden[label], label


def test_names_by_id_binds_a_summarys_5000_sources_in_parameters_that_each_fit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Whole, 5,000 uuid-shaped ids are past the server's default field limit of 128 KiB."""
    _clickhouse_alone(monkeypatch)
    ids = [str(uuid.UUID(int=i)) for i in range(5000)]
    assert len(format_bind_value(ids).encode()) > 128 * 1024
    ch = RecordingCH(strict=False)
    asyncio.run(sources.names_by_id(ORG, ids, ch=ch))
    (sent,) = ch.calls
    bound = {name: value for name, value in sent.params.items() if name.startswith("ids")}
    assert len(bound) > 1
    assert all(len(format_bind_value(v).encode()) <= FIELD_BYTES for v in bound.values())
    assert [i for value in bound.values() for i in value] == ids
    assert all(f"toString(source_id) IN {{{name}:Array(String)}}" in sent.sql for name in bound)


@pytest.mark.parametrize(
    ("assignment", "terms"),
    [
        ({"paused": True, "permission_lag_bound_s": 7200}, (True, 7200)),
        ({"paused": False}, (False, 0)),
        ({"paused": "yes", "permission_lag_bound_s": True}, (False, 0)),
        ({"permission_lag_bound_s": -5}, (False, 0)),
        ("not an object", (False, 0)),
    ],
)
def test_the_postgres_page_reads_the_assignment_as_clickhouse_does(
    assignment: Any, terms: tuple[bool, int]
) -> None:
    """Fails when the copy age scan's page under the Postgres authority reads another
    pause flag or stated bound than ClickHouse's `JSONExtractBool` and `JSONExtractUInt`
    read from the stored assignment: a source paused, or judged by another bound, on one
    authority alone."""
    config_json = json.dumps({sources.ASSIGNMENT: json.dumps(assignment)})
    read = sources._assignment_terms(config_json)
    assert (read["paused"], read["stated_bound_s"]) == terms
    assert sources._assignment_terms("{") == {"paused": False, "stated_bound_s": 0}


def _capture() -> None:
    with pytest.MonkeyPatch.context() as mp:
        _clickhouse_alone(mp)
        GOLDEN.write_text(json.dumps(_recorded(), indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    if "--capture" in sys.argv:
        _capture()
