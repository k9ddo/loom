"""knowledge.source.* against a running server and its ClickHouse. A registry row
is seeded directly (an add needs a reachable source to probe), then read, asked
to sync and retired through the ops; the state and registry rows are read back.
The cases on the `repository` fixture need the deployment's code namespace
(LOOM_CODE_ORG / LOOM_CODE_NAMESPACE) and skip without it: the registry reads and
writes and the name rule, with documents written as the sync worker and as a caller."""

from __future__ import annotations

import json
import os
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from tests import end_user_issuer
from tests.integration._eventually import acl_change_adopted, wait_until
from tests.integration._resources import unique_org
from tests.integration._sources import CONFIG, NAME, seed_source
from tests.integration._spawn import loom_server

_SOURCE_CREDENTIAL = "source-registry-secret-canary"


def _assert_no_source_secret(value: Any) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            assert "credential" not in key.lower() or key == "credential_mode"
            assert key.lower() not in {
                "access_token",
                "refresh_token",
                "client_secret",
                "authorization",
            }
            _assert_no_source_secret(item)
    elif isinstance(value, list):
        for item in value:
            _assert_no_source_secret(item)
    elif isinstance(value, str):
        assert _SOURCE_CREDENTIAL not in value


def _post(url: str, op: str, body: dict[str, Any]) -> httpx.Response:
    # The writes share the namespace's per-op rate limit with the other tests of
    # the shared code namespace: wait out a 429 as it asks.
    for _ in range(10):
        resp = httpx.post(f"{url}/v1/{op}", json=body, timeout=30.0)
        if resp.status_code != 429:
            return resp
        time.sleep(float(resp.json()["detail"].get("retry_after_s") or 1))
    return resp


def _query(ch: Any, sql: str, **params: Any) -> list[dict[str, Any]]:
    result = ch.query(sql, parameters=params)
    return [dict(zip(result.column_names, r, strict=True)) for r in result.result_rows]


@pytest.fixture
def tenant(ch_client: Any, repository: Any) -> tuple[str, str, str]:
    """A source seeded on the deployment's code namespace: (org, namespace, name)."""
    name = repository.name()
    seed_source(ch_client, repository.org, repository.ns, name, credential=_SOURCE_CREDENTIAL)
    return repository.org, repository.ns, name


@pytest.fixture
def plain_source(ch_client: Any) -> tuple[str, str]:
    """A source on a namespace that is no repository's trunk."""
    org, ns = unique_org("ksrc"), "team-ksrc"
    seed_source(ch_client, org, ns)
    return org, ns


def test_list_and_inspect_read_the_registry(control_plane_url: str, tenant: Any) -> None:
    org, ns, name = tenant
    listed = _post(control_plane_url, "knowledge.source.list", {"org": org, "namespace": ns})
    assert listed.status_code == 200, listed.text
    body = listed.json()
    [entry] = [e for e in body["sources"] if e["name"] == name]
    assert (entry["name"], entry["kind"], entry["config"], entry["created_by"]) == (
        name,
        "gdrive",
        CONFIG,
        "alice",
    )
    assert (entry["credential_mode"], entry["access"], entry["owner_subject"]) == (
        "shared",
        "namespace",
        "",
    )
    _assert_no_source_secret(body)
    assert _SOURCE_CREDENTIAL not in listed.text
    seen = _post(
        control_plane_url, "knowledge.source.inspect", {"org": org, "namespace": ns, "name": name}
    )
    assert seen.status_code == 200, seen.text
    inspected = seen.json()
    assert inspected["documents"] == [] and inspected["config"] == CONFIG
    assert (inspected["credential_mode"], inspected["access"], inspected["owner_subject"]) == (
        "shared",
        "namespace",
        "",
    )
    _assert_no_source_secret(inspected)
    assert _SOURCE_CREDENTIAL not in seen.text
    missing = _post(
        control_plane_url, "knowledge.source.inspect", {"org": org, "namespace": ns, "name": "nope"}
    )
    assert missing.status_code == 404
    assert missing.json()["detail"]["code"] == "SOURCE_NOT_FOUND"


def test_a_listed_source_states_who_reads_its_copies(
    control_plane_url: str, plain_source: Any
) -> None:
    org, ns = plain_source
    listed = _post(control_plane_url, "knowledge.source.list", {"org": org, "namespace": ns})
    assert listed.status_code == 200, listed.text
    [entry] = listed.json()["sources"]
    seen = _post(
        control_plane_url, "knowledge.source.inspect", {"org": org, "namespace": ns, "name": NAME}
    )
    assert seen.status_code == 200, seen.text
    # A shared-credential source of folders: every reader of the namespace reads every
    # copy, and a later pass brings in what the folders then hold. It is not mirrored, so
    # no access list's age bounds a read.
    assert entry["access_rule"] == {
        "reader_policy": "collection_wide",
        "reason": "",
        "stores_copy": True,
        "later_matches": True,
        "limits": [],
        "permission_lag_bound_s": None,
        "capped": False,
    }
    assert seen.json()["access_rule"] == entry["access_rule"]


def test_a_shared_source_answers_no_evidence_state(
    control_plane_url: str, plain_source: Any
) -> None:
    org, ns = plain_source
    seen = _post(
        control_plane_url, "knowledge.source.inspect", {"org": org, "namespace": ns, "name": NAME}
    )
    assert seen.status_code == 200, seen.text
    answer = seen.json()
    assert answer["credential_mode"] == "shared"
    # The field is on the wire, and a shared-credential source has no owner to answer a
    # listing state to.
    assert answer["permission_evidence"] == ""


def _as_user(url: str, org: str, user: str, op: str, body: dict[str, Any]) -> httpx.Response:
    headers = {"Authorization": f"Bearer {end_user_issuer.mint(org, user)}"}
    return httpx.post(f"{url}/v1/{op}", json={"org": org, **body}, headers=headers, timeout=30.0)


def test_a_non_member_gets_the_refusal_a_missing_collection_gives(
    control_plane_url: str, ch_client: Any
) -> None:
    if not end_user_issuer.configured():
        pytest.skip("no test end-user issuer: run `python -m tests.end_user_issuer <dir>`")
    org, tag = unique_org("ksrc"), uuid.uuid4().hex[:6]
    private, missing = f"col-private-{tag}", f"col-missing-{tag}"
    created = _as_user(
        control_plane_url, org, "alice", "collection.create", {"namespace": private, "parent": ""}
    )
    assert created.status_code == 200, created.text
    acl_change_adopted()
    seed_source(ch_client, org, private)
    own = _as_user(control_plane_url, org, "alice", "knowledge.source.list", {"namespace": private})
    assert own.status_code == 200 and [s["name"] for s in own.json()["sources"]] == [NAME]
    for op, named in (("knowledge.source.list", {}), ("knowledge.source.inspect", {"name": NAME})):
        closed = _as_user(control_plane_url, org, "bob", op, {"namespace": private, **named})
        absent = _as_user(control_plane_url, org, "bob", op, {"namespace": missing, **named})
        # One answer for a place the caller cannot read and one that does not exist: no
        # rule, no source, and nothing that tells the two apart.
        assert closed.status_code == absent.status_code != 200, (op, closed.text, absent.text)
        assert closed.json()["detail"]["code"] == absent.json()["detail"]["code"], op
        assert "access_rule" not in closed.text and "sources" not in closed.json()


def test_sync_now_and_remove_write_state_and_registry_rows(
    control_plane_url: str, tenant: Any, ch_client: Any
) -> None:
    org, ns, name = tenant
    asked = _post(
        control_plane_url,
        "knowledge.source.sync_now",
        {"org": org, "namespace": ns, "name": name, "full": True},
    )
    assert asked.status_code == 200, asked.text
    # The server under test runs no workers: the request waits. The source was never
    # synced, so its turn may start at once.
    answer = asked.json()
    starts = datetime.fromisoformat(answer.pop("starts_after"))
    assert abs(starts - datetime.now(UTC)) < timedelta(minutes=2)
    assert answer == {"name": name, "enabled": False, "copies": ""}
    [state] = _query(
        ch_client,
        "SELECT state_value, detail FROM loom.code_index_state FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND state_key = {key:String}",
        org=org,
        ns=ns,
        key=f"knowledge_source:{name}",
    )
    detail = json.loads(state["detail"])
    assert state["state_value"] == "" and detail["full"] is True
    # To the microsecond, the fraction always written: no two requests share a stamp.
    stamp = detail["requested_at"]
    assert datetime.fromisoformat(stamp).isoformat(timespec="microseconds") == stamp
    listed = _post(control_plane_url, "knowledge.source.list", {"org": org, "namespace": ns})
    assert listed.json()["enabled"] is False
    [entry] = [e for e in listed.json()["sources"] if e["name"] == name]
    # No pass has run: every field but the request is its empty value.
    assert entry["sync"] == {
        "requested_at": detail["requested_at"],
        "last_synced_at": "",
        "status": "",
        "reason": "",
        "verified_at": "",
        "copies_expired_at": "",
        "last_full_at": "",
        "absent_held": 0,
        "copies": 0,
        "silent": False,
        "copies_withheld_at": "",
        "copies_delete_at": "",
        "copies_withheld": None,
        "verified_gap_seconds": 0,
        "outside_bound": "",
        "next_due_at": "",
        "paused_until": "",
        "reader_stats": {},
        "documents_seen": 0,
        "changed": 0,
        "removed": 0,
        "unconverted": 0,
        "unconverted_reasons": {},
        "too_large": 0,
        "comments_cut": 0,
        "comments_unread": 0,
        "secrets_masked": 0,
        "secrets_held": 0,
        "held_now": 0,
        "documents_refused": 0,
        "skipped": 0,
        "error": "",
        "checks_held": [],
        "checks_held_total": 0,
        "cut_reason": "",
        "pending_extract": 0,
        "last_extracted_at": "",
        "extracted": 0,
        "flagged_pinned": 0,
        "unextracted": 0,
        "extract_error": "",
        "slack_changes_reflected_at": "",
        "slack_reply_edits_reflected_at": "",
        "slack_old_reply_edits_reflected_at": "",
        "revoked_since": "",
        "revoked_purge_at": "",
    }

    wrong = {"org": org, "namespace": ns, "name": name, "confirm": "x"}
    refused = _post(control_plane_url, "knowledge.source.remove", wrong)
    assert refused.status_code == 422 and refused.json()["detail"]["code"] == "CONFIRM_REQUIRED"
    body = {"org": org, "namespace": ns, "name": name, "confirm": name, "delete_documents": True}
    removed = _post(control_plane_url, "knowledge.source.remove", body)
    assert removed.status_code == 200, removed.text
    out = removed.json()
    assert out.pop("change_id").startswith("pc_")
    assert out == {
        "name": name,
        "documents_pending": 0,
        "documents_on_hold": 0,
        "copies": "",
        "documents_withheld": False,
    }
    rows = _query(
        ch_client,
        "SELECT kind, config_json, credential_enc, created_by, active FROM loom.knowledge_sources FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND name = {name:String}",
        org=org,
        ns=ns,
        name=name,
    )
    assert rows == [
        {
            "kind": "gdrive",
            "config_json": json.dumps(CONFIG, sort_keys=True),
            "credential_enc": "",
            "created_by": "alice",
            "active": False,
        }
    ]
    after = _post(control_plane_url, "knowledge.source.list", {"org": org, "namespace": ns})
    assert name not in [e["name"] for e in after.json()["sources"]]


def test_check_with_no_usable_credential_fails_closed(control_plane_url: str, tenant: Any) -> None:
    org, ns, name = tenant
    out = _post(
        control_plane_url, "knowledge.source.check", {"org": org, "namespace": ns, "name": name}
    )
    assert out.status_code == 200, out.text
    assert out.json()["reachable"] is False
    assert out.json()["summary"].startswith("credential_invalid")


def test_a_source_on_a_plain_namespace_serves_check_and_sync_now(
    control_plane_url: str, plain_source: Any
) -> None:
    org, ns = plain_source
    named = {"org": org, "namespace": ns, "name": NAME}
    for op in ("knowledge.source.check", "knowledge.source.sync_now"):
        out = _post(control_plane_url, op, named)
        assert out.status_code == 200, (op, out.text)
    assert _post(control_plane_url, "knowledge.source.inspect", named).status_code == 200
    removed = _post(control_plane_url, "knowledge.source.remove", {**named, "confirm": NAME})
    assert removed.status_code == 200, removed.text


@pytest.fixture(scope="module")
def self_service_off_url() -> Iterator[str]:
    """A server of its own with self-service document sources off. The setting comes from its
    environment, so no deployment-wide override reaches the shared server's other tests. Auth
    is off by name: the child inherits pytest's environment, and these requests carry no token."""
    env = {"LOOM_KNOWLEDGE_SOURCE_SELF_SERVICE_ENABLED": "false", "LOOM_AUTH_REQUIRED": "false"}
    with loom_server("ksrc-self-service-off", env) as url:
        yield url


def test_the_list_says_self_service_is_on_by_default(
    control_plane_url: str, plain_source: Any
) -> None:
    org, ns = plain_source
    listed = _post(control_plane_url, "knowledge.source.list", {"org": org, "namespace": ns})
    assert listed.status_code == 200, listed.text
    assert listed.json()["self_service"] is True


def test_self_service_off_refuses_add_and_rotate_and_keeps_the_reads(
    self_service_off_url: str, plain_source: Any
) -> None:
    org, ns = plain_source
    named = {"org": org, "namespace": ns, "name": NAME}
    add = {**named, "name": "other", "kind": "gdrive", "config": CONFIG, "credential": "{}"}
    for op, body in (
        ("knowledge.source.add", add),
        ("knowledge.source.rotate", {**named, "credential": "{}"}),
    ):
        out = _post(self_service_off_url, op, body)
        assert out.status_code == 422, (op, out.text)
        assert out.json()["detail"]["code"] == "SELF_SERVICE_OFF", (op, out.text)
    listed = _post(self_service_off_url, "knowledge.source.list", {"org": org, "namespace": ns})
    assert listed.status_code == 200, listed.text
    assert listed.json()["self_service"] is False
    assert [s["name"] for s in listed.json()["sources"]] == [NAME]
    assert _post(self_service_off_url, "knowledge.source.inspect", named).status_code == 200


def test_add_takes_a_namespace_that_is_not_a_repository(control_plane_url: str) -> None:
    body = {
        "org": unique_org("ksrc"),
        "namespace": "notes",
        "name": NAME,
        "kind": "gdrive",
        "config": CONFIG,
        "credential": "{}",
    }
    out = _post(control_plane_url, "knowledge.source.add", body)
    assert out.status_code == 422, out.text
    # Past the namespace: the probe refused the credential.
    assert out.json()["detail"]["code"] == "CREDENTIAL_REFUSED"
    out = _post(control_plane_url, "knowledge.source.add", {**body, "kind": "other"})
    assert out.json()["detail"]["code"] == "BAD_KIND"


def test_add_reads_a_recording_config_before_its_probe(control_plane_url: str) -> None:
    body = {
        "org": unique_org("ksrc"),
        "namespace": "notes",
        "name": NAME,
        "kind": "recording",
        "config": {"provider": "zoom", "ids": ["not-digits"]},
        "credential": "{}",
    }
    out = _post(control_plane_url, "knowledge.source.add", body)
    assert out.status_code == 422, out.text
    assert out.json()["detail"]["code"] == "BAD_CONFIG"
    body["config"] = {"provider": "zoom", "ids": [85746065432]}
    out = _post(control_plane_url, "knowledge.source.add", body)
    assert out.json()["detail"]["code"] == "CREDENTIAL_REFUSED"


# A token of the bot-token form: every Slack case below is refused before Slack is asked.
_SLACK_TOKEN = "xoxb-1234567890-0987654321-abcdefghij"


def _slack_add(org: str, **kw: Any) -> dict[str, Any]:
    return {
        "org": org,
        "namespace": "notes",
        "name": "eng-slack",
        "kind": "slack",
        "links": ["https://acme.slack.com/archives/C0123ABCD"],
        "credential": _SLACK_TOKEN,
        **kw,
    }


def _slack_token(org: str, roles: list[str]) -> dict[str, str]:
    from server.auth.jwt import mint_token

    token = mint_token(
        subject=f"sa:kslack-{uuid.uuid4().hex[:6]}",
        org=org,
        namespaces=["notes"],
        roles=roles,
        ttl_seconds=600,
        is_service_account=True,
    )
    return {"Authorization": f"Bearer {token}"}


def test_a_slack_add_without_the_attestation_answers_the_notice(control_plane_url: str) -> None:
    org = unique_org("kslack")
    out = _post(control_plane_url, "knowledge.source.add", _slack_add(org))
    assert out.status_code == 422, out.text
    detail = out.json()["detail"]
    assert (detail["code"], detail["reason"]) == ("BAD_CONFIG", "members_not_notified")
    assert detail["notice"].startswith("Loom now reads the public messages of this channel")
    configured = _slack_add(org, members_notified=True, config={"backfill_days": 30})
    del configured["links"]
    out = _post(control_plane_url, "knowledge.source.add", configured)
    assert out.status_code == 422, out.text
    assert out.json()["detail"]["code"] == "BAD_CONFIG"
    assert "not config" in out.json()["detail"]["message"]


def test_a_slack_add_needs_the_namespace_admin(control_plane_url: str) -> None:
    org = unique_org("kslack")
    out = httpx.post(
        f"{control_plane_url}/v1/knowledge.source.add",
        json=_slack_add(org, members_notified=True),
        headers=_slack_token(org, ["writer"]),
        timeout=30.0,
    )
    assert out.status_code == 403, out.text
    assert out.json()["detail"]["code"] == "AUTH_INSUFFICIENT"


def _loom_op(control_plane_url: str, org: str, op: str, arguments: dict[str, Any]) -> Any:
    """The `structuredContent` of an MCP `loom_op` call of `op`, refused as an error."""
    rpc = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "loom_op", "arguments": {"op": op, "arguments": arguments}},
    }
    headers = {**_slack_token(org, ["admin", "writer"]), "Accept": "application/json"}
    out = httpx.post(f"{control_plane_url}/mcp", json=rpc, headers=headers, timeout=30.0)
    assert out.status_code == 200, out.text
    result = out.json()["result"]
    assert result["isError"] is True
    return result["structuredContent"]


def test_an_add_is_refused_on_mcp_and_so_is_an_updates_attestation(
    control_plane_url: str,
) -> None:
    """An add carries the source's credential, so MCP runs none, and an update that says
    members were told is refused for the field; HTTP stores nothing from either."""
    org = unique_org("kslack")
    added = _loom_op(
        control_plane_url, org, "knowledge.source.add", _slack_add(org, members_notified=True)
    )
    assert added["code"] == "OP_NOT_ON_MCP" and "fields" not in added
    assert added["instead"].startswith("this operation takes a credential")
    update = {
        "org": org,
        "namespace": "notes",
        "name": "eng-slack",
        "add_links": ["https://acme.slack.com/archives/C0123ABCE"],
        "members_notified": True,
    }
    updated = _loom_op(control_plane_url, org, "knowledge.source.update", update)
    assert updated["code"] == "OP_NOT_ON_MCP"
    assert updated["fields"] == ["members_notified"]
    # A confirmation of a followed channel's notice is a person's statement too.
    confirm = {**update, "confirm_channels": ["C0123ABCE"]}
    del confirm["add_links"]
    confirmed = _loom_op(control_plane_url, org, "knowledge.source.update", confirm)
    assert confirmed["code"] == "OP_NOT_ON_MCP"
    # The refusal says where a person confirms a channel: the confirmation's field first.
    assert confirmed["fields"] == ["confirm_channels", "members_notified"]
    assert "Channels waiting for their notice" in confirmed["instead"]
    listed = _post(control_plane_url, "knowledge.source.list", {"org": org, "namespace": "notes"})
    assert listed.status_code == 200, listed.text
    assert listed.json()["sources"] == []


def test_a_follow_item_with_a_pattern_out_of_bounds_is_refused_before_slack_is_asked(
    control_plane_url: str,
) -> None:
    org = unique_org("kslack")
    follow = {"type": "follow", "include": ["eng-*", "Eng Team!"]}
    out = _post(
        control_plane_url, "knowledge.source.add", _slack_add(org, links=None, items=[follow])
    )
    assert out.status_code == 422, out.text
    detail = out.json()["detail"]
    assert detail["code"] == "BAD_CONFIG"
    assert "at most 20 patterns of 1 to 100 characters" in detail["message"]
    twice = _slack_add(org, links=None, items=[follow | {"include": ["a"]}, {"type": "follow"}])
    out = _post(control_plane_url, "knowledge.source.add", twice)
    assert out.status_code == 422 and "one follow item per source" in out.text, out.text
    listed = _post(control_plane_url, "knowledge.source.list", {"org": org, "namespace": "notes"})
    assert listed.json()["sources"] == []


def test_a_confirmation_names_a_source_and_at_most_100_channels(control_plane_url: str) -> None:
    org = unique_org("kslack")
    confirm = {
        "org": org,
        "namespace": "notes",
        "name": "eng-slack",
        "confirm_channels": ["C0123ABCD"],
        "members_notified": True,
    }
    missing = _post(control_plane_url, "knowledge.source.update", confirm)
    assert missing.status_code == 404, missing.text
    assert missing.json()["detail"]["code"] == "SOURCE_NOT_FOUND"
    oversized = {**confirm, "confirm_channels": [f"C{n:08d}" for n in range(101)]}
    out = _post(control_plane_url, "knowledge.source.update", oversized)
    assert out.status_code == 422, out.text


def test_read_again_is_an_option_of_a_slack_source(control_plane_url: str, tenant: Any) -> None:
    """Read again on a gdrive source is refused before any per-kind path, and its stored
    items are unchanged."""
    org, ns, name = tenant
    body = {"org": org, "namespace": ns, "name": name, "read_again": ["C0123ABCD"]}
    out = _post(control_plane_url, "knowledge.source.update", body)
    assert out.status_code == 422, out.text
    detail = out.json()["detail"]
    assert detail["code"] == "BAD_CONFIG"
    assert detail["message"] == (
        "members_notified, read_again, confirm_channels, expected_notice_sha256, "
        "optout_reaction and backfill_days: options of a slack source"
    )
    seen = _post(
        control_plane_url, "knowledge.source.inspect", {"org": org, "namespace": ns, "name": name}
    )
    assert seen.status_code == 200 and seen.json()["config"] == CONFIG


def _document(ch: Any, repo: Any, name: str, actor: str) -> str:
    """One live document tagged `source:<name>`, written as `actor`."""
    org, ns = repo.org, repo.ns
    uri = f"https://docs.example.com/{uuid.uuid4().hex}"
    repo.uris.append(uri)
    ch.insert(
        "loom.documents",
        [[org, ns, uri, "Deck", "text", [f"source:{name}"], time.time_ns(), actor]],
        column_names=[
            "org",
            "namespace",
            "source_uri",
            "title",
            "content",
            "tags",
            "version",
            "actor",
        ],
    )
    return uri


class _Repository:
    """The deployment's code namespace, and what a test wrote there: the finalizer
    deletes the documents and the registry rows, so no source row (a pending
    delete above all) outlives the test in a real repository namespace."""

    def __init__(self, org: str, ns: str) -> None:
        self.org, self.ns = org, ns
        self.names: list[str] = []
        self.uris: list[str] = []
        # Decision rows a test's sync mined.
        self.keys: list[str] = []

    def name(self) -> str:
        self.names.append(f"ksrc-{uuid.uuid4().hex[:8]}")
        return self.names[-1]


@pytest.fixture
def repository(control_plane_url: str, ch_client: Any) -> Any:
    org = os.environ.get("LOOM_CODE_ORG") or pytest.skip("LOOM_CODE_ORG unset: no code repo")
    ns = os.environ.get("LOOM_CODE_NAMESPACE") or pytest.skip("LOOM_CODE_NAMESPACE unset")
    repo = _Repository(org, ns)
    yield repo
    if repo.names:
        ch_client.command(
            "DELETE FROM loom.knowledge_sources WHERE org = {org:String} "
            "AND namespace = {ns:String} AND name IN {names:Array(String)}",
            parameters={"org": org, "ns": ns, "names": repo.names},
        )
        ch_client.command(
            "DELETE FROM loom.code_index_state WHERE org = {org:String} "
            "AND namespace = {ns:String} AND state_key IN {keys:Array(String)}",
            parameters={
                "org": org,
                "ns": ns,
                "keys": [f"knowledge_source:{n}" for n in repo.names],
            },
        )
    for key in repo.keys:
        body = {"org": org, "namespace": ns, "agent": "loom-decisions", "memory_key": key}
        assert _post(control_plane_url, "memory.delete", body).status_code == 200
    for uri in repo.uris:
        body = {"org": org, "namespace": ns, "source_uri": uri}
        assert _post(control_plane_url, "knowledge.delete", body).status_code == 200
    left = _query(
        ch_client,
        "SELECT count() AS n FROM loom.documents FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND source_uri IN {uris:Array(String)} "
        "AND superseded_at IS NULL",
        org=org,
        ns=ns,
        uris=repo.uris or [""],
    )
    assert left == [{"n": 0}]


def _add(url: str, org: str, ns: str, name: str) -> httpx.Response:
    body = {
        "org": org,
        "namespace": ns,
        "name": name,
        "kind": "gdrive",
        "config": CONFIG,
        "credential": "{}",
    }
    return _post(url, "knowledge.source.add", body)


def _remove(url: str, org: str, ns: str, name: str, delete: bool) -> httpx.Response:
    body = {"org": org, "namespace": ns, "name": name, "confirm": name, "delete_documents": delete}
    return _post(url, "knowledge.source.remove", body)


def _live(ch: Any, org: str, ns: str, uris: list[str]) -> list[str]:
    rows = _query(
        ch,
        "SELECT source_uri FROM loom.documents FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND source_uri IN {uris:Array(String)} "
        "AND superseded_at IS NULL ORDER BY source_uri",
        org=org,
        ns=ns,
        uris=uris,
    )
    return [str(r["source_uri"]) for r in rows]


def _registry_row(ch: Any, org: str, ns: str, name: str) -> dict[str, Any]:
    [row] = _query(
        ch,
        "SELECT active, pending_delete, credential_enc FROM loom.knowledge_sources FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND name = {name:String}",
        org=org,
        ns=ns,
        name=name,
    )
    return row


def test_a_name_whose_kept_sync_documents_are_live_is_refused(
    control_plane_url: str, ch_client: Any, repository: Any
) -> None:
    org, ns = repository.org, repository.ns
    name = repository.name()
    seed_source(ch_client, org, ns, name)
    synced = _document(ch_client, repository, name, "worker:knowledge-source-sync")
    _document(ch_client, repository, name, "human:someone")  # a caller's own tagged document
    seen = _post(
        control_plane_url, "knowledge.source.inspect", {"org": org, "namespace": ns, "name": name}
    )
    assert [d["source_uri"] for d in seen.json()["documents"]] == [synced]
    removed = _remove(control_plane_url, org, ns, name, False)
    assert removed.status_code == 200, removed.text
    assert removed.json()["documents_pending"] == 0
    assert _registry_row(ch_client, org, ns, name) == {
        "active": False,
        "pending_delete": False,
        "credential_enc": "",
    }
    refused = _add(control_plane_url, org, ns, name)
    assert refused.status_code == 422, refused.text
    assert refused.json()["detail"]["code"] == "SOURCE_DOCUMENTS_KEPT"


def test_a_removal_for_good_removes_the_sync_copies_before_it_answers(
    control_plane_url: str, ch_client: Any, repository: Any
) -> None:
    from server.erasure.domain.person_hash import person_hash

    org, ns = repository.org, repository.ns
    name = repository.name()
    seed_source(ch_client, org, ns, name)
    synced = _document(ch_client, repository, name, "worker:knowledge-source-sync")
    own = _document(ch_client, repository, name, "human:someone")
    asked = {"org": org, "namespace": ns, "name": name, "confirm": name, "delete_documents": True}
    asked |= {"reason": "legal", "requester": "DPO@example.com"}
    removed = _post(control_plane_url, "knowledge.source.remove", asked)
    assert removed.status_code == 200, removed.text
    out = removed.json()
    assert (out["documents_pending"], out["documents_on_hold"]) == (0, 0)
    assert out["change_id"].startswith("pc_") and out["documents_withheld"] is False
    # The change row holds why, who asked (as an erasure spells them) and the count; the
    # audit row holds the address only as its hash.
    [change] = _query(
        ch_client,
        "SELECT cause, state, documents, reason, requester FROM loom.knowledge_source_changes "
        "FINAL WHERE org = {org:String} AND namespace = {ns:String} AND change_id = {id:String}",
        org=org,
        ns=ns,
        id=out["change_id"],
    )
    assert change == {
        "cause": "source_removed",
        "state": "applied",
        "documents": 1,
        "reason": "legal",
        "requester": "dpo@example.com",
    }

    def audited() -> dict[str, Any] | None:
        rows = _query(
            ch_client,
            "SELECT subject FROM loom.audit_log WHERE org = {org:String} "
            "AND namespace = {ns:String} AND event_type = 'knowledge.source.remove' "
            "AND position(subject, {id:String}) > 0",
            org=org,
            ns=ns,
            id=out["change_id"],
        )
        return json.loads(rows[0]["subject"]) if rows else None

    subject = wait_until(audited, description="the removal's audit row")
    assert (subject["reason"], subject["documents_pending"]) == ("legal", 0)
    assert subject["requester_person_sha256"] == person_hash(org, "email", "dpo@example.com")
    assert "example.com" not in json.dumps(subject)
    # Only the source's own copies go; a caller's tagged document is not the source's.
    assert _live(ch_client, org, ns, [synced, own]) == [own]
    purged = _post(
        control_plane_url,
        "knowledge.restore",
        {"org": org, "namespace": ns, "source_uri": synced},
    )
    assert (purged.json()["reason"], purged.json()["purge_cause"]) == ("purged", "source_removed")
    # The request stays on the row until the worker finds nothing left; no copy holds
    # the name, so the add gets past the name rule to the probe.
    assert _registry_row(ch_client, org, ns, name)["pending_delete"] is True
    out = _add(control_plane_url, org, ns, name)
    assert out.json()["detail"]["code"] == "CREDENTIAL_REFUSED", out.text


def _for_good(url: str, org: str, ns: str, name: str) -> httpx.Response:
    body = {"org": org, "namespace": ns, "name": name, "confirm": name, "delete_documents": True}
    return _post(url, "knowledge.source.remove", body)


def test_a_removal_for_good_makes_a_copy_deleted_restorably_before_it_final(
    control_plane_url: str, ch_client: Any, repository: Any
) -> None:
    """Fails when a copy of the source deleted restorably before its removal for good (by
    a person, an exclusion, or a removal that kept the copies) can still be restored once
    the source is removed for good."""
    org, ns = repository.org, repository.ns
    name = repository.name()
    seed_source(ch_client, org, ns, name)
    uri = _document(ch_client, repository, name, "worker:knowledge-source-sync")
    at = {"org": org, "namespace": ns, "source_uri": uri}
    deleted = _post(control_plane_url, "knowledge.delete", at)
    assert deleted.status_code == 200, deleted.text
    removed = _for_good(control_plane_url, org, ns, name)
    assert removed.status_code == 200, removed.text
    assert removed.json()["documents_pending"] == 0
    back = _post(control_plane_url, "knowledge.restore", at).json()
    assert (back["restored"], back["reason"], back["purge_cause"]) == (
        False,
        "purged",
        "source_removed",
    )


def _as(url: str, token: str, op: str, body: dict[str, Any]) -> httpx.Response:
    headers = {"Authorization": f"Bearer {token}"}
    return httpx.post(f"{url}/v1/{op}", json=body, headers=headers, timeout=60.0)


def _refusal(answer: httpx.Response) -> tuple[int, Any]:
    detail = answer.json().get("detail")
    return answer.status_code, detail.get("code") if isinstance(detail, dict) else detail


def test_a_mirrored_source_s_list_and_removal_for_good_reach_its_copies_in_the_mirror(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """Against ClickHouse, a mirrored source's copies are found by its `source-id:` tag in
    the namespace's mirror. Fails when an admin of another namespace in the org is answered
    for the source otherwise than for a missing one; when an excluded copy is still live,
    or a turn's write check would store it again; when the removal for good leaves a copy
    live or restorable in the mirror, or gives its count away; or when a user erasure of
    the requester leaves their address on the change row."""
    from server.erasure.app import saga_steps
    from server.knowledge.app import mirrors, source_sync
    from server.knowledge.domain.access_list import AccessList
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
    from server.knowledge.store import sources as store
    from tests.integration import _mirrored_copy
    from tests.integration._in_process import run

    url, org, ns = control_plane_url, unique_org("ksrc-mirror"), "team-mirrored"
    access = AccessList(owner="owner@example.com")

    async def installed() -> tuple[Any, str]:
        copy = await _mirrored_copy.install(
            org, ns, "Offer letter terms.", access, actor=SYNC_WORKER_ACTOR
        )
        kept = await _mirrored_copy.document(
            org,
            copy.mirror,
            f"gdrive:second-copy#{copy.source}",
            "Board pack.",
            title="Board pack",
            access_json=copy.row["access_json"],
            tags=("source-id:" + copy.source,),
            actor=SYNC_WORKER_ACTOR,
        )
        return copy, str(kept["source_uri"])

    copy, second = run(installed)
    admin = mint_test_token(org=org, namespaces=[ns], roles=["admin"], subject="ana@example.com")
    other = mint_test_token(
        org=org, namespaces=["team-other"], roles=["admin"], subject="omar@example.com"
    )

    # An admin of another namespace: as for a missing source, on each op, in either place.
    def body(op: str, place: str, name: str) -> dict[str, Any]:
        at = {"org": org, "namespace": place, "name": name}
        if op == "knowledge.source.remove":
            return at | {"confirm": name, "delete_documents": True}
        if op == "knowledge.source.exclude":
            return at | {"add": [copy.public_uri]}
        return at | {"add": [{"kind": "document", "value": {"address": copy.public_uri}}]}

    for op in ("knowledge.source.remove", "knowledge.source.exclude", "knowledge.source.set_rules"):
        for place in (ns, "team-other"):
            seen, missing = (
                _refusal(_as(url, other, op, body(op, place, name)))
                for name in ("mirrored", "no-such-source")
            )
            assert seen == missing and seen[0] in (403, 404), (op, place, seen)

    # An exclusion retires the copy in the mirror, and a turn's write check refuses it.
    excluded = _as(
        url, admin, "knowledge.source.exclude", body("knowledge.source.exclude", ns, "mirrored")
    )
    assert excluded.status_code == 200, excluded.text
    assert excluded.json() == {"name": "mirrored", "excluded": 0, "retired": [copy.uri]}
    assert _live(ch_client, org, copy.mirror, [copy.uri, second]) == [second]

    async def may_write() -> list[bool]:
        src = await mirrors.homed(await store.get_source(org, ns, "mirrored"))
        return [await source_sync._may_write(src, uri) for uri in (copy.uri, second)]

    assert run(may_write) == [False, True]

    # The removal for good: the live copy, and the one the exclusion left restorable.
    asked = body("knowledge.source.remove", ns, "mirrored") | {
        "reason": "legal",
        "requester": "DPO@example.com",
    }
    removed = _as(url, admin, "knowledge.source.remove", asked)
    assert removed.status_code == 200, removed.text
    out = removed.json()
    assert (out["documents_pending"], out["documents_withheld"]) == (0, True)
    assert _live(ch_client, org, copy.mirror, [copy.uri, second]) == []
    # The mirror's removal records: a privacy record of each copy under the change, and
    # the record of the exclusion's own retirement of the first copy.
    records = _query(
        ch_client,
        "SELECT source_uri, kind, cause, state, change_id FROM loom.document_removals FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} ORDER BY source_uri, kind",
        org=org,
        ns=copy.mirror,
    )
    privacy = ("privacy", "source_removed", "removed", out["change_id"])
    assert [tuple(r.values()) for r in records] == [
        (copy.uri, *privacy),
        (copy.uri, "restorable", "store_retired", "removed", ""),
        (second, *privacy),
    ]

    def change() -> dict[str, Any]:
        [row] = _query(
            ch_client,
            "SELECT documents, reason, requester FROM loom.knowledge_source_changes FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} AND change_id = {id:String}",
            org=org,
            ns=ns,
            id=out["change_id"],
        )
        return row

    assert change() == {"documents": 1, "reason": "legal", "requester": "dpo@example.com"}
    # A user erasure of the requester leaves the row and blanks who asked.
    run(lambda: saga_steps._step_blank_requester_by_user(org, "dpo@example.com"))
    assert change() == {"documents": 1, "reason": "legal", "requester": ""}


def test_a_callers_tagged_document_never_holds_a_name(
    control_plane_url: str, ch_client: Any, repository: Any
) -> None:
    org, ns = repository.org, repository.ns
    name = repository.name()
    seed_source(ch_client, org, ns, name)
    _document(ch_client, repository, name, "human:someone")
    removed = _remove(control_plane_url, org, ns, name, True)
    assert removed.json()["documents_pending"] == 0
    # The name is free: the add gets past the name rule to the probe, which the
    # placeholder credential fails.
    out = _add(control_plane_url, org, ns, name)
    assert out.json()["detail"]["code"] == "CREDENTIAL_REFUSED", out.text


FOLDER = CONFIG["folder_ids"][0]
DESIGN = (
    "# {title}\n\n"
    "We build the hash table on the smaller side of the join. "
    "It keeps the table in memory for most queries and avoids a spill.\n"
)


def _drive(file_id: str, title: str) -> httpx.AsyncClient:
    """A shared-folder store holding one native document, every answer written here."""

    def answer(request: httpx.Request) -> httpx.Response:
        # Every listing gets the one file, whatever its query asks for.
        path = request.url.path
        if path == f"/drive/v3/files/{FOLDER}":
            return httpx.Response(200, json={"mimeType": "application/vnd.google-apps.folder"})
        if path == "/drive/v3/files":
            listed = {
                "id": file_id,
                "name": "Join design",
                "mimeType": "application/vnd.google-apps.document",
                "modifiedTime": "2026-01-01T00:00:00.000Z",
                "webViewLink": f"https://docs.example.com/document/d/{file_id}/edit",
            }
            return httpx.Response(200, json={"files": [listed]})
        if path == f"/drive/v3/files/{file_id}/export":
            return httpx.Response(200, text=DESIGN.format(title=title))
        return httpx.Response(404)

    return httpx.AsyncClient(transport=httpx.MockTransport(answer))


@pytest.fixture
async def _ch_connected() -> Any:
    from server.core.ch import get_client
    from server.embedding import embedder

    embedder.reset()
    ch = get_client()
    await ch.connect()
    yield
    await ch.disconnect()


@pytest.mark.asyncio
async def test_a_synced_document_is_mined_into_decision_rows_in_the_same_pass(
    control_plane_url: str,
    repository: Any,
    ch_client: Any,
    monkeypatch: pytest.MonkeyPatch,
    _ch_connected: Any,
) -> None:
    from server.clients import gdrive
    from server.core.secrets_at_rest import seal
    from server.knowledge.app.source_sync import run_sync

    org, ns, name = repository.org, repository.ns, repository.name()
    file_id = f"1{uuid.uuid4().hex}"
    uri = f"https://docs.example.com/document/d/{file_id}/edit"
    repository.uris.append(uri)
    key = '{"type": "service_account", "client_email": "a@b", "private_key": "k"}'
    seed_source(ch_client, org, ns, name, credential=seal("knowledge_sources.credential", key))

    async def _token(account: Any) -> str:
        return "tok"

    # A heading of its own: the decision's key is built from it, and the namespace is shared.
    title = f"Join order {file_id[:8]}"
    client = _drive(file_id, title)
    monkeypatch.setattr(gdrive, "access_token", _token)
    monkeypatch.setattr(gdrive, "get_client", lambda: client)
    try:
        result = await run_sync(org=org, namespace=ns, only=name)
        assert (result.changed, result.extracted, result.failed) == (1, 1, 0), result.errors
        rows = _query(
            ch_client,
            "SELECT memory_key, memory_type, agent, user_id, session_id, actor, source_class, "
            "source_resource_id, pinned, confidence, tags FROM loom.memory FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} "
            "AND startsWith(source_resource_id, {rid:String}) AND tombstoned_at IS NULL",
            org=org,
            ns=ns,
            rid=f"knowledge:{ns}/{uri}#",
        )
        repository.keys += [r["memory_key"] for r in rows]
        [row] = rows
        assert row["memory_key"].startswith("decision:")
        assert row["source_resource_id"] == f"knowledge:{ns}/{uri}#{title}"
        assert {
            k: row[k] for k in row if k not in ("memory_key", "source_resource_id", "tags")
        } == {
            "memory_type": "decision",
            "agent": "loom-decisions",
            "user_id": "-",
            "session_id": "-",
            "actor": "worker:knowledge-source-sync",
            "source_class": "derived",
            "pinned": 0,
            "confidence": 0.5,
        }
        assert "decision" in row["tags"] and "source-kind:design_doc" in row["tags"]
        audits = _query(
            ch_client,
            "SELECT actor, subject FROM loom.audit_log WHERE org = {org:String} "
            "AND namespace = {ns:String} AND event_type = 'decision.record' "
            "AND position(subject, {rid:String}) > 0",
            org=org,
            ns=ns,
            rid=uri,
        )
        assert [a["actor"] for a in audits] == ["worker:knowledge-source-sync"]
        body = {"org": org, "namespace": ns}
        listed = _post(control_plane_url, "knowledge.source.list", body)
        [entry] = [e for e in listed.json()["sources"] if e["name"] == name]
        sync = entry["sync"]
        assert (sync["pending_extract"], sync["extracted"], sync["extract_error"]) == (0, 1, "")
        assert sync["last_extracted_at"]
        # The document is unchanged on the next pass: nothing is mined again.
        again = await run_sync(org=org, namespace=ns, only=name)
        assert (again.changed, again.extracted) == (0, 0)
    finally:
        await client.aclose()


def _drive_of(files: dict[str, str]) -> httpx.AsyncClient:
    """A shared-folder store holding native documents, file id -> text, every answer
    written here."""

    def answer(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == f"/drive/v3/files/{FOLDER}":
            return httpx.Response(200, json={"mimeType": "application/vnd.google-apps.folder"})
        if path == "/drive/v3/files":
            listed = [
                {
                    "id": file_id,
                    "name": f"Page {n}",
                    "mimeType": "application/vnd.google-apps.document",
                    "modifiedTime": f"2026-01-0{n}T00:00:00.000Z",
                    "webViewLink": f"https://docs.example.com/document/d/{file_id}/edit",
                }
                for n, file_id in enumerate(files, start=1)
            ]
            return httpx.Response(200, json={"files": listed})
        file_id = path.split("/")[-2] if path.endswith("/export") else ""
        if file_id in files:
            return httpx.Response(200, text=files[file_id])
        return httpx.Response(404)

    return httpx.AsyncClient(transport=httpx.MockTransport(answer))


@pytest.mark.asyncio
async def test_five_pages_under_a_document_bound_of_two(
    control_plane_url: str,
    ch_client: Any,
    monkeypatch: pytest.MonkeyPatch,
    _ch_connected: Any,
) -> None:
    """Five documents under a per-pass document bound of two take three turns, and the
    source says which bound cut the first two. Each turn runs in this process; the list
    and the search are answered by the server under test, which ran none of them, so
    the reason it answers is the stored one."""
    from server.clients import gdrive
    from server.core.secrets_at_rest import seal
    from server.knowledge.app.source_sync import run_sync
    from server.settings import settings

    org, ns, name = unique_org("kcut"), "team-kcut", "five-pages"
    key = '{"type": "service_account", "client_email": "a@b", "private_key": "k"}'
    seed_source(ch_client, org, ns, name, credential=seal("knowledge_sources.credential", key))
    words = {f"1{uuid.uuid4().hex}": f"zyx{uuid.uuid4().hex[:10]}" for _ in range(5)}
    files = {
        file_id: f"# Page of {word}\n\nThe page about {word} says to keep the {word} cache warm.\n"
        for file_id, word in words.items()
    }

    async def _token(account: Any) -> str:
        return "tok"

    client = _drive_of(files)
    monkeypatch.setattr(gdrive, "access_token", _token)
    monkeypatch.setattr(gdrive, "get_client", lambda: client)
    monkeypatch.setattr(settings, "knowledge_source_sync_documents_per_turn", 2)
    named = {"org": org, "namespace": ns, "name": name}

    def shown() -> tuple[dict[str, Any], list[str]]:
        """The source's sync block from the list, and the addresses inspect lists."""
        listed = _post(control_plane_url, "knowledge.source.list", {"org": org, "namespace": ns})
        assert listed.status_code == 200, listed.text
        [entry] = [e for e in listed.json()["sources"] if e["name"] == name]
        inspected = _post(control_plane_url, "knowledge.source.inspect", named)
        assert inspected.status_code == 200, inspected.text
        assert inspected.json()["sync"]["cut_reason"] == entry["sync"]["cut_reason"]
        return entry["sync"], [d["source_uri"] for d in inspected.json()["documents"]]

    try:
        first = await run_sync(org=org, namespace=ns, only=name)
        sync, documents = shown()
        assert (first.changed, first.cut, first.cut_reason) == (2, True, "documents"), first.errors
        assert (sync["status"], sync["changed"], len(documents)) == ("ok", 2, 2)
        assert sync["cut_reason"] == "documents"

        second = await run_sync(org=org, namespace=ns, only=name)
        sync, documents = shown()
        assert (second.changed, second.cut_reason) == (2, "documents"), second.errors
        assert (sync["cut_reason"], len(documents)) == ("documents", 4)

        third = await run_sync(org=org, namespace=ns, only=name)
        sync, documents = shown()
        assert third.changed == 1, third.errors
        # The pass may itself be cut by its mining leg; the source's turn ran to its end.
        assert (sync["status"], sync["cut_reason"], len(documents)) == ("ok", "", 5)
        for file_id, word in words.items():
            found = _post(
                control_plane_url,
                "knowledge.search",
                {"org": org, "namespace": ns, "query": word, "top_k": 5},
            )
            assert found.status_code == 200, found.text
            top = found.json()["results"][0]
            assert top["source_uri"] == f"https://docs.example.com/document/d/{file_id}/edit"
    finally:
        await client.aclose()


def test_an_optout_reaction_is_an_option_of_a_slack_source(
    control_plane_url: str, tenant: Any
) -> None:
    org, ns, name = tenant
    body = {"org": org, "namespace": ns, "name": name, "optout_reaction": "no_entry_sign"}
    out = _post(control_plane_url, "knowledge.source.update", body)
    assert out.status_code == 422, out.text
    assert out.json()["detail"]["code"] == "BAD_CONFIG"


def test_a_slack_source_takes_retention_and_rules_and_asks_to_confirm_a_reaction(
    control_plane_url: str,
) -> None:
    """No request reaches Slack: the confirm is asked before the token's scopes, and
    retention and a thread rule are stored controls."""
    from server.knowledge.domain.sources import KnowledgeSource
    from server.knowledge.store import sources as sources_store
    from tests.integration._in_process import run

    org, ns, name = unique_org("kslack"), f"chat-{uuid.uuid4().hex[:6]}", "eng-slack"
    src = KnowledgeSource(
        org=org,
        namespace=ns,
        name=name,
        kind="slack",
        source_id=str(uuid.uuid4()),
        config={"team_id": "T0123ABCD", "backfill_days": 30},
        items=[{"type": "channel", "id": "C0123ABCD", "read_from": "2026-12-01T00:00:00Z"}],
    )
    run(lambda: sources_store.insert_source(src))
    scope = {"org": org, "namespace": ns, "name": name}

    out = _post(
        control_plane_url,
        "knowledge.source.update",
        {**scope, "optout_reaction": ":No_Entry_Sign:"},
    )
    assert out.status_code == 422, out.text
    detail = out.json()["detail"]
    assert (detail["code"], detail["documents"]) == ("CONFIRM_REQUIRED", 0)

    out = _post(
        control_plane_url, "knowledge.source.set_retention", {**scope, "retention_days": 30}
    )
    assert out.status_code == 200, out.text
    rule = {
        "kind": "thread",
        "value": {"channel_id": "C0123ABCD", "thread_ts": "1733234567.000100"},
    }
    out = _post(control_plane_url, "knowledge.source.set_rules", {**scope, "add": [rule]})
    assert out.status_code == 200, out.text
    assert out.json()["changed"] is True

    seen = _post(control_plane_url, "knowledge.source.inspect", scope)
    assert seen.status_code == 200, seen.text
    body = seen.json()
    assert (body["retention_days"], body["optout_reaction"]) == (30, "")
    assert [r["kind"] for r in body["rules"]] == ["thread"]
    assert "Loom keeps a thread for 30 days after its last message" in body["notice"]
