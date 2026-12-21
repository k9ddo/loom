"""`loom export` → `loom import` against a server: from one tenant to another, as the
scheduled private → public copy runs it, with a viewer token on the source and a writer
token on the target (a second import of the same bundle writes no version and no audit row,
a `high` row stays home, and `--prune` removes a copy whose source was deleted while rows
other writers put in the target, under another agent or under the import's own agent name,
stay; a link removed at the source leaves the target with the import's own row of it,
while another author's row of that link, a link made by hand and a link between rows of
another agent stay); every namespace into one folder and back under each row's writer; a bundle
coming home to the namespace it was exported from; and the commands with no token on a
server without sign-in, as Loom Lite runs."""

from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration._resources import unique_org

SRC_ORG, DST_ORG = unique_org("okfsrc"), unique_org("okfdst")
ROOT = Path(__file__).resolve().parents[2]


def _op(url: str, token: str, org: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
    """The op's answer; with token '' the call goes without one."""
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    r = httpx.post(f"{url}/v1/{op}", json={"org": org, **body}, headers=headers)
    assert r.status_code == 200, r.text
    return dict(r.json())


def _loom(url: str, token: str, *argv: str, rc: int = 0, home: Path | None = None) -> str:
    """The command's output; with token '' it runs with no token, from `home`, which
    holds no saved one."""
    env = {**os.environ, "LOOM_ENV_FILE": ""}
    if not token:
        assert home is not None, "a run without a token needs a home of its own"
        for name in (
            "LOOM_API_KEY",
            "LOOM_API_KEY_FILE",
            "LOOM_CONFIG_FILE",
            "LOOM_PROFILE",
            "LOOM_CLIENT_ID",
            "LOOM_WORKLOAD_TOKEN",
            "LOOM_WORKLOAD_TOKEN_FILE",
        ):
            env.pop(name, None)
        env["HOME"] = str(home)
    p = subprocess.run(
        [sys.executable, "-m", "server.cli", *argv, "--server-url", url]
        + (["--token", token] if token else []),
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert p.returncode == rc, p.stdout + p.stderr
    return p.stdout + p.stderr


def _versions(url: str, token: str, ns: str, key: str) -> int:
    rows = _op(
        url,
        token,
        DST_ORG,
        "memory.history",
        {"namespace": ns, "agent": "okf-sync", "memory_key": key},
    )["rows"]
    return len(rows)


def _audit_rows(ch_client: Any, ns: str) -> int:
    # An op's audit row lands after its call answers. A server holds it in the table's
    # async insert queue, flushed here. Loom Lite inserts it in a task the call starts and
    # makes the flush a no-op: the reads between a sync and its count give that task time.
    ch_client.command("SYSTEM FLUSH ASYNC INSERT QUEUE loom.audit_log")
    res = ch_client.query(
        "SELECT count() FROM loom.audit_log WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": DST_ORG, "ns": ns},
    )
    return int(res.result_rows[0][0])


def test_reimport_writes_nothing_and_prune_removes_deleted_copies(
    control_plane_url: str, mint_test_token: Any, ch_client: Any, tmp_path: Path
) -> None:
    ns = f"okf-{uuid.uuid4().hex[:6]}"
    url = control_plane_url
    seed = mint_test_token(org=SRC_ORG, namespaces=[ns], subject="seeder")
    reader = mint_test_token(org=SRC_ORG, namespaces=[ns], roles=["viewer"], subject="reader")
    writer = mint_test_token(org=DST_ORG, namespaces=[ns], subject="okf-sync-writer")
    bot = mint_test_token(org=DST_ORG, namespaces=[ns], subject="other-bot")
    keys = [f"lesson-{i}" for i in range(3)]
    for k in keys:
        _op(
            url,
            seed,
            SRC_ORG,
            "memory.set",
            {
                "namespace": ns,
                "agent": "writer-a",
                "memory_key": k,
                "memory_type": "semantic",
                "value": f"{k}: the test fails when the part count passes {len(k) * 100}.",
                "tags": ["lesson"],
                "entities": ["MergeTree"],
                # Compared through memory.bulk_get rather than memory.list.
                "valid_to": "2030-01-01T00:00:00",
                "source_class": "derived",
            },
        )
    _op(
        url,
        seed,
        SRC_ORG,
        "memory.link",
        {"namespace": ns, "from_key": keys[0], "to_key": keys[1], "relation": "supports"},
    )
    # A high row stays on the source side.
    _op(
        url,
        seed,
        SRC_ORG,
        "memory.set",
        {
            "namespace": ns,
            "agent": "writer-a",
            "memory_key": "secret",
            "value": "s3cret",
            "sensitivity": "high",
        },
    )
    # Rows other writers put in the copy's namespace: prune must leave them, including one
    # written under the import's own agent name with an okf-looking trace.
    _op(
        url,
        writer,
        DST_ORG,
        "memory.set",
        {"namespace": ns, "agent": "bot", "memory_key": "bot-note", "value": "kept"},
    )
    _op(
        url,
        bot,
        DST_ORG,
        "memory.set",
        {
            "namespace": ns,
            "agent": "okf-sync",
            "memory_key": "bot-as-sync",
            "value": "kept too",
            "source_trace": "okf:bot.md",
        },
    )

    def sync(run: int, *flags: str) -> str:
        # A fresh directory each run, as the scheduled job's emptyDir gives it.
        bundle = tmp_path / str(run)
        _loom(
            url,
            reader,
            "export",
            "--org",
            SRC_ORG,
            "--namespace",
            ns,
            "--no-evidence",
            "--out",
            str(bundle),
        )
        return _loom(
            url,
            writer,
            "import",
            str(bundle),
            "--org",
            DST_ORG,
            "--namespace",
            ns,
            "--agent",
            "okf-sync",
            *flags,
        )

    def get(agent: str, key: str) -> dict[str, Any]:
        return _op(
            url, writer, DST_ORG, "memory.get", {"namespace": ns, "agent": agent, "memory_key": key}
        )

    first = sync(1)
    assert "3 written, 0 unchanged, 0 failed" in first
    assert not get("okf-sync", "secret")["found"]
    copied = get("okf-sync", keys[0])
    assert str(copied["valid_to"]).startswith("2030-01-01")
    assert copied["source_class"] == "derived"
    versions = {k: _versions(url, writer, ns, k) for k in keys}
    audit = _audit_rows(ch_client, ns)

    second = sync(2)
    assert "0 written, 3 unchanged, 0 failed" in second
    assert "0 typed edges linked (1 unchanged)" in second
    assert {k: _versions(url, writer, ns, k) for k in keys} == versions
    assert _audit_rows(ch_client, ns) == audit

    _op(
        url,
        seed,
        SRC_ORG,
        "memory.delete",
        {"namespace": ns, "agent": "writer-a", "memory_key": keys[2]},
    )
    third = sync(3, "--prune")
    assert "0 written, 2 unchanged, 0 failed" in third
    assert "1 pruned (1 kept: written by another writer under this --agent" in third

    assert not get("okf-sync", keys[2])["found"]
    assert get("okf-sync", keys[0])["found"]
    assert get("bot", "bot-note")["found"]
    assert get("okf-sync", "bot-as-sync")["found"]
    # Pruning explicitly refuses the removed copy, including restoration.
    restored = httpx.post(
        f"{url}/v1/memory.restore",
        headers={"Authorization": f"Bearer {writer}"},
        json={"org": DST_ORG, "namespace": ns, "agent": "okf-sync", "memory_key": keys[2]},
    )
    assert restored.status_code == 422, restored.text
    assert restored.json()["detail"]["reason"] == "forgotten"
    assert not get("okf-sync", keys[2])["found"]


def _links(url: str, token: str, ns: str, **asked: Any) -> list[tuple[str, str, str]]:
    """The target's live links as `(from_key, to_key, explanation)`: every author's, each
    once, or with `own=True` the ones the token's subject holds a row of."""
    page = _op(
        url, token, DST_ORG, "memory.export_evidence", {"namespace": ns, "kind": "edges"} | asked
    )
    assert not page["has_more"] and page["own"] is bool(asked.get("own"))
    assert {e["relation"] for e in page["edges"]} <= {"supports"}
    return [(e["from_key"], e["to_key"], e["explanation"]) for e in page["edges"]]


def _link_rows(ch_client: Any, ns: str) -> list[tuple[str, str, str, bool, Any]]:
    """Each author's row of the target's links as stored: `(from_key, to_key, author,
    live, created_at)`. A write of a row, a tombstone included, moves its `created_at`."""
    res = ch_client.query(
        "SELECT from_key, to_key, author, tombstoned_at IS NULL, created_at "
        "FROM loom.operator_edges FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "ORDER BY from_key, to_key, author",
        parameters={"org": DST_ORG, "ns": ns},
    )
    return [(f, t, author, bool(live), at) for f, t, author, live, at in res.result_rows]


def test_prune_retracts_its_own_row_of_a_link_that_left_the_source(
    control_plane_url: str, mint_test_token: Any, ch_client: Any, tmp_path: Path
) -> None:
    """Two links are removed at the source after the first copy. The next pruning import
    retracts its own row of each: the one only the import held is gone from the target,
    and the one another author also holds there stays live on that author's row. A link
    the import's token made by hand, and one it wrote between rows of another agent, stay.
    A dry run before it and a run after it write nothing."""
    ns = f"okf-{uuid.uuid4().hex[:6]}"
    url = control_plane_url
    seed = mint_test_token(org=SRC_ORG, namespaces=[ns], subject="seeder")
    reader = mint_test_token(org=SRC_ORG, namespaces=[ns], roles=["viewer"], subject="reader")
    writer = mint_test_token(org=DST_ORG, namespaces=[ns], subject="okf-sync-writer")
    bot = mint_test_token(org=DST_ORG, namespaces=[ns], subject="other-bot")
    keys = ["alert", "cause", "fix", "owner"]
    for k in keys:
        row = {"agent": "writer-a", "memory_key": k, "memory_type": "semantic"}
        _op(url, seed, SRC_ORG, "memory.set", {"namespace": ns, **row, "value": f"The {k}."})

    def link(token: str, org: str, from_key: str, to_key: str, **more: Any) -> None:
        edge = {"from_key": from_key, "to_key": to_key, "relation": "supports"}
        _op(url, token, org, "memory.link", {"namespace": ns, **edge, **more})

    for from_key, to_key in (("alert", "cause"), ("alert", "fix"), ("cause", "fix")):
        link(seed, SRC_ORG, from_key, to_key)

    def export(run: int) -> str:
        bundle = tmp_path / str(run)
        _loom(url, reader, "export", "--org", SRC_ORG, "--namespace", ns, "--out", str(bundle))
        return str(bundle)

    def imp(bundle: str, *flags: str) -> str:
        to = ["--org", DST_ORG, "--namespace", ns, "--agent", "okf-sync"]
        return _loom(url, writer, "import", bundle, *to, *flags)

    assert "3 typed edges linked" in imp(export(1), "--prune")
    by_import = [
        ("alert", "cause", "okf bundle: semantic/alert.md"),
        ("alert", "fix", "okf bundle: semantic/alert.md"),
        ("cause", "fix", "okf bundle: semantic/cause.md"),
    ]
    assert _links(url, writer, ns) == by_import

    # Another author holds one of the links too; the import's token makes one by hand and
    # writes one between rows of another agent, marked as an import of another bundle
    # under that agent would mark it.
    link(bot, DST_ORG, "alert", "fix", explanation="the bot checked it")
    link(writer, DST_ORG, "cause", "owner", explanation="made by hand")
    for k in ("bot-note", "bot-plan"):
        row = {"agent": "bot", "memory_key": k, "value": f"The {k}."}
        _op(url, writer, DST_ORG, "memory.set", {"namespace": ns, **row})
    link(writer, DST_ORG, "bot-note", "bot-plan", explanation="okf bundle: semantic/bot-note.md")
    others = [
        ("bot-note", "bot-plan", "okf bundle: semantic/bot-note.md"),
        ("cause", "owner", "made by hand"),
    ]
    kept = sorted([by_import[2], *others])

    for from_key, to_key in (("alert", "cause"), ("alert", "fix")):
        link(seed, SRC_ORG, from_key, to_key, tombstone=True)
    bundle = export(2)
    stored = (_audit_rows(ch_client, ns), _link_rows(ch_client, ns))
    dry = imp(bundle, "--prune", "--dry-run")
    assert "  would retract alert supports cause\n  would retract alert supports fix\n" in dry
    assert "2 typed edges would be retracted (1 kept: an end is not a row this import" in dry
    assert (_audit_rows(ch_client, ns), _link_rows(ch_client, ns)) == stored
    assert _links(url, writer, ns, own=True) == sorted(by_import + others)

    pruned = imp(bundle, "--prune")
    assert "0 written, 4 unchanged, 0 failed" in pruned
    assert "0 pruned, 2 typed edges retracted (1 kept: an end is not a row this import" in pruned
    assert _links(url, writer, ns, own=True) == kept
    assert _links(url, bot, ns, own=True) == [("alert", "fix", "the bot checked it")]
    assert _links(url, writer, ns) == sorted([("alert", "fix", "the bot checked it"), *kept])
    # The import's token retracted its own two rows, one audit row each, and no other row
    # was written: the other author's row of the second link is live as it was.
    audit, rows = _audit_rows(ch_client, ns), _link_rows(ch_client, ns)
    gone = [("alert", "cause", "okf-sync-writer"), ("alert", "fix", "okf-sync-writer")]
    assert audit == stored[0] + 2
    assert [row[:3] for row in rows if not row[3]] == gone
    assert [row for row in rows if row[3]] == [row for row in stored[1] if row[:3] not in gone]
    assert ("alert", "fix", "other-bot", True) in [row[:4] for row in rows]

    again = imp(export(3), "--prune")
    assert "0 written, 4 unchanged, 0 failed" in again
    assert "0 pruned, 0 typed edges retracted (1 kept: an end is not a row this import" in again
    assert (_audit_rows(ch_client, ns), _link_rows(ch_client, ns)) == (audit, rows)


def test_every_namespace_comes_back_under_the_identity_it_was_exported_with(
    control_plane_url: str, mint_test_token: Any, tmp_path: Path
) -> None:
    """`loom export` of every namespace into one folder, then `loom import` of it into
    another org: each namespace lands under its own name, registered by its first write,
    and each row under its writer's agent, user and session; a second import writes no
    version."""
    url = control_plane_url
    src_org, dst_org = unique_org("okfallsrc"), unique_org("okfalldst")
    work, home = (f"okf-{name}-{uuid.uuid4().hex[:6]}" for name in ("work", "home"))
    seed = mint_test_token(org=src_org, namespaces=[work, home], subject="seeder")
    reader = mint_test_token(org=src_org, namespaces=[work, home], roles=["viewer"], subject="rd")
    writer = mint_test_token(org=dst_org, namespaces=[work, home], subject="restorer")
    rows = {
        (work, "claude", "alice", "s1", "deploy-window"): "Deploys run Tuesday and Thursday.",
        (home, "codex", "-", "-", "lint-rule"): "Run the linter before every push.",
    }
    for (ns, agent, user_id, session_id, key), value in rows.items():
        identity = {"agent": agent, "user_id": user_id, "session_id": session_id}
        body = {"namespace": ns, **identity, "memory_key": key, "value": value}
        _op(url, seed, src_org, "memory.set", {**body, "memory_type": "semantic"})

    repo = tmp_path / "repo"
    _loom(url, reader, "export", "--org", src_org, "--out", str(repo))
    assert sorted(p.name for p in repo.iterdir()) == sorted([work, home])
    _loom(url, writer, "import", str(repo), "--org", dst_org)

    def stored(ns: str, agent: str, user_id: str, session_id: str, key: str) -> dict[str, Any]:
        identity = {"agent": agent, "user_id": user_id, "session_id": session_id}
        return _op(
            url, writer, dst_org, "memory.get", {"namespace": ns, **identity, "memory_key": key}
        )

    def versions(ns: str, agent: str, user_id: str, session_id: str, key: str) -> int:
        identity = {"agent": agent, "user_id": user_id, "session_id": session_id}
        body = {"namespace": ns, **identity, "memory_key": key}
        return len(_op(url, writer, dst_org, "memory.history", body)["rows"])

    for (ns, agent, user_id, session_id, key), value in rows.items():
        got = stored(ns, agent, user_id, session_id, key)
        identity = (got["agent"], got["user_id"], got["session_id"])
        assert (got["value"], *identity, got["source_class"]) == (
            value,
            agent,
            user_id,
            session_id,
            "imported",
        )
    before = {row: versions(*row) for row in rows}
    assert all(before.values())
    assert "0 written" in _loom(url, writer, "import", str(repo), "--org", dst_org)
    assert {row: versions(*row) for row in rows} == before


def test_a_bundle_coming_home_writes_only_the_edit_and_leaves_a_later_revision(
    control_plane_url: str, mint_test_token: Any, tmp_path: Path
) -> None:
    """`loom export` of a namespace, then `loom import` of it back into that namespace with
    no --agent: an unedited round trip writes no version, an edited file rewrites its row
    under its writer, and a row revised after the export is left alone (exit 1)."""
    url = control_plane_url
    org, ns = unique_org("okfhome"), f"okf-home-{uuid.uuid4().hex[:6]}"
    token = mint_test_token(org=org, namespaces=[ns], subject="homer")
    identity = {"namespace": ns, "agent": "claude", "user_id": "alice"}
    keys = ("kept", "edited", "revised")
    for key in keys:
        body = {**identity, "memory_key": key, "value": f"{key} holds", "memory_type": "semantic"}
        _op(url, token, org, "memory.set", body)

    def row(key: str) -> dict[str, Any]:
        return _op(url, token, org, "memory.get", {**identity, "memory_key": key})

    def versions(key: str) -> int:
        return len(_op(url, token, org, "memory.history", {**identity, "memory_key": key})["rows"])

    repo = tmp_path / "repo"
    _loom(url, token, "export", "--org", org, "--namespace", ns, "--out", str(repo))
    before = {key: versions(key) for key in keys}
    assert all(before.values())
    assert "0 written" in _loom(url, token, "import", str(repo), "--org", org, "--namespace", ns)
    assert {key: versions(key) for key in keys} == before

    time.sleep(1.1)  # updated_at holds whole seconds: the revision lands in a later one
    _op(
        url,
        token,
        org,
        "memory.set",
        {**identity, "memory_key": "revised", "value": "revised again"},
    )
    edited = repo / "semantic" / "edited.md"
    edited.write_text(edited.read_text().replace("edited holds", "edited holds twice"))
    out = _loom(url, token, "import", str(repo), "--org", org, "--namespace", ns, rc=1)
    assert "semantic/revised.md: changed in Loom since the export" in out
    assert row("revised")["value"] == "revised again"
    got = row("edited")
    written = (got["value"], got["agent"], got["user_id"], got["session_id"])
    assert written == ("edited holds twice", "claude", "alice", "-")
    assert (got["source_class"], got["source_trace"]) == ("imported", "okf:semantic/edited.md")
    assert versions("kept") == before["kept"]


def test_without_a_token_a_server_without_sign_in_takes_an_export_and_a_pruning_import(
    control_plane_url: str, tmp_path: Path
) -> None:
    """With no token, as on Loom Lite: a first write registers its namespace, which the
    caller's listing then names; `loom export` and `loom import` run in the org the server
    acts in, and `--prune` removes the copy whose source was deleted, which the server
    stamped with no actor."""
    url = control_plane_url
    probe = httpx.post(f"{url}/v1/namespace.list_mine", json={"org": ""})
    if probe.status_code == 401:
        pytest.skip("the server requires sign-in")
    src, dst = (f"okf-{name}-{uuid.uuid4().hex[:6]}" for name in ("tlsrc", "tldst"))
    home = tmp_path / "home"
    home.mkdir()
    for key in ("keep", "gone"):
        body = {"namespace": src, "agent": "claude", "memory_key": key, "value": f"Row {key}."}
        _op(url, "", "", "memory.set", {**body, "memory_type": "semantic"})
    # The listing an export of every namespace reads without a token.
    listed = _op(url, "", "", "namespace.list_mine", {})["rows"]
    assert src in {row["namespace"] for row in listed}

    def export_and_import(out: Path, *flags: str) -> str:
        _loom(url, "", "export", "--namespace", src, "--out", str(out), home=home)
        imp = ["import", str(out), "--namespace", dst, "--agent", "okf-sync", *flags]
        return _loom(url, "", *imp, home=home)

    assert "2 written" in export_and_import(tmp_path / "b1")
    _op(url, "", "", "memory.delete", {"namespace": src, "agent": "claude", "memory_key": "gone"})
    assert "1 pruned" in export_and_import(tmp_path / "b2", "--prune")
    kept = _op(url, "", "", "memory.list", {"namespace": dst})["entries"]
    assert sorted(e["memory_key"] for e in kept) == ["keep"]


def test_without_a_token_the_single_user_manages_the_namespace_a_first_write_registered(
    control_plane_url: str,
) -> None:
    """A restore into a namespace that exists needs its admin: the first write without a
    token makes the single user that admin, as `namespace.register` would have."""
    url = control_plane_url
    if httpx.post(f"{url}/v1/namespace.list_mine", json={"org": ""}).status_code == 401:
        pytest.skip("the server requires sign-in")
    ns = f"okf-tladmin-{uuid.uuid4().hex[:6]}"
    body = {"namespace": ns, "agent": "claude", "memory_key": "k", "value": "Row k."}
    _op(url, "", "", "memory.set", body)
    snapshot = _op(url, "", "", "namespace.snapshot", {"namespace": ns})
    _op(
        url,
        "",
        "",
        "namespace.restore",
        {"target_namespace": ns, "payload": snapshot, "overwrite": True},
    )
