"""`loom import` on a schedule: an unchanged concept or edge is skipped (re-sending
it would count as a reinforcement), a changed or new one is written, and `--prune`
deletes only the rows an earlier import wrote, and retracts only its own row of a link an
earlier import wrote between them, from a bundle that is a complete export."""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import shlex
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.cli import okf as cli_okf
from server.core.hashing import sha256_value
from server.memory.api.models_crud import MemoryGetOutput, _MemoryListEntry
from server.memory.domain import okf_bundle as okf
from server.memory.domain import okf_lint
from server.memory.domain.edge_relations import canonical_edge
from server.memory.domain.graph_quality import canonical_entities
from tests.unit.cli_notes import NOTED, in_calls, okf_client_over, run_notes_of
from tests.unit.login_session import empty_home

_NOW = datetime(2026, 9, 1, tzinfo=UTC)
_CLOCK = datetime(2026, 9, 1, 12)  # what the expiry tests pin `_now` to


def _token(**claims: Any) -> str:
    """An unsigned token the CLI reads claims from."""
    body = {"sub": "okf-sync", "sa": True, "org": "token-org", **claims}
    return "e30." + base64.urlsafe_b64encode(json.dumps(body).encode()).decode().rstrip("=") + ".x"


# _ACTOR is the actor these claims give.
_TOKEN = _token()
_ACTOR = "process:okf-sync"


def _entry(key: str, **over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "memory_key": key,
        "memory_type": "semantic",
        "value": f"{key} fails when the part count passes 300.",
        "tags": ["lesson"],
        "agent": "writer-a",
        "namespace": "src",
        "created_at": "2026-09-01T10:00:00",
        "valid_at": "2026-08-30T08:00:00",
        "status": "active",
        "confidence": 1.0,
        "entities": ["MergeTree"],
    }
    base.update(over)
    return base


def _bundle(
    root: Path,
    entries: list[dict[str, Any]],
    edges: list[dict[str, Any]] | None = None,
    complete: bool = True,
    links_complete: bool = True,
) -> Path:
    """The bundle an export of `entries` and `edges` writes: one that read every row and
    every typed link, unless told otherwise."""
    files = okf.plan_bundle(
        entries,
        namespace="src",
        exported_at=_NOW,
        edges=edges,
        complete=complete,
        links_complete=links_complete,
    )
    cli_okf._write_bundle(root, files)
    return root


class _FakeLoom:
    """The ops the import calls, storing rows the way memory.set does."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str, str], dict[str, Any]] = {}  # (agent, session, key)
        # Each author's live row of an edge, as memory.link keeps them: (from_key, to_key,
        # relation, author) → the row's explanation. An edge is live while any row of it is.
        self.link_rows: dict[tuple[str, str, str, str], str] = {}
        # The subject of the calling token: the author of the links it writes.
        self.author = "okf-sync"
        # False for a server a release behind: it does not know `own`, so it names the
        # field in `ignored_args` and lists every author's edges.
        self.knows_own = True
        # More keys on an edge page's answer: `degraded`, or `has_more` with no cursor.
        self.edge_page: dict[str, Any] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.version = 0
        # A delete reaches a replica still on the older build, which has no
        # memory.delete_version (a rolling upgrade).
        self.older_server = False
        # Keys bulk_get answers with another row (`resolved_from`), as for a chunk id whose
        # row is gone.
        self.answered_by_another: set[str] = set()
        # Raw chunks and session digests memory.export_evidence serves, and whether the
        # digests go past the one call the server answers.
        self.chunks: list[dict[str, Any]] = []
        self.digests: list[dict[str, Any]] = []
        self.more_digests = False
        # The actor memory.set stamps: none on a server without sign-in.
        self.actor = _ACTOR

    @property
    def edges(self) -> list[dict[str, str]]:
        """Each live edge once, whatever its authors."""
        live = dict.fromkeys(row[:3] for row in self.link_rows)
        return [{"from_key": f, "to_key": t, "relation": r} for f, t, r in live]

    def link(self, from_key: str, to_key: str, relation: str, *, author: str, why: str) -> None:
        """`author`'s row of an edge, as a memory.link of that token wrote it."""
        self.link_rows[(from_key, to_key, relation, author)] = why

    def _edge_page(self, body: dict[str, Any]) -> dict[str, Any]:
        """`kind=edges`: each live edge once with the explanation of its row written last,
        or, under `own`, the caller's rows alone, which the answer then says."""
        own = bool(body.get("own")) and self.knows_own
        rows: dict[tuple[str, str, str], str] = {}
        for (f, t, r, author), why in self.link_rows.items():
            if not own or author == self.author:
                rows[(f, t, r)] = why
        edges = [
            {"from_key": f, "to_key": t, "relation": r, "explanation": why}
            for (f, t, r), why in rows.items()
        ]
        told = {"own": True} if own else {"ignored_args": ["own"]} if body.get("own") else {}
        return {"edges": edges, "has_more": False, **told, **self.edge_page}

    def put(self, agent: str, key: str, session_id: str = "-", **row: Any) -> None:
        self.version += 1
        self.rows[(agent, session_id, key)] = {
            "memory_key": key,
            "session_id": session_id,
            "agent": agent,
            "user_id": "-",
            "version": self.version,
            **row,
        }

    async def post(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        self.calls.append((op, body))
        # The server refuses a field its answer does not have (422).
        served = {"memory.bulk_get": MemoryGetOutput, "memory.list": _MemoryListEntry}.get(op)
        if served is not None and not set(body.get("fields") or []) <= set(served.model_fields):
            raise RuntimeError(f"{op} → HTTP 422 VALIDATION_FAILED: fields")
        if op == "memory.keys":
            keys = [
                {"agent": a, "user_id": "-", "session_id": s, "memory_key": k}
                for (a, s, k) in sorted(self.rows)
                if self.rows[(a, s, k)].get("status") != "tombstoned"
            ]
            return {"keys": keys, "truncated": False}
        if op == "memory.list":
            mine = sorted(
                (
                    r
                    for (a, s, _k), r in self.rows.items()
                    if body["agent"] in ("*", a)
                    and body["session_id"] in ("*", s)
                    and (r.get("status") != "duplicate" or body.get("include_duplicates"))
                ),
                key=lambda r: r["memory_key"],
            )
            page = mine[body["offset"] : body["offset"] + body["limit"]]
            return {
                # A high row's hash and entities are served by key only, as memory.list does.
                "entries": [_project(_listed(r), body) for r in page],
                "truncated": body["offset"] + len(page) < len(mine),
                "total": len(mine),
                "namespace_version": "1",
            }
        if op == "memory.bulk_get":
            # bulk_get always answers a row's sensitivity, empty when it has none.
            got = {
                k: {"sensitivity": "", **_project(r, body)}
                for (a, s, k), r in self.rows.items()
                if k in body["memory_keys"]
                and body["agent"] in ("*", a)
                and s == body["session_id"]
            }
            for k in self.answered_by_another & set(got):
                got[k]["resolved_from"] = k
            return {"results": got}
        if op == "memory.verify":
            return {"found": True}
        if op == "memory.export_evidence" and body["kind"] == "chunks":
            return {"chunks": self.chunks, "has_more": False}
        if op == "memory.export_evidence" and body["kind"] == "digests":
            return {"digests": self.digests, "has_more": self.more_digests}
        if op == "memory.export_evidence":
            return self._edge_page(body)
        if op == "memory.set":
            # A target that labels the value adds its tag, as memory.set does.
            labels = (
                ["sensitivity:medium"]
                if "@" in str(body["value"]) and "sensitivity:medium" not in body["tags"]
                else []
            )
            self.put(
                body["agent"],
                body["memory_key"],
                body["session_id"],
                user_id=body["user_id"],
                memory_type=body["memory_type"],
                confidence=body["confidence"],
                source_trace=body["source_trace"],
                value=body["value"],
                valid_at=body.get("valid_at"),
                valid_to=body.get("valid_to"),
                tags=[*body["tags"], *labels],
                actor=self.actor,
                entities=canonical_entities(body.get("entities") or []),
                content_sha256=sha256_value(body["value"]),
                # The target labels a value it reads as a secret high, as memory.set does.
                sensitivity="high" if "test-secret" in str(body["value"]) else "",
                # The server derives `imported` from an okf: trace when none is declared.
                source_class=body.get("source_class")
                or ("imported" if body["source_trace"].startswith("okf:") else "asserted"),
                verification="none",
            )
            return {"status": "active"}
        if op == "memory.link":
            edge = canonical_edge(body["from_key"], body["to_key"], body["relation"])
            row = (edge.from_key, edge.to_key, edge.relation, self.author)
            if body.get("tombstone"):
                # The caller's row alone: another author's row of the edge stays.
                self.link_rows.pop(row, None)
                others = sum(1 for held in self.link_rows if held[:3] == row[:3])
                return {"linked": False, "other_authors": others}
            self.link_rows[row] = body.get("explanation", "")
            return {"linked": True}
        if op == "memory.delete_version":
            if self.older_server:
                # An older build has no route for the op, so it runs nothing.
                raise RuntimeError("memory.delete_version → HTTP 404 Not Found")
            ident = (body["agent"], body["session_id"], body["memory_key"])
            row = self.rows.get(ident)
            if row is None:
                return {"tombstoned": False, "found": False}
            if str(row["version"]) != body["version"]:
                return {"tombstoned": False, "reason": "version_changed"}
            del self.rows[ident]
            return {"tombstoned": True}
        raise AssertionError(op)

    async def __aenter__(self) -> _FakeLoom:
        return self

    async def __aexit__(self, *exc: object) -> None:
        pass

    def writes(self) -> list[str]:
        return [
            op
            for op, _ in self.calls
            if op in ("memory.set", "memory.link", "memory.delete_version")
        ]


class _Deployment:
    """A fake Loom per namespace, and the namespace listings a caller of every namespace
    reads: the org's for an org admin, else its own, where list_mine also lists a
    namespace the token holds no role on (`unheld`): a member's claimed one (`jwt`), or
    for a token scoped per namespace or delegated, one its subject holds. `note` is a
    degraded note on the listing the caller reaches."""

    def __init__(
        self, *, caller: str = "admin", listing_refused: bool = False, note: str = ""
    ) -> None:
        self.by_namespace: dict[str, _FakeLoom] = {}
        self.caller = caller
        self.listing_refused = listing_refused
        self.notes = [note] if note else []

    def __getitem__(self, namespace: str) -> _FakeLoom:
        return self.by_namespace.setdefault(namespace, _FakeLoom())

    async def post(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        rows = [{"namespace": ns, "kind": "memory"} for ns in sorted(self.by_namespace)]
        if op == "namespace.list":
            if self.listing_refused:
                raise cli_okf._OpRefused("namespace.list → HTTP 503", b'{"detail": {}}')
            code = {
                "member": "AUTH_INSUFFICIENT",
                "delegated": "AUTH_INSUFFICIENT",  # _check_creator refuses first
                "scoped": "IDENTITY_INCOMPLETE",
            }.get(self.caller)
            if code:
                refusal = json.dumps({"detail": {"code": code}}).encode()
                raise cli_okf._OpRefused(f"namespace.list → {code}", refusal)
            if any("restricted_unread" in n for n in self.notes):
                return {"rows": [], "degraded": self.notes}  # with the restricted set unread
            listed = [*rows, {"namespace": "code-x", "kind": "code"}]
            return {"rows": listed, "next_cursor": None, "degraded": self.notes}
        if op == "namespace.list_mine":
            # The token's role is answered on every row of these, else on a `jwt` row only.
            every_row = self.caller in ("scoped", "delegated")
            role = "writer" if every_row else None
            mine = [{**r, "role": "writer", "token_role": role} for r in rows]
            unheld = {"namespace": "unheld", "kind": "memory", "token_role": None}
            unheld["role"] = "writer" if every_row else "jwt"
            pending = {"namespace": "asked", "kind": "memory", "status": "pending"}
            return {
                "rows": [*mine, unheld, pending],
                "token_roles_read": True,
                "degraded": self.notes,
            }
        return await self[body["namespace"]].post(op, body)

    async def __aenter__(self) -> _Deployment:
        return self

    async def __aexit__(self, *exc: object) -> None:
        pass


def _prune_read(op: str, body: dict[str, Any]) -> bool:
    """Whether a call is prune's read of a candidate (the import's listing uses bulk_get too)."""
    return op == "memory.bulk_get" and body.get("fields") == cli_okf._PRUNE_FIELDS


def _listed(row: dict[str, Any]) -> dict[str, Any]:
    """The row as memory.list serves it: a high row without its hash and entities."""
    if row.get("sensitivity") != "high":
        return row
    return {**row, "content_sha256": "", "entities": []}


def _project(row: dict[str, Any], body: dict[str, Any]) -> dict[str, Any]:
    """The row as a read with `fields` returns it: the key and the fields asked for."""
    if "fields" not in body:
        return row
    return {k: v for k, v in row.items() if k == "memory_key" or k in body["fields"]}


@pytest.fixture(autouse=True)
def _own_home(monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory) -> None:
    """A `--token` with no `--server-url` goes to the server a `loom login` session
    names: a home of the test's own holds none."""
    monkeypatch.setenv("HOME", str(tmp_path_factory.mktemp("home")))


@pytest.fixture
def loom(monkeypatch: pytest.MonkeyPatch) -> _FakeLoom:
    fake = _FakeLoom()
    monkeypatch.setattr(cli_okf, "_Client", lambda *_a: fake)
    return fake


def _export(
    out: Path,
    *flags: str,
    evidence: bool = False,
    links: bool = False,
    namespace: str | None = "dst",
    token: str = _TOKEN,
    org: str | None = "acme",
) -> dict[str, Any]:
    """Export namespace `dst` (every namespace with `namespace=None`) from the fake,
    without its typed links unless `links`, and return the root index's pointer."""
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    args = parser.parse_args(
        ["export", *(["--token", token] if token else [])]
        + (["--org", org] if org else [])
        + (["--namespace", namespace] if namespace else [])
        + ["--out", str(out), *([] if links else ["--no-links"]), *flags]
        + ([] if evidence else ["--no-evidence"])
    )
    assert int(args.func(args)) == 0
    return okf_lint.generation_pointer(okf_lint.read_bundle(out))


def _run(
    root: Path,
    *flags: str,
    agent: str | None = "okf-sync",
    namespace: str | None = "dst",
    org: str | None = "acme",
    token: str = _TOKEN,
) -> int:
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    args = parser.parse_args(
        ["import", str(root)]
        + (["--token", token] if token else [])
        + (["--namespace", namespace] if namespace is not None else [])
        + (["--org", org] if org is not None else [])
        + (["--agent", agent] if agent is not None else [])
        + list(flags)
    )
    return int(args.func(args))


@pytest.mark.parametrize("flags", [(), ("--dry-run",)])
def test_import_routes_by_token_org_and_prints_only_the_namespace(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str], flags: tuple[str, ...]
) -> None:
    root = _bundle(tmp_path, [_entry("a")])
    assert _run(root, *flags, org=None) == 0
    assert loom.calls and {body["org"] for _, body in loom.calls} == {"token-org"}
    output = capsys.readouterr()
    assert "namespace dst" in output.out
    assert "token-org" not in output.out + output.err


def test_a_second_import_of_the_same_bundle_writes_nothing(tmp_path: Path, loom: _FakeLoom):
    edge = {"from_key": "a", "to_key": "b", "relation": "supports", "author": "x"}
    root = _bundle(tmp_path, [_entry("a"), _entry("b")], edges=[edge])
    assert _run(root) == 0
    assert loom.writes() == ["memory.set", "memory.set", "memory.link"]
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == []


def test_a_row_bulk_get_answers_with_another_is_written_again(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    # The listed row went away before the key read, and bulk_get answered with another row:
    # its fields are not the listed row's, so the concept is written, not skipped.
    root = _bundle(tmp_path, [_entry("a")])
    assert _run(root) == 0
    loom.answered_by_another = {"a"}
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == ["memory.set"]


def test_a_second_import_of_a_high_concept_writes_nothing(tmp_path: Path, loom: _FakeLoom):
    # memory.list hides a high row's hash and entities; the import reads them by key.
    secret = "the deploy key is test-secret-0000"
    root = _bundle(tmp_path, [_entry("a", value=secret)])
    assert _run(root) == 0
    assert loom.writes() == ["memory.set"]
    assert next(iter(loom.rows.values()))["sensitivity"] == "high"
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == []


@pytest.mark.parametrize(
    "change",
    [
        {},
        {"value": "a fails when the part count passes 500."},
        {"tags": ["lesson", "flaky"]},
        {"confidence": 0.5},
        {"valid_at": "2026-08-31T08:00:00"},
        {"valid_to": "2026-12-01T00:00:00"},
        {"entities": ["MergeTree", "S3"]},
        {"source_class": "derived"},
    ],
    ids=lambda c: next(iter(c), "nothing"),
)
def test_a_changed_value_or_field_is_written(
    tmp_path: Path, loom: _FakeLoom, change: dict[str, Any]
) -> None:
    assert _run(_bundle(tmp_path / "1", [_entry("a")])) == 0
    loom.calls.clear()
    assert _run(_bundle(tmp_path / "2", [_entry("a", **change)])) == 0
    sets = [b["memory_key"] for op, b in loom.calls if op == "memory.set"]
    assert sets == (["a"] if change else [])


def test_a_source_row_that_stops_declaring_derived_is_rewritten(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    # Copied as derived, then rewritten at the source with the same bytes and no class: the
    # copy must become imported, as the server stores an undeclared okf: row.
    assert _run(_bundle(tmp_path / "1", [_entry("a", source_class="derived")])) == 0
    loom.calls.clear()
    assert _run(_bundle(tmp_path / "2", [_entry("a")])) == 0
    assert [b["memory_key"] for op, b in loom.calls if op == "memory.set"] == ["a"]
    assert loom.rows[("okf-sync", "-", "a")]["source_class"] == "imported"


def test_a_changed_type_is_written(tmp_path: Path, loom: _FakeLoom) -> None:
    root = _bundle(tmp_path / "b", [_entry("a")])
    assert _run(root) == 0
    # Edited in place: an export would also move the file, which changes source_trace.
    concept = root / "semantic" / "a.md"
    concept.write_text(
        concept.read_text().replace("memory_type: semantic", "memory_type: episodic")
    )
    loom.calls.clear()
    assert _run(root) == 0
    assert [b["memory_type"] for op, b in loom.calls if op == "memory.set"] == ["episodic"]


def test_a_copy_into_the_same_namespace_name_is_left_alone(tmp_path: Path, loom: _FakeLoom):
    # The CronJob's setup: the same org and namespace on both sides, so no origin tags
    # and no declared source_class.
    root = _bundle(tmp_path / "b", [_entry("a")])
    assert _run(root, namespace="src") == 0
    assert "source_class" not in next(b for op, b in loom.calls if op == "memory.set")
    loom.calls.clear()
    assert _run(root, namespace="src") == 0
    assert loom.writes() == []


def test_a_bundle_moved_to_another_directory_is_unchanged(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Each run may export to a fresh directory; the trace names the path inside the bundle.
    edge = {"from_key": "a", "to_key": "c", "relation": "supports", "author": "x"}
    first = _bundle(tmp_path / "run-1", [_entry("a"), _entry("c")], edges=[edge])
    monkeypatch.chdir(first)
    assert _run(Path(".")) == 0
    traces = {b["source_trace"] for op, b in loom.calls if op == "memory.set"}
    assert traces == {"okf:semantic/a.md", "okf:semantic/c.md"}
    link = next(b for op, b in loom.calls if op == "memory.link")
    assert link["explanation"] == "okf bundle: semantic/a.md"
    loom.calls.clear()
    moved = _bundle(tmp_path / "elsewhere" / "tmp.x7f2", [_entry("a"), _entry("c")], edges=[edge])
    assert _run(moved) == 0
    assert loom.writes() == []


def test_only_the_new_key_is_written(tmp_path: Path, loom: _FakeLoom) -> None:
    root = tmp_path / "b"
    assert _run(_bundle(root, [_entry("a")])) == 0
    loom.calls.clear()
    assert _run(_bundle(root, [_entry("a"), _entry("c")])) == 0
    assert [b["memory_key"] for op, b in loom.calls if op == "memory.set"] == ["c"]


def test_live_rows_are_read_past_one_page(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_okf, "_PAGE", 2)
    monkeypatch.setattr(cli_okf, "_BULK", 2)
    root = _bundle(tmp_path / "b", [_entry(f"k{i}") for i in range(5)])
    assert _run(root) == 0
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == []
    offsets = [b["offset"] for op, b in loom.calls if op == "memory.list"]
    assert offsets == [0, 2, 4]
    assert [len(b["memory_keys"]) for op, b in loom.calls if op == "memory.bulk_get"] == [2, 2, 1]


def test_an_import_without_an_agent_reads_in_full_only_the_rows_it_may_write(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    root = _bundle(tmp_path / "b", [_entry("a")])
    assert _run(root, agent=None) == 0
    for i in range(3):  # other writers' rows the listing returns
        loom.put("other", "x", session_id=f"s{i}")
    loom.calls.clear()
    assert _run(root, agent=None) == 0
    full = [b for op, b in loom.calls if op == "memory.bulk_get"]
    assert [b["memory_keys"] for b in full if b["fields"] == cli_okf._BULK_FIELDS] == [["a"]]


def test_prune_deletes_only_rows_the_import_wrote(tmp_path: Path, loom: _FakeLoom) -> None:
    # Each run exports to a fresh directory of the same name, as the CronJob does.
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    # Same agent, not stamped by an import: someone else's row under that agent.
    loom.put("okf-sync", "hand-written", source_trace="cli:manual", tags=[])
    # Another writer's row with an import-looking trace.
    loom.put("bot", "bot-note", source_trace="okf:b/x.md", tags=[])
    loom.calls.clear()

    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0

    deleted = [b["memory_key"] for op, b in loom.calls if op == "memory.delete_version"]
    assert deleted == ["gone"]
    assert ("okf-sync", "-", "hand-written") in loom.rows
    assert ("bot", "-", "bot-note") in loom.rows


def test_prune_dry_run_lists_and_writes_nothing(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    loom.calls.clear()
    root = _bundle(tmp_path / "2" / "b", [_entry("a", tags=["changed"])])
    assert _run(root, "--prune", "--dry-run") == 0
    assert loom.writes() == []
    out = capsys.readouterr().out
    assert "would delete gone" in out
    assert "dry run: 1 of 1 rows" in out
    assert "1 would be pruned" in out


def test_prune_refuses_an_empty_bundle(tmp_path: Path, loom: _FakeLoom) -> None:
    assert _run(tmp_path, "--prune", "--no-lint") == 2
    assert loom.calls == []


def test_prune_refuses_a_partial_or_edited_bundle(tmp_path: Path, loom: _FakeLoom) -> None:
    root = _bundle(tmp_path / "b", [_entry("a"), _entry("b")])
    (root / "semantic" / "b.md").unlink()  # the export stopped before this file
    assert _run(root, "--prune", "--no-lint") == 2
    assert loom.calls == []


def test_prune_refuses_a_bundle_without_a_corpus_digest(tmp_path: Path, loom: _FakeLoom):
    root = _bundle(tmp_path / "b", [_entry("a")])
    index = root / "index.md"
    index.write_text(index.read_text().replace("corpus_digest:", "digest_was:"))
    assert _run(root, "--prune", "--no-lint") == 2
    assert loom.calls == []


def test_timestamps_compare_as_utc_whole_seconds() -> None:
    assert cli_okf._when("2026-08-30T08:00:00.123456Z") == datetime(2026, 8, 30, 8)
    assert cli_okf._when("2026-08-30T10:00:00+02:00") == datetime(2026, 8, 30, 8)
    assert cli_okf._when("next tuesday") != cli_okf._when(None)


def test_a_key_held_by_two_writers_is_written_once_and_then_left(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    older = _entry("k", agent="a", value="old wording", updated_at="2026-08-01T00:00:00")
    newer = _entry("k", agent="b", value="new wording", updated_at="2026-08-02T00:00:00")
    root = _bundle(tmp_path / "b", [newer, older])
    assert _run(root) == 0
    sets = [b for op, b in loom.calls if op == "memory.set"]
    assert [b["value"] for b in sets] == ["new wording"]
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == []


def test_entities_the_target_extracted_are_not_a_change(tmp_path: Path, loom: _FakeLoom):
    root = _bundle(tmp_path / "b", [_entry("a", entities=[])])
    assert _run(root) == 0
    loom.rows[("okf-sync", "-", "a")]["entities"] = ["mergetree"]  # the target's extractor
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == []


def test_a_bundle_not_marked_complete_is_written_and_not_pruned(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    # A --limit export, one taken while the source changed, or one an older release wrote:
    # its digest matches, yet it may hold only part of the namespace.
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    capsys.readouterr()
    loom.calls.clear()
    root = _bundle(
        tmp_path / "2" / "b", [_entry("a", value="changed"), _entry("new")], complete=False
    )
    assert _run(root, "--prune", "--no-lint") == 0
    assert loom.writes() == ["memory.set", "memory.set"]
    assert ("okf-sync", "-", "gone") in loom.rows
    out = capsys.readouterr()
    assert "not pruning this run" in out.err and "prune skipped" in out.out


def test_prune_never_reaches_another_writers_row_through_the_delete_fallback(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    loom.put("bot", "gone", source_trace="cli:bot", tags=[])
    listed = loom.post

    async def tombstoned_after_the_read(op: str, body: dict[str, Any]) -> dict[str, Any]:
        out = await listed(op, body)
        if op == "memory.list":
            loom.rows.pop(("okf-sync", "-", "gone"), None)  # someone deletes our copy
        return out

    monkeypatch.setattr(loom, "post", tombstoned_after_the_read)
    loom.calls.clear()
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert "memory.delete_version" not in loom.writes()
    assert ("bot", "-", "gone") in loom.rows
    # not ours any more, so not "kept"
    assert "0 pruned, 0 typed edges retracted\n" in capsys.readouterr().out


def test_verify_re_attests_the_row_in_its_own_session(tmp_path: Path, loom: _FakeLoom) -> None:
    entry = _entry(
        "a", session_id="s1", verification="human", verified_by="human:alice@example.com"
    )
    assert _run(_bundle(tmp_path / "b", [entry]), "--keep-sessions", "--verify") == 0
    verify = [b for op, b in loom.calls if op == "memory.verify"]
    assert [b["session_id"] for b in verify] == ["s1"]


def test_verify_re_attests_a_skipped_row_only_when_it_is_unattested(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    entry = _entry("a", verification="human", verified_by="human:alice@example.com")
    root = _bundle(tmp_path / "b", [entry])
    assert _run(root, "--verify") == 0
    loom.rows[("okf-sync", "-", "a")]["verification"] = "process"
    loom.calls.clear()
    assert _run(root, "--verify") == 0
    assert [op for op, _ in loom.calls if op in ("memory.set", "memory.verify")] == []

    for lost in ("stale", "none"):
        loom.rows[("okf-sync", "-", "a")]["verification"] = lost
        loom.calls.clear()
        assert _run(root, "--verify") == 0
        verify = [b for op, b in loom.calls if op == "memory.verify"]
        assert [(b["session_id"], b["memory_key"]) for b in verify] == [("-", "a")]
        assert "memory.set" not in loom.writes()


def test_an_edge_stored_under_its_canonical_verb_is_not_linked_again(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    # memory.link stores `a blocked_by c` as `c blocks a`.
    edge = {"from_key": "a", "to_key": "c", "relation": "blocked_by", "author": "x"}
    root = _bundle(tmp_path / "b", [_entry("a"), _entry("c")], edges=[edge])
    assert _run(root) == 0
    assert loom.edges == [{"from_key": "c", "to_key": "a", "relation": "blocks"}]
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == []


def test_a_self_link_in_the_bundle_is_counted_and_never_sent(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    # A link stored before memory.link refused them, exported between the concepts of a key
    # two writers hold: sending it would fail every scheduled run with SELF_LINK.
    edges = [
        {"from_key": "a", "to_key": "a", "relation": "supports", "author": "x"},
        {"from_key": "a", "to_key": "c", "relation": "supports", "author": "x"},
    ]
    entries = [_entry("a"), _entry("a", agent="writer-b"), _entry("c")]
    assert _run(_bundle(tmp_path / "b", entries, edges=edges)) == 0
    assert loom.edges == [{"from_key": "a", "to_key": "c", "relation": "supports"}]
    assert "1 self links skipped" in capsys.readouterr().out


def test_an_edge_on_every_writer_of_a_key_is_linked_once(tmp_path: Path, loom: _FakeLoom):
    edge = {"from_key": "k", "to_key": "c", "relation": "supports", "author": "x"}
    entries = [
        _entry("k", agent="a", updated_at="2026-08-01T00:00:00"),
        _entry("k", agent="b", updated_at="2026-08-02T00:00:00"),
        _entry("c"),
    ]
    assert _run(_bundle(tmp_path / "b", entries, edges=[edge])) == 0
    assert [op for op in loom.writes() if op == "memory.link"] == ["memory.link"]


def test_prune_with_keep_sessions_deletes_only_the_session_that_lost_the_key(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    both = [_entry("k", session_id="s1"), _entry("k", session_id="s2", agent="writer-b")]
    assert _run(_bundle(tmp_path / "1" / "b", both), "--keep-sessions") == 0
    assert {(s, k) for (_a, s, k) in loom.rows} == {("s1", "k"), ("s2", "k")}
    loom.calls.clear()
    root = _bundle(tmp_path / "2" / "b", [_entry("k", session_id="s1")])
    assert _run(root, "--keep-sessions", "--prune") == 0
    deleted = [
        (b["session_id"], b["memory_key"]) for op, b in loom.calls if op == "memory.delete_version"
    ]
    assert deleted == [("s2", "k")]
    assert ("okf-sync", "s1", "k") in loom.rows


def test_a_tag_the_target_adds_is_not_a_change(tmp_path: Path, loom: _FakeLoom) -> None:
    root = _bundle(tmp_path / "b", [_entry("a", value="mail ops@example.com on a failure")])
    assert _run(root) == 0
    assert "sensitivity:medium" in loom.rows[("okf-sync", "-", "a")]["tags"]
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == []


def test_prune_keeps_a_row_another_token_wrote_under_the_same_agent(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a")])) == 0
    # Someone else ran an import with `--agent okf-sync`: same agent and trace, other actor.
    loom.put("okf-sync", "theirs", source_trace="okf:other/x.md", tags=[], actor="human:bob")
    loom.calls.clear()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert "memory.delete_version" not in loom.writes()
    assert ("okf-sync", "-", "theirs") in loom.rows


def test_without_a_token_a_server_without_sign_in_takes_an_export_and_a_pruning_import(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a run with no token (Loom Lite, whose server has no sign-in) is
    refused, sends an org other than the blank one the server fills, or prunes none of
    the rows it wrote, which such a server stamps with no actor."""
    empty_home(monkeypatch, tmp_path)
    loom.actor = ""
    assert (
        _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")]), org=None, token="") == 0
    )
    assert {body["org"] for _, body in loom.calls} == {""}
    loom.calls.clear()
    _export(tmp_path / "out", token="", org=None)
    assert loom.calls and {body["org"] for _, body in loom.calls} == {""}
    loom.calls.clear()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune", org=None, token="") == 0
    assert [b["memory_key"] for op, b in loom.calls if op == "memory.delete_version"] == ["gone"]


def test_without_a_token_a_concept_from_a_named_org_coming_home_carries_no_origin(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a run with no token, whose org the server fills, reads its blank org as
    an org named '' and tags a concept from its own namespace as a copy from elsewhere."""
    empty_home(monkeypatch, tmp_path)
    root = _bundle(tmp_path / "b", [_entry("a", org="acme")])
    assert _run(root, namespace="src", org=None, token="") == 0
    tags = loom.rows[("okf-sync", "-", "a")]["tags"]
    assert not [t for t in tags if t.startswith(okf.ORIGIN_TAG_PREFIX)], tags


def test_without_a_token_a_server_that_requires_sign_in_gets_one_line_naming_login(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an export or import with no token, refused by a server that requires
    sign-in, ends in a traceback, exits other than 1, or does not name `loom login`."""
    import httpx

    empty_home(monkeypatch, tmp_path)
    real = cli_okf._Client

    def refusing(args: argparse.Namespace, token: str) -> Any:
        made = real(args, token)
        no = httpx.Response(401, json={"detail": {"code": "AUTH_REQUIRED", "message": "no"}})
        made._c = httpx.AsyncClient(
            base_url=args.server_url, transport=httpx.MockTransport(lambda _r: no)
        )
        return made

    monkeypatch.setattr(cli_okf, "_Client", refusing)
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    root = _bundle(tmp_path / "b", [_entry("a")])
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    for argv in (
        ["export", "--namespace", "dst", "--out", str(tmp_path / "out"), "--no-evidence"],
        ["export", "--out", str(tmp_path / "all")],
        ["import", str(root), "--namespace", "dst", "--no-evidence"],
    ):
        args = parser.parse_args([*argv, "--server-url", "http://loom"])
        assert int(args.func(args)) == 1, argv
        err = capsys.readouterr().err
        assert "not signed in; run `loom login" in err and "Traceback" not in err, argv


def test_a_token_that_names_no_org_needs_an_org(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a token without an `org` claim, given no `--org`, is sent with a blank
    org (the server would fill the token's own) rather than refused before any call."""
    with pytest.raises(SystemExit) as refused:
        _run(_bundle(tmp_path / "b", [_entry("a")]), org=None, token=_token(org=None))
    assert refused.value.code == 2 and loom.calls == []
    assert "Could not infer org from the token; pass --org." in capsys.readouterr().err


def test_an_export_ends_with_a_check_command_that_runs(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the export's last line names a command the CLI does not have, one a
    shell splits apart at a space in the folder, or one that does not pass on the folder
    just written, or when a dry run, which writes no folder, names one."""
    loom.put("okf-sync", "a", source_trace="", tags=[], value="v", memory_type="fact")
    capsys.readouterr()
    out = tmp_path / "my memory"
    _export(out)
    last = capsys.readouterr().out.splitlines()[-1]
    words = shlex.split(last.removeprefix("  check with: loom "))
    assert words == ["lint", str(out)]
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    args = parser.parse_args(words)
    assert args.func(args) == 0
    planned = parser.parse_args(
        ["export", "--token", _TOKEN, "--org", "acme", "--namespace", "dst"]
        + ["--out", str(tmp_path / "planned"), "--no-evidence", "--dry-run"]
    )
    capsys.readouterr()
    assert planned.func(planned) == 0
    assert "check with" not in capsys.readouterr().out


def test_a_concept_merged_into_another_key_is_counted_apart(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    serve = loom.post

    async def merges(op: str, body: dict[str, Any]) -> dict[str, Any]:
        if op == "memory.set":
            loom.calls.append((op, body))
            return {"status": "", "conflict_verdict": "merge"}
        return await serve(op, body)

    monkeypatch.setattr(loom, "post", merges)
    assert _run(_bundle(tmp_path / "b", [_entry("a")])) == 0
    assert "0 written, 0 unchanged, 0 failed, 1 merged into another key" in capsys.readouterr().out


def test_a_concept_stored_as_a_proposal_is_counted_apart_and_named(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when a write the namespace's review rule stored as a proposal counts as
    written, when its key is not named, when the summary is not the last line, or when
    the run exits 1: the server took the write, and nobody is served it yet."""
    from server.memory.domain.review_policy import SET_ADVISORY

    serve = loom.post

    async def reviewed(op: str, body: dict[str, Any]) -> dict[str, Any]:
        answer = await serve(op, body)
        if op == "memory.set" and body["memory_key"] != "b":
            return {**answer, "status": "proposed", "advisories": [SET_ADVISORY]}
        return answer

    monkeypatch.setattr(loom, "post", reviewed)
    assert _run(_bundle(tmp_path / "b", [_entry("a"), _entry("b"), _entry("c")])) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[-4:-1] == [
        "2 writes are stored as proposals and are served after an admin accepts them "
        "(loom proposals list --namespace dst --org acme):",
        "  a",
        "  c",
    ]
    summary = "3 rows from the bundle into acme/dst: 1 written, 2 stored as proposals, "
    assert out[-1].startswith(summary + "0 unchanged, 0 failed (")


def test_prune_refuses_an_export_into_a_reused_directory(tmp_path: Path, loom: _FakeLoom):
    root = _bundle(tmp_path / "b", [_entry("a"), _entry("gone")])
    _bundle(root, [_entry("a")])  # written over the older bundle: the file of `gone` stays
    assert _run(root, "--prune", "--no-lint") == 2
    assert loom.calls == []


def test_an_export_into_its_last_directory_carries_deletes_to_the_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # One machine exports into a git checkout, another imports it with --prune.
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    src, dst = _FakeLoom(), _FakeLoom()

    def use(fake: _FakeLoom) -> None:
        monkeypatch.setattr(cli_okf, "_Client", lambda *_a: fake)

    use(src)
    seed = [_entry("a"), _entry("gone"), _entry("moved", memory_type="procedural")]
    assert _run(_bundle(tmp_path / "seed", seed), agent="writer-a") == 0
    repo = tmp_path / "repo"
    _export(repo)
    use(dst)
    assert _run(repo, "--prune") == 0
    assert sorted(k for _a, _s, k in dst.rows) == ["a", "gone", "moved"]

    use(src)
    del src.rows[("writer-a", "-", "gone")]
    src.rows[("writer-a", "-", "moved")]["memory_type"] = "preference"
    # a dotfile does not keep the stale index, and stays
    (repo / "procedural" / ".DS_Store").write_text("")
    capsys.readouterr()
    _export(repo, "--dry-run")
    removals = ["procedural/index.md", "procedural/moved.md", "semantic/gone.md"]
    assert "".join(f"  remove {rel}\n" for rel in removals) in capsys.readouterr().out
    assert (repo / "semantic" / "gone.md").exists()
    pointer = _export(repo)
    assert "3 removed" in capsys.readouterr().out
    assert pointer["corpus_digest"] == okf_lint.bundle_digest(okf_lint.read_bundle(repo))
    assert not (repo / "semantic" / "gone.md").exists()
    assert [f.name for f in (repo / "procedural").iterdir()] == [".DS_Store"]
    assert (repo / "preference" / "moved.md").exists()

    use(dst)
    assert _run(repo, "--prune") == 0
    assert {k: r["memory_type"] for (_a, _s, k), r in dst.rows.items()} == {
        "a": "semantic",
        "moved": "preference",
    }


def test_an_export_removes_only_files_loom_wrote_and_only_when_complete(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    assert _run(_bundle(tmp_path / "seed", [_entry("a"), _entry("b"), _entry("c")])) == 0
    # Stored values a file cannot carry as they are: one ending in a newline, one with a
    # line break a reader gets back as \n, and one with no value (so no hash).
    shapes = {"b": "b\n", "crlf": "one\r\ntwo", "unset": None}
    for key, value in shapes.items():
        hashed = "" if value is None else sha256_value(value)
        a = loom.rows[("okf-sync", "-", "a")]
        loom.rows[("okf-sync", "-", key)] = {
            **a,
            "memory_key": key,
            "value": value,
            "content_sha256": hashed,
        }
    repo = tmp_path / "repo"
    _export(repo)
    assert all((repo / "semantic" / f"{key}.md").exists() for key in shapes)
    for key in shapes:
        del loom.rows[("okf-sync", "-", key)]
    mine = {
        "notes.md": "plain notes\n",
        "semantic/broken.md": "---\nloom: [unclosed\n---\nbody\n",
        "semantic/other.md": "---\ntype: Fact\ntitle: Other\n---\nbody\n",
        # valid YAML the concept parser cannot read
        "semantic/odd.md": "---\nverified: true\nsources: 3\n---\nbody\n",
        # a concept another namespace's export wrote
        "semantic/theirs.md": "---\ntype: Fact\nloom:\n  namespace: other\n  memory_key: t\n"
        "  memory_type: semantic\n---\n",
        # a date YAML cannot build
        "semantic/dated.md": "---\ndate: 2024-02-30\n---\nbody\n",
        # an older export kept in a subfolder, and a copy in a folder of its own
        "old/semantic/b.md": (repo / "semantic" / "b.md").read_text(),
        "archive/b.md": (repo / "semantic" / "b.md").read_text(),
        # concepts written by hand, to import next, one naming the namespace
        "semantic/named.md": "---\ntype: Fact\nloom:\n  namespace: dst\n  memory_key: named\n"
        "  memory_type: semantic\n---\nnew rule\n",
        "semantic/new-rule.md": "---\ntype: Fact\nloom:\n  memory_key: new-rule\n"
        "  memory_type: semantic\n---\nbody\n",
        # tags PyYAML refuses with errors other than YAMLError
        "semantic/maybe.md": "---\nx: !!bool maybe\n---\n",
        "semantic/soon.md": "---\nx: !!timestamp soon\n---\n",
        "semantic/blank.md": '---\nx: !!int ""\n---\n',
        # a new concept made from a copy of an exported one
        "semantic/copied.md": (repo / "semantic" / "c.md")
        .read_text()
        .replace("memory_key: c", "memory_key: copied")
        .replace("c fails when", "copied fails when"),
    }
    for rel, text in mine.items():
        (repo / rel).parent.mkdir(parents=True, exist_ok=True)
        (repo / rel).write_text(text)
    # Short of every row, a missing file says nothing about its row.
    assert "complete" not in _export(repo, "--limit", "1")
    assert (repo / "semantic" / "b.md").exists()
    pointer = _export(repo)
    assert not any((repo / "semantic" / f"{key}.md").exists() for key in shapes)
    assert all((repo / rel).read_text() == text for rel, text in mine.items())
    assert pointer["corpus_digest"] != okf_lint.bundle_digest(okf_lint.read_bundle(repo))  # mine
    for rel in mine:
        (repo / rel).unlink()
    assert pointer["corpus_digest"] == okf_lint.bundle_digest(okf_lint.read_bundle(repo))


def test_a_complete_export_removes_the_evidence_of_rows_that_left(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    assert _run(_bundle(tmp_path / "seed", [_entry("a")])) == 0
    for sid in ("s1", "s2"):
        loom.chunks.append(
            {"session_id": sid, "chunk_index": 0, "content": f"{sid} said a", "memory_keys": ["a"]}
        )
        loom.digests.append({"session_id": sid, "summary_text": f"{sid} digest"})
    repo = tmp_path / "repo"
    _export(repo, evidence=True)
    chunk, digest = repo / "evidence" / "s1" / "00000.md", repo / "digests" / "s1.md"
    assert chunk.exists() and digest.exists()
    # export writes no index in an evidence directory, so one there is someone else's
    notes = chunk.parent / "index.md"
    notes.write_text("my notes\n")
    del loom.chunks[0], loom.digests[0]
    # Without evidence, or with digests past the server's one call, those files stay.
    _export(repo)
    assert chunk.exists() and digest.exists()
    loom.more_digests = True
    _export(repo, evidence=True)
    assert not chunk.exists() and notes.read_text() == "my notes\n"
    assert digest.exists()
    loom.more_digests = False
    _export(repo, evidence=True)
    assert not digest.exists()
    assert (repo / "evidence" / "s2" / "00000.md").exists() and (
        repo / "digests" / "s2.md"
    ).exists()


_CALLER_TOKENS = {
    "admin": _TOKEN,
    "member": _TOKEN,
    "scoped": _token(ns_roles={"home": "writer", "quiet": "writer", "work": "writer"}),
    "delegated": _token(creator="user:alice"),
}


@pytest.mark.parametrize("caller", sorted(_CALLER_TOKENS))
def test_every_namespace_comes_back_under_the_identity_it_was_exported_with(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], caller: str
) -> None:
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    src, dst = _Deployment(caller=caller), _Deployment()

    def use(deployment: _Deployment) -> None:
        monkeypatch.setattr(cli_okf, "_Client", lambda *_a: deployment)

    use(src)
    assert _run(_bundle(tmp_path / "w", [_entry("deploy")]), agent="claude", namespace="work") == 0
    home = _bundle(tmp_path / "h", [_entry("lesson")])
    assert (
        _run(home, "--user-id", "alice", "--session-id", "s1", agent="codex", namespace="home") == 0
    )
    src["quiet"]  # a memory namespace with no rows
    repo = tmp_path / "repo"
    _export(repo, namespace=None, token=_CALLER_TOKENS[caller])
    # no code namespace, and none the token holds no role on
    assert sorted(p.name for p in repo.iterdir()) == ["home", "quiet", "work"]
    assert okf_lint.lint_bundle(repo / "home").exit_code == 0

    use(dst)
    assert _run(repo, agent=None, namespace=None) == 0
    restored = {ns: {k: r["user_id"] for k, r in dst[ns].rows.items()} for ns in ("home", "work")}
    assert restored == {
        "home": {("codex", "s1", "lesson"): "alice"},
        "work": {("claude", "-", "deploy"): "-"},
    }
    for ns in ("home", "work"):
        dst[ns].calls.clear()
    assert _run(repo, agent=None, namespace=None) == 0
    assert dst["home"].writes() == dst["work"].writes() == []

    # A machine that follows prunes every namespace, the empty one included.
    follow = _Deployment()
    use(follow)
    assert _run(repo, "--prune", agent="from-laptop", namespace=None) == 0
    assert sorted(k for _a, _s, k in follow["work"].rows) == ["deploy"]

    # One namespace of the folder, and the lint of every one.
    only = _Deployment()
    use(only)
    assert _run(repo, agent=None, namespace="work") == 0
    assert list(only.by_namespace) == ["work"]
    capsys.readouterr()
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    lint = parser.parse_args(["lint", str(repo)])
    assert int(lint.func(lint)) == 0
    assert capsys.readouterr().out.count("root=") == 3
    lint = parser.parse_args(["lint", str(repo), "--json"])
    assert int(lint.func(lint)) == 0
    assert sorted(json.loads(capsys.readouterr().out)) == ["home", "quiet", "work"]

    # Once the source deletes a namespace's last row, the follower's copy goes too.
    use(src)
    src["work"].rows.clear()
    _export(repo, namespace=None, token=_CALLER_TOKENS[caller])
    use(follow)
    assert _run(repo, "--prune", agent="from-laptop", namespace=None) == 0
    assert follow["work"].rows == {}


@pytest.mark.parametrize(
    ("caller", "note", "rc"),
    [
        ("admin", "", 1),  # namespace.list answers 503
        ("admin", "identity: restricted_unread", 1),
        ("admin", "identity: restricted_unverified", 1),
        ("member", "namespace.list_mine: inherited_rows_unread (RuntimeError)", 1),
        ("member", "namespace.list_mine: owners_unread (RuntimeError)", 0),
    ],
)
def test_an_export_of_every_namespace_stops_on_a_listing_that_may_leave_some_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caller: str, note: str, rc: int
) -> None:
    deployment = _Deployment(caller=caller, listing_refused=not note, note=note)
    deployment["work"].put("claude", "deploy")
    monkeypatch.setattr(cli_okf, "_Client", lambda *_a: deployment)
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    args = parser.parse_args(
        ["export", "--token", _TOKEN, "--org", "acme", "--out", str(tmp_path / "repo")]
    )
    assert int(args.func(args)) == rc
    assert (tmp_path / "repo" / "work").exists() == (rc == 0)


def test_every_namespace_does_not_mix_with_one_namespace_export_in_a_folder(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    loom.put("okf-sync", "a")
    repo = tmp_path / "repo"
    _export(repo)  # one namespace's export at the root
    deployment = _Deployment()
    deployment["work"].put("claude", "deploy")
    monkeypatch.setattr(cli_okf, "_Client", lambda *_a: deployment)
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    args = parser.parse_args(["export", "--token", _TOKEN, "--org", "acme", "--out", str(repo)])
    assert int(args.func(args)) == 2
    assert not (repo / "work").exists()
    # A folder that has come to hold both is not read whole into one namespace.
    _export(repo / "work", namespace="work")
    assert _run(repo, namespace="dst") == 2
    assert deployment["dst"].writes() == []


def test_a_namespace_export_does_not_land_beside_namespace_folders(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    loom.put("okf-sync", "a")
    repo = tmp_path / "repo"
    _export(repo / "work")  # the folder of every namespace holds `work`
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    args = parser.parse_args(
        ["export", "--token", _TOKEN, "--org", "acme", "--namespace", "dst", "--out", str(repo)]
    )
    assert int(args.func(args)) == 2
    assert not (repo / "index.md").exists()


def test_a_namespace_whose_name_is_no_folder_name_is_refused_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    deployment = _Deployment()
    for ns in ("team/alpha", "..", "Work", "work"):
        deployment[ns].put("claude", "deploy")
    monkeypatch.setattr(cli_okf, "_Client", lambda *_a: deployment)
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    out = tmp_path / "out" / "repo"
    args = parser.parse_args(["export", "--token", _TOKEN, "--org", "acme", "--out", str(out)])
    assert int(args.func(args)) == 1
    assert sorted(p.name for p in out.iterdir()) == ["work"]
    assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["repo"]
    assert capsys.readouterr().err.count("not of the naming rule") == 3


def test_an_export_of_an_org_with_no_memory_namespace_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli_okf, "_Client", lambda *_a: _Deployment())
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    args = parser.parse_args(
        ["export", "--token", _TOKEN, "--org", "acme", "--out", str(tmp_path / "repo")]
    )
    assert int(args.func(args)) == 0
    assert "nothing exported" in capsys.readouterr().out


def test_an_export_of_every_namespace_checks_once_and_names_a_quoted_folder_without_a_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an export of every namespace prints a check line per namespace, one on a
    dry run or when no namespace was exported, when a run without a token leaves out the
    way to export an unlisted namespace by name or a run with one prints it beside a
    listing, or when that way splits apart at a space in the folder."""
    empty_home(monkeypatch, tmp_path)
    deployment = _Deployment()
    for ns in ("local", "work"):
        deployment[ns].put("claude", "deploy")
    monkeypatch.setattr(cli_okf, "_Client", lambda *_a: deployment)
    parser = argparse.ArgumentParser()
    cli_okf.register_okf_cli(parser.add_subparsers())
    out = tmp_path / "my memory"
    for flags, checks in (([], 1), (["--dry-run"], 0)):
        args = parser.parse_args(["export", "--out", str(out), *flags])
        assert int(args.func(args)) == 0
        printed = capsys.readouterr().out
        assert printed.count("check with:") == checks and "nothing exported" not in printed
        assert "is not listed" in printed
    args = parser.parse_args(["export", "--token", _TOKEN, "--org", "acme", "--out", str(out)])
    assert int(args.func(args)) == 0
    assert "is not listed" not in capsys.readouterr().out

    refused = _Deployment()
    refused[".."].put("claude", "deploy")
    monkeypatch.setattr(cli_okf, "_Client", lambda *_a: refused)
    args = parser.parse_args(["export", "--token", _TOKEN, "--org", "acme", "--out", str(out)])
    assert int(args.func(args)) == 1
    assert "check with:" not in capsys.readouterr().out

    monkeypatch.setattr(cli_okf, "_Client", lambda *_a: _Deployment())
    args = parser.parse_args(["export", "--out", str(out)])
    assert int(args.func(args)) == 0
    printed = capsys.readouterr().out
    named = printed.split("exports with ", 1)[1].rstrip("\n")
    assert shlex.split(named) == ["--namespace", "NS", "--out", str(out / "NS")]


def test_a_bundle_without_its_root_index_is_one_bundle_not_one_per_type_folder(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    loom.put("okf-sync", "a")
    repo = tmp_path / "repo"
    _export(repo)
    (repo / "index.md").unlink()
    assert (repo / "semantic" / "index.md").is_file()
    assert cli_okf._bundles(repo, "dst") == [("dst", repo)]

    # A hand-written root index above the namespace folders does not make one bundle.
    folder = tmp_path / "every"
    _bundle(folder / "work", [_entry("a")])
    (folder / "index.md").write_text("# Our memory\n")
    assert cli_okf._bundles(folder, None) == [("work", folder / "work")]


def test_a_bundle_coming_home_writes_only_what_was_edited(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    for key in ("a", "b"):
        # rows written in this Loom, not by an import
        body = {
            "agent": "claude",
            "user_id": "alice",
            "session_id": "-",
            "memory_key": key,
            "memory_type": "semantic",
            "confidence": 1.0,
            "source_trace": "mcp:loom_memory_set",
            "value": f"{key} holds",
            "tags": ["lesson"],
        }
        asyncio.run(loom.post("memory.set", body))
    # b's stored value ends in a newline, which its file cannot carry
    loom.rows[("claude", "-", "b")].update(
        value="b holds\n", content_sha256=sha256_value("b holds\n")
    )
    repo = tmp_path / "repo"
    _export(repo)
    loom.calls.clear()
    assert _run(repo, agent=None) == 0
    assert loom.writes() == []
    assert loom.rows[("claude", "-", "a")]["source_class"] == "asserted"
    edited = repo / "semantic" / "a.md"
    edited.write_text(edited.read_text().replace("a holds", "a holds twice"))
    assert _run(repo, agent=None) == 0
    assert loom.writes() == ["memory.set"]
    row = loom.rows[("claude", "-", "a")]
    assert (row["value"], row["user_id"], row["source_class"]) == (
        "a holds twice",
        "alice",
        "imported",
    )


def test_a_bundle_coming_home_leaves_a_row_changed_since_the_export(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    for key in ("a", "b"):  # rows written in this Loom, not by an import
        loom.put("claude", key, value=f"{key} holds", memory_type="semantic", confidence=1.0)
        loom.rows[("claude", "-", key)].update(
            source_trace="mcp:loom_memory_set",
            tags=["lesson"],
            content_sha256=sha256_value(f"{key} holds"),
            updated_at="2026-09-01T00:00:00",
        )
    repo = tmp_path / "repo"
    _export(repo)
    # After the export an agent revises b, and someone edits a's file.
    loom.rows[("claude", "-", "b")].update(tags=["lesson", "revised"], updated_at="2026-09-02")
    edited = repo / "semantic" / "a.md"
    edited.write_text(edited.read_text().replace("a holds", "a holds twice"))
    loom.calls.clear()
    assert _run(repo, "--dry-run", agent=None) == 1
    assert "(0 unchanged, 1 changed in Loom since the export)" in capsys.readouterr().out
    assert loom.writes() == []
    assert _run(repo, agent=None) == 1
    assert [b["memory_key"] for op, b in loom.calls if op == "memory.set"] == ["a"]
    assert loom.rows[("claude", "-", "b")]["tags"] == ["lesson", "revised"]
    assert "semantic/b.md: changed in Loom since the export" in capsys.readouterr().err


def test_identity_flags_without_an_agent_are_refused(tmp_path: Path, loom: _FakeLoom) -> None:
    root = _bundle(tmp_path / "b", [_entry("a")])
    for flags in (("--user-id", "u"), ("--session-id", "s"), ("--keep-sessions",)):
        assert _run(root, *flags, agent=None) == 2
    assert _run(root, agent=None, namespace=None) == 2  # a bundle names no namespace to land in
    assert loom.calls == []


def test_prune_needs_an_explicit_agent(tmp_path: Path, loom: _FakeLoom) -> None:
    root = _bundle(tmp_path / "b", [_entry("a")])
    assert _run(root, "--prune", agent=None) == 2
    assert _run(root, "--prune", agent="") == 2
    assert loom.calls == []


def test_two_bundles_in_one_namespace_never_prune_each_other(tmp_path: Path, loom: _FakeLoom):
    assert _run(_bundle(tmp_path / "a" / "kb", [_entry("from-a")]), agent="sync-a") == 0
    root_b = _bundle(tmp_path / "b" / "kb", [_entry("from-b")])
    assert _run(root_b, "--prune", agent="sync-b") == 0
    assert "memory.delete_version" not in loom.writes()
    assert ("sync-a", "-", "from-a") in loom.rows


def test_prune_dry_run_skips_and_counts_rows_another_token_wrote(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a")])) == 0
    loom.put("okf-sync", "theirs", source_trace="okf:other/x.md", tags=[], actor="human:bob")
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune", "--dry-run") == 0
    out = capsys.readouterr().out
    assert "would delete" not in out
    assert "0 would be pruned (1 kept: written by another writer under this --agent" in out


def test_prune_keeps_a_row_replaced_between_its_read_and_the_delete(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    post = loom.post

    async def replace_after_read(op: str, body: dict[str, Any]) -> dict[str, Any]:
        res = await post(op, body)
        if _prune_read(op, body):  # another writer lands between prune's read and delete
            loom.put("okf-sync", "gone", source_trace="okf:b/x.md", tags=[], actor="human:bob")
        return res

    monkeypatch.setattr(loom, "post", replace_after_read)
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert loom.rows[("okf-sync", "-", "gone")]["actor"] == "human:bob"
    assert "0 pruned (1 kept:" in capsys.readouterr().out


def test_an_older_target_deletes_nothing(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    # A replica on the older build has no memory.delete_version: each delete is refused
    # before it runs, and every copy stays.
    entries = [_entry("a"), _entry("gone-1"), _entry("gone-2")]
    assert _run(_bundle(tmp_path / "1" / "b", entries)) == 0
    loom.older_server = True
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 1
    out = capsys.readouterr()
    assert "memory.delete_version → HTTP 404" in out.err
    assert "0 pruned (2 failed)" in out.out
    assert {("okf-sync", "-", "gone-1"), ("okf-sync", "-", "gone-2")} <= set(loom.rows)


def test_prune_keeps_a_row_read_without_a_version(tmp_path: Path, loom: _FakeLoom) -> None:
    # Nothing to name in memory.delete_version: the copy is kept.
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    del loom.rows[("okf-sync", "-", "gone")]["version"]
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert "memory.delete_version" not in loom.writes()
    assert ("okf-sync", "-", "gone") in loom.rows


def test_prune_deletes_a_copy_whose_key_is_shaped_like_a_chunk_id(
    tmp_path: Path, loom: _FakeLoom
) -> None:
    # memory.get reads a `chunk:` key from the chunk table; prune reads with bulk_get, which
    # answers the row stored under the key itself, so such a copy is pruned like any other.
    key = "chunk:memory.set:x:0"
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry(key)])) == 0
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert ("okf-sync", "-", key) not in loom.rows


def test_prune_keeps_a_copy_bulk_get_answered_with_a_parent(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A chunk-shaped key no row holds any more reads its parent fact: not this copy.
    key = "chunk:memory.set:x:0"
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry(key)])) == 0
    post = loom.post

    async def parent_answers(op: str, body: dict[str, Any]) -> dict[str, Any]:
        out = await post(op, body)
        if _prune_read(op, body):
            out["results"][key]["resolved_from"] = key
        return out

    monkeypatch.setattr(loom, "post", parent_answers)
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert "memory.delete_version" not in loom.writes()


def test_only_an_export_that_read_every_row_is_marked_complete(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    assert _run(_bundle(tmp_path / "b", [_entry("a"), _entry("c")])) == 0
    assert _export(tmp_path / "all")["complete"] is True
    assert _export(tmp_path / "under", "--limit", "10")["complete"] is True
    assert "complete" not in _export(tmp_path / "part", "--limit", "1")
    # a limit equal to the row count read every row
    assert _export(tmp_path / "exact", "--limit", "2")["complete"] is True
    # deleted rows stay in such a bundle, so it never drives a prune
    assert "complete" not in _export(tmp_path / "tomb", "--include-tombstoned")
    # only the two left unmarked say they are not complete, and why
    out = capsys.readouterr().out
    assert out.count("not marked complete") == 2 and "stopped at --limit 1" in out
    assert "--include-tombstoned keeps deleted rows" in out


def test_a_complete_export_carries_rows_the_source_marked_duplicate(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Left out, a key that turns duplicate after the first sync would be pruned from the copy.
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    assert _run(_bundle(tmp_path / "b", [_entry("a"), _entry("c")])) == 0
    loom.rows[("okf-sync", "-", "c")]["status"] = "duplicate"
    pointer = _export(tmp_path / "out")
    assert pointer["complete"] is True and pointer["concepts"] == 2


_LIST = ["memory_type", "source_trace", "tags", "confidence", "valid_at"]
_BULK = ["valid_to", "source_class", "content_sha256", "entities"]


@pytest.mark.parametrize(
    ("read", "field"),
    [("_LIVE_FIELDS", f) for f in _LIST] + [("_BULK_FIELDS", f) for f in _BULK],
    ids=lambda v: str(v),
)
def test_a_field_the_import_does_not_read_would_rewrite_every_row(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch, read: str, field: str
) -> None:
    # The fake returns only the fields asked for, so the reads must name each one compared.
    entry = _entry("a", valid_to="2026-12-01T00:00:00", source_class="derived")
    root = _bundle(tmp_path / "b", [entry])
    assert _run(root) == 0
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == []
    monkeypatch.setattr(cli_okf, read, [f for f in getattr(cli_okf, read) if f != field])
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == ["memory.set"]


def test_a_concept_with_a_source_is_written_on_every_run(tmp_path: Path, loom: _FakeLoom):
    root = _bundle(tmp_path / "b", [_entry("a", source_resource_id="doc://runbook")])
    assert _run(root) == 0
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == ["memory.set"]


def _failing(loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch, failing_op: str) -> None:
    serve = loom.post

    async def post(op: str, body: dict[str, Any]) -> dict[str, Any]:
        if op == failing_op:
            loom.calls.append((op, body))
            raise RuntimeError(f"{op} → 503")
        return await serve(op, body)

    monkeypatch.setattr(loom, "post", post)


@pytest.mark.parametrize(("org", "target"), [("acme", "acme/dst"), (None, "namespace dst")])
def test_a_target_that_cannot_be_read_exits_1_before_any_write(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    org: str | None,
    target: str,
) -> None:
    _failing(loom, monkeypatch, "memory.list")
    assert _run(_bundle(tmp_path / "b", [_entry("a")]), org=org) == 1
    assert loom.writes() == []
    assert capsys.readouterr().err == f"cannot read {target}: memory.list → 503\n"


@pytest.mark.parametrize("failing_op", ["memory.set", "memory.link", "memory.delete_version"])
def test_a_failed_write_exits_1(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch, failing_op: str
) -> None:
    edge = {"from_key": "a", "to_key": "c", "relation": "supports", "author": "x"}
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    _failing(loom, monkeypatch, failing_op)
    root = _bundle(tmp_path / "2" / "b", [_entry("a", value="new"), _entry("c")], edges=[edge])
    assert _run(root, "--prune") == 1


def test_a_failed_evidence_batch_exits_1_and_stays_out_of_the_row_count(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    async def evidence_fails(*_a: Any) -> dict[str, int]:
        keys = ("chunks_written", "links_written", "digests_written", "skipped", "edited")
        return dict.fromkeys(keys, 0) | {"failed": 64}

    monkeypatch.setattr(cli_okf, "_walk_evidence", lambda _root: ([object()], []))
    monkeypatch.setattr(cli_okf, "_import_evidence", evidence_fails)
    assert _run(_bundle(tmp_path / "b", [_entry("a")])) == 1
    out = capsys.readouterr().out
    assert "64 FAILED" in out
    assert "1 written, 0 unchanged, 0 failed" in out


def test_a_key_renamed_in_the_source_is_written_under_its_new_name(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    serve = loom.post

    async def merges_into_a_live_copy(op: str, body: dict[str, Any]) -> dict[str, Any]:
        # memory.set folds a value another live key already holds into that key's row.
        if op == "memory.set" and any(
            r["memory_key"] != body["memory_key"] and r.get("value") == body["value"]
            for r in loom.rows.values()
        ):
            loom.calls.append((op, body))
            return {"status": "", "conflict_verdict": "merge"}
        return await serve(op, body)

    assert _run(_bundle(tmp_path / "1" / "b", [_entry("x", value="same fact")])) == 0
    monkeypatch.setattr(loom, "post", merges_into_a_live_copy)
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("y", value="same fact")]), "--prune") == 0
    assert [k for (_a, _s, k) in loom.rows] == ["y"]


def test_conflicts_found_inline_and_by_the_judge_are_counted(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    serve = loom.post
    verdicts = {"a": "conflict", "c": "pending"}

    async def judged(op: str, body: dict[str, Any]) -> dict[str, Any]:
        out = await serve(op, body)
        if op == "memory.set":
            out["conflict_verdict"] = verdicts.get(body["memory_key"], "clear")
        return out

    monkeypatch.setattr(loom, "post", judged)
    assert _run(_bundle(tmp_path / "b", [_entry("a"), _entry("c"), _entry("d")])) == 0
    out = capsys.readouterr().out
    assert "3 written" in out
    assert "1 flagged conflicted, 1 awaiting a conflict verdict" in out


def test_a_row_past_its_expiry_is_written_again_and_never_pruned(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_okf, "_now", lambda: _CLOCK)
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    for key in ("a", "gone"):
        loom.rows[("okf-sync", "-", key)]["expires_at"] = "2026-09-01T11:59:59"  # a second ago
    loom.calls.clear()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert loom.writes() == ["memory.set"]


def test_a_row_with_an_expiry_still_ahead_is_left_alone(
    tmp_path: Path, loom: _FakeLoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_okf, "_now", lambda: _CLOCK)
    root = _bundle(tmp_path / "b", [_entry("a")])
    assert _run(root) == 0
    loom.rows[("okf-sync", "-", "a")]["expires_at"] = "2026-09-01T12:00:01"  # a second ahead
    loom.calls.clear()
    assert _run(root) == 0
    assert loom.writes() == []


def test_tags_that_are_not_a_list_refuse_the_import_and_force_import_drops_them(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _bundle(tmp_path / "b", [_entry("a")])
    concept = root / "semantic" / "a.md"
    concept.write_text(concept.read_text().replace("tags:\n- lesson", "tags: 5"))
    assert _run(root) == 2
    assert loom.calls == []
    assert "`tags` is not a list" in capsys.readouterr().err

    assert _run(root, "--force-import") == 0  # read with no tags, not a traceback
    (written,) = [b for op, b in loom.calls if op == "memory.set"]
    assert all(t.startswith(("okf:", "origin:")) for t in written["tags"])  # the import's own


def test_prune_keeps_a_copy_someone_locked(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    loom.rows[("okf-sync", "-", "gone")]["lock_mode"] = "no_delete"
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert "memory.delete_version" not in loom.writes()
    assert "0 pruned (1 kept" in capsys.readouterr().out


def test_a_failed_verify_exits_1(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    entry = _entry("a", verification="human", verified_by="human:alice@example.com")
    post = loom.post

    async def verify_refused(op: str, body: dict[str, Any]) -> dict[str, Any]:
        if op == "memory.verify":
            raise RuntimeError("memory.verify → HTTP 503")
        return await post(op, body)

    monkeypatch.setattr(loom, "post", verify_refused)
    assert _run(_bundle(tmp_path / "b", [entry]), "--verify") == 1
    assert "1 failed to re-attest" in capsys.readouterr().out


def test_a_copy_gone_before_the_delete_counts_as_kept(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    post = loom.post

    async def gone_before_the_delete(op: str, body: dict[str, Any]) -> dict[str, Any]:
        if op == "memory.delete_version":
            loom.rows.pop(("okf-sync", "-", "gone"))
        return await post(op, body)

    monkeypatch.setattr(loom, "post", gone_before_the_delete)
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert "0 pruned (1 kept" in capsys.readouterr().out


def test_an_export_says_when_a_row_was_deleted_before_its_full_read(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    assert _run(_bundle(tmp_path / "b", [_entry("a"), _entry("c")])) == 0
    post = loom.post

    async def deleted_before_the_full_read(op: str, body: dict[str, Any]) -> dict[str, Any]:
        out = await post(op, body)
        if op == "memory.bulk_get":
            out["results"].pop("c", None)
        return out

    monkeypatch.setattr(loom, "post", deleted_before_the_full_read)
    capsys.readouterr()
    pointer = _export(tmp_path / "out")
    assert "complete" not in pointer and pointer["concepts"] == 1
    assert "not marked complete: a listed row was deleted before its full read" in (
        capsys.readouterr().out
    )


def test_the_prune_skip_notice_names_every_reason_a_bundle_is_unmarked() -> None:
    for reason in ("--limit", "--include-tombstoned", "read every row", "older release"):
        assert reason in cli_okf._PRUNE_SKIPPED


def test_prune_keeps_a_row_its_writer_rewrote_without_the_import_trace(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The same token writes the key again as an ordinary row after the import listed it:
    # prune's own read sees the new trace and keeps the row.
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")])) == 0
    post = loom.post

    async def rewritten_before_the_read(op: str, body: dict[str, Any]) -> dict[str, Any]:
        if _prune_read(op, body) and body["memory_keys"] == ["gone"]:
            loom.put("okf-sync", "gone", source_trace="", tags=[], actor=_ACTOR)
        return await post(op, body)

    monkeypatch.setattr(loom, "post", rewritten_before_the_read)
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert ("okf-sync", "-", "gone") in loom.rows
    assert "memory.delete_version" not in loom.writes()
    assert "0 pruned (1 kept" in capsys.readouterr().out


def test_a_namespace_whose_last_exportable_row_turned_high_is_not_pruned(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    # The export holds the high row home and writes no concepts; prune refuses an empty
    # bundle, so the earlier public copy stays until it is deleted by hand.
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a")])) == 0
    files, _orphans, held = cli_okf._plan_export(
        [_entry("a", sensitivity="high")],
        [],
        [],
        [],
        namespace="src",
        title=None,
        include_high=False,
        complete=True,
    )
    assert held == 1
    cli_okf._write_bundle(tmp_path / "2" / "b", files)
    capsys.readouterr()
    assert _run(tmp_path / "2" / "b", "--prune") == 2
    assert "the bundle has no concepts" in capsys.readouterr().err
    assert ("okf-sync", "-", "a") in loom.rows


def test_an_import_ends_with_the_notes_of_its_answers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an import whose answers name a field the server did not apply and a part
    it could not read ends with its counts alone, counts a call twice or not at all (each
    answer the server gave is one call), or when the notes change standard output or the
    exit code."""
    edge = {"from_key": "a", "to_key": "b", "relation": "supports", "author": "x"}
    root = _bundle(tmp_path / "b", [_entry("a"), _entry("b")], edges=[edge])
    printed = []
    for keys in ({}, NOTED):
        answered = okf_client_over(monkeypatch, _FakeLoom(), keys)
        assert _run(root, "--server-url", "http://loom") == 0
        printed.append(capsys.readouterr())
    assert printed[0].err == "" and printed[1].out == printed[0].out
    assert len(answered) >= 2 and printed[1].err == run_notes_of(answered)


# ---- --prune and the links that left the bundle -----------------------------------

_MARK = okf.IMPORT_LINK_MARK
_AB = {"from_key": "a", "to_key": "b", "relation": "supports", "author": "x"}
_AC = {"from_key": "a", "to_key": "c", "relation": "supports", "author": "x"}


def _retracted(loom: _FakeLoom) -> list[tuple[str, str, str]]:
    """The edges the import sent a tombstone for."""
    return [
        (body["from_key"], body["to_key"], body["relation"])
        for op, body in loom.calls
        if op == "memory.link" and body.get("tombstone")
    ]


def _abc() -> list[dict[str, Any]]:
    return [_entry("a"), _entry("b"), _entry("c")]


def test_prune_retracts_only_its_own_row_of_a_link_that_left_the_bundle(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a link the import wrote stays live after it left a complete bundle, or
    when the prune retracts a link still in the bundle, one someone made by hand, one
    between keys this import did not write, or another author's row of the edge; or when
    a second run of the same bundle sends a tombstone again."""
    assert _run(_bundle(tmp_path / "1" / "b", _abc(), edges=[_AB, _AC])) == 0
    # Another author links the same edge, the import's token links two keys by hand, and
    # it holds a marked link between keys this import never wrote (another bundle's).
    loom.link("a", "b", "supports", author="bo", why="bo checked it")
    loom.link("b", "c", "refines", author=loom.author, why="made by hand")
    loom.link("x", "y", "supports", author=loom.author, why=f"{_MARK}semantic/x.md")
    kept = dict(loom.link_rows)
    loom.calls.clear()
    capsys.readouterr()

    root = _bundle(tmp_path / "2" / "b", _abc(), edges=[_AC])
    assert _run(root, "--prune") == 0

    assert _retracted(loom) == [("a", "b", "supports")]
    assert loom.writes() == ["memory.link"]
    del kept[("a", "b", "supports", loom.author)]
    assert loom.link_rows == kept
    # The edge is still served: the other author's row holds it.
    assert {"from_key": "a", "to_key": "b", "relation": "supports"} in loom.edges
    out = capsys.readouterr().out
    assert "1 typed edges retracted (1 kept: an end is not a row this import wrote)" in out

    loom.calls.clear()
    assert _run(root, "--prune") == 0
    assert loom.writes() == []
    assert "0 typed edges retracted (1 kept" in capsys.readouterr().out


def test_a_link_whose_end_row_this_run_pruned_is_retracted(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the link of a row this run deletes outlives it: the row is no longer
    live when the links are selected, yet it is a row this import wrote."""
    gone = {"from_key": "a", "to_key": "gone", "relation": "supports", "author": "x"}
    assert _run(_bundle(tmp_path / "1" / "b", [_entry("a"), _entry("gone")], edges=[gone])) == 0
    loom.calls.clear()
    assert _run(_bundle(tmp_path / "2" / "b", [_entry("a")]), "--prune") == 0
    assert [b["memory_key"] for op, b in loom.calls if op == "memory.delete_version"] == ["gone"]
    assert _retracted(loom) == [("a", "gone", "supports")]
    assert loom.link_rows == {}
    assert "1 pruned, 1 typed edges retracted" in capsys.readouterr().out


def test_a_bundle_whose_links_are_not_marked_complete_retracts_none_and_says_so(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a bundle that does not say it holds every typed link (an export with
    --no-links, one an older release wrote) drives a retraction, or when the last line
    does not say why none was made. Its rows are still pruned."""
    entries = [*_abc(), _entry("gone")]
    assert _run(_bundle(tmp_path / "1" / "b", entries, edges=[_AB])) == 0
    loom.calls.clear()
    capsys.readouterr()
    root = _bundle(tmp_path / "2" / "b", _abc(), links_complete=False)
    assert "links_complete" not in okf_lint.generation_pointer(okf_lint.read_bundle(root))
    assert _run(root, "--prune") == 0
    assert loom.writes() == ["memory.delete_version"]
    assert not any(body.get("own") for _, body in loom.calls)
    out = capsys.readouterr().out
    assert "1 pruned, no typed edge retracted: the export does not mark its typed links" in out


def test_prune_with_no_links_retracts_none(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when --no-links, which keeps the import off the target's links, still
    reads or retracts them under --prune."""
    assert _run(_bundle(tmp_path / "1" / "b", _abc(), edges=[_AB])) == 0
    loom.calls.clear()
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", _abc()), "--prune", "--no-links") == 0
    assert loom.writes() == []
    assert "memory.export_evidence" not in [op for op, _ in loom.calls]
    assert capsys.readouterr().out.rstrip().endswith("0 pruned")


def test_prune_dry_run_lists_the_link_it_would_retract_and_writes_nothing(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(_bundle(tmp_path / "1" / "b", _abc(), edges=[_AB])) == 0
    loom.calls.clear()
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", _abc()), "--prune", "--dry-run") == 0
    assert loom.writes() == []
    assert ("a", "b", "supports", loom.author) in loom.link_rows
    out = capsys.readouterr().out
    assert "  would retract a supports b\n" in out
    assert "1 typed edges would be retracted" in out


def test_two_bundles_under_two_agents_never_retract_each_others_links(
    tmp_path: Path, loom: _FakeLoom, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a bundle imported under one agent retracts the link another bundle's
    import wrote with the same token: both carry the same mark and the same author."""
    assert _run(_bundle(tmp_path / "a" / "kb", _abc(), edges=[_AB]), agent="sync-a") == 0
    loom.calls.clear()
    capsys.readouterr()
    root_b = _bundle(tmp_path / "b" / "kb", [_entry("from-b")])
    assert _run(root_b, "--prune", agent="sync-b") == 0
    assert _retracted(loom) == []
    assert ("a", "b", "supports", loom.author) in loom.link_rows
    out = capsys.readouterr().out
    assert "0 typed edges retracted (1 kept: an end is not a row this import wrote)" in out


def test_a_server_that_does_not_know_own_retracts_none_and_says_so(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an import takes the links of a server a release behind, which ignores
    `own` and lists every author's, as the caller's own: the link listed here left the
    bundle and carries the import's mark, so a list taken as its own would retract it.
    The run ends with the field the server did not apply."""
    fake = _FakeLoom()
    okf_client_over(monkeypatch, fake, {})
    served = ("--server-url", "http://loom")
    assert _run(_bundle(tmp_path / "1" / "b", _abc(), edges=[_AB]), *served) == 0
    fake.knows_own = False
    fake.calls.clear()
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", _abc()), "--prune", *served) == 0
    assert fake.writes() == []
    assert [body.get("own") for op, body in fake.calls if op == "memory.export_evidence"] == [True]
    printed = capsys.readouterr()
    assert "no typed edge retracted: the server does not list a caller's own links" in printed.out
    assert printed.err == in_calls("not applied by the server: own", 1)


def test_a_failed_retraction_exits_1_and_is_counted(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert _run(_bundle(tmp_path / "1" / "b", _abc(), edges=[_AB])) == 0
    _failing(loom, monkeypatch, "memory.link")
    capsys.readouterr()
    assert _run(_bundle(tmp_path / "2" / "b", _abc()), "--prune") == 1
    printed = capsys.readouterr()
    assert "0 typed edges retracted (1 failed)" in printed.out
    assert "✗ retract a supports b: memory.link → 503" in printed.err
    assert ("a", "b", "supports", loom.author) in loom.link_rows


def test_an_export_marks_its_links_complete_only_when_it_read_every_one(
    tmp_path: Path,
    loom: _FakeLoom,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when an export that left typed links out, or could not tell it read them
    all, writes `loom.links_complete`: an import would then retract the links it missed.
    A bundle without it still says its rows are complete, and the export says why."""
    monkeypatch.setattr(cli_okf, "_server_build", lambda _url: "")
    assert _run(_bundle(tmp_path / "b", [_entry("a"), _entry("c")], edges=[_AC])) == 0
    capsys.readouterr()
    whole = _export(tmp_path / "whole", links=True)
    assert (whole["complete"], whole["links_complete"]) == (True, True)
    assert "not marked complete" not in capsys.readouterr().out

    unlinked = _export(tmp_path / "unlinked")  # --no-links
    assert unlinked["complete"] is True and "links_complete" not in unlinked
    assert "not marked complete" not in capsys.readouterr().out

    loom.edge_page = {"degraded": ["cursor_reset"]}
    partly = _export(tmp_path / "partly", links=True)
    assert partly["complete"] is True and "links_complete" not in partly
    assert "typed links not marked complete: the server answered a page" in capsys.readouterr().out

    loom.edge_page = {"has_more": True}  # more to read, and no cursor to read it with
    cut = _export(tmp_path / "cut", links=True)
    assert cut["complete"] is True and "links_complete" not in cut
    assert "ended before its last page; an import with --prune" in capsys.readouterr().out

    loom.edge_page = {}
    capped = _export(tmp_path / "capped", "--limit", "1", links=True)
    assert "complete" not in capped and "links_complete" not in capped
