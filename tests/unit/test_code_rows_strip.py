"""A person erasure takes the text out of the code plane's rows the person's code-host logins
authored, on clickhouse-local against the production table definitions: each row's new
version keeps its number, files and merge commit and loses its text, the versions that
held the text are gone, another author's rows keep theirs, and a read-back row of the
person's change (which has no author column) loses its title, body and claimed blocks while
keeping its key and files. The residue count is 0 after the strip, and 1 when one read-back
row holds a claimed block again. Skips without the `clickhouse` binary."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from server.erasure.store import speaker_code_rows as rows
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")

NS = "code-app"
SHA = "b" * 40


def _history(number: int, author: str, version: int = 1) -> str:
    return (
        "INSERT INTO loom.code_pr_history (org, namespace, pr_number, title, body_excerpt, author, "
        "files, merge_commit_sha, merged_at, lexemes, version) VALUES ('acme', "
        f"'{NS}', {number}, 'Ship the export', 'It moves the export to Friday', '{author}', "
        f"['src/export.py'], '{SHA}', '2026-11-02 10:00:00', 'ship export friday', {version})"
    )


def _review(number: int, author: str) -> str:
    return (
        "INSERT INTO loom.code_pr_reviews (org, namespace, pr_number, comment_id, path, author, "
        f"body, comment_created_at, version) VALUES ('acme', '{NS}', {number}, {number * 10}, "
        f"'src/export.py', '{author}', 'Please rename this', '2026-11-02 09:00:00', 1)"
    )


def _item(number: int, author: str) -> str:
    return (
        "INSERT INTO loom.code_gh_items (org, namespace, number, is_pr, author, title, opened_at, "
        f"updated_at, files, version) VALUES ('acme', '{NS}', {number}, true, '{author}', "
        "'Ship the export', '2026-11-01 08:00:00', '2026-11-02 10:00:00', ['src/export.py'], 1)"
    )


def _read_back(number: int, claims: list[str], version: int = 1) -> str:
    return (
        "INSERT INTO loom.code_pr_decision_reads (org, namespace, pr_number, body_sha256, "
        "requeue, repo_id, title, body, block_claims, files, merged_at, queued_at, version) "
        f"VALUES ('acme', '{NS}', {number}, '{'a' * 64}', 0, 'r1', 'Ship the export', "
        f"'We decided to ship on Friday', {claims!r}, ['src/export.py'], "
        f"'2026-11-02 10:00:00', '2026-11-02 10:00:00', {version})"
    )


def _ch(tmp_path: Path) -> KeptCH:
    tables = ("code_pr_history", "code_pr_reviews", "code_gh_items", "code_pr_decision_reads")
    return KeptCH(
        tmp_path,
        *(ddl(t) for t in tables),
        # Ana's change in two versions, its review comment, its item and its read-back row;
        # Ben's change with the same rows.
        _history(7, "Ana-R"),
        _history(7, "Ana-R", version=2),
        _review(7, "Ana-R"),
        _item(7, "Ana-R"),
        _read_back(7, ["## Decisions"]),
        _history(8, "ben"),
        _review(8, "ben"),
        _item(8, "ben"),
        _read_back(8, ["## Decisions"]),
    )


async def _all(ch: KeptCH, table: str, *, final: bool = False) -> list[dict[str, Any]]:
    key = "number" if table == "loom.code_gh_items" else "pr_number"
    return await ch.query_all(
        f"SELECT * FROM {table} {'FINAL' if final else ''} ORDER BY {key}, version"
    )


async def test_the_persons_rows_lose_their_text_and_keep_their_shape(tmp_path: Path) -> None:
    ch = _ch(tmp_path)
    written = await rows.strip_text_rows("acme", NS, ["ana-r"], ch=ch)  # type: ignore[arg-type]
    assert written == 4
    history = await _all(ch, "loom.code_pr_history")
    # Ana's older versions that held the text are gone: one stripped row stays.
    [ana] = [r for r in history if r["pr_number"] == 7]
    assert (ana["title"], ana["body_excerpt"], ana["lexemes"]) == ("", "", "")
    assert (ana["author"], ana["files"], ana["merge_commit_sha"]) == (
        "Ana-R",
        ["src/export.py"],
        SHA,
    )
    [ben] = [r for r in history if r["pr_number"] == 8]
    assert ben["title"] == "Ship the export"
    reviews = {r["pr_number"]: r for r in await _all(ch, "loom.code_pr_reviews")}
    assert (reviews[7]["body"], reviews[7]["comment_id"]) == ("", 70)
    assert reviews[8]["body"] == "Please rename this"
    items = {r["number"]: r for r in await _all(ch, "loom.code_gh_items")}
    assert (items[7]["title"], items[7]["files"]) == ("", ["src/export.py"])
    assert items[8]["title"] == "Ship the export"


async def test_a_read_back_row_of_the_persons_change_loses_its_text(tmp_path: Path) -> None:
    """The read-back table names no author: its rows are those of the changes the logins
    authored, by number."""
    ch = _ch(tmp_path)
    await rows.strip_text_rows("acme", NS, ["ana-r"], ch=ch)  # type: ignore[arg-type]
    reads = {r["pr_number"]: r for r in await _all(ch, "loom.code_pr_decision_reads")}
    mine = reads[7]
    assert (mine["title"], mine["body"], mine["block_claims"]) == ("", "", [])
    assert (mine["body_sha256"], mine["requeue"], mine["files"]) == ("a" * 64, 0, ["src/export.py"])
    other = reads[8]
    assert (other["title"], other["block_claims"]) == ("Ship the export", ["## Decisions"])


async def test_the_residue_is_none_after_the_strip_and_one_for_a_claim_back(
    tmp_path: Path,
) -> None:
    ch = _ch(tmp_path)
    before = await rows.count_code_rows("acme", [NS], ["ana-r"], ch=ch)  # type: ignore[arg-type]
    assert before == {
        "loom.code_gh_items": 1,
        "loom.code_pr_decision_reads": 1,
        "loom.code_pr_history": 2,
        "loom.code_pr_reviews": 1,
    }
    await rows.strip_text_rows("acme", NS, ["ana-r"], ch=ch)  # type: ignore[arg-type]
    after = await rows.count_code_rows("acme", [NS], ["ana-r"], ch=ch)  # type: ignore[arg-type]
    assert set(after.values()) == {0}
    # Run again, the strip finds nothing left.
    assert await rows.strip_text_rows("acme", NS, ["ana-r"], ch=ch) == 0  # type: ignore[arg-type]
    await ch.execute(
        "INSERT INTO loom.code_pr_decision_reads (org, namespace, pr_number, body_sha256, "
        "requeue, repo_id, block_claims, merged_at, queued_at, version) VALUES ('acme', "
        f"'{NS}', 7, '{'a' * 64}', 0, 'r1', ['## Decisions'], '2026-11-02 10:00:00', "
        "'2026-11-02 10:00:00', 99999999999999999)"
    )
    left = await rows.count_code_rows("acme", [NS], ["ana-r"], ch=ch)  # type: ignore[arg-type]
    assert left["loom.code_pr_decision_reads"] == 1


async def test_the_logins_are_found_again_from_their_hashes(tmp_path: Path) -> None:
    """A stored scope keeps the upstream ids as hashes: the rows' authors are hashed as the
    preview hashed the id, the login's case kept."""
    from server.erasure.domain.person_hash import hash_prefix, person_hash

    ch = _ch(tmp_path)
    found = await rows.logins_of(
        "acme",
        [NS],
        {person_hash("acme", "uid", "github:Ana-R")},
        prefix=f"{hash_prefix('acme', 'uid')}github:",
        ch=ch,  # type: ignore[arg-type]
    )
    assert found == ["ana-r"]
    none = await rows.logins_of(
        "acme",
        [NS],
        {person_hash("acme", "uid", "github:ana-r")},
        prefix=f"{hash_prefix('acme', 'uid')}github:",
        ch=ch,  # type: ignore[arg-type]
    )
    assert none == []
