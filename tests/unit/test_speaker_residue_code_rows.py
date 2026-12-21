"""A person erasure counts the code plane's rows its code-host logins authored: one count
per code table that names an author, and no statement while the scope holds no login."""

from __future__ import annotations

from typing import Any

from server.erasure.store import census
from server.erasure.store.speaker_code_rows import CODE_ROWS, count_code_rows


class _Counts:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, int]:
        self.sent.append((sql, dict(params or {})))
        return {"n": len(self.sent)}


async def test_one_count_per_code_table_by_the_logins() -> None:
    ch = _Counts()
    got = await count_code_rows("acme", ["code"], ["p-login"], ch=ch)  # type: ignore[arg-type]
    assert got == {table: i for i, table in enumerate(CODE_ROWS, 1)}
    assert set(CODE_ROWS) == set(census.CODE_AUTHOR_TABLES)
    for sql, params in ch.sent:
        assert sql.startswith("SELECT count() AS n FROM loom.code_")
        assert "lowerUTF8(author) IN {logins:Array(String)}" in sql
        assert "FINAL" not in sql  # tombstoned rows are left too
        assert params == {"org": "acme", "ns": ["code"], "logins": ["p-login"]}
    # A decision read names no author: the change it read does.
    reads = CODE_ROWS["loom.code_pr_decision_reads"]
    assert (
        "(namespace, pr_number) IN (SELECT namespace, pr_number FROM loom.code_pr_history" in reads
    )


async def test_no_login_or_no_namespace_sends_no_statement() -> None:
    ch = _Counts()
    assert await count_code_rows("acme", ["code"], [], ch=ch) == {}  # type: ignore[arg-type]
    assert await count_code_rows("acme", [], ["p-login"], ch=ch) == {}  # type: ignore[arg-type]
    assert ch.sent == []


def test_every_code_table_is_counted_under_its_census_key() -> None:
    owned = {s.table: s.speaker_step for s in census._CENSUS if s.table in CODE_ROWS}
    assert owned == dict.fromkeys(CODE_ROWS, census.CODE_ROWS_STEP)
