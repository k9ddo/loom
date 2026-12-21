"""`catalog_section.refresh_index` over a recorded ClickHouse that keeps the index's rows
and a counting embedder: it embeds a line only when its text, model or emitted width
changed, reuses a vector of the same text, tombstones a card no longer listed and purges
old tombstones by key and time, writes nothing for a line it could not embed, and reads
nothing while the lease is held or the fleet is behind."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import pytest

from server.core import governance_journal, leases
from server.core.datetimes import utc_now
from server.embedding import embedder as embedder_mod
from server.knowledge.app import catalog, catalog_section
from server.knowledge.app.catalog import IndexLine
from server.knowledge.store import catalog as catalog_store
from server.settings import settings
from tests.unit.ch_fake import RecordingCH
from tests.unit.schema_ddl import column_names

ORG, NS = "acme", "support"
TABLE = "loom.knowledge_catalog_index"


@dataclass
class _IndexCH(RecordingCH):
    """The index table kept as every inserted version, newest last; a delete drops the
    versions it names."""

    stored: list[dict[str, Any]] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.on("length(embedding) AS dim", self._final)
        self.on("GROUP BY line_sha256", self._vectors)

    def _final(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        newest: dict[tuple[str, str], dict[str, Any]] = {}
        for r in self.stored:
            if (r["org"], r["namespace"]) == (params["org"], params["ns"]):
                newest[(r["card_type"], r["card_key"])] = r
        return [r | {"dim": len(r["embedding"])} for r in newest.values()]

    def _vectors(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        found: dict[str, list[float]] = {}
        for r in self.stored:
            if (
                r["model"] == params["model"]
                and r["line_sha256"] in params["shas"]
                and len(r["embedding"]) == params["dim"]
            ):
                found.setdefault(r["line_sha256"], r["embedding"])
        return [{"line_sha256": k, "vector": v} for k, v in found.items()]

    async def insert(self, table: str, rows: list[dict[str, Any]], *a: Any, **kw: Any) -> None:
        await super().insert(table, rows, *a, **kw)
        self.stored += [dict(r) for r in rows]

    async def execute(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> None:
        governance_journal.observe_statement(sql)  # as the client reports it
        await super().execute(sql, params, **kw)
        if sql.startswith(f"DELETE FROM {TABLE}") and params is not None:
            keys = {tuple(k) for k in params["keys"]}
            self.stored = [
                r
                for r in self.stored
                if not (
                    (r["card_type"], r["card_key"]) in keys and r["written_at"] < params["cutoff"]
                )
            ]

    def rows(self) -> list[dict[str, Any]]:
        return self.inserted(TABLE)


@dataclass
class _Embedder:
    model_name: str = "fake-model"
    emits: int = 3  # the width its vectors have, which the width probe reads
    calls: list[list[str]] = field(default_factory=list)
    probes: int = 0
    fails: bool = False

    async def embed(self, text: str) -> list[float]:
        self.probes += 1
        return [0.0] * self.emits

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(list(texts))
        if self.fails:
            raise RuntimeError("the embedding provider did not answer")
        return [[float(len(t)), 1.0, 0.0, 0.5][: self.emits] for t in texts]

    def embedded(self) -> list[str]:
        return [t for call in self.calls for t in call]


@dataclass
class _World:
    ch: _IndexCH
    embedder: _Embedder
    lines: list[IndexLine]
    held: set[str] = field(default_factory=set)
    fleet: bool = True
    reads: int = 0
    inactive: bool = False  # the namespace's directory row, as read under the lease
    directory_reads: int = 0


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World(_IndexCH().install(monkeypatch), _Embedder(), [_line("handbook"), _line("chat")])

    async def index_lines(org: str, namespace: str) -> list[IndexLine]:
        w.reads += 1
        return list(w.lines)

    async def inactive_namespaces(pairs: list[tuple[str, str]]) -> set[tuple[str, str]]:
        assert catalog_section.index_lease(ORG, NS) in w.held  # read under the lease
        w.directory_reads += 1
        return set(pairs) if w.inactive else set()

    async def fleet_at_cached(migration: int) -> bool:
        assert migration == catalog_store.INDEX_MIGRATION
        return w.fleet

    @asynccontextmanager
    async def cluster_lease(name: str, *, ttl_s: float, **_: Any) -> AsyncIterator[None]:
        if name in w.held:
            raise leases.LeaseBusy(name)
        w.held.add(name)
        try:
            yield
        finally:
            w.held.discard(name)

    monkeypatch.setattr(catalog, "index_lines", index_lines)
    monkeypatch.setattr(catalog_section.source_store, "inactive_namespaces", inactive_namespaces)
    monkeypatch.setattr(catalog_section.machines, "fleet_at_cached", fleet_at_cached)
    monkeypatch.setattr(catalog_section.leases, "cluster_lease", cluster_lease)
    monkeypatch.setattr(catalog_section, "get_embedder", lambda: w.embedder)
    # A process that did not probe at boot, as the workers child, with the configured
    # width the model emits until a case changes it.
    monkeypatch.setattr(embedder_mod, "get_embedder", lambda: w.embedder)
    monkeypatch.setattr(embedder_mod, "_probed_dim", None)
    monkeypatch.setattr(settings, "embedding_dim", 3)
    return w


def _line(name: str, said: str = "Pages the team reads.", **over: Any) -> IndexLine:
    fields: dict[str, Any] = {
        "card_type": "source",
        "card_key": name,
        "name": name,
        "line": f"{name} · gdrive · mode index — {said}",
        "source_id": f"id-{name}",
    }
    return IndexLine(**(fields | over))


async def _refresh() -> bool:
    return await catalog_section.refresh_index(ORG, NS)


def test_the_row_builder_holds_every_column_of_the_table() -> None:
    assert set(column_names("knowledge_catalog_index")) == {*catalog_store.INDEX_COLUMNS, "version"}
    row = catalog_store.index_row(ORG, NS, card_type="source", card_key="a", name="a", line="x")
    assert tuple(row) == catalog_store.INDEX_COLUMNS
    assert (row["agent"], row["user_id"], row["session_id"]) == ("-", "-", "-")


async def test_the_first_refresh_embeds_every_line_and_the_next_one_nothing(
    world: _World,
) -> None:
    world.lines = [_line(f"src-{i}") for i in range(catalog_section.INDEX_EMBED_BATCH + 6)]
    assert await _refresh()
    assert [len(c) for c in world.embedder.calls] == [catalog_section.INDEX_EMBED_BATCH, 6]
    rows = world.ch.rows()
    assert len(rows) == len(world.lines) and all(r["model"] == "fake-model" for r in rows)
    assert all(len(r["embedding"]) == 3 and r["line_sha256"] for r in rows)
    world.ch.calls.clear()
    world.embedder.calls.clear()
    assert await _refresh()
    assert world.embedder.calls == [] and world.ch.rows() == []


async def test_a_changed_description_embeds_its_one_line(world: _World) -> None:
    await _refresh()
    world.embedder.calls.clear()
    world.ch.calls.clear()
    world.lines = [_line("handbook", "Policies and how-to pages."), _line("chat")]
    await _refresh()
    assert world.embedder.embedded() == [world.lines[0].line]
    assert [r["card_key"] for r in world.ch.rows()] == ["handbook"]


async def test_a_line_whose_text_is_stored_reuses_its_vector(world: _World) -> None:
    await _refresh()
    world.embedder.calls.clear()
    twin = _line("copy", card_key="copy", line=world.lines[0].line)
    world.lines = [*world.lines, twin]
    await _refresh()
    assert world.embedder.calls == []
    [written] = [r for r in world.ch.rows() if r["card_key"] == "copy"]
    [first] = [r for r in world.ch.rows() if r["card_key"] == "handbook"]
    assert written["embedding"] == first["embedding"]


async def test_a_card_no_longer_listed_gets_a_tombstone(world: _World) -> None:
    await _refresh()
    world.ch.calls.clear()
    world.lines = [_line("handbook")]
    await _refresh()
    [tombstone] = world.ch.rows()
    assert (tombstone["card_key"], tombstone["removed"]) == ("chat", True)
    assert (tombstone["line"], tombstone["embedding"], tombstone["name"]) == ("", [], "")
    world.ch.calls.clear()
    await _refresh()
    assert world.ch.rows() == []  # a tombstone is written once


async def test_another_model_embeds_every_line_again(world: _World) -> None:
    await _refresh()
    world.embedder.calls.clear()
    world.embedder.model_name = "other-model"
    await _refresh()
    assert sorted(world.embedder.embedded()) == sorted(line.line for line in world.lines)


async def test_a_model_emitting_another_width_than_configured_embeds_once(
    world: _World,
) -> None:
    """Fails when a refresh in a process that did not probe at boot compares the
    stored width with the configured one rather than the width the model emits: every
    refresh would embed every line again."""
    world.embedder.emits = 4
    await _refresh()
    assert all(len(r["embedding"]) == 4 for r in world.ch.rows())
    world.embedder.calls.clear()
    world.ch.calls.clear()
    await _refresh()
    assert world.embedder.calls == [] and world.ch.rows() == []
    world.lines = [*world.lines, _line("copy", card_key="copy", line=world.lines[0].line)]
    await _refresh()
    assert world.embedder.calls == [] and world.embedder.probes == 1  # probed once
    [reused] = world.ch.rows()
    assert (reused["card_key"], len(reused["embedding"])) == ("copy", 4)


async def test_a_new_emitted_width_embeds_every_line_again(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _refresh()
    world.embedder.calls.clear()
    world.embedder.emits = 2
    monkeypatch.setattr(embedder_mod, "_probed_dim", None)  # a process started since
    await _refresh()
    assert sorted(world.embedder.embedded()) == sorted(line.line for line in world.lines)


async def test_past_the_namespace_bound_only_the_first_lines_are_indexed(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(catalog_section, "INDEX_LINES_MAX", 2)
    world.lines = [_line("chat"), _line("handbook"), _line("chat/a", card_type="item")]
    await _refresh()
    assert sorted(r["card_key"] for r in world.ch.rows()) == ["chat", "handbook"]


async def test_a_failed_embed_writes_nothing(world: _World) -> None:
    world.embedder.fails = True
    with pytest.raises(RuntimeError):
        await _refresh()
    assert world.ch.rows() == []


async def test_a_held_lease_returns_with_nothing_read(world: _World) -> None:
    world.held.add(catalog_section.index_lease(ORG, NS))
    assert not await _refresh()
    assert world.reads == 0 and world.ch.calls == []


async def test_nothing_is_read_until_the_fleet_runs_the_migration(world: _World) -> None:
    world.fleet = False
    assert not await _refresh()
    assert world.reads == 0 and world.ch.calls == []


async def test_a_refresh_past_its_stop_embeds_nothing_and_the_next_goes_on(
    world: _World,
) -> None:
    assert await catalog_section.refresh_index(ORG, NS, stop_at=0.0)
    assert world.embedder.calls == [] and world.ch.rows() == []
    await _refresh()
    assert len(world.ch.rows()) == len(world.lines)


def _tombstone(key: str, days: float) -> dict[str, Any]:
    row = catalog_store.index_row(ORG, NS, card_type="source", card_key=key, name="", removed=True)
    return dict(row) | {"written_at": utc_now() - timedelta(days=days)}


async def test_an_old_tombstone_is_purged_by_its_key_and_the_cutoff(
    world: _World, strict_guard: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a tombstone past TOMBSTONE_KEEP_DAYS stays, a younger one goes, a key
    listed again is named, the statement holds a value that is not a parameter, or the
    purge runs outside its removal path, which the governance guard counts as a bypass."""
    monkeypatch.setattr(governance_journal, "_census", frozenset({TABLE}))
    world.ch.stored = [_tombstone("old", 31), _tombstone("young", 29), _tombstone("chat", 31)]
    await _refresh()
    [purge] = world.ch.statements("DELETE FROM")
    assert purge.params["keys"] == [("source", "old")]
    cutoff = purge.params["cutoff"]
    keep = timedelta(days=catalog_section.TOMBSTONE_KEEP_DAYS)
    assert abs((utc_now() - keep) - cutoff) < timedelta(minutes=1)
    assert purge.sql == (
        f"DELETE FROM {TABLE} WHERE org = {{org:String}} AND namespace = {{ns:String}}"
        " AND (card_type, card_key) IN {keys:Array(Tuple(String, String))}"
        " AND written_at < {cutoff:DateTime64(3, 'UTC')}"
    )
    left = {(r["card_key"], r["removed"]) for r in world.ch.stored}
    assert ("old", True) not in left and ("young", True) in left
    assert ("chat", False) in left  # listed again: a line, never purged


async def test_the_lines_read_and_written_are_the_namespaces_own(world: _World) -> None:
    await _refresh()
    [read] = world.ch.statements("length(embedding) AS dim")
    assert "FINAL" in read.sql and read.params["org"] == ORG and read.params["ns"] == NS
    assert {(r["org"], r["namespace"]) for r in world.ch.rows()} == {(ORG, NS)}


async def test_a_retired_namespace_gets_only_tombstones_and_its_old_ones_are_purged(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the refresh of an inactive namespace reads its cards, calls the embedder,
    leaves one of its lines live, or keeps a tombstone past TOMBSTONE_KEEP_DAYS: the lines
    a build without the index left after erasing it would stay for good."""
    await _refresh()
    world.ch.stored.append(_tombstone("old", 31))
    world.ch.calls.clear()
    world.embedder.calls.clear()
    world.embedder.probes, world.reads, world.inactive = 0, 0, True
    monkeypatch.setattr(embedder_mod, "_probed_dim", None)  # a process that has not probed
    assert await catalog_section.refresh_index(ORG, NS, retired=True)
    assert world.reads == 0 and world.embedder.calls == [] and world.embedder.probes == 0
    assert sorted((r["card_key"], r["removed"]) for r in world.ch.rows()) == [
        ("chat", True),
        ("handbook", True),
    ]
    [purge] = world.ch.statements("DELETE FROM")
    assert purge.params["keys"] == [("source", "old")]
    world.ch.calls.clear()
    assert await catalog_section.refresh_index(ORG, NS, retired=True)
    assert world.ch.rows() == []  # each tombstone is written once


async def test_a_namespace_active_again_under_the_lease_is_refreshed_as_active(
    world: _World,
) -> None:
    """Fails when a refresh asked for as retired trusts the pass's earlier read of the
    directory row: a namespace restored since would have its new lines tombstoned until the
    next pass."""
    await _refresh()
    world.ch.calls.clear()
    world.reads = 0
    world.lines = [*world.lines, _line("wiki")]
    assert await catalog_section.refresh_index(ORG, NS, retired=True)
    assert world.directory_reads == 1 and world.reads == 1
    assert [(r["card_key"], r["removed"]) for r in world.ch.rows()] == [("wiki", False)]
