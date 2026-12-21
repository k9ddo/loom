"""The spend line of a catalogue card: who reads which ledger rows, a failed read noted
and left null, and the two statements, every value bound and the key's prefix filtered."""

from __future__ import annotations

import asyncio
import re
from typing import Any

import pytest

from server.knowledge.api.models_catalog import CostView
from server.knowledge.app import catalog_costs
from server.knowledge.domain.catalog_card import COST_WINDOW_DAYS, Viewer
from server.knowledge.domain.sources import MIRRORED_ACCESS, KnowledgeSource
from server.knowledge.store import catalog as catalog_store
from server.observability import degradations

ORG, NS = "acme", "support"
SHARED = KnowledgeSource(org=ORG, namespace=NS, name="chat", kind="slack", source_id="s-chat")
PRIVATE = KnowledgeSource(
    org=ORG, namespace=NS, name="dm", kind="slack", source_id="s-dm", access=MIRRORED_ACCESS
)
VIEWER = Viewer(namespace_admin=False, platform_admin=False)
ADMIN = Viewer(namespace_admin=True, platform_admin=False)
PLATFORM = Viewer(namespace_admin=False, platform_admin=True)


class _Ledger:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.reads: list[tuple[str, list[str]]] = []
        self.fails = False
        monkeypatch.setattr(catalog_store, "source_costs", self._home)
        monkeypatch.setattr(catalog_store, "mirror_costs_of", self._mirror)

    async def _home(self, org: str, namespace: str, ids: Any) -> Any:
        self.reads.append(("home", list(ids)))
        if self.fails:
            raise RuntimeError("the ledger did not answer")
        return {"s-chat": (0.3, 0.05)}

    async def _mirror(self, org: str, ids: Any) -> Any:
        if ids:
            self.reads.append(("mirror", list(ids)))
        return {"s-dm": (0.2, 0.1)} if ids else {}


def _views(viewer: Viewer) -> dict[str, CostView] | None:
    return asyncio.run(
        catalog_costs.cost_views(viewer, ORG, NS, [SHARED, PRIVATE], op="knowledge.catalog")
    )


# Fails when a viewer reads the ledger or is shown a figure.
def test_a_viewer_reads_no_ledger(monkeypatch: pytest.MonkeyPatch) -> None:
    ledger = _Ledger(monkeypatch)
    assert _views(VIEWER) == {} and ledger.reads == []


# Fails when a namespace admin reads a mirror's rows, or a platform admin does not.
def test_a_namespace_admin_reads_the_namespaces_rows_a_platform_admin_the_mirrors_too(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ledger = _Ledger(monkeypatch)
    assert _views(ADMIN) == {
        "s-chat": CostView(embedding_usd=0.3, extraction_usd=0.05, includes_mirrors=True),
        "s-dm": CostView(embedding_usd=0.0, extraction_usd=0.0, includes_mirrors=False),
    }
    assert ledger.reads == [("home", ["s-chat", "s-dm"])]
    ledger.reads.clear()
    views = _views(PLATFORM)
    assert views is not None
    assert views["s-dm"] == CostView(embedding_usd=0.2, extraction_usd=0.1, includes_mirrors=True)
    assert ledger.reads == [("home", ["s-chat", "s-dm"]), ("mirror", ["s-dm"])]


# Fails when a failed read raises, shows a figure, or is not noted.
def test_a_failed_read_is_noted_and_reads_null(monkeypatch: pytest.MonkeyPatch) -> None:
    ledger = _Ledger(monkeypatch)
    ledger.fails = True
    degradations.begin()
    assert _views(ADMIN) is None
    assert degradations.current() == ["knowledge.catalog: cost_unread (RuntimeError)"]


class _Recorder:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, *, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.sent.append((sql, params))
        return [{"source_id": "s-chat", "embedding_usd": 0.3, "extraction_usd": 0.05}]


# Fails when a statement formats a value into its text, leaves a placeholder unbound, or
# stops filtering on the ledger key's prefix and the window.
def test_the_statements_bind_every_value_and_filter_the_keys_prefix() -> None:
    recorder = _Recorder()
    assert asyncio.run(
        catalog_store.source_costs(ORG, NS, ["s-dm", "s-chat"], ch=recorder)  # type: ignore[arg-type]
    ) == {"s-chat": (0.3, 0.05)}
    asyncio.run(catalog_store.mirror_costs_of(ORG, ["s-dm"], ch=recorder))  # type: ignore[arg-type]
    assert asyncio.run(catalog_store.mirror_costs_of(ORG, [], ch=recorder)) == {}  # type: ignore[arg-type]
    (home, home_params), (mirror, mirror_params) = recorder.sent
    assert "FROM loom.agent_events WHERE org = {org:String} AND namespace = {ns:String}" in home
    assert "FROM loom.agent_events_private WHERE org = {org:String} AND ts >=" in mirror
    assert home_params["ids"] == ["s-chat", "s-dm"] and mirror_params["ids"] == ["s-dm"]
    for sql, params in recorder.sent:
        assert params["days"] == COST_WINDOW_DAYS and params["n"] == len(params["ids"])
        assert set(re.findall(r"\{(\w+):", sql)) == set(params)
        for value in (ORG, NS, "s-chat", "s-dm"):
            assert value not in sql
