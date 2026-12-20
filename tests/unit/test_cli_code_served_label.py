"""`loom code vector-twin` and `loom code reembed --embedding-model <spec>` send no embedding
call to the served model, so they read its label without building its embedder: both run
where building it refuses for a missing key."""

from __future__ import annotations

import argparse
import asyncio
import json
from types import SimpleNamespace
from typing import Any

import pytest

from server.cli import code_maintenance
from server.code.app.index import reembed_model
from server.code.store.index import prefix_twin
from server.embedding import embedder
from server.settings import settings

_SERVED = "text-embedding-3-large"


@pytest.fixture(autouse=True)
def _served_without_its_key(monkeypatch: pytest.MonkeyPatch):
    def refused() -> Any:
        raise embedder.EmbedderKeyMissing(_SERVED, "openai", "no key")

    async def _noop(*_a: object, **_k: object) -> None:
        return None

    monkeypatch.setattr(settings, "embedding_model", _SERVED)
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(embedder, "get_embedder", refused)
    monkeypatch.setattr(code_maintenance, "connect_code_plane", _noop)
    monkeypatch.setattr(code_maintenance, "_compact_after_bulk", _noop)
    monkeypatch.setattr("server.core.ch.get_client", lambda: None)
    yield
    embedder.reset()


def test_vector_twin_finds_the_served_model_s_twin_from_its_label(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no `--embedding-model`, the twin is the served label's: the fill copies rows
    and embeds none."""
    twin = f"prefix:256:{_SERVED}"
    tables = {twin: {"table": "loom.code_chunks_p256", "dim": 256}}
    monkeypatch.setattr(settings, "code_vector_tables", json.dumps(tables))
    filled: list[tuple[str, str, str]] = []

    async def fill_twin(_ch: Any, org: str, ns: str, label: str) -> int:
        filled.append((org, ns, label))
        return 3

    monkeypatch.setattr(prefix_twin, "fill_twin", fill_twin)
    args = argparse.Namespace(
        org="acme", namespace="code-x", embedding_model="", all_namespaces=False
    )
    assert asyncio.run(code_maintenance._vector_twin(args)) == 0
    assert filled == [("acme", "code-x", twin)]


def test_reembed_reads_the_rows_under_the_served_label_and_embeds_with_the_second_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no `--source-model`, the rows read are the served label's; only the model
    `--embedding-model` names embeds."""
    monkeypatch.setattr(settings, "code_search_vector_models", "fake-ngram-256")
    seen: dict[str, str] = {}

    async def reembed_namespace(
        _repo: Any, org: str, ns: str, *, source_model: str, embedder: Any, **_k: Any
    ) -> Any:
        seen.update(scope=f"{org}/{ns}", source=source_model, target=embedder.model_name)
        return SimpleNamespace(
            rows_written=0, rows_skipped=0, paths_seen=0, embed_seconds=0.0, insert_seconds=0.0
        )

    monkeypatch.setattr(reembed_model, "reembed_namespace", reembed_namespace)
    args = argparse.Namespace(
        org="acme",
        namespace="code-x",
        embedding_model="fake-ngram-256",
        source_model="",
        prefix="",
        batch=100,
    )
    assert asyncio.run(code_maintenance._reembed(args)) == 0
    assert seen == {"scope": "acme/code-x", "source": _SERVED, "target": "fake-ngram-256"}
