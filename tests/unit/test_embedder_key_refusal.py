"""A server or workers process whose served embedder cannot embed refuses to start, once
the saved model configuration (and its keys) is loaded: a provider that needs a key the
process lacks, or the local embedder without `fastembed`. Nothing falls back to the fake
n-gram embedder."""

from __future__ import annotations

import asyncio
import importlib.util
import logging
from types import SimpleNamespace
from typing import Any

import pytest

from server import boot
from server.core.provider_keys import install_provider_keys
from server.embedding import embedder
from server.settings import settings
from tests.unit.lifespan_calls import lifespan_calls

_REAL_FIND_SPEC = importlib.util.find_spec


@pytest.fixture(autouse=True)
def _no_keys(monkeypatch: pytest.MonkeyPatch):
    for var in ("OPENAI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY", "LOOM_EMBEDDING_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    monkeypatch.setattr(settings, "embedding_provider", "")
    yield
    install_provider_keys({})
    embedder.reset()


def _fastembed(monkeypatch: pytest.MonkeyPatch, *, installed: bool) -> None:
    def find_spec(name: str, *args: Any) -> Any:
        if name == "fastembed":
            return SimpleNamespace(name=name) if installed else None
        return _REAL_FIND_SPEC(name, *args)

    monkeypatch.setattr(importlib.util, "find_spec", find_spec)


@pytest.mark.parametrize(
    ("model", "keys"),
    [
        ("text-embedding-3-large", "OPENAI_API_KEY"),
        ("gemini-embedding-001", "GEMINI_API_KEY or GOOGLE_API_KEY"),
    ],
)
def test_a_provider_without_its_key_refuses_and_logs_why(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, model: str, keys: str
) -> None:
    monkeypatch.setattr(settings, "embedding_model", model)
    with caplog.at_level(logging.ERROR, logger="server.boot"):
        with pytest.raises(embedder.EmbedderKeyMissing) as refused:
            boot.require_embedder()
    assert f"LOOM_EMBEDDING_MODEL={model} needs {keys}, which is not set" in refused.value.message
    # The reason heads the startup failure's traceback, with the keyless alternative.
    (record,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert keys in record.getMessage() and "LOOM_EMBEDDING_MODEL=local" in record.getMessage()


def test_an_environment_key_lets_it_start(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-not-real")
    boot.require_embedder()


def test_googles_key_alias_lets_gemini_start(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "embedding_model", "gemini-embedding-001")
    monkeypatch.setenv("GOOGLE_API_KEY", "test-not-real")
    boot.require_embedder()


def test_a_key_saved_in_models_and_keys_lets_it_start(monkeypatch: pytest.MonkeyPatch) -> None:
    """The check runs after load_active_configuration installs the saved keys."""
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    install_provider_keys({"openai": "saved-not-real"})
    boot.require_embedder()


def test_an_explicit_empty_saved_key_does_not_fall_back_to_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    monkeypatch.setenv("OPENAI_API_KEY", "environment-not-real")
    install_provider_keys({"openai": ""})
    with pytest.raises(embedder.EmbedderKeyMissing):
        boot.require_embedder()


def test_openai_behind_a_keyless_inference_gateway_starts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: True)
    boot.require_embedder()


def test_gemini_behind_a_keyless_gateway_still_needs_its_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Gemini calls go to Google, not the gateway: the workload token does not stand in."""
    monkeypatch.setattr(settings, "embedding_model", "gemini-embedding-001")
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: True)
    with pytest.raises(embedder.EmbedderKeyMissing):
        boot.require_embedder()


@pytest.mark.parametrize(
    ("provider", "model"),
    [
        ("", "fake-ngram-1024"),
        ("fake", "text-embedding-3-large"),
        ("", "bedrock:cohere.embed-v4:0"),
        ("compatible", "nomic-embed-text"),
        ("", "an-embedder-no-provider-serves"),
    ],
    ids=["fake", "fake-provider", "bedrock", "keyless-compatible", "unknown-model"],
)
def test_an_embedder_that_needs_no_key_starts(
    monkeypatch: pytest.MonkeyPatch, provider: str, model: str
) -> None:
    """An unknown model passes here: building it raises its own error on each use."""
    monkeypatch.setattr(settings, "embedding_provider", provider)
    monkeypatch.setattr(settings, "embedding_model", model)
    boot.require_embedder()


def test_the_local_embedder_with_fastembed_starts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "embedding_model", "local")
    _fastembed(monkeypatch, installed=True)
    boot.require_embedder()


@pytest.mark.parametrize(
    ("provider", "model"),
    [("", "local"), ("", "local:bge-base"), ("local", "text-embedding-3-large")],
)
def test_the_local_embedder_without_fastembed_refuses_naming_the_extra(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    provider: str,
    model: str,
) -> None:
    monkeypatch.setattr(settings, "embedding_provider", provider)
    monkeypatch.setattr(settings, "embedding_model", model)
    _fastembed(monkeypatch, installed=False)
    with caplog.at_level(logging.ERROR, logger="server.boot"):
        with pytest.raises(boot.EmbedderRefused, match="local-embedder extra"):
            boot.require_embedder()
    assert any("fastembed" in r.getMessage() for r in caplog.records if r.levelno == logging.ERROR)


def test_the_lifespan_checks_the_embedder_once_the_saved_keys_are_loaded() -> None:
    """After load_active_configuration (the first point the saved keys are installed),
    before this process takes the workers lease or starts anything that serves."""
    wanted = [
        "load_active_configuration",
        "boot.require_embedder",
        "emitter.start",
        "_leader.decide_supervisor",
        "boot.build_embedder",
    ]
    assert [c for c in lifespan_calls() if c in wanted] == wanted


@pytest.mark.asyncio
async def test_the_workers_child_checks_the_embedder_once_the_saved_keys_are_loaded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server import worker_main
    from server.insights.app import provider_runtime

    calls: list[str] = []

    async def load(rows: Any = None) -> None:
        await asyncio.sleep(0)
        calls.append("load_active_configuration")

    def refuse() -> None:
        calls.append("require_embedder")
        raise boot.EmbedderRefused("no embedder")

    async def start() -> None:
        calls.append("emitter.start")

    monkeypatch.setattr(provider_runtime, "load_active_configuration", load)
    monkeypatch.setattr(boot, "require_embedder", refuse)
    monkeypatch.setattr("server.observability.get_emitter", lambda: SimpleNamespace(start=start))
    with pytest.raises(boot.EmbedderRefused):
        await worker_main._start_services(object())
    assert calls == ["load_active_configuration", "require_embedder"]
