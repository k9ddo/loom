"""Environment reset is a versioned transition, not deletion of configuration rows."""

import json
from collections.abc import Callable
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from server.embedding.embedder import LOCAL_EXTRA_FIX
from server.insights.api.models_provider_setup import ProviderResetInput, ProviderSetupInput
from server.insights.app import provider_reset as reset


@pytest.fixture
def dependencies(monkeypatch):
    @asynccontextmanager
    async def lock():
        yield None

    setup = ProviderSetupInput.model_validate(
        {
            "llm": {"provider": "openai", "model": "gpt-test"},
            "embedding": {"provider": "openai", "model": "text-embedding-test"},
            "keys": {"openai": "test-secret"},
        }
    )
    row = {"config_id": uuid4(), "version": 123, "state": "active", "envelope": "encrypted"}
    monkeypatch.setattr(reset, "configuration_lock", lock)
    monkeypatch.setattr(reset, "configurations", AsyncMock(return_value=[row]))
    monkeypatch.setattr(reset, "write_configuration", AsyncMock())
    monkeypatch.setattr(reset, "rebuild_required", AsyncMock(return_value=True))
    monkeypatch.setattr(reset, "_open_active", Mock(return_value=setup))
    monkeypatch.setattr(
        reset, "environment_embedding", lambda: ("openai", "text-embedding-test", 3072, "", False)
    )
    monkeypatch.setattr(reset, "current_embedding", reset.environment_embedding)
    monkeypatch.setattr(reset, "environment_settings", lambda: {"llm_model": "gpt-environment"})
    monkeypatch.setattr(reset, "apply_environment_configuration", Mock())
    # The environment's embedders have their keys here: a reset drops the saved ones.
    monkeypatch.setenv("OPENAI_API_KEY", "environment-key")
    monkeypatch.setenv("GEMINI_API_KEY", "environment-key")
    monkeypatch.setattr("server.embedding.embedder.gateway.keyless", lambda: False)
    return row


@pytest.mark.asyncio
async def test_same_embedding_restores_environment_without_rebuild(dependencies):
    result = await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    assert result.state == "active"
    row = reset.write_configuration.await_args.args[0]
    assert row["state"] == "environment"
    assert row["parent_id"] == dependencies["config_id"]
    assert row["envelope"] == ""
    assert "test-secret" not in json.dumps(row, default=str)
    reset.apply_environment_configuration.assert_called_once()


@pytest.mark.asyncio
async def test_different_environment_embedding_is_queued(dependencies, monkeypatch):
    monkeypatch.setattr(
        reset, "environment_embedding", lambda: ("gemini", "gemini-test", 3072, "", False)
    )
    result = await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    assert result.state == "queued"
    row = reset.write_configuration.await_args.args[0]
    assert row["state"] == "queued"
    assert json.loads(row["progress"])["action"] == "environment"
    reset.apply_environment_configuration.assert_not_called()
    reset.rebuild_required.assert_awaited_once()


@pytest.mark.asyncio
async def test_different_environment_embedding_with_nothing_to_rebuild_switches(
    dependencies, monkeypatch
):
    monkeypatch.setattr(
        reset, "environment_embedding", lambda: ("gemini", "gemini-test", 3072, "", False)
    )
    monkeypatch.setattr(reset, "rebuild_required", AsyncMock(return_value=False))
    result = await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    assert result.state == "active"
    assert reset.write_configuration.await_args.args[0]["state"] == "environment"
    reset.apply_environment_configuration.assert_not_called()


@pytest.mark.asyncio
async def test_stale_reset_cannot_remove_newer_settings(dependencies):
    with pytest.raises(HTTPException) as error:
        await reset.reset_configuration(ProviderResetInput(expected_version="122"))
    assert error.value.status_code == 409
    reset.write_configuration.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["queued", "rebuilding", "validating", "failed"])
async def test_reset_cannot_interrupt_an_incomplete_rebuild(dependencies, monkeypatch, state):
    monkeypatch.setattr(
        reset, "configurations", AsyncMock(return_value=[{"state": state}, dependencies])
    )
    with pytest.raises(HTTPException) as error:
        await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    assert error.value.status_code == 409
    # A failed change waits for an administrator, who can retry or discard it.
    assert ("discard" in error.value.detail) == (state == "failed")
    reset.write_configuration.assert_not_awaited()


@pytest.mark.asyncio
async def test_repeated_reset_is_idempotent(dependencies, monkeypatch):
    dependencies["state"] = "environment"
    result = await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    assert result.state == "active"
    reset.write_configuration.assert_not_awaited()
    reset._open_active.assert_not_called()


@pytest.mark.asyncio
async def test_stale_replica_defers_environment_application_to_runtime_drain(
    dependencies, monkeypatch
):
    monkeypatch.setattr(reset, "current_embedding", lambda: ("gemini", "old-model", 768, "", False))
    result = await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    assert result.state == "active"
    reset.apply_environment_configuration.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("embedding", "key", "named"),
    [
        (("openai", "text-embedding-test", 3072, "", False), "OPENAI_API_KEY", "OPENAI_API_KEY"),
        (
            ("gemini", "gemini-test", 3072, "", False),
            "GEMINI_API_KEY",
            "GEMINI_API_KEY or GOOGLE_API_KEY",
        ),
    ],
)
async def test_reset_refuses_an_environment_embedder_without_its_key(
    dependencies, monkeypatch, embedding, key, named
):
    """The saved keys go with the saved configuration: a reset to an environment whose
    embedder lacks its key would leave nothing embedding, so it is refused like a save
    without a key, before anything is written or applied."""
    monkeypatch.setattr(reset, "environment_embedding", lambda: embedding)
    monkeypatch.delenv(key)
    with pytest.raises(HTTPException) as error:
        await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    assert error.value.status_code == 409
    assert f"LOOM_EMBEDDING_MODEL={embedding[1]} needs {named}" in error.value.detail
    reset.write_configuration.assert_not_awaited()
    reset.apply_environment_configuration.assert_not_called()


@pytest.mark.asyncio
async def test_a_saved_key_does_not_let_a_reset_through(dependencies, monkeypatch):
    """The process's saved key is what the reset removes, so only the environment's
    key counts."""
    from server.core.provider_keys import install_provider_keys

    monkeypatch.delenv("OPENAI_API_KEY")
    install_provider_keys({"openai": "saved-key"})
    try:
        with pytest.raises(HTTPException) as error:
            await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    finally:
        install_provider_keys({})
    assert error.value.status_code == 409


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "embedding",
    [("local", "local", 384, "", False), ("local", "text-embedding-test", 384, "", False)],
    ids=["local-model", "local-provider"],
)
async def test_reset_refuses_an_environment_local_embedder_without_fastembed(
    dependencies, monkeypatch, fastembed_installed: Callable[[bool], None], embedding
):
    """The saved embedder serves, so this process booted without fastembed: after a reset
    the local embedder would build nothing and the next boot would refuse it, so the reset
    is refused, before anything is written or applied, with the install step."""
    monkeypatch.setattr(reset, "environment_embedding", lambda: embedding)
    fastembed_installed(False)
    with pytest.raises(HTTPException) as error:
        await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    assert error.value.status_code == 409
    assert f"LOOM_EMBEDDING_MODEL={embedding[1]} runs on the local embedder's fastembed" in (
        error.value.detail
    )
    assert LOCAL_EXTRA_FIX in error.value.detail
    reset.write_configuration.assert_not_awaited()
    reset.apply_environment_configuration.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "embedding",
    [
        ("local", "local", 384, "", False),
        ("compatible", "nomic-embed-text", 768, "http://127.0.0.1:11435/v1", False),
        ("openai", "text-embedding-test", 3072, "", False),
    ],
    ids=["local", "compatible", "openai-behind-a-keyless-gateway"],
)
async def test_reset_to_an_embedder_that_needs_no_key_here_goes_through(
    dependencies, monkeypatch, fastembed_installed: Callable[[bool], None], embedding
):
    """No key in the environment: `local` needs none (only `fastembed`), `compatible`
    leaves it to its endpoint with no gateway in front, and an OpenAI model needs none
    behind a keyless gateway."""
    fastembed_installed(True)
    monkeypatch.setattr(reset, "environment_embedding", lambda: embedding)
    monkeypatch.setattr(reset, "current_embedding", lambda: embedding)
    monkeypatch.delenv("OPENAI_API_KEY")
    monkeypatch.delenv("LOOM_EMBEDDING_API_KEY", raising=False)
    if embedding[0] == "openai":
        monkeypatch.setattr("server.embedding.embedder.gateway.keyless", lambda: True)
    result = await reset.reset_configuration(ProviderResetInput(expected_version="123"))
    assert result.state in ("active", "queued")
    reset.write_configuration.assert_awaited_once()
