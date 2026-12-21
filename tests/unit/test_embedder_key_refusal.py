"""A server or workers process whose served embedder cannot embed refuses to start, once
the saved model configuration (and its keys) is loaded: a provider that needs a key the
process lacks, or the local embedder without `fastembed`. Nothing falls back to the fake
n-gram embedder. Where no saved configuration can supply the key, the server refuses
before it enrolls as a provider participant, so a refused boot leaves no row behind."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest

from server import boot
from server.core.provider_keys import install_provider_keys
from server.embedding import embedder
from server.settings import settings
from tests.unit.lifespan_calls import lifespan_calls

# A save seals the configuration's envelope under LOOM_JWT_SECRET, which opens it again.
_SIGNING_SECRET = "test-signing-secret-at-least-32-chars"


@pytest.fixture(autouse=True)
def _no_keys(monkeypatch: pytest.MonkeyPatch, apply_saved_configuration: Callable[..., None]):
    """No embedder key anywhere. `apply_saved_configuration` puts back what a test's load,
    or the check before enrolling, sets in the provider runtime."""
    for var in ("OPENAI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY", "LOOM_EMBEDDING_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "jwt_secret", _SIGNING_SECRET)
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    yield
    install_provider_keys({})
    embedder.reset()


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


def test_the_local_embedder_with_fastembed_starts(
    monkeypatch: pytest.MonkeyPatch, fastembed_installed: Callable[[bool], None]
) -> None:
    monkeypatch.setattr(settings, "embedding_model", "local")
    fastembed_installed(True)
    boot.require_embedder()


@pytest.mark.parametrize(
    ("provider", "model"),
    [("", "local"), ("", "local:bge-base"), ("local", "text-embedding-3-large")],
)
def test_the_local_embedder_without_fastembed_refuses_naming_the_extra(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    fastembed_installed: Callable[[bool], None],
    provider: str,
    model: str,
) -> None:
    monkeypatch.setattr(settings, "embedding_provider", provider)
    monkeypatch.setattr(settings, "embedding_model", model)
    fastembed_installed(False)
    with caplog.at_level(logging.ERROR, logger="server.boot"):
        with pytest.raises(embedder.EmbedderExtraMissing, match="local-embedder extra"):
            boot.require_embedder()
    assert any("fastembed" in r.getMessage() for r in caplog.records if r.levelno == logging.ERROR)


@pytest.mark.parametrize("model", ["local", "local:bge-base"])
def test_an_embedding_call_without_fastembed_refuses_as_the_boot_does(
    monkeypatch: pytest.MonkeyPatch, fastembed_installed: Callable[[bool], None], model: str
) -> None:
    """Building the local embedder without its package raises the boot's refusal, answered
    PROVIDER_REFUSED and printed by a `loom` command as one line with exit 2, as a missing
    key is. Fails with the build checking the keys alone (an ImportError from the
    embedder's constructor)."""
    from server.cli.dispatch import one_line_exit

    monkeypatch.setattr(settings, "embedding_model", model)
    fastembed_installed(False)
    embedder.reset()
    with pytest.raises(embedder.EmbedderExtraMissing) as refused:
        embedder.get_embedder()
    assert str(refused.value) == str(boot.embedder_refusal())
    assert "local-embedder extra" in str(refused.value)
    assert one_line_exit(refused.value) == (2, str(refused.value))


_OPENAI = {"provider": "openai", "model": "text-embedding-3-large", "dimensions": 3072}

# A saved configuration with an LLM, and one that saves only the embedder: the dashboard
# leaves the LLM out where the environment's serves, and that LLM keeps its source.
_WITH_OR_WITHOUT_LLM = pytest.mark.parametrize(
    "llm", [True, False], ids=["with-llm", "embedding-only"]
)


@_WITH_OR_WITHOUT_LLM
@pytest.mark.parametrize(
    ("embedding", "keys", "env_key", "refusal", "cause"),
    [
        (
            _OPENAI,
            {"openai": ""},
            "sk-env-not-real",
            embedder.EmbedderKeyMissing,
            "serves text-embedding-3-large, which needs OPENAI_API_KEY, and that configuration "
            "saves an empty OPENAI_API_KEY, which the environment's does not replace",
        ),
        (
            _OPENAI,
            {},
            "",
            embedder.EmbedderKeyMissing,
            "serves text-embedding-3-large, which needs OPENAI_API_KEY, and neither that "
            "configuration nor the environment holds one",
        ),
        (
            {"provider": "local", "model": "local"},
            {},
            "",
            embedder.EmbedderExtraMissing,
            "serves local, which runs on the local embedder's fastembed package, which this "
            "environment lacks",
        ),
        (
            {"provider": "local", "model": "local:bge-base", "dimensions": 768},
            {},
            "",
            embedder.EmbedderExtraMissing,
            "serves local:bge-base, which runs on the local embedder's fastembed package, "
            "which this environment lacks",
        ),
    ],
    ids=["saved-empty", "held-by-neither", "local-without-fastembed", "local-model-no-fastembed"],
)
def test_a_saved_configurations_embedder_refuses_naming_that_configuration(
    apply_saved_configuration: Callable[..., None],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    fastembed_installed: Callable[[bool], None],
    embedding: dict[str, Any],
    keys: dict[str, str],
    env_key: str,
    refusal: type[Exception],
    cause: str,
    llm: bool,
) -> None:
    """Once a saved configuration is applied, with an LLM or without one, the refusal and
    its log line name it, with the cause and fix `loom doctor` prints
    (`saved_embedder_gap`). Where it saves the key empty, the environment's key does not
    replace it, so "set it in the server's environment" leaves the process refusing. A
    missing key raises `EmbedderKeyMissing`, as every embedding call does, and the local
    embedder without its package `EmbedderExtraMissing`, as without a saved configuration.
    Fails with the refusal built from the served settings as if the environment had set
    them, or raised as another type, and in its embedding-only cases with a saved
    configuration told apart by the LLM's source."""
    if env_key:
        monkeypatch.setenv("OPENAI_API_KEY", env_key)
    fastembed_installed(False)
    apply_saved_configuration(embedding, keys, llm=llm)
    with caplog.at_level(logging.ERROR, logger="server.boot"):
        with pytest.raises(refusal) as refused:
            boot.require_embedder()
    assert type(refused.value) is refusal
    message = str(refused.value)
    assert message.startswith(f"The configuration saved in Settings → Models & keys {cause}. ")
    saved = embedder.applied_saved_embedder()
    assert saved is not None and (gap := embedder.saved_embedder_gap(saved)) is not None
    assert message == f"The configuration saved in Settings → Models & keys {cause}. {gap[2]}"
    assert "LOOM_EMBEDDING_MODEL=" not in message
    (record,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert record.getMessage() == f"Embedder: {message}"


@_WITH_OR_WITHOUT_LLM
def test_a_saved_configuration_that_holds_its_key_starts(
    apply_saved_configuration: Callable[..., None], llm: bool
) -> None:
    """Its saved key serves, as the environment holds none."""
    from server.insights.app import provider_runtime

    apply_saved_configuration(_OPENAI, {"openai": "sk-saved-not-real"}, llm=llm)
    assert embedder.applied_saved_embedder() == embedder.SavedEmbedder(
        "text-embedding-3-large", None
    )
    boot.require_embedder()
    provider_runtime.apply_environment_configuration()
    assert embedder.applied_saved_embedder() is None


@_WITH_OR_WITHOUT_LLM
@pytest.mark.parametrize(
    ("keys", "env_key", "cause"),
    [
        (
            {"openai": ""},
            "sk-env-not-real",
            "serves text-embedding-3-large, which needs OPENAI_API_KEY, and that configuration "
            "saves an empty OPENAI_API_KEY, which the environment's does not replace",
        ),
        (
            {},
            "",
            "serves text-embedding-3-large, which needs OPENAI_API_KEY, and neither that "
            "configuration nor the environment holds one",
        ),
    ],
    ids=["saved-empty", "held-by-neither"],
)
def test_an_embedding_call_names_the_saved_configuration_its_process_applied(
    apply_saved_configuration: Callable[..., None],
    monkeypatch: pytest.MonkeyPatch,
    keys: dict[str, str],
    env_key: str,
    cause: str,
    llm: bool,
) -> None:
    """A running replica that applied a refreshed saved configuration without the key
    answers each embedding call PROVIDER_REFUSED, and an embedding command (`loom reembed`)
    stops, with the cause and fix the boot refusal and `loom doctor` print, naming that
    configuration: where it saves the key empty, "set it in the server's environment"
    changes nothing. Fails with the refusal worded as if the environment had set the
    served embedder."""
    if env_key:
        monkeypatch.setenv("OPENAI_API_KEY", env_key)
    apply_saved_configuration(_OPENAI, keys, llm=llm)
    with pytest.raises(embedder.EmbedderKeyMissing) as refused:
        embedder.get_embedder()
    message = refused.value.message
    assert message.startswith(f"The configuration saved in Settings → Models & keys {cause}. ")
    saved = embedder.applied_saved_embedder()
    assert saved is not None and (gap := embedder.saved_embedder_gap(saved)) is not None
    assert message == f"The configuration saved in Settings → Models & keys {cause}. {gap[2]}"
    assert "LOOM_EMBEDDING_MODEL=" not in message and "which is not set" not in message
    assert refused.value.code == "PROVIDER_REFUSED" and refused.value.status_code == 503
    assert refused.value.extra == {"provider": "openai", "model": "text-embedding-3-large"}


def test_the_lifespan_checks_the_embedder_before_it_enrolls_and_once_the_saved_keys_load() -> None:
    """The environment's embedder once ClickHouse is connected, before Postgres, the
    migrations and the participant enrollment; the served one in load_model_configuration,
    once the saved keys are installed (the workers child's test pins its order), before
    this process takes the workers lease or starts anything that serves."""
    wanted = [
        "ch.connect",
        "boot.require_embedder_before_enrolling",
        "boot.start_postgres",
        "boot.run_fenced_boot_migrations",
        "register_process",
        "boot.load_model_configuration",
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
        raise embedder.EmbedderExtraMissing("local", "no fastembed")

    async def start() -> None:
        calls.append("emitter.start")

    monkeypatch.setattr(provider_runtime, "load_active_configuration", load)
    monkeypatch.setattr(boot, "require_embedder", refuse)
    monkeypatch.setattr("server.observability.get_emitter", lambda: SimpleNamespace(start=start))
    with pytest.raises(embedder.EmbedderExtraMissing):
        await worker_main._start_services(object())
    assert calls == ["load_active_configuration", "require_embedder"]


class _Reached(Exception):
    """A boot step after the embedder's check before enrolling ran."""


_NOTHING_SAVED = Exception(
    "Code: 60. DB::Exception: Unknown table expression identifier "
    "'loom.provider_configuration' in scope SELECT. (UNKNOWN_TABLE)"
)
# A saved configuration older than the reset in front of it: nothing opens it.
_OLDER_SAVED = {"config_id": "c1", "state": "active", "version": 1}
_RESET = {"config_id": "c3", "state": "environment", "version": 3}
_QUEUED = {"config_id": "c4", "state": "queued", "version": 4}
_SAVED_KEY = {"openai": "sk-saved-not-real"}
_GEMINI = {"provider": "gemini", "model": "gemini-embedding-001", "dimensions": 3072}


def _sealed(
    keys: dict[str, str],
    *,
    embedding: dict[str, Any] | None = None,
    llm: bool = True,
    config_id: str = "c2",
    version: int = 2,
) -> dict[str, Any]:
    """A committed saved configuration, its envelope sealed under this test's
    LOOM_JWT_SECRET as a dashboard save seals it: `embedding` (OpenAI's
    text-embedding-3-large unless it names another) and the `keys` saved with it, with an
    LLM unless `llm` is False."""
    from server.insights.api.models_provider_setup import ProviderSetupInput
    from server.insights.app.provider_credentials import seal_configuration

    setup: dict[str, Any] = {"embedding": embedding or _OPENAI, "keys": keys}
    if llm:
        setup["llm"] = {"provider": "openai", "model": "gpt-6-luna"}
    envelope = seal_configuration(ProviderSetupInput.model_validate(setup), {})
    return {"config_id": config_id, "state": "active", "version": version, "envelope": envelope}


async def _after_enrolling(
    monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, Any]]
) -> Exception | None:
    """What the boot's step after enrolling (`boot.load_model_configuration`: the load of
    `rows`, then `require_embedder`) raises, or None where the process starts. The
    autouse fixture's `apply_saved_configuration` puts back what the load applies."""
    from unittest.mock import AsyncMock

    from server.core.model_work_gate import ModelWorkGate
    from server.insights.app import provider_runtime

    gate = ModelWorkGate()
    monkeypatch.setattr(provider_runtime, "configurations", AsyncMock(return_value=rows))
    monkeypatch.setattr(provider_runtime, "get_model_work_gate", lambda: gate)
    monkeypatch.setattr(provider_runtime, "drain_task_sets", AsyncMock(return_value=True))
    monkeypatch.setattr(provider_runtime, "_refresh_calibration", AsyncMock())
    try:
        await boot.load_model_configuration()
    except Exception as e:  # noqa: BLE001 — what the boot refuses with is the answer
        return e
    return None


def _behind_a_gateway(monkeypatch: pytest.MonkeyPatch) -> None:
    """Model calls must go through the inference gateway at gateway.example, which the
    OpenAI root names: the gateway check refuses a saved Gemini embedder, whose calls go
    to Google."""
    monkeypatch.setattr(settings, "inference_gateway_required", True)
    monkeypatch.setattr(settings, "inference_gateway_hosts", "gateway.example")
    monkeypatch.setattr(settings, "openai_base_url", "https://gateway.example/v1")


def _saved(monkeypatch: pytest.MonkeyPatch, answer: list[dict[str, Any]] | Exception) -> list[bool]:
    """`configurations` answers `answer`, rows or an error. Each read appends whether it
    read with sequential consistency."""
    from server.core.ch import sequential_reads_active
    from server.insights.store import provider_configuration

    reads: list[bool] = []

    async def configurations(*, ch: Any = None) -> list[dict[str, Any]]:
        await asyncio.sleep(0)
        reads.append(sequential_reads_active())
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(provider_configuration, "configurations", configurations)
    return reads


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [
        [],
        [_RESET, _OLDER_SAVED],
        [_QUEUED],
        _NOTHING_SAVED,
        Exception("Code: 81. DB::Exception: Database loom does not exist. (UNKNOWN_DATABASE)"),
    ],
    ids=["none-saved", "reset-to-environment", "pending-only", "no-table", "no-database"],
)
async def test_the_environment_embedder_refuses_where_nothing_saved_serves(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    answer: list[dict[str, Any]] | Exception,
) -> None:
    """None saved, a reset to the environment's, a change still pending with none
    committed, or no table before the first migrations: nothing loaded later supplies the
    key, so the boot refuses before it enrolls."""
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    reads = _saved(monkeypatch, answer)
    with caplog.at_level(logging.ERROR, logger="server.boot"):
        with pytest.raises(embedder.EmbedderKeyMissing):
            await boot.require_embedder_before_enrolling(object())
    assert reads == [True]
    assert any("OPENAI_API_KEY" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_the_environment_local_embedder_without_fastembed_refuses_before_it_enrolls(
    monkeypatch: pytest.MonkeyPatch, fastembed_installed: Callable[[bool], None]
) -> None:
    monkeypatch.setattr(settings, "embedding_model", "local")
    fastembed_installed(False)
    _saved(monkeypatch, [])
    with pytest.raises(embedder.EmbedderExtraMissing, match="local-embedder extra"):
        await boot.require_embedder_before_enrolling(object())


@pytest.mark.asyncio
@_WITH_OR_WITHOUT_LLM
@pytest.mark.parametrize("pending", [False, True], ids=["saved", "pending-over-saved"])
async def test_a_saved_configuration_that_holds_the_key_lets_the_boot_go_on(
    monkeypatch: pytest.MonkeyPatch, llm: bool, pending: bool
) -> None:
    """The environment's embedder lacks its key; the committed saved configuration, opened
    with LOOM_JWT_SECRET as its load opens it, holds it, so the boot goes on, and
    `require_embedder` passes once the load applies it."""
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    rows = [_QUEUED] * pending + [_sealed(_SAVED_KEY, llm=llm)]
    reads = _saved(monkeypatch, rows)
    await boot.require_embedder_before_enrolling(object())
    assert reads == [True]
    assert await _after_enrolling(monkeypatch, rows) is None


@pytest.mark.asyncio
@_WITH_OR_WITHOUT_LLM
@pytest.mark.parametrize(
    ("embedding", "keys", "refusal"),
    [
        (_OPENAI, {}, embedder.EmbedderKeyMissing),
        (_OPENAI, {"openai": ""}, embedder.EmbedderKeyMissing),
        (_GEMINI, _SAVED_KEY, embedder.EmbedderKeyMissing),
        ({"provider": "local", "model": "local:bge-base"}, {}, embedder.EmbedderExtraMissing),
    ],
    ids=["held-by-neither", "saved-empty", "another-providers-key", "local-without-fastembed"],
)
async def test_a_saved_configuration_that_cannot_embed_refuses_before_enrolling(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    fastembed_installed: Callable[[bool], None],
    llm: bool,
    embedding: dict[str, Any],
    keys: dict[str, str],
    refusal: type[Exception],
) -> None:
    """Neither the environment's embedder nor the committed saved configuration's embeds:
    the boot refuses before it enrolls, with what `require_embedder` raises once the load
    applies that configuration, its type, message and fields, naming it. Fails with the
    saved configuration left to its load."""
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    fastembed_installed(False)
    rows = [_sealed(keys, embedding=embedding, llm=llm)]
    reads = _saved(monkeypatch, rows)
    with caplog.at_level(logging.ERROR, logger="server.boot"):
        with pytest.raises(refusal) as early:
            await boot.require_embedder_before_enrolling(object())
    assert reads == [True]
    message = str(early.value)
    assert message.startswith("The configuration saved in Settings → Models & keys serves ")
    (record,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert record.getMessage() == f"Embedder: {message}"
    later = await _after_enrolling(monkeypatch, rows)
    assert type(later) is refusal and str(later) == message
    assert getattr(later, "extra", None) == getattr(early.value, "extra", None)


@pytest.mark.asyncio
@_WITH_OR_WITHOUT_LLM
async def test_a_saved_configuration_the_gateway_refuses_lets_the_boot_go_on(
    monkeypatch: pytest.MonkeyPatch, llm: bool
) -> None:
    """A server does not apply a saved configuration the gateway check refuses: its keys are
    not installed, model work is held and `require_embedder` lets the process start, for
    the dashboard that saves a replacement. So the check before enrolling lets the boot go
    on too, though that configuration's Gemini embedder holds no key. Fails with the
    gateway check left out."""
    from server.insights.app import provider_runtime

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    _behind_a_gateway(monkeypatch)
    rows = [_sealed({}, embedding=_GEMINI, llm=llm)]
    _saved(monkeypatch, rows)
    await boot.require_embedder_before_enrolling(object())
    assert await _after_enrolling(monkeypatch, rows) is None
    assert provider_runtime.refused_configuration()


@pytest.mark.asyncio
async def test_a_saved_configuration_the_secret_does_not_open_refuses_as_its_load_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A server refuses to start on a committed configuration that LOOM_JWT_SECRET (or
    LOOM_JWT_SECRET_PREVIOUS) does not open, so the check before enrolling refuses with the
    load's message rather than enroll a boot that cannot start."""
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    rows = [_sealed(_SAVED_KEY)]
    monkeypatch.setattr(settings, "jwt_secret", "another-signing-secret-of-32-chars")
    _saved(monkeypatch, rows)
    with pytest.raises(RuntimeError, match="cannot be decrypted") as early:
        await boot.require_embedder_before_enrolling(object())
    later = await _after_enrolling(monkeypatch, rows)
    assert type(later) is RuntimeError and str(later) == str(early.value)


@pytest.mark.asyncio
async def test_a_committed_reset_to_another_embedding_space_refuses_as_its_load_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A server refuses to start where a committed reset recorded other embedding settings
    than the environment's, before any embedder check, so the check before enrolling
    refuses with the load's message, not the environment's missing key, which an operator
    would set only to meet this refusal next. Fails with a reset read as the environment's
    settings serving."""
    import json

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    recorded = {
        "embedding_provider": "",
        "embedding_model": "local",
        "embedding_dim": 384,
        "embedding_base_url": "",
        "embedding_send_dimensions": False,
    }
    progress = {"action": "environment", "environment": json.dumps(recorded)}
    rows = [{**_RESET, "progress": json.dumps(progress)}, _OLDER_SAVED]
    _saved(monkeypatch, rows)
    with pytest.raises(RuntimeError, match="differ from the committed reset") as early:
        await boot.require_embedder_before_enrolling(object())
    later = await _after_enrolling(monkeypatch, rows)
    assert type(later) is RuntimeError and str(later) == str(early.value)


@pytest.mark.asyncio
async def test_a_key_saved_empty_behind_a_gateway_that_no_longer_answers_is_reset_away(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The saved-empty fix where no server runs and the gateway no longer answers, whose
    token a save's check would send (a process without the gateway refuses such a
    configuration: `test_a_saved_configurations_embedder_refuses_naming_that_configuration`):
    a server started with the gateway settings boots past both checks with the key saved
    empty, takes a reset to the environment's settings, which hold the key and the saved
    embedding model and width, with nothing sent and no rebuild queued, and a process
    started without the gateway settings then serves the environment's embedder with its
    key."""
    from collections.abc import AsyncIterator
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from server.core.model_work_gate import ModelWorkGate
    from server.insights.api.models_provider_setup import ProviderResetInput
    from server.insights.app import provider_reset, provider_runtime

    for name, value in (
        ("embedding_model", "text-embedding-3-large"),
        ("embedding_dim", 3072),
        ("embedding_base_url", ""),
        ("embedding_send_dimensions", False),
    ):
        monkeypatch.setattr(settings, name, value)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-environment-not-real")
    saved = [_sealed({"openai": ""}, config_id=str(uuid4()))]
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: True)
    await boot.require_embedder_before_enrolling(object())
    assert await _after_enrolling(monkeypatch, saved) is None

    @asynccontextmanager
    async def lock() -> AsyncIterator[None]:
        yield None

    written = AsyncMock()
    monkeypatch.setattr(provider_reset, "configuration_lock", lock)
    monkeypatch.setattr(provider_reset, "configurations", AsyncMock(return_value=saved))
    monkeypatch.setattr(provider_reset, "write_configuration", written)
    monkeypatch.setattr(provider_reset, "rebuild_required", AsyncMock(return_value=True))
    monkeypatch.setattr(provider_reset, "get_model_work_gate", ModelWorkGate)
    result = await provider_reset.reset_configuration(ProviderResetInput(expected_version="2"))
    reset = written.await_args.args[0]
    assert (result.state, reset["state"]) == ("active", "environment")
    provider_reset.rebuild_required.assert_not_awaited()

    # A process started without the gateway settings: the environment's settings, no key
    # installed, nothing loaded yet.
    provider_runtime.apply_environment_configuration()
    for name, value in (("_environment_settings", None), ("_applied_version", "")):
        monkeypatch.setattr(provider_runtime, name, value)
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    await boot.require_embedder_before_enrolling(object())
    assert await _after_enrolling(monkeypatch, [reset, *saved]) is None
    assert embedder.applied_saved_embedder() is None
    assert settings.embedding_model == "text-embedding-3-large"


@pytest.mark.asyncio
async def test_rows_that_cannot_be_read_leave_the_check_to_its_load(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rows that cannot be read tell nothing: `require_embedder` decides once the
    configuration loads."""
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    reads = _saved(
        monkeypatch, Exception("Code: 210. DB::NetException: Connection refused. (NETWORK_ERROR)")
    )
    await boot.require_embedder_before_enrolling(object())
    assert reads == [True]


@pytest.mark.asyncio
async def test_the_check_after_enrolling_decides_a_configuration_committed_after_the_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The check before enrolling read a saved configuration that holds the key and let the
    boot go on; one committed before the load, without the key, is refused once it loads,
    as the load reads the rows again and `require_embedder` grades what it applied."""
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    first = [_sealed(_SAVED_KEY)]
    _saved(monkeypatch, first)
    await boot.require_embedder_before_enrolling(object())
    later = await _after_enrolling(monkeypatch, [_sealed({}, config_id="c5", version=5), *first])
    assert isinstance(later, embedder.EmbedderKeyMissing)
    assert "neither that configuration nor the environment holds one" in str(later)


@pytest.mark.asyncio
async def test_an_environment_embedder_that_can_embed_reads_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-not-real")
    reads = _saved(monkeypatch, [])
    await boot.require_embedder_before_enrolling(object())
    assert reads == []


_UNREAD = Exception("Code: 210. DB::NetException: Connection refused. (NETWORK_ERROR)")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("answer", "rows"),
    [
        ([_QUEUED, _OLDER_SAVED], [_QUEUED, _OLDER_SAVED]),
        (_NOTHING_SAVED, []),
        (
            Exception("Code: 81. DB::Exception: Database loom does not exist. (UNKNOWN_DATABASE)"),
            [],
        ),
        (_UNREAD, _UNREAD),
    ],
    ids=["rows", "no-table", "no-database", "unread"],
)
async def test_the_configuration_rows_the_boot_and_the_doctor_share(
    monkeypatch: pytest.MonkeyPatch,
    answer: list[dict[str, Any]] | Exception,
    rows: list[dict[str, Any]] | Exception,
) -> None:
    """The read the early embedder check and `loom doctor` share: the rows as stored, read
    in order; no table or database is nothing saved; any other failure is raised, so the
    doctor can say why, and neither caller reads it as nothing saved."""
    reads = _saved(monkeypatch, answer)
    if isinstance(rows, Exception):
        with pytest.raises(Exception) as raised:
            await boot.held_configuration_rows(object())
        assert raised.value is rows
    else:
        assert await boot.held_configuration_rows(object()) == rows
    assert reads == [True]


def _postgres_holding(
    monkeypatch: pytest.MonkeyPatch,
    *,
    copied: bool,
    postgres: list[dict[str, Any]],
    deployment_checked: bool = True,
) -> list[str]:
    """The Postgres authority, with `postgres` in its table and ClickHouse's frozen copy
    holding a committed saved configuration that holds the key; the upgrade's copy has
    passed when `copied`. The deployment check passes unless `deployment_checked` is
    False, which leaves the real one. The list names each step in order: the deployment
    check, the step-record read and each store read, with whether it was read in order."""
    from server.core import mode_steps, pg, pg_profile
    from server.core.ch import sequential_reads_active
    from server.insights.store import provider_configuration

    reads: list[str] = []

    async def check_recorded_deployment(_ch: Any) -> None:
        reads.append("deployment")

    async def open_steps(steps: list[str]) -> list[str]:
        reads.append("steps")
        return [] if copied else list(steps)

    async def clickhouse_configurations(_ch: Any) -> list[dict[str, Any]]:
        reads.append(f"clickhouse:{sequential_reads_active()}")
        return [_sealed(_SAVED_KEY)]

    async def configurations(*, ch: Any = None) -> list[dict[str, Any]]:
        reads.append("postgres")
        return postgres

    monkeypatch.setattr(pg, "enabled", lambda: True)
    if deployment_checked:
        monkeypatch.setattr(pg_profile, "check_recorded_deployment", check_recorded_deployment)
    monkeypatch.setattr(mode_steps, "open_steps", open_steps)
    monkeypatch.setattr(
        provider_configuration, "clickhouse_configurations", clickhouse_configurations
    )
    monkeypatch.setattr(provider_configuration, "configurations", configurations)
    return reads


@pytest.mark.asyncio
async def test_under_postgres_before_the_copy_the_clickhouse_rows_decide(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Until the upgrade's copy has passed, Postgres holds no configuration: a read there
    would refuse a boot whose saved configuration supplies the key."""
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    reads = _postgres_holding(monkeypatch, copied=False, postgres=[])
    await boot.require_embedder_before_enrolling(object())
    assert reads == ["deployment", "steps", "clickhouse:True"]


@pytest.mark.asyncio
async def test_under_postgres_once_copied_the_postgres_rows_decide(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reset written after the copy is in Postgres alone; ClickHouse's row is stale."""
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    reads = _postgres_holding(monkeypatch, copied=True, postgres=[_RESET, _OLDER_SAVED])
    with pytest.raises(embedder.EmbedderKeyMissing):
        await boot.require_embedder_before_enrolling(object())
    assert reads == ["deployment", "steps", "postgres"]


@pytest.mark.asyncio
async def test_under_postgres_another_deployments_postgres_refuses_before_its_rows_are_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the early check reads Postgres before the deployment check: with
    LOOM_PG_DSN naming another deployment's Postgres, copied and holding nothing saved,
    the boot would refuse for the key, which this deployment's saved configuration may
    carry, instead of for the DSN."""
    from server.core import pg

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    reads = _postgres_holding(monkeypatch, copied=True, postgres=[], deployment_checked=False)

    class _Recorded:
        """ClickHouse, recording this deployment."""

        async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
            assert "loom.storage_authority" in sql
            return {"authority": "postgres", "epoch": 1, "deployment_id": "this-deployment"}

    class _OtherPostgres:
        async def fetchrow(self, sql: str) -> dict[str, Any]:
            reads.append("authority")
            return {"epoch": 1, "deployment_id": "another-deployment"}

    async def verify_deployment() -> None:  # the check a pool runs on its first connection
        await pg._check_deployment(_OtherPostgres())

    monkeypatch.setattr(pg, "_expected", None)
    monkeypatch.setattr(pg, "verify_deployment", verify_deployment)
    with pytest.raises(pg.AuthorityMismatch, match="name different deployments"):
        await boot.require_embedder_before_enrolling(_Recorded())
    assert reads == ["authority"]


@pytest.mark.asyncio
async def test_under_postgres_an_unreachable_postgres_leaves_the_check_to_its_load(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Without the step record, which store holds the rows is unknown: as for ClickHouse
    rows that cannot be read, `require_embedder` decides once the configuration loads, and
    `start_postgres` refuses a Postgres that does not answer. The unread rows are logged
    with their error. Here the deployment check passes, as where ClickHouse records none."""
    from server.core import mode_steps, pg

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    reads = _postgres_holding(monkeypatch, copied=False, postgres=[])

    async def open_steps(steps: list[str]) -> list[str]:
        raise pg.PostgresUnavailableError("Postgres did not answer")

    monkeypatch.setattr(mode_steps, "open_steps", open_steps)
    with caplog.at_level(logging.WARNING, logger=boot.__name__):
        await boot.require_embedder_before_enrolling(object())
    assert reads == ["deployment"]
    assert [r.getMessage() for r in caplog.records if r.name == boot.__name__] == [
        "embedder check before enrolling: saved configurations unread "
        "(Postgres did not answer); the check after enrolling decides"
    ]


@pytest.fixture
def boot_steps(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The server's lifespan run to its ClickHouse connect, with the checks before it that
    need a deployment's settings or a server stubbed. The list names each later step the
    boot reached (Postgres, the migrations, the participant enrollment); the first one
    stops it with `_Reached`."""
    from unittest.mock import AsyncMock

    from server import main
    from server.auth import jwt
    from server.core import object_store
    from server.insights.app import provider_barrier
    from server.observability import instance

    steps: list[str] = []

    def step(name: str) -> Any:
        async def reached(*args: Any, **kwargs: Any) -> None:
            await asyncio.sleep(0)
            steps.append(name)
            raise _Reached(name)

        return reached

    monkeypatch.setattr(instance, "require_instance_label", lambda *args, **kwargs: None)
    monkeypatch.setattr(jwt, "require_real_signing_secret", lambda **kwargs: None)
    monkeypatch.setattr(boot, "require_identity_settings", lambda: None)
    monkeypatch.setattr(boot, "require_safe_bind", lambda **kwargs: None)
    monkeypatch.setattr(object_store, "require_client", lambda: None)
    monkeypatch.setattr(boot, "require_clickhouse_ready", AsyncMock())
    monkeypatch.setattr(main, "get_client", lambda: SimpleNamespace(connect=AsyncMock()))
    monkeypatch.setattr(boot, "register_readiness_checks", lambda ch: None)
    monkeypatch.setattr(boot, "start_postgres", step("start_postgres"))
    monkeypatch.setattr(boot, "run_fenced_boot_migrations", step("migrations"))
    monkeypatch.setattr(provider_barrier, "enroll_before_migrations", step("enroll"))
    monkeypatch.setattr(provider_barrier, "register_process", step("enroll"))
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    return steps


async def _boot() -> None:
    from server import main

    async with main.lifespan(main.app):
        pytest.fail("the boot must stop before it serves")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [
        lambda: [],
        lambda: [_RESET],
        lambda: _NOTHING_SAVED,
        lambda: [_sealed({})],
        lambda: [_sealed({}, llm=False)],
    ],
    ids=["none", "reset", "fresh", "saved-without-the-key", "embedding-only-without-the-key"],
)
async def test_a_boot_refused_for_its_key_leaves_no_participant_behind(
    monkeypatch: pytest.MonkeyPatch,
    boot_steps: list[str],
    answer: Callable[[], list[dict[str, Any]] | Exception],
) -> None:
    """A failed boot cannot certify its retirement: once enrolled, its participant row
    would stay running and block every later reconfiguration's drain. Nothing is saved,
    or neither the environment nor the saved configuration holds the key: the boot stops
    before Postgres, the migrations and the enrollment."""
    _saved(monkeypatch, answer())
    with pytest.raises(embedder.EmbedderKeyMissing):
        await _boot()
    assert boot_steps == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("answer", "gateway"),
    [
        (lambda: [_sealed(_SAVED_KEY)], False),
        (lambda: [_sealed(_SAVED_KEY, llm=False)], False),
        (lambda: [_sealed({}, embedding=_GEMINI)], True),
    ],
    ids=["saved-with-the-key", "embedding-only-with-the-key", "refused-by-the-gateway"],
)
async def test_a_boot_whose_saved_configuration_serves_goes_on_to_load_it(
    monkeypatch: pytest.MonkeyPatch,
    boot_steps: list[str],
    answer: Callable[[], list[dict[str, Any]]],
    gateway: bool,
) -> None:
    """The saved configuration holds the key the environment lacks, or the gateway check
    refuses it, so the process starts with model work held: the boot goes on to Postgres,
    the first step after the check, on its way to enroll."""
    if gateway:
        _behind_a_gateway(monkeypatch)
    _saved(monkeypatch, answer())
    with pytest.raises(_Reached):
        await _boot()
    assert boot_steps == ["start_postgres"]
