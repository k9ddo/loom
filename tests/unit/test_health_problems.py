"""Health, doctor and the dashboard share one list of
problems, each with a fix.

`/v1/health` `status` reflects more than ClickHouse (no `status: ok` beside
`fake_llm: true`); `providers_degraded` tells a configured fake from a
failing real provider; `adaptive_thresholds.likely_cause` does not blame a
missing OpenAI key when only the LLM is fake; and every problem names its
fix.
"""

from __future__ import annotations

import argparse
import asyncio
import inspect
import json
import re
import time
from collections.abc import Callable
from typing import Any

import pytest
from fastapi import Request, Response
from fastapi.testclient import TestClient

from server import __version__, boot
from server.observability.problems import (
    HealthState,
    Problem,
    collect_problems,
    derive_status,
)
from server.settings import DEV_JWT_SECRET, Settings


def _settings(monkeypatch: pytest.MonkeyPatch, **env: str) -> Settings:
    for var in (
        "LOOM_EMBEDDING_MODEL",
        "LOOM_EMBEDDING_PROVIDER",
        "LOOM_EMBEDDING_DIM",
        "LOOM_LLM_PROVIDER",
        "LOOM_LLM_MODEL",
        "LOOM_REQUIRE_REAL_PROVIDERS",
        "LOOM_AUTH_REQUIRED",
        "LOOM_JWT_SECRET",
        "LOOM_BACKGROUND_WORKERS",
        "LOOM_DEPLOYMENT",
        "LOOM_IDENTITY_PROVIDER",
        "LOOM_BIND_HOST",
        "LOOM_PUBLIC_BASE_URL",
        "LOOM_ALLOW_INSECURE",
        "LOOM_TRUSTED_PROXIES",
        "LOOM_CORS_ORIGINS",
    ):
        monkeypatch.delenv(var, raising=False)
    # Auth off unless a test says otherwise: bare Settings has auth on with
    # the dev secret, which is its own (tested) problem.
    for k, v in {"LOOM_AUTH_REQUIRED": "false", **env}.items():
        monkeypatch.setenv(k, v)
    return Settings(_env_file=None)


def _codes(problems: list[Problem]) -> list[str]:
    return [p.code for p in problems]


def _by_code(problems: list[Problem], code: str) -> Problem:
    return next(p for p in problems if p.code == code)


# --- collect_problems: each condition -> code / severity / fix -------------


def test_stock_dev_stack_has_one_warn_and_no_error(
    monkeypatch: pytest.MonkeyPatch, fastembed_installed: Callable[[bool], None]
) -> None:
    """The stock .env (local embedder + fake LLM) must stay `status: ok`: the fake LLM
    is a warn whose fix names the env var, and the local embedder needs no key, only the
    local-embedder extra `make install` installs."""
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="local",
        LOOM_EMBEDDING_DIM="384",
        LOOM_LLM_PROVIDER="fake",
    )
    fastembed_installed(True)
    problems = collect_problems(s, HealthState(env={}))
    assert _codes(problems) == ["fake_llm"]
    assert _by_code(problems, "fake_llm").severity == "warn"
    assert "LOOM_LLM_PROVIDER=openai" in _by_code(problems, "fake_llm").fix
    assert derive_status(True, problems) == "ok"


def test_fake_providers_are_two_warns_and_no_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake embedder and fake LLM the tests and CI run stay `status: ok`: both fakes
    are warns, and each fix names the env var."""
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_EMBEDDING_DIM="1024",
        LOOM_LLM_PROVIDER="fake",
    )
    problems = collect_problems(s, HealthState(env={}))
    assert _codes(problems) == ["fake_embedder", "fake_llm"]
    assert {p.severity for p in problems} == {"warn"}
    assert "LOOM_EMBEDDING_MODEL=" in _by_code(problems, "fake_embedder").fix
    assert "LOOM_LLM_PROVIDER=openai" in _by_code(problems, "fake_llm").fix
    assert derive_status(True, problems) == "ok"


def test_require_real_providers_escalates_fakes_to_error(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_REQUIRE_REAL_PROVIDERS="true",
    )
    problems = collect_problems(s, HealthState(env={}))
    assert {p.severity for p in problems} == {"error"}
    assert derive_status(True, problems) == "degraded"


@pytest.mark.parametrize(
    ("served", "saved"),
    [
        (False, "the configuration saved in Settings → Models & keys serves instead"),
        (None, "whether a configuration saved in Settings → Models & keys serves instead"),
    ],
    ids=["saved-configuration-serves", "not-read"],
)
def test_the_fake_embedder_is_a_warn_where_a_saved_configuration_serves_or_may(
    monkeypatch: pytest.MonkeyPatch, served: bool | None, saved: str
) -> None:
    """The doctor grades the environment's settings, and no saved configuration names the
    fake: with one active (or unread) the server embeds with the saved model, so the
    environment's fake is a warn whatever LOOM_REQUIRE_REAL_PROVIDERS says, and its fix
    keeps a reset to the environment's settings on the saved model."""
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_EMBEDDING_DIM="1024",
        LOOM_LLM_PROVIDER="openai",
        LOOM_REQUIRE_REAL_PROVIDERS="true",
    )
    problems = collect_problems(s, HealthState(env={"OPENAI_API_KEY": "sk"}, models_served=served))
    p = _by_code(problems, "fake_embedder")
    assert p.severity == "warn"
    assert saved in p.message
    assert "after a reset to the environment's settings" in p.message
    assert "LOOM_EMBEDDING_MODEL" in p.fix and "the saved configuration serves" in p.fix
    if served is False:
        assert "Models & keys" not in p.fix  # the saved configuration already serves
    else:  # unread: the fake may serve, so the fix also says how to replace it
        from server.embedding.embedder import FAKE_EMBEDDER_FIX

        assert p.fix.endswith(f" If none is saved: {FAKE_EMBEDDER_FIX}")
    assert derive_status(True, problems) == "ok"
    served_fake = collect_problems(s, HealthState(env={"OPENAI_API_KEY": "sk"}))
    assert _by_code(served_fake, "fake_embedder").severity == "error"


def test_keyed_llm_without_key_is_reported_with_the_key_as_the_fix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="openai")
    p = _by_code(collect_problems(s, HealthState(env={})), "llm_key_missing")
    assert p.severity == "warn"
    assert "OPENAI_API_KEY is not set" in p.message
    assert "set OPENAI_API_KEY" in p.fix
    # With the key present the problem is gone.
    assert "llm_key_missing" not in _codes(
        collect_problems(s, HealthState(env={"OPENAI_API_KEY": "sk"}))
    )


def test_keyed_embedder_without_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """No embedder stands in for a missing key, so where the graded settings are the ones
    served (a server process; the doctor with no saved configuration) it is an error."""
    s = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL="text-embedding-3-small", LOOM_LLM_PROVIDER="fake"
    )
    problems = collect_problems(s, HealthState(env={}))
    p = _by_code(problems, "embedder_key_missing")
    assert p.severity == "error"
    assert "needs OPENAI_API_KEY, which is not set" in p.message
    assert "refuses to start" in p.message and "embeds nothing" in p.message
    assert "fake" not in p.message + p.fix  # nothing falls back
    assert p.fix.startswith("Set OPENAI_API_KEY") and "LOOM_EMBEDDING_MODEL=local" in p.fix
    # `loom reembed` leaves documents, code and other stores: the fix points at the guide
    # that names the command for each, and the stores no command rebuilds.
    assert "`loom reembed` covers memories, entities and conversations" in p.fix
    assert "'Embedding key at boot' in docs/operations/upgrades.md" in p.fix
    assert derive_status(True, problems) == "degraded"
    assert "embedder_key_missing" not in _codes(
        collect_problems(s, HealthState(env={"OPENAI_API_KEY": "sk"}))
    )


@pytest.mark.parametrize(
    ("served", "opened", "saved"),
    [
        (
            False,
            True,
            "the configuration saved in Settings → Models & keys serves gemini-embedding-001 "
            "instead",
        ),
        (
            False,
            False,
            "the configuration saved in Settings → Models & keys serves instead, which this "
            "environment's LOOM_JWT_SECRET does not open, so whether its embedder embeds is "
            "not checked",
        ),
        (
            None,
            False,
            "whether a configuration saved in Settings → Models & keys serves instead could "
            "not be read (OSError: clickhouse down)",
        ),
    ],
    ids=["saved-configuration-embeds", "saved-configuration-unopened", "not-read"],
)
def test_a_missing_environment_key_is_a_warn_where_a_saved_configuration_serves_or_may(
    monkeypatch: pytest.MonkeyPatch, served: bool | None, opened: bool, saved: str
) -> None:
    """The doctor grades the environment's settings: where a saved configuration serves
    an embedder that embeds here, the server boots on it, and where the doctor cannot open
    it or read which serves, it cannot tell, so the environment's missing key is a warn
    that says which, never an error that fails the doctor's exit code."""
    from server.embedding.embedder import SavedEmbedder

    s = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL="text-embedding-3-large", LOOM_LLM_PROVIDER="fake"
    )
    embeds = SavedEmbedder("gemini-embedding-001", None) if opened else None
    state = HealthState(
        env={},
        models_served=served,
        saved_embedder=embeds,
        models_unread="" if served is False else "OSError: clickhouse down",
    )
    problems = collect_problems(s, state)
    p = _by_code(problems, "embedder_key_missing")
    assert p.severity == "warn"
    assert "needs OPENAI_API_KEY, which the environment does not set" in p.message
    assert saved in p.message
    assert "a reset to the environment's settings is refused" in p.message
    assert p.fix.startswith("Set OPENAI_API_KEY") and "LOOM_EMBEDDING_MODEL=local" in p.fix
    assert "Models & keys" not in p.fix  # the saved configuration already serves
    assert derive_status(True, problems) == "ok"


@pytest.mark.parametrize(
    ("environment", "saved", "lines"),
    [
        (
            "text-embedding-3-large",
            ("text-embedding-3-large", "keys"),
            {"embedder_key_missing": "error"},
        ),
        ("local", ("text-embedding-3-large", "keys"), {"embedder_key_missing": "error"}),
        (
            "fake-ngram-1024",
            ("gemini-embedding-001", "keys"),
            {"embedder_key_missing": "error", "fake_embedder": "warn"},
        ),
        (
            "text-embedding-3-large",
            ("local:bge-base", "package"),
            {"local_embedder_extra_missing": "error", "embedder_key_missing": "warn"},
        ),
    ],
    ids=["same-embedder", "environment-embeds", "environment-fake", "saved-local"],
)
def test_a_saved_embedder_that_cannot_embed_is_an_error_beside_the_environments(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    environment: str,
    saved: tuple[str, str],
    lines: dict[str, str],
) -> None:
    """Fails when the doctor passes a saved configuration whose embedder lacks its key or
    the fastembed package: a process loads it and refuses to start, whatever the
    environment names. That error names the saved configuration and is the only line of
    its code; the environment's own problem of another code stays a warn."""
    from server.embedding.embedder import KeysMissing, LocalExtraMissing, SavedEmbedder

    s = _settings(monkeypatch, LOOM_EMBEDDING_MODEL=environment, LOOM_LLM_PROVIDER="fake")
    fastembed_installed(environment == "local")
    model, lacks = saved
    reason = (
        KeysMissing(("GEMINI_API_KEY", "GOOGLE_API_KEY"))
        if model.startswith("gemini")
        else KeysMissing(("OPENAI_API_KEY",))
        if lacks == "keys"
        else LocalExtraMissing()
    )
    state = HealthState(env={}, models_served=False, saved_embedder=SavedEmbedder(model, reason))
    problems = collect_problems(s, state)
    found = {
        p.code: p.severity
        for p in problems
        if p.code in ("embedder_key_missing", "local_embedder_extra_missing", "fake_embedder")
    }
    assert found == lines
    assert len([p for p in problems if p.code in lines]) == len(lines)
    [error] = [p for p in problems if p.severity == "error" and p.code in lines]
    assert error.message.startswith(
        f"The configuration saved in Settings → Models & keys serves {model}, which "
    )
    assert error.message.endswith(
        "a server or workers process refuses to start once it loads that configuration, "
        "and a running one embeds nothing."
    )
    assert "Settings → Models & keys" in error.fix
    assert derive_status(True, problems) == "degraded"


def test_a_missing_key_while_the_saved_configuration_is_refused_is_a_warn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The gateway check refuses the saved configuration, so its keys are not installed
    and model work is held: `model_configuration_refused` is the error, and the process
    starts without the key check, so the line does not say it refuses to start."""
    s = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL="text-embedding-3-large", LOOM_LLM_PROVIDER="fake"
    )
    state = HealthState(env={}, refused_configuration="the saved embedding base URL is off")
    problems = collect_problems(s, state)
    p = _by_code(problems, "embedder_key_missing")
    assert p.severity == "warn"
    assert "is not applied (model_configuration_refused)" in p.message
    assert _by_code(problems, "model_configuration_refused").severity == "error"
    assert derive_status(True, problems) == "degraded"


@pytest.mark.parametrize("require_real", ["false", "true"])
def test_a_missing_embedder_key_is_an_error_whatever_require_real_says(
    monkeypatch: pytest.MonkeyPatch, require_real: str
) -> None:
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="gemini-embedding-001",
        LOOM_LLM_PROVIDER="fake",
        LOOM_REQUIRE_REAL_PROVIDERS=require_real,
    )
    problems = collect_problems(s, HealthState(env={}))
    assert _by_code(problems, "embedder_key_missing").severity == "error"
    assert _by_code(problems, "fake_llm").severity == (
        "error" if require_real == "true" else "warn"
    )


@pytest.mark.parametrize("model", ["local", "local:bge-base"])
def test_the_local_embedder_without_fastembed_is_an_error_with_the_boot_refusals_fix(
    monkeypatch: pytest.MonkeyPatch, fastembed_installed: Callable[[bool], None], model: str
) -> None:
    """The boot refuses the local embedder without the fastembed package
    (`boot.embedder_refusal`), so where the graded settings are the ones served the problem
    is an error, and its fix is the install step the refusal prints."""
    s = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL=model, LOOM_EMBEDDING_DIM="384", LOOM_LLM_PROVIDER="fake"
    )
    fastembed_installed(False)
    problems = collect_problems(s, HealthState(env={}))
    p = _by_code(problems, "local_embedder_extra_missing")
    assert p.severity == "error"
    assert f"LOOM_EMBEDDING_MODEL={model} runs on the local embedder's fastembed" in p.message
    assert "refuses to start" in p.message and "embeds nothing" in p.message
    assert "local-embedder extra" in p.fix and "LOOM_EMBEDDING_MODEL=" in p.fix
    assert derive_status(True, problems) == "degraded"
    from server.embedding.embedder import EmbedderExtraMissing

    monkeypatch.setattr(boot.settings, "embedding_model", model)
    monkeypatch.setattr(boot.settings, "embedding_provider", "")
    refused = boot.embedder_refusal()
    assert isinstance(refused, EmbedderExtraMissing) and str(refused).endswith(p.fix)
    fastembed_installed(True)
    assert "local_embedder_extra_missing" not in _codes(collect_problems(s, HealthState(env={})))


@pytest.mark.parametrize(
    ("state", "saved"),
    [
        ({"models_served": False}, "serves instead"),
        ({"models_served": None}, "could not be read"),
        ({"refused_configuration": "the saved base URL is off"}, "is not applied"),
    ],
    ids=["saved-configuration-serves", "not-read", "saved-configuration-refused"],
)
def test_the_local_embedder_without_fastembed_is_a_warn_where_the_boot_may_start(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    state: dict[str, Any],
    saved: str,
) -> None:
    """Graded as a missing key: a saved configuration that serves (or may) replaces the
    environment's embedder, and a refused one holds model work without the check."""
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="local",
        LOOM_EMBEDDING_DIM="384",
        LOOM_LLM_PROVIDER="fake",
    )
    fastembed_installed(False)
    p = _by_code(collect_problems(s, HealthState(env={}, **state)), "local_embedder_extra_missing")
    assert p.severity == "warn"
    assert saved in p.message
    assert "refuses to start without a saved configuration, or with one that serves a local" in (
        p.message
    )
    assert "a reset to the environment's settings is refused" in p.message


@pytest.mark.parametrize(
    "setting", ["LOOM_CODE_SEARCH_RERANK_DEFAULT", "LOOM_KNOWLEDGE_SEARCH_RERANK_DEFAULT"]
)
@pytest.mark.parametrize(
    "state",
    [
        {"models_served": False, "saved_embedder": "embeds"},
        {"models_served": False},
        {"models_served": None},
        {"refused_configuration": "the saved base URL is off"},
    ],
    ids=["saved-configuration-serves", "not-opened", "not-read", "saved-configuration-refused"],
)
def test_the_local_embedder_without_fastembed_stays_an_error_beside_a_builtin_local_rerank_default(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    setting: str,
    state: dict[str, Any],
) -> None:
    """A search rerank default of `builtin:local` runs on the same package, and the server
    refuses it before it reads any saved configuration (`boot.require_local_rerank_package`),
    so where a saved configuration would let the embedder pass, the problem stays an error
    that quotes that refusal. Fails with the warn given whatever the rerank defaults say."""
    from server.embedding.embedder import SavedEmbedder
    from server.settings import settings

    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="local",
        LOOM_EMBEDDING_DIM="384",
        LOOM_LLM_PROVIDER="fake",
        LOOM_LOCAL_RERANKERS="jina-v1-tiny",
        **{setting: "builtin:local"},
    )
    fastembed_installed(False)
    if state.get("saved_embedder"):
        state = {**state, "saved_embedder": SavedEmbedder("text-embedding-3-large", None)}
    p = _by_code(collect_problems(s, HealthState(env={}, **state)), "local_embedder_extra_missing")
    refusal = s.rerank_default_refusal()
    assert refusal.startswith(f"{setting}=builtin:local: ") and "fastembed" in refusal
    assert p.severity == "error"
    assert p.message.endswith(
        f", but a server still refuses to start on its search rerank default ({refusal})."
    )
    assert "another reranker" in p.fix
    # The boot step refuses on the same check.
    monkeypatch.setattr(settings, setting.removeprefix("LOOM_").lower(), "builtin:local")
    monkeypatch.setattr(settings, "local_rerankers", "jina-v1-tiny")
    with pytest.raises(RuntimeError) as refused:
        boot.require_local_rerank_package()
    assert str(refused.value) == f"refusing to start: {refusal}"
    fastembed_installed(True)
    assert "local_embedder_extra_missing" not in _codes(collect_problems(s, HealthState(env={})))


def test_a_compatible_embedder_needs_no_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its endpoint is the operator's: LOOM_EMBEDDING_API_KEY is sent when set, and an
    endpoint that needs one answers 401 for itself."""
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_PROVIDER="compatible",
        LOOM_EMBEDDING_BASE_URL="http://127.0.0.1:11435/v1",
        LOOM_EMBEDDING_MODEL="nomic-embed-text",
        LOOM_EMBEDDING_DIM="768",
        LOOM_LLM_PROVIDER="fake",
    )
    codes = _codes(collect_problems(s, HealthState(env={})))
    assert "embedder_key_missing" not in codes and "fake_embedder" not in codes


@pytest.mark.parametrize(
    ("process", "graded", "missing"),
    [
        ("openai", {"LOOM_EMBEDDING_PROVIDER": "compatible"}, False),
        ("compatible", {"LOOM_EMBEDDING_MODEL": "text-embedding-3-large"}, True),
    ],
    ids=["graded-compatible", "graded-openai"],
)
def test_the_embedder_problems_resolve_the_provider_from_the_graded_settings(
    monkeypatch: pytest.MonkeyPatch, process: str, graded: dict[str, str], missing: bool
) -> None:
    """The doctor and `/v1/health` grade the settings they pass, which need not be this
    process's: the provider that decides the key check is theirs."""
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_provider", process)
    monkeypatch.setattr("server.llm.gateway.keyless", lambda: False)
    s = _settings(
        monkeypatch,
        **{"LOOM_EMBEDDING_MODEL": "nomic-embed-text", **graded},
        LOOM_EMBEDDING_BASE_URL="http://127.0.0.1:11435/v1",
        LOOM_LLM_PROVIDER="fake",
    )
    codes = _codes(collect_problems(s, HealthState(env={}, saved_keys={})))
    assert ("embedder_key_missing" in codes) is missing


def test_gemini_embedder_accepts_either_key(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL="gemini-embedding-001", LOOM_LLM_PROVIDER="fake"
    )
    assert "embedder_key_missing" in _codes(collect_problems(s, HealthState(env={})))
    assert "embedder_key_missing" not in _codes(
        collect_problems(s, HealthState(env={"GOOGLE_API_KEY": "g"}))
    )


def test_a_width_the_coded_tables_do_not_take_is_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_EMBEDDING_DIM="1024",
        LOOM_LLM_PROVIDER="fake",
    )
    tables = ["categories", "chunks", "entities", "memory_embeddings", "shared"]
    stale = HealthState(
        probed_dim=1024,
        width_mismatches={f"loom.{t}.embedding": (3072, 1024) for t in tables}
        | {"loom.code_chunks_small.embedding": (16, 8)},
    )
    p = _by_code(collect_problems(s, stale), "coded_width_mismatch")
    assert p.severity == "error"
    assert (
        "3072-dim columns written at 1024: loom.categories.embedding, loom.chunks.embedding, "
        "loom.entities.embedding and 2 more; "
        "16-dim columns written at 8: loom.code_chunks_small.embedding" in p.message
    )
    assert "coded_width_mismatch" not in _codes(collect_problems(s, HealthState(probed_dim=1024)))


def test_embedding_dim_mismatch_is_an_error_naming_the_probed_dim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="text-embedding-3-small",
        LOOM_EMBEDDING_DIM="1024",
        LOOM_LLM_PROVIDER="fake",
    )
    env = {"OPENAI_API_KEY": "sk"}
    p = _by_code(
        collect_problems(s, HealthState(probed_dim=1536, env=env)), "embedding_dim_mismatch"
    )
    assert p.severity == "error" and p.source == "runtime"
    assert "LOOM_EMBEDDING_DIM=1536" in p.fix
    assert "embedding_dim_mismatch" not in _codes(
        collect_problems(s, HealthState(probed_dim=1024, env=env))
    )
    # Unknown (pre-boot) never guesses.
    assert "embedding_dim_mismatch" not in _codes(
        collect_problems(s, HealthState(probed_dim=None, env=env))
    )


def test_provider_runtime_failure_from_the_breaker(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake")
    status = {
        "degraded": True,
        "providers": {
            "openai:embeddings": {
                "failing": True,
                "last_error": "429 insufficient_quota",
                "last_error_age_s": 3.0,
            },
            "openai:responses": {"failing": False},
        },
    }
    problems = collect_problems(s, HealthState(provider_status=status, env={}))
    p = _by_code(problems, "provider_failing:openai:embeddings")
    assert p.severity == "error" and p.source == "runtime"
    assert "429 insufficient_quota" in p.message and "3.0s ago" in p.message
    assert "provider_failing:openai:responses" not in _codes(problems)
    assert derive_status(True, problems) == "degraded"


def test_a_failing_local_model_server_names_the_server_not_a_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake")
    status = {"providers": {"local:chat": {"failing": True, "last_error": "connection refused"}}}
    p = _by_code(
        collect_problems(s, HealthState(provider_status=status, env={})),
        "provider_failing:local:chat",
    )
    assert "LOOM_LOCAL_LLM_BASE_URL" in p.fix and "key" not in p.fix


def test_a_failing_vertex_model_names_application_default_credentials(monkeypatch):
    s = _settings(monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake")
    status = {
        "providers": {"vertex:generateContent": {"failing": True, "last_error": "RuntimeError"}}
    }
    problems = collect_problems(s, HealthState(provider_status=status, env={}))
    problem = _by_code(problems, "provider_failing:vertex:generateContent")
    assert "Application Default Credentials" in problem.fix and "permissions" in problem.fix
    assert derive_status(True, problems) == "degraded"


def test_the_key_a_problem_names_is_the_one_the_provider_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The key tables are the provider packages' own, so a key a provider
    starts accepting is accepted here without a second edit."""
    from server.core import llm_provider
    from server.embedding import embedder

    monkeypatch.setitem(embedder.KEY_ENVS, "gemini", ("GEMINI_KEY_NEXT", "GEMINI_API_KEY"))
    monkeypatch.setitem(llm_provider.KEY_ENV_BY_PROVIDER, "anthropic", "ANTHROPIC_KEY_NEXT")
    s = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL="gemini-embedding-001", LOOM_LLM_PROVIDER="anthropic"
    )
    env = {"GEMINI_KEY_NEXT": "g", "ANTHROPIC_KEY_NEXT": "a"}
    codes = _codes(collect_problems(s, HealthState(env=env)))
    assert "embedder_key_missing" not in codes and "llm_key_missing" not in codes
    status = {
        "providers": {
            "gemini:embeddings": {"failing": True, "last_error": "429"},
            "anthropic:messages": {"failing": True, "last_error": "529"},
        }
    }
    problems = collect_problems(s, HealthState(provider_status=status, env=env))
    assert "GEMINI_KEY_NEXT's quota" in _by_code(problems, "provider_failing:gemini:embeddings").fix
    assert (
        "ANTHROPIC_KEY_NEXT's quota"
        in _by_code(problems, "provider_failing:anthropic:messages").fix
    )


@pytest.mark.parametrize(
    ("env", "saved_keys", "behind"),
    [
        ({"LOOM_EMBEDDING_API_KEY": "k"}, {}, "LOOM_EMBEDDING_API_KEY's quota"),
        ({}, {"compatible": True}, "LOOM_EMBEDDING_API_KEY's quota"),
        ({}, {}, "the key and quota behind compatible:embeddings"),
        ({"LOOM_EMBEDDING_API_KEY": "k"}, {"compatible": False}, "the key and quota behind"),
    ],
    ids=["environment-key", "saved-key", "keyless", "saved-empty-key"],
)
def test_a_failing_compatible_endpoint_names_its_optional_key_where_one_is_set(
    monkeypatch: pytest.MonkeyPatch, env: dict[str, str], saved_keys: dict[str, bool], behind: str
) -> None:
    """`compatible` embeds without a key, so a missing one is no problem; a failing call
    names the key it sent, saved or in the environment, and an endpoint called without
    one is named itself."""
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="my-embedder",
        LOOM_EMBEDDING_PROVIDER="compatible",
        LOOM_EMBEDDING_BASE_URL="https://embed.example.com/v1",
        LOOM_LLM_PROVIDER="fake",
    )
    status = {"providers": {"compatible:embeddings": {"failing": True, "last_error": "429"}}}
    problems = collect_problems(
        s, HealthState(provider_status=status, env=env, saved_keys=saved_keys)
    )
    assert "embedder_key_missing" not in _codes(problems)
    assert behind in _by_code(problems, "provider_failing:compatible:embeddings").fix


def test_dev_jwt_secret_with_auth_on_is_a_warn(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_AUTH_REQUIRED="true",
        LOOM_JWT_SECRET=DEV_JWT_SECRET,
    )
    p = _by_code(collect_problems(s, HealthState(env={})), "dev_jwt_secret")
    assert p.severity == "warn"
    assert "LOOM_JWT_SECRET" in p.fix
    # Auth off: the secret is moot, no problem.
    s_off = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_AUTH_REQUIRED="false",
        LOOM_JWT_SECRET=DEV_JWT_SECRET,
    )
    assert "dev_jwt_secret" not in _codes(collect_problems(s_off, HealthState(env={})))


def test_a_keyring_key_does_not_hide_the_dev_root_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    """The root secret seals every keyring key, so a dev root secret is the
    one warning even while a keyring key signs."""
    from datetime import datetime

    from server.auth import keyring

    monkeypatch.setattr(
        keyring,
        "_view",
        keyring._View(
            loaded=True, keys={"k1": keyring.SigningKey("k1", "HS256", "s" * 40, "", datetime.min)}
        ),
    )
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_AUTH_REQUIRED="true",
        LOOM_JWT_SECRET=DEV_JWT_SECRET,
    )
    codes = _codes(collect_problems(s, HealthState(env={})))
    assert "dev_jwt_secret" in codes and "dev_sealing_secret" not in codes


def test_empty_jwt_secret_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_JWT_SECRET="",
    )
    p = _by_code(collect_problems(s, HealthState(env={})), "jwt_secret_empty")
    assert p.severity == "error" and "Set LOOM_JWT_SECRET" in p.fix


def test_pending_migrations_error_names_loom_migrate(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake")
    pending = ("1000_a.sql", "1010_b.sql", "1020_c.sql", "1030_d.sql")
    p = _by_code(
        collect_problems(s, HealthState(pending_migrations=pending, env={})), "pending_migrations"
    )
    assert p.severity == "error" and p.source == "schema"
    assert "4 migration(s)" in p.message and "…" in p.message
    assert "loom migrate" in p.fix
    assert "pending_migrations" not in _codes(
        collect_problems(s, HealthState(pending_migrations=(), env={}))
    )


def test_instance_label_missing_only_for_a_server_outside_the_deployment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake")
    p = _by_code(
        collect_problems(s, HealthState(instance_label="", env={})), "instance_label_missing"
    )
    assert p.severity == "warn" and "LOOM_INSTANCE_LABEL=" in p.fix
    assert "instance_label_missing" not in _codes(
        collect_problems(s, HealthState(instance_label="iso:x:7801", env={}))
    )
    # The doctor shell (None) is not a server process.
    assert "instance_label_missing" not in _codes(collect_problems(s, HealthState(env={})))
    dep = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_DEPLOYMENT="1",
    )
    assert "instance_label_missing" not in _codes(
        collect_problems(dep, HealthState(instance_label="", env={}))
    )


def test_worker_lease_absent_is_info_and_explains_off_by_design(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    web = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_BACKGROUND_WORKERS="off",
    )
    p = _by_code(
        collect_problems(web, HealthState(worker_lease_held=False, env={})), "workers_lease_absent"
    )
    assert p.severity == "info" and p.source == "workers"
    assert "LOOM_BACKGROUND_WORKERS=off" in p.message
    assert derive_status(True, [p]) == "ok"
    auto = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_DEPLOYMENT="1",
    )
    p2 = _by_code(
        collect_problems(auto, HealthState(worker_lease_held=False, env={})), "workers_lease_absent"
    )
    assert "another process" in p2.message
    branch = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake"
    )
    p3 = _by_code(
        collect_problems(branch, HealthState(worker_lease_held=False, env={})),
        "workers_lease_absent",
    )
    assert "outside the deployment" in p3.message
    assert "workers_lease_absent" not in _codes(
        collect_problems(auto, HealthState(worker_lease_held=True, env={}))
    )


def test_a_split_deployment_whose_workers_hold_the_lease_reports_no_absence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The web container runs no workers by design; a workers container holds a fresh lease.
    web = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_BACKGROUND_WORKERS="off",
    )
    held_elsewhere = HealthState(worker_lease_held=False, worker_lease_holder_live=True, env={})
    assert "workers_lease_absent" not in _codes(collect_problems(web, held_elsewhere))


@pytest.mark.parametrize(
    ("env", "in_fix", "not_in_fix"),
    [
        # A web replica: start the workers container.
        ({"LOOM_BACKGROUND_WORKERS": "off"}, "Start the workers container", "to run them here"),
        # Every replica runs auto in the deployment and stands aside: no container to start.
        ({"LOOM_DEPLOYMENT": "1"}, "workers_leader.reason", "workers container"),
        # A branch server runs none under auto and never joins the deployment.
        ({}, "On a shared one, check the deployment's workers process", "LOOM_DEPLOYMENT=1"),
    ],
)
def test_no_live_workers_lease_anywhere_is_a_warning(
    monkeypatch: pytest.MonkeyPatch, env: dict[str, str], in_fix: str, not_in_fix: str
) -> None:
    s = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake", **env
    )
    nobody = HealthState(worker_lease_held=False, worker_lease_holder_live=False, env={})
    p = _by_code(collect_problems(s, nobody), "workers_lease_absent")
    assert p.severity == "warn" and "No process holds a live workers lease" in p.message
    assert in_fix in p.fix and not_in_fix not in p.fix


def test_a_branch_server_beside_a_live_deployment_lease_reports_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    branch = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake"
    )
    live = HealthState(worker_lease_held=False, worker_lease_holder_live=True, env={})
    assert "workers_lease_absent" not in _codes(collect_problems(branch, live))


def test_a_web_replica_without_a_lease_read_is_told_to_start_the_workers_container(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    web = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="fake-ngram-1024",
        LOOM_LLM_PROVIDER="fake",
        LOOM_BACKGROUND_WORKERS="off",
    )
    p = _by_code(
        collect_problems(web, HealthState(worker_lease_held=False, env={})), "workers_lease_absent"
    )
    assert p.severity == "info" and p.fix.startswith("Start the workers container")


def test_a_branch_server_without_a_lease_read_is_told_to_run_its_own_workers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    branch = _settings(
        monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake"
    )
    p = _by_code(
        collect_problems(branch, HealthState(worker_lease_held=False, env={})),
        "workers_lease_absent",
    )
    assert p.severity == "info" and "set LOOM_BACKGROUND_WORKERS=on to run them here" in p.fix


def test_problems_are_sorted_worst_first_and_serialise(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake")
    problems = collect_problems(
        s, HealthState(pending_migrations=("1000_a.sql",), worker_lease_held=False, env={})
    )
    assert [p.severity for p in problems] == ["error", "warn", "warn", "info"]
    d = problems[0].as_dict()
    assert set(d) == {"code", "severity", "message", "fix", "source"}
    json.dumps(d)


def test_every_fix_is_one_imperative_sentence_naming_a_knob(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_MODEL="text-embedding-3-small",
        LOOM_EMBEDDING_DIM="1024",
        LOOM_LLM_PROVIDER="openai",
        LOOM_AUTH_REQUIRED="true",
        LOOM_JWT_SECRET=DEV_JWT_SECRET,
        LOOM_BACKGROUND_WORKERS="off",
    )
    state = HealthState(
        probed_dim=1536,
        provider_status={
            "degraded": True,
            "providers": {"openai:responses": {"failing": True, "last_error": "500"}},
        },
        pending_migrations=("1000_a.sql",),
        worker_lease_held=False,
        instance_label="",
        env={},
    )
    problems = collect_problems(s, state)
    assert len(problems) >= 8
    for p in problems:
        assert p.fix[0].isupper() and p.fix.endswith("."), p.fix
        assert re.search(
            r"LOOM_[A-Z_]+|[A-Z]+_API_KEY|`loom [a-z-]+`|loom-<colour>-workers|openssl", p.fix
        ), p.fix


def test_derive_status_ch_down_wins() -> None:
    assert derive_status(False, []) == "degraded"
    assert derive_status(True, []) == "ok"
    assert derive_status(True, [Problem("x", "warn", "m", "Set X.")]) == "ok"
    assert derive_status(True, [Problem("x", "error", "m", "Set X.")]) == "degraded"


def test_clickhouse_down_is_the_problem_a_degraded_status_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an outage lists only the warnings it does not cause: `status` is
    degraded and the list must say why."""
    s = _settings(monkeypatch, LOOM_EMBEDDING_MODEL="fake-ngram-1024", LOOM_LLM_PROVIDER="fake")
    down = collect_problems(s, HealthState(ch_ok=False, ch_error="OperationalError", env={}))
    found = _by_code(down, "clickhouse_unreachable")
    assert (found.severity, down[0].code) == ("error", "clickhouse_unreachable")
    assert "OperationalError" in found.message and "LOOM_CH_HOST" in found.fix
    for state in (HealthState(ch_ok=True, env={}), HealthState(env={})):
        assert "clickhouse_unreachable" not in _codes(collect_problems(s, state))


def test_a_busy_clickhouse_is_not_told_it_is_down(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a ping refused for a busy pool, a slow statement, a memory shortage or
    ClickHouse's query limit reads as an outage of every write, or sends the operator only
    to the host setting. The pool is each process's own."""
    s = _settings(monkeypatch)
    busy = _by_code(
        collect_problems(s, HealthState(ch_ok=False, ch_error="OVERLOADED", env={})),
        "clickhouse_unreachable",
    )
    assert busy.message.startswith("ClickHouse did not answer this server's ping (OVERLOADED):")
    assert "every read and write" not in busy.message
    assert "OVERLOADED or BACKEND_TIMEOUT usually means it is up and busy" in busy.fix
    assert "every pooled connection of this process is taken (LOOM_CH_POOL_MAXSIZE)" in busy.fix
    assert "code 202" in busy.fix and "ClickHouse's line names which" in busy.fix
    assert (
        "'Requests fail with BACKEND_TIMEOUT or OVERLOADED' in docs/operations/troubleshooting.md"
        in busy.fix
    )


# --- /v1/health -------------------------------------------------------------


@pytest.fixture
def health_client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    import server.main as main_module
    from server.settings import settings

    class _StubCH:
        async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
            return {"one": 1}

    monkeypatch.setattr("server.core.ch.get_client", lambda: _StubCH())
    # `status` reads the breaker and the boot snapshot;
    # start from a clean process, whatever earlier tests recorded.
    from server.observability import provider_health

    provider_health.reset()
    monkeypatch.setattr(boot, "SKIPPED_PENDING_MIGRATIONS", ())
    for var in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(settings, "embedding_model", "fake-ngram-1024")
    monkeypatch.setattr(settings, "embedding_dim", 1024)
    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(settings, "require_real_providers", False)
    monkeypatch.setattr("server.embedding.embedder._probed_dim", None)
    return TestClient(main_module.app)


def test_health_carries_problems_and_stays_ok_on_the_stock_stack(
    health_client: TestClient,
) -> None:
    body = health_client.get("/v1/health").json()
    codes = {p["code"] for p in body["problems"]}
    assert {"fake_embedder", "fake_llm"} <= codes
    errors = [p for p in body["problems"] if p["severity"] == "error"]
    assert body["status"] == "ok", errors
    assert not errors, errors
    for p in body["problems"]:
        assert set(p) == {"code", "severity", "message", "fix", "source"}
    # Every problem field is there.
    for key in (
        "fake_embedding",
        "fake_llm",
        "providers_degraded",
        "providers",
        "embedding_dim_mismatch",
        "llm_provider",
        "llm_model",
    ):
        assert key in body, key
    assert body["fake_llm"] is True and body["fake_embedding"] is True
    assert body["version"] == __version__


def test_a_clickhouse_outage_answers_503_naming_it_first(
    health_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _Down:
        async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
            raise ConnectionRefusedError("refused")

    monkeypatch.setattr("server.core.ch.get_client", lambda: _Down())
    r = health_client.get("/v1/health")
    assert r.status_code == 503
    body = r.json()
    assert body["status"] == "degraded"
    assert body["problems"][0]["code"] == "clickhouse_unreachable"
    assert body["ch_error"] in body["problems"][0]["message"]


def test_health_degraded_under_require_real_providers(
    health_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "require_real_providers", True)
    r = health_client.get("/v1/health")
    assert r.status_code == 200  # the HTTP code stays ClickHouse-only
    body = r.json()
    assert body["status"] == "degraded"
    assert {
        p["severity"] for p in body["problems"] if p["code"] in ("fake_embedder", "fake_llm")
    } == {"error"}


def test_health_degraded_on_dim_mismatch(
    health_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("server.embedding.embedder._probed_dim", 1536)
    body = health_client.get("/v1/health").json()
    assert body["embedding_dim_mismatch"] is True
    assert body["status"] == "degraded"
    p = next(p for p in body["problems"] if p["code"] == "embedding_dim_mismatch")
    assert "LOOM_EMBEDDING_DIM=1536" in p["fix"]


def test_health_likely_cause_depends_on_the_embedder_only(
    health_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A fake LLM with a real embedder is not blamed as a missing OpenAI key;
    calibration probes the embedder, so only the embedder can be the cause."""
    from server.memory.app import embedder_calibration
    from server.settings import settings

    monkeypatch.setattr(embedder_calibration, "get_calibration", lambda: None)
    body = health_client.get("/v1/health").json()
    assert body["adaptive_thresholds"]["likely_cause"] == "no embedder that embeds by meaning"

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-small")
    # The embedder's key is set (without it nothing embeds).
    monkeypatch.setattr("server.embedding.embedder.provider_key", lambda p: "key")
    body = health_client.get("/v1/health").json()
    assert body["fake_embedding"] is False
    assert body["fake_llm"] is True
    assert body["adaptive_thresholds"]["likely_cause"] == "probe error — check boot logs"


def test_a_keyed_embedder_without_its_key_is_degraded_with_no_semantic_embedder(
    health_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nothing embeds then: `fake_embedding` (no search by meaning, which the plugins'
    gap line reads) and `providers_degraded` are true, and the problem is an error."""
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-small")
    monkeypatch.setattr("server.embedding.embedder.provider_key", lambda p: "")
    monkeypatch.setattr("server.embedding.embedder.gateway.keyless", lambda: False)
    body = health_client.get("/v1/health").json()
    assert body["fake_embedding"] is True and body["providers_degraded"] is True
    assert body["status"] == "degraded"
    missing = next(p for p in body["problems"] if p["code"] == "embedder_key_missing")
    assert missing["severity"] == "error"


def test_a_local_embedder_without_fastembed_is_degraded_with_no_semantic_embedder(
    health_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
) -> None:
    """Building it raises ImportError, so nothing embeds, as for a missing key."""
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_model", "local")
    fastembed_installed(False)
    body = health_client.get("/v1/health").json()
    assert body["fake_embedding"] is True and body["providers_degraded"] is True
    lacking = next(p for p in body["problems"] if p["code"] == "local_embedder_extra_missing")
    assert lacking["severity"] == "error"


@pytest.mark.parametrize("llm", [True, False], ids=["with-llm", "embedding-only"])
def test_a_saved_configuration_that_saves_its_key_empty_is_named_on_health(
    health_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    apply_saved_configuration: Callable[..., None],
    llm: bool,
) -> None:
    """A server that applied a saved configuration, with an LLM or without one, names that
    configuration, with the fix `loom doctor` prints: the environment's key does not
    replace one it saves empty, so setting it there would change nothing. Fails with the
    problem graded as if the environment had set the served embedder, and in its
    embedding-only case with a saved configuration told apart by the LLM's source."""
    from server.embedding.embedder import KeysMissing, SavedEmbedder, saved_embedder_gap

    monkeypatch.setattr("server.embedding.embedder.gateway.keyless", lambda: False)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-env-not-real")
    apply_saved_configuration(
        {"provider": "openai", "model": "text-embedding-3-large", "dimensions": 3072},
        {"openai": ""},
        llm=llm,
    )
    body = health_client.get("/v1/health").json()
    [missing] = [p for p in body["problems"] if p["code"] == "embedder_key_missing"]
    gap = saved_embedder_gap(
        SavedEmbedder("text-embedding-3-large", KeysMissing(("OPENAI_API_KEY",)), saved_empty=True)
    )
    assert gap is not None
    assert missing["severity"] == "error" and missing["fix"] == gap[2]
    assert missing["message"].startswith(
        "The configuration saved in Settings → Models & keys serves text-embedding-3-large, "
        "which needs OPENAI_API_KEY, and that configuration saves an empty OPENAI_API_KEY"
    )


def test_health_lists_out_of_date_gaps_as_counts_at_info(
    health_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`/v1/health` answers anyone: the gaps carry counts, never a repository or a forge
    host, and as `info` they leave `status` alone and raise no dashboard banner."""
    from server.memory.app import event_coverage_gaps

    rows = (
        {
            "cause": "forge_unsupported",
            "word": "unavailable",
            "reason": "{host} remotes have no PR history in Loom",
            "hosts": ("git.example.internal",),
            "setting": "",
            "action": "nothing to do",
            "names": ("git.example.internal/o/u",),
        },
        {
            "cause": "pr_history_off",
            "word": "unavailable",
            "reason": "PR history is off",
            "hosts": (),
            "setting": "LOOM_CODE_PR_HISTORY_ENABLED=true",
            "action": "",
            "names": ("github.com/o/r", "github.com/o/s"),
        },
    )
    monkeypatch.setattr(event_coverage_gaps, "gaps", lambda: rows)
    body = health_client.get("/v1/health").json()
    gaps = {p["code"]: p for p in body["problems"] if p["code"].startswith("out_of_date_checks_")}
    assert set(gaps) == {
        "out_of_date_checks_forge_unsupported",
        "out_of_date_checks_pr_history_off",
    }
    assert {p["severity"] for p in gaps.values()} == {"info"}
    assert body["status"] == "ok"
    assert "example.internal" not in json.dumps(gaps) and "o/r" not in json.dumps(gaps)
    assert gaps["out_of_date_checks_pr_history_off"]["message"] == (
        "unavailable: out-of-date checks — 2 repositories whose memories name a PR or issue: "
        "PR history is off"
    )
    assert gaps["out_of_date_checks_pr_history_off"]["fix"] == (
        "the Loom operator sets LOOM_CODE_PR_HISTORY_ENABLED=true"
    )


# --- loom doctor -----------------------------------------------------------


def test_doctor_prints_the_same_problem_list(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli.doctor import _cmd_doctor
    from server.settings import settings
    from tests.unit.test_cli_doctor import _passing_httpx_client

    monkeypatch.setattr("httpx.Client", _passing_httpx_client)
    monkeypatch.setattr(settings, "jwt_secret", "test-secret")
    monkeypatch.setattr(settings, "embedding_model", "fake-ngram-1024")
    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(settings, "require_real_providers", False)
    rc = _cmd_doctor(argparse.Namespace())
    out = capsys.readouterr().out
    assert rc == 0
    assert (
        "[WARN]  problem:fake_llm" in out
        and "Fix: Choose an LLM in Settings → Models & keys" in out
    )
    assert "[WARN]  problem:fake_embedder" in out
    # Same list as /v1/health: the doctor's codes are the collector's codes.
    expected = {p.code for p in collect_problems(settings, HealthState())}
    printed = set(re.findall(r"\[(?:PASS|WARN|FAIL)\]  problem:(\S+)", out))
    assert printed == expected


def test_doctor_fails_on_an_error_problem(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli.doctor import _cmd_doctor
    from server.settings import settings
    from tests.unit.test_cli_doctor import _passing_httpx_client

    monkeypatch.setattr("httpx.Client", _passing_httpx_client)
    monkeypatch.setattr(settings, "jwt_secret", "test-secret")
    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(settings, "require_real_providers", True)
    rc = _cmd_doctor(argparse.Namespace())
    out = capsys.readouterr().out
    assert rc == 1
    assert "[FAIL]  problem:fake_llm" in out


def test_doctor_json_emits_checks_and_problems(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli.doctor import _cmd_doctor
    from server.settings import settings
    from tests.unit.test_cli_doctor import _passing_httpx_client

    monkeypatch.setattr("httpx.Client", _passing_httpx_client)
    monkeypatch.setattr(settings, "jwt_secret", "test-secret")
    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(settings, "require_real_providers", False)
    rc = _cmd_doctor(argparse.Namespace(json=True))
    body = json.loads(capsys.readouterr().out)
    assert rc == 0 and body["ok"] is True
    assert {c["name"] for c in body["checks"]} >= {
        "python_version",
        "settings_load",
        "problem:fake_llm",
    }
    fake_llm = next(p for p in body["problems"] if p["code"] == "fake_llm")
    assert fake_llm["severity"] == "warn" and "LOOM_LLM_PROVIDER=openai" in fake_llm["fix"]


def test_doctor_cli_accepts_json_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.cli as cli
    from server.cli import app

    seen: dict[str, bool] = {}

    def fake_doctor(args: argparse.Namespace) -> int:
        seen["json"] = bool(args.json)
        return 0

    monkeypatch.setattr(app, "_cmd_doctor", fake_doctor)
    assert cli.main(["doctor", "--json"]) == 0
    assert seen == {"json": True}


# --- exposure: a non-loopback bind, forwarded headers, CORS ----------------

_EXPOSURE = {
    "public_base_url_missing",
    "insecure_bind_auth_off",
    "insecure_bind_dev_secret",
    "trusted_proxies_any",
    "cors_wildcard",
}


def test_a_loopback_bind_reports_no_exposure(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(monkeypatch, LOOM_JWT_SECRET=DEV_JWT_SECRET)
    assert not _EXPOSURE & set(_codes(collect_problems(s, HealthState(env={}))))
    # MCP open mode and a short secret are a reachable server's problems only
    s = _settings(monkeypatch, LOOM_MCP_AUTH_MODE="open", LOOM_JWT_SECRET="a" * 16)
    codes = set(_codes(collect_problems(s, HealthState(env={}))))
    assert not codes & {"insecure_bind_mcp_open", "insecure_bind_weak_key"}


def test_a_reachable_bind_without_safeguards_reports_each(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(
        monkeypatch,
        LOOM_BIND_HOST="0.0.0.0",
        LOOM_JWT_SECRET=DEV_JWT_SECRET,
        LOOM_TRUSTED_PROXIES="*",
        LOOM_CORS_ORIGINS="*",
    )
    problems = collect_problems(s, HealthState(env={}))
    assert _EXPOSURE <= set(_codes(problems))
    assert _by_code(problems, "insecure_bind_auth_off").severity == "error"
    assert _by_code(problems, "trusted_proxies_any").severity == "warn"


def test_allow_insecure_downgrades_the_bind_problems_to_warn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(
        monkeypatch,
        LOOM_BIND_HOST="0.0.0.0",
        LOOM_JWT_SECRET=DEV_JWT_SECRET,
        LOOM_PUBLIC_BASE_URL="https://loom.example",
        LOOM_ALLOW_INSECURE="1",
    )
    problems = collect_problems(s, HealthState(env={}))
    assert "public_base_url_missing" not in _codes(problems)
    assert _by_code(problems, "insecure_bind_auth_off").severity == "warn"
    assert _by_code(problems, "insecure_bind_dev_secret").severity == "warn"


def test_participants_a_reconfiguration_would_wait_on_are_a_warn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(monkeypatch)
    assert "provider_participants_stale" not in _codes(collect_problems(s, HealthState()))
    assert "provider_participants_stale" not in _codes(
        collect_problems(s, HealthState(stale_participants=()))
    )
    stale = ({"participant_id": "p-1", "reason": "queries_running", "heartbeat_at": "x"},)
    found = _by_code(
        collect_problems(s, HealthState(stale_participants=stale)), "provider_participants_stale"
    )
    assert found.severity == "warn" and "p-1 (queries_running)" in found.message
    assert "loom participant retire" in found.fix
    assert "Where a stopped participant can be retired" in found.fix


def test_a_full_sign_in_table_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.observability.problems import HealthState, _oauth_claim_problems

    on = _settings(monkeypatch, LOOM_OAUTH_ENABLED="true")
    assert _oauth_claim_problems(on, HealthState()) == []
    off = _settings(monkeypatch, LOOM_OAUTH_ENABLED="false", LOOM_AUTH_REQUIRED="false")
    assert _oauth_claim_problems(off, HealthState(oauth_signin_state_full=True)) == []
    (full,) = _oauth_claim_problems(on, HealthState(oauth_signin_state_full=True))
    assert full.code == "oauth_signin_state_full"


def test_native_assistant_configuration_failures_remain_visible(monkeypatch):
    from server.assistant.app import service
    from server.settings import settings

    configured = _settings(monkeypatch)
    monkeypatch.setattr(settings, "assistant_enabled", False)
    ok, error = service.assistant_state()
    assert "assistant_service_failing" not in _codes(
        collect_problems(configured, HealthState(env={}, assistant_ok=ok, assistant_error=error))
    )
    failed = HealthState(env={}, assistant_ok=False, assistant_error="provider_key_missing")
    assert "assistant_service_failing" in _codes(collect_problems(configured, failed))


@pytest.mark.parametrize(
    ("revocation_age_s", "keyring_loaded", "reason"),
    [
        (10.0, True, ""),
        (900.0, True, "revocation_list_unready"),
        (10.0, False, "signing_keyring_unready"),
    ],
)
def test_with_auth_off_stale_token_state_raises_the_assistant_problem(
    monkeypatch: pytest.MonkeyPatch, revocation_age_s: float, keyring_loaded: bool, reason: str
) -> None:
    from server.assistant.app import service
    from server.auth import keyring, revocation
    from server.settings import settings

    monkeypatch.setattr(settings, "assistant_enabled", True)
    monkeypatch.setattr(settings, "assistant_provider", "fake")
    monkeypatch.setattr(settings, "assistant_model", "")
    monkeypatch.setattr(settings, "assistant_answer_ceiling_usd", 0.03)
    monkeypatch.setattr(settings, "jwt_revocation_max_stale_seconds", 600.0)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _: False)
    monkeypatch.setattr(revocation, "loaded", lambda: True)
    monkeypatch.setattr(revocation, "snapshot_age_seconds", lambda: revocation_age_s)
    monkeypatch.setattr(keyring, "loaded", lambda: keyring_loaded)
    monkeypatch.setattr(keyring, "snapshot_age_seconds", lambda: 10.0)
    ok, error = service.assistant_state()
    state = HealthState(env={}, assistant_ok=ok, assistant_error=error)
    problems = collect_problems(_settings(monkeypatch), state)
    if not reason:
        assert "assistant_service_failing" not in _codes(problems)
        return
    found = _by_code(problems, "assistant_service_failing")
    assert found.severity == "warn" and found.message.endswith(reason)
    assert "revocation_list_unready clears once this process next reads loom.revoked_tokens" in (
        found.fix
    )
    assert "signing_keyring_unready once it reads loom.signing_keys" in found.fix


def test_the_assistant_fix_names_every_reason_configuration_error_gives(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Read from the function's source, so a reason added later fails until the fix names it.
    # A disabled assistant (not_configured) raises no problem, so the fix need not name it.
    from server.assistant.app import service as assistant_service

    source = inspect.getsource(assistant_service.configuration_error)
    reasons = set(re.findall(r'return "([a-z_]+)"', source)) - {"not_configured"}
    reasons |= assistant_service.TOKEN_STATE_REASONS
    assert {"budget_required", "bedrock_requires_direct_route"} <= reasons
    state = HealthState(env={}, assistant_ok=False, assistant_error="budget_required")
    found = _by_code(collect_problems(_settings(monkeypatch), state), "assistant_service_failing")
    assert [r for r in sorted(reasons) if r not in found.fix] == []
    assert "LOOM_ASSISTANT_ANSWER_CEILING_USD above zero" in found.fix
    assert "LOOM_ASSISTANT_PROVIDER to anthropic or openai, or to local with" in found.fix


@pytest.mark.parametrize(("live", "shown"), [(True, None), (False, "warn")])
def test_health_and_its_gauge_show_the_lease_the_beat_read(
    monkeypatch: pytest.MonkeyPatch, live: bool, shown: str | None
) -> None:
    import server.core.ch as ch_mod
    from server import health
    from server.workers import leader

    class _Up:
        async def query_one(self, *a: Any, **k: Any) -> Any:
            return {"one": 1}

    monkeypatch.setattr(leader, "_CURRENT", leader.SupervisorLease("off"))
    monkeypatch.setattr(leader, "_holder_read", (time.monotonic(), live))
    monkeypatch.setattr(ch_mod, "get_client", lambda: _Up())
    anonymous = Request({"type": "http", "headers": []})
    body = asyncio.run(health.health(anonymous, Response()))
    for problems in (body["problems"], health.health_problems()):
        severities = [p["severity"] for p in problems if p["code"] == "workers_lease_absent"]
        assert severities == ([shown] if shown else [])


def test_document_anchors_behind_is_a_warning_naming_where_to_look(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repositories whose document anchors trail their indexed head are one warning, a
    count only (health answers anyone), with the fix that names the worker's status and
    the concurrency setting; none trailing (or not read: None) is no problem."""
    s = _settings(monkeypatch)
    for unread in (None, 0):
        problems = collect_problems(s, HealthState(env={}, document_anchors_behind=unread))
        assert "document_anchors_behind" not in _codes(problems)
    p = _by_code(
        collect_problems(s, HealthState(env={}, document_anchors_behind=2)),
        "document_anchors_behind",
    )
    assert (p.severity, p.source) == ("warn", "workers")
    assert p.message.startswith("The document anchors of 2 repositories have trailed")
    assert "workers.status" in p.fix and "LOOM_CODE_DOC_ANCHORS_FOLLOW_CONCURRENCY" in p.fix
    one = _by_code(
        collect_problems(s, HealthState(env={}, document_anchors_behind=1)),
        "document_anchors_behind",
    )
    assert "of 1 repository have" in one.message


_AUDIT_TAIL = ": each operation succeeded and its row may be missing from the audit log."


def test_audit_rows_a_process_could_not_write_are_a_warn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fail-open audit write that raised leaves only this process's count: without the
    problem, nothing on the banner or in the doctor says the audit log may lack a row."""
    s = _settings(monkeypatch)
    problems = collect_problems(s, HealthState(audit_dropped={"namespace.register": 1}, env={}))
    assert _codes(problems).count("audit_writes_dropped") == 1
    p = _by_code(problems, "audit_writes_dropped")
    assert (p.severity, p.source) == ("warn", "runtime")
    assert p.message == (
        "This process could not write 1 audit row since it started (namespace.register 1)"
        + _AUDIT_TAIL
    )
    assert "`audit.emit`" in p.fix and "system.asynchronous_insert_log" in p.fix
    # The operations succeeded and the deployment serves: a past loss fails no health gate.
    assert derive_status(True, [p]) == "ok"


def test_no_audit_problem_before_boot_or_with_nothing_dropped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The doctor's process is not a server (None), and a server that lost no row reports
    none: a warning on every healthy process would be read past."""
    s = _settings(monkeypatch)
    for state in (
        HealthState(env={}),
        HealthState(audit_dropped={}, env={}),
        HealthState(audit_dropped={"memory.set": 0}, env={}),
    ):
        assert "audit_writes_dropped" not in _codes(collect_problems(s, state))


def test_the_audit_problem_names_five_event_types_and_counts_them_all(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One problem whatever the number of event types, so its code is one fixed string:
    most rows first, five named, the total over all of them, a tie by event type."""
    s = _settings(monkeypatch)
    dropped = {
        "skill.save": 2,
        "blacklist.add": 1,
        "memory.pin": 12,
        "namespace.register": 3,
        "memory.set": 20,
        "audit.list": 1,
        "grants.create": 5,
    }
    problems = collect_problems(s, HealthState(audit_dropped=dropped, env={}))
    assert _codes(problems).count("audit_writes_dropped") == 1
    assert _by_code(problems, "audit_writes_dropped").message == (
        "This process could not write 44 audit rows since it started (memory.set 20, "
        "memory.pin 12, grants.create 5, namespace.register 3, skill.save 2, …)" + _AUDIT_TAIL
    )
    tied = {"memory.set": 2, "skill.save": 3, "grants.create": 2}
    message = _by_code(
        collect_problems(s, HealthState(audit_dropped=tied, env={})), "audit_writes_dropped"
    ).message
    assert "7 audit rows" in message
    assert "(skill.save 3, grants.create 2, memory.set 2)" in message


_EMB = "http://emb.internal:8080/v1"


def _endpoint_problems(s: Settings, **state: Any) -> list[Problem]:
    return [
        p
        for p in collect_problems(s, HealthState(env={}, **state))
        if p.code == "model_endpoint_insecure"
    ]


def test_a_plain_http_model_endpoint_is_named_by_its_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Restricted content is held from it, so the banner says which setting to fix; the
    host is deployment detail, named only where `endpoint_names` allows."""
    s = _settings(monkeypatch, LOOM_EMBEDDING_BASE_URL=_EMB)
    (anyone,) = _endpoint_problems(s)
    assert (anyone.severity, anyone.source) == ("warn", "settings")
    assert anyone.message == (
        "`embedding_base_url` is plain HTTP; restricted content is held from it."
    )
    assert "emb.internal" not in anyone.message + anyone.fix
    assert 'model_endpoint_insecure_allowed \'{"<host>": "<reason>"}\'' in anyone.fix
    (admin,) = _endpoint_problems(s, endpoint_names="hosts")
    assert admin.message.startswith("`embedding_base_url` (emb.internal) is plain HTTP")
    assert '\'{"emb.internal": "<reason>"}\'' in admin.fix
    # A held send serves on: the deployment is not degraded by it.
    assert derive_status(True, [anyone]) == "ok"


def test_an_allowed_model_endpoint_is_info_with_its_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(
        monkeypatch,
        LOOM_EMBEDDING_BASE_URL=_EMB,
        LOOM_MODEL_ENDPOINT_INSECURE_ALLOWED='{"emb.internal": "lab model server"}',
    )
    (admin,) = _endpoint_problems(s, endpoint_names="hosts")
    assert admin.severity == "info"
    assert admin.message.endswith("restricted content may go to it, allowed: lab model server.")
    (anyone,) = _endpoint_problems(s)
    assert anyone.message.endswith("allowed with a reason.")
    assert "lab model server" not in anyone.message


def test_the_local_model_root_counts_only_while_it_is_a_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Model calls or the assistant, which sends every turn to it."""
    url = "http://models.internal:11434/v1"
    assert _endpoint_problems(_settings(monkeypatch, LOOM_LOCAL_LLM_BASE_URL=url)) == []
    local = _settings(
        monkeypatch, LOOM_LOCAL_LLM_BASE_URL=url, LOOM_LLM_PROVIDER="local", LOOM_LLM_MODEL="m"
    )
    (p,) = _endpoint_problems(local)
    assert p.message.startswith("`local_llm_base_url` is plain HTTP")
    assistant = _settings(
        monkeypatch,
        LOOM_LOCAL_LLM_BASE_URL=url,
        LOOM_ASSISTANT_PROVIDER="local",
        LOOM_ASSISTANT_MODEL="m",
    )
    assert assistant.llm_provider != "local"
    (p,) = _endpoint_problems(assistant)
    assert p.message.startswith("`local_llm_base_url` is plain HTTP")
    # The default local root is loopback, which needs no allowance.
    monkeypatch.delenv("LOOM_LOCAL_LLM_BASE_URL")
    default = _settings(monkeypatch, LOOM_LLM_PROVIDER="local", LOOM_LLM_MODEL="m")
    assert default.local_llm_base_url.startswith("http://localhost:")
    assert _endpoint_problems(default) == []


def test_a_host_called_with_no_key_is_a_runtime_problem(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only a running server knows a call went out with no key; a loopback host or one
    called securely raises nothing."""
    s = _settings(monkeypatch, LOOM_RERANK_ENDPOINTS_JSON='{"gw": "https://rerank.internal/v1"}')
    seen = {"rerank.internal": "keyless", "localhost": "plain_http", "api.example": "ok"}
    (p,) = _endpoint_problems(s, model_endpoints_seen=seen)
    assert (p.severity, p.source) == ("warn", "runtime")
    assert p.message == (
        "`rerank_endpoints_json[gw]` was called with no key; restricted content is held from it."
    )
    # Hosts no setting names read alike without their names: one line for both.
    other = {"a.internal": "keyless", "b.internal": "keyless"}
    (unnamed,) = _endpoint_problems(s, model_endpoints_seen=other)
    assert unnamed.message.startswith("A model endpoint was called with no key")
    assert len(_endpoint_problems(s, model_endpoints_seen=other, endpoint_names="hosts")) == 2


def test_a_closed_sql_surface_is_a_warning_that_names_its_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = _settings(monkeypatch)
    for closed in (None, ""):
        problems = collect_problems(s, HealthState(env={}, sql_surface_closed=closed))
        assert "sql_surface_unprovisioned" not in _codes(problems)
    state = HealthState(env={}, sql_surface_closed="the role holds CREATEROLE")
    problem = _by_code(collect_problems(s, state), "sql_surface_unprovisioned")
    assert problem.severity == "warn" and problem.message.endswith("the role holds CREATEROLE")
    assert "`loom migrate`" in problem.fix
