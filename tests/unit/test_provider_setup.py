"""The onboarding contract never selects fake embeddings, and a local one only by name."""

import pytest
from pydantic import ValidationError

from server.insights.api.models_provider_setup import EmbeddingSetup, LLMSetup, ProviderSetupInput
from server.insights.domain.provider_setup import llm_setup_settings


@pytest.mark.parametrize("provider", ["fake", "anthropic", "", "voyage"])
def test_embedding_setup_rejects_unsupported_providers(provider: str) -> None:
    with pytest.raises(ValidationError):
        EmbeddingSetup.model_validate({"provider": provider, "model": "test-model"})


@pytest.mark.parametrize("provider", ["openai", "gemini"])
def test_embedding_setup_accepts_hosted_providers(provider: str) -> None:
    setup = EmbeddingSetup.model_validate({"provider": provider, "model": " test-model "})
    assert setup.model == "test-model"
    assert setup.dimensions == 3072


@pytest.mark.parametrize(
    ("model", "width"),
    [
        ("local", 384),
        ("local:bge-base", 768),
        ("local:minilm", 384),
        ("local:qwen3-0.6b", 1024),
        ("local:arctic-m-v2", 768),
    ],
)
def test_a_named_local_model_takes_its_own_width(model: str, width: int) -> None:
    # The width sent is the one the form last showed; the model's own wins.
    setup = EmbeddingSetup.model_validate({"provider": "local", "model": model, "dimensions": 3072})
    assert (setup.model, setup.dimensions) == (model, width)


@pytest.mark.parametrize(
    "body",
    [
        {"model": "test-model"},
        {"model": "local:bge-large"},
        {"model": "local:"},
        {"model": "local", "base_url": "http://127.0.0.1:8080/v1"},
        {"model": "local", "send_dimensions": True},
    ],
)
def test_a_local_embedding_names_a_known_model_and_no_endpoint(body: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        EmbeddingSetup.model_validate({"provider": "local", **body})


def test_compatible_provider_requires_explicit_endpoint() -> None:
    with pytest.raises(ValidationError):
        EmbeddingSetup(provider="compatible", model="custom")
    setup = EmbeddingSetup(
        provider="compatible",
        model="custom",
        dimensions=768,
        base_url=" https://embedding.example/v1/ ",
    )
    assert setup.base_url == "https://embedding.example/v1"
    assert setup.send_dimensions is False
    wide = setup.model_copy(update={"dimensions": 4096})
    assert EmbeddingSetup.model_validate(wide.model_dump()).dimensions == 4096


@pytest.mark.parametrize(
    "root",
    [
        "",
        "file:///tmp/model",
        "http://user:pwd@localhost/",
        "http://localhost:65536",
        "http://localhost?key=x",
        "https://localhost/#x",
    ],
)
def test_a_local_llm_requires_an_api_root_without_secrets(root: str) -> None:
    with pytest.raises(ValidationError):
        LLMSetup(provider="local", model="test", base_url=root)


def test_only_a_local_llm_takes_an_endpoint() -> None:
    root = "http://[::1]:8080/v1"
    llm = LLMSetup(provider="local", model="test", base_url=f" {root}/ ")
    assert llm.base_url == root
    with pytest.raises(ValidationError):
        LLMSetup(provider="openai", model="test", base_url=root)
    assert "base_url" not in LLMSetup(provider="openai", model="test").model_dump()


def test_a_local_llm_verifies_captures_only_with_an_explicit_verifier() -> None:
    root = "http://localhost:8080/v1"
    setup = LLMSetup(provider="local", model="custom", base_url=root)
    assert setup.verification_models == []
    explicit = LLMSetup(
        provider="local", model="custom", base_url=root, verification_models=["judge"]
    )
    assert explicit.verification_models == ["judge"]


@pytest.mark.parametrize(
    "base_url", ["https://key@example.com", "https://example.com?key=x", "file:///tmp/model"]
)
def test_compatible_endpoint_rejects_unsafe_url_shapes(base_url: str) -> None:
    with pytest.raises(ValidationError):
        EmbeddingSetup(provider="compatible", model="custom", base_url=base_url)


@pytest.mark.parametrize("dimensions", [0, -1, 3073, True, 3.5, "3072"])
def test_embedding_dimensions_are_validated(dimensions: object) -> None:
    with pytest.raises(ValidationError):
        EmbeddingSetup.model_validate(
            {"provider": "openai", "model": "test", "dimensions": dimensions}
        )


def test_provider_keys_are_excluded_from_serialization() -> None:
    setup = ProviderSetupInput.model_validate(
        {
            "llm": {"provider": "anthropic", "model": "claude-test"},
            "embedding": {"provider": "openai", "model": "text-embedding-test"},
            "keys": {"anthropic": "test-secret-value"},
        }
    )
    assert "keys" not in setup.model_dump()
    assert "test-secret-value" not in repr(setup)
    assert "test-secret-value" not in setup.model_dump_json()
    assert setup.keys["anthropic"].get_secret_value() == "test-secret-value"


def test_unknown_job_cannot_change_arbitrary_server_settings() -> None:
    with pytest.raises(ValidationError):
        LLMSetup.model_validate(
            {"provider": "openai", "model": "test", "overrides": {"auth_required": "false"}}
        )


def test_one_model_defaults_keep_verification_enabled() -> None:
    settings = llm_setup_settings("anthropic", "claude-test", {}, None)
    assert settings["llm_model"] == "claude-test"
    assert settings["memory_extract_verify_models"] == "claude-test"
    assert settings["session_brief_llm_model"] == ""
    assert settings["tracker_dupcheck_rerank_model"] == ""
    assert settings["retrieval_judge_model"] == ""
    assert settings["memory_ask_synth_model_cheap"] == ""


def test_advanced_jobs_and_explicit_verifier_disable() -> None:
    settings = llm_setup_settings("openai", "gpt-test", {"code_ask_llm_model": "gpt-other"}, [])
    assert settings["code_ask_llm_model"] == "gpt-other"
    assert settings["memory_extract_verify_models"] == ""
