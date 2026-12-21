"""`embedder_is_fake` says whether the fake n-gram embedder serves (a fake model or
provider), and `no_semantic_embedder` whether nothing embeds by meaning: the fake serves,
the model's provider lacks its key (building it raises `EmbedderKeyMissing`, and no fake
stands in, so the fake's checks, the benchmarks' among them, do not pass it), or the local
embedder lacks `fastembed`."""

from __future__ import annotations

from collections.abc import Callable
from types import SimpleNamespace

import pytest

from server.embedding import embedder
from server.settings import settings


@pytest.mark.parametrize(
    ("model", "provider", "key", "fake"),
    [
        ("fake-ngram-1024", "", "k", True),
        ("text-embedding-3-small", "fake", "k", True),
        ("text-embedding-3-small", "", "k", False),
    ],
)
def test_the_answer_matches_the_embedder_served(
    monkeypatch: pytest.MonkeyPatch, model: str, provider: str, key: str, fake: bool
) -> None:
    monkeypatch.setattr(settings, "embedding_model", model)
    monkeypatch.setattr(settings, "embedding_provider", provider)
    monkeypatch.setattr(embedder, "provider_key", lambda p: key)
    if key:
        monkeypatch.setenv("OPENAI_API_KEY", key)
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    assert embedder.embedder_is_fake() is fake
    assert embedder.no_semantic_embedder() is fake  # with its key, only the fake ranks by text
    served = embedder._served(model)
    assert (type(served).__name__ == "FakeNGramEmbedder") is fake
    assert served.model_name == embedder.served_model_label(model)


@pytest.mark.parametrize(
    ("model", "provider", "env"),
    [
        # At 512 wide: not the catalog's 3072, which the spec's suffix names, nor the
        # fake embedder's own default, 1024.
        ("fake-ngram-3072", "", {}),
        ("Text-Embedding-3-Small", "fake", {}),
        ("local", "", {}),
        ("local:bge-base", "", {}),
        ("text-embedding-3-small", "local", {}),
        ("text-embedding-3-large", "", {"OPENAI_API_KEY": "sk-test-not-real"}),
        ("text-embedding-3-Large", "", {"OPENAI_API_KEY": "sk-test-not-real"}),
        ("gemini-embedding-001", "", {"GEMINI_API_KEY": "test-not-real"}),
        ("gemini-Embedding-001", "", {"GOOGLE_API_KEY": "test-not-real"}),
        ("BAAI/bge-M3", "compatible", {}),
        ("bedrock:cohere.embed-v4:0", "", {}),
        ("bedrock:application-inference-profile/EmbedProfile", "", {}),
    ],
)
def test_the_served_label_is_the_built_embedder_s_model_name(
    monkeypatch: pytest.MonkeyPatch, model: str, provider: str, env: dict[str, str]
) -> None:
    """The commands that embed nothing read `served_model_label(settings.embedding_model)`
    where the others read `get_embedder().model_name`, and both name the same rows. Fails
    when an embedder normalises its spec (its case, a prefix, the fake's width): the two
    reads would then name different rows."""
    import importlib.machinery
    import sys
    import types

    from server.core import provider_keys

    # The local embedder imports `fastembed` when it is built and loads its model on the
    # first embed: a stand-in module, found as an installed package is
    # (`catalog.fastembed_installed`), builds it on a host without the extra.
    fastembed = types.ModuleType("fastembed")
    fastembed.__spec__ = importlib.machinery.ModuleSpec("fastembed", None)
    fastembed.TextEmbedding = object  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fastembed", fastembed)
    for name in ("OPENAI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(provider_keys, "_keys", {})
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    monkeypatch.setattr(settings, "embedding_model", model)
    monkeypatch.setattr(settings, "embedding_provider", provider)
    monkeypatch.setattr(settings, "embedding_dim", 512)  # a width Cohere Embed v4 serves
    monkeypatch.setattr(settings, "embedding_base_url", "https://embeddings.example.com/v1")
    monkeypatch.setattr(embedder, "_cached", None)
    assert embedder.get_embedder().model_name == embedder.served_model_label(model)


@pytest.mark.parametrize(
    ("model", "provider", "keys"),
    [
        ("text-embedding-3-small", "openai", "OPENAI_API_KEY"),
        ("gemini-embedding-001", "gemini", "GEMINI_API_KEY or GOOGLE_API_KEY"),
    ],
)
def test_a_model_without_its_key_raises_and_serves_no_fake(
    monkeypatch: pytest.MonkeyPatch, model: str, provider: str, keys: str
) -> None:
    built: list[str] = []
    monkeypatch.setattr(settings, "embedding_model", model)
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(embedder, "provider_key", lambda p: "")
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    monkeypatch.setattr(embedder, "_build", lambda *a: built.append("built"))
    monkeypatch.setattr(embedder, "_cached", None)
    assert embedder.no_semantic_embedder() is True
    assert embedder.embedder_is_fake() is False  # nothing serves, the fake neither
    with pytest.raises(embedder.EmbedderKeyMissing) as raised:
        embedder.get_embedder()
    assert f"LOOM_EMBEDDING_MODEL={model} needs {keys}, which is not set" in raised.value.message
    assert "LOOM_EMBEDDING_MODEL=local" in raised.value.message
    # Answered as a coded configuration refusal, never a 500.
    assert raised.value.code == "PROVIDER_REFUSED" and raised.value.status_code == 503
    assert raised.value.extra == {"provider": provider, "model": model}
    assert built == [] and embedder._cached is None


def test_the_first_call_after_the_key_is_installed_builds_the_embedder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core.provider_keys import install_provider_keys

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-small")
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "embedding_dim", 1536)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    monkeypatch.setattr(embedder, "_cached", None)
    with pytest.raises(embedder.EmbedderKeyMissing):
        embedder.get_embedder()
    install_provider_keys({"openai": "sk-test-not-real"})
    try:
        assert type(embedder.get_embedder()).__name__ == "OpenAIEmbedder"
    finally:
        install_provider_keys({})
        embedder.reset()


@pytest.mark.parametrize(("installed", "nothing_embeds"), [(False, True), (True, False)])
@pytest.mark.parametrize(
    ("model", "provider"), [("local", ""), ("text-embedding-3-small", "local")]
)
def test_the_local_embedder_embeds_only_with_fastembed(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    installed: bool,
    nothing_embeds: bool,
    model: str,
    provider: str,
) -> None:
    """Without the package building the local embedder raises ImportError, so nothing
    embeds, as for a missing key; the fake does not serve it either."""
    monkeypatch.setattr(settings, "embedding_model", model)
    monkeypatch.setattr(settings, "embedding_provider", provider)
    fastembed_installed(installed)
    assert embedder.no_semantic_embedder() is nothing_embeds
    assert embedder.embedder_is_fake() is False


@pytest.mark.parametrize("installed", [True, False])
def test_the_local_embedder_and_reranker_read_one_fastembed_check(
    monkeypatch: pytest.MonkeyPatch, installed: bool
) -> None:
    """The local embedder's check is the one the `builtin:local` reranker's boot refusal
    reads (`catalog.fastembed_installed`), so the two cannot disagree on one host. Fails
    with the embedder finding the package on its own."""
    from server.settings import catalog, local_rerank_refusal

    monkeypatch.setattr(catalog, "fastembed_installed", lambda: installed)
    assert (embedder.cannot_embed("local") is None) is installed
    assert (local_rerank_refusal("builtin:local", ("jina-v1-tiny",)) == "") is installed


def test_openai_behind_a_keyless_gateway_needs_no_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(embedder, "provider_key", lambda p: "")
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: True)
    assert embedder.missing_keys("openai") == ()
    # The gateway stands in for OpenAI's key only; Gemini calls go to Google.
    assert embedder.missing_keys("gemini") == ("GEMINI_API_KEY", "GOOGLE_API_KEY")


@pytest.mark.parametrize("provider", ["compatible", "local", "bedrock", "fake"])
def test_a_provider_that_needs_no_key_misses_none(
    monkeypatch: pytest.MonkeyPatch, provider: str
) -> None:
    monkeypatch.setattr(embedder, "provider_key", lambda p: "")
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    assert embedder.missing_keys(provider) == ()


def test_a_model_no_provider_serves_is_not_reported_fake(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "embedding_model", "bge-small")
    monkeypatch.setattr(settings, "embedding_provider", "")
    with pytest.raises(ValueError):
        embedder._served("bge-small")
    assert embedder.embedder_is_fake() is False
    assert embedder.no_semantic_embedder() is False


def test_local_override_shares_the_source_label_without_loading_a_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    built = []

    def build(name: str, provider: str):
        built.append((name, provider))
        return SimpleNamespace(model_name=name)

    monkeypatch.setattr(settings, "embedding_provider", "local")
    monkeypatch.setattr(embedder, "_build", build)
    served = embedder._served("text-embedding-3-small")
    assert built == [("local", "local")]
    assert served.model_name == embedder.served_model_label("text-embedding-3-small") == "local"
