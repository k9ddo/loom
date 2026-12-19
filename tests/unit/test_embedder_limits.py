"""Every embedder states its input limit and counts tokens its own way: `embed_many`
refuses an input past the limit (counted by model) and never cuts it, `embed` cuts a
query to the limit with the truncation mark (counted as a query cut), and a provider's
length answer to a request of one input refuses that input instead of failing as the
provider's error."""

from __future__ import annotations

import json
import sys
import types
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from server.core.token_counter import TRUNCATION_MARK
from server.embedding import _cache, _provider
from server.embedding import embedder as emb
from server.embedding._provider import EmbedderInputTooLarge, length_refusal
from server.embedding.alias import AliasEmbedder
from server.embedding.fake import FakeNGramEmbedder
from server.embedding.prefix import PrefixEmbedder
from server.observability import provider_health
from server.settings import Settings, settings
from tests.unit.embedder_tokens import TokenEmbedder, count_embed_inputs

_URL = "https://embed.example.com/v1/embeddings"
_MARK = TRUNCATION_MARK.strip()  # a query's whitespace is collapsed before it is sent


@pytest.fixture(autouse=True)
def _isolated(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The estimate count (no tiktoken), one attempt a call (retries off), no cache and no
    health state carried between tests."""
    monkeypatch.setattr(_provider, "_encoder", lambda: None)
    monkeypatch.setattr(settings, "upstream_retry_budget_ratio", 0.0)
    monkeypatch.setattr(settings, "embedding_cache_shared", False)
    emb.reset()
    _cache._cache.clear()
    provider_health.reset()
    yield
    emb.reset()
    _cache._cache.clear()
    provider_health.reset()


@pytest.fixture
def counted(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[dict[str, str]]]:
    return count_embed_inputs(monkeypatch)


class _Tokenizer:
    """`tokenizers.Tokenizer`: one id per word, and the two special tokens."""

    loaded: list[str] = []

    @classmethod
    def from_file(cls, path: str) -> _Tokenizer:
        cls.loaded.append(path)
        return cls()

    def no_truncation(self) -> None: ...

    def no_padding(self) -> None: ...

    def encode(self, text: str) -> types.SimpleNamespace:
        return types.SimpleNamespace(ids=[101, *range(len(text.split())), 102])


@pytest.fixture
def local_stubs(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    from server.embedding import local_models

    fastembed = types.ModuleType("fastembed")
    fastembed.TextEmbedding = object  # type: ignore[attr-defined]
    tokenizers = types.ModuleType("tokenizers")
    tokenizers.Tokenizer = _Tokenizer  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fastembed", fastembed)
    monkeypatch.setitem(sys.modules, "tokenizers", tokenizers)
    monkeypatch.setattr(local_models, "tokenizer_dir", lambda alias: tmp_path / alias)


def _built(monkeypatch: pytest.MonkeyPatch, model: str, provider: str) -> Any:
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.setattr(settings, "embedding_dim", 1024)
    monkeypatch.setattr(settings, "embedding_base_url", "https://embed.example.com/v1")
    return emb._build(model, provider)


@pytest.mark.parametrize(
    ("model", "provider", "limit"),
    [
        ("text-embedding-3-small", "openai", 8191),
        ("gemini-embedding-001", "gemini", int(2048 * 0.8)),
        ("cohere.embed-v4:0", "bedrock", int(128_000 * 0.8)),
        ("fake-ngram-8", "fake", 8191),
        ("local:bge-small", "local", 512),
        ("local:bge-base", "local", 512),
        ("local:minilm", "local", 256),
        ("local:qwen3-0.6b", "local", 2048),
        ("local:arctic-m-v2", "local", 512),
        ("embed-model", "compatible", None),
    ],
)
def test_every_embedder_states_its_limit_and_counts_tokens(
    monkeypatch: pytest.MonkeyPatch,
    local_stubs: None,
    model: str,
    provider: str,
    limit: int | None,
) -> None:
    """OpenAI's limit is the stated one, since cl100k is its tokenizer; Gemini's and
    Bedrock's are 0.8 of it; a compatible endpoint with no stated limit has none."""
    monkeypatch.setattr(settings, "embedding_max_input_tokens", 0)
    e = _built(monkeypatch, model, provider)
    assert e.max_input_tokens == limit
    assert _provider.input_token_limit(e) == limit
    assert isinstance(e.count_tokens("three short words"), int)


def test_the_local_limit_is_the_pin_and_reads_no_file(
    monkeypatch: pytest.MonkeyPatch, local_stubs: None
) -> None:
    _Tokenizer.loaded = []
    e = _built(monkeypatch, "local:bge-small", "local")
    assert e.max_input_tokens == 512 and _Tokenizer.loaded == []


def test_a_compatible_endpoint_keeps_its_counting_share_of_the_stated_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "embedding_max_input_tokens", 100)
    assert _built(monkeypatch, "embed-model", "compatible").max_input_tokens == 80


def test_a_label_answers_its_base_models_limit_and_count() -> None:
    base = FakeNGramEmbedder(dim=1024)
    for label in (
        PrefixEmbedder(base=base, spec="prefix:256:fake-ngram-1024"),
        AliasEmbedder(base=base, spec="ctx:fake-ngram-1024"),
    ):
        assert label.max_input_tokens == base.max_input_tokens == 8191
        assert label.count_tokens("a few words here") == base.count_tokens("a few words here")


@pytest.mark.parametrize(
    ("provider", "model", "dim", "limit"),
    [
        ("openai", "text-embedding-3-small", 1536, 8191),
        ("gemini", "gemini-embedding-001", 3072, int(2048 * 0.8)),
        ("fake", "fake-ngram-8", 8, 8191),
    ],
)
def test_a_rebuild_target_answers_its_providers_limit_and_count(
    monkeypatch: pytest.MonkeyPatch, provider: str, model: str, dim: int, limit: int
) -> None:
    from server.insights.app.provider_rebuild_target import rebuild_target

    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    target = rebuild_target((provider, model, dim, "", False), None)
    assert target.max_input_tokens == limit
    assert target.count_tokens("x" * 400) == _provider.count_tokens("x" * 400)


async def test_the_fake_embedder_refuses_an_input_past_its_limit(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    fake = FakeNGramEmbedder(dim=8)
    assert len(await fake.embed_many(["x" * 32_760])) == 1  # 8,191 tokens by the estimate
    with pytest.raises(EmbedderInputTooLarge, match="8192 tokens"):
        await fake.embed_many(["short", "x" * 32_764])
    assert counted["refused"] == [{"model": "fake-ngram-8"}]


async def test_a_refusal_comes_before_any_call() -> None:
    e = TokenEmbedder(limit=64)
    with pytest.raises(EmbedderInputTooLarge):
        await e.embed_many(["fits", " ".join(["word"] * 80)])
    assert e.calls == []


# --- a stubbed provider per hosted class -------------------------------------------


@dataclass
class _Wire:
    """An embedder whose provider answers `answer` (status, body) to every request, or a
    vector per input when it is None; `sent` holds each request's inputs."""

    embedder: Any = None
    sent: list[list[str]] = field(default_factory=list)
    answer: tuple[int, dict[str, Any]] | None = None

    def reply(self, url: str, texts: list[str], ok: dict[str, Any]) -> httpx.Response:
        self.sent.append(texts)
        status, body = self.answer or (200, ok)
        return httpx.Response(status, json=body, request=httpx.Request("POST", url))


def _openai_shaped(texts: list[str]) -> dict[str, Any]:
    data = [{"index": i, "embedding": [1.0, 0.0]} for i in range(len(texts))]
    return {"data": data, "usage": {"total_tokens": len(texts)}}


def _openai(monkeypatch: pytest.MonkeyPatch) -> _Wire:
    from server.embedding import openai as mod

    wire = _Wire(mod.OpenAIEmbedder(model="text-embedding-3-small", dim=2, api_key="sk-test"))

    async def post(url: str, *, json: dict[str, Any], headers: Any) -> httpx.Response:
        texts = json["input"] if isinstance(json["input"], list) else [json["input"]]
        return wire.reply(url, texts, _openai_shaped(texts))

    monkeypatch.setattr(mod, "_http_client", lambda: types.SimpleNamespace(post=post))
    return wire


def _gemini(monkeypatch: pytest.MonkeyPatch) -> _Wire:
    from server.embedding import gemini as mod

    wire = _Wire(mod.GeminiEmbedder(dim=2, api_key="test-key"))

    async def post(url: str, *, json: dict[str, Any], headers: Any) -> httpx.Response:
        requests = json.get("requests") or [json]
        texts = [r["content"]["parts"][0]["text"] for r in requests]
        ok: dict[str, Any] = (
            {"embeddings": [{"values": [1.0, 0.0]} for _ in texts]}
            if "requests" in json
            else {"embedding": {"values": [1.0, 0.0]}}
        )
        return wire.reply(url, texts, ok)

    monkeypatch.setattr(mod, "_http_client", lambda: types.SimpleNamespace(post=post))
    return wire


def _compatible(monkeypatch: pytest.MonkeyPatch, limit: int | None = None) -> _Wire:
    from server.embedding import compatible as mod

    wire = _Wire(
        mod.CompatibleEmbedder(
            model="embed-model",
            dim=2,
            base_url="https://embed.example.com/v1",
            api_key="test-key",
            max_input_tokens=limit,
        )
    )

    async def post(url: str, *, json: dict[str, Any], **_: Any) -> httpx.Response:
        texts = list(json["input"])
        return wire.reply(url, texts, _openai_shaped(texts))

    monkeypatch.setattr(mod, "get_model_client", lambda: types.SimpleNamespace(post=post))
    return wire


def _bedrock(monkeypatch: pytest.MonkeyPatch) -> _Wire:
    from server.clients import bedrock
    from server.embedding import bedrock as mod

    wire = _Wire(mod.BedrockEmbedder(model="cohere.embed-v4:0", dim=256))

    async def call(operation: str, payload: dict[str, Any], who: Any, **_: Any) -> Any:
        texts = json.loads(payload["body"])["texts"]
        ok = {"embeddings": [[1.0] * 256 for _ in texts]}
        response = wire.reply(_URL, texts, ok)
        if response.is_error:  # the error the client raises, which keeps no provider words
            failed = httpx.Response(
                response.status_code,
                headers={"x-amzn-errortype": "ValidationException"},
                content=response.content,
                request=response.request,
            )
            raise bedrock._provider_error(failed, bytearray(response.content), payload["body"])
        return {"body": response.json(), "ResponseMetadata": {"HTTPHeaders": {}}}

    monkeypatch.setattr(bedrock, "call", call)
    return wire


_WIRES: dict[str, Callable[[pytest.MonkeyPatch], _Wire]] = {
    "openai": _openai,
    "gemini": _gemini,
    "bedrock": _bedrock,
    "compatible": _compatible,
}
# The embedders whose client keeps the provider's words in its error.
_WORDED = {k: v for k, v in _WIRES.items() if k != "bedrock"}

_TOO_LONG = (
    400,
    {
        "error": {
            "message": "input is too long for the model's maximum context length",
            "type": "invalid_request_error",
        }
    },
)
_NOT_LENGTH = {
    "a refused key": (401, {"error": {"message": "invalid key", "type": "invalid_request_error"}}),
    "a refused key, as the Gemini API answers one": (
        400,
        {
            "error": {
                "code": 400,
                "message": "API key not valid. Please pass a valid API key.",
                "status": "INVALID_ARGUMENT",
                "details": [{"reason": "API_KEY_INVALID"}],
            }
        },
    ),
    "a rate limit": (429, {"error": {"message": "too many tokens per minute", "type": "tokens"}}),
    "a bad request that names no length": (
        400,
        {"error": {"message": "dimensions must be one of 256, 512", "code": "invalid_value"}},
    ),
}


@pytest.mark.parametrize("provider", _WORDED)
async def test_upstream_length_rejection_is_refused(
    monkeypatch: pytest.MonkeyPatch, provider: str, counted: dict[str, list[dict[str, str]]]
) -> None:
    """A length answer to one input refuses it as an item, never retried; to several
    inputs it does not say which, so it is raised as the provider's, and `length_refusal`
    names it to a caller that splits."""
    wire = _WIRES[provider](monkeypatch)
    wire.answer = _TOO_LONG
    with pytest.raises(EmbedderInputTooLarge) as refused:
        await wire.embedder.embed_many(["one text"])
    assert isinstance(refused.value.__cause__, httpx.HTTPStatusError)
    assert counted["refused"] == [{"model": wire.embedder.model_name}]
    with pytest.raises(httpx.HTTPStatusError) as answered:
        await wire.embedder.embed_many(["one text", "another text"])
    assert not isinstance(answered.value, EmbedderInputTooLarge)
    assert length_refusal(answered.value)


async def test_a_bedrock_answer_is_raised_as_the_providers(
    monkeypatch: pytest.MonkeyPatch, counted: dict[str, list[dict[str, str]]]
) -> None:
    """The Bedrock client keeps none of the provider's words in its error, so even a
    length answer to one input is raised as the provider's: the size check before the
    call is the only refusal."""
    wire = _bedrock(monkeypatch)
    wire.answer = _TOO_LONG
    with pytest.raises(httpx.HTTPStatusError) as answered:
        await wire.embedder.embed_many(["one text"])
    assert not isinstance(answered.value, EmbedderInputTooLarge)
    assert not length_refusal(answered.value)
    assert counted["refused"] == []


@pytest.mark.parametrize("provider", _WIRES)
@pytest.mark.parametrize("answer", _NOT_LENGTH.values(), ids=_NOT_LENGTH)
async def test_another_refusal_is_never_read_as_a_length_answer(
    monkeypatch: pytest.MonkeyPatch, provider: str, answer: tuple[int, dict[str, Any]]
) -> None:
    wire = _WIRES[provider](monkeypatch)
    wire.answer = answer
    with pytest.raises(Exception) as failed:  # each provider raises its own error
        await wire.embedder.embed_many(["one text"])
    assert not isinstance(failed.value, EmbedderInputTooLarge)
    assert not length_refusal(failed.value)


@pytest.mark.parametrize("provider", _WIRES)
async def test_a_query_past_the_limit_is_cut_with_the_mark(
    monkeypatch: pytest.MonkeyPatch, provider: str, counted: dict[str, list[dict[str, str]]]
) -> None:
    wire = (
        _compatible(monkeypatch, limit=1_000)
        if provider == "compatible"
        else _WIRES[provider](monkeypatch)
    )
    limit = wire.embedder.max_input_tokens
    await wire.embedder.embed("word " * (limit * 5))
    ((sent,),) = wire.sent
    assert sent.endswith(_MARK) and wire.embedder.count_tokens(sent) <= limit
    assert counted["cut"] == [{"path": "query"}]


async def test_a_compatible_limit_refuses_past_it_and_none_sends_anything(
    monkeypatch: pytest.MonkeyPatch, counted: dict[str, list[dict[str, str]]]
) -> None:
    monkeypatch.setattr(settings, "embedding_max_input_tokens", 100)
    limited = _compatible(monkeypatch, limit=100)
    assert limited.embedder.max_input_tokens == 80
    with pytest.raises(EmbedderInputTooLarge):
        await limited.embedder.embed_many(["x" * 320])  # 81 tokens by the estimate
    assert limited.sent == [] and counted["refused"] == [{"model": "embed-model"}]
    unlimited = _compatible(monkeypatch)
    await unlimited.embedder.embed_many(["x" * 40_000])  # 10,001 tokens
    assert [len(t) for t in unlimited.sent[0]] == [40_000]


@pytest.mark.parametrize("tokens", [1, 10, 63])
def test_a_stated_limit_below_64_is_refused(tokens: int) -> None:
    with pytest.raises(ValidationError, match="0 \\(unknown\\) or at least 64"):
        Settings(_env_file=None, embedding_max_input_tokens=tokens)  # type: ignore[call-arg]
    assert Settings(_env_file=None, embedding_max_input_tokens=64).embedding_max_input_tokens == 64  # type: ignore[call-arg]
