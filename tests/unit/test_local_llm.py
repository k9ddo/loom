"""LOOM_LLM_PROVIDER=local: a chat-completions server the operator runs, called at
LOOM_LOCAL_LLM_BASE_URL with no key. Fake HTTP; no network."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from server.core.llm_provider import resolve_llm_provider
from server.llm import client as llm_client
from server.llm import openai as oa
from server.llm import traits
from server.llm.local import LocalLLMClient, is_free_local_request


class _Resp:
    status_code = 200
    text = ""

    def __init__(self, body: dict) -> None:
        self._body = body

    def json(self) -> dict:
        return self._body

    def raise_for_status(self) -> None:
        return None


class _Client:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict, dict]] = []

    async def post(self, url, *, headers, json, **_):
        self.calls.append((url, headers, json))
        return _Resp(
            {
                "choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}],
                # Both wires' usage: Chat Completions' and the Responses API's.
                "usage": {
                    "prompt_tokens": 7,
                    "completion_tokens": 1,
                    "input_tokens": 7,
                    "output_tokens": 1,
                },
            }
        )


@pytest.fixture(autouse=True)
def _setup(monkeypatch: pytest.MonkeyPatch) -> _Client:
    from server.settings import settings

    traits.reset_for_tests()
    llm_client.reset()
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setattr(settings, "local_llm_base_url", "http://models.internal:11434/v1/")
    stub = _Client()
    monkeypatch.setattr(oa, "_http_client", lambda: stub)
    return stub


def test_a_call_goes_to_the_local_root_with_no_key(_setup: _Client) -> None:
    result = asyncio.run(LocalLLMClient("qwen2.5:3b").complete("s", "u", max_tokens=10))
    ((url, headers, payload),) = _setup.calls
    assert url == "http://models.internal:11434/v1/chat/completions"
    assert "Authorization" not in headers
    assert payload["model"] == "qwen2.5:3b"
    # Ollama ignores the newer cap field without refusing it.
    assert payload["max_tokens"] >= 10 and "max_completion_tokens" not in payload
    # The one thinking switch Loom sends a local server (the servers that read it:
    # docs/getting-started/models-and-keys.md).
    assert payload["reasoning_effort"] == "none"
    assert (result.text, result.provider, result.model) == ("ok", "local", "qwen2.5:3b")


def test_model_jobs_use_the_dashboard_root_and_follow_the_live_root_after_reset(
    _setup: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.llm import local

    saved = "http://localhost:8080/v1"
    live = "http://localhost:9090/v1"
    client = LocalLLMClient("custom:3b")
    settings = local.settings.model_copy()
    monkeypatch.setattr(local, "settings", settings)
    settings._dashboard_local_llm_root = saved
    settings.local_llm_base_url = live
    asyncio.run(client.complete("s", "u"))
    assert _setup.calls[-1][0] == saved + "/chat/completions"
    for root in (saved, live):
        assert is_free_local_request(httpx.Request("POST", root + "/chat/completions"))
    settings._dashboard_local_llm_root = ""
    asyncio.run(client.complete("s", "u"))
    assert _setup.calls[-1][0] == live + "/chat/completions"
    assert not is_free_local_request(httpx.Request("POST", saved + "/chat/completions"))


def test_removing_a_saved_hosts_permission_stops_the_next_call(
    _setup: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.errors import ModelEndpointInsecure
    from server.llm import local

    settings = local.settings.model_copy()
    monkeypatch.setattr(local, "settings", settings)
    settings._dashboard_local_llm_root = "http://models.example/v1"
    settings.model_endpoint_insecure_allowed = '{"models.example":"local model server"}'
    client = LocalLLMClient("custom")
    asyncio.run(client.complete("s", "u"))
    settings.model_endpoint_insecure_allowed = "{}"
    with pytest.raises(ModelEndpointInsecure):
        asyncio.run(client.complete("s", "u"))
    assert len(_setup.calls) == 1


@pytest.mark.parametrize(("bearer_mode", "priced_as"), [("", "local"), ("bearer", "qwen2.5:3b")])
def test_a_local_call_is_free_only_off_the_gateway(
    _setup: _Client, monkeypatch: pytest.MonkeyPatch, bearer_mode: str, priced_as: str
) -> None:
    from server.llm import gateway
    from server.observability import cost_accumulator
    from server.settings import settings

    async def bearer(key: str, url: str) -> str:
        return "workload-token" if bearer_mode else key

    # Behind a gateway the call is billed: the served model's name keeps it unpriced.
    monkeypatch.setattr(settings, "inference_workload_token_mode", bearer_mode or "exchange")
    monkeypatch.setattr(gateway, "bearer", bearer)
    with cost_accumulator.isolated_op() as acc:
        asyncio.run(LocalLLMClient("qwen2.5:3b").complete("s", "u", max_tokens=10))
    assert list(acc.by_model) == [priced_as]
    assert acc.cost_usd == 0


@pytest.mark.parametrize("client", ["openai", "local_behind_gateway"])
def test_a_model_named_local_is_unpriced_off_the_free_path(
    _setup: _Client, monkeypatch: pytest.MonkeyPatch, client: str
) -> None:
    # `memory.ask` takes any `mid_model`: naming `local` must not buy a known $0.
    from server.llm import gateway
    from server.observability import cost_accumulator
    from server.settings import settings

    async def bearer(key: str, url: str) -> str:
        return key or "workload-token"

    monkeypatch.setattr(gateway, "bearer", bearer)
    if client == "openai":
        monkeypatch.setenv("OPENAI_API_KEY", "k")
        llm: oa.OpenAILLMClient = oa.OpenAILLMClient("local")
    else:
        monkeypatch.setattr(settings, "inference_workload_token_mode", "bearer")
        llm = LocalLLMClient("local")
    with cost_accumulator.isolated_op() as acc, cost_accumulator.watch_costs() as watch:
        asyncio.run(llm.complete("s", "u", max_tokens=10))
    assert cost_accumulator.LOCAL_MODEL_PRICE not in acc.by_model
    assert watch.unknown
    (name,) = acc.by_model
    assert not cost_accumulator.is_priced(name)


def test_a_bedrock_model_named_local_is_unpriced() -> None:
    from server.llm import bedrock
    from server.llm.client import LLMResult
    from server.observability import cost_accumulator

    class Span:
        priced: bool | None = None

        def record_usage(self, *_: object, priced: bool, **__: object) -> None:
            self.priced = priced

        def record_content(self, **_: object) -> None:
            pass

    span = Span()
    result = LLMResult(text="ok", tokens_in=7, tokens_out=1, provider="bedrock", model="local")
    with cost_accumulator.isolated_op() as acc:
        bedrock._record(span, result, "s", "u")
    assert list(acc.by_model) == ["bedrock:local"] and span.priced is False


@pytest.mark.parametrize(
    "route",
    [
        "exchange",
        "bearer",
        "userinfo",
        "customer_header",
        "gateway_host_upper_case",
        "gateway_host_trailing_dot",
        "gateway_host_with_port",
    ],
)
def test_a_local_server_reached_with_credentials_or_at_the_gateway_is_not_free(
    monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    from server.llm.local import is_free_local_server
    from server.settings import settings

    monkeypatch.setattr(settings, "local_llm_base_url", "http://localhost:11434/v1")
    assert is_free_local_server()
    if route == "exchange":
        monkeypatch.setattr(settings, "inference_token_url", "https://gateway.example/token")
    elif route == "bearer":
        monkeypatch.setattr(settings, "inference_workload_token_mode", "bearer")
    elif route == "userinfo":
        # httpx sends it as Basic auth, to a server that may bill.
        monkeypatch.setattr(settings, "local_llm_base_url", "http://u:p@localhost:11434/v1")
    elif route == "customer_header":
        monkeypatch.setattr(settings, "inference_customer_header", "X-Customer")
    else:
        monkeypatch.setattr(settings, "inference_gateway_hosts", "gateway.example")
        url = {
            "gateway_host_upper_case": "https://GATEWAY.example/v1",
            "gateway_host_trailing_dot": "https://gateway.example./v1",
            "gateway_host_with_port": "https://gateway.example:8443/v1",
        }[route]
        monkeypatch.setattr(settings, "local_llm_base_url", url)
    assert not is_free_local_server()


def test_the_openai_client_still_calls_openai(
    _setup: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "k")
    asyncio.run(oa.OpenAILLMClient("gpt-x").complete("s", "u", max_tokens=10))
    ((url, headers, payload),) = _setup.calls
    assert url == "https://api.openai.com/v1/responses"
    assert "max_output_tokens" in payload and "messages" not in payload
    assert headers["Authorization"] == "Bearer k"


def test_a_hosted_deployments_own_model_keeps_its_default_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setenv("OPENAI_API_KEY", "k")
    monkeypatch.setattr(settings, "llm_provider", "openai")
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")
    client = llm_client.get_llm_client_for_model("gpt-6-luna")
    assert client is llm_client.get_llm_client()
    assert client.provider == "openai"


def test_local_needs_no_key_so_it_never_falls_back_to_the_fake() -> None:
    assert not llm_client.provider_key_missing("local")
    built = llm_client._build_llm_client("local", "qwen2.5:3b", fake_label="f", warn="w")
    assert isinstance(built, LocalLLMClient)


def test_a_stage_model_on_a_local_deployment_runs_locally(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    assert llm_client.get_llm_client_for_model("llama3.2:3b").provider == "local"
    # A hosted model's name still routes to its provider (here keyless, so the fake).
    assert llm_client.get_llm_client_for_model("gpt-6-luna").provider == "fake"


def test_local_takes_its_default_model() -> None:
    resolved = resolve_llm_provider("local", "", env={})
    # The instruct build, pinned: Ollama's bare qwen3:4b is the thinking-only one.
    assert (resolved.provider, resolved.model) == ("local", "qwen3:4b-instruct-2507-q4_K_M")


def test_the_local_root_must_be_an_http_url() -> None:
    from server.settings import Settings

    with pytest.raises(ValueError, match="LOOM_LOCAL_LLM_BASE_URL must be an http"):
        Settings(_env_file=None, local_llm_base_url="localhost:11434")  # type: ignore[call-arg]


def test_a_required_gateway_refuses_the_local_root(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    monkeypatch.setattr(settings, "inference_gateway_required", True)
    monkeypatch.setattr(settings, "inference_gateway_hosts", "gateway.example")
    monkeypatch.setattr(settings, "openai_base_url", "https://gateway.example/v1")
    monkeypatch.setattr(settings, "anthropic_base_url", "https://gateway.example")
    refusal = settings.gateway_refusal()
    assert "LOOM_LOCAL_LLM_BASE_URL" in refusal and "models.internal" in refusal


def test_a_required_gateway_ignores_the_local_root_of_another_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "openai")
    monkeypatch.setattr(settings, "inference_gateway_required", True)
    monkeypatch.setattr(settings, "inference_gateway_hosts", "gateway.example")
    monkeypatch.setattr(settings, "openai_base_url", "https://gateway.example/v1")
    monkeypatch.setattr(settings, "anthropic_base_url", "https://gateway.example")
    assert "LOOM_LOCAL_LLM_BASE_URL" not in settings.gateway_refusal()


def test_a_local_assistant_needs_its_model() -> None:
    from server.settings import Settings

    with pytest.raises(
        ValueError, match="LOOM_ASSISTANT_PROVIDER=local needs LOOM_ASSISTANT_MODEL"
    ):
        Settings(_env_file=None, assistant_provider="local")  # type: ignore[call-arg]


def test_the_deployments_model_named_again_runs_on_its_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    # A local server's model whose name looks hosted, passed back by a stage.
    monkeypatch.setattr(settings, "llm_provider", "local")
    monkeypatch.setattr(settings, "llm_model", "gpt-oss:20b")
    assert llm_client.get_llm_client_for_model("gpt-oss:20b") is llm_client.get_llm_client()
    assert llm_client.get_llm_client_without_fallback("gpt-oss:20b").provider == "local"
    # A job that names the main model stays on the main provider.
    monkeypatch.setattr(settings, "conflict_resolver_model", "gpt-oss:20b")
    assert settings.conflict_resolver_provider() == "local"
    assert settings.provider_of("gpt-6-luna") == "openai"


@pytest.mark.parametrize(
    ("model", "expected_model"),
    [
        ("", "qwen3:4b"),
        ("   ", "qwen3:4b"),
        ("llama3.2:3b", "llama3.2:3b"),
    ],
)
def test_blank_model_uses_the_deployment_default_without_fallback(
    monkeypatch: pytest.MonkeyPatch,
    model: str,
    expected_model: str,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    monkeypatch.setattr(settings, "llm_model", "qwen3:4b")

    llm_client.reset()
    try:
        client = llm_client.get_llm_client_without_fallback(model)

        assert client.provider == "local"
        assert client.model == expected_model
    finally:
        llm_client.reset()


def test_blank_model_and_default_return_fake_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.llm.fake import FakeLLMClient
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "local")
    monkeypatch.setattr(settings, "llm_model", "")

    llm_client.reset()
    try:
        client = llm_client.get_llm_client_without_fallback("")

        assert isinstance(client, FakeLLMClient)
    finally:
        llm_client.reset()


def test_the_setup_check_and_the_runtime_name_one_provider() -> None:
    from server.core.llm_provider import provider_of

    # A job naming the main model runs on the main provider; others by their name.
    assert provider_of("claude-x", "claude-x", "openai") == "openai"
    assert provider_of("claude-y", "claude-x", "openai") == "anthropic"
    assert provider_of("llama3.2:3b", "qwen2.5:3b", "local") == "local"


def test_behind_an_inference_gateway_the_local_client_sends_its_token(
    _setup: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.llm import gateway

    async def bearer(key: str, url: str) -> str:
        return "workload-token"

    monkeypatch.setattr(gateway, "bearer", bearer)
    asyncio.run(LocalLLMClient("qwen2.5:3b").complete("s", "u", max_tokens=10))
    ((_, headers, _),) = _setup.calls
    assert headers["Authorization"] == "Bearer workload-token"


def test_the_capture_verifier_on_the_deployments_own_model_is_built(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import pipeline
    from server.settings import settings

    # No key anywhere: a hosted-looking name that is the local deployment's own model
    # still gets its verifier, rather than being skipped as keyless.
    monkeypatch.setattr(settings, "llm_provider", "local")
    monkeypatch.setattr(settings, "llm_model", "gpt-oss:20b")
    monkeypatch.setattr(settings, "memory_extract_verify_models", "gpt-oss:20b")
    state = type("State", (), {"llm_cache": None, "org": "o", "namespace": "n"})()
    from server.memory.app import extract

    monkeypatch.setattr(extract, "extractor_llm_cache_on", lambda _: False)
    clients = pipeline._verify_clients(state)  # type: ignore[arg-type]
    assert [c.provider for c in clients] == ["local"]
