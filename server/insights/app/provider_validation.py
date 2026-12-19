"""Probe proposed providers without changing the running configuration.

Checks make small billable requests. Call only after an operator explicitly
asks to validate. Never return upstream response bodies or exception strings:
they may contain credentials or request headers.
"""

import asyncio
import math
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Literal

import httpx

from server.clients._http_errors import REFUSED_KEY_CODE, provider_error_code, refused_credentials
from server.clients._retry import last_failure
from server.core.errors import GatewayRequiredError, ProviderUnavailableError
from server.core.llm_provider import provider_of
from server.core.schema.vector_codec_ddl import codable
from server.core.vectors import codes_state
from server.embedding._provider import MalformedEmbedding
from server.embedding.bedrock import BedrockEmbedder
from server.embedding.compatible import CompatibleEmbedder
from server.embedding.embedder import built_embedder
from server.embedding.gemini import GeminiEmbedder
from server.embedding.local import LocalEmbedder
from server.embedding.openai import OpenAIEmbedder
from server.insights.api.models_provider_setup import (
    LLMSetup,
    ProviderCheck,
    ProviderSetupInput,
    ProviderValidation,
)
from server.llm import customer, gateway
from server.llm.anthropic import AnthropicLLMClient
from server.llm.bedrock import BedrockLLMClient
from server.llm.client import LLMClient
from server.llm.local import LocalLLMClient
from server.llm.openai import OpenAILLMClient
from server.observability import provider_health
from server.observability.genai import llm_stage
from server.settings import settings
from server.settings.budgets import llm_max_tokens

LOCAL_EXTRA_MISSING = (
    "A local embedding model needs the server's `local-embedder` extra (the `fastembed` package)."
)


@contextmanager
def _raise_last_failure() -> Iterator[None]:
    """The check names what the provider answered on the client's last try."""
    try:
        yield
    except ProviderUnavailableError as e:
        raise last_failure(e) from None


async def _probe_llm(provider: str, model: str, key: str, base_url: str = "") -> None:
    client: LLMClient
    if provider == "local":
        client = LocalLLMClient(model, base_url=base_url)
    elif provider == "bedrock":
        client = BedrockLLMClient(model)
    elif provider == "anthropic":
        client = AnthropicLLMClient(model, api_key=key)
    else:
        client = OpenAILLMClient(model, api_key=key)
    with llm_stage("provider_validation"), customer.system(), _raise_last_failure():
        result = await client.complete(
            "This is a connection check. Reply with OK.",
            "Connection check.",
            max_tokens=llm_max_tokens("provider_validation"),
        )
    if not result.text.strip():
        raise ValueError("empty completion")


async def _probe_embedding(
    provider: str,
    model: str,
    key: str,
    dimensions: int,
    base_url: str = "",
    send_dimensions: bool = False,
) -> None:
    if provider == "local":
        # A short query on the served embedder when it is this model: no second session,
        # and within a query lane, so no wait behind its queued documents.
        served = built_embedder()
        local = (
            served
            if isinstance(served, LocalEmbedder) and served.serves(model)
            else LocalEmbedder(spec=model)
        )
        embed = local._embed_query_raw
    elif provider == "bedrock":
        embed = BedrockEmbedder(model=model, dim=dimensions)._embed_one_raw
    elif provider == "compatible":
        embed = CompatibleEmbedder(
            model=model,
            dim=dimensions,
            api_key=key,
            base_url=base_url,
            send_dimensions=send_dimensions,
        )._embed_one_raw
    elif provider == "openai":
        embed = OpenAIEmbedder(model=model, dim=dimensions, api_key=key)._embed_one_raw
    else:
        embed = GeminiEmbedder(model=model, dim=dimensions, api_key=key)._embed_one_raw
    # Bypass the vector cache: a cache hit would falsely validate an invalid key.
    # Also do not insert a validation-only vector into any data-plane table.
    with customer.system(), _raise_last_failure():
        vector = await embed("Loom provider connection check.")
    if len(vector) != dimensions or not all(math.isfinite(v) for v in vector):
        raise ValueError("invalid embedding dimensions or values")
    if not any(vector):
        raise ValueError("zero embedding")


async def _check(
    role: Literal["llm", "embedding"],
    provider: str,
    model: str,
    key: str,
    dimensions: int,
    base_url: str = "",
    send_dimensions: bool = False,
) -> ProviderCheck:
    check = ProviderCheck(
        role=role, provider=provider, model=model, ready=False, code="provider_error"
    )
    if provider not in ("openai", "anthropic", "gemini", "compatible", "bedrock", "local"):
        check.code = "unsupported_provider"
        return check
    if role == "llm" and provider == "local" and not settings.local_llm_allowed(base_url):
        check.code = "endpoint_not_allowed"
        return check
    keyless = provider in ("bedrock", "local") or (
        provider in ("openai", "anthropic", "compatible") and gateway.keyless()
    )
    if not key.strip() and not keyless:
        check.code = "missing_key"
        return check
    try:
        with provider_health.unrecorded():
            # Only the in-process embedder may need to fetch pinned files.
            deadline = (
                None
                if (role, provider) == ("embedding", "local")
                else settings.provider_check_timeout_s
            )
            async with asyncio.timeout(deadline):
                if role == "llm":
                    await _probe_llm(provider, model, key, base_url)
                else:
                    await _probe_embedding(
                        provider, model, key, dimensions, base_url, send_dimensions
                    )
    except GatewayRequiredError:
        check.code = "gateway_required"
    except (TimeoutError, httpx.TimeoutException):
        check.code = "timeout"
    except httpx.HTTPStatusError as exc:
        status = exc.response.status_code
        # Gemini refuses a key with a 400 (refused_credentials).
        refused = status == 400 and bool(refused_credentials(exc))
        # An error code only, never the message, which can quote part of the key.
        code = REFUSED_KEY_CODE if refused else provider_error_code(exc)
        check.detail = f"HTTP {status} ({code})" if code else f"HTTP {status}"
        if status in (401, 403) or refused:
            check.code = "invalid_credentials"
        elif status == 404:
            check.code = "model_unavailable"
        elif status in (402, 429):
            check.code = "quota_or_rate_limit"
        else:
            check.code = "provider_error"
    except MalformedEmbedding as exc:
        # Loom's own wording (width, empty, non-finite), never the response body.
        check.code = "invalid_output"
        check.detail = str(exc)
    except (ValueError, KeyError, IndexError, TypeError):
        check.code = "invalid_output"
    except ImportError:
        # A local model on a server without the local-embedder extra, named in Loom's
        # own words; any other provider's import failure is the server's own.
        if role == "embedding" and provider == "local":
            check.code = "unsupported_provider"
            check.detail = LOCAL_EXTRA_MISSING
        else:
            check.code = "provider_error"
    except Exception:  # noqa: BLE001 — isolate probe failure; never expose upstream secret-bearing errors
        check.code = "provider_error"
    else:
        check.ready = True
        check.code = "ready"
    return check


async def _check_llm(llm: LLMSetup, keys: Mapping[str, str]) -> list[ProviderCheck]:
    models: set[tuple[str, str]] = {(llm.provider, llm.model)}
    extra = [*llm.overrides.values(), *(llm.verification_models or [])]
    # A job naming the main model stays on its provider, even for a hosted-looking name.
    models.update((provider_of(model, llm.model, llm.provider), model) for model in extra)
    return [
        await _check(
            "llm",
            provider,
            model,
            keys.get(provider, ""),
            0,
            llm.base_url if provider == "local" else "",
        )
        for provider, model in sorted(models)
    ]


async def validate_providers(
    setup: ProviderSetupInput, existing_keys: Mapping[str, str]
) -> ProviderValidation:
    """Check every distinct model, using submitted keys ahead of stored keys.

    Missing credentials never fall back to fake providers. The caller owns access
    control and secret loading; this function neither persists nor activates keys.
    """
    keys = dict(existing_keys)
    keys.update({name: value.get_secret_value() for name, value in setup.keys.items()})
    checks = await _check_llm(setup.llm, keys) if setup.llm else []
    embedding = setup.embedding
    if await codes_state.served_model_writes_coded() and not codable(embedding.dimensions):
        # The rebuild re-creates the coded vector tables at the new width.
        checks.append(
            ProviderCheck(
                role="embedding",
                provider=embedding.provider,
                model=embedding.model,
                ready=False,
                code="unsupported_dimensions",
                detail=f"{embedding.dimensions} is not a multiple of 8",
            )
        )
    else:
        checks.append(
            await _check(
                "embedding",
                embedding.provider,
                embedding.model,
                keys.get(embedding.provider, ""),
                embedding.dimensions,
                embedding.base_url,
                embedding.send_dimensions,
            )
        )
    return ProviderValidation(ready=all(check.ready for check in checks), checks=checks)
