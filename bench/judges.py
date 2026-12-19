"""One chat call for bench readers and judges, on either provider.

The request is shaped the way Loom's own clients shape it: `server/llm/chat_completions.py`
and `server/llm/anthropic.py` build the payload, and `server/llm/traits.py` learns
each model's refused fields, lowest reasoning effort, output limit and the room
its hidden reasoning needs from the provider's answers; there is no model list here.
A chat-completions reply is read the way `LocalLLMClient` reads it, so a leading
`<think>` block is not the text. The HTTP call itself is the harness's: its
client (so tests can inject a transport) and its retry policy (this sends one
request per learned shape and raises on an HTTP error). An error raised after a billed
reply carries that reply's usage (`spent_usage`), so a harness that retries the call or
gives up on it still counts the reply (`count_usage`).

A model named `claude*` goes to the Anthropic Messages API (ANTHROPIC_API_KEY);
every other name to an OpenAI-compatible endpoint (OPENAI_API_KEY,
`OPENAI_BASE_URL`). The reply comes back with an OpenAI-shaped usage block
(`prompt_tokens`, `completion_tokens`) for both providers.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any, Final

import httpx

from server.llm import anthropic as _anthropic
from server.llm import openai as _openai
from server.llm import traits
from server.llm.chat_completions import ChatCompletions

ANTHROPIC_URL = "https://api.anthropic.com/v1/messages"
# The attribute of an error `achat` raises after a billed reply: that reply's usage.
_SPENT: Final = "achat_spent_usage"


def is_claude(model: str) -> bool:
    return model.startswith("claude")


def openai_chat_url() -> str:
    base = os.environ.get("OPENAI_BASE_URL") or "https://api.openai.com/v1"
    return base.rstrip("/") + "/chat/completions"


def spent_usage(error: BaseException) -> dict[str, int] | None:
    """The usage of the replies an `achat` call was billed for before `error` ended it
    (a reply starved by reasoning whose re-send failed); None when it was billed for
    none."""
    usage = getattr(error, _SPENT, None)
    return usage if isinstance(usage, dict) else None


def count_usage(sink: dict[str, Any] | None, usage: Mapping[str, Any] | None) -> None:
    """One call's OpenAI-shaped usage into a harness's `sink` (tin/tout/calls): `achat`'s,
    a chat-completions reply's `usage` block (a reply without one still counts its call),
    or `spent_usage` of a failed call, which is None when it was billed for no reply."""
    if sink is None or usage is None:
        return
    sink["tin"] = sink.get("tin", 0) + int(usage.get("prompt_tokens") or 0)
    sink["tout"] = sink.get("tout", 0) + int(usage.get("completion_tokens") or 0)
    sink["calls"] = sink.get("calls", 0) + 1


async def achat(
    client: httpx.AsyncClient,
    model: str,
    prompt: str,
    *,
    max_tokens: int,
    system: str = "",
    timeout_s: float = 120.0,
    api_key: str = "",
    json_object: bool = False,
) -> tuple[str, dict[str, int]]:
    """One completion: (reply text, {"prompt_tokens", "completion_tokens"}), the usage
    counting both requests when a reply starved by reasoning is re-sent with room.
    `json_object` asks an OpenAI-compatible model for a JSON object; the Messages API
    has no such switch, so a Claude model is asked by the prompt alone.
    An HTTP error the model's traits do not explain raises `httpx.HTTPStatusError`; an
    error raised after a billed reply carries that reply's usage (`spent_usage`)."""
    # Each branch reads a reply once: its text, usage, reasoning tokens and whether
    # reasoning starved it.
    if is_claude(model):
        key = api_key or os.environ.get("ANTHROPIC_API_KEY", "")
        url = ANTHROPIC_URL
        headers = {"x-api-key": key, "anthropic-version": "2023-06-01"}

        def build() -> dict[str, Any]:
            return _anthropic._payload(model, system, prompt, max_tokens, 0.0)

        def learn(model_name: str, resp: httpx.Response, sent: dict[str, Any]) -> bool:
            return _anthropic._refusal(model_name, resp, sent) is not None

        def read(data: dict[str, Any]) -> tuple[str, dict[str, int], int, bool]:
            text = "".join(
                b.get("text", "") for b in data.get("content") or [] if b.get("type") == "text"
            )
            u = data.get("usage") or {}
            usage = {
                "prompt_tokens": int(u.get("input_tokens") or 0),
                "completion_tokens": int(u.get("output_tokens") or 0),
            }
            starved = _anthropic._thinking_starved(data)
            return text, usage, _anthropic._thinking_tokens(data), starved

        def cap_field(sent: dict[str, Any]) -> str | None:
            return "max_tokens"
    else:
        key = api_key or os.environ.get("OPENAI_API_KEY", "")
        url = openai_chat_url()
        headers = {"Authorization": f"Bearer {key}"}

        wire = ChatCompletions()
        call = _openai.Call(
            system=system,
            user=prompt,
            max_tokens=max_tokens,
            response_format={"type": "json_object"} if json_object else None,
            temperature=0.0,
            effort="",
        )

        def build() -> dict[str, Any]:
            return wire.payload(model, call)

        def learn(model_name: str, resp: httpx.Response, sent: dict[str, Any]) -> bool:
            return _openai.learn_from_refusal(wire, model_name, resp, sent)

        def read(data: dict[str, Any]) -> tuple[str, dict[str, int], int, bool]:
            reply = wire.reply(data)
            usage = {"prompt_tokens": reply.tokens_in, "completion_tokens": reply.tokens_out}
            # The pinned function, not Reply.starved: a property cannot be pinned.
            starved = _openai.is_starved(reply.stop_reason, reply.text)
            return reply.text, usage, reply.hidden, starved

        def cap_field(sent: dict[str, Any]) -> str | None:
            return wire.cap_field(sent)

    payload = build()
    r = await client.post(url, headers=headers, json=payload, timeout=timeout_s)
    for _ in range(traits.MAX_NEGOTIATION):
        if not learn(model, r, payload):
            break
        payload = build()
        r = await client.post(url, headers=headers, json=payload, timeout=timeout_s)
    r.raise_for_status()
    text, usage, hidden, starved = read(r.json())
    try:
        traits.note_hidden(model, hidden)
        field = cap_field(payload)
        if starved and field:
            payload[field] = traits.starved_cap(model, int(payload[field]), hidden)
            r = await client.post(url, headers=headers, json=payload, timeout=timeout_s)
            r.raise_for_status()
            text, more, hidden, _starved = read(r.json())
            usage = {k: usage[k] + more[k] for k in usage}
            traits.note_hidden(model, hidden)
    except Exception as e:
        # Re-raised: the reply read above was billed, and the caller that retries the
        # call or gives up on it counts that reply's usage.
        setattr(e, _SPENT, usage)
        raise
    return text.strip(), usage
