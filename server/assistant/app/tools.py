"""Answer-owned calls through the existing authenticated MCP transport."""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import KW_ONLY, dataclass
from typing import Any

import httpx

from server.assistant.domain import context
from server.assistant.domain.searched import SEARCH_FILTERS
from server.clients._http import new_client
from server.core import request_work, shielded
from server.core.errors import AssistantUpstreamError
from server.llm import endpoint_posture
from server.observability.cost_accumulator import CostWatch, watch_costs
from server.operations.toolsets import (
    ASSISTANT_DROPPED_ARGS,
    ASSISTANT_FORCED_ARGS,
    ASSISTANT_OP_INPUTS,
    assistant_ops,
    cap_assistant_lists,
    capped_list_properties,
)
from server.settings import settings

_app: Any = None

# What a call of an op without an `ASSISTANT_OP_INPUTS` row may name, from the model or
# the host's plan. A name in it that the MCP listing hides (`MCP_HIDDEN`) is accepted and
# not offered to the model (`Tools.descriptors`).
_INPUTS = frozenset(
    {
        "query",
        "question",
        "memory_key",
        "name",
        "symbol_id",
        "path",
        "section",
        "anchor",
        "source_uri",
        "sql",
        "top_k",
        "limit",
        "agent",
        "user_id",
        "session_id",
        "include_body",
        "include_history",
        "include_examples",
        "lead",
        "kinds",
    }
)
# What a cut result's `cut.next` names so the model can read on: accepted as it is sent on
# an op whose input declares it, and never offered to the model. `reply_chars` is always
# the host's bound (`Tools.call`); `page` reads the hits a cut search reply left out, and
# `cursor` the rows after those a cut `knowledge.list` reply kept.
_CONTINUED = frozenset({"reply_chars", "reply_offset", "reply_set", "page", "cursor"})
# The inputs of a search that read a later page of its hits.
_PAGES = ("page", "cursor")


def set_app(app: Any) -> None:
    global _app
    _app = app


@dataclass
class Receipt:
    op: str
    arguments: dict[str, Any]
    result: dict[str, Any]
    origin: str
    duration_ms: int
    cost_usd: float = 0.0
    _: KW_ONLY
    # The (org, namespace) pairs whose stored text `result` may hold beyond the answer's
    # namespace, and the kinds of record whose namespace the call named, noted inside the
    # call (`endpoint_posture.watch_quotes`).
    quoted: frozenset[tuple[str, str]] = frozenset()
    quoted_records: frozenset[endpoint_posture.RecordKind] = frozenset()


class Tools:
    def __init__(self, org: str, namespace: str, token: str, run_id: str) -> None:
        self.org, self.namespace, self.token, self.run_id = org, namespace, token, run_id
        # Without a ClickHouse user per statement there is no analyst user to run SQL
        # as, so the model is not handed a tool that always refuses.
        sql = settings.ch_users_per_statement()
        self.operations = {
            op.mcp_tool_name: op for op in assistant_ops() if sql or op.name != "insights.query"
        }
        self.receipts: list[Receipt] = []
        # Each completed request's signature, mapped to the signature of the search it
        # reads a page of (its own for any other request).
        self.seen: dict[str, str] = {}

    def descriptors(self, names: set[str]) -> list[dict[str, Any]]:
        tools: list[dict[str, Any]] = []
        for name, op in self.operations.items():
            if op.name not in names:
                continue
            schema = op.input_model.model_json_schema()
            listed = ASSISTANT_OP_INPUTS.get(op.name)
            inputs = _INPUTS if listed is None else listed
            hidden = {
                "org",
                "namespace",
                "consumer",
                *ASSISTANT_DROPPED_ARGS,
                *ASSISTANT_FORCED_ARGS.get(op.name, {}),
            }
            # Present the task's useful inputs, without provider overrides, secondary
            # synthesis knobs or a shared input the MCP listing hides (`MCP_HIDDEN`), which
            # a call may still name; an op's own row is offered whole. Validation still
            # uses the registry model.
            schema["properties"] = capped_list_properties(
                op.name,
                {
                    k: v
                    for k, v in schema.get("properties", {}).items()
                    if k not in hidden
                    and k in inputs
                    and (listed is not None or not v.get("x-mcp-hidden"))
                },
            )
            schema["required"] = [
                k for k in schema.get("required", []) if k in schema["properties"]
            ]
            tools.append(
                {
                    "type": "function",
                    "function": {
                        "name": name,
                        "description": context.DESCRIPTIONS[op.name],
                        "parameters": schema,
                    },
                }
            )
        return tools

    def code_scope(self) -> tuple[str, str]:
        """The (org, namespace) a code read finds its text in: the default code namespace
        a call naming none reads, in the answer's org (`call` sends no namespace);
        `endpoint_posture.UNNAMED` where that default is refused or not read yet."""
        from server.code.domain.index.repos import RegistryUnread, default_code_namespace
        from server.core.errors import ValidationError
        from server.llm.endpoint_posture import UNNAMED

        try:
            return self.org, default_code_namespace(self.org) or UNNAMED
        except (RegistryUnread, ValidationError):
            return self.org, UNNAMED

    async def call(self, name: str, raw: dict[str, Any], *, origin: str) -> Receipt:
        op = self.operations.get(name)
        if op is None:
            raise AssistantUpstreamError("this answer cannot call that tool", reason="model_failed")
        hidden = {
            "org",
            "namespace",
            "consumer",
            *ASSISTANT_DROPPED_ARGS,
            *ASSISTANT_FORCED_ARGS.get(op.name, {}),
        }
        inputs = ASSISTANT_OP_INPUTS.get(op.name, _INPUTS)
        if set(raw) - inputs - (_CONTINUED & op.input_model.model_fields.keys()) - hidden:
            raise AssistantUpstreamError(
                "a tool requested an input outside its bounded schema", reason="model_failed"
            )
        if len(self.receipts) >= settings.assistant_max_tool_calls:
            raise AssistantUpstreamError(
                "the answer exceeded its tool budget", reason="tool_budget"
            )
        if any(
            k in raw and raw[k] != v for k, v in (("org", self.org), ("namespace", self.namespace))
        ):
            raise AssistantUpstreamError(
                "a tool cannot change this answer's scope", reason="model_failed"
            )
        args = {k: v for k, v in raw.items() if k not in ASSISTANT_DROPPED_ARGS}
        # Code reads use MCP's configured plane target and existing caller grants.
        # A memory namespace would point them at a different, empty index.
        if op.name.startswith("code."):
            args.pop("namespace", None)
            # Code estimates four characters per token. Leave half the result for metadata.
            args["token_budget"] = settings.assistant_max_tool_result_chars // 8
        # A list the call left out is sent as an empty one, so the receipt records it.
        if cap_assistant_lists(op.name, args) is not None:
            raise AssistantUpstreamError(
                "a tool requested an input outside its bounded schema", reason="model_failed"
            )
        # A long answer comes back cut to the result bound, with the call that reads on.
        # The bound replaces any `reply_chars` the call names, a `cut.next`'s included,
        # so the model never raises it.
        args.pop("reply_chars", None)
        if op.read_only and "reply_chars" in op.input_model.model_fields:
            args["reply_chars"] = settings.assistant_max_tool_result_chars
        args.update(ASSISTANT_FORCED_ARGS.get(op.name, {}))
        args.update(
            {
                k: v
                for k, v in (("org", self.org), ("namespace", self.namespace))
                if k in op.input_model.model_fields
                and (k != "namespace" or not op.name.startswith("code."))
            }
        )
        # A search repeats one by its query and the filters it sets, whatever its other
        # arguments, and a page of its hits is another request.
        dedup, page = args, {}
        if op.name.endswith(".search") and isinstance(args.get("query"), str):
            filters = SEARCH_FILTERS.get(op.name, ())
            dedup = {
                "query": " ".join(args["query"].casefold().split()),
                **{k: args[k] for k in filters if args.get(k) not in (None, [], "")},
            }
            page = {k: args[k] for k in _PAGES if args.get(k)}
        search = _signature(op.name, dedup)
        signature = _signature(op.name, {**dedup, **page})
        if signature in self.seen:
            raise AssistantUpstreamError(
                "the answer repeated a completed tool request", reason="model_failed"
            )
        self.seen[signature] = search
        started = time.monotonic()

        # ASGI requests bind fresh auth, work and cost context. A child task prevents
        # their ContextVars replacing those of the answer after the request returns. The
        # tool's cost and its waits on model providers are the answer's too.
        async def requested() -> tuple[dict[str, Any], CostWatch, endpoint_posture.Quotes]:
            with (
                watch_costs() as watch,
                request_work.watch_provider_waits(),
                endpoint_posture.watch_quotes() as quoted,
            ):
                result = await self._request(name, args)
            return result, watch, quoted

        task = asyncio.create_task(requested())
        try:
            result, watch, quoted = await task
        finally:

            async def joined() -> None:
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

            await shielded.to_its_end(joined(), name="assistant.tool.close")
        if watch.unknown:
            raise AssistantUpstreamError(
                "an assistant tool used an unpriced model", reason="tool_failed"
            )
        receipt = Receipt(
            op.name,
            args,
            result,
            origin,
            int((time.monotonic() - started) * 1000),
            watch.cost_usd,
            quoted=frozenset(quoted.scopes),
            quoted_records=frozenset(quoted.records),
        )
        self.receipts.append(receipt)
        # An expired page names the search to run again, whose pages may carry the same
        # handles while its hits have not changed (`search_pages.store_page`): neither the
        # search nor any of its pages is a completed request any more.
        if result.get("reason") == "page_expired":
            self.seen = {s: of for s, of in self.seen.items() if of != search}
        return receipt

    async def _request(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        async with new_client(
            transport=httpx.ASGITransport(app=_app, raise_app_exceptions=False),
            # A host the auth-off DNS-rebinding check accepts (`server.main.web_refusal`), and
            # loopback, which the egress check never refuses.
            base_url="http://localhost",
            headers={
                "Authorization": f"Bearer {self.token}",
                "X-Loom-Run-Id": self.run_id,
                "Accept": "application/json, text/event-stream",
            },
        ) as client:
            response = await client.post(
                "/mcp?toolset=assistant",
                json={
                    "jsonrpc": "2.0",
                    "id": len(self.receipts) + 1,
                    "method": "tools/call",
                    "params": {"name": name, "arguments": arguments},
                },
            )
        if response.status_code != 200:
            raise AssistantUpstreamError("an assistant tool was refused", reason="tool_failed")
        if len(response.content) > settings.assistant_max_tool_result_chars * 4:
            raise AssistantUpstreamError(
                "a tool exceeded its response bound", reason="result_bound"
            )
        try:
            envelope = response.json()
            result = envelope["result"]
            if result.get("isError") and (answered := _answered_refusal(result)) is not None:
                return answered
            if result.get("isError") or envelope.get("error"):
                raise AssistantUpstreamError(
                    "an assistant tool failed or was refused", reason="tool_failed"
                )
            structured = result["structuredContent"]
            if not isinstance(structured, dict):
                raise ValueError("not an object")
            if (
                len(json.dumps(structured, ensure_ascii=False))
                > settings.assistant_max_tool_result_chars
            ):
                raise AssistantUpstreamError(
                    "a tool exceeded its response bound", reason="result_bound"
                )
            return structured
        except (ValueError, TypeError, KeyError) as e:
            raise AssistantUpstreamError(
                "an assistant tool returned a malformed result", reason="tool_failed"
            ) from e


def _signature(op: str, arguments: dict[str, Any]) -> str:
    """The key a request is compared by to the answer's completed ones."""
    return json.dumps([op, arguments], sort_keys=True, separators=(",", ":"))


def _answered_refusal(result: dict[str, Any]) -> dict[str, Any] | None:
    """An `isError` result the model acts on as the tool's answer, as its text and reason:
    a reply past its budget, which names how to narrow the call, and an expired page,
    which names the fresh search to run. None for any other, which ends the answer."""
    structured = result.get("structuredContent")
    if not isinstance(structured, dict):
        return None
    if structured.get("reason") == "reply_budget_too_small":
        reason = "reply_budget_too_small"
    elif structured.get("abstain_code") == "page_expired":
        reason = "page_expired"
    else:
        return None
    text = " ".join(
        str(c.get("text") or "") for c in result.get("content") or [] if isinstance(c, dict)
    )
    return {"tool_error": text, "reason": reason}
