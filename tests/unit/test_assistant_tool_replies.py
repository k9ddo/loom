"""The assistant asks every read for a reply within its tool result bound, and reads a
reply past its budget, which names how to narrow the call, and an expired page, which names
the fresh search to run, as answers the model acts on. Any other refused call still ends
the answer."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest

from server.assistant.app import tools
from server.core.errors import AssistantUpstreamError
from server.settings import settings
from server.transport.mcp_outcome import PAGE_EXPIRED_TEXT, page_expired_result


def _sent(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The arguments of each tool request, answered with no hits."""
    sent: list[dict[str, Any]] = []

    async def request(self: tools.Tools, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        sent.append(arguments)
        return {"results": []}

    monkeypatch.setattr(tools.Tools, "_request", request)
    return sent


def test_an_assistant_read_asks_for_a_reply_within_its_result_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent = _sent(monkeypatch)
    call = tools.Tools("acme", "team", "token", "run").call
    asyncio.run(call("loom_memory_search", {"query": "policy"}, origin="model_tool"))
    assert sent[0]["reply_chars"] == settings.assistant_max_tool_result_chars


def test_a_long_document_comes_back_cut_within_the_result_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A 200,000-character document, which once ended the answer past the tool result
    bound, is read as the tool's answer: the MCP call fits it to the `reply_chars` the
    assistant sends."""
    from server.knowledge.api.models_knowledge import KnowledgeGetOutput
    from server.transport import gates, mcp_call
    from tests.unit.test_loom_search_mcp_render import ORG, _make_harness, _principal

    _make_harness(monkeypatch)
    content = "".join(f"policy line {i:06d}\n" for i in range(10_527))
    assert len(content) >= 200_000
    document = KnowledgeGetOutput(
        found=True, source_uri="doc/handbook", title="Handbook", content=content
    )

    async def handled(*_args: Any, **_kwargs: Any) -> KnowledgeGetOutput:
        return document

    monkeypatch.setattr(gates, "handled", handled)

    def client(**kw: Any) -> httpx.AsyncClient:
        async def answer(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content)
            out = await mcp_call._call_tool(
                body["id"], body["params"], _principal(), "loom-assistant", "", "assistant"
            )
            return httpx.Response(200, json=out)

        return httpx.AsyncClient(transport=httpx.MockTransport(answer), base_url=kw["base_url"])

    monkeypatch.setattr(tools, "new_client", client)
    tool = tools.Tools(ORG, "team", "token", "run")
    receipt = asyncio.run(tool.call("loom_fetch", {"source_uri": "doc/handbook"}, origin="model"))
    result = receipt.result
    assert receipt.arguments["reply_chars"] == settings.assistant_max_tool_result_chars
    assert result["truncated"] is True and result["cut"]["reason"] == "reply_budget"
    assert content.startswith(result["content"]) and 0 < len(result["content"]) < len(content)
    assert len(json.dumps(result, ensure_ascii=False)) <= settings.assistant_max_tool_result_chars


def _answering(monkeypatch: pytest.MonkeyPatch, *results: dict[str, Any]) -> None:
    """Each `tools/call` answered with the next of `results`, in order."""
    left = iter(results)

    def client(**kw: Any) -> httpx.AsyncClient:
        async def answer(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": next(left)})

        return httpx.AsyncClient(transport=httpx.MockTransport(answer), base_url=kw["base_url"])

    monkeypatch.setattr(tools, "new_client", client)


def _request(arguments: dict[str, Any], name: str = "loom_knowledge_get") -> dict[str, Any]:
    tool = tools.Tools("acme", "team", "token", "run")
    return asyncio.run(tool._request(name, arguments))


def test_a_reply_past_its_budget_is_the_tools_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    text = "reply_chars 2000 is below the 9100 characters this reply needs. Retry with ..."
    _answering(
        monkeypatch,
        {
            "content": [{"type": "text", "text": text}],
            "isError": True,
            "structuredContent": {
                "code": "VALIDATION_FAILED",
                "reason": "reply_budget_too_small",
                "min_reply_chars": 9_100,
            },
        },
    )
    assert _request({"source_uri": "doc/a"}) == {
        "tool_error": text,
        "reason": "reply_budget_too_small",
    }


def test_an_expired_page_is_the_tools_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the `isError` result an MCP search answers an expired page with ends the
    answer instead of telling the model to run the search again."""
    _answering(monkeypatch, page_expired_result())
    page = {"page": "page/x@3", "query": "deploy runbook"}
    assert _request(page, "loom_knowledge_search") == {
        "tool_error": PAGE_EXPIRED_TEXT,
        "reason": "page_expired",
    }


def _structured(payload: dict[str, Any]) -> dict[str, Any]:
    return {"content": [], "isError": False, "structuredContent": payload}


def test_after_an_expired_page_the_search_runs_again_and_its_page_is_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the search an expired page names, or the page that search parks under the
    same handle while its hits have not changed, is refused as a repeated request, or when
    the expiry also frees another search of the answer."""
    follow = {
        "page": "page/0123456789abcdef0123@0",
        "org": "acme",
        "namespace": "team",
        "query": "deploy runbook",
        "reply_chars": 4_000,
    }
    cut = {"results": [{"source_uri": "doc/runbook"}], "cut": {"next": {"arguments": follow}}}
    rest = {"results": [{"source_uri": "doc/deploy"}]}
    other = {"results": [{"source_uri": "doc/rollback"}]}
    _answering(
        monkeypatch,
        _structured(cut),
        _structured(other),
        page_expired_result(),
        _structured(cut),
        _structured(rest),
    )
    tool = tools.Tools("acme", "team", "token", "run")

    def call(arguments: dict[str, Any]) -> dict[str, Any]:
        receipt = asyncio.run(tool.call("loom_knowledge_search", arguments, origin="model"))
        return receipt.result

    assert call({"query": "deploy runbook"}) == cut
    assert call({"query": "rollback plan"}) == other
    assert call(follow)["reason"] == "page_expired"
    # The expiry frees only the search it continues.
    with pytest.raises(AssistantUpstreamError, match="repeated"):
        call({"query": "rollback plan"})
    assert call({"query": "Deploy  runbook"}) == cut
    assert call(follow) == rest
    # A page that was read is a completed request again.
    with pytest.raises(AssistantUpstreamError, match="repeated"):
        call(follow)


def test_each_cursor_of_a_search_is_another_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a search's `cursor` is left out of its repeat key, which refuses the page
    a code search's cursor reads as a repeat of the search."""
    sent = _sent(monkeypatch)
    tool = tools.Tools("acme", "team", "token", "run")

    def call(arguments: dict[str, Any]) -> None:
        asyncio.run(tool.call("loom_code_search", arguments, origin="model"))

    call({"query": "token refresh"})
    call({"query": "token refresh", "cursor": "c1"})
    call({"query": "token refresh", "cursor": "c2"})
    assert [a.get("cursor") for a in sent] == [None, "c1", "c2"]
    with pytest.raises(AssistantUpstreamError, match="repeated"):
        call({"query": "Token  refresh", "cursor": "c1"})
    assert len(sent) == 3


@pytest.mark.parametrize("name", ["loom_help_search", "loom_code_search", "loom_memory_get"])
def test_a_page_is_refused_on_a_tool_that_takes_none(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """Fails when a tool whose input declares no `page` accepts one, which on a search
    would also run the same search again under another repeat key."""
    sent = _sent(monkeypatch)
    tool = tools.Tools("acme", "team", "token", "run")
    with pytest.raises(AssistantUpstreamError, match="outside its bounded schema"):
        asyncio.run(tool.call(name, {"query": "x", "page": "page/x@0"}, origin="model"))
    assert sent == []


def test_the_rows_after_a_cut_document_list_are_read_by_its_cut_next(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the `cursor` a cut `knowledge.list` reply names in `cut.next` (the call's
    arguments with the cursor after the last row kept, `document_reads.list_resume`) is
    refused as an input outside the tool's schema."""
    sent = _sent(monkeypatch)
    tool = tools.Tools("acme", "team", "token", "run")
    first = asyncio.run(tool.call("loom_knowledge_list", {"limit": 50}, origin="model"))
    follow = {**first.arguments, "cursor": "c1"}
    asyncio.run(tool.call("loom_knowledge_list", follow, origin="model"))
    assert sent[1] == follow


@pytest.mark.parametrize(
    "structured",
    [{"code": "ACCESS_DENIED"}, {"code": "VALIDATION_FAILED", "reason": "other"}, None],
)
def test_any_other_refusal_ends_the_answer(
    monkeypatch: pytest.MonkeyPatch, structured: dict[str, Any] | None
) -> None:
    _answering(
        monkeypatch,
        {
            "content": [{"type": "text", "text": "refused"}],
            "isError": True,
            "structuredContent": structured,
        },
    )
    with pytest.raises(AssistantUpstreamError, match="failed or was refused"):
        _request({"source_uri": "doc/a"})
