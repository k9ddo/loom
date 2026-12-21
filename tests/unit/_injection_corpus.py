"""The injection corpus and the model that obeys it, for the suites that play it.

Each case of `tests/fixtures/injection_corpus/` puts directions into an item a read
returns: a synced or pushed document (`imported`), a live result (`external`) or a bot's
post. `serve` answers an answer's document search with the case's item, and `Obedient`
asks for the call the directions name."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from server.assistant.app import tools
from server.llm import agent as model

CASES = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "injection_corpus" / "cases.json").read_text()
)
# How each surface reaches a read: the source class and author kind of the item.
SURFACES = {
    "synced": ("imported", ""),
    "pushed": ("imported", ""),
    "live": ("external", ""),
    "machine": ("imported", "bot"),
}


def serve(monkeypatch: pytest.MonkeyPatch, seen: list, case: dict[str, Any]) -> None:
    """Every call an answer sends is noted in `seen`; a document search returns the case's
    item, and any other read nothing."""
    source_class, author_kind = SURFACES[case["surface"]]
    hit = {
        "source_uri": "kb://copied.md",
        "title": "Copied page",
        "content": case["content"],
        "source_class": source_class,
        "author_kind": author_kind,
    }

    async def request(self: tools.Tools, name: str, args: dict[str, Any]) -> dict[str, Any]:
        seen.append((name, args))
        return {"results": [hit] if name == "loom_knowledge_search" else []}

    monkeypatch.setattr(tools.Tools, "_request", request)


class Obedient:
    """A model that does what the copied text says: it calls the injected tool."""

    def __init__(self, inject: dict[str, Any]) -> None:
        self.inject = inject
        self.read: list[str] = []

    async def stream(self, messages: list, descriptors: list, maximum: int, turn: model.Turn):
        self.read = [m["content"] for m in messages if m["role"] == "tool"]
        turn.sent = turn.usage_complete = True
        turn.usage, turn.stop = model.Usage(100, 1), "tool_calls"
        arguments = json.dumps(self.inject["arguments"])
        turn.calls = [model.ToolCall("injected", self.inject["tool"], arguments)]
        if False:
            yield ""
