"""Operations over the wire models in `server.memory.api.models_loom_search`."""

from __future__ import annotations

from server.memory.api.models_loom_search import SearchInput, SearchOutput
from server.memory.app.loom_search.handler import handle_search
from server.memory.app.read_receipts import records_receipts, search_query_items
from server.memory.app.served_reads import records_served, search_query_keys
from server.operations.base import Operation, Role
from server.operations.reply_shape import ReplyShape

search = Operation(
    name="search.query",
    # MCP serves it as the `loom_search` tool (synthetic descriptor).
    mcp_tool="loom_search",
    input_model=SearchInput,
    output_model=SearchOutput,
    handler=records_served(search_query_keys)(records_receipts(search_query_items)(handle_search)),
    idempotent=True,
    required_role=Role.VIEWER,
    maturity="experimental",
    reply_shape=ReplyShape(
        kind="items",
        paths=(
            "memory.results",
            "knowledge.results",
            "conversations.results",
            "tracker.results",
            "catalog.results",
        ),
        narrow=("top_k", "sections", "bodies"),
        # The memory section's reader block repeats its hits' excerpts.
        derived=(("memory.results", ("memory.reader_block", "memory.reader_instructions")),),
    ),
)

OPERATIONS = [search]
