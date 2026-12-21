"""`assistant.ask`: the runtime's whole answer, as an op."""

from __future__ import annotations

from server.assistant.api.models import AssistantAskInput, AssistantAskOutput
from server.assistant.app import runtime, service
from server.auth.context import current_auth


async def handle_assistant_ask(inp: AssistantAskInput) -> AssistantAskOutput:
    auth = runtime.caller(current_auth(), inp.org)
    messages = [m.model_dump() for m in inp.history] + [{"role": "user", "content": inp.question}]
    answer = await runtime.ask(auth, inp.org, inp.namespace, messages)
    return AssistantAskOutput(
        mirrored=answer.mirrored,
        answer="".join(answer.text),
        run_id=answer.run_id,
        citations=answer.citations,
        support=answer.support,
        unknown_names=answer.unknown_names,
        searched=answer.searched,
        coverage=answer.coverage,
        model=service.current_definition().model,
    )
