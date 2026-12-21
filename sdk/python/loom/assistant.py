"""The Loom assistant, asked as this agent's token: `stream` yields an answer as it is
written, `ask` returns it whole. Both send `POST /v1/assistant/chat/completions` with the
agent's namespace; the server checks each citation the answer writes against Loom, as
the caller, when the answer ends. An answer that began is never resent: asking again
is a new answer, with its own spend.

    async for event in agent.assistant.stream("When are deploys frozen?"):
        if isinstance(event, AssistantText):
            print(event.text, end="")
        else:  # the AssistantAnswer, last
            print(event.support, [c.text for c in event.citations if c.verified])
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from loom.errors import LoomError, from_response

if TYPE_CHECKING:
    from loom.agent import Agent

ROUTE = "/v1/assistant/chat/completions"

# How long one read waits by default: the answer is silent while one tool call runs.
DEFAULT_READ_TIMEOUT_S = 300.0


@dataclass(frozen=True)
class AssistantCitation:
    """One citation the answer wrote: `memory`, `doc`, `help`, `code` or `sql`, its text,
    whether Loom verified it, why not, the memory key, document source, documentation
    page or code path it names (`ref`), and a verified help citation's section anchor.

    A verified citation also carries what the item of the read it matched holds: its
    `title`, `link`, the `date` to show and which one it is (`date_kind`, `created` or
    `modified`), `modified_at`, `created_at`, when its source last confirmed the copy
    (`synced_at`), its lifecycle `status`, its source's `authority`, whether the read
    covered it whole (`complete`), where the passage sits (`origin`), its `namespace`,
    the `source` that wrote it and that source's kind (`source_kind`), its `tags` and the
    passage of it a provider citation points at, else the start of its text (`snippet`); a
    `sql` citation adds the statement's `sql_digest`.
    Each is empty where the read carried none, and from an older server. A citation stays
    hashable: the hash leaves out `origin`, which holds a dict."""

    kind: str
    text: str
    verified: bool
    reason: str = ""
    ref: str = ""
    anchor: str = ""
    title: str = ""
    link: str = ""
    date: str = ""
    date_kind: str = ""
    modified_at: str = ""
    created_at: str = ""
    synced_at: str = ""
    status: str = ""
    authority: str = ""
    complete: bool = False
    origin: dict[str, Any] | None = field(default=None, hash=False)
    namespace: str = ""
    source: str = ""
    source_kind: str = ""
    tags: tuple[str, ...] = ()
    snippet: str = ""
    sql_digest: str = ""


@dataclass(frozen=True)
class AssistantStep:
    """One tool call the answer made, as its ledger row shows it: the op, a line saying what
    it did (such as "Couldn't search memories" when the call failed or was refused), and
    whether it succeeded."""

    op: str
    text: str
    ok: bool


@dataclass(frozen=True)
class AssistantText:
    """The next piece of the answer's text."""

    text: str


@dataclass(frozen=True)
class AssistantAnswer:
    """The whole answer: its text, its id (the `run_id` of its ledger rows), the
    model, its checked citations, its token usage and how far it rests on what Loom
    holds (`support`): `supported`, `unsupported`, `unchecked` or `none`, as
    docs/architecture/assistant.md#support defines them; a value this SDK does not know,
    or none from an older server, reads as `unchecked`; and the op and LOOM_* names it
    wrote that the server neither serves nor documents (`unknown_names`).

    `steps`: what it read, oldest first, on a streamed answer; empty when the run made no
    call, when the server could not read the run, or from an older server. `steps_cut`: the
    run held more than 200 ledger rows, so `steps` lists its first ones.

    `searched`: what its searches covered, one entry per distinct set of filters, such as
    "all sources" or "team-wiki (kind wiki; created since 2026-01-01)". `coverage`: the
    union of its searches' coverage blocks (`complete`, `legs`, `sources`, `summary` and
    the rest), None when it made no search that reports one. Both are empty, and None,
    from an older server."""

    text: str
    run_id: str
    model: str = ""
    citations: tuple[AssistantCitation, ...] = ()
    prompt_tokens: int = 0
    completion_tokens: int = 0
    support: str = "unchecked"
    unknown_names: tuple[str, ...] = ()
    steps: tuple[AssistantStep, ...] = ()
    steps_cut: bool = False
    searched: tuple[str, ...] = ()
    coverage: dict[str, Any] | None = field(default=None, hash=False)

    @property
    def verified(self) -> tuple[AssistantCitation, ...]:
        """The citations Loom verified."""
        return tuple(c for c in self.citations if c.verified)


@dataclass
class _Reading:
    text: list[str] = field(default_factory=list)
    run_id: str = ""
    model: str = ""
    citations: tuple[AssistantCitation, ...] = ()
    prompt_tokens: int = 0
    completion_tokens: int = 0
    support: str = "unchecked"
    unknown_names: tuple[str, ...] = ()
    steps: tuple[AssistantStep, ...] = ()
    steps_cut: bool = False
    searched: tuple[str, ...] = ()
    coverage: dict[str, Any] | None = None

    def answer(self) -> AssistantAnswer:
        return AssistantAnswer(
            "".join(self.text),
            self.run_id,
            self.model,
            self.citations,
            self.prompt_tokens,
            self.completion_tokens,
            self.support,
            self.unknown_names,
            self.steps,
            self.steps_cut,
            self.searched,
            self.coverage,
        )


def _citation(c: dict[str, Any]) -> AssistantCitation:
    def text(key: str) -> str:
        return str(c.get(key, ""))

    origin, tags = c.get("origin"), c.get("tags")
    return AssistantCitation(
        text("kind"),
        text("text"),
        c.get("verified") is True,
        text("reason"),
        text("ref"),
        text("anchor"),
        title=text("title"),
        link=text("link"),
        date=text("date"),
        date_kind=text("date_kind"),
        modified_at=text("modified_at"),
        created_at=text("created_at"),
        synced_at=text("synced_at"),
        status=text("status"),
        authority=text("authority"),
        complete=c.get("complete") is True,
        origin=origin if isinstance(origin, dict) else None,
        namespace=text("namespace"),
        source=text("source"),
        source_kind=text("source_kind"),
        tags=tuple(str(t) for t in tags) if isinstance(tags, list) else (),
        snippet=text("snippet"),
        sql_digest=text("sql_digest"),
    )


def _citations(raw: Any) -> tuple[AssistantCitation, ...]:
    return tuple(_citation(c) for c in raw or [] if isinstance(c, dict))


def _steps(raw: Any) -> tuple[AssistantStep, ...]:
    return tuple(
        AssistantStep(str(s.get("op", "")), str(s.get("text", "")), s.get("ok") is True)
        for s in (raw if isinstance(raw, list) else [])
        if isinstance(s, dict)
    )


def _messages(question: str, history: Sequence[dict[str, str]] | None) -> list[dict[str, str]]:
    return [*(history or []), {"role": "user", "content": question}]


class AssistantClient:
    def __init__(self, agent: Agent) -> None:
        self._agent = agent

    def _headers(self, namespace: str | None) -> dict[str, str]:
        ns = namespace or self._agent.namespace
        return {"X-Loom-Namespace": ns} if ns else {}

    async def stream(
        self,
        question: str,
        *,
        history: Sequence[dict[str, str]] | None = None,
        namespace: str | None = None,
        read_timeout_s: float = DEFAULT_READ_TIMEOUT_S,
    ) -> AsyncIterator[AssistantText | AssistantAnswer]:
        """The answer to `question` about `namespace` (default: this agent's), with
        the earlier turns in `history` (`{"role": "user" | "assistant", "content"}`):
        an `AssistantText` for each piece as it is written, then one `AssistantAnswer`.
        A refusal before the answer starts raises its typed error; a failure once it
        has started (The native assistant failing, the answer limit) raises the same way, after
        the text written so far."""
        body = {"stream": True, "messages": _messages(question, history)}
        reading = _Reading()
        complete = False
        async with self._agent.transport.stream(
            ROUTE, json=body, headers=self._headers(namespace), read_timeout_s=read_timeout_s
        ) as resp:
            request_id = resp.headers.get("X-Request-Id", "")
            async for line in resp.aiter_lines():
                if line == "data: [DONE]":
                    complete = True
                    continue
                if complete or not line.startswith("data: "):
                    continue
                try:
                    event = json.loads(line[6:])
                except ValueError:
                    continue  # not JSON: skipped, as the server does
                if not isinstance(event, dict):
                    continue
                if isinstance(event.get("error"), dict):
                    error = event["error"]
                    # A build that sent no status: the answer failed upstream, as a 503.
                    raise from_response(
                        {"detail": error}, _int(error.get("status")) or 503, request_id=request_id
                    )
                text = _read(event, reading)
                if text:
                    yield AssistantText(text)
        if not reading.run_id:
            err = LoomError(f"{ROUTE}: the stream ended before the answer began")
            err.request_id = request_id
            raise err
        if not complete:
            err = LoomError(f"{ROUTE}: the stream ended before completion")
            err.request_id = request_id
            raise err
        yield reading.answer()

    async def ask(
        self,
        question: str,
        *,
        history: Sequence[dict[str, str]] | None = None,
        namespace: str | None = None,
        read_timeout_s: float = DEFAULT_READ_TIMEOUT_S,
    ) -> AssistantAnswer:
        """`stream`, whole: the `AssistantAnswer` once the answer ends."""
        async for event in self.stream(
            question, history=history, namespace=namespace, read_timeout_s=read_timeout_s
        ):
            if isinstance(event, AssistantAnswer):
                return event
        raise AssertionError("unreachable: stream ends with an answer or raises")


def _read(event: dict[str, Any], reading: _Reading) -> str:
    """Fold one chunk into `reading`; the text it adds. Any other `loom.*` event, such
    as one a newer server sends, adds nothing and changes nothing."""
    kind = event.get("object")
    if kind == "loom.citations":
        reading.citations = _citations(event.get("citations"))
        reading.support = _support(event.get("support"))
        names = event.get("unknown_names")
        reading.unknown_names = tuple(str(n) for n in names) if isinstance(names, list) else ()
        reading.steps = _steps(event.get("steps"))
        reading.steps_cut = event.get("steps_cut") is True
        searched, coverage = event.get("searched"), event.get("coverage")
        reading.searched = (
            tuple(s for s in searched if isinstance(s, str)) if isinstance(searched, list) else ()
        )
        reading.coverage = coverage if isinstance(coverage, dict) else None
        return ""
    if isinstance(kind, str) and kind.startswith("loom."):
        # The steps so far while the answer streams, which the answer carries; the end of
        # its text; or an event this SDK does not know.
        return ""
    reading.run_id = reading.run_id or str(event.get("id") or "")
    reading.model = reading.model or str(event.get("model") or "")
    usage = event.get("usage")
    if isinstance(usage, dict):
        reading.prompt_tokens = _int(usage.get("prompt_tokens"))
        reading.completion_tokens = _int(usage.get("completion_tokens"))
    text = ""
    for choice in event.get("choices") or []:
        delta = choice.get("delta") if isinstance(choice, dict) else None
        if isinstance(delta, dict) and isinstance(delta.get("content"), str):
            text += delta["content"]
    reading.text.append(text)
    return text


_SUPPORTS = ("supported", "unsupported", "unchecked", "none")


def _support(value: Any) -> str:
    """The answer's support as the server sent it; an unknown or missing value is
    `unchecked`."""
    return value if isinstance(value, str) and value in _SUPPORTS else "unchecked"


def _int(value: Any) -> int:
    """A count the server sent, or 0 when it is not one."""
    try:
        return int(value or 0)
    except (TypeError, ValueError, OverflowError):  # Infinity is JSON to json.loads
        return 0


__all__ = [
    "AssistantAnswer",
    "AssistantCitation",
    "AssistantClient",
    "AssistantStep",
    "AssistantText",
]
