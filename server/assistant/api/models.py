"""Wire models of `assistant.ask`: one question to the Loom assistant, answered whole."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field

from server.assistant.domain.citation_fields import CITATION_TAGS_MAX, SNIPPET_CHARS, DateKind
from server.assistant.domain.limits import MAX_HISTORY, MAX_MESSAGE_CHARS
from server.core.content_tag import CONTENT
from server.core.read_envelope import Coverage

# What one request carries: the chat route holds its messages to the same bounds.


class AssistantMessage(BaseModel):
    role: Literal["user", "assistant"] = Field(
        ..., description="Who said it: the caller (`user`) or the assistant."
    )
    content: str = Field(
        ...,
        max_length=MAX_MESSAGE_CHARS,
        description="What was said, as text, at most 20,000 characters.",
    )


class AssistantAskInput(BaseModel):
    org: str
    namespace: str
    question: str = Field(
        ...,
        min_length=1,
        max_length=MAX_MESSAGE_CHARS,
        description=(
            "The question about this namespace, answered as the caller, at most 20,000 characters."
        ),
    )
    history: list[AssistantMessage] = Field(
        default_factory=list,
        max_length=MAX_HISTORY,
        description=(
            "Earlier turns of the conversation, oldest first, at most 50; empty by default. "
            "Loom stores none."
        ),
    )


class AssistantCitation(BaseModel):
    """One citation an answer wrote, as Loom checked it when the answer ended."""

    kind: Literal["memory", "doc", "help", "code", "sql"]
    # The citation as the answer wrote it.
    text: str
    # True when the answer's own tool calls read the memory key or ran the statement, or
    # the document or this build's documentation page holds the section, or a code
    # result returned the cited path and line span.
    verified: bool = False
    # Why it is not verified ('' when it is).
    reason: str = ""
    # The memory key, document source, documentation page or code path it names ('' for
    # sql).
    ref: Annotated[str, CONTENT] = ""
    # For a verified help citation, the section's anchor on its rendered page; '' for the
    # whole page and for every other kind.
    anchor: str = ""
    # The fields below are copied from the item of the read a verified citation matched;
    # each is '', empty or false on an unverified or help citation, and where that read
    # carried none.
    title: str = Field(default="", description="The cited item's title.")
    link: str = Field(default="", description="The item's https link at its source.")
    date: str = Field(
        default="",
        description="The date to show, ISO UTC: the modified date, else the created one.",
    )
    date_kind: DateKind = Field(
        default="", description="Which date `date` is: created, modified, or '' for none."
    )
    modified_at: str = Field(
        default="", description="When the item last changed at its source, ISO UTC."
    )
    created_at: str = Field(
        default="", description="When the item was created at its source, ISO UTC."
    )
    synced_at: str = Field(
        default="", description="When its source last confirmed the copy current, ISO UTC."
    )
    status: str = Field(
        default="", description="The item's lifecycle status, such as current or archived."
    )
    authority: str = Field(
        default="", description="How far readers may rely on the item's source, as graded."
    )
    complete: bool = Field(
        default=False, description="True when the read covered the cited item completely."
    )
    origin: Annotated[dict[str, Any] | None, CONTENT] = Field(
        default=None, description="Where the cited passage sits in its item (its locator)."
    )
    namespace: str = Field(default="", description="The namespace the read found the item in.")
    source: str = Field(default="", description="The name of the source that wrote the item.")
    source_kind: str = Field(default="", description="The kind of that source, such as wiki.")
    tags: Annotated[list[str], CONTENT] = Field(
        default_factory=list,
        max_length=CITATION_TAGS_MAX,
        description="The item's tags, at most 20.",
    )
    snippet: str = Field(
        default="",
        max_length=SNIPPET_CHARS,
        description=(
            "The passage of the cited item that a provider citation points at, else the "
            "start of its text, at most 200 characters."
        ),
    )
    sql_digest: str = Field(
        default="", description="For sql: the digest of the statement the read ran."
    )


class AssistantAskOutput(BaseModel):
    mirrored: bool = Field(
        default=False,
        description=(
            "True when this answer is private to the caller's protected session; false by default."
        ),
    )
    # The assistant's answer, with its citations as the agent wrote them.
    answer: str = ""
    # The answer's id: the run its tool calls are ledgered under (agent_events.run_id).
    run_id: str = ""
    # The model that answered.
    model: str = ""
    # Each citation in `answer`, checked when the answer ended.
    citations: list[AssistantCitation] = Field(default_factory=list)
    # How far the answer rests on what Loom holds: supported, unsupported, unchecked or none
    # (no claim, such as a greeting or an abstention); default unchecked.
    support: str = "unchecked"
    # Op names the answer writes in backticks, and LOOM_* names anywhere in it, that this
    # build neither serves nor documents: names it may have invented.
    unknown_names: list[str] = Field(default_factory=list)
    searched: list[str] = Field(
        default_factory=list,
        description=(
            "What the answer's searches covered, one entry per distinct set of filters: "
            "the sources named, else 'all sources', then the other filters in parentheses."
        ),
    )
    coverage: Coverage | None = Field(
        default=None,
        description=(
            "The union of the coverage blocks of the answer's searches; null when it made "
            "no search that reports one."
        ),
    )
