"""Wire models of `knowledge.draft_decide`: a person publishes or rejects an agent's
document draft held under Agent drafts."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

from server.knowledge.api.models_anchors import ClientChannelIn, DraftOut, MarkRef
from server.knowledge.domain.drafts import NOTE_CHARS_MAX
from server.operations.arguments import PerItemInput
from server.operations.base import MCP_HIDDEN


class KnowledgeDraftDecideInput(PerItemInput):
    """Publish or reject a document draft: an agent's edit held under Agent drafts. A
    person with writer role decides; publish sends the content_sha256 of the draft text
    read, reject a note. Not skill drafts (skill.decide) nor suite drafts."""

    org: str
    namespace: str
    # The document the draft changes.
    source_uri: str
    # The draft to decide: `draft_id` from knowledge.get or knowledge.list.
    draft_id: str = Field(min_length=36, max_length=36)
    decision: Literal["publish", "reject"]
    # publish: the content_sha256 of the draft text you read (knowledge.get with
    # `draft_id`); a draft whose title or text changed since answers 409.
    approved_sha256: str = Field(default="", max_length=64)
    # Why, up to 500 characters; required to reject.
    note: str = Field(default="", max_length=NOTE_CHARS_MAX)
    client_channel: ClientChannelIn = Field(default="http", json_schema_extra=MCP_HIDDEN)


class KnowledgeDraftDecideOutput(BaseModel):
    outcome: Literal["published", "rejected"]
    # The document's live revision after the call; 0 when none is live.
    revision: int
    # The decided draft, without its text.
    draft: DraftOut
    # The stale marks publishing the draft settled, with the anchors it closed.
    marks_cleared: list[MarkRef] = []
    # The other drafts of the document this publish outdated.
    outdated_drafts: list[str] = []
