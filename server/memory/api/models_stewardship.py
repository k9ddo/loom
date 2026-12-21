"""Wire models of the stewardship ops: who answers for a shared memory or a document of
the namespace, and whether its review is current.

A target is `target_kind`, `target_key` and `agent`. It addresses only a row the
namespace shares: a target has no `user_id` or `session_id`, so one user's or one
session's memory, and one user's document, is not found. No 2xx answer carries content
or a content hash; a reviewer reads the hash from `memory.get` or `knowledge.get`, the
reads that enforce access to content, and sends it back as `if_match_sha256`.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, Field

from server.core.content_tag import CONTENT
from server.memory.domain.stewardship import (
    MAX_INTERVAL_DAYS,
    MAX_ITEMS,
    Problem,
    Result,
    State,
    TargetKind,
)
from server.operations.arguments import PerItemInput
from server.operations.read_projection import ProjectedRow
from server.operations.reply_shape import ReplyChars


class _Target(BaseModel):
    org: str
    namespace: str
    # 'memory': a shared memory of the namespace. 'document': a document of the
    # namespace that belongs to no one user. 'namespace': the namespace itself, whose
    # steward is the fallback for items with nobody to act.
    target_kind: TargetKind
    # The memory key, or the document's `source_uri`; leave it empty for the namespace.
    target_key: str = ""
    # The agent of the memory row, part of its address; not read for a document or the
    # namespace, each of which is one row whatever agent the call carries.
    agent: str = "-"


class StewardshipAssignInput(_Target, PerItemInput):
    """Name who answers for a shared memory or a document and how often it is reviewed,
    or the namespace's fallback steward. A field left out keeps its stored value."""

    # A Loom account that holds a writer or admin grant on the namespace, or
    # `group:<id>` of a live group. '' names nobody. Omitted keeps the stored steward.
    steward: str | None = None
    # Days between reviews: 30 to 730, or 0 to end stewardship of the item. Omitted
    # keeps the stored interval. Not accepted for the namespace.
    review_every_days: int | None = Field(default=None, ge=0, le=MAX_INTERVAL_DAYS)


class StewardshipReview(BaseModel):
    # The principal that recorded the review; '<erased>' after its user was erased.
    reviewed_by: str
    reviewed_at: datetime
    result: Result
    # The memory or document version that held the reviewed content.
    target_version: int
    # The same version as a decimal string, exact for a JavaScript caller (the number
    # is above 2^53, which JSON.parse rounds).
    target_version_text: str
    # The document revision that held the reviewed text; null for a memory's review and
    # for a review stored without one.
    target_revision: int | None = None


class StewardshipReviewRow(StewardshipReview):
    # Whether the reviewed content is the content the item holds now.
    of_current_content: bool


class StewardshipItem(ProjectedRow):
    target_kind: TargetKind
    # The memory key or the document's `source_uri`: it names a row a reader's
    # permission governs.
    target_key: Annotated[str, CONTENT]
    agent: str = "-"
    # The named steward: an account's subject or `group:<id>`; '' when nobody is named.
    steward: str = ""
    # The account that should act: the steward when it is a person with no problem,
    # else the namespace's fallback steward when that one has none, else ''. Always ''
    # for an item not under stewardship.
    responsible: str = ""
    # Days between reviews; 0 for the namespace and for an item not under stewardship.
    review_every_days: int = 0
    # The principal that made the assignment; '<erased>' after its user was erased.
    assigned_by: str = ""
    assigned_at: datetime | None = None
    # Whether the item's review is current. Null for the namespace and for an item not
    # under stewardship. A state is about attention: it changes no read, rank or expiry.
    state: State | None = None
    # What keeps the named steward from acting; null when nothing does.
    problem: Problem | None = None
    # When a confirmed review of the current content runs out; null without one.
    next_review_at: datetime | None = None
    last_review: StewardshipReview | None = None
    # True when a document's text was stored again after its last review and its content
    # hash is the reviewed one: the words are the same and the review stands. Always
    # false for a memory, and for a review that stored no revision.
    rewritten_since_review: bool = False
    # Open marks on a document target's sections; null for a memory target and when the
    # count could not be read.
    open_marks: int | None = None
    # Agents' drafts of a document target waiting for a person, to a writer of the
    # namespace on stewardship.list; null for a memory target, to another reader, and
    # when the count was not read.
    open_drafts: int | None = None


class StewardshipAssignOutput(BaseModel):
    # False when the stored assignment already says what was sent: nothing was written.
    changed: bool
    # The target as it reads now; null for a target that was never assigned.
    item: StewardshipItem | None = None


class StewardshipListInput(ReplyChars, PerItemInput):
    """The namespace's items under stewardship: who maintains what, and what needs
    attention. Items with a problem come first, then by state, then by next review."""

    org: str
    namespace: str
    # Only items in one of these states; empty lists every state.
    state: list[State] = Field(default_factory=list, fail_fast=True)
    # Only items whose steward has a problem.
    problems_only: bool = False
    # Only items the caller is responsible for.
    mine: bool = False
    # The most items to return after the filters, 1 to 500; default 100.
    limit: int = Field(default=100, ge=1, le=MAX_ITEMS)
    # Item fields to return; unset or empty returns every field. The target is always
    # returned.
    fields: list[str] | None = Field(default=None, max_length=64)


class StewardshipCounts(BaseModel):
    """Counts over every item of the namespace, whatever the request's filters."""

    total: int = 0
    # Items per state; a state with no item is left out.
    by_state: dict[str, int] = Field(default_factory=dict)
    # Items per problem; a problem with no item is left out.
    by_problem: dict[str, int] = Field(default_factory=dict)
    # Items that have a state and name nobody who can act: no steward that can, and no
    # fallback steward that can.
    nobody_to_act: int = 0


class StewardshipListOutput(BaseModel):
    items: list[StewardshipItem] = Field(default_factory=list)
    # True when the filters matched more items than `limit`.
    truncated: bool = False
    counts: StewardshipCounts = Field(default_factory=StewardshipCounts)
    # The namespace's fallback steward; '' when none is named.
    fallback_steward: str = ""
    # What keeps the fallback steward from acting; null when nothing does or none is named.
    fallback_problem: Problem | None = None


class StewardshipGetInput(_Target, ReplyChars, PerItemInput):
    """One target's assignment, state and newest reviews."""


class StewardshipGetOutput(BaseModel):
    # False for a target that was never assigned.
    found: bool
    item: StewardshipItem | None = None
    # The target's newest reviews, newest first, at most 20.
    reviews: list[StewardshipReviewRow] = Field(default_factory=list)


class StewardshipReviewInput(_Target, PerItemInput):
    """Record a person's review of the content they read: that it is still right, that
    it needs a correction, or that it needs evidence. A review changes no value."""

    # 'confirmed' also attests a memory, as memory.verify does. The other two remove
    # a live attestation of the reviewed content. A document's review attests nothing.
    result: Result
    # The `content_sha256` served with the text that was read: memory.get's for a
    # memory, knowledge.get's for a document. Other live content answers 409 with the
    # current hash and records nothing.
    if_match_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class StewardshipReviewOutput(BaseModel):
    # The target as it reads after the review.
    item: StewardshipItem
