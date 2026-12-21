"""memory.move — rename a key and leave the old key readable as a redirect.

A move is a duplicate the caller declared: the destination is written through
the real `memory.set` path, and the source row gains a version with
`status='duplicate'` and `duplicate_of` naming the destination — the shape a
hash-collapsed duplicate already has, so `memory.get`
answers the old key with `canonical_key`, `follow: true` serves the new row,
and search / list hide the old one.

The `depends_on` and `derived_from` edges out of the old key move with the row: each is
copied to the new key with its write time and declaring author, so the move neither
raises nor settles an upstream note.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any

from pydantic import BaseModel, Field

from server.core.content_tag import CONTENT
from server.memory.api.models_common import _Identity
from server.memory.api.models_upstream import Relation
from server.operations.arguments import PerItemInput


class MemoryMoveInput(_Identity, PerItemInput):
    """Rename `from_key` to `to_key`, leaving the old key answering.

    The destination row takes the source's value, type, tags, entities,
    confidence, validity and provenance pointer unless an override below says
    otherwise; the source row becomes a `status='duplicate'` redirect to it
    (`keep_redirect`, default) or is tombstoned. A source that is already a
    redirect answers 409 `ALREADY_REDIRECTED`. A requirement, hypothesis, experiment or
    decision source that holds a kind status or set-aside tag answers 503 `OVERLOADED`
    (`retry_after_s` 30, nothing written) while a replica runs a build that drops them.
    An `agent` of `*` answers 422: name the agent the source row was written under.

    The source's `depends_on` and `derived_from` edges, and an experiment's `supports`,
    `validates`, `refutes` and `tests` edges, are copied to `to_key` with their write times
    and declaring authors; the answer lists the first two, and a hypothesis an experiment
    assessed keeps its status, naming the new key. An edge belongs to a key pair: other
    live rows at `to_key` rest on the copies too, and the edges stay at `from_key` while
    another live row is there; with none left, they are removed from it. Edges into
    `from_key` stay where they are: a row resting on the old key keeps resting on the
    moved row, under its new key, and its notes neither appear nor clear. Without a
    `value` override the moved row keeps its notes; a `value` override is a revision,
    which reads `revised` on the rows resting on it and settles the moved row's own
    notes. A write that merges into a row the store already held writes nothing at
    `to_key`: no edge moves, and the rows resting on the old key read the source as
    `retired`.
    """

    from_key: str = Field(..., description="The key to rename.")
    to_key: str = Field(..., description="The key the row moves to.")
    # Overrides applied to the NEW row only; the source row is never rewritten.
    value: Any = Field(
        default=None,
        description="Rewrite the value on the destination (e.g. the claim-first "
        "text that replaces a JSON blob). Default: the source's value.",
    )
    memory_type: str | None = Field(default=None, description="Default: the source's.")
    tags: list[str] | None = Field(
        default=None,
        description="Default: the source's. Tags under kind-status* and set-aside* come "
        "only from a requirement, hypothesis, experiment or decision source, never from "
        "this list.",
        fail_fast=True,
    )
    entities: list[str] | None = Field(
        default=None, description="Default: the source's.", fail_fast=True
    )
    valid_at: datetime | None = Field(default=None, description="Default: the source's.")
    source_resource_id: str = Field(default="", description="Default: the source's.")
    keep_redirect: bool = Field(
        default=True,
        description="true: the old key stays readable (`memory.get(from_key)` "
        "returns the old row with `canonical_key = to_key`; `follow: true` "
        "serves the new row). false: the old key is tombstoned instead.",
    )
    if_match_sha256: str = Field(
        default="",
        description="Precondition on the SOURCE row's content hash (409 "
        "PRECONDITION_FAILED on mismatch), the memory.set semantics.",
    )
    dry_run: bool = Field(
        default=False,
        description="Report what would happen — destination key, type, value "
        "preview, redirect or tombstone — without writing.",
    )


class CarriedEdge(BaseModel):
    """A watched edge of the old key as the new key holds it after the move."""

    # The new key, which rests on `to_key`.
    from_key: str
    to_key: str
    relation: Relation
    # True when the new key already held this edge live: it is left as it was, so the
    # notes of the rows already there neither appear nor clear.
    already_present: bool = False


class MemoryMoveOutput(BaseModel):
    # Echo of the source key.
    from_key: str
    # Echo of the destination key.
    to_key: str
    # True when the source row now redirects to the destination; False when it
    # was tombstoned (`keep_redirect: false`) or nothing was written (dry run).
    redirected: bool
    # The destination row (empty / 0 on a dry run).
    memory_id: str = ""
    # The destination write's version, as `memory.set` returned it.
    version: int = 0
    # SHA-256 of the destination value, as `memory.set` returned it.
    content_sha256: str = ""
    # memory.set's advisories on the destination write, passed through.
    advisories: list[str] = Field(default_factory=list)
    # Echo of the request's `dry_run`.
    dry_run: bool = False
    # Dry-run preview of the destination: its type and the first 200 chars.
    memory_type: str = ""
    # Dry run only: the first 200 chars of the destination value; "" for a high source,
    # whose value is read by key (memory.get).
    value_preview: Annotated[str, CONTENT] = ""
    # Dry run only: the source's sensitivity tier ('' | low | medium | high).
    sensitivity: str = ""
    # The `depends_on` and `derived_from` edges out of the old key, each copied to the new
    # key with its write time and declaring author, or found there already. An edge into the
    # new key itself is neither copied nor listed: a key never links to itself. Empty when
    # the write merged into a row the store already held.
    edges_carried: list[CarriedEdge] = Field(default_factory=list)
    # The carried edges the new key had removed at or after their own write time: each is
    # written one second after that removal, so it reads as a fresh re-link that settles
    # its notes on every row at the new key.
    edges_refreshed: list[CarriedEdge] = Field(default_factory=list)
    # True when the old key keeps the edges out of it, because other live rows remain
    # there or the write merged into a row the store already held; false when it had none
    # or they were removed from it with its last live row.
    old_edges_kept: bool = False
    # How many other live rows at the new key, among those the caller may read, rest on
    # the carried edges.
    rows_sharing_edges: int = 0
