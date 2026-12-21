"""Wire models of `knowledge.source.list_org`: every document source of an org and every
live registration with recent legs, in the namespaces the caller's org-wide scope reads,
as the dashboard's Health → Sources lists them (docs/features/knowledge.md, Every
source's health)."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from server.core.read_envelope import Envelope, NextCall, SourceState
from server.knowledge.api.models_catalog import KnowledgeSourceRate
from server.knowledge.api.models_sources import (
    DependencyHoldOut,
    FailedCountsOut,
    KnowledgeSourceDisabled,
)

# The most rows one page holds.
LIST_ORG_PAGE_MAX = 200  # not a setting: a wire bound clients validate against


class SourceListOrgInput(BaseModel):
    """Every source of the org, a page at a time, for an org admin.

    It lists the namespaces you read. A synced row is a document source's sync state, last
    sync, bound and upstream rate; a live row is a live registration's breaker and its
    outcomes over the last day."""

    org: str = Field(min_length=1, max_length=128)
    # synced: the document sources; live: the live registrations with a leg in the last
    # 24 hours or a breaker change in the last 7 days.
    rows: Literal["synced", "live"] = "synced"
    # Rows a page holds, at most 200.
    page_size: int = Field(default=50, ge=1, le=LIST_ORG_PAGE_MAX)
    # The cursor of the answer's `next`; it reads back only for the same org and rows.
    cursor: str | None = Field(default=None, max_length=1024)


class OrgSourceRow(BaseModel):
    # The namespace the source is registered in.
    namespace: str
    # The source's name, unique in its namespace.
    name: str
    # What it reads, as `knowledge.source.list` names it: gdrive, slack, ...; a worker's
    # registration reads `mcp`.
    kind: str
    # How current its copies are, by the rule a read's coverage and the catalogue card use;
    # a row that shows its rate also reads paused while that budget is paused.
    state: SourceState = "unknown"
    # When its last sync turn ended; null before the first.
    last_synced_at: datetime | None = None
    # The age its copies may reach before it reads as behind; null with none.
    lag_bound_s: int | None = None
    # The last turn's error, as the namespace's readers are shown it; empty for none.
    detail: str = ""
    # Its upstream budget, for an admin of the namespace; null for anyone else, when the
    # budget store did not answer, and for a connected source, whose budget is its owner's
    # account connection's.
    rate: KnowledgeSourceRate | None = None
    # Whether the caller administers the row's namespace.
    can_retry: bool = False
    failed_counts: FailedCountsOut | None = Field(
        default=None,
        description="The source's failed items by class, as knowledge.source.list shows "
        "them; null for a source a worker syncs, a mirrored source, and before a turn "
        "that read its waits.",
    )
    status: str = Field(
        "",
        description="The last turn's sync status, as knowledge.source.list shows it: ok, "
        "failed, rate_limited, upstream_disabled and the others; empty before any turn.",
    )
    disabled: KnowledgeSourceDisabled | None = Field(
        None,
        description="With status upstream_disabled: the reason, the admin action and when "
        "it was recorded.",
    )
    dependency_hold: DependencyHoldOut | None = Field(
        None,
        description="With status dependency_hold: the dependency the sync waits for, as "
        "knowledge.source.list shows it.",
    )


class OrgLiveRow(BaseModel):
    # The namespace the live source is registered in.
    namespace: str
    # The live source's name, unique in its namespace.
    name: str
    # The engine its legs query, such as clickhouse.
    engine: str
    # open when any live process's breaker is open, half_open when any is probing.
    breaker: Literal["closed", "open", "half_open"]
    # When the earliest open breaker opened; null unless one is open.
    opened_at: datetime | None = None
    # Legs over the last 24 hours by outcome: "<state>" or "<state>:<reason>".
    outcomes_24h: dict[str, int] = Field(default_factory=dict)
    # Live legs the org may run at once across the deployment (live_legs_in_flight_per_org),
    # the same on every row; each process takes a share.
    org_cap: int = 0


class SourceListOrgOutput(Envelope):
    # The document sources, by namespace and name (rows=synced).
    sources: list[OrgSourceRow] = Field(default_factory=list)
    # The live registrations, by namespace and name (rows=live).
    live: list[OrgLiveRow] = Field(default_factory=list)
    # The call that reads the next page; null on the last.
    next: NextCall | None = None
