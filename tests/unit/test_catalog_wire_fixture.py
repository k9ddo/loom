"""The dashboard's `knowledge.catalog` types are the server's: each interface in
frontend/src/api/catalog.ts names the fields of its server model, and
`frontend/src/api/catalog.fixture.json`, a viewer's and a namespace admin's page written
from the server models, type-checks against those interfaces (`catalog.test.ts`) and feeds
the Catalogue's tests. `LOOM_UPDATE_CATALOG_FIXTURE=1` writes the file again."""

from __future__ import annotations

import json
import os
import re
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from server.core.read_envelope import Envelope
from server.knowledge.api.models_catalog import (
    CardLifecycle,
    CardLintFinding,
    CatalogCard,
    CatalogItem,
    ClocksView,
    ClockView,
    CostView,
    DataSetView,
    ExampleResult,
    KnowledgeCatalogOutput,
    KnowledgeSourceRate,
    ModeView,
    PendingItem,
    ProbeView,
    PushedSet,
    RungView,
    SourceCardSummary,
    WordView,
)
from server.knowledge.domain.catalog_card import CardExample

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "frontend/src/api/catalog.fixture.json"
CATALOG_TS = ROOT / "frontend/src/api/catalog.ts"

AT = datetime(2026, 12, 1, 9, 30, tzinfo=UTC)
NS = "eng"
ROLLING = RungView(name="rolling", days=28)
MODE = ModeView(
    computed=ROLLING,
    capability_ceiling=RungView(name="index"),
    terms_ceiling=RungView(name="index"),
    admin_choice=ROLLING,
    missing=["list_changes"],
)
EXAMPLES = [
    CardExample(query="Which runbook covers a failed deploy?", tags=["team:platform"]),
    CardExample(query="Who owns the paging rota?", fields=["label"]),
    CardExample(query="What changed in the release checklist?"),
]


def _runbooks(*, admin: bool) -> CatalogCard:
    """A source every reader of the namespace reads: every part filled, a probe that found
    nothing for one example, and to an admin its spend, budget and lint."""
    return CatalogCard(
        name="runbooks",
        namespace=NS,
        kind="web",
        engine="native",
        authority="authoritative",
        owner="namespace",
        state="current",
        description="Holds the team's runbooks since 2024; dates are edit dates.",
        tags=["team:platform"],
        documents=120,
        facet_prefixes=["created:", "path:"],
        mode=MODE,
        quality_tier="rolling",
        capabilities={
            "listing": WordView(declared=True, proven=True, proven_at=AT),
            "list_changes": WordView(
                declared=True, proven=False, reason="no_report" if admin else ""
            ),
        },
        clocks=ClocksView(
            content=ClockView(at=AT, bound_s=900, state="current"),
            permissions=None,
            discoverability=ClockView(bound_s=0, state="not_applicable"),
            deletion=ClockView(at=AT, bound_s=259200, state="behind"),
        ),
        data_sets=[DataSetView(name="documents", mode=MODE)],
        items=[
            CatalogItem(
                key="folder:ops",
                name="Operations",
                visibility="full",
                description="Deploy and incident runbooks.",
                tags=["topic:incidents"],
                documents=80,
                oldest_at=AT,
                newest_at=AT,
                content_state="current",
            )
        ],
        tags_pending=False,
        lifecycle=CardLifecycle(
            status="current", archived_on=date(2027, 1, 31), preferred=["eng/handbook"]
        ),
        card_lint=(
            [
                CardLintFinding(
                    rule="missing_limits",
                    action="advise",
                    field="description",
                    detail="where it stops",
                )
            ]
            if admin
            else None
        ),
        examples=EXAMPLES,
        probe=ProbeView(
            ran_at=AT,
            failing=True,
            examples=[
                ExampleResult(example=0, outcome="ok"),
                ExampleResult(example=1, outcome="no_hit"),
                ExampleResult(example=2, outcome="unknown", reason="TimeoutError"),
            ],
        ),
        missing_fields=["label"],
        rate=(
            KnowledgeSourceRate(
                state="throttled",
                declared_rps=2.0,
                learned_rps=0.5,
                rate_rps=0.5,
                rate_limited_24h=3,
            )
            if admin
            else None
        ),
        cost_30d=(
            CostView(embedding_usd=0.42, extraction_usd=0.1, includes_mirrors=True)
            if admin
            else None
        ),
    )


def _private(*, admin: bool) -> CatalogCard:
    """A mirrored chat source: a viewer reads its content clock and none of its items; an
    admin its clocks as codes, its private channel `p` by name and the channel waiting for
    its notice, and its spend without its mirror's."""
    return CatalogCard(
        name="private-chat",
        namespace=NS,
        kind="slack",
        engine="native",
        owner="namespace",
        state="behind",
        documents=4,
        facet_prefixes=["channel:", "created:"],
        mode=ModeView(
            computed=RungView(name="index"),
            capability_ceiling=RungView(name="index"),
            terms_ceiling=RungView(name="index"),
        ),
        quality_tier="indexed_mirrored",
        # The same words as the other card's: a JSON import types a list of cards with
        # different capability keys as optional undefined ones, which no record admits.
        capabilities={
            "listing": WordView(declared=True, proven=True, proven_at=AT),
            "list_changes": WordView(declared=False, proven=False),
        },
        clocks=ClocksView(
            content=ClockView(at=AT, bound_s=900, state="behind"),
            permissions=ClockView(bound_s=3600, state="current") if admin else None,
            deletion=ClockView(bound_s=259200, state="withheld") if admin else None,
        ),
        items=(
            [
                CatalogItem(
                    key="channel:P001",
                    name="p",
                    visibility="name_only",
                    follow_state="ok",
                    confirmation="confirmed",
                    listing_state="stale",
                )
            ]
            if admin
            else []
        ),
        pending_notice=(
            [
                PendingItem(
                    namespace=NS,
                    source="private-chat",
                    item_key="channel:W002",
                    name="incident-review",
                    private=True,
                    pending_since=AT,
                    age_s=10800,
                )
            ]
            if admin
            else []
        ),
        card_lint=[] if admin else None,
        cost_30d=(
            CostView(embedding_usd=0.0034, extraction_usd=0.0, includes_mirrors=False)
            if admin
            else None
        ),
    )


def _page(*, admin: bool) -> KnowledgeCatalogOutput:
    return KnowledgeCatalogOutput(
        sources=[_runbooks(admin=admin), _private(admin=admin)],
        repository_sets=[
            CatalogCard(
                type="repository_set",
                name="repo:acme-docs",
                namespace=NS,
                kind="repository",
                engine="native",
                owner="namespace",
                state="unknown",
                description="The design notes of the acme repository.",
                documents=12,
            )
        ],
        pushed_sets=[PushedSet(namespace=NS, tag="release:2026.12", documents=3, newest_at=AT)],
        summary=[f"{NS}/follow: follows 500 channels"],
    )


def _written() -> dict[str, Any]:
    return {
        "viewer": _page(admin=False).model_dump(mode="json"),
        "admin": _page(admin=True).model_dump(mode="json"),
    }


# Fails when a server model's change is not written to the fixture the dashboard's types
# are checked against.
def test_the_fixture_is_the_server_models_answer() -> None:
    written = _written()
    text = json.dumps(written, indent=2, ensure_ascii=False) + "\n"
    if os.environ.get("LOOM_UPDATE_CATALOG_FIXTURE") == "1":
        FIXTURE.write_text(text, encoding="utf-8")
    assert json.loads(FIXTURE.read_text(encoding="utf-8")) == written, (
        "frontend/src/api/catalog.fixture.json is stale: run with LOOM_UPDATE_CATALOG_FIXTURE=1"
    )


def _keys(value: Any, model: type[BaseModel], found: set[str]) -> None:
    """Every field of `model` the dumped `value` (or any value nested in it) carries."""
    if isinstance(value, dict):
        found.update(k for k in value if k in model.model_fields)
        for v in value.values():
            _keys(v, model, found)
    elif isinstance(value, list):
        for v in value:
            _keys(v, model, found)


# The models the dashboard reads a catalogue answer through, each to its interface.
MIRRORED: dict[str, type[BaseModel]] = {
    "WordView": WordView,
    "RungView": RungView,
    "ModeView": ModeView,
    "ClockView": ClockView,
    "ClocksView": ClocksView,
    "DataSetView": DataSetView,
    "CatalogItem": CatalogItem,
    "PendingItem": PendingItem,
    "ExampleResult": ExampleResult,
    "ProbeView": ProbeView,
    "CardExample": CardExample,
    "CardLifecycle": CardLifecycle,
    "CostView": CostView,
    "CardLintFinding": CardLintFinding,
    "SourceCardSummary": SourceCardSummary,
    "CatalogCard": CatalogCard,
    "PushedSet": PushedSet,
}


def _interfaces() -> dict[str, set[str]]:
    """Each interface of catalog.ts by name, with the names of its fields."""
    out: dict[str, set[str]] = {}
    for name, body in re.findall(
        r"^export interface (\w+) \{\n(.*?)^\}", CATALOG_TS.read_text(), re.M | re.S
    ):
        out[name] = set(re.findall(r"^  (\w+)\??:", body, re.M))
    return out


# Fails when a dashboard type lacks a field its server model answers, names one the server
# does not send, or the fixture leaves a field out, so the type check would not see it.
def test_each_dashboard_type_names_its_server_models_fields() -> None:
    interfaces = _interfaces()
    page = _written()
    for name, model in MIRRORED.items():
        assert interfaces.get(name) == set(model.model_fields), name
        if model is not SourceCardSummary:  # the card of inspect and a write, not this op's
            found: set[str] = set()
            _keys(page, model, found)
            assert found >= set(model.model_fields) - {"continued"}, name
    # The answer's own fields, less the envelope's the dashboard does not read.
    output = set(KnowledgeCatalogOutput.model_fields)
    assert interfaces["KnowledgeCatalogOutput"] <= output
    assert output - set(Envelope.model_fields) <= interfaces["KnowledgeCatalogOutput"]
