"""`knowledge.get` of a catalogue card's address, `catalog://<namespace>/<card>`, the call
a catalogue hit's `next` makes (docs/features/knowledge.md, Catalogue hits): the card as
its reader is shown it, rendered as Markdown. The address reads the namespace the
request names and the card now: an address of another namespace, a card the reader is
not shown and one that does not exist answer as a missing document."""

from __future__ import annotations

import json
from collections.abc import Iterable

from server.core.errors import ValidationError
from server.knowledge.api.models_catalog import (
    CatalogCard,
    CatalogItem,
    ClocksView,
    LiveCardView,
    LiveOperationView,
    LiveParamView,
    ModeView,
)
from server.knowledge.api.models_knowledge import KnowledgeGetInput, KnowledgeGetOutput
from server.knowledge.app import catalog
from server.knowledge.domain import doc_lines
from server.knowledge.domain.catalog_card import parse_card_uri, rung_text
from server.knowledge.domain.hidden_text import Served

# The op a live operation's example call names.
_LIVE_QUERY = "live.query"
CARD_FIELDS_REFUSED = (
    "catalog:// addresses a current catalogue card: include_superseded, known_as_of, "
    "revision, draft, draft_id, include_turns, turns_cursor and include_hidden do not apply. "
    "Send the address alone."
)


def check(input: KnowledgeGetInput) -> None:
    """Refuse the fields of a read of a document's past, drafts, turns or hidden text."""
    if (
        input.include_superseded
        or input.known_as_of is not None
        or input.revision is not None
        or input.draft is not None
        or input.draft_id is not None
        or input.include_turns
        or input.turns_cursor is not None
        or input.include_hidden
    ):
        raise ValidationError(CARD_FIELDS_REFUSED)


async def get(input: KnowledgeGetInput) -> KnowledgeGetOutput:
    """The card `input.source_uri` addresses in `input.namespace`, the namespace the
    transport authorized, with its whole text to serve (`_served`); `found` false for an
    address that is not a card's, one of another namespace, and a card the reader is not
    shown."""
    parsed = parse_card_uri(input.source_uri)
    if parsed is None or parsed[0] != input.namespace:
        return KnowledgeGetOutput(found=False, source_uri=input.source_uri)
    card = await catalog.full_card(input.org, input.namespace, parsed[1])
    if card is None:
        return KnowledgeGetOutput(found=False, source_uri=input.source_uri)
    content = render_card(card)
    output = KnowledgeGetOutput(
        found=True,
        source_uri=input.source_uri,
        namespace=input.namespace,
        title=f"{card.name} ({card.kind})",
        description=card.description or "",
        content=content,
        format="markdown",
        tags=list(card.tags),
        metadata={"card_type": card.type, "namespace": card.namespace},
        body_total=len(content),
        line_count=doc_lines.line_count(content),
    )
    output._served = Served(text=content, omitted=0, passages=(), stale=False)
    return output


def _mode_lines(mode: ModeView) -> list[str]:
    ceilings = [
        f"capability {rung_text(mode.capability_ceiling)}",
        f"terms {rung_text(mode.terms_ceiling)}",
    ]
    if mode.admin_choice is not None:
        ceilings.append(f"admin choice {rung_text(mode.admin_choice)}")
    lines = [f"- Mode: {rung_text(mode.computed)} (ceilings: {', '.join(ceilings)})"]
    if mode.missing:
        lines.append(f"- Missing for a higher mode: {', '.join(mode.missing)}")
    return lines


def _clock_lines(clocks: ClocksView) -> list[str]:
    lines: list[str] = []
    for name in ("content", "permissions", "discoverability", "deletion"):
        clock = getattr(clocks, name)
        if clock is not None:
            at = clock.at.isoformat() if clock.at is not None else "never"
            lines.append(f"- {name}: {clock.state}, last at {at}, bound {clock.bound_s}s")
    return lines


def _item_line(item: CatalogItem) -> str:
    parts = [p for p in (item.listing_state, item.content_state) if p]
    if item.documents is not None:
        parts.append(f"{item.documents} documents")
    said = f": {item.description}" if item.description else ""
    states = f" ({', '.join(parts)})" if parts else ""
    return f"- {item.name} (`{item.key}`){states}{said}"


def _section(title: str, lines: Iterable[str]) -> list[str]:
    body = list(lines)
    return ["", f"## {title}", *body] if body else []


def _cell(text: str) -> str:
    """`text` as one Markdown table cell: on one line, `|` escaped."""
    return " ".join(text.split()).replace("|", "\\|")


def _param(p: LiveParamView) -> str:
    said = f": {p.description}" if p.description else ""
    return f"`{p.name}` {p.type}{'' if p.required else ', optional'}{said}"


def _probe(op: LiveOperationView) -> str:
    at = f" at {op.probed_at.isoformat()}" if op.probed_at is not None else ""
    why = f" ({op.probe_reason})" if op.probe_reason else ""
    return f"{op.probe_state}{at}{why}"


def _live_lines(live: LiveCardView) -> list[str]:
    """A live source's operations as a table, an example call of each, its schema cards
    and whether it runs ad hoc SQL."""
    rows = [
        "| operation | title | parameters | probe |",
        "| --- | --- | --- | --- |",
        *(
            f"| `{op.address}` | {_cell(op.title)} | "
            f"{_cell('; '.join(map(_param, op.params))) or 'none'} | {_cell(_probe(op))} |"
            for op in live.operations
        ),
    ]
    examples = [
        f"- `{op.address}`: `{json.dumps(op.example.arguments, sort_keys=True)}`"
        for op in live.operations
    ]
    out = _section("Operations", rows if live.operations else ())
    out += _section(f"Example calls (`{_LIVE_QUERY}`)", examples)
    out += _section("Schema cards", (f"- `{address}`" for address in live.schema_cards))
    out += _section("Ad hoc SQL", [f"- {'on' if live.ad_hoc_sql else 'off'}"])
    return out


def render_card(card: CatalogCard) -> str:
    """The card as Markdown: its name, description and facts, then its clocks, facets,
    items, data sets, examples and last probe, each part it holds, and a live source's
    operations, schema cards and ad hoc SQL switch."""
    out = [f"# {card.name}"]
    if card.description:
        out += ["", card.description]
    facts = [
        f"- Type: {card.type}",
        f"- Namespace: {card.namespace}",
        f"- Kind: {card.kind} ({card.engine})",
        f"- State: {card.state}",
        f"- Authority: {card.authority}",
        f"- Owner: {card.owner}",
    ]
    if card.mode is not None:
        facts += _mode_lines(card.mode)
    if card.quality_tier is not None:
        facts.append(f"- Quality tier: {card.quality_tier}")
    if card.documents is not None:
        facts.append(f"- Documents: {card.documents}")
    if card.tags:
        facts.append(f"- Tags: {', '.join(card.tags)}")
    if card.lifecycle is not None and card.lifecycle.archived_on is not None:
        preferred = f"; use instead: {', '.join(card.lifecycle.preferred)}"
        facts.append(
            f"- Lifecycle: {card.lifecycle.status} from {card.lifecycle.archived_on.isoformat()}"
            + (preferred if card.lifecycle.preferred else "")
        )
    out += ["", *facts]
    out += _section("Clocks", _clock_lines(card.clocks) if card.clocks is not None else ())
    out += _section("Facets", (f"- `{prefix}`" for prefix in card.facet_prefixes))
    out += _section("Items", map(_item_line, card.items))
    out += _section(
        "Data sets", (f"- {d.name}: mode {rung_text(d.mode.computed)}" for d in card.data_sets)
    )
    out += _section("Examples", (f"- {e.query}" for e in card.examples))
    if card.probe is not None:
        verdict = "failing" if card.probe.failing else "passing"
        probe = [f"- Last run {card.probe.ran_at.isoformat()}: {verdict}"]
        probe += [
            f"- Example {r.example + 1}: {r.outcome}" + (f" ({r.reason})" if r.reason else "")
            for r in card.probe.examples
        ]
        if card.missing_fields:
            probe.append(f"- Fields missing: {', '.join(card.missing_fields)}")
        out += _section("Probe", probe)
    if card.live is not None:
        out += _live_lines(card.live)
    return "\n".join(out) + "\n"
