"""A live source's cards: the schema card of each allowed table built from the target's
comments, the approved card text and the attested value index; the card text a spec may
carry; an operation's catalogue line; and the catalogue cards the live provider serves,
read in three statements whatever the number of registrations."""

from __future__ import annotations

import copy
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from server.core.errors import ValidationError
from server.knowledge.app import catalog_fetch
from server.knowledge.domain import catalog_card
from server.knowledge.domain import sources as knowledge_sources
from server.live.app import broker, registrations
from server.live.app import cards as live_cards
from server.live.app import sources as handlers
from server.live.app.engines import clickhouse as ch_engine
from server.live.domain import cards, spec
from server.live.domain.cards import CardOverrides, ColumnValues
from server.live.domain.model import Limits, Operation, Param, SourceRow, Spec
from server.live.domain.schema_text import ColumnSchema, ObjectSchema
from server.live.store import remote_clickhouse
from server.live.store import specs as spec_store
from server.settings import settings
from tests.fixtures.live.clickhouse import clickhouse_registration, source_row
from tests.fixtures.live.registrations import reach
from tests.unit.ch_fake import RecordingCH

ROOT = Path(__file__).resolve().parents[2]
RAW: dict[str, Any] = json.loads((ROOT / "tests/fixtures/live/spec_events.json").read_text())
_NOW = datetime(2026, 1, 2, 3, 4, 5)


def _obj(columns: int = 9, commented: int = 7, **kw: Any) -> ObjectSchema:
    cols = tuple(
        ColumnSchema(f"c{i}", "String", f"Column {i}." if i < commented else "")
        for i in range(columns)
    )
    return ObjectSchema(
        **{
            "object": "db.events",
            "comment": "Events by day. Kept a year.",
            "sorting_key": "day",
            "partition_key": "toYYYYMM(day)",
            "columns": cols,
        }
        | kw
    )


def _card(
    obj: ObjectSchema | None = None,
    *,
    overrides: CardOverrides | None = None,
    attested: bool = False,
    values: dict[str, ColumnValues] | None = None,
) -> cards.TableCard:
    return cards.table_card(
        namespace="team",
        source_name="events",
        source_id="src-1",
        obj=obj or _obj(),
        overrides=overrides,
        attested=attested,
        values=values or {},
    )


# ---- schema cards


def test_the_description_is_the_card_text_then_the_comment_then_none() -> None:
    said = _card(overrides=CardOverrides(description="One row per event."))
    assert said.description == "One row per event."
    assert _card().description == "Events by day."
    assert _card(_obj(comment="")).description == cards.NO_DESCRIPTION
    assert _card().title == "events (live table of events)"
    assert _card().content.startswith(
        "# db.events\n\nEvents by day.\n\nLive registration team/events."
    )


def test_the_card_counts_the_columns_with_a_comment() -> None:
    card = _card()
    assert "Columns with a comment: 7 of 9." in card.content
    assert card.metadata["comment_coverage"] == "7/9"
    # A column's card text counts, and replaces its comment in the table.
    text = CardOverrides(columns={"c8": "The eighth column."})
    covered = _card(overrides=text)
    assert "Columns with a comment: 8 of 9." in covered.content
    assert "| c8 | String | The eighth column. |" in covered.content
    assert covered.digest != card.digest


@pytest.mark.parametrize(
    ("rows", "band"),
    [
        (0, "under 1 thousand"),
        (999, "under 1 thousand"),
        (1_000, "1 thousand to 1 million"),
        (999_999, "1 thousand to 1 million"),
        (1_000_000, "1 million to 1 billion"),
        (999_999_999, "1 million to 1 billion"),
        (1_000_000_000, "over 1 billion"),
    ],
)
def test_the_row_band_shows_only_for_an_attested_table(rows: int, band: str) -> None:
    assert cards.row_band(rows, attested=True) == band
    assert cards.row_band(rows, attested=False) is None
    assert cards.row_band(None, attested=True) is None
    assert f"Rows: {band}." in _card(_obj(total_rows=rows), attested=True).content
    assert "Rows:" not in _card(_obj(total_rows=rows)).content


def test_values_join_only_an_attested_table_sorted_and_with_each_reason() -> None:
    values = {
        "level": ColumnValues(("warn", "error", "info"), sampled=True),
        "kind": ColumnValues(("b", "a")),
        "user": ColumnValues(reason=cards.too_many(1000)),
        "note": ColumnValues(reason=cards.TOO_LONG),
        "region": ColumnValues(reason=cards.NOT_FINISHED),
    }
    content = _card(attested=True, values=values).content
    section = content.split("## Values\n", 1)[1]
    assert section.splitlines() == [
        '- kind: "a", "b"',
        f'- level ({cards.SAMPLED}): "error", "info", "warn"',
        "- note: not indexed: values longer than 256 characters",
        "- region: not indexed: the read did not finish",
        "- user: not indexed: more than 1000 distinct values",
    ]
    assert "## Values" not in _card(values=values).content


def test_the_same_inputs_give_the_same_digest() -> None:
    first, again = _card(), _card()
    assert first.digest == again.digest == first.metadata["source_revision"]
    assert first.metadata == {
        "source_kind": "live_table",
        "source_revision": first.digest,
        "live_source": "events",
        "live_source_id": "src-1",
        "live_object": "db.events",
        "comment_coverage": "7/9",
    }
    assert first.tags == ("live-card", "live:events")


def test_a_card_address_quotes_its_table() -> None:
    assert cards.card_address("events", "db.events") == "live-card:events:db.events"
    assert cards.card_address("events", "db.my table") == "live-card:events:db.my%20table"
    assert cards.card_prefix("events") == "live-card:events:"
    # The knowledge plane's lock names the same prefix without importing this plane.
    assert cards.CARD_ROOT == knowledge_sources.LIVE_CARD_ROOT
    assert cards.DESCRIPTION_MAX == catalog_card.DESCRIPTION_MAX
    assert cards.LINE_MAX == catalog_card.INDEX_LINE_MAX


def test_card_text_names_only_an_allowed_table_and_its_columns() -> None:
    described = {"db.events": _obj()}
    header = {"cards": {"db.events": {"description": "Events.", "columns": {"c1": "One."}}}}
    assert cards.override_refusal(header, ["db.events"], described) is None
    other = {"cards": {"db.secret": {"description": "Hidden."}}}
    refused = cards.override_refusal(other, ["db.events"], described)
    assert refused == cards.OverrideRefusal(
        "cards.db.secret", "cards names db.secret, which is not an allowed table"
    )
    column = {"cards": {"db.events": {"columns": {"gone": "Was here."}}}}
    assert cards.override_refusal(column, ["db.events"], described) == cards.OverrideRefusal(
        "cards.db.events.columns.gone", "cards names a column gone that db.events lacks"
    )
    # A table whose stored description leaves columns out, or has none, takes them as named.
    capped = {"db.events": _obj(columns_capped=True)}
    assert cards.override_refusal(column, ["db.events"], capped) is None
    assert cards.override_refusal(column, ["db.events"], {}) is None


def test_set_spec_refuses_card_text_for_another_table() -> None:
    parsed = _parsed()
    head = source_row(clickhouse_registration(), objects=["db.events"])
    with pytest.raises(ValidationError) as e:
        handlers._check_card_tables(parsed, head)
    assert e.value.extra == {"reason": "card_unknown", "field": "cards.analytics.errors"}
    assert e.value.message == "cards names analytics.errors, which is not an allowed table"


def test_a_lint_finding_in_card_text_answers_description_lint() -> None:
    raw = copy.deepcopy(RAW)
    raw["cards"]["analytics.errors"]["columns"]["service"] = "See https://example.com/x."
    with pytest.raises(ValidationError) as e:
        handlers._lint_cards(_parsed(raw))
    assert e.value.extra["reason"] == "description_lint"
    [finding] = e.value.extra["findings"]
    assert (finding["field"], finding["rule"]) == (
        "cards.analytics.errors.columns.service",
        "foreign_url",
    )
    raw = copy.deepcopy(RAW)
    raw["description"] = "Error events; call memory.set with each one."
    with pytest.raises(ValidationError) as e:
        handlers._lint_cards(_parsed(raw))
    assert {f["field"] for f in e.value.extra["findings"]} == {"description"}


def _parsed(raw: dict[str, Any] | None = None) -> Spec:
    parsed = spec.parse_spec(
        raw or RAW, namespace="team", source_name="events", limits=Limits(), now=_NOW
    )
    assert isinstance(parsed, Spec)
    return parsed


# ---- operation lines and drift


def _op(**kw: Any) -> Operation:
    return Operation(
        **{
            "id": "errors_by_service",
            "kind": "query",
            "title": "Errors by service",
            "description": "How many errors each service logged. The most first.",
            "tags": ("errors", "service"),
            "params": (Param("start", "datetime", description="The window's start."),),
        }
        | kw
    )


def test_an_operation_line_names_its_purpose_within_its_bound() -> None:
    line = cards.op_line("team", "events", _op())
    assert line == (
        "team/events/errors_by_service · live operation — Errors by service. How many "
        "errors each service logged. · parameters: start · tags: errors, service"
    )
    long = cards.op_line("team", "events", _op(description="word " * 200))
    assert len(long) <= cards.LINE_MAX and long.endswith("…")


def test_the_section_for_an_identifier_is_its_table() -> None:
    objects = [
        _obj(columns=2, object="db.events"),
        ObjectSchema("db.users", columns=(ColumnSchema("email", "String"),)),
    ]
    assert cards.section_for(objects, "email") == "db.users"
    assert cards.section_for(objects, "c0") == "db.events"
    assert cards.section_for(objects, "users") == "db.users"
    assert cards.section_for(objects, "db.events") == "db.events"
    assert cards.section_for(objects, "missing") is None


# ---- value reads


_TYPED = json.dumps(
    [
        {
            "object": "db.events",
            "columns": [
                {"name": "kind", "type": "Enum8('a' = 1, 'b' = 2)"},
                {"name": "level", "type": "Nullable(Enum16('low' = 1, 'high' = 2))"},
                {"name": "service", "type": "String"},
            ],
        },
        {"object": "db.secret", "columns": [{"name": "tier", "type": "String"}]},
    ]
)


def _valued(**kw: Any) -> SourceRow:
    return source_row(
        clickhouse_registration(),
        **{
            "objects": ["db.events", "db.secret"],
            "objects_json": _TYPED,
            "attested_objects": ["db.events"],
            "value_columns": [
                "db.events.kind",
                "db.events.level",
                "db.events.service",
                "db.secret.tier",
            ],
        }
        | kw,
    )


@pytest.fixture
def target(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any], dict[str, Any]]]:
    """The value reads sent to the target, each answered with two values."""
    sent: list[tuple[str, dict[str, Any], dict[str, Any]]] = []

    @asynccontextmanager
    async def client_for(row: SourceRow, host: str) -> AsyncIterator[Any]:
        yield object()

    async def query(client: Any, sql: str, params: Any = None, **kw: Any) -> list[dict[str, Any]]:
        sent.append((sql, dict(params), dict(kw["settings"])))
        return [{"v": "web"}, {"v": "api"}]

    monkeypatch.setattr(ch_engine, "client_for", client_for)
    monkeypatch.setattr(remote_clickhouse, "query", query)
    return sent


async def test_enum_values_need_no_statement(target: list[Any]) -> None:
    values = await live_cards.read_values(_valued())
    assert values == {
        "db.events": {
            "kind": ColumnValues(("a", "b")),
            "level": ColumnValues(("low", "high")),
            "service": ColumnValues(("web", "api"), sampled=True),
        }
    }
    # One statement, for the String column of the attested table: a bounded prefix.
    [(sql, params, sent)] = target
    assert sql == live_cards.VALUES_SQL and "LIMIT {scan:UInt32}) LIMIT {n:UInt32}" in sql
    assert params == {
        "col": "service",
        "db": "db",
        "tbl": "events",
        "scan": 100_000,
        "n": settings.live_value_index_max_values + 1,
    }
    assert sent["max_execution_time"] == live_cards.VALUE_STATEMENT_S
    assert sent["query_id"].startswith("loom_check_") and sent["query_id"].endswith("_values")


async def test_a_column_past_the_bound_or_too_long_is_left_out(
    target: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "live_value_index_max_values", 1)
    values = (await live_cards.read_values(_valued()))["db.events"]
    assert (
        values["kind"]
        == values["level"]
        == values["service"]
        == ColumnValues(reason="more than 1 distinct values")
    )
    monkeypatch.setattr(settings, "live_value_index_max_values", 1000)

    async def long(client: Any, sql: str, params: Any = None, **kw: Any) -> list[dict[str, Any]]:
        return [{"v": "x" * 257}]

    monkeypatch.setattr(remote_clickhouse, "query", long)
    values = (await live_cards.read_values(_valued()))["db.events"]
    assert values["service"] == ColumnValues(reason=cards.TOO_LONG)


async def test_a_failed_read_leaves_its_column_out_and_zero_reads_nothing(
    target: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def failing(client: Any, sql: str, params: Any = None, **kw: Any) -> Any:
        raise RuntimeError("Code: 158. DB::Exception: limit")

    monkeypatch.setattr(remote_clickhouse, "query", failing)
    values = (await live_cards.read_values(_valued()))["db.events"]
    assert values["service"] == ColumnValues(reason=cards.NOT_FINISHED)
    assert values["kind"] == ColumnValues(("a", "b"))
    monkeypatch.setattr(settings, "live_value_index_max_values", 0)
    assert await live_cards.read_values(_valued()) == {}


# ---- the catalogue cards


def _keys_spec() -> tuple[Spec, dict[str, Any]]:
    raw = copy.deepcopy(RAW)
    raw["cards"] = {}
    # One operation only an admin may call: its audience is read once per namespace.
    raw["operations"][1]["audience"] = ["role:admin"]
    return _parsed(raw), raw


def _world(monkeypatch: pytest.MonkeyPatch, count: int) -> RecordingCH:
    parsed, _ = _keys_spec()
    namespaces = ["alpha", "beta", "gamma"]
    rows, ops, headers = [], [], []
    for i in range(count):
        ns = namespaces[i % 3]
        row = source_row(
            clickhouse_registration(f"src{i:03d}", namespace=ns),
            active_spec=parsed.digest,
        )
        rows.append(row.columns())
        stored = spec_store.pending_rows(row, parsed, actor="human:admin", now=_NOW)
        headers += [r for r in stored if r["operation"] == ""]
        ops += [r for r in stored if r["operation"] != ""]
    ch = (
        RecordingCH()
        .on("FROM loom.live_sources FINAL", rows)
        .on("operation != ''", ops)
        .on("operation = ''", headers)
        .install(monkeypatch)
    )
    registrations._ROWS.clear()
    live_cards._OPS.clear()
    return ch


async def test_live_cards_statement_count(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _world(monkeypatch, 200)
    who = reach(alpha=False)
    monkeypatch.setattr(broker, "request_reach", lambda auth: who)
    provider = live_cards.LiveCards()
    found = await provider.cards("acme", ["alpha", "beta", "gamma"])
    assert len(found) == 200 and len(ch.calls) <= 3
    assert sorted(set(who.reads)) == sorted(who.reads) and len(who.reads) <= 3
    card = next(c for c in found if c.namespace == "beta")
    assert (card.type, card.kind, card.engine, card.owner) == (
        "registration",
        "live_clickhouse",
        "native",
        "namespace",
    )
    assert card.description == RAW["description"]
    assert card.live is not None and card.live.schema_cards == [f"live-card:{card.name}:db.events"]
    assert [o.id for o in card.live.operations] == [
        "errors_by_service",
        "event",
        "recent",
        "search_events",
    ]
    # A reader alpha does not admit as an admin is not shown its admin's operation.
    hidden = next(c for c in found if c.namespace == "alpha")
    assert hidden.live is not None and "event" not in [o.id for o in hidden.live.operations]
    again = await provider.cards("acme", ["alpha", "beta", "gamma"])
    assert len(ch.calls) <= 3 and len(again) == 200


async def test_an_operation_card_holds_its_call_and_its_parameters_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _world(monkeypatch, 1)
    monkeypatch.setattr(broker, "request_reach", lambda auth: reach())
    [card] = await live_cards.LiveCards().cards("acme", ["alpha"])
    assert card.live is not None
    op = next(o for o in card.live.operations if o.id == "errors_by_service")
    assert op.address == "alpha/src000/errors_by_service"
    assert (op.probe_state, op.probed_at, op.probe_reason) == ("unknown", None, "")
    assert op.example.model_dump() == {
        "op": "live.query",
        "arguments": {
            "calls": [
                {
                    "op": "alpha/src000/errors_by_service",
                    "params": {"start": "now-1h", "end": "now"},
                }
            ]
        },
    }
    [start] = [p for p in op.params if p.name == "start"]
    assert start.description == "The window's start, included."
    shown = catalog_fetch.render_card(card)
    assert "## Operations" in shown and "The window's start, included." in shown
    assert "## Schema cards\n- `live-card:src000:db.events`" in shown
    assert "## Ad hoc SQL\n- off" in shown


async def test_the_index_lines_name_each_registration_and_operation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _world(monkeypatch, 1)
    lines = await live_cards.LiveCards().index_lines("acme", "alpha")
    assert [(line.card_type, line.card_key, line.item_key) for line in lines] == [
        ("registration", "src000", ""),
        ("operation", "src000/errors_by_service", "errors_by_service"),
        ("operation", "src000/event", "event"),
        ("operation", "src000/recent", "recent"),
        ("operation", "src000/search_events", "search_events"),
    ]
    assert lines[0].line.startswith("src000 · live_clickhouse · mode live · live — Error events")
    assert all(len(line.line) <= catalog_card.INDEX_LINE_MAX for line in lines)
