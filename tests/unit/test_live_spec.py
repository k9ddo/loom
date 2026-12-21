"""A live source's spec: the parser's rules, the canonical form and its digest, binding a
call's parameters, the diff an approval reads and the golden check's words."""

from __future__ import annotations

import copy
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from clickhouse_connect.driver.binding import bind_query

from server.live.domain import checks, outcomes, spec
from server.live.domain.model import Limits, Operation, Param, Spec
from server.live.domain.spec import Bound, ParamRefusal, SpecRefusal

ROOT = Path(__file__).resolve().parents[2]
RAW: dict[str, Any] = json.loads((ROOT / "tests/fixtures/live/spec_events.json").read_text())
NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
LIMITS = Limits()


def _raw() -> dict[str, Any]:
    return copy.deepcopy(RAW)


def _parse(raw: dict[str, Any], **kw: Any) -> Spec | list[SpecRefusal]:
    return spec.parse_spec(
        raw, namespace="ns", source_name="events", limits=kw.pop("limits", LIMITS), now=NOW, **kw
    )


def _spec(raw: dict[str, Any] | None = None) -> Spec:
    parsed = _parse(raw or _raw())
    assert isinstance(parsed, Spec), parsed
    return parsed


def _refusals(raw: dict[str, Any], **kw: Any) -> list[tuple[str, str, str]]:
    parsed = _parse(raw, **kw)
    assert isinstance(parsed, list), "the spec parsed"
    return [(r.field, r.rule, r.detail) for r in parsed]


def _op(**changes: Any) -> dict[str, Any]:
    """The fixture's first operation (a datetime pair and an optional string) changed."""
    return {**copy.deepcopy(RAW["operations"][0]), **changes}


def _with(op: dict[str, Any]) -> dict[str, Any]:
    return {**_raw(), "operations": [op]}


# ---- parsing


def test_the_fixture_parses_in_canonical_form() -> None:
    parsed = _spec()
    assert sorted(parsed.operations) == ["errors_by_service", "event", "recent", "search_events"]
    assert (parsed.namespace, parsed.source_name) == ("ns", "events")
    assert len(parsed.digest) == 64
    first = parsed.operations["errors_by_service"]
    assert first.columns == (("service", "String"), ("n", "UInt64"))
    assert [p.name for p in first.params] == ["start", "end", "service"]
    assert parsed.header["cards"]["analytics.errors"]["columns"] == {
        "service": "The service that logged the error."
    }


def test_canonical_round_trips() -> None:
    parsed = _spec()
    again = _spec(spec.canonical(parsed))
    assert again == parsed
    assert spec.canonical(again) == spec.canonical(parsed)
    assert spec.stored_spec(spec.canonical(parsed), namespace="ns", source_name="events") == parsed
    # The canonical form is what the shape model dumps, every default named.
    shaped = spec.LiveSpecIn.model_validate(spec.canonical(parsed)).model_dump(mode="json")
    assert shaped == spec.canonical(parsed)


def test_the_digest_ignores_order_and_follows_every_word() -> None:
    base = _spec().digest
    shuffled = _raw()
    shuffled["operations"].reverse()
    shuffled["cards"] = dict(reversed(shuffled["cards"].items()))
    assert _spec(shuffled).digest == base
    reworded = _raw()
    reworded["operations"][1]["description"] += " Newest first."
    assert _spec(reworded).digest != base
    retitled = _raw()
    retitled["description"] = "Another source text."
    assert _spec(retitled).digest != base


def test_card_override_changes_the_digest() -> None:
    raw = _raw()
    raw["cards"]["analytics.errors"]["columns"]["level"] = "How bad the error was."
    assert _spec(raw).digest != _spec().digest


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        (
            lambda r: r["operations"].append(copy.deepcopy(r["operations"][1])),
            ("operations[4].id", "duplicate_id", "event"),
        ),
        # The id ad hoc statements are logged and audited under.
        (
            lambda r: r["operations"][1].update(id="adhoc"),
            ("operations[1].id", "reserved_id", "adhoc"),
        ),
        (
            lambda r: r["operations"][1].update(
                sql=r["operations"][1]["sql"].replace("LIMIT", "AND {nope:String} = '' LIMIT")
            ),
            ("operations[1].sql", "placeholder_undeclared", "nope"),
        ),
        (
            lambda r: r["operations"][1]["params"].append({"name": "extra", "type": "int"}),
            ("operations[1].params[1].name", "param_unused", "extra"),
        ),
        (
            lambda r: r["operations"][0].update(
                sql=r["operations"][0]["sql"].replace("Nullable(String)", "String")
            ),
            ("operations[0].sql", "optional_not_nullable", "service"),
        ),
        (
            lambda r: r["operations"][1].update(
                sql=r["operations"][1]["sql"].replace("{id:UInt64}", "{id:String}")
            ),
            ("operations[1].sql", "placeholder_type", "id"),
        ),
        (
            lambda r: r["operations"][0]["params"][2].update(max_range_s=60),
            ("operations[0].params[2].pair", "pair", "service"),
        ),
        (
            lambda r: r["operations"][3]["params"][0].update(pattern="(unclosed"),
            ("operations[3].params[0].pattern", "pattern", "query"),
        ),
        (
            lambda r: r["operations"][1].update(view="analytics.v"),
            ("operations[1]", "body", "sql, view"),
        ),
        (
            lambda r: r["operations"][1].update(sql=None),
            ("operations[1]", "body", "none"),
        ),
        (
            lambda r: r["operations"][1].update(sql=None, endpoint="/v1/events"),
            ("operations[1].endpoint", "body_unserved", "event"),
        ),
        (
            lambda r: r["operations"][1].update(sql="INSERT INTO t SELECT {id:UInt64}"),
            ("operations[1].sql", "statement", "not SELECT or WITH"),
        ),
        (
            lambda r: r["operations"][1].update(sql="SELECT {id:UInt64}; DROP TABLE errors"),
            ("operations[1].sql", "statement", "more than one statement"),
        ),
        (
            lambda r: r["operations"][1].update(sql="SELECT {id:UInt64} SETTINGS max_threads = 64"),
            ("operations[1].sql", "statement", "a SETTINGS clause"),
        ),
        (
            lambda r: r["operations"][1].update(sql="SELECT {id:UInt64} FORMAT JSON"),
            ("operations[1].sql", "statement", "a FORMAT clause"),
        ),
        (
            lambda r: r["operations"][1].update(sql="SELECT {id:UInt64}; -- one event"),
            ("operations[1].sql", "statement", "a comment after the closing ;"),
        ),
        (
            lambda r: r["operations"][1].update(golden_params={"id": "1"}),
            ("operations[1].golden_params.id", "golden_params", "id"),
        ),
        (
            lambda r: r["operations"][0]["params"][0].update(max_range_s=30 * 86_400),
            ("operations[0].params[0].max_range_s", "limit", "max_range_s"),
        ),
        (
            lambda r: r["operations"][1].update(estimate_max_rows=10**12),
            ("operations[1].estimate_max_rows", "limit", "estimate_max_rows"),
        ),
        (
            lambda r: r["operations"][1].update(cluster_reads=True),
            ("operations[1].cluster_reads", "limit", "cluster_reads"),
        ),
        (
            lambda r: r["operations"][1].update(audience=["role:admin", "role:admin"]),
            ("operations[1].audience", "audience", "role:admin"),
        ),
        (
            lambda r: r["operations"][1]["params"][0].update(max_length=10),
            ("operations[1].params[0]", "shape", "max_length or pattern on a int parameter"),
        ),
        (
            lambda r: r["operations"][3]["params"][0].update(min=1),
            ("operations[3].params[0]", "shape", "min and max on a string parameter"),
        ),
        (
            lambda r: r["operations"][1]["params"][0].update(min=5, max=1),
            ("operations[1].params[0]", "shape", "min above max"),
        ),
        (
            lambda r: r["operations"][3]["params"][0].update(values=["a"]),
            ("operations[3].params[0].values", "shape", "values belong to an enum"),
        ),
        (
            lambda r: r["operations"][1].update(columns=[]),
            ("operations[1].columns", "shape", "too_short"),
        ),
        (
            lambda r: r["operations"][1].update(id="Event"),
            ("operations[1].id", "shape", "string_pattern_mismatch"),
        ),
        (
            lambda r: r["operations"][1].update(surprise=True),
            ("operations[1].surprise", "shape", "extra_forbidden"),
        ),
    ],
)
def test_each_rule_names_its_field(change: Any, expected: tuple[str, str, str]) -> None:
    raw = _raw()
    change(raw)
    assert _refusals(raw) == [expected]
    rule = expected[1]
    sentence = spec.sentence(SpecRefusal(*expected))  # type: ignore[arg-type]
    assert sentence.startswith(f"{expected[0]}: ") and rule in spec._SENTENCES


@pytest.mark.parametrize(
    ("sql", "fault"),
    [
        ("SELECT {id:UInt64} AS id, ';' AS sep", None),
        ("SELECT {id:UInt64} AS id, 'SETTINGS max_threads = 1' AS note;", None),
        ("SELECT {id:UInt64} AS id -- FORMAT JSON\n", None),
        ("(SELECT {id:UInt64} AS id)", None),
        ("SELECT {id:UInt64} AS format ORDER BY format DESC", None),
        ("SELECT {id:UInt64} AS id FORMAT `JSON`", "a FORMAT clause"),
        ("SELECT {id:UInt64} AS id PARALLEL WITH SELECT 1", "more than one statement"),
        ("SELECT {id:UInt64} AS parallel ORDER BY parallel WITH FILL", None),
        ("SELECT {id:UInt64} AS id, 'open", "an unterminated string at character 26"),
        # Text the target runs that only ad hoc SQL refuses.
        ("SELECT {id:UInt64} AS id,\u00a0'x' AS note", None),
        ("SELECT {id:UInt64} AS a$b", None),
        ('SELECT {id:UInt64} AS "a\\nb", 1 AS `c\nd`', None),
        ("SELECT {id:UInt64} AS id\u00a0FORMAT JSON", "a FORMAT clause"),
    ],
)
def test_a_statement_is_read_as_the_target_reads_it(sql: str, fault: str | None) -> None:
    """A named operation's statement is read by the ad hoc guard's own reader, without the
    refusals only ad hoc SQL meets: a `;` or a keyword inside a string or comment is not
    the statement's, and a Unicode space, a `$` in a name or an escape in a quoted name,
    which the target runs, is no fault."""
    raw = _raw()
    raw["operations"][1]["sql"] = sql
    if fault is None:
        _spec(raw)
    else:
        assert _refusals(raw) == [("operations[1].sql", "statement", fault)]


def test_a_view_operations_placeholders_follow_its_parameters() -> None:
    raw = _raw()
    raw["operations"][2]["params"].append({"name": "service", "type": "string"})
    raw["operations"][2]["params"].append({"name": "ids", "type": "array_int"})
    op = _spec(raw).operations["recent"]
    assert spec.statement_of(op) == (
        "SELECT * FROM analytics.recent_errors(since = {since:DateTime64(3)}, "
        "service = {service:Nullable(String)}, ids = {ids:Array(Int64)})"
    )


def test_an_optional_array_is_never_nullable() -> None:
    op = _op(
        sql="SELECT 1 WHERE has({ids:Array(UInt64)}, 1) OR empty({ids:Array(UInt64)})",
        params=[{"name": "ids", "type": "array_int"}],
        golden_params={},
    )
    assert isinstance(_parse(_with(op)), Spec)
    nullable = _op(
        sql="SELECT 1 WHERE has({ids:Nullable(Array(UInt64))}, 1)",
        params=[{"name": "ids", "type": "array_int"}],
        golden_params={},
    )
    assert _refusals(_with(nullable)) == [("operations[0].sql", "placeholder_type", "ids")]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT {id:UInt64} AS id -- and {nope:String}\n",
        "SELECT '--' AS sep, {id:UInt64} AS id",
        "SELECT '/*' AS open, {id:UInt64} AS id, '*/' AS close",
        "SELECT '{nope:String}' AS text, {id:UInt64} AS id",
    ],
)
def test_a_placeholder_is_read_as_the_target_reads_it(sql: str) -> None:
    """A placeholder inside a comment or string is none, and a comment marker inside a
    string hides no placeholder."""
    op = _op(
        sql=sql, params=[{"name": "id", "type": "int", "required": True}], golden_params={"id": 1}
    )
    assert isinstance(_parse(_with(op)), Spec)


def test_a_cluster_read_passes_where_the_source_allows_it() -> None:
    raw = _raw()
    raw["operations"][1]["cluster_reads"] = True
    assert isinstance(_parse(raw, cluster_reads=True), Spec)


def test_attest_read_posts_is_refused_on_clickhouse() -> None:
    assert _refusals(_raw(), attest_read_posts=("/v1/search",)) == [
        ("attest_read_posts", "attest", "attest_read_posts")
    ]


def test_golden_parameters_bind_only_once_the_rest_holds() -> None:
    raw = _raw()
    raw["operations"][1]["golden_params"] = {"id": "1"}
    raw["operations"][1]["params"].append({"name": "unused", "type": "int"})
    assert _refusals(raw) == [("operations[1].params[1].name", "param_unused", "unused")]


@pytest.mark.parametrize(("tables", "ok"), [(256, True), (257, False)])
def test_cards_are_bounded_by_the_objects_a_source_reads(tables: int, ok: bool) -> None:
    raw = _raw()
    raw["cards"] = {f"db.t{i}": {"description": "A table."} for i in range(tables)}
    if ok:
        assert isinstance(_parse(raw), Spec)
    else:
        assert _refusals(raw) == [("cards", "shape", "too_long")]


def test_a_card_names_at_most_1000_columns() -> None:
    raw = _raw()
    raw["cards"]["analytics.errors"]["columns"] = {f"c{i}": "A column." for i in range(1001)}
    assert _refusals(raw) == [("cards.analytics.errors.columns", "shape", "too_long")]


def test_a_refusal_names_its_operation_in_the_order_sent() -> None:
    raw = _raw()
    raw["operations"].reverse()
    raw["operations"][0]["params"][0]["pattern"] = "(unclosed"
    [refused] = _parse(raw)  # type: ignore[misc]
    assert (refused.field, refused.operation) == (
        "operations[0].params[0].pattern",
        "search_events",
    )
    raw["operations"][0]["surprise"] = True
    [shape] = _parse(raw)  # type: ignore[misc]
    assert (shape.field, shape.operation) == ("operations[0].surprise", "")


def test_a_refusal_never_names_a_value() -> None:
    raw = _raw()
    raw["operations"][1]["title"] = "x" * 121
    raw["operations"][1]["golden_params"] = {"id": "a secret word"}
    parsed = _parse(raw)
    assert isinstance(parsed, list)
    assert "a secret word" not in repr(parsed) and "xxx" not in repr(parsed)


# ---- the statement


def test_statement_of_trims_one_trailing_semicolon() -> None:
    op = Operation("o", "query", "T", "D", body={"sql": "SELECT 1;  \n"})
    assert spec.statement_of(op) == "SELECT 1"
    # A comment before the closing `;` stays in the statement, and one after it is refused.
    commented = "SELECT {id:UInt64} -- one event\n;"
    assert spec._statement_fault(commented) is None
    assert spec.statement_of(replace(op, body={"sql": commented})).endswith("event\n")


def test_statement_of_a_view_with_no_parameters() -> None:
    op = Operation("o", "query", "T", "D", body={"view": "db.v"})
    assert spec.statement_of(op) == "SELECT * FROM db.v"


# ---- binding a call


def _pair_op(**start: Any) -> Operation:
    return Operation(
        "o",
        "query",
        "T",
        "D",
        params=(
            Param("start", "datetime", required=True, pair="end", **start),
            Param("end", "datetime", required=True, pair="start"),
            Param("service", "string"),
            Param("level", "enum", values=("error", "warn")),
            Param("n", "int", min=1, max=10),
            Param("ids", "array_int"),
            Param("on", "bool"),
            Param("span", "duration", max=3_600),
        ),
    )


_RANGE = {"start": "now-1h", "end": "now"}


@pytest.mark.parametrize(
    ("params", "reason", "param"),
    [
        ({**_RANGE, "n": "5"}, "param_invalid", "n"),
        ({**_RANGE, "n": 5.0}, "param_invalid", "n"),
        ({**_RANGE, "n": 11}, "param_invalid", "n"),
        ({**_RANGE, "n": True}, "param_invalid", "n"),
        ({"end": "now"}, "param_invalid", "start"),
        ({**_RANGE, "unknown": 1}, "param_invalid", "unknown"),
        ({"start": "2026-12-17T10:00:00", "end": "now"}, "param_invalid", "start"),
        ({"start": "0001-01-01T00:00:00+01:00", "end": "now"}, "param_invalid", "start"),
        ({"start": "now-1h", "end": "9999-12-31T23:00:00-05:00"}, "param_invalid", "end"),
        ({**_RANGE, "level": "debug"}, "param_invalid", "level"),
        ({**_RANGE, "ids": list(range(1001))}, "param_invalid", "ids"),
        ({**_RANGE, "ids": [1, "2"]}, "param_invalid", "ids"),
        ({**_RANGE, "on": "true"}, "param_invalid", "on"),
        ({**_RANGE, "span": "2h"}, "param_invalid", "span"),
        ({**_RANGE, "span": 1.5}, "param_invalid", "span"),
        ({**_RANGE, "span": -1}, "param_invalid", "span"),
        ({**_RANGE, "service": "x" * 4_097}, "param_invalid", "service"),
        ({"start": "now", "end": "now-1h"}, "param_invalid", "end"),
    ],
)
def test_bind_refuses_a_value_its_declaration_refuses(
    params: dict[str, Any], reason: str, param: str
) -> None:
    refused = spec.bind(_pair_op(max_range_s=86_400), params, NOW, limits=LIMITS)
    assert isinstance(refused, ParamRefusal)
    assert (refused.reason, refused.param) == (reason, param)
    if param == "unknown":
        assert refused.schema is None
    else:
        assert refused.schema is not None and refused.schema["type"]


def test_bind_resolves_times_and_binds_absent_optionals() -> None:
    bound = spec.bind(
        _pair_op(max_range_s=86_400),
        {"start": "now-1h", "end": "2026-12-17T21:00:00+09:00", "n": 3, "span": "30m"},
        NOW,
        limits=LIMITS,
    )
    assert isinstance(bound, Bound)
    assert bound.values == {
        "start": NOW - timedelta(hours=1),
        "end": NOW,
        "service": None,
        "level": None,
        "n": 3,
        "ids": [],
        "on": None,
        "span": 1_800,
    }
    assert bound.values["end"].tzinfo == UTC
    assert bound.resolved == {
        "start": "2026-12-17T11:00:00Z",
        "end": "2026-12-17T12:00:00Z",
        "n": 3,
        "span": "30m",
    }
    # The digest names the resolved call: the same window written another way is the same.
    again = spec.bind(
        _pair_op(max_range_s=86_400),
        {"start": "2026-12-17T11:00:00Z", "end": "now", "n": 3, "span": "30m"},
        NOW,
        limits=LIMITS,
    )
    assert isinstance(again, Bound) and again.digest == bound.digest


def test_a_duration_binds_whole_seconds_as_an_integer() -> None:
    bound = spec.bind(_pair_op(), {**_RANGE, "span": 90.0}, NOW, limits=LIMITS)
    assert isinstance(bound, Bound) and type(bound.values["span"]) is int
    assert bound.values["span"] == 90 and bound.resolved["span"] == 90.0


def test_a_number_of_any_size_is_refused_by_its_bounds() -> None:
    op = Operation("o", "query", "T", "D", params=(Param("x", "float", max=1.0),))
    refused = spec.bind(op, {"x": 10**400}, NOW, limits=LIMITS)
    assert isinstance(refused, ParamRefusal) and refused.param == "x"


def test_a_refused_value_is_echoed_cut() -> None:
    refused = spec.bind(_pair_op(), {**_RANGE, "level": "y" * 500}, NOW, limits=LIMITS)
    assert isinstance(refused, ParamRefusal) and refused.value == "y" * 200


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("now", NOW),
        ("now-15m", NOW - timedelta(minutes=15)),
        ("now+2d", NOW + timedelta(days=2)),
        ("now-1w", NOW - timedelta(weeks=1)),
        ("2026-12-17T01:02:03Z", datetime(2026, 12, 17, 1, 2, 3, tzinfo=UTC)),
        (
            "2026-12-17T10:02:03+09:00",
            datetime(2026, 12, 17, 10, 2, 3, tzinfo=timezone(timedelta(hours=9))),
        ),
        ("2026-12-17T01:02:03", None),
        ("0001-01-01T00:00:00+01:00", None),
        ("yesterday", None),
        ("now-1y", None),
        ("now-9999999999d", None),
    ],
)
def test_resolve_time(value: str, expected: datetime | None) -> None:
    assert spec.resolve_time(value, NOW) == expected


@pytest.mark.parametrize(
    ("placeholder", "text"),
    [
        ("DateTime64(3, 'Asia/Tokyo')", "2026-12-17 10:02:03.456000"),
        ("Nullable(DateTime64(3, 'Asia/Tokyo'))", "2026-12-17 10:02:03.456000"),
        ("DateTime64(3)", "2026-12-17 01:02:03.456000"),
        ("DateTime", "2026-12-17 01:02:03"),
    ],
)
def test_datetime_placeholders_bind_in_their_zone(placeholder: str, text: str) -> None:
    # A bound datetime is aware UTC; the driver writes it in the placeholder's zone, or in
    # the server's when the placeholder names none.
    op = Operation(
        "o",
        "query",
        "T",
        "D",
        body={"sql": f"SELECT {{at:{placeholder}}}"},
        params=(Param("at", "datetime", required=True),),
    )
    bound = spec.bind(op, {"at": "2026-12-17T10:02:03.456+09:00"}, NOW, limits=LIMITS)
    assert isinstance(bound, Bound)
    _, sent = bind_query(spec.statement_of(op), bound.values, server_tz=UTC)
    assert sent == {"param_at": text}


# ---- the diff an approval reads


def test_a_first_spec_adds_every_operation_and_the_header() -> None:
    diff = spec.spec_diff(None, _spec())
    assert diff.added == ("errors_by_service", "event", "recent", "search_events")
    assert diff.changed == diff.removed == ()
    assert diff.header is not None and diff.header.fields == ("description", "cards")
    assert diff.changes[0].before is None and diff.changes[0].after is not None


def test_set_spec_diff_names_the_fields_that_changed() -> None:
    active = _spec()
    raw = _raw()
    raw["operations"][1]["columns"][1]["type"] = "DateTime64(6, 'UTC')"
    raw["operations"][1]["audience"] = ["role:writer"]
    del raw["operations"][3]
    raw["operations"].append({**copy.deepcopy(RAW["operations"][1]), "id": "event_two"})
    diff = spec.spec_diff(active, _spec(raw))
    assert (diff.added, diff.changed, diff.removed) == (
        ("event_two",),
        ("event",),
        ("search_events",),
    )
    [changed] = [c for c in diff.changes if c.change == "changed"]
    assert changed.fields == ("audience", "columns")
    assert changed.before is not None and changed.before["audience"] == []
    assert changed.after is not None and changed.after["audience"] == ["role:writer"]
    # An empty audience admits every reader: naming one narrows it.
    assert not changed.widens_audience
    assert diff.header is None
    assert spec.spec_diff(active, active).changes == ()


@pytest.mark.parametrize(
    ("old", "new", "widens"),
    [
        ([], ["role:admin"], False),
        (["role:admin"], [], True),
        (["role:admin"], ["role:writer"], True),
        (["role:writer"], ["role:admin"], False),
        (["role:writer"], ["role:writer", "subject:ci"], True),
        (["subject:ci", "role:admin"], ["subject:ci"], False),
        (["role:writer"], ["role:writer"], False),
    ],
)
def test_audience_widens(old: list[str], new: list[str], widens: bool) -> None:
    assert spec.audience_widens(old, new) is widens


# ---- the golden check's words


def test_golden_result_compares_names_and_types_in_order() -> None:
    cols = (("service", "String"), ("n", "UInt64"))
    assert checks.golden_result(cols, [("service", "String"), ("n", "UInt64")]) is None
    assert checks.golden_result(cols, [("n", "UInt64"), ("service", "String")]) == (
        "columns_mismatch"
    )
    assert checks.golden_result(cols, [("service", "String")]) == "columns_mismatch"


@pytest.mark.parametrize(
    ("header", "difference"),
    [
        (
            [("service", "String"), ("n", "UInt32")],
            "column n: the target reports UInt32, the spec declares UInt64",
        ),
        (
            [("svc", "String"), ("n", "UInt64")],
            "column 1: the target returns svc, the spec declares service",
        ),
        (
            [("service", "String"), ("n", "UInt64"), ("x", "UInt8")],
            "the target returns 3 columns, the spec declares 2",
        ),
        ([("service", "String"), ("n", "UInt64")], ""),
    ],
)
def test_column_difference_says_what_to_copy(
    header: list[tuple[str, str]], difference: str
) -> None:
    assert checks.column_difference((("service", "String"), ("n", "UInt64")), header) == difference


def test_column_difference_is_cut() -> None:
    text = checks.column_difference((("c", "String"),), [("c", "T" * 500)])
    assert text == f"column c: the target reports {'T' * 128}, the spec declares String"


def test_a_failing_golden_item_names_the_operation() -> None:
    failed = checks.result(
        "golden", False, detail="columns_mismatch", operation="event", subject="column 1"
    )
    [item] = checks.items_of([failed])
    assert item["sentence"] == (
        "Operation event did not return its declared columns with its golden parameters "
        "(columns_mismatch)."
    )
    assert item["operation"] == "event" and item["subject"] == "column 1"


def test_merge_items_keeps_the_stored_words_of_an_item_not_rerun() -> None:
    stored = checks.items_of([checks.result("host", False, detail="db.example.com is private")])
    merged = checks.merge_items(json.dumps(stored), [checks.result("golden", True)])
    assert [d["code"] for d in merged] == ["host", "golden"]
    assert merged[0]["sentence"] == "The host is refused: db.example.com is private."
    rerun = checks.merge_items(json.dumps(merged), [checks.result("golden", False, detail="limit")])
    assert [d["ok"] for d in rerun] == [False, False] and len(rerun) == 2


@pytest.mark.parametrize(
    ("code", "cls"),
    [
        (47, "unknown_identifier"),
        (60, "unknown_identifier"),
        (497, "access_denied"),
        (164, "access_denied"),
        (159, "timeout"),
        (241, "limit"),
        (396, "limit"),
        (62, "other"),
        (None, "other"),
    ],
)
def test_upstream_class(code: int | None, cls: str) -> None:
    assert outcomes.upstream_class(code) == cls


def test_the_codes_named_twice_agree_with_the_shared_ones() -> None:
    from server.core import ch_errors

    assert (
        outcomes.UNKNOWN_TABLE,
        outcomes.UNKNOWN_DATABASE,
        outcomes.TOO_MANY_ROWS,
        outcomes.TIMEOUT_EXCEEDED,
        outcomes.MEMORY_LIMIT_EXCEEDED,
        outcomes.TOO_MANY_BYTES,
    ) == (
        ch_errors.UNKNOWN_TABLE_CODE,
        ch_errors.UNKNOWN_DATABASE_CODE,
        ch_errors.TOO_MANY_ROWS_CODE,
        ch_errors.TIMEOUT_EXCEEDED_CODE,
        ch_errors.MEMORY_LIMIT_EXCEEDED_CODE,
        ch_errors.TOO_MANY_BYTES_CODE,
    )
