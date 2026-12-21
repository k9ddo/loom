"""`insights.query`'s named document sets: how a statement's references are read, the
statement an answer reports and digests, the checks and their order, the two forms a
set travels in, the caps and the deadline of their resolution, the form probe, the
health finding and the ledger. CH-free: every read is a stub."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pydantic
import pytest

from server.core.errors import (
    AnalysisUnavailableError,
    DocSetRefusedError,
    LimitExceededError,
    OverloadedError,
    ValidationError,
)
from server.insights.api.models_analysis import InsightsQueryInput, InsightsQueryOutput
from server.insights.app import analysis as app
from server.insights.app import doc_sets
from server.insights.domain import analysis as boundary
from server.insights.domain import doc_sets as domain
from server.knowledge.api.models_docset import DocSetSpec
from server.knowledge.app import doc_set_resolve as resolver
from server.knowledge.app.coverage_sources import SourcesUnread
from server.knowledge.domain.docset import DocSetRow
from server.observability import problems
from server.observability.event_args import project_args, project_result, text_digest
from server.settings import settings

SECRETS = (bytes(range(32)), "pw")


def _row(uri: str = "https://example.com/a", **fields: Any) -> DocSetRow:
    base: dict[str, Any] = {
        "source_uri": uri,
        "title": "A",
        "tags": ("incident",),
        "source_link": "",
        "dated_at": 1_700_000_000,
        "created_at": None,
    }
    return DocSetRow(**(base | fields))


def _query(sql: str, sets: dict[str, Any] | None = None) -> InsightsQueryInput:
    return InsightsQueryInput(org="acme", namespace="ns", sql=sql, doc_sets=sets)


def _returns(value: Any) -> Callable[..., Any]:
    async def fn(*_: Any, **__: Any) -> Any:
        return value

    return fn


# --- what a statement reads -----------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "names"),
    [
        ("SELECT count() FROM docs_oom", {"oom"}),
        ("select * from docs_a join docs_b using (source_uri)", {"a", "b"}),
        ("SELECT * FROM\n  docs_a", {"a"}),
        ("SELECT * FROM t WHERE source_uri IN (SELECT source_uri FROM docs_a)", {"a"}),
        ("SELECT * FROM `docs_a`", {"a"}),
        ('SELECT * FROM "docs_a"', {"a"}),
        ("WITH docs_a AS (SELECT 1 AS x) SELECT * FROM docs_a", {"a"}),
        # an alias, a column, a CTE's own name: no table read
        ("SELECT 1 AS docs_a", set()),
        ("WITH docs_a AS (SELECT 1) SELECT * FROM t", set()),
        # literals and comments
        ("SELECT 'FROM docs_a'", set()),
        ("SELECT 'it''s FROM docs_a'", set()),
        ("SELECT 'a\\' FROM docs_a'", set()),
        ("SELECT $$FROM docs_a$$, $x$JOIN docs_b$x$", set()),
        ("SELECT 1 -- FROM docs_a\n", set()),
        ("SELECT 1 # FROM docs_a\n", set()),
        ("SELECT 1 /* JOIN\n docs_a */", set()),
        # another table: qualified, longer, joined to a word, or another case
        ("SELECT * FROM loom.docs_a", set()),
        ("SELECT * FROM docs_a.x", set()),
        ("SELECT * FROMdocs_a", set()),
        ("SELECT x_from docs_a", set()),
        ("SELECT * FROM docs_A", set()),
        ("SELECT * FROM `docs_a", set()),
    ],
)
def test_a_statement_reads_the_sets_named_after_from_or_join(sql: str, names: set[str]) -> None:
    assert domain.referenced_sets(sql) == names


def test_no_allowlisted_table_can_be_shadowed_by_a_set() -> None:
    assert not [t.name for t in boundary.TABLES if t.name.startswith(domain.TABLE_PREFIX)]


# --- the statement an answer reports --------------------------------------------------


def test_without_sets_the_statement_is_the_sql_and_its_digest_unchanged() -> None:
    sql = "SELECT count() FROM loom.documents"
    assert doc_sets.statement_of(sql, {}) == sql
    assert text_digest(doc_sets.statement_of(sql, {})) == text_digest(sql)


def test_each_set_heads_the_statement_in_name_order_with_its_sent_fields() -> None:
    specs = {
        "b": DocSetSpec(tags=["incident"]),
        "a": DocSetSpec(
            contains="naïve\nline */ -- x",
            since=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        ),
    }
    statement = doc_sets.statement_of("SELECT 1", specs)
    lines = statement.split("\n")
    assert lines[0] == (
        '-- doc_set a: {"contains":"na\\u00efve\\nline */ -- x","since":"2026-01-02T03:04:05Z"}'
    )
    assert lines[1] == '-- doc_set b: {"tags":["incident"]}'
    assert lines[2:] == ["SELECT 1"]
    assert statement.isascii()


def test_the_same_sets_give_the_same_statement_whatever_their_order_or_time_zone() -> None:
    from datetime import timedelta, timezone

    east = timezone(timedelta(hours=2))
    one = {"a": DocSetSpec(since=datetime(2026, 1, 2, 5, tzinfo=east)), "b": DocSetSpec()}
    two = {"b": DocSetSpec(), "a": DocSetSpec(since=datetime(2026, 1, 2, 3, tzinfo=UTC))}
    assert doc_sets.statement_of("SELECT 1", one) == doc_sets.statement_of("SELECT 1", two)


def test_a_set_of_defaults_heads_the_statement_with_no_fields() -> None:
    assert doc_sets.statement_of("SELECT 1", {"all": DocSetSpec()}).startswith(
        "-- doc_set all: {}\n"
    )


def test_two_statements_that_differ_only_in_a_set_differ_in_statement_and_digest() -> None:
    sql = "SELECT count() FROM docs_a"
    one = doc_sets.statement_of(sql, {"a": DocSetSpec(contains="out of memory")})
    two = doc_sets.statement_of(sql, {"a": DocSetSpec(contains="out of disk")})
    assert one != two and text_digest(one) != text_digest(two)


# --- the request's checks -------------------------------------------------------------


@pytest.mark.parametrize("name", ["A", "1a", "a-b", "docs a", "", "a" * 32])
def test_a_set_name_outside_its_pattern_is_refused(name: str) -> None:
    with pytest.raises(pydantic.ValidationError):
        _query("SELECT 1", {name: {}})


def test_more_sets_than_the_wire_bound_are_refused() -> None:
    with pytest.raises(pydantic.ValidationError):
        _query("SELECT 1", {f"s{i}": {} for i in range(33)})


def test_a_set_field_the_spec_does_not_know_is_refused() -> None:
    with pytest.raises(pydantic.ValidationError):
        _query("SELECT count() FROM docs_a", {"a": {"text": "x"}})


def test_more_sets_than_the_setting_are_refused_before_the_statement_is_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "insights_doc_sets_max", 2)
    with pytest.raises(LimitExceededError) as caught:
        doc_sets.checked(_query("SELECT 1", {"a": {}, "b": {}, "c": {}}))
    assert caught.value.extra["field"] == "doc_sets"
    assert caught.value.extra["setting"] == "insights_doc_sets_max"


def test_a_set_the_statement_reads_but_does_not_name_is_refused_first() -> None:
    sql = "SELECT count() FROM docs_b"
    with pytest.raises(DocSetRefusedError) as caught:
        doc_sets.checked(_query(sql, {"a": {}}))
    assert caught.value.extra == {"reason": "doc_set_unsupplied", "name": "b"}


def test_a_set_the_statement_never_reads_is_refused() -> None:
    with pytest.raises(DocSetRefusedError) as caught:
        doc_sets.checked(_query("SELECT count() FROM docs_a", {"a": {}, "z": {}}))
    assert caught.value.extra == {"reason": "doc_set_unreferenced", "name": "z"}


def test_checked_sets_come_in_name_order() -> None:
    sql = "SELECT * FROM docs_b JOIN docs_a USING (source_uri)"
    assert list(doc_sets.checked(_query(sql, {"b": {}, "a": {}}))) == ["a", "b"]


_CTE = "WITH docs_a AS (SELECT 1 AS x) SELECT x FROM docs_a"


@pytest.mark.parametrize(
    "sql", ["SELECT count() AS docs_n FROM documents", _CTE, "SELECT * FROM docs_x"]
)
def test_a_statement_without_sets_is_judged_as_before(sql: str) -> None:
    assert doc_sets.checked(_query(sql)) == {}


def test_with_sets_sent_a_cte_read_as_a_set_is_refused_as_unsupplied() -> None:
    with pytest.raises(DocSetRefusedError) as caught:
        doc_sets.checked(_query(_CTE, {"b": {}}))
    assert caught.value.extra == {"reason": "doc_set_unsupplied", "name": "a"}
    assert "rename" in str(caught.value)


def test_a_set_query_with_no_word_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(DocSetRefusedError) as caught:
        asyncio.run(resolver.check("acme", "ns", "a", DocSetSpec(query="a b")))
    assert caught.value.extra == {"reason": "doc_set_no_word", "name": "a"}


def test_a_set_whose_until_precedes_its_since_is_refused() -> None:
    spec = DocSetSpec(
        since=datetime(2026, 2, 1, tzinfo=UTC), until=datetime(2026, 1, 1, tzinfo=UTC)
    )
    with pytest.raises(ValidationError):
        asyncio.run(resolver.check("acme", "ns", "a", spec))


# --- the two forms --------------------------------------------------------------------


def test_the_parameter_form_unrolls_its_parameter_before_the_callers_statement() -> None:
    sql = boundary.wrap_statement("SELECT count() FROM docs_a", 10, ctes=[domain.param_cte("a")])
    head, body = sql.split("\n", 1)
    assert head == (
        "WITH docs_a AS (SELECT t.1 AS source_uri, t.2 AS title, t.3 AS tags, "
        "t.4 AS source_link, t.5 AS dated_at, t.6 AS created_at FROM (SELECT arrayJoin("
        "{docs_a:Array(Tuple(String, String, Array(String), String, Nullable(DateTime), "
        "Nullable(DateTime)))}) AS t))"
    )
    assert body == "SELECT * FROM (\nSELECT count() FROM docs_a\n) LIMIT 11"


def test_a_statement_with_no_set_is_wrapped_with_no_with() -> None:
    assert boundary.wrap_statement("SELECT 1;", 5) == "SELECT * FROM (\nSELECT 1\n) LIMIT 6"


def test_an_external_line_holds_the_six_columns_with_epoch_times() -> None:
    line = domain.external_line(_row(title="ünïcode", created_at=1_600_000_000))
    assert line.endswith(b"\n") and line.count(b"\n") == 1
    assert json.loads(line) == {
        "source_uri": "https://example.com/a",
        "title": "ünïcode",
        "tags": ["incident"],
        "source_link": "",
        "dated_at": 1_700_000_000,
        "created_at": 1_600_000_000,
    }
    assert [name for name, _ in domain.DOC_SET_COLUMNS] == list(json.loads(line))


def test_a_parameter_row_follows_the_column_order() -> None:
    assert domain.param_value(_row()) == (
        "https://example.com/a",
        "A",
        ["incident"],
        "",
        1_700_000_000,
        None,
    )


def test_every_set_has_an_equal_share_of_the_request_bytes() -> None:
    assert domain.set_byte_share(8) == 8 * 2**20
    assert domain.set_byte_share(32) * 32 <= domain.DOC_SETS_MAX_BYTES
    assert domain.set_byte_share(0) == domain.DOC_SETS_MAX_BYTES


def _resolved(*sets: tuple[str, list[DocSetRow]], **flags: Any) -> resolver.Resolved:
    collected = {}
    for name, rows in sets:
        out = resolver.Collected(rows={r.source_uri: r for r in rows}, ms=3)
        for key, value in flags.get(name, {}).items():
            setattr(out, key, value)
        collected[name] = out
    return resolver.Resolved(collected, [], {}, mirror_unread=False)


def _stub_resolution(
    monkeypatch: pytest.MonkeyPatch, resolved: resolver.Resolved, seen: dict[str, Any]
) -> None:
    async def check(org: str, namespace: str, name: str, spec: DocSetSpec) -> None:
        seen.setdefault("checked", []).append(name)

    async def resolve(org: str, namespace: str, specs: Any, **caps: Any) -> resolver.Resolved:
        seen.update(caps, specs=dict(specs))
        return resolved

    monkeypatch.setattr(resolver, "check", check)
    monkeypatch.setattr(resolver, "resolve", resolve)


def test_the_parameter_form_caps_a_set_and_sends_one_parameter_a_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, Any] = {}
    _stub_resolution(monkeypatch, _resolved(("a", [_row()]), ("b", [])), seen)
    monkeypatch.setattr(settings, "insights_doc_set_max_documents", 50_000)
    specs = {"a": DocSetSpec(), "b": DocSetSpec()}
    sets = asyncio.run(doc_sets.resolve("acme", "ns", specs, form="parameter"))
    assert seen["cap"] == domain.PARAM_MAX_DOCUMENTS
    assert seen["byte_cap"] == 100_000
    assert seen["measure"] is doc_sets.param_row_bytes
    assert seen["checked"] == ["a", "b"]
    assert sets.params == {"docs_a": [domain.param_value(_row())], "docs_b": []}
    assert sets.ctes == (domain.param_cte("a"), domain.param_cte("b"))
    assert sets.external is None
    assert [(r.name, r.documents, r.form) for r in sets.reports] == [
        ("a", 1, "parameter"),
        ("b", 0, "parameter"),
    ]


def test_the_external_form_sends_one_table_a_set(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}
    rows = [_row(), _row("https://example.com/b")]
    _stub_resolution(monkeypatch, _resolved(("a", rows), ("b", [])), seen)
    monkeypatch.setattr(settings, "insights_doc_set_max_documents", 10_000)
    specs = {"a": DocSetSpec(), "b": DocSetSpec()}
    sets = asyncio.run(doc_sets.resolve("acme", "ns", specs, form="external"))
    assert seen["cap"] == 10_000
    assert seen["byte_cap"] == domain.DOC_SETS_MAX_BYTES // 2
    assert seen["measure"] is doc_sets.external_row_bytes
    assert sets.params is None and sets.ctes == ()
    assert sets.external is not None
    files = {f.file_name: f for f in sets.external.files}
    assert list(files) == ["docs_a", "docs_b"]
    assert files["docs_a"].data == domain.external_data(rows)
    assert files["docs_b"].data == b""
    assert {(f.fmt, f.structure) for f in files.values()} == {
        ("JSONEachRow", domain.DOC_SET_STRUCTURE)
    }


def test_a_cut_set_reports_why() -> None:
    sets = _resolved(
        ("a", [_row()]), ("b", []), ("c", []), b={"more": True}, c={"cut_off": True, "more": True}
    )
    reports = {n: doc_sets._report(n, out, "external") for n, out in sets.sets.items()}
    assert reports["a"].truncated is False and reports["a"].cut is None
    assert reports["b"].truncated and reports["b"].cut is not None
    assert reports["b"].cut.reason == "cap"
    assert reports["c"].cut is not None and reports["c"].cut.reason == "deadline"


# --- resolution: caps, bytes, the deadline --------------------------------------------


class _Held:
    def __init__(self, hidden: Sequence[str] = ()) -> None:
        self.hidden = set(hidden)

    def hides(self, namespace: str, source_uri: str) -> bool:
        return source_uri in self.hidden


def _metadata(monkeypatch: pytest.MonkeyPatch, hidden: Sequence[str] = (), **rows: Any) -> None:
    async def withheld_at(org: str, pairs: Any) -> _Held:
        return _Held(hidden)

    async def set_members(org: str, addresses: Sequence[tuple[str, str]]) -> list[dict[str, Any]]:
        found = []
        for namespace, uri in addresses:
            row = rows.get(uri, {})
            if row is None:
                continue
            found.append(
                {
                    "namespace": namespace,
                    "source_uri": uri,
                    "title": "T",
                    "tags": ["incident"],
                    "source_link": "",
                    "created": "",
                }
                | row
            )
        return found

    monkeypatch.setattr(resolver.copy_freshness, "withheld_at", withheld_at)
    monkeypatch.setattr(resolver.documents, "set_members", set_members)


def _member(uri: str, at: datetime | None = None, namespace: str = "ns") -> Any:
    return resolver._Member(namespace, uri, 1, 1, at, (namespace, uri))


def _reads(cap: int = 100, byte_cap: int = 10**9, **fields: Any) -> resolver._Reads:
    plan = SimpleNamespace(marked=False, discovery_sources={}, failed=False, unread=False)
    base: dict[str, Any] = {
        "org": "acme",
        "query": SimpleNamespace(namespaces=("ns",)),
        "plan": plan,
        "cap": cap,
        "byte_cap": byte_cap,
        "measure": lambda r: 10,
        "by_creation": False,
    }
    return resolver._Reads(**(base | fields))


def test_a_set_keeps_the_first_version_of_each_document_up_to_its_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _metadata(monkeypatch)
    out = resolver.Collected()
    versions = [_member("u1"), _member("u1"), _member("u2"), _member("u3")]
    assert asyncio.run(_reads(cap=2)._keep(versions, out, mirrored=False)) is False
    assert list(out.rows) == ["u1", "u2"]
    assert out.more and out.bytes == 20 and out.from_mirrors == 0


def test_a_set_stops_at_its_share_of_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    _metadata(monkeypatch)
    out = resolver.Collected()
    versions = [_member(f"u{i}") for i in range(5)]
    assert asyncio.run(_reads(byte_cap=25)._keep(versions, out, mirrored=False)) is False
    assert len(out.rows) == 2 and out.more and out.bytes == 20


def test_a_member_is_what_its_document_row_says_and_no_more(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created = "2020-09-13T12:26:40Z"
    _metadata(
        monkeypatch,
        hidden=["u-held"],
        u1={
            "title": "x" * 600,
            "tags": ["incident", "source-id:00000000-0000-0000-0000-000000000001"],
            "source_link": "https://example.com/u1",
            "created": created,
        },
        gone=None,
    )
    out = resolver.Collected()
    at = datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC)
    versions = [_member("u1", at), _member("gone"), _member("u-held")]
    assert asyncio.run(_reads()._keep(versions, out, mirrored=True)) is True
    (member,) = out.rows.values()
    assert member.title == "x" * resolver.TITLE_CHARS
    assert member.dated_at == 1_700_000_000
    assert member.created_at == 1_600_000_000
    assert member.source_link == "https://example.com/u1"
    assert member.tags == ("incident",)
    assert out.from_mirrors == 1
    # read, and never read again: a member whose row is gone, and a withheld copy
    assert out.seen == {"u1", "gone"}


def test_a_set_by_creation_leaves_out_and_counts_a_document_with_no_creation_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _metadata(monkeypatch, u2={"created": "2020-09-13T12:26:40Z"})
    out = resolver.Collected()
    versions = [_member("u1"), _member("u2")]
    asyncio.run(_reads(by_creation=True)._keep(versions, out, mirrored=False))
    assert list(out.rows) == ["u2"] and out.no_created_at == 1


@dataclasses.dataclass(frozen=True)
class _Q:
    namespaces: tuple[str, ...] = ("ns",)
    after: Any = None


def _order_rows(*uris: str) -> list[dict[str, Any]]:
    return [
        {
            "namespace": "ns",
            "source_uri": uri,
            "revision": 1,
            "doc_version": 1,
            "dated_at": "2026-01-01T00:00:00Z",
        }
        for uri in uris
    ]


def test_the_own_pass_pages_to_the_end_of_the_order(monkeypatch: pytest.MonkeyPatch) -> None:
    _metadata(monkeypatch)
    monkeypatch.setattr(resolver.pg, "enabled", lambda: False)
    pages = {None: (["u1", "u2"], "p1"), "p1": (["u3"], None)}
    asked: list[Any] = []

    async def recent_order(q: _Q) -> Any:
        asked.append(q.after)
        uris, cut_at = pages[q.after]
        return SimpleNamespace(rows=_order_rows(*uris), cut_at=cut_at)

    monkeypatch.setattr(resolver.search, "recent_order", recent_order)
    out = resolver.Collected()
    assert asyncio.run(_reads(query=_Q())._own(out)) is True
    assert asked == [None, "p1"]
    assert list(out.rows) == ["u1", "u2", "u3"]


def test_the_own_pass_stops_reading_once_the_set_is_full(monkeypatch: pytest.MonkeyPatch) -> None:
    _metadata(monkeypatch)
    monkeypatch.setattr(resolver.pg, "enabled", lambda: False)
    asked: list[Any] = []

    async def recent_order(q: _Q) -> Any:
        asked.append(q.after)
        return SimpleNamespace(rows=_order_rows("u1", "u2", "u3"), cut_at="next")

    monkeypatch.setattr(resolver.search, "recent_order", recent_order)
    out = resolver.Collected()
    assert asyncio.run(_reads(query=_Q(), cap=2)._own(out)) is False
    assert asked == [None] and out.more


def test_the_mirror_pass_adds_unread_copies_and_flags_a_full_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _metadata(monkeypatch)
    seen: dict[str, Any] = {}

    async def discover(plan: Any, q: Any, **kwargs: Any) -> Any:
        seen.update(kwargs)
        kwargs["filled"]["recent"] = object()
        copy = "acl-1/https://example.com/m#2"
        return {
            "recent": [
                SimpleNamespace(
                    namespace="ns",
                    candidate={
                        "namespace": "acl-1",
                        "source_uri": copy,
                        "dated_at": "2026-01-01T00:00:00Z",
                    },
                )
            ]
        }

    monkeypatch.setattr(resolver.source_search, "discover", discover)
    out = resolver.Collected()
    out.seen.add("own")
    asyncio.run(_reads(cap=10)._mirrored(out))
    assert seen["legs"] == ("recent",)
    assert seen["limit"] == 11
    assert seen["ordinary"] == {("ns", "own")}
    assert list(out.rows) == ["acl-1/https://example.com/m"]
    assert out.from_mirrors == 1 and out.more


class _Fill:
    def __init__(self, rows: int, then: Callable[[], Any] | None = None) -> None:
        self.rows, self.then, self.cancelled = rows, then, False

    async def fill(self, out: resolver.Collected) -> None:
        for i in range(self.rows):
            out.rows[f"u{i}"] = _row(f"u{i}")
        try:
            if self.then is not None:
                await self.then()
        except asyncio.CancelledError:
            self.cancelled = True
            raise


def _stub_plan(monkeypatch: pytest.MonkeyPatch, fills: dict[str, _Fill]) -> None:
    plan = SimpleNamespace(searched_sources={}, failed=False, unread=False)
    monkeypatch.setattr(resolver.source_access, "prepare", _returns(plan))

    async def beside(work: Any, org: str, namespaces: Any, **_: Any) -> Any:
        return await work, []

    monkeypatch.setattr(resolver.coverage_sources, "beside", beside)
    monkeypatch.setattr(resolver, "_reads", lambda org, namespace, spec, *rest: fills[spec.query])


def _resolve(specs: dict[str, str], timeout_s: float = 5.0) -> resolver.Resolved:
    return asyncio.run(
        resolver.resolve(
            "acme",
            "ns",
            {name: (DocSetSpec(query=q), None) for name, q in specs.items()},
            cap=100,
            byte_cap=10**6,
            measure=lambda r: 1,
            timeout_s=timeout_s,
        )
    )


def test_a_set_past_the_deadline_keeps_what_it_holds(monkeypatch: pytest.MonkeyPatch) -> None:
    slow = _Fill(2, lambda: asyncio.sleep(60))
    _stub_plan(monkeypatch, {"fast words": _Fill(3), "slow words": slow})
    resolved = _resolve({"fast": "fast words", "slow": "slow words"}, timeout_s=0.2)
    assert not resolved.sets["fast"].cut_off and len(resolved.sets["fast"].rows) == 3
    assert resolved.sets["slow"].cut_off and len(resolved.sets["slow"].rows) == 2
    assert slow.cancelled
    coverage = resolved.coverage()
    assert not coverage.complete
    (leg,) = coverage.legs
    # Both sets hold u0 and u1: the leg counts each document once.
    assert (leg.state, leg.reason, leg.hits) == ("cut_off", "deadline", 3)


def test_a_set_that_raises_fails_the_call_and_stops_the_others(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def refuse() -> None:
        raise ValidationError("refused")

    slow = _Fill(0, lambda: asyncio.sleep(60))
    _stub_plan(monkeypatch, {"bad words": _Fill(0, refuse), "slow words": slow})
    with pytest.raises(ValidationError, match="refused"):
        _resolve({"bad": "bad words", "slow": "slow words"})
    assert slow.cancelled


class _LongPages:
    """An order that lists 50,000 documents with long addresses for each set, told apart
    by its `uri_prefix`, a page of `_PAGE` at a time, and counts the pages each set read."""

    PREFIX = "https://example.com/" + "p" * 400 + "/s"

    def __init__(self) -> None:
        self.pages: dict[str, int] = {}

    async def recent_order(self, q: Any) -> Any:
        (prefix,) = q.uri_prefixes
        page = 0 if q.after is None else int(q.after)
        self.pages[prefix] = self.pages.get(prefix, 0) + 1
        rows = _order_rows(*(f"{prefix}{page * resolver._PAGE + i}" for i in range(resolver._PAGE)))
        return SimpleNamespace(rows=rows, cut_at=str(page + 1) if page < 49 else None)

    @staticmethod
    async def set_members(org: str, addresses: Sequence[tuple[str, str]]) -> list[dict[str, Any]]:
        return [
            {
                "namespace": namespace,
                "source_uri": uri,
                "title": "t" * 600,
                "tags": ["incident"],
                "source_link": uri,
                "created": "",
            }
            for namespace, uri in addresses
        ]


def _long_resolution(monkeypatch: pytest.MonkeyPatch, sets: int, cap: int) -> tuple[Any, Any]:
    order = _LongPages()
    plan = SimpleNamespace(
        marked=False, discovery_sources={}, searched_sources={}, failed=False, unread=False
    )

    async def beside(work: Any, org: str, namespaces: Any, **_: Any) -> Any:
        return await work, []

    monkeypatch.setattr(resolver.source_access, "prepare", _returns(plan))
    monkeypatch.setattr(resolver.coverage_sources, "beside", beside)
    monkeypatch.setattr(resolver.search, "recent_order", order.recent_order)
    monkeypatch.setattr(resolver.documents, "set_members", order.set_members)
    monkeypatch.setattr(resolver.copy_freshness, "withheld_at", _returns(_Held()))
    monkeypatch.setattr(resolver.pg, "enabled", lambda: False)
    monkeypatch.setattr(settings, "insights_doc_set_max_documents", cap)
    specs = {f"s{i}": DocSetSpec(uri_prefix=[f"{_LongPages.PREFIX}{i}/"]) for i in range(sets)}
    return asyncio.run(doc_sets.resolve("acme", "ns", specs, form="external")), order


def test_the_sets_of_one_call_hold_at_most_the_request_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolved, order = _long_resolution(monkeypatch, sets=32, cap=50_000)
    assert resolved.external is not None
    sent = sum(len(f.data) for f in resolved.external.files)
    assert sent <= domain.DOC_SETS_MAX_BYTES
    share = domain.set_byte_share(32)
    for report, table in zip(resolved.reports, resolved.external.files, strict=True):
        assert report.truncated and report.cut is not None and report.cut.reason == "cap"
        assert 0 < report.documents < 50_000 and len(table.data) <= share
        # The set stopped in the page that passed its share: no later page was read.
        prefix = f"{_LongPages.PREFIX}{report.name.removeprefix('s')}/"
        assert order.pages[prefix] == report.documents // resolver._PAGE + 1


def test_a_lone_set_of_the_same_documents_stops_at_its_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolved, order = _long_resolution(monkeypatch, sets=1, cap=1_500)
    (report,) = resolved.reports
    assert report.documents == 1_500 and report.cut is not None and report.cut.reason == "cap"
    assert resolved.external is not None
    assert len(resolved.external.files[0].data) < domain.DOC_SETS_MAX_BYTES
    assert list(order.pages.values()) == [2]


def test_a_set_that_selects_no_source_here_reads_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    chosen = SimpleNamespace(homes=(), namespaces=())
    spec = DocSetSpec(sources=["wiki"])
    reads = resolver._reads(
        "acme", "ns", spec, cast(Any, chosen), cast(Any, None), 1, 1, lambda r: 1
    )
    assert reads is None


def test_a_set_reads_as_a_search_ordered_by_date_reads_its_filters() -> None:
    listing = resolver._query("acme", "ns", DocSetSpec(), None)
    assert listing.list_all and listing.recent and listing.top_k == resolver._PAGE
    assert (listing.namespaces, listing.include_hidden) == (("ns",), False)

    literal = resolver._query(
        "acme", "ns", DocSetSpec(contains="x-ab-12", contains_whole=True, tags=["t"]), None
    )
    assert not literal.list_all and literal.tags == ["t"]
    assert (literal.docset.contains, literal.docset.contains_whole) == ("x-ab-12", True)

    since = datetime(2026, 1, 1, tzinfo=UTC)
    spec = DocSetSpec(query="disk full", match="all", date="created", since=since)
    homes = (("ns", "source:wiki"),)
    chosen = cast(Any, SimpleNamespace(homes=homes, namespaces=frozenset({"ns"})))
    words = resolver._query("acme", "ns", spec, chosen)
    assert words.tokens == ["disk", "full"] and words.every_token == ["disk", "full"]
    assert words.created is not None and words.dated is None
    assert words.source_homes == homes and not words.list_all


# --- coverage -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("flags", "mirror_unread", "sources", "leg"),
    [
        ({}, False, [], ("searched", None)),
        ({"cut_off": True}, True, [], ("cut_off", "deadline")),
        ({}, True, [], ("partial", "reach_unverified")),
        ({"more": True}, False, [], ("partial", "hits")),
        ({}, False, SourcesUnread(RuntimeError("x")), ("partial", "sources_unread")),
    ],
)
def test_the_documents_leg_says_what_the_sets_left_out(
    flags: dict[str, Any], mirror_unread: bool, sources: Any, leg: tuple[str, str | None]
) -> None:
    out = resolver.Collected(rows={"u": _row("u")})
    for key, value in flags.items():
        setattr(out, key, value)
    coverage = resolver.Resolved({"a": out}, sources, {}, mirror_unread).coverage()
    (got,) = coverage.legs
    assert (got.state, got.reason) == leg
    assert coverage.complete is (leg[0] == "searched")


def test_withheld_copies_and_documents_with_no_creation_time_are_counted() -> None:
    out = resolver.Collected(no_created_at=2)
    coverage = resolver.Resolved({"a": out}, [], {"stale_copy": 3}, False).coverage()
    assert not coverage.complete
    dumped = coverage.model_dump(exclude_none=True)
    assert dumped["withheld"]["stale_copy"] == 3
    assert dumped["trimmed"]["no_created_at"] == 2


# --- the call -------------------------------------------------------------------------


class _NoLease:
    def __init__(self, *_: Any) -> None:
        pass

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_: Any) -> None:
        return None


@pytest.fixture
def ready(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    monkeypatch.setattr(app, "_loaded", SECRETS)
    monkeypatch.setattr(app, "_setting_names", boundary.SettingNames("SQL_"))
    monkeypatch.setattr(app, "_ready", True)
    monkeypatch.setattr(app, "_problem", "")
    monkeypatch.setattr(app, "_running", {})
    monkeypatch.setattr(app, "_doc_set_form", "external")
    monkeypatch.setattr(app, "lease", _NoLease)
    sent: dict[str, Any] = {}

    async def run(sql: str, **kwargs: Any) -> Any:
        sent.update(kwargs, sql=sql)
        return ["n"], ["UInt64"], [(1,)]

    monkeypatch.setattr(app.store, "run_statement", run)
    return sent


def test_a_call_without_sets_runs_and_answers_as_the_sql_alone(ready: dict[str, Any]) -> None:
    sql = "SELECT count() FROM loom.documents"
    out = asyncio.run(app.handle_insights_query(_query(sql)))
    assert ready["sql"].startswith(f"SELECT * FROM (\n{sql}\n) LIMIT ")
    assert ready["params"] is None and ready["external_data"] is None
    assert out.sql_digest == text_digest(sql)
    assert (out.doc_sets, out.statement, out.coverage) == ([], "", None)


def test_a_call_with_sets_reports_them_and_digests_the_statement(
    ready: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: dict[str, Any] = {}
    _stub_resolution(monkeypatch, _resolved(("oom", [_row()])), seen)
    sql = "SELECT count() FROM docs_oom"
    out = asyncio.run(
        app.handle_insights_query(_query(sql, {"oom": {"contains": "out of memory"}}))
    )
    statement = '-- doc_set oom: {"contains":"out of memory"}\n' + sql
    assert out.statement == statement
    assert out.sql_digest == text_digest(statement)
    assert statement in ready["sql"] and ready["params"] is None
    assert ready["external_data"].files[0].file_name == "docs_oom"
    (report,) = out.doc_sets
    assert (report.name, report.documents, report.form) == ("oom", 1, "external")
    assert out.coverage is not None and out.coverage.complete


def test_a_call_with_sets_is_refused_before_the_form_is_known(ready: dict[str, Any]) -> None:
    app_query = _query("SELECT count() FROM docs_a", {"a": {}})
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(app, "_doc_set_form", None)
        with pytest.raises(OverloadedError) as busy:
            asyncio.run(app.handle_insights_query(app_query))
        assert busy.value.extra["retry_after_s"] == 5
        mp.setattr(app, "_doc_set_form", "none")
        with pytest.raises(AnalysisUnavailableError, match="analysis_doc_sets_unavailable") as off:
            asyncio.run(app.handle_insights_query(app_query))
        # The agent reads what to do, not how this deployment runs.
        assert not {"replica", "ClickHouse"} & set(str(off.value).split())
    assert "sql" not in ready


def test_a_refused_set_sends_no_statement(ready: dict[str, Any]) -> None:
    with pytest.raises(DocSetRefusedError):
        asyncio.run(app.handle_insights_query(_query("SELECT 1", {"a": {}})))
    assert "sql" not in ready


# --- the form probe and health --------------------------------------------------------


def _probe(monkeypatch: pytest.MonkeyPatch, answers: dict[str, Any]) -> list[str]:
    tried: list[str] = []

    async def count(form: str, **_: Any) -> int:
        tried.append(form)
        answer = answers[form]
        if isinstance(answer, BaseException):
            raise answer
        return int(answer)

    monkeypatch.setattr(app, "_loaded", SECRETS)
    monkeypatch.setattr(app, "_setting_names", boundary.SettingNames("SQL_"))
    monkeypatch.setattr(app.store, "count_doc_set_probe", count)
    return tried


@pytest.mark.parametrize(
    ("answers", "form", "tried"),
    [
        ({"external": 1}, "external", ["external"]),
        (
            {"external": RuntimeError("Code: 164. DB::Exception: READONLY"), "parameter": 1},
            "parameter",
            ["external", "parameter"],
        ),
        (
            {
                "external": RuntimeError("Code: 497. DB::Exception: ACCESS_DENIED"),
                "parameter": RuntimeError("Code: 62. DB::Exception: Syntax error"),
            },
            "none",
            ["external", "parameter"],
        ),
    ],
)
def test_the_probe_takes_the_first_form_the_analyst_reads(
    monkeypatch: pytest.MonkeyPatch, answers: dict[str, Any], form: str, tried: list[str]
) -> None:
    calls = _probe(monkeypatch, answers)
    monkeypatch.setattr(app, "_doc_set_form", None)
    asyncio.run(app._probe_doc_set_form())
    assert app.doc_set_form() == form and calls == tried


def test_a_probe_with_no_answer_keeps_the_form(monkeypatch: pytest.MonkeyPatch) -> None:
    _probe(monkeypatch, {"external": TimeoutError()})
    monkeypatch.setattr(app, "_doc_set_form", "parameter")
    asyncio.run(app._probe_doc_set_form())
    assert app.doc_set_form() == "parameter"


def test_health_warns_when_the_analyst_reads_no_set() -> None:
    state = problems.HealthState(analysis_ok=True, analysis_doc_set_form="none")
    (problem,) = problems._analysis_problems(None, state)
    assert (problem.code, problem.severity) == ("analysis_doc_sets_unavailable", "warn")
    for form in ("external", "parameter", ""):
        state = problems.HealthState(analysis_ok=True, analysis_doc_set_form=form)
        assert problems._analysis_problems(None, state) == []


# --- the ledger -----------------------------------------------------------------------


def test_the_ledger_keeps_each_sets_counts_and_flags() -> None:
    sets = _resolved(("a", [_row()]), ("b", []), b={"more": True})
    reports = [doc_sets._report(n, out, "parameter") for n, out in sets.sets.items()]
    output = InsightsQueryOutput(doc_sets=reports, statement="-- doc_set a: {}\nSELECT 1")
    row = project_result(output, op_name="insights.query")
    assert json.loads(row["out_doc_sets"]) == [
        {
            "name": "a",
            "documents": 1,
            "from_mirrors": 0,
            "form": "parameter",
            "truncated": False,
            "cut": None,
            "resolve_ms": 3,
        },
        {
            "name": "b",
            "documents": 0,
            "from_mirrors": 0,
            "form": "parameter",
            "truncated": True,
            "cut": "cap",
            "resolve_ms": 3,
        },
    ]
    assert not any("SELECT" in value for value in row.values())
    unplaced = project_result(output, op_name="insights.query", names=False)
    assert all("name" not in entry for entry in json.loads(unplaced["out_doc_sets"]))
    assert "out_doc_sets" not in project_result(InsightsQueryOutput(), op_name="insights.query")


def test_the_ledger_records_no_set_field_of_the_request() -> None:
    body = _query("SELECT count() FROM docs_a", {"a": {"contains": "secret words"}})
    args = project_args(body.model_dump())
    assert "doc_sets" not in args and "secret words" not in json.dumps(args)
