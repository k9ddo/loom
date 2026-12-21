"""The mixed-version gate skips cleanly where it cannot run."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from scripts.gates import mixed_version
from tests.unit.clock_fake import ManualClock


def test_without_docker_the_gate_skips_with_exit_0(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(mixed_version.shutil, "which", lambda _name: None)
    assert mixed_version.main([]) == 0
    assert "skipped" in capsys.readouterr().out


def test_with_require_the_gate_fails_where_it_cannot_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(mixed_version.shutil, "which", lambda _name: None)
    assert mixed_version.main(["--require"]) == 1
    assert "cannot run" in capsys.readouterr().out


def test_without_npm_no_bundle_is_built(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "frontend").mkdir()
    (tmp_path / "frontend" / "package.json").write_text("{}")
    monkeypatch.setattr(mixed_version.shutil, "which", lambda _name: None)
    assert mixed_version.build_frontend(tmp_path) is False


def test_the_next_tree_carries_one_migration_more(tmp_path) -> None:
    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    (migrations / "029_instances.sql").write_text("SELECT 1;\n")
    (migrations / "030_shared_replica_state.sql").write_text("SELECT 1;\n")
    assert mixed_version.add_noop_migration(tmp_path) == "031_mixed_version_gate.sql"
    assert (migrations / "031_mixed_version_gate.sql").read_text().endswith("SELECT 1;\n")


@pytest.mark.parametrize("conflict", [False, True])
def test_an_isolated_container_name_is_removed_only_after_a_successful_start(
    monkeypatch: pytest.MonkeyPatch, conflict: bool
) -> None:
    import subprocess
    from types import SimpleNamespace

    calls = []
    monkeypatch.setenv("LOOM_CH_CONTAINER", "test-mixed-isolated")
    monkeypatch.setattr(mixed_version, "_free_port", lambda: 18123)
    monkeypatch.setattr(
        mixed_version.httpx, "get", lambda *a, **k: SimpleNamespace(status_code=200)
    )

    def run(cmd, **kwargs):
        calls.append(cmd)
        if conflict and cmd[:2] == ["docker", "run"]:
            raise subprocess.CalledProcessError(125, cmd)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(mixed_version.subprocess, "run", run)
    if conflict:
        with pytest.raises(subprocess.CalledProcessError):
            with mixed_version.clickhouse(False):
                pytest.fail("a failed container start must not yield a store")
        assert len(calls) == 1
    else:
        with mixed_version.clickhouse(False) as port:
            assert port == 18123
        # `-v`: the image keeps its data in an anonymous volume the removal must take.
        assert calls[-1] == ["docker", "rm", "-f", "-v", "test-mixed-isolated"]
    assert calls[0][calls[0].index("--name") + 1] == "test-mixed-isolated"


class _Build:
    """A replica that answers every call with one body and keeps what it was sent."""

    def __init__(self, reply: dict) -> None:
        self.reply = reply
        self.calls: list[tuple[str, dict]] = []

    def call(self, _token: str, op: str, body: dict) -> dict:
        self.calls.append((op, body))
        return self.reply


@pytest.mark.parametrize(
    ("old_reply", "failures"),
    [
        # A base build with no `known_as_of`: today's row, the field named, no coverage.
        ({"found": True, "value": "by N", "ignored_args": ["known_as_of"]}, 0),
        # A base build that reads the history answers as N does.
        ({"found": True, "verdict": "value", "coverage": {"complete": True}}, 0),
        # Today's row with nothing that says the time was not applied.
        ({"found": True, "value": "by N"}, 1),
        # A verdict without the coverage block.
        ({"found": True, "value": "by N", "verdict": "value", "ignored_args": ["known_as_of"]}, 1),
    ],
)
def test_past_time_get_across_checks_what_each_build_answers(
    monkeypatch: pytest.MonkeyPatch, old_reply: dict, failures: int
) -> None:
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    old = _Build(old_reply)
    new = _Build({"found": True, "verdict": "value", "coverage": {"complete": True}})
    scenario = mixed_version.Scenario(old, new, new, 0)  # type: ignore[arg-type]
    scenario.past_time_get_across()
    assert len(scenario.failures) == failures, scenario.failures
    for build in (old, new):
        ((op, body),) = build.calls
        assert op == "memory.get" and body["memory_key"] == "facts/N" and body["known_as_of"]
    blind = _Build({"found": True, "value": "by N"})
    scenario = mixed_version.Scenario(old, blind, blind, 0)  # type: ignore[arg-type]
    scenario.past_time_get_across()
    assert scenario.failures[0].startswith("N answers a read at another time")


class _Refusing(_Build):
    """A replica that refuses every call, as `Scenario.call` reports a refusal."""

    status = 422

    def call(self, _token: str, op: str, body: dict) -> dict:
        self.calls.append((op, body))
        raise AssertionError(f"{op}: {self.status} {self.reply}")


class _Absent(_Refusing):
    """A replica that has no such op."""

    status = 404


@pytest.mark.parametrize(
    ("old", "failures"),
    [
        # A base build with no `known_as_of` on these ops refuses the field by its code.
        (_Refusing({"code": "PAST_TIME_UNSUPPORTED"}), 0),
        # One that drops the field names it, and answers no coverage.
        (_Build({"found": True, "ignored_args": ["known_as_of"]}), 0),
        # A base build that reads at a time answers as N does.
        (_Build({"found": False, "coverage": {"complete": True}}), 0),
        # Today's answer with nothing that says the time was not applied, for each op.
        (_Build({"found": True}), 2),
        # A refusal for another reason is not the base build declining a time field.
        (_Refusing({"code": "FORBIDDEN"}), 2),
        # A base build with neither op answers 404, which a caller reads as no answer.
        (_Absent({"detail": "Not Found"}), 0),
        # A refusal whose text only mentions 404 is not that answer.
        (_Refusing({"code": "FORBIDDEN", "message": "skill.get: 404 ms"}), 2),
    ],
)
def test_past_time_skills_across_checks_what_each_build_answers(
    monkeypatch: pytest.MonkeyPatch, old: _Build, failures: int
) -> None:
    """Fails when the gate passes a base build that serves today's skill or guide for a
    read at a time with no sign that it did, or when N answers either op with no block."""
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    old.calls.clear()
    new = _Build({"found": False, "coverage": {"complete": True}})
    scenario = mixed_version.Scenario(old, new, new, 0)  # type: ignore[arg-type]
    scenario.past_time_skills_across()
    assert len(scenario.failures) == failures, scenario.failures
    for build in (old, new):
        assert [op for op, _ in build.calls] == ["skill.get", "namespace.guide_get"]
        assert all(body["known_as_of"] for _, body in build.calls)
    blind = _Build({"found": True})
    scenario = mixed_version.Scenario(old, blind, blind, 0)  # type: ignore[arg-type]
    scenario.past_time_skills_across()
    assert scenario.failures[0] == "N answers skill.get with known_as_of with a coverage block"


@pytest.mark.parametrize(
    ("old", "failures"),
    [
        # A base build with no `known_as_of` on these ops refuses the field by its code.
        (_Refusing({"code": "PAST_TIME_UNSUPPORTED"}), 0),
        # One that drops the field names it, and answers no block.
        (_Build({"found": True, "ignored_args": ["known_as_of"]}), 0),
        # A base build that reads at a time answers as N does.
        (_Build({"history_coverage": {"complete": True}, "coverage": {"complete": True}}), 0),
        # Today's document: its `coverage` says how much text came back, not what time.
        (_Build({"found": True, "coverage": {"complete": True}}), 1),
        # Today's answer with nothing that says the time was not applied, for each op.
        (_Build({"found": True}), 2),
        # A refusal for another reason is not the base build declining a time field.
        (_Refusing({"code": "FORBIDDEN"}), 2),
    ],
)
def test_past_time_documents_across_checks_what_each_build_answers(
    monkeypatch: pytest.MonkeyPatch, old: _Build, failures: int
) -> None:
    """Fails when the gate passes a base build that serves today's document or today's
    hits for a read at a time with no sign that it did, or when N answers either op
    with no block."""
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    old.calls.clear()
    new = _Build({"history_coverage": {"complete": True}, "coverage": {"complete": True}})
    scenario = mixed_version.Scenario(old, new, new, 0)  # type: ignore[arg-type]
    scenario.past_time_documents_across()
    assert len(scenario.failures) == failures, scenario.failures
    for build in (old, new):
        assert [op for op, _ in build.calls] == ["knowledge.get", "knowledge.search"]
        assert all(body["known_as_of"] for _, body in build.calls)
    blind = _Build({"found": True, "coverage": {"complete": True}})
    scenario = mixed_version.Scenario(old, blind, blind, 0)  # type: ignore[arg-type]
    scenario.past_time_documents_across()
    assert scenario.failures[0] == (
        "N answers knowledge.get with known_as_of with a history_coverage block"
    )


_RESTORED_SINCE = {
    "found": True,
    "restored_since": True,
    "history_coverage": {"gaps": [{"kind": "documents", "reason": "not_recorded", "count": 1}]},
}


@pytest.mark.parametrize(
    ("old", "read", "failures"),
    [
        # A base build whose record keeps no delete time: N marks the document.
        (_Build({"restored": True}), _RESTORED_SINCE, 0),
        # A base build whose record keeps it: N reads the document as deleted then.
        (_Build({"restored": True}), {"found": False, "history_coverage": {"gaps": []}}, 0),
        # The document served as live then, with nothing that says it may not have been.
        (_Build({"restored": True}), {"found": True, "history_coverage": {"gaps": []}}, 1),
        # The mark without the gap, and the gap without the mark.
        (_Build({"restored": True}), {**_RESTORED_SINCE, "history_coverage": {"gaps": []}}, 1),
        (_Build({"restored": True}), {**_RESTORED_SINCE, "restored_since": False}, 1),
        # A base build that restores nothing leaves nothing to read.
        (_Build({"restored": False, "reason": "not_restorable"}), _RESTORED_SINCE, 1),
        (_Refusing({"code": "BACKEND_UNAVAILABLE"}), _RESTORED_SINCE, 1),
        # A base build with no such op answers 404: no restore, no record.
        (_Absent({"detail": "Not Found"}), _RESTORED_SINCE, 0),
    ],
)
def test_a_restore_by_the_base_build_is_read_on_n_at_a_time_before_it(
    monkeypatch: pytest.MonkeyPatch, old: _Build, read: dict, failures: int
) -> None:
    """Fails when the gate passes N serving, at a time between a delete and the base
    build's restore, the document as live with no mark and no gap, or passes a base
    build that did not restore it."""
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    monkeypatch.setattr(mixed_version.time, "sleep", lambda _s: None)
    monkeypatch.setattr(mixed_version, "LINK_WAIT_S", 0.0)
    old.calls.clear()
    new = _Build(read)
    scenario = mixed_version.Scenario(old, new, new, 0)  # type: ignore[arg-type]
    scenario.base_restore_read_at_a_time()
    assert len(scenario.failures) == failures, scenario.failures
    assert [op for op, _ in old.calls] == ["knowledge.restore"]
    written, reads = new.calls[:2], new.calls[2:]
    assert [op for op, _ in written] == ["knowledge.add", "knowledge.delete"]
    restored = isinstance(old.reply.get("restored"), bool) and old.reply["restored"]
    assert bool(reads) is restored
    for op, body in reads:
        assert op == "knowledge.get" and body["source_uri"] == old.calls[0][1]["source_uri"]
        # The time asked lies between the delete and the restore.
        assert body["known_as_of"] and "known_as_of" not in old.calls[0][1]


def _time_field(body: dict) -> str:
    return "known_as_of" if "known_as_of" in body else "as_of"


def _date_filter(op: str, body: dict) -> bool:
    """Whether a build with no search at another time reads the field as a date filter."""
    return _time_field(body) == "as_of" and op != "search.query"


def _names_the_field(op: str, body: dict) -> dict:
    """A build with no time-field refusal: it names a field it has no argument for."""
    return {"results": []} if _date_filter(op, body) else {"ignored_args": [_time_field(body)]}


def _refuses_the_field(op: str, body: dict) -> dict:
    if _date_filter(op, body):
        return {"results": []}
    raise AssertionError(f"{op}: 422 PAST_TIME_UNSUPPORTED")


# A search at another time, and one of today that carries a present-time block.
_PAST = {"results": [], "coverage": {"clock": "record", "complete": True}}
_PRESENT = {"results": [], "coverage": {"complete": True}}


def _drops_the_field(_op: str, _body: dict) -> dict:
    return {"results": []}


def _refuses_for_another_reason(op: str, _body: dict) -> dict:
    raise AssertionError(f"{op}: 422 BAD_CONFIG")


@pytest.mark.parametrize(
    ("old_answer", "failures"),
    [
        pytest.param(_names_the_field, 0, id="named-in-ignored-args"),
        pytest.param(_refuses_the_field, 0, id="refused-as-a-time-field"),
        pytest.param(lambda _op, _body: _PAST, 0, id="answers-as-N"),
        # Today's rows for `known_as_of` on the three ops and for `as_of` on
        # search.query, with nothing that says the time was not applied: the
        # present-time block `search.query` answers on every request says no time.
        pytest.param(_drops_the_field, 4, id="dropped-silently"),
        pytest.param(lambda _op, _body: _PRESENT, 4, id="present-time-block"),
        pytest.param(_refuses_for_another_reason, 6, id="refused-for-another-reason"),
    ],
)
def test_past_time_search_across_checks_what_each_build_answers(
    monkeypatch: pytest.MonkeyPatch, old_answer, failures: int
) -> None:
    """Fails when a base build that serves today's rows for a time field it has no
    argument for passes without naming the field, or when one that names it fails, or
    when N passes with a block that has no `clock`."""
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")

    class _Old:
        def call(self, _token: str, op: str, body: dict) -> dict:
            return dict(old_answer(op, body))

    new = _Build(_PAST)
    scenario = mixed_version.Scenario(_Old(), new, new, 0)  # type: ignore[arg-type]
    scenario.past_time_search_across()
    assert len(scenario.failures) == failures, scenario.failures
    assert [(op, _time_field(body)) for op, body in new.calls] == [
        (op, field)
        for op in ("memory.search", "memory.ask", "search.query")
        for field in ("known_as_of", "as_of")
    ]
    present = _Build(_PRESENT)
    scenario = mixed_version.Scenario(_Old(), present, present, 0)  # type: ignore[arg-type]
    scenario.past_time_search_across()
    assert scenario.failures[0] == (
        "N answers memory.search with known_as_of with a past-time coverage block"
    )


@pytest.mark.parametrize(
    ("answers", "failures"),
    [
        pytest.param(
            {"N-1": {"results": [], "ignored_args": ["live_sources"]}, "N": "live"}, 0, id="older"
        ),
        pytest.param({"N-1": "live", "N": "live"}, 0, id="both-know-the-field"),
        pytest.param({"N-1": {"results": []}, "N": "live"}, 1, id="silent"),
        pytest.param({"N-1": None, "N": "live"}, 1, id="refused"),
        pytest.param({"N-1": "live", "N": {"live": {"sources": []}}}, 1, id="no-outcome"),
    ],
)
def test_each_build_answers_a_live_selection_or_names_it_in_ignored_args(
    answers: dict[str, object], failures: int
) -> None:
    """Fails when a build that drops the field silently, refuses the request or answers
    no outcome for the named source passes the gate."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(answers)  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    bodies = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        bodies.append((op, body))
        answer = answers[build]
        if answer is None:
            raise AssertionError(f"{build} {op}: 422")
        if answer == "live":
            outcome = {**body["live_sources"][0], "status": "unavailable", "hits": 0}  # type: ignore[index]
            return {"results": [], "live": {"results": [], "sources": [outcome]}}
        return dict(answer)  # type: ignore[call-overload]

    scenario.call = call  # type: ignore[method-assign]
    scenario.live_selection_across()
    assert len(scenario.failures) == failures
    assert {op for op, _ in bodies} == {"knowledge.search"}
    assert all(
        body["live_sources"] == [{"namespace": "mixed", "name": "absent"}] for _, body in bodies
    )


_SCORED = {"source_uri": "gate://order-recent", "source": "knowledge", "score": 0.4}
_UNSCORED = {"source_uri": "gate://order-recent", "source": "knowledge_recent", "score": 0}


@pytest.mark.parametrize(
    ("answers", "failures"),
    [
        pytest.param(
            {"N-1": {"results": [_SCORED], "ignored_args": ["order"]}, "N": "recent"},
            0,
            id="older",
        ),
        pytest.param({"N-1": "recent", "N": "recent"}, 0, id="both-know-the-field"),
        pytest.param({"N-1": {"results": [_SCORED]}, "N": "recent"}, 1, id="silent"),
        pytest.param({"N-1": None, "N": "recent"}, 1, id="refused"),
        pytest.param({"N-1": "recent", "N": {"results": []}}, 1, id="no-hit"),
        pytest.param(
            {"N-1": "recent", "N": {"results": [_UNSCORED, _UNSCORED]}}, 1, id="one-document-twice"
        ),
    ],
)
def test_each_build_orders_a_search_by_date_or_names_order_in_ignored_args(
    answers: dict[str, object], failures: int
) -> None:
    """Fails when a build that drops `order` silently, refuses the request, answers no
    unscored hit for the written document or answers it twice passes the gate."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(answers)  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    calls = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        calls.append((build, op, body))
        if op == "knowledge.add":
            return {"source_uri": body["source_uri"]}
        answer = answers[build]
        if answer is None:
            raise AssertionError(f"{build} {op}: 422")
        return {"results": [_UNSCORED]} if answer == "recent" else dict(answer)  # type: ignore[call-overload]

    scenario.call = call  # type: ignore[method-assign]
    scenario.search_by_date_across()
    assert len(scenario.failures) == failures
    assert [(build, op) for build, op, _ in calls] == [
        ("N", "knowledge.add"),
        ("N-1", "knowledge.search"),
        ("N", "knowledge.search"),
    ]
    assert calls[0][2]["source_uri"] == "gate://order-recent"
    assert all(
        (body["search_mode"], body["order"]) == ("lexical", "recent") for _, _, body in calls[1:]
    )


def test_a_document_n_does_not_answer_for_fails_the_gate_though_it_landed() -> None:
    """N does not answer `knowledge.add` in time and the document lands: fails when
    both builds serving it lets the gate pass."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(("N-1", "N"))  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        if op == "knowledge.add":
            raise AssertionError(f"{build} {op}: no answer in 60 s")
        return {"results": [_UNSCORED]}

    scenario.call = call  # type: ignore[method-assign]
    scenario.search_by_date_across()
    assert scenario.failures == ["N answers knowledge.add"]


_NEWER = {"source_uri": "gate://cursor-newer", "source": "knowledge_recent"}
_OLDER = {"source_uri": "gate://cursor-older", "source": "knowledge_recent"}


@pytest.mark.parametrize(
    ("answers", "failures"),
    [
        pytest.param(
            {"N-1": {"results": [_NEWER], "ignored_args": ["cursor"]}, "N": "next"}, 0, id="older"
        ),
        pytest.param({"N-1": "next", "N": "next"}, 0, id="both-know-the-field"),
        pytest.param({"N-1": {"results": [_NEWER]}, "N": "next"}, 1, id="first-page-again"),
        pytest.param({"N-1": None, "N": "next"}, 1, id="refused"),
        pytest.param({"N-1": "next", "N": {"results": [_OLDER, _NEWER]}}, 1, id="repeats"),
        pytest.param({"N-1": "next", "N": {"results": []}}, 1, id="skips"),
    ],
)
def test_each_build_continues_after_a_cursor_or_names_cursor_in_ignored_args(
    answers: dict[str, object], failures: int
) -> None:
    """Fails when a build that answers the first page again in silence, refuses the
    cursor, repeats the newer document or skips the older one passes the gate."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(answers)  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    calls = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        calls.append((build, op, body))
        if op == "knowledge.add":
            return {"source_uri": body["source_uri"]}
        if "cursor" not in body:
            return {"results": [_NEWER], "next_cursor": "position"}
        answer = answers[build]
        if answer is None:
            raise AssertionError(f"{build} {op}: 422")
        return {"results": [_OLDER]} if answer == "next" else dict(answer)  # type: ignore[call-overload]

    scenario.call = call  # type: ignore[method-assign]
    scenario.search_cursor_across()
    assert len(scenario.failures) == failures
    assert [(build, op) for build, op, _ in calls] == [
        ("N", "knowledge.add"),
        ("N", "knowledge.add"),
        ("N", "knowledge.search"),
        ("N-1", "knowledge.search"),
        ("N", "knowledge.search"),
    ]
    assert all(body["cursor"] == "position" for _, _, body in calls[3:])
    assert all((body["order"], body["top_k"]) == ("recent", 1) for _, _, body in calls[2:])


def test_a_build_that_answers_no_next_cursor_fails_the_gate() -> None:
    """N answers a page of one of two documents without a `next_cursor`: the gate fails
    there and sends no second page with a cursor nobody issued."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(("N-1", "N"))  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    calls = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        calls.append(op)
        return {"results": [_NEWER], "next_cursor": None}

    scenario.call = call  # type: ignore[method-assign]
    scenario.search_cursor_across()
    assert len(scenario.failures) == 1
    assert calls == ["knowledge.add", "knowledge.add", "knowledge.search"]


class _Catalog:
    """A replica of N serving a catalogue of three pushed sets, one a page under any
    budget, each page's cursor the index of the next set; `knows_cursor` False answers
    the first page whatever the cursor. It keeps the cursors it was sent."""

    TAGS = ("gate:shelf-b", "gate:shelf-a", "gate:shelf-c")

    def __init__(self, *, knows_cursor: bool = True) -> None:
        self.knows_cursor = knows_cursor
        self.cursors: list[object] = []

    def call(self, _token: str, op: str, body: dict) -> dict:
        if op == "knowledge.add":
            return {}
        if "reply_chars" not in body:
            sets = [{"tag": t} for t in self.TAGS]
            return {"pushed_sets": sets, "coverage": {"legs": [{"state": "searched"}]}}
        self.cursors.append(body.get("cursor"))
        at = int(body.get("cursor") or 0) if self.knows_cursor else 0
        args = {"namespace": body["namespace"], "reply_chars": body["reply_chars"]}
        nxt = {"op": "knowledge.catalog", "arguments": {**args, "cursor": str(at + 1)}}
        return {
            "pushed_sets": [{"tag": self.TAGS[at]}],
            "next": nxt if at + 1 < len(self.TAGS) else None,
        }


@pytest.mark.parametrize(
    ("old_reply", "replica", "failures"),
    [
        pytest.param({"ignored_args": ["cursor"]}, _Catalog(), 0, id="cursor-ignored"),
        pytest.param({"pushed_sets": [{"tag": "gate:shelf-a"}]}, _Catalog(), 0, id="read-on"),
        pytest.param({"pushed_sets": []}, _Catalog(), 1, id="first-page-in-silence"),
        pytest.param(
            {"ignored_args": ["cursor"]}, _Catalog(knows_cursor=False), 1, id="replica-state"
        ),
    ],
)
def test_a_catalogue_chain_reads_on_across_replicas_of_n(
    old_reply: dict, replica: _Catalog, failures: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a replica of N that does not read the other's cursor, or a base build
    that answers the first page again in silence, passes the gate; the chain alternates
    N and N+1 and sends N-1 the first page's cursor."""
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    scenario = object.__new__(mixed_version.Scenario)
    old = _Build(old_reply)
    new = _Catalog()
    scenario.builds = {"N-1": old, "N": new}  # type: ignore[dict-item]
    scenario.new, scenario.next = new, replica  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    probes: list[tuple[str, dict, str | None]] = []

    def answer(build: str, op: str, body: dict, token: str | None = None) -> tuple[int, dict]:
        probes.append((build, body, token))
        return 422, {"min_reply_chars": 900}

    scenario.answer = answer  # type: ignore[method-assign]
    scenario.catalog_cursor_across()
    # The least budget is asked of N with the gate namespace's token, under one character.
    assert probes == [("N", {"org": "org", "namespace": "catalog-gate", "reply_chars": 1}, "token")]
    assert len(scenario.failures) == failures
    # N reads the first page, N+1 the second from N's cursor, N the third from N+1's.
    assert new.cursors[0] is None and replica.cursors[0] == "1" and len(new.cursors) == 2
    assert [op for op, _ in old.calls] == ["knowledge.catalog", "knowledge.catalog"]
    assert old.calls[1][1]["cursor"] == "1" and old.calls[1][1]["reply_chars"] == 916


def test_no_catalogue_chain_is_read_beside_a_base_build_without_the_catalogue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    scenario = object.__new__(mixed_version.Scenario)
    new = _Catalog()

    def missing(_token: str, op: str, body: dict) -> dict:
        raise AssertionError(f"N-1 {op}: 404 {{}}")

    scenario.builds = {"N-1": SimpleNamespace(call=missing), "N": new}  # type: ignore[dict-item]
    scenario.new, scenario.next = new, _Catalog()  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.catalog_cursor_across()
    assert scenario.failures == [] and new.cursors == []


_STORED = {"source_uri": "gate://stored-length", "source": "knowledge", "score": 0.4}


@pytest.mark.parametrize(
    ("answer", "failures"),
    [
        pytest.param({"results": [_STORED]}, 0, id="hit"),
        pytest.param({"results": []}, 1, id="no-hit"),
        pytest.param({"results": [_STORED, _SCORED]}, 1, id="another-document"),
        pytest.param(None, 1, id="refused"),
    ],
)
def test_n_ranks_a_lexical_search_over_a_document_the_older_build_added(
    answer: dict[str, object] | None, failures: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when N answering no lexical hit for the one document N-1 added, or refusing
    the search, passes the gate, or when the document is added by N or to the namespace
    the other checks write to."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(("N-1", "N"))  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    monkeypatch.setattr(mixed_version, "mint", lambda org, ns: f"token:{org}:{ns}")
    calls = []

    def call(build: str, op: str, body: dict[str, object], token: str) -> dict[str, object]:
        calls.append((build, op, body, token))
        if op == "knowledge.add":
            return {"source_uri": body["source_uri"]}
        if answer is None:
            raise AssertionError(f"{build} {op}: 422")
        return dict(answer)

    scenario.call = call  # type: ignore[method-assign]
    scenario.stored_length_across()
    assert len(scenario.failures) == failures
    assert [(build, op) for build, op, _, _ in calls] == [
        ("N-1", "knowledge.add"),
        ("N", "knowledge.search"),
    ]
    assert calls[0][2]["source_uri"] == "gate://stored-length"
    search = calls[1][2]
    assert (search["search_mode"], search["namespace_scope"]) == ("lexical", "this")
    assert "order" not in search  # ranked by BM25, which reads the corpus statistics
    assert {body["namespace"] for _, _, body, _ in calls} == {"mixed-stats"}
    assert {token for _, _, _, token in calls} == {"token:org:mixed-stats"}


# A request's records as a build writes them: each on one line that starts with the id,
# a handler's traceback escaped into its record, and uvicorn's own traceback under it.
_LOG = """\
[req=aaa] 2026-01-01 00:00:00,000 INFO    server.transport.http — op.ok memory.get ns=mixed
[req=bbb] 2026-01-01 00:00:01,000 WARNING server.memory.app.write — a write of bbb is slow
[req=ccc] 2026-01-01 00:00:01,500 INFO    server.transport.http — op.ok memory.get ns=mixed
[req=bbb] 2026-01-01 00:00:02,000 ERROR   server.transport.http — op.internal_error memory.set\
 ns=mixed request_id=bbb: the cause\\nTraceback (most recent call last):\\nValueError: the cause
ERROR:    Exception in ASGI application
Traceback (most recent call last):
  File "server/transport/http.py", line 1, in serve
RuntimeError: raised again
[req=ddd] 2026-01-01 00:00:03,000 INFO    server.transport.http — op.ok memory.get ns=mixed
2026-01-01 00:00:04,000 WARNING server.core.ch — ch query_all: reconnecting
"""


def _build(tmp_path) -> mixed_version.Server:
    (tmp_path / "base.log").write_text(_LOG)
    return mixed_version.Server("base", tmp_path, 0, tmp_path)


def test_a_request_s_log_runs_from_its_first_record_through_the_traceback_under_its_last(
    tmp_path,
) -> None:
    """Fails when the records before the request's first or after its last are printed
    with it, when it stops at the first record that names it, or when uvicorn's
    traceback under its last record, which carries no request id, is cut off."""
    said = _build(tmp_path).logged("bbb")
    assert said.startswith("[req=bbb]") and "a write of bbb is slow" in said
    assert "ValueError: the cause" in said and said.endswith("RuntimeError: raised again\n")
    assert "aaa" not in said and "ddd" not in said and "reconnecting" not in said


def test_a_request_s_log_is_cut_to_its_end(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mixed_version, "LOGGED_MAX", 27)
    assert _build(tmp_path).logged("bbb") == "RuntimeError: raised again\n"


def test_a_last_record_still_being_written_is_printed(tmp_path) -> None:
    """Fails when a record with no line break after it yet makes the log read empty."""
    build = _build(tmp_path)
    build.log.write_text(_LOG.split("ERROR:")[0].rstrip("\n"))
    said = build.logged("bbb")
    assert said.startswith("[req=bbb]") and said.endswith("ValueError: the cause")


def test_a_request_the_build_logged_nothing_for_gets_the_end_of_the_log(tmp_path) -> None:
    assert _build(tmp_path).logged("zzz").endswith("ch query_all: reconnecting\n")


@pytest.mark.parametrize(
    ("status", "logs"),
    [
        pytest.param(500, True, id="internal-error"),
        pytest.param(503, True, id="unavailable"),
        pytest.param(409, False, id="refusal"),
        pytest.param(None, True, id="no-answer"),
    ],
)
def test_a_call_that_fails_in_the_build_carries_what_the_build_logged(
    tmp_path, monkeypatch: pytest.MonkeyPatch, status: int | None, logs: bool
) -> None:
    """Fails when a 5xx answer or a timeout fails the call without the build's log for
    the request, when the request goes out with an id the server would replace, or
    when an ordinary refusal prints the log."""
    from types import SimpleNamespace

    from server.core.request_ids import request_id_from

    build = _build(tmp_path)
    sent: dict[str, str] = {}

    def post(_url: str, **kwargs: object) -> SimpleNamespace:
        sent.update(kwargs["headers"])  # type: ignore[call-overload]
        monkeypatch.setattr(build, "logged", lambda request_id: f"logged for {request_id}")
        if status is None:
            raise mixed_version.httpx.ReadTimeout("timed out")
        return SimpleNamespace(status_code=status, text="refused")

    monkeypatch.setattr(mixed_version.httpx, "post", post)
    with pytest.raises(AssertionError) as failure:
        build.call("token", "memory.set", {})
    assert request_id_from(sent["X-Request-Id"]) == sent["X-Request-Id"]
    assert (f"logged for {sent['X-Request-Id']}" in str(failure.value)) is logs
    assert str(failure.value).startswith("base memory.set: ")


def test_a_write_the_build_does_not_answer_fails_the_gate_though_it_landed() -> None:
    """N-1 answers neither `memory.set` in time and both writes land: fails when the
    links showing as expected lets the gate pass."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        raise AssertionError(f"{build} {op}: no answer in 60 s")

    scenario.call = call  # type: ignore[method-assign]
    scenario.links_in_projection = lambda pair, want: True  # type: ignore[method-assign]
    scenario.links_by_fact_maintained()
    assert scenario.failures == ["N-1 answers memory.set"] * 2


def test_the_gate_waits_for_every_build_to_stop_naming_the_column_it_dropped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A build keeps the probe column in its lists until its next schema poll, and sees
    a drop only in a later second than the add: fails when the gate drops the column at
    once, or goes on to the next write without waiting for the acknowledgements."""
    steps: list[str] = []

    def sql(_port: int, statement: str, *_a: object, **_k: object) -> str:
        steps.append(statement)
        return "kept"

    monkeypatch.setattr(mixed_version, "sql", sql)
    monkeypatch.setattr(mixed_version.time, "sleep", lambda s: steps.append(f"sleep {s:g}"))
    scenario = object.__new__(mixed_version.Scenario)
    scenario.org, scenario.ch_port, scenario.failures = "org", 0, []
    scenario.builds = {"N": None}  # type: ignore[dict-item]
    scenario.call = lambda *_a: {}  # type: ignore[method-assign]
    scenario.await_carry_acks = lambda: steps.append("acks")  # type: ignore[method-assign]
    scenario.unknown_column_survives({"N": "id"})
    assert scenario.failures == []
    drop = "ALTER TABLE loom.memory DROP COLUMN gate_probe"
    assert steps[-3:] == ["sleep 1", drop, "acks"], steps


_TABLE = "157_knowledge_schema_checks.sql"
_COLUMN = "158_query_history_sources_query_log.sql"
_REFUSED = {
    ("N", "knowledge.schema_checks.list"): (200, None),
    ("N", "knowledge.schema_checks.get"): (200, None),
    ("N-1", "knowledge.schema_checks.list"): (200, None),
    ("N", "knowledge.schema_checks.set"): (503, 30),
    ("N", "knowledge.schema_checks.run"): (503, 30),
    ("N-1", "knowledge.schema_checks.set"): (404, None),
    ("N", "knowledge.query_history.add"): (503, 30),
}


@pytest.mark.parametrize(
    ("carried", "answers", "asked", "failures"),
    [
        pytest.param((), {}, 6, 0, id="older"),
        pytest.param((_TABLE, _COLUMN), {}, 3, 0, id="base-carries-both"),
        pytest.param((_TABLE,), {}, 4, 0, id="base-carries-the-table"),
        pytest.param((), {("N", "knowledge.schema_checks.set"): (200, None)}, 6, 1, id="written"),
        pytest.param((), {("N", "knowledge.schema_checks.set"): (503, 1)}, 6, 1, id="busy"),
        pytest.param((), {("N", "knowledge.schema_checks.run"): (200, None)}, 6, 1, id="ran"),
        pytest.param((), {("N", "knowledge.schema_checks.run"): (422, None)}, 6, 1, id="run-read"),
        pytest.param(
            (_TABLE, _COLUMN),
            {("N", "knowledge.schema_checks.list"): (503, 30)},
            3,
            1,
            id="list-gated",
        ),
        pytest.param((), {("N", "knowledge.schema_checks.get"): (503, 30)}, 6, 1, id="get-gated"),
        pytest.param(
            (_TABLE, _COLUMN),
            {("N-1", "knowledge.schema_checks.list"): (404, None)},
            3,
            1,
            id="base-list-unserved",
        ),
        pytest.param(
            (), {("N-1", "knowledge.schema_checks.set"): (503, 30)}, 6, 1, id="base-knows-the-op"
        ),
        pytest.param(
            (), {("N", "knowledge.query_history.add"): (422, None)}, 6, 1, id="source-probed"
        ),
    ],
)
def test_n_refuses_schema_checks_while_a_base_build_without_the_migration_serves(
    tmp_path,
    carried: tuple[str, ...],
    answers: dict[tuple[str, str], tuple[int, int | None]],
    asked: int,
    failures: int,
) -> None:
    """Fails when N writes a check, runs one or registers a source for checks only
    beside a replica of N-1, when a refusal is not the 30-second one, when N does not
    serve the list or one check, when a base build that carries the table does not
    serve the list, or when a refusal is asked of a base build that carries the
    migration N waits for."""
    from types import SimpleNamespace

    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    for name in ("156_instance_transfers.sql", *carried):
        (migrations / name).write_text("SELECT 1;\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    bodies: list[tuple[str, str, dict[str, object]]] = []

    def refusal(build: str, op: str, body: dict[str, object]) -> tuple[int, int | None]:
        bodies.append((build, op, body))
        return {**_REFUSED, **answers}[build, op]

    scenario.refusal = refusal  # type: ignore[method-assign]
    scenario.schema_checks_wait_for_the_fleet()
    assert len(scenario.failures) == failures, scenario.failures
    assert len(bodies) == asked
    for _, op, body in bodies:
        assert body["org"] == "org" and body["namespace"] == "mixed"
        if op == "knowledge.query_history.add":
            assert body["query_log"] is False
        elif op == "knowledge.schema_checks.set":
            assert body["objects"] == []
        elif op in ("knowledge.schema_checks.run", "knowledge.schema_checks.get"):
            assert (body["target_kind"], body["target_key"]) == ("memory", "facts/N")
            assert "objects" not in body


_ARCHIVE_TABLE = "280_knowledge_source_archive_imports.sql"
_ROLLOUT = (503, {"code": "OVERLOADED", "retry_after_s": 30, "reason": "rollout_incomplete"})
_LIMITS = (422, {"code": "MODE_REQUIRED", "max_bytes": 2**30, "max_parts": 4})
_UNKNOWN: tuple[int, dict[str, object]] = (404, {})


@pytest.mark.parametrize(
    ("carried", "answers", "base", "failures"),
    [
        # Refused beside N-1, and once more until the fleet read drops N-1.
        pytest.param((), [_ROLLOUT, _ROLLOUT, _LIMITS], _UNKNOWN, 0, id="waits-for-the-fleet"),
        # A fleet N cannot read refuses on, so N never reopens after N-1 stops.
        pytest.param((), [_ROLLOUT], _UNKNOWN, 1, id="unread-fleet"),
        pytest.param((), [_LIMITS], _UNKNOWN, 1, id="served-beside-n-1"),
        pytest.param(
            (), [(503, {**_ROLLOUT[1], "retry_after_s": 60}), _LIMITS], _UNKNOWN, 1, id="retry"
        ),
        pytest.param(
            (), [(503, {**_ROLLOUT[1], "reason": "busy"}), _LIMITS], _UNKNOWN, 1, id="busy"
        ),
        pytest.param(
            (), [(503, {**_ROLLOUT[1], "code": "UNAVAILABLE"}), _LIMITS], _UNKNOWN, 1, id="code"
        ),
        pytest.param((), [_ROLLOUT, _LIMITS], _LIMITS, 1, id="base-serves-the-op"),
        pytest.param(
            (), [_ROLLOUT, (422, {"code": "VALIDATION_ERROR"})], _UNKNOWN, 1, id="another-code"
        ),
        pytest.param(
            (),
            [_ROLLOUT, (422, {"code": "MODE_REQUIRED", "max_bytes": 2**30})],
            _UNKNOWN,
            1,
            id="a-limit-missing",
        ),
        pytest.param(
            (), [_ROLLOUT, (422, {**_LIMITS[1], "max_parts": 0})], _UNKNOWN, 1, id="no-parts"
        ),
        pytest.param(
            (), [_ROLLOUT, (422, {**_LIMITS[1], "max_parts": "4"})], _UNKNOWN, 1, id="a-string"
        ),
        pytest.param(
            (), [_ROLLOUT, (422, {**_LIMITS[1], "max_parts": True})], _UNKNOWN, 1, id="a-bool"
        ),
        pytest.param((_ARCHIVE_TABLE,), [_LIMITS], _LIMITS, 0, id="base-carries-the-table"),
        pytest.param((_ARCHIVE_TABLE,), [_ROLLOUT], _LIMITS, 1, id="refused-beside-the-table"),
    ],
)
def test_n_writes_no_archive_import_job_until_every_process_runs_the_migration(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    carried: tuple[str, ...],
    answers: list[tuple[int, dict[str, object]]],
    base: tuple[int, dict[str, object]],
    failures: int,
) -> None:
    """Fails when N answers an archive import beside a replica of a base build without
    the job table, when its refusal is not 503 `OVERLOADED` `rollout_incomplete` with a
    30-second retry, when the base build serves the op, or when N's answer once every
    process runs the migration is not 422 `MODE_REQUIRED` with a positive integer for each
    limit: at once beside a base build that carries the table, otherwise within
    REOPEN_WAIT_S of the base build's stop. The base build starts again after, and the
    last answer of `answers` repeats."""
    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    for name in carried:
        (migrations / name).write_text("SELECT 1;\n")
    clock = ManualClock()
    monkeypatch.setattr(mixed_version, "time", clock)
    queued, steps = list(answers), []

    def answer(build: str, op: str, body: dict[str, object]) -> tuple[int, dict[str, object]]:
        assert op == "knowledge.source.import_archive"
        assert body == {"org": "org", "namespace": "mixed", "name": "gate-chat", "dry_run": True}
        steps.append(build)
        if build == "N-1":
            return base
        return queued.pop(0) if len(queued) > 1 else queued[0]

    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {  # type: ignore[dict-item]
        "N-1": SimpleNamespace(
            tree=tmp_path, stop=lambda: steps.append("stop"), start=lambda: steps.append("start")
        )
    }
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    scenario.answer = answer  # type: ignore[method-assign]
    scenario.archive_import_waits_for_the_fleet()
    assert len(scenario.failures) == failures, scenario.failures
    if carried:
        assert steps == ["N"]
        return
    assert steps[:3] == ["N", "N-1", "stop"] and steps[-1] == "start"
    assert clock.t <= mixed_version.REOPEN_WAIT_S + 2


@pytest.mark.parametrize(
    ("known", "old_serves", "old_status", "failures"),
    [
        pytest.param(False, False, 422, 0, id="older-build"),
        pytest.param(False, True, 422, 1, id="older-build-serves-the-reference"),
        pytest.param(False, False, 200, 1, id="older-build-takes-evidence"),
        pytest.param(True, True, 200, 0, id="base-knows-the-kind"),
        pytest.param(True, False, 200, 1, id="base-knows-the-kind-and-drops-it"),
    ],
)
def test_a_report_citing_a_check_result_is_read_as_each_build_knows_the_kind(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    known: bool,
    old_serves: bool,
    old_status: int,
    failures: int,
) -> None:
    """Fails when a base build without the reference kind serves the reference or takes
    more evidence on the report, when a base build with the kind does not serve it, when
    N does not serve what it stored, or when the result row is written for another
    target than the report's."""
    from types import SimpleNamespace

    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    (migrations / "137_knowledge_reports.sql").write_text("SELECT 1;\n")
    rules = tmp_path / "server" / "knowledge" / "domain" / "reports.py"
    rules.parent.mkdir(parents=True)
    kinds = '("gap", "reflection", "run", "schema_check")' if known else '("gap", "run")'
    rules.write_text(f"EVIDENCE_PREFIXES = {kinds}\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures, scenario.ch_port = "org", [], 1
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    stored: list[str] = []
    written: list[dict[str, str]] = []
    sent: dict[str, dict[str, object]] = {}

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        sent[op] = body
        if op == "knowledge.reports.submit":
            stored.extend(body["evidence"])  # type: ignore[arg-type]
            return {"report_id": "rep"}
        if op == "knowledge.reports.get":
            kept = stored if build == "N" or old_serves else stored[1:]
            return {"found": True, "report": {"evidence": list(kept)}}
        return {"run_id": "r1"}

    def refusal(build: str, op: str, body: dict[str, object]) -> tuple[int, None]:
        assert (op, body["report_id"]) == ("knowledge.reports.evidence", "rep")
        if build == "N":
            stored.extend(body["evidence"])  # type: ignore[arg-type]
        return (200 if build == "N" else old_status), None

    scenario.call = call  # type: ignore[method-assign]
    scenario.refusal = refusal  # type: ignore[method-assign]
    monkeypatch.setattr(mixed_version, "sql", lambda _port, _query, params: written.append(params))
    scenario.check_evidence_across()
    assert len(scenario.failures) == failures, scenario.failures
    [row] = written
    report = sent["knowledge.reports.submit"]
    assert report["evidence"] == [f"schema_check:{row['id']}"]
    assert (row["org"], row["ns"], row["agent"], row["key"]) == (
        "org",
        "mixed",
        report["agent"],
        report["target_key"],
    )
    assert sent["memory.set"]["memory_key"] == row["key"]
    assert stored == report["evidence"] if known else stored[1:] == ["run:r1"]


def test_no_report_is_filed_beside_a_base_build_without_the_report_table(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """N files no report while a replica without the table serves: fails when the case
    calls a build or writes the result row."""
    from types import SimpleNamespace

    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    (migrations / "135_knowledge_suite_drafts.sql").write_text("SELECT 1;\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures, scenario.ch_port = "org", [], 1
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    written: list[dict[str, str]] = []
    sent: dict[str, dict[str, object]] = {}

    def call(_build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        sent[op] = body
        return {}

    scenario.call = call  # type: ignore[method-assign]
    monkeypatch.setattr(mixed_version, "sql", lambda _port, _query, params: written.append(params))
    scenario.check_evidence_across()
    assert sent == {}
    assert written == []
    assert scenario.failures == []


@pytest.mark.parametrize(
    ("status", "answer", "detail", "read"),
    [
        pytest.param(503, {"detail": _ROLLOUT[1]}, _ROLLOUT[1], (503, 30), id="refused"),
        pytest.param(200, {"changed": False, "item": None}, {}, (200, None), id="written"),
        pytest.param(404, {"detail": "unknown operation"}, {}, (404, None), id="unknown-op"),
        # A body that is not JSON, such as a proxy's error page.
        pytest.param(502, None, {}, (502, None), id="not-json"),
    ],
)
def test_a_refusal_reads_the_status_and_the_retry_of_any_answer(
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    answer: dict[str, object] | None,
    detail: dict[str, object],
    read: tuple[int, int | None],
) -> None:
    """Fails when an answer that is no refusal, such as the output of a write N served,
    raises out of the gate where the check would record its failure, or when `answer`
    returns other than the refusal's whole detail, and an empty one for any other body."""
    sent: dict[str, object] = {}

    def body() -> dict[str, object]:
        if answer is None:
            raise ValueError("not JSON")
        return answer

    def post(url: str, **kwargs: object) -> SimpleNamespace:
        sent.update(kwargs, url=url)
        return SimpleNamespace(status_code=status, json=body)

    monkeypatch.setattr(mixed_version.httpx, "post", post)
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N": SimpleNamespace(url="http://n")}  # type: ignore[dict-item]
    scenario.token = "token"
    assert scenario.answer("N", "knowledge.schema_checks.set", {"objects": []}) == (status, detail)
    assert scenario.refusal("N", "knowledge.schema_checks.set", {"objects": []}) == read
    assert sent["url"] == "http://n/v1/knowledge.schema_checks.set"
    assert sent["json"] == {"objects": []}
    assert sent["headers"] == {"Authorization": "Bearer token"}


@pytest.mark.parametrize(
    ("carried", "saves", "failures"),
    [
        # Refused beside N-1, and once more until N-1's stop row lands.
        pytest.param((), [409, 409, 200], 0, id="waits-for-the-fleet"),
        pytest.param((), [200], 2, id="stored-beside-n-1"),
        pytest.param((), [409], 1, id="refused-once-n-1-stops"),
        pytest.param(("281_source_max_documents_gate.sql",), [409], 0, id="base-carries-the-gate"),
    ],
)
def test_n_stores_a_document_bound_above_the_gate_once_n_1_stops(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    carried: tuple[str, ...],
    saves: list[int],
    failures: int,
) -> None:
    """Fails when N stores a bound above 200,000 beside a replica of N-1, or stores none
    within REOPEN_WAIT_S of N-1's stop. The override is cleared before N-1 starts again,
    and nothing is asked beside a base build that carries the gate migration. The last
    answer of `saves` repeats."""
    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    for name in carried:
        (migrations / name).write_text("SELECT 1;\n")
    clock = ManualClock()
    monkeypatch.setattr(mixed_version, "time", clock)
    monkeypatch.setattr(mixed_version, "mint", lambda *_a, **_kw: "operator")
    answers, steps = list(saves), []
    row: dict[str, object] = {"source": "default", "value": 500_000}

    def setting_saved(_operator: str, _name: str, value: object) -> tuple[int, str]:
        status = answers.pop(0) if len(answers) > 1 else answers[0]
        if status == 200:
            row.update(source="override", value=value)
        steps.append(f"save {status}")
        return status, "fleet_not_ready" if status == 409 else ""

    def call(_build: str, op: str, body: dict[str, object], _token: str) -> dict[str, object]:
        if op == "admin/settings.set":
            steps.append("clear" if body.get("clear") else "set")
            return {"ok": True}
        return {"settings": [{"name": body["prefix"], **row}]}

    base = SimpleNamespace(
        tree=tmp_path, stop=lambda: steps.append("stop"), start=lambda: steps.append("start")
    )
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": base}  # type: ignore[dict-item]
    scenario.org, scenario.failures = "org", []
    scenario.setting_saved = setting_saved  # type: ignore[method-assign]
    scenario.call = call  # type: ignore[method-assign]
    scenario.document_bound_waits_for_the_fleet()
    assert len(scenario.failures) == failures, scenario.failures
    if carried:
        assert steps == []
        return
    assert steps[:2] == [f"save {saves[0]}", "stop"]
    assert steps[-2:] == ["clear", "start"]
    assert clock.t <= mixed_version.REOPEN_WAIT_S + 2


_LISTING, _MODE = "outbound_hosts_implicit", "outbound_hosts_mode"
_ALLOWLIST = "outbound_hosts_allowlist"
_LISTING_OFF_PENDING = {
    "code": "egress_pending",
    "message": "outbound_hosts_mode is enforce and outbound_hosts_implicit is false, but a "
    "live process runs a release that runs no outbound host check or still lists endpoint "
    "hosts.",
}


class _ListingCase:
    """N and N-1 as the implicit listing case meets them. `saves` is what N answers each
    save of the listing in turn (the last repeats), `enforce` what it answers the mode and
    `emptied` what it answers the allowlist saved empty; a 200 stores the row. N-1, once
    started again, appends `logs` to its log, answers ready or not and reports
    `base_egress`; N's Health holds `health` and its capabilities `egress`; N+1 reports
    each of `next_egress` in turn (the last repeats). Every step is recorded in order."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **given: Any) -> None:
        self.saves: list[int] = [409, 409, 200]
        self.enforce = 200
        self.emptied = 409
        self.logs = [f"setting override {n} ignored: no such rule" for n in (_LISTING, _MODE)]
        self.ready: tuple[bool, list[str]] = (True, [])
        self.base_egress: dict[str, str] = {"egress": "off"}
        self.health: list[dict[str, str]] = [_LISTING_OFF_PENDING]
        self.egress = "pending"
        self.next_egress = ["enforced", "off"]
        self.crashes = 0
        self.carried: tuple[str, ...] = ()
        self.__dict__.update(given)
        self.steps: list[str] = []
        self.stored: dict[str, object] = {}
        migrations = tmp_path / "schemas" / "migrations"
        migrations.mkdir(parents=True)
        for name in self.carried:
            (migrations / name).write_text("-- no statement\n")
        self.log = tmp_path / "base.log"
        self.log.write_text(f"setting override {_LISTING} ignored: an earlier boot\n")
        self.clock = ManualClock()
        monkeypatch.setattr(mixed_version, "time", self.clock)
        monkeypatch.setattr(mixed_version, "mint", lambda *_a, **_kw: "operator")
        monkeypatch.setattr(mixed_version.httpx, "get", self._health)
        self.scenario = object.__new__(mixed_version.Scenario)
        self.scenario.builds = {  # type: ignore[assignment]
            "N-1": SimpleNamespace(
                tree=tmp_path,
                log=self.log,
                stop=lambda: self.steps.append("stop"),
                start=self._start,
                ready=lambda: self.ready,
            )
        }
        self.scenario.new = SimpleNamespace(url="http://n")  # type: ignore[assignment]
        self.scenario.next = SimpleNamespace(call=self._next)  # type: ignore[assignment]
        self.scenario.org, self.scenario.failures, self.scenario.token = "org", [], "token"
        self.scenario.setting_saved = self._saved  # type: ignore[method-assign]
        self.scenario.call = self._call  # type: ignore[method-assign]

    def _saved(self, _operator: str, name: str, value: object) -> tuple[int, str]:
        if name in (_MODE, _ALLOWLIST):
            status = self.enforce if name == _MODE else self.emptied
        else:
            status = self.saves.pop(0) if len(self.saves) > 1 else self.saves[0]
        if status == 200:
            self.stored[name] = value
        self.steps.append(f"save {name}={value} {status}")
        return status, "fleet_not_ready" if status == 409 else ""

    def _start(self) -> None:
        self.steps.append("start")
        if self.crashes:
            self.crashes -= 1
            raise RuntimeError("base exited at boot")
        with self.log.open("a") as log:
            log.write("\n".join(self.logs) + "\n")

    def _next(self, token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
        assert (token, op, body) == ("token", "ops.capabilities", {})
        said = self.next_egress
        self.steps.append(f"next {said[0]}")
        return {"egress": said.pop(0) if len(said) > 1 else said[0]}

    def _health(self, url: str, **_kw: object) -> SimpleNamespace:
        assert url == "http://n/v1/health"
        return SimpleNamespace(json=lambda: {"problems": self.health})

    def _call(
        self, build: str, op: str, body: dict[str, Any], _token: str | None = None
    ) -> dict[str, Any]:
        if op == "ops.capabilities":
            return self.base_egress if build == "N-1" else {"egress": self.egress}
        assert build == "N"
        if op == "admin/settings.set":
            assert body["clear"] is True
            del self.stored[body["name"]]
            self.steps.append(f"clear {body['name']}")
            return {"ok": True}
        assert (op, body) == ("admin/settings.list", {"prefix": _LISTING})
        row = {"name": _LISTING, "value": self.stored.get(_LISTING, True)}
        return {"settings": [{**row, "source": "override" if _LISTING in self.stored else "env"}]}

    def run(self) -> list[str]:
        self.scenario.egress_implicit_off_waits_for_the_fleet()
        return list(self.scenario.failures)


def test_n_stores_the_listing_off_once_n_1_stops_and_n_1_rolled_back_beside_it_is_named(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The whole case on builds that behave: refused beside N-1, stored with `enforce`
    once N-1 has stopped, N+1 asked that it enforces, N-1 started beside both rows, the
    allowlist saved empty refused beside it, and both overrides cleared, the mode first,
    with N-1 serving."""
    case = _ListingCase(tmp_path, monkeypatch)
    assert case.run() == []
    assert case.steps == [
        f"save {_LISTING}=False 409",
        "stop",
        f"save {_LISTING}=False 409",
        f"save {_LISTING}=False 200",
        f"save {_MODE}=enforce 200",
        "next enforced",
        "start",
        f"save {_ALLOWLIST}= 409",
        f"clear {_MODE}",
        f"clear {_LISTING}",
        "next off",
    ]
    assert case.stored == {} and case.clock.t <= mixed_version.REOPEN_WAIT_S


@pytest.mark.parametrize(
    ("given", "failed", "ends"),
    [
        # N stores the listing off beside N-1: the refusal and the row are both wrong.
        pytest.param({"saves": [200]}, ["N refuses", "N stores no"], "clear", id="stored-beside"),
        # No listing stored: `enforce` with no allowlist is not asked for.
        pytest.param({"saves": [409]}, ["once N-1 has stopped"], "start", id="never-stored"),
        pytest.param({"enforce": 422}, ["N stores outbound_hosts_mode"], "start", id="no-enforce"),
        pytest.param(
            {"ready": (False, ["clickhouse"])}, ["N-1 answers ready"], "clear", id="unready"
        ),
        pytest.param(
            {"logs": [f"setting override {_LISTING} ignored: unknown"]},
            ["N-1 logs that it ignores each stored row (['outbound_hosts_mode'])"],
            "clear",
            id="mode-not-ignored",
        ),
        # The line of an earlier boot is not this boot's.
        pytest.param(
            {"logs": [f"setting override {_MODE} ignored: needs a list"]},
            ["N-1 logs that it ignores each stored row (['outbound_hosts_implicit'])"],
            "clear",
            id="listing-not-ignored",
        ),
        pytest.param(
            {"base_egress": {"egress": "enforced"}},
            ["N-1 enforces nothing"],
            "clear",
            id="base-enforces",
        ),
        pytest.param({"health": []}, ["N says egress_pending"], "clear", id="no-problem"),
        pytest.param(
            {"health": [{"code": "egress_pending", "message": "a release without the check"}]},
            ["N says egress_pending"],
            "clear",
            id="problem-of-the-check",
        ),
        pytest.param({"egress": "enforced"}, ["N says egress_pending"], "clear", id="enforced"),
        # N stores the allowlist empty beside N-1, which leaves the stored `enforce` out.
        pytest.param(
            {"emptied": 200}, ["N refuses outbound_hosts_allowlist"], "clear", id="emptied-stored"
        ),
        # N+1 still enforces after the clear: the cases after this one would be refused.
        pytest.param(
            {"next_egress": ["enforced"]}, ["N+1 enforces nothing"], "clear", id="next-enforces"
        ),
        # N+1 never adopted the rows: it says off after the clear too, which proves nothing.
        pytest.param(
            {"next_egress": ["off"]}, ["N+1 enforces beside"], "clear", id="next-never-adopted"
        ),
    ],
)
def test_the_listing_case_fails_on_a_build_that_does_not_do_what_the_rule_says(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    given: dict[str, Any],
    failed: list[str],
    ends: str,
) -> None:
    case = _ListingCase(tmp_path, monkeypatch, **given)
    failures = case.run()
    assert len(failures) == len(failed), failures
    for failure, said in zip(failures, failed, strict=True):
        assert said in failure
    # Whatever failed, no override is left and N-1 serves for the cases after this one.
    assert case.stored == {}
    steps = [step for step in case.steps if not step.startswith("next ")]
    assert steps.count("start") == 1 and steps[-1].startswith(ends)


def test_enforce_is_not_asked_for_while_n_stores_no_listing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`enforce` with no allowlist holds only beside the listing off: where N never stores
    the listing, the case asks for no `enforce` and leaves N-1 serving."""
    case = _ListingCase(tmp_path, monkeypatch, saves=[409])
    assert len(case.run()) == 1
    assert not [step for step in case.steps if _MODE in step]
    assert case.steps[-3:] == ["start", "next enforced", "next off"]


def test_an_older_base_build_that_reports_no_egress_state_enforces_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A base build from before the outbound host check has no `egress` in its
    capabilities and knows neither setting: it ignores both rows."""
    case = _ListingCase(tmp_path, monkeypatch, base_egress={}, carried=("100_other.sql",))
    assert case.run() == []


def test_n_1_that_exits_beside_the_stored_rows_fails_the_gate_and_is_started_without_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _ListingCase(tmp_path, monkeypatch, crashes=1)
    with pytest.raises(RuntimeError, match="exited at boot"):
        case.run()
    assert case.stored == {}
    assert case.steps[-4:] == ["start", f"clear {_MODE}", f"clear {_LISTING}", "start"]


@pytest.mark.parametrize(
    ("carried", "asked"),
    [
        pytest.param(("321_egress_implicit_gate.sql",), False, id="base-carries-the-gate"),
        # The check's own gate migration is another file: N-1 at it still lists endpoint hosts.
        pytest.param(("274_egress_gate.sql",), True, id="base-carries-the-check-only"),
    ],
)
def test_the_listing_case_runs_unless_the_base_build_reads_the_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, carried: tuple[str, ...], asked: bool
) -> None:
    case = _ListingCase(tmp_path, monkeypatch, carried=carried)
    assert case.run() == []
    assert bool(case.steps) is asked


def test_n_waits_for_health_to_name_the_rolled_back_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """N keeps its fleet read a minute: the case polls until Health and the capabilities
    both say pending, within SETTLE_S, and through a read that is not answered."""
    case = _ListingCase(tmp_path, monkeypatch, health=[])
    reads: list[float] = []

    def health(url: str, **_kw: object) -> SimpleNamespace:
        reads.append(case.clock.t)
        if len(reads) == 2:
            raise mixed_version.httpx.ConnectError("refused")
        problems = [_LISTING_OFF_PENDING] if len(reads) > 3 else []
        return SimpleNamespace(json=lambda: {"problems": problems})

    monkeypatch.setattr(mixed_version.httpx, "get", health)
    assert case.run() == []
    assert len(reads) >= 4 and reads[-1] - reads[0] <= mixed_version.SETTLE_S


def test_each_build_promotes_a_fact_the_other_s_shared_copy_does_not_refuse(tmp_path) -> None:
    """A promote refuses a text that the builds' conflict threshold judges close to a
    shared copy under another key, as it judges the two facts of `memories_read_across`:
    fails when a build promotes a fact close to the copy the other build promoted."""
    import json

    from server.embedding.fake import FakeNGramEmbedder
    from server.memory.domain.excerpt import build_excerpt

    env = mixed_version.Server("base", tmp_path, 0, tmp_path).env()
    embedder = FakeNGramEmbedder(dim=int(env["LOOM_EMBEDDING_MODEL"].rpartition("-")[2]))
    assert embedder.model_name == env["LOOM_EMBEDDING_MODEL"]
    reach = 1.0 - float(env["LOOM_CONFLICT_THRESHOLD"])
    stored = {"facts/N-1": "by N-1", "facts/N": "by N"}
    shared: dict[str, list[float]] = {}
    writes: list[tuple[str, str]] = []

    def call(build: str, op: str, body: dict[str, str]) -> dict[str, object]:
        key = body.get("memory_key", "")
        if op == "memory.set":
            stored[key] = body["value"]
        elif op == "memory.promote":
            vector = embedder._embed_raw(build_excerpt(json.dumps(stored[key]), memory_key=key))
            close = [
                peer
                for peer, held in shared.items()
                if peer != key
                and 1.0 - sum(a * b for a, b in zip(held, vector, strict=True)) <= reach
            ]
            assert not close, f"{build} memory.promote: 409 SHARED_CONFLICT {close}"
            shared[key] = vector
            writes.append((build, op))
        elif op == "memory.demote":
            writes.append((build, op))
            return {"demoted": shared.pop(key, None) is not None}
        return {"coverage": {"kinds": [{"kind": "shared", "retained_from": "2024-03-10"}]}}

    scenario = object.__new__(mixed_version.Scenario)
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    scenario.builds = {"N-1": None, "N": None}  # type: ignore[dict-item]
    scenario.call = call  # type: ignore[method-assign]
    scenario.shared_history_across()
    assert scenario.failures == []
    assert writes == [
        ("N-1", "memory.promote"),
        ("N", "memory.promote"),
        ("N-1", "memory.demote"),
    ]
    call("N-1", "memory.promote", {"memory_key": "facts/N-1"})
    with pytest.raises(AssertionError, match="SHARED_CONFLICT"):
        call("N", "memory.promote", {"memory_key": "facts/N"})


@pytest.mark.parametrize(
    ("flags", "order"),
    [
        ([], ["base start", "head start", "base stop", "base start", "next start"]),
        (["--schema-from-head"], ["head start", "base start", "next start"]),
    ],
)
def test_the_base_build_boots_first_unless_head_is_to_create_the_schema(
    tmp_path, monkeypatch: pytest.MonkeyPatch, flags: list[str], order: list[str]
) -> None:
    """Fails when `--schema-from-head` still starts the base build on the empty
    ClickHouse, or when the gate without the flag stops booting the base build first
    and restarting it on head's schema."""
    import contextlib
    import subprocess

    events: list[str] = []

    class Build:
        def __init__(self, name: str, tree, _ch_port: int, _logs) -> None:
            self.name, self.tree = name, tree

        def start(self) -> None:
            events.append(f"{self.name} start")

        def stop(self) -> None:
            events.append(f"{self.name} stop")

        def restart(self) -> None:
            self.stop()
            self.start()

    class Passing:
        def __init__(self, *_builds: object) -> None:
            self.booted = list(events)

        def run_all(self) -> list[str]:
            assert self.booted == order
            return []

    @contextlib.contextmanager
    def store(_keep: bool):
        yield 8123

    monkeypatch.setattr(mixed_version.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(
        mixed_version.subprocess, "run", lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0)
    )
    monkeypatch.setattr(mixed_version, "clickhouse", store)
    monkeypatch.setattr(mixed_version, "base_tree", lambda _rev, into: into)
    monkeypatch.setattr(mixed_version, "worktree_copy", lambda into: into)
    monkeypatch.setattr(mixed_version, "add_noop_migration", lambda _tree: "001_gate.sql")
    monkeypatch.setattr(mixed_version, "build_frontend", lambda *_a, **_kw: False)
    monkeypatch.setattr(mixed_version, "Server", Build)
    monkeypatch.setattr(mixed_version, "Scenario", Passing)
    monkeypatch.setattr(mixed_version.tempfile, "mkdtemp", lambda prefix: str(tmp_path))
    assert mixed_version.main(["--base", "abc123", *flags]) == 0
    assert events[: len(order)] == order


class _Reader:
    """A build that serves the passage check's reads; `receipts` is whether the fleet
    has the receipt table, without which no build writes a receipt and the base build
    has no `run.reliance`."""

    URI, KEY = "doc://mixed-version-gaskets", "facts/gaskets"

    def __init__(self, label: str, tree, *, receipts: bool) -> None:
        self.label, self.tree, self.receipts = label, tree, receipts
        self.ops: list[str] = []

    def call(self, _token: str, op: str, body: dict, _headers: dict | None = None) -> dict:
        self.ops.append(op)
        if op == "run.begin":
            return {"run_id": f"{self.label}:{len(self.ops)}"}
        if op == "context.pack":
            return {"rendered": f"knowledge:mixed/{self.URI}"}
        if op == "memory.ask":
            return {"knowledge_hits": 1}
        if op == "run.reliance":
            assert self.receipts or self.label == "N", f"{self.label} run.reliance: 404"
            if not self.receipts:
                return {"items": []}
            if body["run_id"].startswith("N-1:"):
                return {"items": [{"kind": "memory", "key": self.KEY}]}
            return {"items": [{"kind": "document", "key": self.URI}]}
        return {}


@pytest.mark.parametrize("base", ["none", "table", "private"])
def test_no_receipt_is_looked_for_beside_a_base_build_without_the_receipt_table(
    tmp_path, monkeypatch: pytest.MonkeyPatch, base: str
) -> None:
    """Fails when the passage check reads the receipt module of a base tree that has
    none, asks such a build for `run.reliance`, or waits for a receipt N does not write
    beside it (N writes none beside a base build without the private receipt store);
    and when a base build that has the table is no longer asked."""
    monkeypatch.setattr(mixed_version, "LINK_WAIT_S", 0.0)
    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    if base != "none":
        (migrations / "122_read_receipts.sql").write_text("SELECT 1;\n")
        module = tmp_path / "server" / "memory" / "app" / "read_receipts.py"
        module.parent.mkdir(parents=True)
        module.write_text("def pack_items() -> None: ...\n")
    if base == "private":
        (migrations / "276_read_receipts_private.sql").write_text("SELECT 1;\n")
    old = _Reader("N-1", tmp_path, receipts=base != "none")
    new = _Reader("N", tmp_path, receipts=base != "none")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": old, "N": new}  # type: ignore[dict-item]
    scenario.org, scenario.token, scenario.failures = "org", "token", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    scenario.passage_receipts_across()
    assert scenario.failures == []
    assert old.ops.count("run.reliance") == (1 if base == "private" else 0)
    assert [op for op in old.ops if op != "run.reliance"] == [
        "run.begin",
        "context.pack",
        "run.begin",
        "memory.ask",
    ]
    assert new.ops.count("run.reliance") == {"none": 0, "table": 4, "private": 6}[base]


_REVIEWED = {"reviewed_by": "human:gate@example.com", "result": "confirmed"}
# The document's item as a build without the column serves it, as N serves a review
# that stored no revision, and as a build that read the absent revision as 0 would.
_NO_FIELD = {"state": "current", "last_review": _REVIEWED}
_NO_REVISION = {
    "state": "current",
    "last_review": {**_REVIEWED, "target_revision": None},
    "rewritten_since_review": False,
}
_FLAGGED = {
    "state": "current",
    "last_review": {**_REVIEWED, "target_revision": 0},
    "rewritten_since_review": True,
}
_UNREVIEWED = {"state": "never_reviewed", "rewritten_since_review": False}


@pytest.mark.parametrize(
    ("new", "old", "base_knows", "revisions", "failures"),
    [
        pytest.param(_NO_REVISION, _NO_FIELD, False, (1, 2), 0, id="older-build"),
        pytest.param(_NO_REVISION, _NO_REVISION, True, (1, 2), 0, id="base-knows-the-column"),
        pytest.param(_FLAGGED, _NO_FIELD, False, (1, 2), 1, id="n-reads-a-revision"),
        pytest.param(_UNREVIEWED, _NO_FIELD, False, (1, 2), 1, id="n-reads-no-review"),
        pytest.param(_NO_REVISION, _NO_FIELD, False, (1, 1), 1, id="no-later-revision"),
        pytest.param(_NO_REVISION, _NO_REVISION, False, (1, 2), 1, id="older-build-has-fields"),
        pytest.param(_NO_REVISION, _FLAGGED, True, (1, 2), 1, id="base-reads-a-revision"),
        pytest.param(_NO_REVISION, None, False, (), 0, id="base-without-the-ops"),
    ],
)
def test_a_review_stored_without_a_revision_is_read_as_each_build_knows_the_column(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    new: dict[str, object],
    old: dict[str, object] | None,
    base_knows: bool,
    revisions: tuple[int, ...],
    failures: int,
) -> None:
    """Fails when N flags a review stored without a revision or serves a revision for
    it, when the gate passes without a review of the live text or a later revision,
    when a base build without the column serves either field or one with it answers
    otherwise than N, when the row inserted names the column, or when the text stored
    again does not share the reviewed hash."""
    from types import SimpleNamespace

    from server.core.hashing import sha256_document_text

    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    if base_knows:
        (migrations / "190_stewardship_target_revision.sql").write_text("SELECT 1;\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.ch_port, scenario.failures = "org", 0, []
    monkeypatch.setattr(mixed_version, "mint", lambda org, ns: f"token:{org}:{ns}")
    calls: list[tuple[str, str, dict[str, object], str]] = []
    statements: list[str] = []
    numbered = iter(revisions)

    def call(build: str, op: str, body: dict[str, object], token: str) -> dict[str, object]:
        calls.append((build, op, body, token))
        if op == "stewardship.assign" and old is None:
            raise AssertionError(f'{build} {op}: 404 {{"detail":"Not Found"}}')
        return {"item": new if build == "N" else old} if op == "stewardship.get" else {}

    def sql(_port: int, statement: str, *_a: object, **_k: object) -> str:
        statements.append(statement)
        return str(next(numbered)) if statement.startswith("SELECT revision") else ""

    scenario.call = call  # type: ignore[method-assign]
    monkeypatch.setattr(mixed_version, "sql", sql)
    scenario.review_without_revision_across()
    assert len(scenario.failures) == failures, scenario.failures
    assert {body["namespace"] for _, _, body, _ in calls} == {"mixed-stewardship"}
    assert {token for _, _, _, token in calls} == {"token:org:mixed-stewardship"}
    asked = [(build, op) for build, op, _, _ in calls]
    if old is None:
        # A base build with no stewardship ops: nothing is inserted and nothing is read.
        assert asked == [("N-1", "knowledge.add"), ("N-1", "stewardship.assign")]
        assert statements == []
        return
    assert asked == [
        ("N-1", "knowledge.add"),
        ("N-1", "stewardship.assign"),
        ("N-1", "knowledge.upsert"),
        ("N", "stewardship.get"),
        ("N-1", "stewardship.get"),
    ]
    first, again = str(calls[0][2]["content"]), str(calls[2][2]["content"])
    assert first != again
    assert sha256_document_text(first) == sha256_document_text(again) != ""
    # The review row is written as a build without the column writes it, on the head
    # read before the text is stored again.
    assert [s.split(" ", 1)[0] for s in statements] == ["INSERT", "SELECT", "SELECT"]
    assert statements[0].startswith("INSERT INTO loom.stewardship_events")
    assert "target_revision" not in statements[0] and "'review'" in statements[0]


_CAPTURED = {"written": [{"memory_key": "gate_deploys_on_tuesdays", "version": 1}]}


def _capture_scenario(
    tmp_path, models_line: str, old: dict | None, listed: bool
) -> tuple[mixed_version.Scenario, list[tuple[str, str, dict]]]:
    """A scenario whose N-1 tree's `models_bulk.py` holds `models_line`, whose N-1 answers a
    capture with `old` and whose N lists the captured key when `listed`; and its calls."""
    models = tmp_path / "server" / "memory" / "api" / "models_bulk.py"
    models.parent.mkdir(parents=True)
    models.write_text(models_line)
    calls: list[tuple[str, str, dict]] = []
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}

    def call(build: str, op: str, body: dict) -> dict:
        calls.append((build, op, body))
        if op == "memory.set_from_messages":
            return dict(old or {})
        return {"entries": [{"memory_key": "gate_deploys_on_tuesdays"}] if listed else []}

    scenario.call = call  # type: ignore[method-assign]
    return scenario, calls


@pytest.mark.parametrize(
    ("old", "listed", "base_knows", "failures"),
    [
        pytest.param({**_CAPTURED, "ignored_args": ["proposed"]}, True, False, 0, id="older"),
        pytest.param(_CAPTURED, True, False, 1, id="silent"),
        pytest.param(
            {**_CAPTURED, "ignored_args": ["proposed"], "proposed": ["gate_deploys_on_tuesdays"]},
            False,
            False,
            2,
            id="held",
        ),
        pytest.param({"written": [], "ignored_args": ["proposed"]}, False, False, 1, id="nothing"),
        pytest.param(None, False, True, 0, id="base-knows-the-field"),
    ],
)
def test_a_held_capture_is_served_by_a_base_build_without_the_field(
    tmp_path, old: dict | None, listed: bool, base_knows: bool, failures: int
) -> None:
    """Fails when a base build that drops `proposed` silently, holds the capture or writes
    nothing passes the gate, or when a base build that knows the field is asked."""
    line = "    proposed: bool = False\n" if base_knows else "    proposed: list[str]\n"
    scenario, calls = _capture_scenario(tmp_path, line, old, listed)
    scenario.held_capture_across()
    assert len(scenario.failures) == failures
    if base_knows:
        assert calls == []
        return
    assert [(build, op) for build, op, _ in calls] == [
        ("N-1", "memory.set_from_messages"),
        ("N", "memory.list"),
    ]
    sent, read = calls[0][2], calls[1][2]
    assert sent["proposed"] is True and sent["session_id"] == read["session_id"] != "-"


_OFFER_IGNORED = {"ignored_args": ["expire_offered_before"]}


@pytest.mark.parametrize(
    ("old", "listed", "base_knows", "failures"),
    [
        pytest.param({**_CAPTURED, **_OFFER_IGNORED}, True, False, 0, id="older"),
        pytest.param(_CAPTURED, True, False, 1, id="silent"),
        pytest.param({"written": [], **_OFFER_IGNORED}, False, False, 1, id="nothing"),
        pytest.param({**_CAPTURED, **_OFFER_IGNORED}, False, False, 1, id="not-served"),
        pytest.param(None, False, True, 0, id="base-knows-the-field"),
    ],
)
def test_an_offer_time_is_ignored_by_a_base_build_without_the_field(
    tmp_path, old: dict | None, listed: bool, base_knows: bool, failures: int
) -> None:
    """Fails when a base build that drops `expire_offered_before` silently, writes nothing
    or leaves its facts unserved passes the gate, or when a base build that knows the field
    is asked."""
    line = "    expire_offered_before: datetime | None = None\n" if base_knows else "    x: int\n"
    scenario, calls = _capture_scenario(tmp_path, line, old, listed)
    scenario.capture_offer_across()
    assert len(scenario.failures) == failures
    if base_knows:
        assert calls == []
        return
    assert [(build, op) for build, op, _ in calls] == [
        ("N-1", "memory.set_from_messages"),
        ("N", "memory.list"),
    ]
    sent, read = calls[0][2], calls[1][2]
    assert sent["expire_offered_before"] and "proposed" not in sent
    assert sent["session_id"] == read["session_id"] != "-"


_CONFLICT = {"outcome": "conflict", "current": {"revision": 1}}
_GUARDED = (_CONFLICT, {"outcomes": [_CONFLICT]})


def _guarded_writes(
    answers: dict[str, tuple[dict[str, object], dict[str, object]]],
) -> tuple[list[str], list[tuple[str, str]]]:
    """The failures and the calls of `guarded_writes_across` when each build answers its
    guarded upsert and bulk_add with `answers[build]`."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(("N-1", "N"))  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    calls = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        calls.append((build, op))
        if "expected_revision" not in body and op == "knowledge.upsert":
            return {"outcome": "published", "revision": 1}
        upsert, bulk = answers[build]
        return upsert if op == "knowledge.upsert" else bulk

    scenario.call = call  # type: ignore[method-assign]
    scenario.guarded_writes_across()
    return scenario.failures, calls


@pytest.mark.parametrize(
    ("upsert", "bulk", "failures"),
    [
        pytest.param({"ignored_args": ["expected_revision"]}, {"written": []}, 0, id="older"),
        pytest.param(
            {"outcome": "published", "ignored_args": ["expected_revision"]},
            {"outcomes": [{"outcome": "published"}]},
            0,
            id="outcome-without-the-guard",
        ),
        pytest.param(_CONFLICT, {"outcomes": [{"outcome": "conflict"}]}, 0, id="guarded"),
        pytest.param({}, {"written": []}, 1, id="silent"),
        pytest.param(
            {"ignored_args": ["expected_revision"]},
            {"outcomes": [{"outcome": "published"}]},
            1,
            id="outcomes-without-the-guard",
        ),
        pytest.param(_CONFLICT, {"outcomes": [{"outcome": "published"}]}, 1, id="entry-stored"),
    ],
)
def test_each_build_applies_expected_revision_or_shows_it_did_not(
    upsert: dict[str, object], bulk: dict[str, object], failures: int
) -> None:
    """Fails when a base build that stores a guarded write over another revision passes
    the gate without a sign a client reads: `expected_revision` in `ignored_args` and,
    for a bulk entry, no `outcomes`."""
    failed, calls = _guarded_writes({"N-1": (upsert, bulk), "N": _GUARDED})
    assert len(failed) == failures
    assert calls == [
        ("N", "knowledge.upsert"),
        ("N-1", "knowledge.upsert"),
        ("N-1", "knowledge.bulk_add"),
        ("N", "knowledge.upsert"),
        ("N", "knowledge.upsert"),
        ("N", "knowledge.bulk_add"),
    ]


@pytest.mark.parametrize(
    "upsert",
    [
        pytest.param({"outcome": "published"}, id="outcome-without-the-guard"),
        pytest.param({"ignored_args": ["expected_revision"]}, id="older"),
    ],
)
def test_n_that_stores_a_guarded_write_fails_as_such(
    upsert: dict[str, object], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when N storing a write over a revision it was not named is reported as a
    missing `ignored_args` name, or skipped as a base build would be."""
    failed, _ = _guarded_writes({"N-1": _GUARDED, "N": (upsert, {"outcomes": [upsert]})})
    assert failed == ["N stores no write that names a revision that is not live"]
    assert "skip" not in capsys.readouterr().out


_RELATION_FIELDS = "    inverse: str | None = None\n    aliases: list[str] | None = None\n"
_VOCABULARY_FIELDS = _RELATION_FIELDS + "    usage_notes: str | None = None\n"
_ALIASES_REFUSED = (422, {"code": "VALIDATION_ERROR", "reason": "relation_fields_on_kind"})


@pytest.mark.parametrize(
    ("declared", "refused", "stored", "route", "failures"),
    [
        # A base build with the relation fields refuses aliases on another kind.
        pytest.param(_RELATION_FIELDS, _ALIASES_REFUSED, {}, "answer", 0, id="relation-fields"),
        pytest.param(_RELATION_FIELDS, (200, {}), {}, "answer", 1, id="relation-fields-stores"),
        # One with neither has no field for it: it stores the entry and names the key.
        pytest.param("", (200, {}), {"ignored_args": ["aliases"]}, "call", 0, id="neither"),
        pytest.param("", (200, {}), {"registered": True}, "call", 1, id="neither-silent"),
        pytest.param(None, (200, {}), {"ignored_args": ["aliases"]}, "call", 0, id="no-models"),
        pytest.param(_VOCABULARY_FIELDS, _ALIASES_REFUSED, {}, "", 0, id="base-declares-them"),
    ],
)
def test_an_entity_type_s_aliases_are_checked_as_the_base_build_declares_them(
    tmp_path,
    declared: str | None,
    refused: tuple[int, dict[str, object]],
    stored: dict[str, object],
    route: str,
    failures: int,
) -> None:
    """Fails when a base build that declares the relation fields stores an entity type's
    `aliases`, when one that declares none serves them without naming the key, when the
    refusal is asked of a base build that has no such field, or when anything is sent
    beside a base build that declares the vocabulary fields."""
    models = tmp_path / "server" / "identity" / "api" / "models_namespace_catalog.py"
    if declared is not None:
        models.parent.mkdir(parents=True)
        models.write_text(declared)
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    aliases: list[tuple[str, str]] = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        if "aliases" in body:
            aliases.append(("call", build))
            return stored
        if build == "N":
            return {"entries": [{"name": "depends_on", "usage_notes": "", "transitive": False}]}
        named = {"usage_notes", "code_refs", "transitive", "names"} & set(body)
        return {"ignored_args": sorted(named)}

    def answer(build: str, _op: str, body: dict[str, object]) -> tuple[int, dict[str, object]]:
        if build == "N":
            return _ROLLOUT
        assert "aliases" in body
        aliases.append(("answer", build))
        return refused

    scenario.call = call  # type: ignore[method-assign]
    scenario.answer = answer  # type: ignore[method-assign]
    scenario.vocabulary_fields_across()
    assert len(scenario.failures) == failures, scenario.failures
    assert aliases == ([(route, "N-1")] if route else [])


_CARD_TABLE = "284_knowledge_source_cards.sql"
_ARCHIVE_NAMED = {"ignored_args": ["archived_on", "preferred_sources"]}
_NOTHING_TO_CHANGE = (422, {"code": "BAD_CONFIG"})


@pytest.mark.parametrize(
    ("carried", "wrote", "refused", "route", "failures"),
    [
        # A base build with the card table stores the description and names the rest.
        pytest.param((_CARD_TABLE,), _ARCHIVE_NAMED, (200, {}), "call", 0, id="card-table"),
        pytest.param((_CARD_TABLE,), {}, (200, {}), "call", 1, id="card-table-silent"),
        # One without it knows no card field, so the write names nothing to change.
        pytest.param((), {}, _NOTHING_TO_CHANGE, "answer", 0, id="no-card-table"),
        pytest.param((), {}, (200, {}), "answer", 1, id="no-card-table-serves"),
        pytest.param(
            (), {}, (422, {"code": "VALIDATION_ERROR"}), "answer", 1, id="no-card-table-other"
        ),
        pytest.param(
            (_CARD_TABLE, "304_source_lifecycle.sql"), {}, (200, {}), "", 0, id="base-at-lifecycle"
        ),
    ],
)
def test_a_card_write_is_checked_as_the_base_build_holds_the_card_table(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    carried: tuple[str, ...],
    wrote: dict[str, object],
    refused: tuple[int, dict[str, object]],
    route: str,
    failures: int,
) -> None:
    """Fails when a base build with the card table stores a card write without naming
    the archive fields, when one without the table is asked for `ignored_args`, which
    its refusal does not carry, or answers the write with anything but 422 `BAD_CONFIG`,
    or when anything is sent beside a base build that carries the lifecycle migration."""
    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    for name in carried:
        (migrations / name).write_text("SELECT 1;\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures, scenario.ch_port = "org", [], 1
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    cards: list[tuple[str, dict[str, object]]] = []
    inserted: list[str] = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        if op == "knowledge.source.update":
            assert build == "N-1"
            cards.append(("call", body))
            return wrote
        return {"ignored_args": ["lifecycle"]} if build == "N-1" else {"archived_on": None}

    def answer(build: str, op: str, body: dict[str, object]) -> tuple[int, dict[str, object]]:
        if build == "N":
            assert op == "namespace.register"
            return _ROLLOUT
        assert op == "knowledge.source.update"
        cards.append(("answer", body))
        return refused

    scenario.call = call  # type: ignore[method-assign]
    scenario.answer = answer  # type: ignore[method-assign]
    monkeypatch.setattr(mixed_version, "sql", lambda _port, query: inserted.append(query) or "")
    scenario.lifecycle_across()
    assert len(scenario.failures) == failures, scenario.failures
    assert [how for how, _ in cards] == ([route] if route else [])
    for _, card in cards:
        # The write names card fields alone: the source row is stored before it.
        assert set(card) == {
            "org",
            "namespace",
            "name",
            "description",
            "archived_on",
            "preferred_sources",
        }
        assert len(inserted) == 1 and card["name"] in inserted[0]
    if not route:
        assert inserted == []


_CLAIM = "knowledge.source.worker.claim"
_ASSIGN = "knowledge.source.worker_assign"


@pytest.mark.parametrize("case", ["qualification_across", "put_dates_across"])
@pytest.mark.parametrize(
    ("claimed", "failures", "skipped", "turn"),
    [
        # A base build with no claim op serves no worker turn.
        pytest.param(404, 0, "N-1 serves no worker turn", [], id="no-claim-op"),
        # A claim it refuses another way is a failure, not a build without the op.
        pytest.param(403, 1, "", [], id="claim-refused"),
        pytest.param(
            {"server_features": ["contract_v2", "put_dates"]}, 0, "N-1 lists", [], id="base-knows"
        ),
        # One that serves the claim and lists neither word is checked: the turn starts
        # with N's assignment, which this stub refuses.
        pytest.param({"server_features": []}, 1, "", [("N", _ASSIGN)], id="base-lists-neither"),
    ],
)
def test_a_worker_turn_is_not_checked_beside_a_base_build_that_serves_none(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    case: str,
    claimed: int | dict[str, object],
    failures: int,
    skipped: str,
    turn: list[tuple[str, str]],
) -> None:
    """Fails when a base build with no claim op fails the case, when N is asked to assign
    a source beside it, when a claim the base build refuses with another status is read
    as a build without the op, or when a base build that serves the claim and lists
    neither word is skipped."""
    monkeypatch.setattr(mixed_version, "mint", lambda *_a, **_kw: "token")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(("N-1", "N"))  # type: ignore[assignment]
    scenario.org, scenario.failures, scenario.ch_port = "org", [], 1
    asked: list[tuple[str, str]] = []

    def call(build: str, op: str, body: dict[str, object], _token: str) -> dict[str, object]:
        asked.append((build, op))
        if op == "knowledge.source.remove":
            raise AssertionError(f'head {op}: 404 {{"detail":{{"code":"NOT_FOUND"}}}}')
        if (build, op) == ("N", _ASSIGN):
            raise AssertionError(f'head {op}: 503 {{"detail":{{"code":"OVERLOADED"}}}}')
        assert (build, op) == ("N-1", _CLAIM)
        # A digest no source holds, so the base build's answer is `none`.
        assert body["profile_digests"] == ["0" * 64] and body["readers"] == ["pages"]
        if isinstance(claimed, int):
            raise AssertionError(f'base {op}: {claimed} {{"detail":"refused"}}')
        return claimed

    scenario.call = call  # type: ignore[method-assign]
    getattr(scenario, case)()
    assert len(scenario.failures) == failures, scenario.failures
    # N is asked for the turn's calls alone, then for the source's removal, which finds none.
    assert asked == [("N-1", _CLAIM), *turn, ("N", "knowledge.source.remove")]
    out = capsys.readouterr().out
    assert (skipped in out) if skipped else ("skip" not in out)


_SEARCH_WITH_PHRASE = "    phrase: str | None = None\n"
_SEARCH_WITH_FILTERS = "    contains: LiteralText = None\n"
_FILTERS_SKIP = {
    "coverage": {"legs": [{"leg": "memory", "state": "skipped", "reason": "filtered_out"}]}
}
_FILTERS_IGNORED = {"ignored_args": ["contains", "match", "uri_prefix"]}
_PHRASE_OFFERED = {"ignored_args": ["phrase"], "did_you_mean": {"phrase": "contains"}}
_PHRASE_IGNORED = {"ignored_args": ["phrase"]}


@pytest.mark.parametrize(
    ("declared", "filters_answer", "phrase_answer", "failures"),
    [
        # A base build with `phrase` and no literal filter reads it.
        pytest.param(_SEARCH_WITH_PHRASE, _FILTERS_IGNORED, {}, 0, id="reads-phrase"),
        pytest.param(_SEARCH_WITH_PHRASE, _FILTERS_IGNORED, _PHRASE_IGNORED, 1, id="drops-phrase"),
        # One with neither has no field for it, and names the key.
        pytest.param("", _FILTERS_IGNORED, _PHRASE_IGNORED, 0, id="no-phrase-field"),
        pytest.param("", _FILTERS_IGNORED, {}, 1, id="no-phrase-field-silent"),
        pytest.param(
            _SEARCH_WITH_FILTERS, _FILTERS_SKIP, _PHRASE_OFFERED, 0, id="base-knows-the-filters"
        ),
    ],
)
def test_phrase_is_checked_as_the_base_build_declares_it(
    tmp_path,
    declared: str,
    filters_answer: dict[str, object],
    phrase_answer: dict[str, object],
    failures: int,
) -> None:
    """Fails when a base build that declares `phrase` does not read it, or when one that
    declares neither `phrase` nor the literal filters serves it without naming it."""
    models = tmp_path / "server" / "memory" / "api" / "models_loom_search.py"
    models.parent.mkdir(parents=True)
    models.write_text(declared)
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        assert op == "search.query"
        if "phrase" in body:
            return _PHRASE_OFFERED if build == "N" else phrase_answer
        return _FILTERS_SKIP if build == "N" else filters_answer

    async def not_applied() -> bool:
        return True

    scenario.call = call  # type: ignore[method-assign]
    scenario.literal_filter_not_applied = not_applied  # type: ignore[method-assign]
    scenario.literal_filters_across()
    assert len(scenario.failures) == failures, scenario.failures


_ADD_WITH_OUTCOME = "    outcome: Outcome | None = None\n"
_WHOLE = (True, True, True)


@pytest.mark.parametrize(
    ("declared", "unstored", "published", "failures"),
    [
        # A base build that answers `outcome` writes a whole publication, as N does.
        pytest.param(_ADD_WITH_OUTCOME, None, _WHOLE, 0, id="answers-outcome"),
        pytest.param(_ADD_WITH_OUTCOME, None, (True, False, True), 2, id="answers-outcome-torn"),
        # One that does not gives the helper no revision: its part is refused, on N alone.
        pytest.param("", ("unknown", True), _WHOLE, 0, id="no-outcome"),
        pytest.param(None, ("unknown", True), _WHOLE, 0, id="no-models"),
        pytest.param("", ("stored", True), _WHOLE, 1, id="no-outcome-part-taken"),
        pytest.param("", ("unknown", False), _WHOLE, 1, id="no-outcome-set-read"),
        pytest.param("", ("unknown", True), (False, True, True), 1, id="no-outcome-n-torn"),
    ],
)
def test_a_publication_is_checked_as_the_base_build_answers_a_document_write(
    tmp_path,
    declared: str | None,
    unstored: tuple[str, bool] | None,
    published: tuple[bool, bool, bool],
    failures: int,
) -> None:
    """Fails when a base build that answers `outcome` leaves a set torn, or when the
    helper takes a part from one that answers none, or N reads that set."""
    if declared is not None:
        models = tmp_path / "server" / "knowledge" / "api" / "models_knowledge.py"
        models.parent.mkdir(parents=True)
        models.write_text(declared)
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.failures = []
    asked: list[tuple[str, ...]] = []

    async def published_across(writer: str, reader: str) -> tuple[bool, bool, bool]:
        asked.append((writer, reader))
        return published

    async def unstored_across() -> tuple[str, bool]:
        asked.append(("unstored",))
        assert unstored is not None
        return unstored

    scenario.published_across = published_across  # type: ignore[method-assign]
    scenario.unstored_across = unstored_across  # type: ignore[method-assign]
    scenario.publication_across()
    assert len(scenario.failures) == failures, scenario.failures
    first = ("unstored",) if unstored else ("N-1", "N")
    assert asked == [first, ("N", "N-1")]


@pytest.mark.parametrize(
    ("refused", "marker", "expected"),
    [
        pytest.param("unknown", None, ("unknown", True), id="refused-and-absent"),
        pytest.param("conflict", None, ("conflict", True), id="refused-otherwise"),
        pytest.param("", None, ("stored", True), id="part-taken"),
        pytest.param("unknown", object(), ("unknown", False), id="set-read"),
    ],
)
def test_a_part_the_base_build_answers_is_read_by_the_outcome_the_helper_names(
    monkeypatch: pytest.MonkeyPatch, refused: str, marker: object, expected: tuple[str, bool]
) -> None:
    """Fails when the gate reads a part the helper took as refused, or a refusal as any
    other than the one the helper names, or a set N reads as absent."""
    monkeypatch.syspath_prepend(str(mixed_version.ROOT / "sdk" / "python"))
    import loom

    urls = {"N-1": "http://base", "N": "http://head"}
    sent: list[tuple[str, str, str]] = []

    class Publication:
        def __init__(self, url: str, publication_id: str) -> None:
            self.url, self.id = url, publication_id

        async def add(self, uri: str, text: str) -> None:
            sent.append((self.url, self.id, uri))
            assert self.url == urls["N-1"] and text
            if refused:
                raise loom.PublicationError(uri, refused)

        async def read(self) -> object:
            sent.append((self.url, self.id, "read"))
            assert self.url == urls["N"]
            return marker

    class Agent:
        def __init__(self, *, base_url: str, api_key: str, **ident: str) -> None:
            assert (api_key, ident) == ("token", {"org": "org", "namespace": "mixed"})
            self.url = base_url

        async def __aenter__(self) -> Agent:
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

        def publication(self, publication_id: str) -> Publication:
            return Publication(self.url, publication_id)

    monkeypatch.setattr(loom, "Agent", Agent)
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {label: SimpleNamespace(url=url) for label, url in urls.items()}  # type: ignore[misc]
    scenario.ident, scenario.token = {"org": "org", "namespace": "mixed"}, "token"
    assert mixed_version.asyncio.run(scenario.unstored_across()) == expected
    assert sent == [
        ("http://base", "gate-n-1", "gate://gate-n-1/a"),
        ("http://head", "gate-n-1", "read"),
    ]
