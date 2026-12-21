"""`loom sources catalog` over a scripted server: the cards it prints and the lists it
sends; an admin's spend and budget lines and a failing probe's line; with --lint the
findings, a refusing one exiting 1 and lint the server ignored said once; every page read
on, a continued card printed once, and --json one array; the server that lacks the op; and
the wire names it reads, held to the generated ops."""

from __future__ import annotations

import json
import typing
from pathlib import Path
from typing import Any

import pytest
from loom import cli, cli_catalog, ops

from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.docs_cli import ScriptedServer, Wire, wiring

OP = "knowledge.catalog"
# The card parts every request asks for, with no items; with --lint, the findings too.
PRINTED = ["items", "mode", "probe", "rate", "cost_30d"]
PARTS = {"fields": PRINTED, "include_items": False}
LINTED = {"fields": [*PRINTED, "card_lint"], "include_items": False, "lint": True}
REFUSE = {
    "rule": "agent_phrase",
    "action": "refuse",
    "field": "description",
    "detail": "you should call",
}
ADVISE = {
    "rule": "missing_date_meaning",
    "action": "advise",
    "field": "description",
    "detail": "date",
}


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Wire:
    return wiring(monkeypatch, tmp_path)


def _card(name: str, **over: Any) -> dict[str, Any]:
    rung = {"name": "rolling", "days": 28}
    return {
        "type": "source",
        "name": name,
        "namespace": "eng",
        "kind": "web",
        "engine": "native",
        "owner": "namespace",
        "state": "current",
        "documents": 12,
        "description": "The team's runbooks. Each page names its owner.",
        "mode": {"computed": rung, "capability_ceiling": rung, "terms_ceiling": rung},
        **over,
    }


def _catalog(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    code = cli.main(["sources", "catalog", "--namespace", "eng", "--org", "acme", *args])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _sent(server: ScriptedServer) -> list[dict[str, Any]]:
    keys = {"sources", "kinds", "lint", "cursor", "fields", "include_items"}
    return [{k: v for k, v in body.items() if k in keys} for body in server.sent(OP)]


def test_each_card_prints_on_its_lines_and_the_filters_are_sent_as_lists(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    cards = [
        _card("runbooks"),
        _card("tickets", mode=None, documents=None, description=None, state="behind"),
    ]
    repo_set = _card("acme/api", type="repository_set", kind="git", description="")
    pushed = {
        "namespace": "eng",
        "tag": "release",
        "documents": 3,
        "newest_at": "2026-12-01T09:30:00Z",
    }
    answer = {"sources": cards, "repository_sets": [repo_set], "pushed_sets": [pushed]}
    server = wired(ScriptedServer(knowledge_catalog=[answer, {"sources": []}]))
    code, out, err = _catalog(
        capsys, "--source", "runbooks", "--source", "tickets", "--kind", "web"
    )
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "eng/runbooks  web source  mode rolling(28)  current  12 documents",
        "  The team's runbooks.",
        "eng/tickets  web source  mode -  behind  - documents",
        "eng/acme/api  git repository_set  mode rolling(28)  current  12 documents",
        "eng  pushed set release  3 documents, newest 2026-12-01 09:30 UTC",
    ]
    assert _catalog(capsys)[:2] == (0, "No cards.\n")
    assert _sent(server) == [
        {**PARTS, "sources": ["runbooks", "tickets"], "kinds": ["web"]},
        PARTS,
    ]


def test_lint_prints_each_finding_and_a_refusing_one_exits_1(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    refused = _card("runbooks", description=None, card_lint=[REFUSE, ADVISE])
    advised = _card("tickets", card_lint=[ADVISE])
    server = wired(
        ScriptedServer(knowledge_catalog=[{"sources": [refused, advised]}, {"sources": [advised]}])
    )
    code, out, _ = _catalog(capsys, "--lint")
    assert code == 1
    assert out.splitlines() == [
        "eng/runbooks  web source  mode rolling(28)  current  12 documents",
        "  (description withheld: a refusing lint finding)",
        "  refuse agent_phrase           description: you should call",
        "  advise missing_date_meaning   description: date",
        "eng/tickets  web source  mode rolling(28)  current  12 documents",
        "  The team's runbooks.",
        "  advise missing_date_meaning   description: date",
        "2 cards; 1 refusing and 2 advising findings",
    ]
    code, out, _ = _catalog(capsys, "--lint")
    assert code == 0 and out.splitlines()[-1] == "1 cards; 0 refusing and 1 advising findings"
    assert _sent(server) == [LINTED, LINTED]


def test_without_lint_findings_are_not_printed_and_do_not_set_the_exit_code(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    card = _card("runbooks", description=None, card_lint=[REFUSE])
    wired(ScriptedServer(knowledge_catalog=[{"sources": [card]}]))
    code, out, _ = _catalog(capsys)
    assert code == 0
    assert out.splitlines() == [
        "eng/runbooks  web source  mode rolling(28)  current  12 documents",
        "  (description withheld: a refusing lint finding)",
    ]


def test_lint_the_server_ignored_is_said_once_and_exits_1(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    answer = {"sources": [_card("runbooks")], "ignored_args": ["lint", "zz_field"]}
    wired(ScriptedServer(knowledge_catalog=[answer]))
    code, out, err = _catalog(capsys, "--lint")
    assert code == 1
    assert out.splitlines()[-1] == "1 cards; 0 refusing and 0 advising findings"
    assert err == "not applied by the server: zz_field\n" + cli_catalog.LINT_NOT_SHOWN + "\n"


def test_every_page_is_read_a_continued_card_prints_once_and_json_is_one_array(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    following = {"op": OP, "arguments": {"cursor": "c2"}}
    first = {"sources": [_card("runbooks")], "next": following}
    second = {"sources": [_card("runbooks", continued=True), _card("tickets")], **NOTED}
    server = wired(ScriptedServer(knowledge_catalog=[first, second, first, second]))
    code, out, err = _catalog(capsys, "--kind", "web")
    assert (code, err) == (0, NOTES)
    assert [line for line in out.splitlines() if line.startswith("eng/")] == [
        "eng/runbooks  web source  mode rolling(28)  current  12 documents",
        "eng/tickets  web source  mode rolling(28)  current  12 documents",
    ]
    code, out, _ = _catalog(capsys, "--kind", "web", "--json")
    assert code == 0 and json.loads(out) == [first, second]
    kinds = {**PARTS, "kinds": ["web"]}
    assert _sent(server) == [kinds, {**kinds, "cursor": "c2"}] * 2


def test_a_catalogue_longer_than_one_run_reads_says_how_to_narrow_it(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_catalog, "MAX_PAGES", 2)
    page = {"sources": [], "next": {"op": OP, "arguments": {"cursor": "more"}}}
    server = wired(ScriptedServer(knowledge_catalog=[page] * 3))
    code, _, err = _catalog(capsys)
    assert code == 0 and err == cli_catalog._CAPPED + "\n"
    assert len(server.sent(OP)) == 2


def test_a_refusal_or_a_server_without_the_op_exits_1_saying_so(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    detail = {"code": "AUTH_INSUFFICIENT", "message": "needs a reader of eng"}
    wired(ScriptedServer(knowledge_catalog=[(403, {"detail": detail})]))
    assert _catalog(capsys) == (
        1,
        "",
        "loom sources catalog: AUTH_INSUFFICIENT: needs a reader of eng\n",
    )
    code, out, err = _catalog(capsys)
    assert (code, out) == (1, "")
    assert err == (
        "loom sources catalog: this server does not support knowledge.catalog; nothing was read\n"
    )


COST = {"embedding_usd": 0.42, "extraction_usd": 0.1, "includes_mirrors": True, "window_days": 30}
RATE = {
    "state": "paused",
    "declared_rps": 2.0,
    "learned_rps": 0.5,
    "rate_rps": 0.5,
    "paused_until": "2026-12-01T09:30:00Z",
    "rate_limited_24h": 3,
}


def _probe(*outcomes: str) -> dict[str, Any]:
    examples = [{"example": i, "outcome": o, "reason": ""} for i, o in enumerate(outcomes)]
    failing = "no_hit" in outcomes
    return {"ran_at": "2026-12-01T09:30:00Z", "failing": failing, "examples": examples}


# Fails when an admin's card leaves out its spend or budget, a mirrored source's spend
# that leaves mirror rows out does not say so, or a viewer's card prints either line.
def test_an_admin_card_prints_its_spend_and_budget_and_a_viewer_card_neither() -> None:
    admin = _card("runbooks", cost_30d=COST, rate=RATE)
    assert cli_catalog.card_lines(admin, lint=False)[2:] == [
        "  cost 30d: $0.42 embedding, $0.10 extraction",
        "  rate: paused until 2026-12-01T09:30:00Z, 3 rate limits in 24 h, 0.5 req/s",
    ]
    mirrored = {**COST, "includes_mirrors": False, "embedding_usd": 0.0034}
    calm = {**RATE, "state": "ok", "paused_until": "", "rate_limited_24h": 0, "learned_rps": None}
    assert cli_catalog.card_lines(_card("chat", cost_30d=mirrored, rate=calm), lint=False)[2:] == [
        "  cost 30d: $0.0034 embedding, $0.10 extraction (mirrored spend left out)",
        "  rate: ok, 2 req/s",
    ]
    assert cli_catalog.card_lines(_card("runbooks", cost_30d=None, rate=None), lint=False) == [
        "eng/runbooks  web source  mode rolling(28)  current  12 documents",
        "  The team's runbooks.",
    ]


# Fails when a failing probe or a missing field prints no line, or a passing probe prints
# one.
def test_a_failing_probe_prints_its_counts_and_missing_fields_and_a_passing_one_nothing() -> None:
    failing = _card(
        "tracker", probe=_probe("ok", "no_hit", "no_hit", "ok", "unknown"), missing_fields=["label"]
    )
    assert cli_catalog.card_lines(failing, lint=False)[2:] == [
        "  probe: 2 of 5 examples found nothing; missing fields: label",
    ]
    fields_only = _card("tracker", probe=_probe("ok"), missing_fields=["label", "state"])
    assert cli_catalog.card_lines(fields_only, lint=False)[2:] == [
        "  probe: missing fields: label, state",
    ]
    passing = _card("tracker", probe=_probe("ok", "unknown"), missing_fields=[])
    assert cli_catalog.card_lines(passing, lint=False)[2:] == []


def test_a_long_first_sentence_is_cut_and_a_line_break_shown_escaped() -> None:
    long = "x" * 200 + ". The rest."
    lines = cli_catalog.card_lines(_card("a\nb", description=long), lint=False)
    assert lines[0].startswith("eng/a\\nb  web source")
    assert lines[1] == "  " + "x" * (cli_catalog.DESCRIPTION_SHOWN - 1) + "…"


def _keys(name: str) -> set[str]:
    return set(typing.get_type_hints(getattr(ops, name)))


def test_field_names_match_the_generated_ops() -> None:
    spec = ops.OPS[OP]
    assert {"sources", "kinds", "lint", "cursor", "fields", "include_items"} <= _keys(spec.body)
    (part,) = typing.get_args(typing.get_type_hints(getattr(ops, spec.body))["fields"])
    assert {*cli_catalog.PRINTED_PARTS, "card_lint"} <= set(typing.get_args(part))
    assert {"sources", "repository_sets", "pushed_sets", "next", "ignored_args"} <= _keys(
        spec.output
    )
    card = {"namespace", "name", "kind", "type", "state", "documents", "description", "mode"}
    assert card | {"card_lint", "continued", "cost_30d", "rate", "probe"} <= _keys("CatalogCard")
    assert {"embedding_usd", "extraction_usd", "includes_mirrors", "window_days"} <= _keys(
        "CostView"
    )
    assert {"state", "paused_until", "rate_limited_24h", "learned_rps", "declared_rps"} <= _keys(
        "KnowledgeSourceRate"
    )
    assert {"failing", "examples"} <= _keys("ProbeView")
    assert "computed" in _keys("ModeView")
    assert {"name", "days", "ttl_s"} <= _keys("RungView")
    assert {"rule", "action", "field", "detail"} <= _keys("CardLintFinding")
    assert {"namespace", "tag", "documents", "newest_at"} <= _keys("PushedSet")
    assert "arguments" in _keys("NextCall")
