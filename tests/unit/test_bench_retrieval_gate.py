"""`bench/retrieval_gate.py` on reports built here: the verdict per query class, the size
a class needs for one, and the pairs it refuses as not one measurement or not one arm."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from bench.retrieval_gate import by_class, gate, main

INSTRUMENT = {"embedding_model": "acme-embed", "embedding_dim": 8, "fixture": "f1"}


def _report(
    scores: dict[str, float],
    *,
    kind: str | None = "prose",
    params: dict[str, Any] | None = None,
    instrument: dict[str, Any] | None = None,
) -> dict[str, Any]:
    rows = []
    for q, score in scores.items():
        row: dict[str, Any] = {"id": q, "cluster": q, "metrics": {"ndcg@10": score}}
        if kind is not None:
            row["kind"] = kind
        rows.append(row)
    return {
        "instrument": instrument if instrument is not None else dict(INSTRUMENT),
        "params": params if params is not None else {"rerank": "off"},
        "queries": rows,
    }


def _scores(n: int, value: float, prefix: str = "q") -> dict[str, float]:
    return {f"{prefix}{i}": value for i in range(n)}


def _arm(**params: Any) -> dict[str, Any]:
    return {"rerank": "off", **params}


def test_equal_arms_of_300_queries_pass() -> None:
    (verdict,) = gate(
        _report(_scores(300, 0.5)),
        _report(_scores(300, 0.5), params=_arm(rerank="on")),
        arm_field="rerank",
    )
    assert (verdict.kind, verdict.n, verdict.verdict, verdict.lb_pp) == ("prose", 300, "pass", 0.0)
    assert (verdict.baseline, verdict.treatment, verdict.delta_pp) == (0.5, 0.5, 0.0)


def test_a_treatment_ten_points_lower_fails() -> None:
    (verdict,) = gate(
        _report(_scores(300, 0.5)),
        _report(_scores(300, 0.4), params=_arm(rerank="on")),
        arm_field="rerank",
    )
    assert verdict.verdict == "fail"
    assert verdict.ub_pp is not None and verdict.ub_pp < -3


def test_a_class_below_300_queries_is_unresolved_whatever_its_interval() -> None:
    (verdict,) = gate(
        _report(_scores(299, 0.5)),
        _report(_scores(299, 0.5), params=_arm(rerank="on")),
        arm_field="rerank",
    )
    assert verdict.verdict == "unresolved"
    assert "299" in verdict.reason and "300" in verdict.reason


def test_a_query_the_treatment_did_not_score_withholds_the_class() -> None:
    treated = _scores(300, 0.5)
    del treated["q7"]
    (verdict,) = gate(
        _report(_scores(300, 0.5)), _report(treated, params=_arm(rerank="on")), arm_field="rerank"
    )
    assert (verdict.verdict, verdict.baseline, verdict.lb_pp) == ("withheld", None, None)
    assert "unfinished" in verdict.reason
    assert verdict.line().startswith("prose n=300 withheld: ")


def _two_classes(code_treatment: float) -> tuple[dict[str, Any], dict[str, Any]]:
    base, treat = _report(_scores(300, 0.5)), _report(_scores(300, 0.5), params=_arm(rerank="on"))
    base["queries"] += _report(_scores(300, 0.6, "c"), kind="code")["queries"]
    treat["queries"] += _report(_scores(300, code_treatment, "c"), kind="code")["queries"]
    return base, treat


@pytest.mark.parametrize(("code_treatment", "code"), [(0.6, 0), (0.4, 1)])
def test_a_default_change_is_allowed_only_when_every_class_passes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], code_treatment: float, code: int
) -> None:
    base, treat = _two_classes(code_treatment)
    paths = [tmp_path / "base.json", tmp_path / "treat.json"]
    for path, report in zip(paths, (base, treat), strict=True):
        path.write_text(json.dumps(report))
    out = tmp_path / "verdict.json"
    assert main([*map(str, paths), "--arm-field", "rerank", "--json", str(out)]) == code
    printed = capsys.readouterr().out.splitlines()
    assert printed[0] == "arm: field rerank, ndcg@10 at a -3-point margin"
    assert [line.split()[0] for line in printed[1:3]] == ["code", "prose"]
    assert printed[-1] == f"default change: {'allowed' if code == 0 else 'not allowed'}"
    record = json.loads(out.read_text())
    assert record["allowed"] is (code == 0)
    assert [c["verdict"] for c in record["classes"]] == ["pass" if code == 0 else "fail", "pass"]


def test_an_arm_field_pair_differs_in_that_field_alone() -> None:
    base = _report(_scores(3, 0.5), params={"rerank": "off", "search_mode": "hybrid"})
    other = _report(_scores(3, 0.5), params={"rerank": "on", "search_mode": "lexical"})
    with pytest.raises(SystemExit, match="search_mode"):
        gate(base, other, arm_field="rerank")
    same = _report(_scores(3, 0.5), params={"rerank": "off", "search_mode": "hybrid"})
    with pytest.raises(SystemExit, match="do not differ in rerank"):
        gate(base, same, arm_field="rerank")
    moved = _report(_scores(3, 0.5), instrument={**INSTRUMENT, "embedding_dim": 16})
    with pytest.raises(SystemExit, match="not one measurement: they differ on embedding_dim"):
        gate(_report(_scores(3, 0.5)), moved, arm_field="rerank")


def test_a_setting_pair_runs_under_equal_params() -> None:
    (verdict,) = gate(_report(_scores(300, 0.5)), _report(_scores(300, 0.5)), arm_field=None)
    assert verdict.verdict == "pass"
    with pytest.raises(SystemExit, match="literal"):
        gate(
            _report(_scores(3, 0.5)),
            _report(_scores(3, 0.5), params=_arm(literal="auto")),
            arm_field=None,
        )


@pytest.mark.parametrize(
    "flags", [[], ["--arm-field", "rerank", "--arm-setting", "search_fusion_weights"]]
)
def test_exactly_one_arm_flag_is_taken(tmp_path: Path, flags: list[str]) -> None:
    with pytest.raises(SystemExit) as refused:
        main([str(tmp_path / "a.json"), str(tmp_path / "b.json"), *flags])
    assert refused.value.code == 2


def test_a_row_without_a_kind_takes_the_dataset_else_all() -> None:
    beir = _report(_scores(2, 0.5), kind=None, instrument={**INSTRUMENT, "dataset": "scifact"})
    assert list(by_class(beir)) == ["scifact"]
    assert list(by_class(_report(_scores(2, 0.5), kind=None))) == ["all"]
