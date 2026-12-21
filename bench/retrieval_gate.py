"""The paired verdict on a document-search ranking change: two reports of one
measurement, a baseline and a treatment arm, judged per query class on nDCG@10.

It reads two reports in the shape `bench/knowledge_retrieval.py --out` and
`bench/beir_knowledge.py --out` write: `instrument`, `params` and `queries` rows with
`id`, `metrics` and, when present, `kind` and `cluster`. A row's class is its `kind`,
else the report's dataset (`instrument["dataset"]`), else `all`. The two reports must be
one measurement (the same `instrument`) and differ in the arm alone: a request knob
both carry in `params` (`--arm-field`), or a runtime setting changed between the two
runs, under equal `params` (`--arm-setting`).

Per class the treatment is judged non-inferior by the paired bootstrap of each query's
nDCG@10 over the report's clusters (`bench._gate.paired_score_gate`): `pass` when the
95% lower bound of treatment minus baseline is above -3 points, `fail` when the upper
bound is below it, `unresolved` in between, and `withheld` when a query of the baseline
has no treatment row. A class of fewer than 300 queries, which the margin needs, is
always `unresolved`: the fixture of `knowledge_retrieval.py` is a smoke test, never
evidence. The exit code is 0 only when every class passes, 1 otherwise, 2 on a usage
error. It prints ids and figures only, no query text.

    PYTHONPATH=$PWD .venv/bin/python bench/retrieval_gate.py base.json treat.json \\
        --arm-field rerank
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Final

from bench._gate import Verdict, WithheldResult, paired_score_gate

# The nDCG@10 non-inferiority margin of a ranking change, in percentage points.
MARGIN_PP: Final = -3.0
# The queries per class the margin needs: their interval's half-width is about 2.3 points.
MIN_QUERIES: Final = 300
METRIC: Final = "ndcg@10"


@dataclass(frozen=True, slots=True)
class ClassVerdict:
    """One query class's verdict, with each arm's mean and the paired interval in
    points; the figures are None for a withheld class."""

    kind: str
    n: int
    verdict: Verdict
    reason: str
    baseline: float | None
    treatment: float | None
    delta_pp: float | None
    lb_pp: float | None
    ub_pp: float | None

    def line(self) -> str:
        """`<kind> n=<n> baseline <mean> treatment <mean> Δ <delta> pp [<lb>, <ub>]
        <verdict>: <reason>`, the figures left out of a withheld class."""
        figures = ""
        if self.baseline is not None and self.treatment is not None:
            figures = (
                f" baseline {self.baseline:.3f} treatment {self.treatment:.3f}"
                f" Δ {self.delta_pp:+.2f} pp [{self.lb_pp:+.2f}, {self.ub_pp:+.2f}]"
            )
        return f"{self.kind} n={self.n}{figures} {self.verdict}: {self.reason}"


def check_pair(
    baseline: Mapping[str, Any], treatment: Mapping[str, Any], *, arm_field: str | None
) -> None:
    """Refuse (SystemExit naming the field) two reports that are not one measurement or
    differ in more than their arm: under `arm_field`, `params` that differ on another
    key or agree on it; without one, `params` that differ at all."""
    one, other = baseline.get("instrument", {}), treatment.get("instrument", {})
    differ = sorted(k for k in {*one, *other} if one.get(k) != other.get(k))
    if differ:
        raise SystemExit(f"not one measurement: they differ on {', '.join(differ)}")
    one, other = baseline.get("params", {}), treatment.get("params", {})
    differ = sorted(k for k in {*one, *other} if k != arm_field and one.get(k) != other.get(k))
    if differ:
        raise SystemExit(f"the arms differ in more than their arm: on {', '.join(differ)}")
    if arm_field is not None and one.get(arm_field) == other.get(arm_field):
        raise SystemExit(f"the arms do not differ in {arm_field}")


def by_class(report: Mapping[str, Any]) -> dict[str, dict[str, Mapping[str, Any]]]:
    """The report's query rows by class, then by id."""
    fallback = str(report.get("instrument", {}).get("dataset") or "all")
    out: dict[str, dict[str, Mapping[str, Any]]] = {}
    for row in report.get("queries", []):
        out.setdefault(str(row.get("kind") or fallback), {})[str(row["id"])] = row
    return out


def gate(
    baseline: Mapping[str, Any],
    treatment: Mapping[str, Any],
    *,
    arm_field: str | None,
    metric: str = METRIC,
    margin_pp: float = MARGIN_PP,
    min_queries: int = MIN_QUERIES,
    seed: int = 7,
) -> list[ClassVerdict]:
    """Each class's verdict, in class order, after `check_pair`."""
    check_pair(baseline, treatment, arm_field=arm_field)
    base, treat = by_class(baseline), by_class(treatment)
    if set(base) != set(treat):
        raise SystemExit(f"the reports hold other classes: {sorted(base)} and {sorted(treat)}")
    out = []
    for kind in sorted(base):
        rows, other = base[kind], treat[kind]
        a = {q: [float(row["metrics"][metric])] for q, row in rows.items()}
        # A baseline query the treatment has no row for is unfinished: the pair is withheld.
        b = {q: [float(other[q]["metrics"][metric])] for q in rows if q in other}
        clusters = {q: str(row.get("cluster", q)) for q, row in rows.items()}
        result = paired_score_gate(
            a, b, clusters=clusters, min_delta_pp=margin_pp, seed=seed, expected=list(a)
        )
        if isinstance(result, WithheldResult):
            out.append(ClassVerdict(kind, len(a), "withheld", result.reason, *(None,) * 5))
            continue
        verdict, reason = result.verdict, result.reason
        if result.n < min_queries:
            verdict = "unresolved"
            reason = (
                f"{result.n} queries, below the {min_queries} the {margin_pp:g}-point margin needs"
            )
        out.append(
            ClassVerdict(
                kind,
                result.n,
                verdict,
                reason,
                result.accuracy_a,
                result.accuracy_b,
                result.delta_pp,
                result.lb_pp,
                result.ub_pp,
            )
        )
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    ap.add_argument("baseline", type=Path, help="the baseline arm's report")
    ap.add_argument("treatment", type=Path, help="the treatment arm's report")
    arm = ap.add_mutually_exclusive_group(required=True)
    arm.add_argument("--arm-field", help="the request knob the arms differ in (`params`)")
    arm.add_argument("--arm-setting", help="the runtime setting changed between the two runs")
    ap.add_argument("--metric", default=METRIC, help=f"the per-query metric (default {METRIC})")
    ap.add_argument(
        "--margin-pp",
        type=float,
        default=MARGIN_PP,
        help=f"the non-inferiority margin in points (default {MARGIN_PP:g})",
    )
    ap.add_argument(
        "--min-queries",
        type=int,
        default=MIN_QUERIES,
        help=f"the queries a class needs for a verdict (default {MIN_QUERIES})",
    )
    ap.add_argument("--json", type=Path, help="write the verdicts here as JSON")
    args = ap.parse_args(argv)
    reports = [json.loads(p.read_text()) for p in (args.baseline, args.treatment)]
    verdicts = gate(
        *reports,
        arm_field=args.arm_field,
        metric=args.metric,
        margin_pp=args.margin_pp,
        min_queries=args.min_queries,
    )
    arm_name = f"field {args.arm_field}" if args.arm_field else f"setting {args.arm_setting}"
    print(f"arm: {arm_name}, {args.metric} at a {args.margin_pp:g}-point margin")
    for verdict in verdicts:
        print(verdict.line())
    allowed = bool(verdicts) and all(v.verdict == "pass" for v in verdicts)
    print(f"default change: {'allowed' if allowed else 'not allowed'}")
    if args.json:
        record = {
            "arm_field": args.arm_field,
            "arm_setting": args.arm_setting,
            "metric": args.metric,
            "margin_pp": args.margin_pp,
            "min_queries": args.min_queries,
            "classes": [asdict(v) for v in verdicts],
            "allowed": allowed,
        }
        args.json.write_text(json.dumps(record, indent=1) + "\n")
    return 0 if allowed else 1


if __name__ == "__main__":
    sys.exit(main())
