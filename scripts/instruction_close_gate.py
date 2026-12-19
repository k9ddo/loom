"""The embedding half of the repository-rules restatement gate: the share of paraphrase and
contradiction pairs that memory.instructions_plan lists as close (at or past its close cut)
instead of adding, on the deployment's embedder. The lexical half runs in CI
(tests/unit/test_instruction_lines.py::test_restatement_gate_fixture).

Manual, not CI: it embeds 200 short texts with the configured embedder.

    .venv/bin/python -m scripts.instruction_close_gate --threshold 0.6

`--threshold` is the cut a plan compares with: the `instruction_close_threshold` that
`calibration.get` answers for the namespace, or its `conflict_threshold` when that is 0
(no calibration, or one published before the cut existed).

Exits 0 when at least 80% are close, 1 below it, 2 where no embedder embeds by meaning.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

import numpy as np

from server.embedding.embedder import get_embedder, no_semantic_embedder
from server.memory.domain.instruction_lines import parse, rule_lines, rule_text

FIXTURE = (
    Path(__file__).resolve().parents[1] / "tests/unit/fixtures/instruction_restatement_pairs.json"
)
GATE = 0.8


async def main(threshold: float) -> int:
    if no_semantic_embedder():
        print("no embedder that embeds by meaning here; `loom doctor` names the cause and fix")
        return 2
    rows = json.loads(FIXTURE.read_text())
    rows = [r for r in rows if r["kind"] in ("paraphrase", "contradiction")]
    # The texts a plan embeds: the rule's text and the file line's rule text.
    texts = [rule_text(r["memory"])[0] for r in rows]
    texts += [rule_lines(parse(r["line"]))[0][1] for r in rows]
    vectors = np.asarray(await get_embedder().embed_many(texts), dtype=np.float32)
    vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)
    close = (vectors[: len(rows)] * vectors[len(rows) :]).sum(axis=1) >= threshold
    for kind in ("paraphrase", "contradiction"):
        got = [c for r, c in zip(rows, close, strict=True) if r["kind"] == kind]
        print(f"{kind}: {sum(got)}/{len(got)} close")
    share = float(close.mean())
    print(f"close: {share:.0%} at threshold {threshold} (gate {GATE:.0%})")
    return 0 if share >= GATE else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--threshold",
        type=float,
        required=True,
        help=(
            "the close cut a plan compares with: calibration.get's instruction_close_threshold "
            "(its conflict_threshold when that is 0)"
        ),
    )
    raise SystemExit(asyncio.run(main(parser.parse_args().threshold)))
