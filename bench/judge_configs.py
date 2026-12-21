"""Every judge's configuration, and its fingerprint pinned in a fixture.

A judged score is a measurement, and the judge is part of the instrument. This registry
names the inputs of every bench harness that grades with a model (its pinned models, its
prompt text, its rubric files, its budgets, the functions that build its prompt, send its
request and read its reply, and the other constants those functions read) and of the
server's online answer judge (its package data and its budgets). A change to any of them
changes the judge's fingerprint, and the test of the pinned file,
bench/fixtures/judge_fingerprints.json, fails until the file is rewritten, so no judge
changes unnoticed.

    PYTHONPATH=$PWD .venv/bin/python bench/judge_configs.py --check   # the default
    PYTHONPATH=$PWD .venv/bin/python bench/judge_configs.py --write

A function counts by its own logic tokens: a comment or a docstring does not change the
fingerprint, an inline literal (a max_tokens, a label word) does, and a function it calls
counts only when it is named too. A harness keeps its prompt text in constants or files,
its budgets in int constants, and its pinned judge model in a literal constant, so the pin
never depends on the shell that computes it.
"""

from __future__ import annotations

import argparse
import importlib
import inspect
import json
import os
import re
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from textwrap import dedent
from typing import Any, Final

from server.assistant.app import answer_judge
from server.code.domain.extract.extractor_stamp import logic_tokens
from server.observability.judge_trust import (
    JudgeConfig,
    file_digest,
    fingerprint,
    json_digest,
    text_digest,
)
from server.settings.catalog import LLM_MAX_TOKENS, AssistantSettings

ROOT: Final = Path(__file__).resolve().parents[1]
PINNED_PATH: Final = ROOT / "bench" / "fixtures" / "judge_fingerprints.json"
WRITE_COMMAND: Final = "PYTHONPATH=$PWD .venv/bin/python bench/judge_configs.py --write"
PINNED_VERSION: Final = 1
# The server's online answer judge. Its model is a deployment setting, so its pin holds
# this placeholder model and fixes every other input at the catalogue's defaults.
ONLINE_JUDGE: Final = "online_answer_judge"
PLACEHOLDER_MODEL: Final = "-"
# The request of every judge that goes through bench/judges.py: it fixes the
# temperature and the JSON-object mode.
_ACHAT: Final = "bench.judges:achat"
# The chat-completions wire `achat` sends through, with `count`, which reads the reply's
# token counts the reserve learns from, and `_error_body`, which decodes the 400 the
# refusal readers read. Left out: the `traits` helpers the refusal readers
# (`learn_from_refusal`, `resend_starved`) call (`learn_output_limit`, `starved_error`,
# `lower_effort`, `refused_field`), which learn what a provider's 400 names, and
# `traits.traits`, which reads the process's learned traits; the lists it starts from are
# pinned below.
_CHAT_WIRE: Final = (
    "server.llm.chat_completions:ChatCompletions.payload",
    "server.llm.openai:effort_for",
    "server.llm.traits:output_cap",
    "server.llm.openai:_error_body",
    "server.llm.openai:learn_from_refusal",
    "server.llm.openai:resend_starved",
    "server.llm.chat_completions:ChatCompletions.cap_field",
    "server.llm.chat_completions:ChatCompletions.effort",
    "server.llm.chat_completions:ChatCompletions.reply",
    "server.llm.openai:count",
    "server.llm.chat_completions:_answer",
    "server.llm.chat_completions:_reasoned",
    "server.llm.openai:is_starved",
    "server.llm.traits:note_reply",
    "server.llm.traits:starved_cap",
    "server.llm.traits:resend_payload",
    "server.llm.traits:_reserve_max",
    "server.llm.traits:note_hidden",
)
# The constants those and `achat` read: the cap's field, the fields a model may refuse,
# the effort order, the starved floor, the re-send budget, and the models sent no
# temperature.
_CHAT_WIRE_CONSTANTS: Final = (
    "server.llm.chat_completions:CAP_FIELD",
    "server.llm.chat_completions:ChatCompletions.optional",
    "server.llm.traits:EFFORT_ORDER",
    "server.llm.traits:STARVED_FLOOR",
    "server.llm.traits:MAX_RESENDS",
    "server.llm.traits:_DEFAULT_SAMPLING_MODELS",
    "server.llm.traits:_DEFAULT_SAMPLING_RE",
)
# The Messages API wire `achat` sends a Claude model through, which any run may name as
# its judge, and `is_claude`, which picks the wire; the cap, reserve and re-send
# functions are the ones above. Left out, as above: the `traits` helpers the refusal
# reader calls (`learn_output_limit`, `refused_key`, `refused_field`, `names`,
# `names_inside`) and `traits.traits`. Neither wire pins a setting its functions read
# (`llm_anthropic_effort`, `llm_openai_reasoning_effort`,
# `llm_hidden_reasoning_reserve_max`): a setting is the run's environment, and a pin
# never depends on the shell that computes it.
_MESSAGES_WIRE: Final = (
    "bench.judges:is_claude",
    "server.llm.anthropic:_payload",
    "server.llm.anthropic:_refusal",
    "server.llm.anthropic:_schema_rejected",
    "server.llm.anthropic:_asked_one_hour",
    "server.llm.anthropic:_thought",
    "server.llm.anthropic:_thinking_starved",
    "server.llm.anthropic:_thinking_tokens",
)
# The constants those read: the fields a model may refuse and the cache lifetimes.
_MESSAGES_WIRE_CONSTANTS: Final = (
    "server.llm.anthropic:_OPTIONAL",
    "server.llm.anthropic:_DEFAULT_TTL",
    "server.llm.anthropic:_TTL",
)
# What every judge that calls `achat` reads.
_ACHAT_WIRE: Final = (_ACHAT, *_CHAT_WIRE, *_MESSAGES_WIRE)
_ACHAT_CONSTANTS: Final = (*_CHAT_WIRE_CONSTANTS, *_MESSAGES_WIRE_CONSTANTS)
_DESIGN_RATIONALE: Final = "bench.design_rationale"


@dataclass(frozen=True, slots=True)
class JudgeSpec:
    """Where a harness keeps its judge's inputs. Each name is an object of `module`, or
    `package.module:name` for one of another module, where `name` is a module-level name
    or `Class.method`; `rubric_files` are repo-relative paths."""

    module: str  # "bench.locomo_qa"
    models: tuple[str, ...] = ()  # str constants holding the pinned models, in tier order
    prompts: tuple[str, ...] = ()  # str constants holding prompt or template text
    prompt_functions: tuple[str, ...] = ()  # functions that build the prompt text
    rubric_files: tuple[str, ...] = ()  # repo-relative files the judge reads
    budgets: tuple[tuple[str, str], ...] = ()  # (budget name, int constant)
    scoring: tuple[str, ...] = ()  # functions that send the request and read the reply
    constants: tuple[str, ...] = ()  # other constants they read: JSON values, sets, regexes

    def names(self) -> tuple[str, ...]:
        """Every object the spec names."""
        budgets = (n for _, n in self.budgets)
        return (
            *self.models,
            *self.prompts,
            *self.prompt_functions,
            *budgets,
            *self.scoring,
            *self.constants,
        )

    def qualified(self, name: str) -> tuple[str, str]:
        """The module one of the spec's names lives in, and its path there."""
        module, _, path = name.rpartition(":")
        return module or self.module, path

    def objects(self) -> set[tuple[str, str]]:
        """Every (module, path) the spec names."""
        return {self.qualified(n) for n in self.names()}

    def modules(self) -> set[str]:
        """Every module the spec reads."""
        return {self.module, *(module for module, _ in self.objects())}


# A harness whose judge model is chosen per run pins no model: its run's fingerprint is
# `fingerprint_of(name, models=(<the run's judge model>,))`.
REGISTRY: Final[dict[str, JudgeSpec]] = {
    "agent_work_judge": JudgeSpec(
        "bench.agent_work_judge",
        prompts=("JUDGE_SYSTEM",),
        prompt_functions=("judge_prompt",),
        scoring=("judge_rows", *_ACHAT_WIRE, "parse_verdict", "answer_score"),
        constants=_ACHAT_CONSTANTS,
    ),
    "beam": JudgeSpec(
        "bench.beam",
        models=("_PINNED_JUDGE",),
        prompts=("UNIFIED_JUDGE_PROMPT", "ORDER_ALIGN_PROMPT"),
        budgets=(("attempts", "_JUDGE_ATTEMPTS"),),
        scoring=(
            "score_answer",
            "_judge_chat",
            "_chat",
            *_ACHAT_WIRE,
            "parse_json_object",
            "rubric_score",
            "event_ordering_score",
        ),
        constants=_ACHAT_CONSTANTS,
    ),
    "code_intel_qa": JudgeSpec(
        "bench.code_intel_qa",
        models=("_JUDGE_MODEL",),
        prompts=("_JUDGE_SYSTEM",),
        scoring=("judge_one", "parse_verdict"),
    ),
    "coding_agent_qa": JudgeSpec(
        "bench.coding_agent_qa",
        models=("_OFFICIAL_JUDGE_MODEL",),
        prompt_functions=("_judge_prompt",),
        scoring=("_llm_judge",),
    ),
    "design_rationale": JudgeSpec(
        f"{_DESIGN_RATIONALE}.run",
        prompts=tuple(
            f"{_DESIGN_RATIONALE}.prompts:{n}"
            for n in ("JUDGE_WHY", "JUDGE_FEATURE", "JUDGE_CHANGE", "JUDGE_CURRENT")
        ),
        prompt_functions=(
            f"{_DESIGN_RATIONALE}.prompts:judge_prompt",
            f"{_DESIGN_RATIONALE}.prompts:numbered",
        ),
        budgets=(("max_output_tokens", "JUDGE_OUT_CAP"),),
        scoring=(
            "judge",
            f"{_DESIGN_RATIONALE}.llm:Model.__call__",
            f"{_DESIGN_RATIONALE}.llm:ProviderComplete.__call__",
            *_ACHAT_WIRE,
            f"{_DESIGN_RATIONALE}.llm:parse_json",
            f"{_DESIGN_RATIONALE}.score:readable",
            f"{_DESIGN_RATIONALE}.score:pass_metrics",
            f"{_DESIGN_RATIONALE}.score:_supported",
        ),
        constants=(
            f"{_DESIGN_RATIONALE}.llm:PROVIDER_TIMEOUT_S",
            f"{_DESIGN_RATIONALE}.llm:CHARS_PER_TOKEN_WORST",
            f"{_DESIGN_RATIONALE}.score:REQUIRED",
            f"{_DESIGN_RATIONALE}.score:LIST_FIELDS",
            f"{_DESIGN_RATIONALE}.score:GOLD_LIST",
            *_ACHAT_CONSTANTS,
        ),
    ),
    "dialogue_consistency": JudgeSpec(
        "bench.dialogue_consistency",
        models=("_PINNED_JUDGE_MODEL",),
        prompt_functions=("render_premise",),
        rubric_files=("bench/rubrics/entailment.md",),
        scoring=("judge_entailment", "parse_verdict"),
        constants=("LABELS", "_JSON_RE"),
    ),
    "locomo_qa": JudgeSpec(
        "bench.locomo_qa",
        models=("_PINNED_JUDGE_MODEL",),
        prompts=("_JUDGE_TEMPLATE", "_JUDGE_ADVERSARIAL_TEMPLATE"),
        scoring=("judge_label", "_chat", *_ACHAT_WIRE, "parse_judge_label"),
        constants=_ACHAT_CONSTANTS,
    ),
    "longmemeval": JudgeSpec(
        "bench.longmemeval",
        models=("_OFFICIAL_JUDGE_MODEL",),
        prompt_functions=("_official_anscheck_prompt", "_stale_answer_prompt"),
        budgets=(("attempts", "_JUDGE_ATTEMPTS"),),
        scoring=("_llm_judge", *_ACHAT_WIRE, "_stale_answer_check"),
        constants=_ACHAT_CONSTANTS,
    ),
    "memory_integrity": JudgeSpec(
        "bench.memory_integrity",
        prompts=("JUDGE_SYSTEM", "_TURN_CLASS_SYSTEM", "_DIGEST_AUDIT_SYSTEM"),
        scoring=(
            "_judge_text",
            "_judge",
            "parse_judge_label",
            "parse_turn_class",
            "parse_digest_verdict",
            "audit_namespace",
            "_audit_digests",
        ),
        constants=("_JUDGE_LABEL_RE",),
    ),
    "msc_dmr": JudgeSpec(
        "bench.msc_dmr",
        prompts=("JUDGE_PROMPT",),
        scoring=("judge_answer", "_chat", "parse_verdict"),
    ),
    "narrativeqa": JudgeSpec(
        "bench.narrativeqa",
        models=("_PINNED_JUDGE_MODEL",),
        prompts=("_JUDGE_PROMPT",),
        scoring=("judge_prediction", "bench.memoryagentbench:_read", "parse_grade"),
    ),
    "perltqa": JudgeSpec("bench.perltqa", scoring=("_judge",)),
    "route_replay": JudgeSpec(
        "bench.route_replay",
        models=("_PINNED_JUDGE_MODEL",),
        prompts=("_JUDGE_SYSTEM",),
        scoring=("_judge",),
    ),
    "supersession_audit": JudgeSpec(
        "bench.supersession_audit",
        models=("DEFAULT_JUDGE",),
        prompts=("JUDGE_SYSTEM",),
        scoring=("_judge", "_identical", "parse_label"),
        constants=("LABELS",),
    ),
}

# Bench modules that name a judge without being one, and why; `package.module:name` clears
# one name of a module an entry reads from. A module that grades through a registered
# judge records that judge's fingerprint with its run's model.
NOT_A_JUDGE: Final[Mapping[str, str]] = {
    "bench._gate": "reads judged labels; calls no model",
    "bench.acceptance.harness": "grades through bench/locomo_qa.py and its pinned judge",
    "bench.conflict_resolver_scenario": "JUDGE holds the expected verdicts; calls no model",
    "bench.design_rationale.__main__": "the design_rationale command line: passes "
    "--judge-model to that judge",
    "bench.design_rationale.score:judge_stability": "measures the design_rationale judge's "
    "agreement across orders, repeats and models; calls no model",
    "bench.design_rationale.score:judge_vs_human": "measures the design_rationale judge "
    "against human labels; calls no model",
    "bench.docparse.downstream": "judges retrieval hits by the answer's words; calls no model",
    "bench.documents_scale": "judges measured rates against fixed bars; calls no model",
    "bench.documents_scale_load": "judges each load entry's rates, latencies and errors "
    "against fixed bars; calls no model",
    "bench.documents_scale_remedy": "judges each cell's p95, with the served overhead added, "
    "and its recall@10 against fixed bars; calls no model",
    "bench.goal_records": "reads stored run records and their judged labels; calls no model",
    "bench.goal_report": "reports from stored judged labels and the judge's recorded calibration;"
    " calls no model",
    "bench.judge_calibration": "calibrates the locomo_qa judge through its judge_label and "
    "the longmemeval judge through its _llm_judge",
    "bench.judge_configs": "this registry; calls no model",
    "bench.lme_full_context": "grades through the longmemeval judge",
    "bench.local_relation_extraction": "checks graph reads against the source; calls no model",
    "bench.matrix": "passes --judge-model to the harnesses it runs",
    "bench.provider_stall": "stalls the server's own model calls",
    "bench.raw_sessions": "grades through its adapters: the longmemeval and beam judges",
    "bench.read_surface": "grades through the longmemeval judge with its plan's --judge-model",
    "bench.rejudge": "grades through the longmemeval judge with each --judge model",
    "bench.relevance_gate": "a relevance filter under test, not a grader",
    "bench.temporal_adr_e2e": "compares each answer with the check's expected records; "
    "calls no model",
}


def judge_names() -> tuple[str, ...]:
    """Every registered judge, the online one included."""
    return (*sorted(REGISTRY), ONLINE_JUDGE)


def logic_digest(*functions: Callable[..., Any]) -> str:
    """`text_digest` over each function's logic tokens: what it does, without its
    comments and docstrings."""
    return text_digest(*(logic_tokens(dedent(inspect.getsource(f))) for f in functions))


def resolve(spec: JudgeSpec, name: str) -> tuple[Any, str]:
    """The module or class that holds one of the spec's names, and the attribute there."""
    module, path = spec.qualified(name)
    owner: Any = importlib.import_module(module)
    *classes, attr = path.split(".")
    for part in classes:
        owner = getattr(owner, part, None)
        if not inspect.isclass(owner):
            raise ValueError(f"{module}.{path}: {part} is not a class")
    return owner, attr


def _value(spec: JudgeSpec, name: str) -> tuple[str, Any]:
    owner, attr = resolve(spec, name)
    where = ".".join(spec.qualified(name))
    if not hasattr(owner, attr):
        raise ValueError(f"{where}: no such object")
    return where, getattr(owner, attr)


def _constant(spec: JudgeSpec, name: str, kind: type) -> Any:
    where, value = _value(spec, name)
    if type(value) is not kind:  # a bool is not an int budget
        raise ValueError(f"{where}: {value!r} is not of type {kind.__name__}")
    return value


def _function(spec: JudgeSpec, name: str) -> Callable[..., Any]:
    where, value = _value(spec, name)
    if not inspect.isfunction(value):
        raise ValueError(f"{where}: {value!r} is not a function")
    return value


def _data_digest(spec: JudgeSpec, name: str) -> str:
    where, value = _value(spec, name)
    if isinstance(value, re.Pattern):
        value = {"pattern": value.pattern, "flags": value.flags}
    elif isinstance(value, (set, frozenset)):
        value = sorted(value, key=repr)  # JSON has no set, and a set has no order
    try:
        return json_digest(value)
    except (TypeError, ValueError) as e:
        raise ValueError(f"{where}: {value!r} is not a JSON value, a set or a regex") from e


def _online_config(models: Sequence[str] | None) -> JudgeConfig:
    run_models = (PLACEHOLDER_MODEL,) if models is None else tuple(models)
    if len(run_models) != 1:
        raise ValueError(f"{ONLINE_JUDGE} runs one model, not {run_models!r}")
    max_input = AssistantSettings.model_fields["answer_judge_max_input_tokens"].default
    return answer_judge.config_for(run_models[0], max_input, LLM_MAX_TOKENS["answer_judge"])


def config_of(name: str, *, models: Sequence[str] | None = None) -> JudgeConfig:
    """The registered judge's configuration. `models` replaces the pinned models with
    the ones a run used. ValueError for an unknown name or a named object that is
    missing or of the wrong kind."""
    if name == ONLINE_JUDGE:
        return _online_config(models)
    spec = REGISTRY.get(name)
    if spec is None:
        raise ValueError(f"no registered judge {name!r}: one of {', '.join(judge_names())}")
    pinned = tuple(_constant(spec, n, str) for n in spec.models)
    prompts = [_constant(spec, n, str) for n in spec.prompts]
    prompt_functions = [_function(spec, n) for n in spec.prompt_functions]
    return JudgeConfig(
        models=pinned if models is None else tuple(models),
        prompt_sha256=text_digest(*prompts, logic_digest(*prompt_functions)),
        rubric_sha256=text_digest(*(file_digest(ROOT / path) for path in spec.rubric_files)),
        budgets=tuple((budget, _constant(spec, n, int)) for budget, n in spec.budgets),
        scoring_sha256=text_digest(
            logic_digest(*(_function(spec, n) for n in spec.scoring)),
            *(_data_digest(spec, n) for n in spec.constants),
        ),
    )


def fingerprint_of(name: str, *, models: Sequence[str] | None = None) -> str:
    return fingerprint(config_of(name, models=models))


def pinned() -> dict[str, Any]:
    """The pinned file's content as this checkout computes it."""
    judges = {}
    for name in judge_names():
        config = config_of(name)
        judges[name] = {"fingerprint": fingerprint(config), "models": list(config.models)}
    return {"version": PINNED_VERSION, "judges": judges}


def differences(computed: Mapping[str, Any], stored: Mapping[str, Any]) -> list[str]:
    """One line per judge whose pinned entry differs from the computed one."""
    want, have = computed["judges"], stored.get("judges", {})
    out = []
    for name in sorted(set(want) | set(have)):
        if name not in have:
            out.append(f"{name}: not pinned, computed {want[name]['fingerprint']}")
        elif name not in want:
            out.append(f"{name}: pinned {have[name]['fingerprint']}, no such judge")
        elif have[name] != want[name]:
            pin, got = have[name], want[name]
            out.append(
                f"{name}: pinned {pin['fingerprint']} {pin['models']} "
                f"computed {got['fingerprint']} {got['models']}"
            )
    if stored.get("version") != computed["version"]:
        out.append(f"version: pinned {stored.get('version')!r}, computed {computed['version']}")
    return out


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument(
        "--check", action="store_true", help="compare with the pinned file (the default)"
    )
    mode.add_argument("--write", action="store_true", help="rewrite the pinned file")
    args = ap.parse_args(argv)
    computed = pinned()
    where = os.path.relpath(PINNED_PATH)
    if args.write:
        PINNED_PATH.write_text(json.dumps(computed, indent=2, sort_keys=True) + "\n")
        print(f"wrote {where}: {len(computed['judges'])} judges")
        return 0
    lines = differences(computed, json.loads(PINNED_PATH.read_text()))
    for line in lines:
        print(line)
    if lines:
        print(f"a judge input changed; if intended, run {WRITE_COMMAND}")
        return 1
    print(f"{len(computed['judges'])} judge fingerprints match {where}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
