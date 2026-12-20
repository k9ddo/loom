# Benchmark methodology

This page covers what the harnesses compute, how a delta is judged against noise, when
two numbers compare, and where the numbers are biased. The rules live in code:
`bench/_gate.py` (shared gate), `bench/bootstrap.py`, `bench/judge_calibration.py`,
`bench/bench_namespaces.py` and `bench/failure_taxonomy.py`
([source entry points](#source-entry-points)).

## Recall and answer accuracy are separate axes

**Recall@K** asks whether a relevant memory landed in the top K. **Answer accuracy** asks
whether the synthesized answer is correct. One can saturate while the other stays low.
`longmemeval.py` prints recall@K and judged accuracy as separate metrics;
`coding_agent_qa.py` prints R@5 / R@10 / MRR apart from judged QA accuracy. A headline
from an embedder with no reader and no judge is a recall figure. Do not set it beside an
accuracy number.

## Task categories

Each harness keeps its source's category labels, so a result reads per category.

| Harness               | Categories                                                                                                                                                      |
| --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `locomo_qa.py`        | 1 multi-hop, 2 temporal, 3 open-domain, 4 single-hop, 5 adversarial. `overall_comparable` covers 1–4 (the published column); `overall_all` scores 5 as abstain. |
| `longmemeval.py`      | The dataset's `question_type` (`--question-type`); `--stale-check` labels wrong knowledge-update answers that returned the superseded value.                    |
| `memoryagentbench.py` | Accurate retrieval, test-time learning, long-range understanding, conflict resolution.                                                                          |
| `beam.py`             | Ten memory abilities, graded with the dataset's rubric judge; event ordering adds Kendall τ_b × F1.                                                             |
| `membench.py`         | Participation and observation scenarios at factual and reflective levels.                                                                                       |
| `code_intel_qa.py`    | Row `type`: `symbol_def`, `callers`, `conceptual`, `hub`, `history`, `test_set`, `abstain_probe`; plus `lane` and `facets`.                                     |
| `coding_agent_qa.py`  | Bug-fix landing, infra fix, refactor location, flaky test, perf leak, schema migration, multi-session causal, temporal, team convention.                        |
| `op_planning.py`      | Each task's `class`: `instruction_type` × `structure`.                                                                                                          |
| `pi_llm.py`           | `--kinds`: `current`, `current_2hop`, `asof`, `asof_2hop`. One fact or two, asked today or as of an earlier update's day; reported per update depth.            |

## Ground truth

| Kind                            | Where                                                                                                | How it is built                                                                                                                    | Weakness                                                                       |
| ------------------------------- | ---------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| Substring gold keys             | `bench/datasets/synthetic_memory_qa.json`, `extraction_regressions.json`, `graph_regressions.json`   | Hand-written; a hit is any gold string in the returned `memory_key` or excerpt (case-folded, `_` as space)                         | Lenient on purpose; a verbose excerpt can match by accident                    |
| Published gold answers          | Third-party datasets ([datasets](./running.md#datasets))                                             | The dataset's answer and evidence labels                                                                                           | Inherits the dataset's label errors and saturation                             |
| Hand-labelled query → key pairs | `retrieval_recall.py`, `plane_ablation.py`, `hard_distractors.py` `--dataset`                        | A consumer labels queries against an existing corpus                                                                               | Small sets; labels stay out of the repository                                  |
| Committed query → key pairs     | `bench/fixtures/served_status/` (`queries.json`, `replay_only.json`)                                 | Synthetic corpus and queries written together; gold is the row a default read serves                                               | Small and invented: holds a change to main, never an absolute                  |
| Labelled by use                 | `relied_on_set.py` → `bench/datasets/relied_on/`                                                     | A search whose returned keys an agent later relied on (`used` / `used_cited` events) inside a short window                         | Joined by time, not id; favours what the current ranking already surfaced      |
| Mined from merged PRs           | `bench/fixtures/code_intel_mined_*.jsonl`, `code_intel_history.jsonl`, `code_plane_ablation.py mine` | Query = issue or PR title; gold = changed `src/` files. Rows whose text names a gold path stem are dropped, and the share reported | The index contains every fix: absolutes are an upper bound, read paired deltas |
| Model-authored, model-verified  | `bench/fixtures/code_intel_oss.jsonl`                                                                | A third-party corpus whose queries and paths a model wrote and a model judge checked                                               | A miss may be the label's; `secondary` paths are never credited                |

Structural code gold (`symbol_def`, `callers`) is exact but was written from knowledge of
the upstream repository. After every fresh backfill, run once without gates, read the
mismatches and correct the gold: a wrong gold is a corpus bug.

Judge calibration builds its own probes (`build_probes`): an item's gold phrased as a
reader answers is a known-correct probe; another item's gold from the same category is a
known-wrong probe. Adversarial items are excluded.

## Judges

The reader and judge are part of the instrument, not the system under test.

- **Pinned per harness.** `longmemeval.py` and `coding_agent_qa.py` read with
  `gpt-4o-mini` and judge with `gpt-4o-2024-08-06` (the LongMemEval judge snapshot).
  `locomo_qa.py` reads with `gpt-4.1-mini` and judges with `gpt-4.1`.
  `BENCH_READER_MODEL` / `BENCH_JUDGE_MODEL` override them and print a comparability
  warning; `OPENAI_BASE_URL` points at a compatible gateway.
- **Grading Loom's answer.** `longmemeval.py --answerer loom-ask` and
  `locomo_qa.py --reader ask` grade `memory.ask`; `--ask-arms` compares `memory.ask`
  configurations on one ingest.
- **Rubrics are files.** `bench/rubrics/entailment.md` is the NLI prompt
  `dialogue_consistency.py` loads. `beam.py` uses the dataset's rubric judge.
- **Agreement.** `locomo_qa.py --second-judge-model` re-grades a sample and reports
  agreement and Cohen's kappa.

Lexical scores exist only to sit beside published lexical tables.
`longmemeval.py --lexical-scores` adds token F1, BLEU-1 and ROUGE-L on a **simplified**
answer (`--simplify-model`, default the judge; else a labelled heuristic). Without
simplification they grade verbosity: a wrong date can outscore a correct sentence
([reference values](./results.md#lexical-scoring-reference-values)). They never replace
the judge.

### Judge fingerprints

Every judge carries a fingerprint, `jf1:` and 32 hex characters, over its inputs: its
pinned models in tier order, its prompt text, its rubric files, its request budgets, the
functions that build its prompt, send its request and read its reply (the shared request
of `bench/judges.py`, with its temperature and JSON mode, included), and the other
constants those functions read. A function counts by its own logic tokens, so a comment
or a docstring leaves the fingerprint alone while an inline `max_tokens` or label word
moves it; a function it calls counts only when it is registered too. Two judged scores
compare only under one fingerprint.

`bench/judge_configs.py` registers each harness that grades with a model, and the
server's online answer judge: its prompt, its rubric sections, its user-message template
with the bounds on the question and the excerpts, its scoring table with the rule that
reads a reply, its model and its two budgets (`answer_judge_max_input_tokens` and the
`answer_judge` entry of the output budgets). That judge's model is a setting, so its pin
holds the placeholder model `-` and the catalogue's default budgets.
`bench/fixtures/judge_fingerprints.json` pins every fingerprint, and
`tests/unit/test_judge_fingerprints.py` fails when an input changes without a new pin:

```bash
PYTHONPATH=$PWD .venv/bin/python bench/judge_configs.py --check   # the default
PYTHONPATH=$PWD .venv/bin/python bench/judge_configs.py --write   # after an intended change
```

The registry reads named inputs, each a module-level object or a method
(`Class.method`) of the harness or, written `package.module:name`, of another module, so a
harness keeps them where it can find them:

- prompt text in module constants or files, and a rubric file's bytes as the judge reads
  them (the formatter skips `bench/rubrics/` and the online judge's Markdown);
- budgets in int module constants;
- the other constants its functions read, such as a label set or a reply pattern, as JSON
  values, sets or compiled regexes. The test fails when a registered function reads a
  non-text module constant its entry does not name;
- the pinned judge model in a literal constant. An environment override such as
  `BENCH_JUDGE_MODEL` changes the run's model, never the pin. A judge whose model is
  chosen per run pins none, and its run's fingerprint adds the model it ran.

The same test scans every module under `bench/`, subpackages included, for a module-level
name like a judge's or a `--judge` / `--judge-model` option. Each module it finds is
registered or listed in `NOT_A_JUDGE` with the reason it has no judge of its own. In a
module an entry only reads a helper from, each such name must be named by an entry or
listed in `NOT_A_JUDGE` as `package.module:name`, so a new judge cannot go unpinned.

## Metrics

| Metric                     | Definition                                                                                                                                                  | Computed in                                      |
| -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| recall@K                   | Share of questions with a gold hit in the top K                                                                                                             | `quality.py` `summarise`, `retrieval_recall.py`  |
| MRR                        | Mean of 1 / rank of the first gold hit (0 when none)                                                                                                        | same                                             |
| rank@1                     | Share of questions whose gold ranked first                                                                                                                  | same                                             |
| precision@K                | Gold hits among returned hits, averaged                                                                                                                     | `quality.py`                                     |
| `best_cos_rank`            | Rank of the highest-cosine hit; a gap from rank 1 means fusion put a weaker match first                                                                     | `retrieval_recall.py`                            |
| exact@1, caller-set F1     | Structural code exactness                                                                                                                                   | `code_intel_qa.py`                               |
| abstain precision / recall | Recall = probes abstained on / probes; precision = probes abstained on / all abstains                                                                       | `code_intel_qa.py`                               |
| `placebo@k`                | Per question, as many paths drawn (seeded) from the pool the system returned across all conceptual questions. Recall below it is pool coverage, not ranking | `code_intel_qa.py`                               |
| tokens per answer          | Mean / p90 `tokens_returned` per answered question                                                                                                          | `code_intel_qa.py`, acceptance benches           |
| judged accuracy            | Majority label CORRECT over repeats                                                                                                                         | `_gate.py`                                       |
| flip rate, discordance     | Within-arm share of repeated items whose labels disagreed; between-arm share of pairs whose majority labels differ                                          | `_gate.py` `flip_rate`, `GateResult.discordance` |
| failure stage              | `extraction`, `graph_resolution`, `retrieval_ranking`, `compression_loss`, `reader`, `not_verbatim`                                                         | `failure_taxonomy.py`                            |

The failure stage is computed per missed item, in pipeline order: not recalled is
`retrieval_ranking`; gold in a retrieved excerpt but answered wrong is `reader`; gold only
in the raw evidence behind a retrieved memory is `compression_loss`; gold nowhere
verbatim is `not_verbatim`. `lme_diagnose.py` dumps LongMemEval misses with these labels.
A `reader` regression under unchanged retrieval is the reader's.

Request failures are excluded from ratios, never counted as misses (`code_intel_qa.py`
prints `errors(excluded)`). `quality.py` aborts on any HTTP failure.

### Trace decomposition

`trace_decompose.py` measures what an agent spends to find what it reads, from the
OpenTelemetry GenAI spans the agent exports, with no server and no credential. A cohort
file assigns each question to a cohort by a span attribute, and every measure is reported
per cohort ([guide](../guides/measure-agent-read-cost.md)). A generation call is a span
whose operation is `chat`, `text_completion` or `generate_content`, or one that names no
operation and carries usage. An `embeddings` or `invoke_agent` span carries usage too,
and counting it would add a call, or the run's whole usage, a second time.

**Tokens per question.** Each generation call's input splits, in prompt order, into tool
definitions, the system prompt, the history messages and the tool results; whatever input
they leave is the unsplit input. Output and reasoning follow. The call's usage gives its
input; a region is counted by `--count-endpoint` or estimated at UTF-8 bytes / 4. Only
region sizes are estimated, never usage. When the span carries every region's source, the
estimates scale so the regions sum to the input. When one is absent they only shrink to
fit, and the rest stays unsplit, in the place of the first absent region: first in the
prompt when the definitions are absent, else after the regions the span records.

**Cost.** Cache reads cover the prompt's first tokens, cache writes the next, and the rest
is fresh. Each region is priced at the rate of its share, at the long-context tier the
call's whole input reaches, through `token_rates_per_1k` in
`server/observability/cost_accumulator.py`, the same rates `turn_cost_usd` books. A model
the price table lacks leaves its cohort's cost unknown; the report gives the share of the
cohort's calls on it and the cost of the rest. A call without usage has no cost: the cost
covers the calls with usage, the report gives the share of calls without it, and a cohort
where no call carried usage has no cost at all, never a 0.

**The uncached-share rule.** The conventions count cached tokens inside the input token
count, and some exporters report only the uncached share. The cohort file's
`input_includes_cache` is `true`, `false` or `auto`; `auto` reads the input count as the
uncached share when the cache read and write counts together exceed it. The report states
the setting and how many calls it read each way. Reading the uncached share as the whole
input would count the cache twice.

**Calls and turns.** A call opens a turn when its input holds more user messages than the
previous call's. Without messages, it opens one when it starts more than `--turn-gap-s`
after the previous call ended.

**Time to answer and the batch rule.** Wall time is model time (the union of the
generation intervals) plus critical-path tool time plus gap. A tool span belongs to the
batch of the last generation that started at or before it, wherever it ends, and a batch
adds only its slowest call to the critical path. Wall time below model plus critical-path
time reads as overlap, with the gap 0. Tool calls per batch is the parallelism.

**Time to first evidence.** With a citation map, the time from the question's start to
the end of the first tool result that holds an id or link the answer cites, and the
tokens of the calls that ended by then. A question whose results hold none is `not_found`;
without a map, or for a question the map lacks, it is `unavailable`. When a call before
the evidence carried no usage, the question's tokens are unknown: the cohort's figures
leave it out and give how many they left out.

**Failed or retried reads.** With a query log, the failed statements by error class per
turn. The statement after a failure within `--retry-window-s` is its re-issue, with a
changed or the same shape; a shape ignores literals and whitespace. Only the rows of the
named cohort's questions count, and the rows that match none of them are reported.

**Dependent-chain share.** Of the steps (a generation and its tool batch) that call a
live-query tool, the share whose generation started after an earlier live-query result
returned: a chain that waited, rather than a parallel batch.

**Fallback rate and upstream calls.** With an integration map, per integration and week
after its cutover, the questions in its scope that still called a per-system read tool.
Read-before-write lookups count apart, and held-back questions are left out. Upstream
calls are the tool calls by class: Loom reads and writes, the consumer's own reads and
writes, and other.

**Labels.** Every figure is `exact` (provider usage or a count), `estimated` (bytes / 4)
or `unavailable` (the spans lack the attribute; the share of calls missing it is reported
beside the figure, never a silent 0). An empty definitions array is an exact 0.

**The sum check.** Per cohort, the components of the calls with usage must sum to that
usage within 0.5%. A cohort outside it exits 3 after the outputs are written, naming the
cohort and the calls whose counted regions overflow their input. A setup error exits 2.

## Baselines

Loom compares against techniques and its own arms, under the same instrument on the same
ingest.

| Baseline                                                          | Where                                                                              |
| ----------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| Lexical-only, lexical plus query expansion, vector-only retrieval | `make bench-code-legs`: each a paired B arm against the hybrid default             |
| Summary-only memory                                               | `msc_dmr.py` `digest` arm beside `ask`, `search`, `search_recall`, `search_reader` |
| Store verbatim vs extract facts                                   | `memoryarena/` and `memorydata/` `verbatim` / `extract` modes                      |
| Long context, BM25, plain dense retrieval                         | `memoryarena/memory_server.py` arms                                                |
| Coding agent with the plugin off                                  | `code_plane_ablation.py` arm A                                                     |
| Bulk file reads                                                   | `code_shunt_tokens.py` "cold" arm                                                  |
| Brute-force nearest neighbours                                    | `vector_tenant_recall.py`                                                          |
| One strong or one cheap synthesis model                           | `route_replay.py` strong, cheap and cascade arms on frozen retrievals              |
| The source system's native ranking                                | `clickgap_migration_validate.py`: the export's `recall_count` order                |
| Per-plane ablation                                                | `plane_ablation.py` `execution_planes` masks                                       |

## Statistics

### Paired, clustered bootstrap

A ranking change ships on the **lower bound** of the paired delta, not the mean.
`paired_bootstrap` takes per-item deltas (B minus A), resamples whole clusters with
replacement (10,000 resamples, `seed=7`), and reads the 2.5th and 97.5th percentiles. A
gain counts only when the lower bound is above zero. Items about one mechanism move
together, so harnesses pass a cluster key: a conversation, a question type, or for code
the first two path segments (`cluster_of_path`). Too few clusters make the interval too
narrow; read `clusters` beside the bound. `code_plane_ablation.py` adds a paired Wilcoxon
signed-rank test over per-task means across seeds.

### Repeats and the majority label

The reader re-rolls even at temperature 0, and retrieval inside synthesis re-decomposes
the query. `--repeats N` asks and judges each item N times on the same retrieval and keeps
the **majority** label. A tie is WRONG; an item is ERROR only when every run errored.
Gate runs use three repeats (`GATE_REPEATS`). `identical_share` over the repeats'
`top_keys` shows whether a flip was the reader's or the retrieval's. Repeats cut label
noise ([simulation](./results.md#majority-voting-on-simulated-reader-noise)); only more
items cut sampling noise.

### The verdict

Run health is checked before the paired verdict, on every comparison the gate reads
and whatever the flags. A pair of arms is in one of three states, and a harness
prints by the state:

| State      | When                                                                             | What the harness prints and writes                                                                                                                                 |
| ---------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Not judged | Judging is off, or the item has no reference to judge against                    | No accuracy comparison and no gate. Such items are outside the inventory, and their count is printed                                                               |
| Withheld   | An arm has an unfinished item, a broken share above the limit, or no usable item | The run-health lines and the reason. No accuracy of either arm in the comparison's table or record, and no delta, bound, win/tie/loss count or calibrated headline |
| Published  | Every item has a result or a failure receipt, and each arm is within the limit   | The harness's report over the items left after exclusion, beside the run-health lines with the excluded count                                                      |

`--gate` adds the statistical verdict block to a published pair. The gate's
record is part of the report a harness writes, with or without the flag, in
every harness but the two below. A withheld record holds the health counts and
reasons and no numeric comparison field.

Two harnesses print a report of one run beside the comparison, in every state.
`pi_llm.py` prints its table per depth, arm and kind as each round of a depth
finishes, before the gates run: each kind's rates over the questions that were
answered, with the failed ones counted in `errs`, and its accuracy over the
planned questions as `acc_planned`. It runs its gates, and records them, only under
`--gate`. `longmemeval.py --ask-arms` prints the by-type tables and the overall
lines of its first arm, and under `--top-k-sweep` a table per k over every arm.
They count an item that raised or a failed judge call as WRONG, as a run with
one arm does, and the harness writes the gate's record to no file.

A run can make more than one comparison, and then exactly one of them gates.
The gating comparison is fixed in the harness and named before the run's first
write, so no result chooses it; the exit code follows its verdict alone. The
others are descriptive: a harness prints and records them, labelled as such,
and they set no exit code. `pi_llm.py --gate` asks every question in two arms
on one ingest, right after the last write and again once the store has settled
([corrections and time](./running.md#corrections-and-time)), and makes three
comparisons:

| Comparison                                                   | Role        |
| ------------------------------------------------------------ | ----------- |
| Two-fact minus one-fact questions, in the settled arm        | Gating      |
| Two-fact minus one-fact questions, in the at-once arm        | Descriptive |
| The settled arm minus the at-once arm, on the same questions | Descriptive |

The third has no threshold and no verdict: it reports the delta and its
interval. A row of the settled arm records whether a read found the store
settled before it was asked, and the gating comparison is over all the arm's
rows, settled or not: leaving out the namespaces that did not settle would
select the episodes by their outcome.

#### Run health

The inventory is the `expected` keys a harness passes, every key of either arm
and every key with a failure receipt. In each arm an item is one of:

- **Unfinished**: no label and no receipt, so nothing says the item ran. One
  unfinished item withholds the comparison at any limit.
- **Broken**: a failure receipt from the harness, with or without a label, or
  labels that all errored. The receipt says the item ran and why it has no
  usable result.
- **Usable**: at least one judged label. One judged repeat outvotes errored
  repeats. Label disagreement is a repeat-stability reading, not a broken run,
  and a wrong answer or an abstention is not a failure receipt.

A harness that knows its plan passes it as `expected`, so an item absent from
both arms is unfinished. Without a plan the inventory is the union of the two
arms' keys: an item one arm lacks is unfinished, and an item both lack is not
seen. `locomo_qa.py --compare` and `membench.py --compare` read two result files
that carry no plan, so two files that hold different questions are withheld.
`route_replay.py rejudge` reads the questions its replay saved in the results
file; for a file that saved none it reads the union of the arms' rows and prints
that the plan was not recorded.

| Harness                                | Inventory                                                                                        | Receipt of a broken run, and its reason                                                                                                                                                                                                            | Receipt of a build that wrote no memory (`zero_evidence`)                                                                                                  |
| -------------------------------------- | ------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `locomo_qa.py --compare`               | The union of the two files' questions                                                            | `ingest_errors` above 0 on the question's row, copied from its conversation build's `errors` (`failed_ingest`); a label of `ERROR`, from a failed search, reader or judge request (`all_repeats_errored`)                                          | `memories_written` of 0 on the question's row, copied from its conversation build's `written`. The cell is empty for a conversation with no turn to ingest |
| `longmemeval.py --ask-arms`            | The union of the arms' judged rows                                                               | `judge_rationale` starting `item error:` (`item_error`); on a single-trial row, `judge_rationale` starting `judge error` (`judge_error`). A row with `repeat_labels` is read by its labels: a failed judge call among its repeats is a WRONG label | `built` on the item's first row, with `memories_written` of 0 and `build_segments` above 0. It marks every row of the question, in each arm                |
| `membench.py --compare`                | The union of the two files' `qid`s                                                               | `error` on the row (`execution_error`)                                                                                                                                                                                                             | `memories_written` of 0 on a row whose `stored_chars` is above 0                                                                                           |
| `pi_llm.py --gate`                     | In each arm, each (episode, depth, time) the run asks as both a one-fact and a two-fact question | `error` on the question's row: `namespace_not_registered` when the registration of its episode's namespace was not confirmed; else the `code` of the refusal that stopped it (the server's error code, or `NETWORK`); else `request_error`         | None: a write that returns no written row is read as an ordinary answer, and a failed write is a broken run under the receipt of the third column          |
| `route_replay.py replay` and `rejudge` | The replayed questions that have a reference                                                     | `search.abstain_code = capture_error` on the frozen question, in both arms (`capture_error`); a verdict of `error`, from a failed ask or judge call (`all_repeats_errored`)                                                                        | None: it ingests nothing                                                                                                                                   |
| `relied_on_sweep.py`                   | Every question of the dataset                                                                    | `Row.error` from the search request (`request_error`)                                                                                                                                                                                              | None: it ingests nothing                                                                                                                                   |

An item is a broken run with the reason `zero_evidence` when the run built its
namespace, its history had something to ingest, and the build wrote no memory:
the item is answered from an empty namespace. The three harnesses that build a
namespace from a dataset's history, `locomo_qa.py`, `longmemeval.py` and
`membench.py`, record it, each in the field the table names:

- The reason is recorded where the build is: on each arm of
  `longmemeval.py --ask-arms`, which share one ingest, and under `--compare` in
  the file of the run that built the namespace. The item leaves both arms'
  denominators either way.
- A row on a reused namespace (`--reuse-csv`, `--namespaces-json`,
  `--namespace-json`) is never a `zero_evidence` receipt: that run did not
  build the namespace, and the file of the run that did holds the build.
  `locomo_qa.py` and `membench.py` leave its `memories_written` empty, not 0;
  `longmemeval.py` leaves `built` empty beside a `memories_written` of 0.
- A history with nothing to ingest, no session or no turn, is not a broken
  run: it had no evidence to write.
- An item has one reason. A failed ingest or a run that raised keeps its own
  (`failed_ingest`, `item_error`, `execution_error`), whatever the count.

`pi_llm.py` builds its namespaces from the episodes it generates, one
`memory.set_from_messages` call per update, and has no such receipt: an episode
whose writes all return no written row is asked from an empty namespace, scored
as an ordinary answer and kept in both denominators.

The receipt reads what the build wrote, not what a search recalled: an arm that
recalls nothing has a wrong answer, not a broken run. The count is the rows the
build's `memory.set_from_messages` calls returned as written. A deferred call
returns none, so a build whose calls were all deferred reads as having written
no memory: the harness asks without waiting for the queue. `membench.py`'s
`evidence_sessions` counts the evidence steps the dataset annotates for the
item: it is equal in both arms, and 0 is an item with no evidence to score. Zero
evidence recalled, zero build tokens and zero annotated evidence do not
establish a broken run, and accuracy, recall and token counts are not receipts.
A `locomo_qa.py` or `membench.py` result file with no `memories_written` column
reads as no count, and a conversation CSV with no `ingest_errors` column reads
as no failed ingest: a summary's totals cannot be attributed to individual
questions.

An item unusable in either arm leaves both accuracy denominators. `excluded`
counts distinct excluded item keys, not the sum of the arms' error counts.
Each arm reports `expected`, `unfinished`, `broken`, `broken_share` and reason
counts. Its broken share uses the expected item count **before** exclusions.
A harness computes its report over the items the gate paired
(`GateResult.keys`), so the report and the verdict read the same rows.

`--gate-failure-limit` is the largest broken share an arm may have, from 0 to 1.
The default is **0.05 (5%) per arm**, printed with every result. A share exactly
at the limit is allowed; a share above it withholds the comparison. No value
allows an unfinished item or a pair with no usable item, and no flag overrides a
withheld verdict.

#### Failure-limit evidence

The default is a policy value. Stored outputs bracket it and do not fix it, and
it is not a calibrated guarantee of an unbiased comparison:

| Stored output                                                                                                                                                                               | Recorded failures                                                                    | Interpretation                                                                                                                                                           |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [Glossary curation](../../bench/results/glossary_dashboard_curation.jsonl)                                                                                                                  | 3/142 requests per arm (2.11%); 6/142 distinct pairs excluded (4.23%)                | HTTP errors, with one successful repeat for every affected question. Grouping the two repeats gives 0/71 questions with both attempts failed in each arm.                |
| [Parser downstream](../../bench/results/docparse_downstream.json)                                                                                                                           | Text-layer failed ingests affect 17/212 queries (8.02%); 5/54 documents fail (9.26%) | Query and document denominators differ. One failed document has no query. These are parser-capability failures, not evidence of a transient infrastructure failure rate. |
| [Conversation QA](../../bench/results/locomo_qa.summary.json), [long-memory QA](../../bench/results/longmemeval_s.csv), [multiple-choice QA](../../bench/results/membench_observation.json) | No recorded failures in the inspected outputs                                        | These establish examples with no recorded errors, not a failure-rate distribution.                                                                                       |

Five percent allows the sparse request failures in the glossary example when
each request is the comparison unit, while withholding a comparison with the
parser example's affected-query share. It caps broken items at one in twenty
per arm. Any limit between 2.11% and 8.02% separates those two examples, so
the observations bracket the value and do not determine it.

Do not pool these harnesses or substitute request failure rates for item rates
after majority voting. The parser data illustrates the effect of failed ingest
on a denominator; it does not change that harness's scoring contract. Likewise,
agent turn-budget exhaustion is an intended task outcome in the agent benchmark,
not an infrastructure-error sample for setting this limit.

The per-arm limit does not bound selection bias. Disjoint failures can exclude
up to 10% of the pairs when each arm loses 5%; the reported `excluded` count
shows that union. Failures concentrated on difficult questions can bias even a
smaller exclusion. The stored outputs hold too few runs with a known inventory
and item-level failure receipts to calibrate the limit for the judged harnesses.

Recompute the nonzero observations without provider calls:

```bash
.venv/bin/python - <<'PY'
import json
from collections import defaultdict
from pathlib import Path

root = Path("bench/results")
arms = defaultdict(list)
for line in (root / "glossary_dashboard_curation.jsonl").read_text().splitlines():
    row = json.loads(line)
    if "arm" in row:
        arms[row["arm"]].append(row)
for arm, rows in sorted(arms.items()):
    failures = sum(bool(row.get("error")) for row in rows)
    questions = defaultdict(list)
    for row in rows:
        questions[row["question"]].append(row)
    failed_items = sum(all(row.get("error") for row in rs) for rs in questions.values())
    print(arm, "failed requests", failures, "/", len(rows), "failed items", failed_items, "/", len(questions))
data = json.loads((root / "docparse_downstream.json").read_text())
for arm, states in sorted(data["states"].items()):
    failed = sum(states.get(q["file"]) not in ("ready", "partial") for q in data["queries"])
    print(arm, "queries with failed ingest", failed, "/", len(data["queries"]))
PY
```

#### Statistical verdict

`paired_gate` returns one of four verdicts. For a pair that passes run health it runs
the bootstrap over the arms' majority labels:

| Verdict      | Condition                                                                                                                           |
| ------------ | ----------------------------------------------------------------------------------------------------------------------------------- |
| `withheld`   | run health fails: an unfinished item, a broken share above `--gate-failure-limit`, or no usable item. No interval is computed       |
| `pass`       | the 95% lower bound clears `--gate-min-delta` (0 by default; a negative value is a non-inferiority gate)                            |
| `fail`       | the 95% upper bound is below the threshold                                                                                          |
| `unresolved` | the interval straddles it. Inside a measured null band (`--gate-band`) that is the noise floor; outside it the run is under-powered |

Items unstable within either arm's repeats are also reported as a stable-only pair.

Pass and fail read the interval alone. The reason of an unresolved verdict states the
delta and its distance from the threshold, `|delta − threshold|`, which is the number the
band is compared with: a delta of −2.5 against a threshold of −4 is 1.5 points from it.
Under a band passed as `--gate-band` the reason says whether that distance is inside or
outside the measured band. Under the default (`DEFAULT_BAND_PP` = 4.0 pp) it says the null
band was not measured for this run and sorts the distance as neither: the run needs
more items, or a measured band. A passed band equal to the default reads as the default.

**Measure your own band.** The default came from one harness and one reader. Run the same
configuration as arms A and B with `--repeats 3 --gate`, and pass the result's wider side
(`band_from_null`) as `--gate-band` on the real comparison. A withheld pair measures no
band.

### How wide the interval is

Width depends on how many paired items the arms disagree on, not only on n. These rows are
`paired_bootstrap` on fixed deltas (+1 = B right and A wrong, −1 the reverse, 0 = agree):

| n                    | Wins / ties / losses             | Mean delta | 95% interval      | Reading                                        |
| -------------------- | -------------------------------- | ---------- | ----------------- | ---------------------------------------------- |
| 60                   | 1 / 59 / 0                       | +1.7 pp    | +0.0 .. +5.0 pp   | One question; the bound does not clear zero    |
| 30                   | 2 / 26 / 2                       | 0          | −13.3 .. +13.3 pp | A same-config pair: a 13-point swing is inside |
| 60                   | 5 / 50 / 5                       | 0          | −10.0 .. +10.0 pp |                                                |
| 164                  | 13 / 138 / 13                    | 0          | −6.1 .. +6.1 pp   |                                                |
| 500                  | 40 / 420 / 40                    | 0          | −3.6 .. +3.6 pp   |                                                |
| 60                   | 6 / 52 / 2                       | +6.7 pp    | −1.7 .. +16.7 pp  | A "7-point gain" that is unresolved            |
| 60                   | 8 / 50 / 2                       | +10.0 pp   | +0.0 .. +20.0 pp  | The bound only reaches zero: not a pass        |
| 500                  | 40 / 440 / 20                    | +4.0 pp    | +1.0 .. +7.0 pp   | A smaller gain that passes because n is larger |
| 60, 6 clusters of 10 | 8 / 50 / 2, wins in two clusters | +10.0 pp   | +0.0 .. +30.0 pp  | Correlated items widen the interval            |

```bash
.venv/bin/python - <<'EOF'
from bench.bootstrap import paired_bootstrap
def row(w, t, l, clusters=None):
    d = [1.0] * w + [-1.0] * l + [0.0] * t
    print(paired_bootstrap(d, clusters).line(unit="pp", scale=100))
row(1, 59, 0); row(2, 26, 2); row(5, 50, 5); row(13, 138, 13); row(40, 420, 40)
row(6, 52, 2); row(8, 50, 2); row(40, 440, 20)
row(8, 50, 2, [f"c{i // 10}" for i in range(60)])
EOF
```

### Set sizes

Small sets cannot rank close arms.

| Set                                    | Size                         | One item is                       |
| -------------------------------------- | ---------------------------- | --------------------------------- |
| `synthetic_memory_qa.json`             | 15 questions                 | 6.7 points: catches collapse only |
| `code_intel_qa.jsonl` conceptual slice | 36 of 60 questions           | 2.8 points                        |
| Algorithm-gate fixtures                | 19 extraction, 2 graph cases | a smoke test                      |
| `code.ask` cache pairs                 | 42 paraphrase, 43 different  | more than 2 points                |

### Judge calibration

`bench/judge_calibration.py` measures the judge's true- and false-positive rates on the
probes. Observed accuracy is `TPR·p + FPR·(1−p)`, so a paired delta shrinks by Youden's
`J = TPR − FPR`. With `--judge-calibration <json>` the gate reports `Δ/J` and widens the
interval by the calibration set's own variance (delta method). A judge with `J ≤ 0`
carries no information; inputs pass through unchanged.

## Raw sessions vs extracted memory

`bench/raw_sessions.py` answers each LongMemEval-S and BEAM question with one bounded
agent loop per arm: over extracted memory (`extracted`), over the recorded sessions
(`raw_sessions`), over both (`both`), and through the plugin's own hooks and tool listing
(`shipped`). The gate reads `raw_sessions − extracted` against a margin: −3 pp on
LongMemEval-S and −5 pp on BEAM 500K. BEAM 100K is descriptive. `make
bench-raw-vs-extracted` runs the stages ([running](./running.md#raw-sessions-vs-extracted-memory)),
and `python -m bench.raw_sessions decide` reads their records against the
[decision rows](#raw-sessions-vs-extracted-memory-decision-rows).

The study is an internal decision tool, not a published comparison. One agent loop serves
every arm, and one model (`--model`) is the agent, the judge and every server LLM role, so
the judge grades its own model's answers; on LongMemEval the gate reads them through
[judge calibration](#judge-calibration-on-longmemeval). That instrument chooses between
Loom's own defaults; it does not rank Loom against other systems. Its numbers go to the
pull request that acts on the decision rows and not to [results](./results.md), and its
[coverage](./coverage.md) row stays Harness only.

### Fractional scores

BEAM grades an answer by its rubric: each rubric item scores 1, 0.5 or 0, and the answer
scores their mean. `paired_score_gate` takes these scores. An item enters as the mean of
its repeats' scores, and the interval is the paired, clustered bootstrap of the score
delta. Run health is read as for labels: a score is a judged run, a failed judge call an
errored one. Judge calibration does not apply, since its correction is defined for binary
labels.

### Few clusters

Questions about one BEAM chat move together, so BEAM clusters by chat: 35 chats at 500K
and 20 at 100K. Below 50 clusters (`FEW_CLUSTERS`) the percentile bootstrap undercovers,
so a pass or a fail stands only when the paired sign-flip test on the cluster means
confirms it, one-sided, with p below 0.025 (`SIGN_FLIP_ALPHA`). Otherwise the verdict
turns unresolved. The test is exact over every sign vector up to 16 clusters and a seeded
Monte Carlo of 20,000 vectors above that. The report prints the t interval of the cluster
means, `mean ± t(0.975, G − 1) · sd / √G`, beside the bootstrap. Five clusters can
confirm nothing: the smallest exact p is 1/32.

### The band at the gate's n

A second `raw_sessions` arm (`raw_sessions_aa`) on a sample of the items measures the
noise band (`band_from_null`). A half-width shrinks as 1/√n, so the gate reads the band
scaled to its own n: `band × √(n_AA / n_gate)`. The listing comparison runs on the A/A
sample's n and reads the band unscaled. A plan with no A/A sample, such as the pilot,
reads the 4 pp default.

### Both against each single arm

"Both clearly best" is two gates, `both − extracted` and `both − raw_sessions`, each at a
margin of 0, and both lower bounds must clear 0. Comparing `both` with whichever single
arm scored higher would pick the comparison after seeing the result.

### The scale gap

"Gap widens with scale" compares the gate's delta at BEAM 500K with the one at BEAM 100K.
The two scales hold different chats, so the samples are independent:
`two_sample_cluster_bootstrap` resamples chats within each scale, never from the pooled
set, and takes the difference of the two mean deltas (10,000 resamples, seed 7). With 20
and 35 chats the percentile interval undercovers, so `decide` also reads the Welch t
interval of the two sets of chat means, and the row holds only when both upper bounds are
below 0.

### Judge calibration on LongMemEval

A LongMemEval run calibrates its judge on probes built from the planned items, 100
known-correct and up to 100 known-wrong (seed 7), and reports the gate as `Δ/J` with the widened interval, as in
[judge calibration](#judge-calibration). A calibration with no positive or no negative
probe is dropped, and the gate reads uncalibrated.

### Cache cost, modelled and observed

Each turn records the API's own usage, and `observed_usd` prices it with the cache reads
and writes it reports. A cache hit depends on what ran just before on the same key, so the
arms are compared on `modelled_usd`: each request reads the prefix the request before it
wrote and writes the rest at the 5-minute rate, a single request is uncached, and a prefix
below the model's cache minimum is neither written nor read. The report prints both. The
decision rows that ask which arm is cheaper read tokens per question, build tokens per
namespace / Q plus loop tokens, at Q = 1 and Q = 10.

### Tool results as the model reads them

An arm's tool result is the lean rendering an MCP client gets
(`server.transport.lean_results`), with diagnostic keys and empty values dropped. A
result over 12,000 characters, about 4,000 tokens, is cut to fit: a JSON object keeps
the leading items of its largest list and counts the rest in `truncated_items`, and other
text ends with a marker saying how much was cut. Every arm reads its results under the
same cap.

## Raw sessions vs extracted memory: decision rows

`python -m bench.raw_sessions decide` prints each QA row whose condition holds, with what
changes and the evidence it read, then the rows it could not decide (a record that lacks
an input) and the rows that did not match. A row that moves a default also names the
surface measured. A gate condition reads the verdict in its record, so a few-cluster
verdict the sign-flip test did not confirm is unresolved here too. Each plan pins a hash of
these rows and the thresholds their conditions compare against; a paid run refuses a plan
written under other rows, and `decide` a record planned under them, so the rows cannot
change once the results are known.

| Row                                 | Condition                                                                                                                                                                                         | What changes in Loom                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Raw is as good and cheaper          | The LongMemEval-S gate passes at −3 pp and the BEAM 500K gate at −5 pp, raw sessions cost fewer tokens per question at every Q ≤ 10, and the lower bound of `shipped − both` is at or above −5 pp | The install question defaults to recording on for the user's own namespaces. Plugin extraction narrows to standing rules and decisions and stops extracting episodic facts. The `loom_search` and `context.pack` conversation legs stay on by default; in a shared namespace they serve the caller's own sessions unless recording is on, with a one-time notice and attribution on every hit. `cost.summary` extraction spend per session tracks the effect. |
| Raw is as good but dearer or slower | Both gates pass as above, and raw sessions cost more tokens per question at some Q ≤ 10 or their p95 question time on the tail items is more than twice extracted's                               | No default change. Session recall stays on the explicit and history-cue path.                                                                                                                                                                                                                                                                                                                                                                                 |
| Both clearly best                   | On LongMemEval-S the lower bounds of `both − extracted` and `both − raw_sessions` are both above 0                                                                                                | Keep extraction and turn hits together. The history-cue hook pass becomes an any-prompt pass when `shipped` confirms the gain. Recording is still asked only through the install question.                                                                                                                                                                                                                                                                    |
| Raw clearly worse                   | The LongMemEval-S gate fails: its upper bound is below −3 pp                                                                                                                                      | Extraction stays the default. A question type where raw sessions win (lower bound above 0) becomes a routing rule: `phrase` and identifiers go to the lexical leg. Otherwise turn hits stay on the history-cue path only.                                                                                                                                                                                                                                     |
| Gap widens with scale               | On BEAM, Δ(500K) − Δ(100K) is below 0, and both its bootstrap upper bound (chats resampled within each scale) and its Welch t upper bound are below 0                                             | Extraction stays on for long-lived and shared namespaces even when "Raw is as good and cheaper" holds.                                                                                                                                                                                                                                                                                                                                                        |
| Surface loses the value             | On LongMemEval-S the upper bound of `shipped − both` is below −5 pp                                                                                                                               | No default change. Fix the surface first (hook gate, `answer_first`, `loom_search` description), then run only `shipped` again, without re-ingesting.                                                                                                                                                                                                                                                                                                         |
| Listing wins                        | The lower bound of `shipped_listed − shipped` on the listing items is above the A/A band, and op planning loses no tool accuracy on the existing tasks when `conversation.search` is listed       | List `conversation.search` in the `coding` and `core` toolsets, with its measured token cost and a raised listing ceiling. Otherwise it stays unlisted.                                                                                                                                                                                                                                                                                                       |
| Unresolved                          | The LongMemEval-S or the BEAM 500K interval straddles its margin                                                                                                                                  | No default change. Add BEAM 1M; never run the same design again.                                                                                                                                                                                                                                                                                                                                                                                              |

### Corrections rows

The Harbor corrections study (`corrections report`) reads these. Its verdicts come from
`bench.session_ab.metric_verdicts` against `no-loom`. With one repository profile it
prints `single repository: descriptive only` in place of any row. Its numbers stay
internal too and do not go to [results](./results.md).

| Row                                                           | Condition                                                                                                                                            | What changes in Loom                                                                                                                      |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| Memory cuts repeat corrections                                | On both repositories, `session-memory` or `both` reads `reduces` on repeat corrections                                                               | Corrections become the headline coding metric beside cost and time, and the capture defaults that won stay.                               |
| `session-memory` cuts corrections, `recording-only` does not  | `session-memory` reads `reduces` on corrections against `no-loom` and against `recording-only`; whether the QA arms tie is read from `decide`        | Extraction earns its cost by serving rules proactively, and plugin extraction narrows to standing rules and decisions.                    |
| No memory arm cuts corrections                                | No Loom arm reads `reduces` on corrections, and every Loom arm's gain is bounded below the minimal effect                                            | No default change. Capture precision and repository instructions become the priority.                                                     |
| Stale-rule corrections > 0                                    | A Loom arm makes more stale-rule corrections than `no-loom` over the tasks that tested the new rule in both series                                   | The rule-replacement fixture becomes a blocking gate for capture changes.                                                                 |
| Primer or Loom-initiated cost grows with no fewer corrections | A Loom arm that does not reduce corrections injects more tokens or starts more Loom turns over tasks 5–8 than over tasks 1–4 (t lower bound above 0) | The session-start budget is cut for that arm's surface.                                                                                   |
| Unresolved                                                    | No arm reduces corrections, and some arm's gain interval still reaches the minimal effect or has too few pairs                                       | No default change. Here the owner may add repeats through a relaunch with a raised --repeats; that is a second look at the same question. |

## Read surface against per-system tools

`bench/read_surface.py` asks whether an agent answers as well, and for less, through
Loom's read tools as through the per-system tools it calls today. A cohort is one
population of agents or answer apps, described in a cohort file: how its client mounts
Loom (endpoint query, headers and tool-name prefix), the Loom listing its client fetched,
the listing it mounts at cutover, its per-system tools with their kinds (read, write or
lookup), and the recordings that serve them. The arms:

| Arm  | Tools                                                                                                                                                                              |
| ---- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `a0` | The per-system tools as deployed, served from recordings                                                                                                                           |
| `a5` | `a0` with the client's techniques: tool search over at most 5 main tools, a parallel-call instruction and a programmatic reduce path, each recorded or named omitted with a reason |
| `b`  | The cohort's recorded Loom listing plus the per-system write and lookup tools it keeps (its residual tools), with the same techniques as `a5`                                      |
| `aa` | `b` again on 20% of the items, to measure the noise band                                                                                                                           |

Every arm reads one system prompt, then its tool-surface text: the cohort's description
of its per-system tools for `a0` and `a5`, the listing's instructions for `b` and `aa`.
Every arm but `a0` adds the parallel-call instruction where the cohort records one.

**Items and strata.** Each item names its cohort and one stratum: `single_fact`,
`cross_source`, `live_investigation`, `precedent`, `identifier` or `no_answer`. It carries
a gold record (an answer, nuggets or `no_answer`, and its evidence, each with a source
URI), a bootstrap cluster and the number of links the question walks. An item without a
gold record, such as an identifier question, is not judged. An item id is a declared id
of at most 64 characters, so each trial's `<run>:<item>:<arm>:<trial>` id stays one.

**Hold-out.** Each stratum's items take a seeded order, and its first 30%, rounded up, are
frozen as the hold-out.

**Margins and the judged-set size.** A plan states its non-inferiority margin in points,
7 or 5 for the tighter claim, and has no default. A judge's errors shrink a paired delta
by its Youden J, so a weaker judge needs more judged questions:
`ceil(12250 / (margin² · J²))`, 250 at 7 points and 490 at 5 with a perfect judge
(`judged_set_size` in `bench/_gate.py`, computed exactly). No gate runs under a judge
whose J is below 0.6 (`JUDGE_J_FLOOR`). With `--judge-j` the plan records the size the
gate needs. Every judged gate gives one of the four verdicts of
[the verdict](#the-verdict) (`Verdict` in `bench/_gate.py`).

**The listing hash.** A listing's hash is sha256 over `{name, description,
input_schema}` per tool, in listing order, as canonical JSON (sorted keys, no whitespace,
UTF-8), over the names the server listed, before any client prefix
(`definition_sha256` in `bench/agent_arms.py`). It reads the MCP form (`inputSchema`) and
the model-tool form (`input_schema`) alike. Arm B's hash covers the recorded listing
followed by the residual tools.

**What the plan pins.** The model, its effort and the loop limits, the system prompt,
the items (by a hash of their records, gold included), the strata, the hold-out and the
A/A sample, the arms and trials, the margin, the judge (the `longmemeval` judge under
`--judge-model`), the budget against the high estimate, and per cohort the recorded,
cutover and per-system listings, the residual tools, arm B's tools and which of them are
offered before a tool search, the surface text, the recordings file, the A5 record, the
hash of each arm's system prompt and the number of planned items. The instruction is
pinned by its hash and length, not its text.

**Refusals.** `plan` writes no plan, and `check` lets no run start, while any of these
holds. Every line prints together, and the exit code is 2.

- No margin, or no budget.
- A model the price table lacks, or a high estimate above the budget.
- An item id that is not a declared id of at most 64 characters, or no item left once
  the strata and the cohort file are applied.
- Arm B's recorded listing differs from the listing the cohort mounts at cutover. The line
  names the cohort, both listings and the tools that moved.
- An A5 record without its tool-search configuration, instruction or reduce path, unless
  it names that technique omitted with a reason; more than 5 main tools, or a main tool
  that is not a per-system tool; a reduce path whose tool type is not a dated
  code-execution type.
- A judge J below 0.6.
- At `check` only: a plan flag given with another value than the plan's; any entry that
  comes out otherwise when the plan is composed again from its own arguments at this
  checkout and on these inputs (a hand edit, or a changed prompt, price, item, listing,
  recording or A5 record); arm B's tools other than the recorded listing plus the residual
  tools; and with `--base-url`, a cohort whose client fetches another listing than the
  recorded one, or whose fetch fails. The refusals above apply to the plan's own entries.

**The run.** `run` checks the plan as `check --base-url` does, then refuses before any
model request unless the bench server's request ledger records each call's prompt and
tool-call ids, the token names its org, and every cohort's recordings load. Without
`--paid` it prints the estimate and stops. A trial is one loop of one arm on one item
under the plan's loop limits:

- A per-system tool answers from its recording, after the recorded latency. A recording
  is keyed by the tool and its arguments, with empty values dropped and strings
  normalised; two recordings that answer one request differently refuse the run.
- Each Loom call declares the trial's prompt id `<run>:<item>:<arm>:<trial>` and its
  tool_use id in `params._meta.loom`, so the server's ledger row carries both.
- A reduce path offers the provider's code-execution tool. A call made by the model's
  code is answered with tool results alone, in the container the reply named. A turn the
  provider paused is sent back as it is, and the next request resumes it.
- Each trial reserves its high estimate on the spend ledger before it starts and settles
  its observed cost when it ends. A reservation the cap refuses stops the scheduling.

**Broken runs.** A trial is a broken run when the recordings lack one of its calls, a
Loom call never reached the server, a model request failed after its retries, or its code
kept calling tools, or the provider kept pausing its turn, past the turn cap. So is a trial the label judge could not grade after
its retries. A broken run stays out of its arm's checks and scores; its proof names it
with the reason.

**Proofs.** Before any score prints, `run` proves each (cohort, arm) from its requests as
sent, its calls and its ledger rows, never from a reply. A proof fails, and its arm prints
no number, when:

- a request's system prompt differs from the arm's planned prompt, so a missing
  instruction fails `a5` and `b`;
- the first request offers other tools than planned, a later request drops one of them,
  or a tool no tool search loaded is offered or called;
- the cohort records a reduce path and no trial's code called a tool;
- in `a0` or `a5`, a Loom tool is called, or a ledger row carries the trial's prompt id;
- in `b` or `aa`: the tool definitions the runner built differ from the plan's arm B
  tools, a per-system read tool is called, a Loom call that reached the server owns no
  ledger row, several, or one outside the corpus namespace, a ledger row has no call in
  the transcript, or the ledger read hit its cap.

Residual write and lookup calls, Loom writes the dispatcher refused before sending, and
tool searches are counted apart beside the proof; none of them fails it.

**Labels and rows.** The label judge is the `longmemeval` judge under the plan's judge
model. It grades only trials of proved arms that are not broken and whose item has a
gold record. It also grades up to 100 known-correct answers (each item's own gold) and,
for each, a known-wrong one: another item's gold in the same stratum, where neither
normalised text contains the other. Its TPR and FPR on them go to `calibration.json`, which `--judge-calibration`
reads. Each trial's row holds:

- its measured tokens, split by decomposition component, and its cost;
- its tool calls and turns, the time to the first result that holds a gold source URI,
  and the slowest call of each turn, summed;
- the calls a per-system tool answered, and the Loom cost from its ledger rows;
- its label, and whether its arm could reach the gold evidence. A selection error is
  evidence in reach that no call addressed.

The model cost counts tokens only: a reduce path's container time is not priced.

**The run folder.** `plan.json` (a copy), `trials.jsonl`, `transcripts/`,
`ledger.jsonl`, `proofs.json`, `rows.jsonl`, `aa_rows.jsonl`, `calibration.json` and
`spend.jsonl` (`RUN_FILES` in `bench/goal_records.py`). A proof can be computed again
from the plan, the trials and the ledger rows alone.

## The measured-goal report

`bench/goal_report.py` reads a finished replay and a deployment's saved records and writes
one report: what the read surface costs and saves against each cohort's per-system tools,
and the verdicts the decision rule allows. It reads only the stored records a manifest
names, each checked against its sha256, and calls no server and no provider
([running it](./running.md#measured-goal-report)).

**Records.** The trace decomposition (`components.json` from
[`bench/trace_decompose.py`](#trace-decomposition)) and the read-surface run folder (the
plan, the rows, the A/A rows, the proofs and the label judge's calibration). After a
cutover it adds the held-back window, owner exceptions, cutover dates, saved counts of
live legs and of stale hits, Loom's background cost, the turn roll-up, a stored baseline
report and per-class recall. A report is a `baseline`, `replay` or `after_cutover` step,
dated by the step and never by a wall clock. A `baseline` prints the decomposition, the
lever caps and, when it has a run folder, each cohort's A0 figures: means per question
and the p50 and p95 of each time. It prints no B column, no verdict and no sentence.

**Cohorts.** The plan says whether a cohort is guarded (a cohort the cutover guard
holds) or an answer app. The main cohorts are the fewest that carry 80% of the
decomposition's spend, and there are none while a cohort's spend is unknown. A main
cohort with fewer than 30 units is reported and not gated.

**Statistics.** Each measure compares B with A0 and with A5 over the questions both arms
answered, with a 95% interval from a bootstrap over the items' clusters. A question
enters only when both arms have an ok trial with a value; the rest are counted by reason,
never filled in. The answer-quality gate reads run health over every question a row shows
is judged, by a label, gold evidence or a judge failure: a question broken in both arms
counts in each arm's broken share, and one left without a label reads unfinished and
withholds the gate. A question without gold evidence whose every trial broke before the
judge in both arms shows none of the three, so it leaves both broken shares.

| Measure                                | Statistic                                                                                                                                                                                                                 |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| tokens per question                    | The mean paired log ratio of B over A, printed as a ratio. A pair with 0 on a side leaves the comparison and is counted.                                                                                                  |
| tool definitions                       | The same over definition tokens per model call, with each arm's p50, p95 and tools offered.                                                                                                                               |
| calls and turns                        | B − A paired differences of tool calls, model calls and tool calls per turn.                                                                                                                                              |
| time to first evidence, time to answer | The mean paired log ratio, each arm's p50 and p95, and p95(B) ÷ p95(A) with a bootstrap of that ratio itself. Time to first evidence reads only the questions with gold evidence.                                         |
| answer quality                         | The paired gate on majority labels over the trials, under the A/A arm's band scaled from its n to the gate's by √(n_AA ÷ n).                                                                                              |
| cost-of-pass                           | (model cost + Loom cost) ÷ correct trials, as ln(B) − ln(A) by a bootstrap of the statistic. A resample with no correct trial in an arm is undefined; with more than 1% of resamples undefined, the cell is not measured. |
| upstream calls                         | B − A paired difference of per-system calls.                                                                                                                                                                              |
| selection errors                       | Each arm's share of questions with evidence in reach that no call addressed, and the paired difference.                                                                                                                   |
| Loom-side cost                         | B − A paired difference of ledger cost; B's includes Loom's background cost per question unless it is modelled.                                                                                                           |
| cost per answer                        | Each arm's mean spend per trial, for an answer app.                                                                                                                                                                       |

Every figure carries its basis: measured, estimated or modelled. A modelled figure prints
under "Modelled, not results" and never as a result. An arm whose proof failed prints no
number, and an ablation whose guard refused more than 5% of its questions prints "not
interpretable".

**The held-back comparison.** After a cutover, a guarded main cohort that can split its
traffic keeps a randomized share of its conversations or runs on A0. The comparison heads
the cohort's section, before the replay's measures. B against the held-back A0 arm is
the ratio of the arms' unit means, on each unit's token cost (a cost-weighted mean of
tokens per question) and on its time to answer. The two arms hold different units, so
nothing pairs them: each resample draws each arm's units from that arm alone. Drawing
from the pooled units would mix the arms and estimate no ratio. An arm under 30 units
prints its mean and gives no bound, and the guard then reads the replay's bounds alone.

**The cutover guard.** B's upper bounds against A0 on tokens per question and on time to
answer, from the replay and, when the held-back comparison gates, from it too. The guard
fails when a bound is not below 1, and a missing bound holds the cohort.

**Addressable share.** The share of B's tokens and time the levers can still cut, from
the ablation arms against B on the questions both answered and the decomposition's
shares: `compaction = 1 − tool results(B) ÷ tool results(b_snippet)`,
`turn_cut = 1 − tool turns(B) ÷ tool turns(b_rank)`, and
`critical_cut = 1 − critical-path tool time(B) ÷ critical-path tool time(b_fanout)`,
weighted as
`tool_results · compaction + (output + history) · turn_cut + index_tool_time · critical_cut`.
It is not measured unless all three arms ran, proved and are interpretable.

**Verdict sentences.** Each gated guarded main cohort gets the first cost sentence that
applies and one time sentence; upper bounds decide, and a point estimate decides nothing.
An answer app gets the answer-quality verdict against A0 and no sentence.

| Cost | Sentence                                                                                                                                                                                                                                                 |
| ---- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1    | Quality was not shown non-inferior (`fail`, `unresolved` or `withheld`): no saving is claimed.                                                                                                                                                           |
| 2    | Tokens per question or time to answer is not below A0 (the B/A0 upper bound on tokens per question or time to answer is not below 1): the cohort's cutover is held until a lever closes the gap or the owner records a named exception with the figures. |
| 3    | Tokens and time to answer are below A0 and cost-of-pass is at least 15% lower than A5 at non-inferior quality: the saving is claimed.                                                                                                                    |
| 4    | Tokens and time to answer are below A0, and cost-of-pass is less than 15% below A5: the migration is justified on governance, one credential boundary, erasure and quality.                                                                              |

| Time | Sentence                                                                          |
| ---- | --------------------------------------------------------------------------------- |
| 1    | Time saving claimed: the upper bound of B/A5 time to answer is below 1.           |
| 2    | No time saving; within the 1.1× non-inferiority guard.                            |
| 3    | Slower: B's p95 time to answer passes 1.1 × A5; no claim is made for this cohort. |

Sentence 3 reads B's cost-of-pass upper bound against A5 at or below 0.85; time sentence 2
reads the upper bound of the p95 ratio at or below 1.1. Every time sentence, the first
included, needs the upper bounds of both the mean ratio and the p95 ratio of time to
answer against A5, and the plan's `time_sd_log_ratio`; the lint withholds one without
them (`time_verdict_basis`).

**The decision rule** (`RULES` in `bench/goal_report.py`, not a setting):

| Constant                          | Value                                                           |
| --------------------------------- | --------------------------------------------------------------- |
| Non-inferiority margin            | 7 or 5 points, as the plan states                               |
| Judged trials                     | 3 per question                                                  |
| Judge J floor                     | 0.6                                                             |
| Saving                            | cost-of-pass at least 15% below A5                              |
| p95 guard                         | 1.1 × A5                                                        |
| Units to gate                     | 30, for a cohort and for each held-back arm                     |
| Main cohorts                      | the fewest carrying 80% of spend                                |
| Decomposition age                 | at most 14 days before the step                                 |
| Ablation guard refusals           | at most 5% of the arm's questions                               |
| Paired timings for a time verdict | ⌈2.8² · sd² ÷ ln(1.1)²⌉, sd from the plan's `time_sd_log_ratio` |
| Bootstrap                         | 10,000 resamples, seed 7                                        |

**The lint.** An error withholds the verdicts it names, or every verdict of its cohort
when it names none. The verdict reads `withheld (<code>)`, its sentence becomes
`No verdict: <message>`, a withheld answer-quality verdict takes its cell with it, and
the command exits 1. A notice withholds nothing. `--check` lints the stored report.json
as well, so a hand edit is named by the rule it breaks.

| Code                         | Rule                                                                                                                                              |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `basis_missing`              | A figure without a measured, estimated or modelled basis.                                                                                         |
| `modelled_as_result`         | A modelled figure in a result column, such as a modelled model cost feeding cost-of-pass.                                                         |
| `judged_set_small`           | An answer-quality verdict on fewer judged questions than `judged_set_size(J, margin)`.                                                            |
| `margin_off_rule`            | A plan margin outside 7 and 5, or a verdict read at another margin than the plan's.                                                               |
| `trials_off_rule`            | A plan with other than 3 trials, or an arm judged fewer times on a compared question.                                                             |
| `judge_floor`                | No judge J, or one below 0.6: no answer-quality gate runs.                                                                                        |
| `time_verdict_basis`         | A time verdict without both time statistics and the p95 bound against A5, the plan's spread, enough paired timings, or a guarded cohort.          |
| `listing_mismatch`           | An arm B row or proof on another listing than the plan's for its cohort.                                                                          |
| `a5_incomplete`              | A cost or time verdict against an A5 whose plan record lacks a technique without naming it omitted, or whose proof failed.                        |
| `first_evidence_definitions` | A time-to-first-evidence comparison whose sides differ in definition, or where a side is a proxy.                                                 |
| `tokens_estimated`           | Tokens per question estimated on a side, in the replay or before and after the cutover.                                                           |
| `guard_missing`              | A cost verdict without every upper bound the guard reads, a cost verdict for a cohort that is not guarded, or a gated guarded cohort without one. |
| `claim_after_failed_guard`   | Cost sentence 3 or 4 for a cohort whose guard failed.                                                                                             |
| `cutover_without_exception`  | A recorded cutover of a cohort whose guard failed, without an owner exception that carries figures.                                               |
| `decomposition_stale`        | A verdict on a decomposition window that ended more than 14 days before the step.                                                                 |
| `no_held_back`               | After a cutover, a gated guarded cohort that can split its traffic without a held-back window, or with an arm of no unit.                         |
| `window_change`              | A main cohort's window holding more than one model or prompt version, or recording none.                                                          |
| `baseline_missing`           | Cost sentence 3 or 4 without a stored baseline report dated before the step.                                                                      |
| `addressable_exceeded`       | Cost sentence 3 with a tokens-per-question cut beyond the addressable share, or with the share not measured.                                      |
| `proof_failed`               | A score printed for an arm whose proof failed.                                                                                                    |
| `cohort_small`               | Notice: a guarded main cohort, or a held-back arm, under 30 units, reported and not gated.                                                        |

**Triggers.** Each reads met, not met or not measurable, with its figure:

| Trigger                        | Met when                                                                                            | Floor                                                    |
| ------------------------------ | --------------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| dependent-chain share          | Dependent-chain turns are at least 20% of a main cohort's live-query turns.                         | 200 live-query turns                                     |
| selection or multi-hop failure | Selection errors have a lower bound of at least 10%, or multi-hop questions fail at least 15%.      | 250 judged questions; 50 multi-hop for the second        |
| linked multi-hop failure       | Linked multi-hop questions fail at least 15% of the time.                                           | 50 linked multi-hop and 200 single-hop                   |
| semantic-class recall          | Semantic-class recall@10 gains at least 3 points while the identifier class stays non-inferior.     | 300 queries per class                                    |
| batched-query saving           | An arm that batches its queries cuts calls, turns or tokens per question by at least 10% against B. | the paired questions a 10% cut at the arm's spread needs |
| table-default quality          | B with the table format by default is non-inferior to B in answer quality, with a passing proof.    | the judged set and three trials of each question         |

The table-default gate reads B only in the cohorts where the table arm ran and proved.

**After the cutover.** The fallback rate per integration and week, where a nonzero week
prints a line that reopens that integration's cutover; upstream calls per question, the
per-system calls from the decomposition beside the live legs per question,
deployment-wide; the share of live legs skipped for identity, deployment-wide, where a leg
skipped as another person's source (`skipped:owner`) counts with `skipped:identity`; the
stale-hit rate of a sample of cited hits read again fresh; Loom's background cost per
question; the turn roll-up's estimates, for trend only; and the decomposition before and
after the cutover against the stored baseline report. Each saved count prints the UTC days
its window covers. Live legs per question divide the legs of one window by the
decomposition's questions, so they print only when the two windows cover the same UTC
days, and otherwise read not measured with both windows.

## When two numbers compare

All of these must match. If one differs, label the comparison non-comparable.

| Must match                | Why                                                                                         |
| ------------------------- | ------------------------------------------------------------------------------------------- |
| Axis                      | Recall@K and judged accuracy are different metrics                                          |
| Reader and judge          | A stronger reader moves reasoning-heavy categories; a different judge moves labels          |
| Dataset split and slice   | LongMemEval oracle vs S, LoCoMo categories 1–4 vs 1–5, a lane vs the whole file             |
| Search mode               | The unpinned default is `LOOM_MEMORY_SEARCH_DEFAULT_MODE`; another mode is an ablation      |
| Embedder and server build | An embedder swap moves the whole similarity scale; `quality.py`'s `.meta.json` records both |
| Index revision (code)     | `code_intel_qa.py` names the `as_of.commit` that served the answers and the stale count     |
| Crediting                 | A `--credit` run reinforces what it reads                                                   |
| Accuracy denominator      | Leaving abstentions out flatters an arm that abstains more                                  |

**Abstentions.** The judged gate counts an abstention as wrong. `route_replay.py` reports
both: `accuracy` = correct / (correct + wrong), and `accuracy_abstain_wrong` = correct /
(correct + wrong + abstained), the gate's denominator. Errored asks are out of both, and
an abstention on a question that was never to be judged, because judging is off or the
question has no reference, is out of the second as it is out of the gate. Quote the one
the verdict reads, and name it.

**Upper bounds and placebos.** Mined code lanes run against an index that contains every
fix (`fix_in_index` on each ablation task): quote paired deltas, not absolutes. Recall
that does not beat `placebo@5` / `placebo@10` is pool coverage. A tiny set makes the
placebo trivially strong. A set most arms score near the ceiling on cannot separate them;
read per-category results and the stable-only pair.

## Fake providers make scores meaningless

CI runs `LOOM_EMBEDDING_MODEL=fake-ngram-1024` and `LOOM_LLM_PROVIDER=fake`; the stock
`.env` of a checkout and of the released stack embeds with `local` and keeps
the fake LLM. The fake embedder (`server/embedding/fake.py`) hashes character
trigrams into buckets, so similarity tracks spelling, not meaning. The fake LLM
(`server/llm/fake.py`) returns shaped JSON keyed off an anchor phrase, so pipelines run
without extracting anything real. Under them:

- recall measures string overlap between question and stored text;
- extraction benches measure the fake's output, not the prompt;
- the similarity gates use their scalar defaults, because adaptive calibration skips fake
  embedders.

A green gate on fake embeddings is worse than no gate: it reports safety that was never
measured. So `make bench-quality-gate` and `make bench-code-intel` are not in CI
(enforcing them needs a paid provider secret), and CI runs only the pure scoring code
(`pytest bench`) and the gate functions' unit tests (`quality.gate`: the boundary passes,
0/0 fails). Set `LOOM_REQUIRE_REAL_PROVIDERS=true` on a bench server so a fake
provider or a key-less LLM makes `/v1/health` report `degraded` before you spend a run.

## Reproducibility controls

| Control                    | Mechanism                                                                                                                                                                          |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Deterministic resampling   | `paired_bootstrap` and `paired_gate` are deterministic under `seed`; the gate records `resamples` and `seed`                                                                       |
| Deterministic samples      | Sample flags take a seed (`musique.py --seed`, `judge_calibration.py`, mined-lane samples)                                                                                         |
| Recorded server instrument | `quality.py` writes a `.meta.json` with `embedding_model`, `embedding_dim`, `llm_model`, `llm_provider`, `build_commit` from `/v1/health`; `code_intel_qa.py` names `as_of.commit` |
| Pinned scope               | Search harnesses send `namespace_scope: "this"`, so rows from other readable namespaces never enter the window. Ad-hoc probes must too                                             |
| Evaluation reads           | `measurement_fields()` sends `auto_touch: false` / `reinforce: false`; `--credit` opts in; on a namespace read before, pass `reinforcement_weight: 0` or use fresh rows            |
| Fresh namespaces           | One throwaway namespace per item or conversation, erased at the end                                                                                                                |
| Warm-up                    | `search_latency.py --warm 1` discards the first call per query, so embedding-cache misses do not count as retrieval                                                                |
| Token lifetime             | Mint a token that outlives the run ([running](./running.md))                                                                                                                       |

### Bench namespaces

Harnesses that seed data create throwaway namespaces (`lme-…`, `locomo-…`, `mab-…`,
`qabench-…`; new harnesses use `bench-`). `bench/bench_namespaces.py`:

- registers each before its first write with `traffic_class = "bench"`, `kind = "bench"`
  and `capture_generation_io = True` (default);
- runs the work inside `erase_on_exit`, which erases the minted names, at most 50 per
  `erasure.request`, when the run ends, fails or is interrupted, so no request waits on
  more than 50 namespaces. The body sets `external: false`, so no external backend is
  touched;
- with `--keep-namespaces`, keeps them for a later re-score (`--namespaces-json`) and
  registers them `kind = "memory"` so the idle collector leaves them.

Erasure needs an org-admin token. `bench/raw_sessions.py` instead erases each namespace
with an erasure of its own (scope `namespace`), which admin on that namespace may request.
On a refusal the harness logs the `loom namespaces-gc` command. The `namespace_gc` worker
purges idle `kind = bench` namespaces after `LOOM_NAMESPACE_GC_IDLE_HOURS`, and minted
names start with a prefix in `LOOM_NAMESPACE_BENCH_PREFIXES`, so aborted runs are found
too.

### HTTP policy

Harnesses post through `bench/_http.py` (`post` / `apost` return the response,
`post_json` / `apost_json` the body):

| Response                                      | Policy                                                                                                         |
| --------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| 429                                           | waits out `Retry-After` (1 s when absent, clamped to 0.2–60 s) and retries; a wait does not use the 5xx budget |
| 5xx                                           | retried with a `0.5 × 2^n` s backoff until `attempts` requests have been sent                                  |
| any other status ≥ 400, or the last 429 / 5xx | raises `httpx.HTTPStatusError` with the start of the body                                                      |
| transport error                               | propagates; a harness that rides out a restart keeps its own loop                                              |

`post`, `apost`, `post_json` and `apost_json` take `headers`, sent with the request. The
bearer header comes from `token` alone: a key that is `authorization` in any letter case
raises `ValueError`.

## Sources of bias

| Source                   | Effect                                                                             | Mitigation in the code                                                                                                                  |
| ------------------------ | ---------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| Author-written sets      | The people tuning the system wrote the synthetic set and chose its threshold on it | Keep it a smoke gate; decide rankings on public or use-labelled sets                                                                    |
| Lenient substring gold   | A verbose excerpt can contain a gold word by accident                              | MRR, rank@1 and precision@K beside recall                                                                                               |
| Upper-bound code lanes   | The index already contains every fix                                               | Header warnings, `fix_in_index`; quote paired deltas only                                                                               |
| Model-authored gold      | The third-party code-search labels were written and checked by models              | `secondary` paths never credited; paired reading only                                                                                   |
| Labels by use            | A relied-on set contains only what the current ranking surfaced                    | Paired sweep on the bootstrap bound; one source among several                                                                           |
| Judge leniency           | An LLM judge passes topical-but-wrong answers at some rate                         | `judge_calibration.py` TPR/FPR, `--second-judge-model`                                                                                  |
| Judge and reader drift   | A provider revision behind a pinned name changes labels                            | Pinned snapshots where the dataset names one; run both arms together                                                                    |
| Self-reinforcement       | Crediting reads reinforce what the next pass ranks                                 | Evaluation reads by default                                                                                                             |
| Excluded errors          | If failures cluster on hard items, the ratio rises                                 | Error counts printed; the gate prints the excluded count and withholds above `--gate-failure-limit`; `quality.py` aborts on any failure |
| Leakage in agent benches | An agent finds the fix through the network or git history                          | The ablation's exclusion ledger drops such cells, fail-closed                                                                           |
| Saturation               | Categories most systems ace cannot rank arms                                       | Per-category results; the stable-only pair                                                                                              |
| Harness parity           | External testbeds wrap every query in their own template for every method          | The adapters keep that parity                                                                                                           |

## Source entry points

- `bench/_gate.py`: `paired_gate`, `RunHealth`, `WithheldResult`, `printed_lines`,
  `verdict_for`, `majority_label`, `flip_rate`, `JudgeCalibration`,
  `measurement_fields`, `add_gate_arguments`.
- `bench/bootstrap.py`: `paired_bootstrap`, `cluster_of_path`, `paired_sign_flip`,
  `t_interval`, `two_sample_cluster_bootstrap`, `welch_t_interval`.
- `bench/raw_sessions.py`: `analyse`, `stage_check`, `decide`, `DECISION_RULES`.
- `bench/judge_calibration.py`: `build_probes`.
- `bench/judge_configs.py`: `REGISTRY`, `NOT_A_JUDGE`, `config_of`, `fingerprint_of`;
  `server/observability/judge_trust.py`: `JudgeConfig`, `fingerprint`.
- `bench/bench_namespaces.py`: `register_body`, `erase_on_exit`, `erase_on_exit_sync`.
- `bench/failure_taxonomy.py`: `classify_answer_failure`.
- `bench/answer_scoring.py`: `token_f1`, `bleu1`, `rouge_l`, `cohen_kappa`.
- `bench/agent_command.py`: `build_request`, `parse_reply`, `child_environment`,
  `run_command` ([run an agent as a command](./running.md#run-an-agent-as-a-command)).
- Tests: `tests/unit/test_bench_gate.py`, `test_bench_run_health_harnesses.py`,
  `test_bench_bootstrap.py`, `test_bench_judge_calibration.py`,
  `test_bench_namespaces.py`, `test_bench_failure_taxonomy.py`,
  `test_answer_scoring.py`, `test_bench_gate_help_renders.py`,
  `test_bench_agent_command.py`, `test_bench_raw_sessions.py`,
  `test_bench_make_target.py`.

## Related

- [Running](./running.md) and [results](./results.md).
- [Retrieval and ranking](../concepts/retrieval-and-ranking.md): what moves a ranking.
