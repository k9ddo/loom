# LLM and embedding architecture

Loom uses pluggable embedders and model clients configured through server settings.
The embedder (`server/embedding/`) turns text into vectors. The one-shot synthesis
client (`server/llm/client.py`) can use a deterministic fake when an API key is missing;
configured workload-token credentials still apply. Native Bedrock uses deployment AWS
credentials and Vertex AI uses Google Application Default Credentials. Both propagate
credential failures. The native assistant uses a separate
streaming tool contract and refuses missing provider credentials. Operator setup is in
[deployment](../operations/deployment.md); settings are in the
[configuration reference](../reference/configuration.md).

## Native assistant models

`server/llm/agent.py` defines model turns, tool requests and results, usage and terminal
validation. The native [assistant runtime](assistant.md) owns the bounded loop and
initial context. It never treats the one-shot synthesis protocol as an agent.
OpenAI-compatible and Anthropic streams use the guarded shared HTTP pool. The Bedrock
route signs Converse requests and decodes bounded event-stream frames through the
same pool, using the existing AWS dependency. The fake route is explicit, never a
missing-key fallback. No model fallback or implicit streaming replay is used.

A logical turn has one physical request attempt. Usage is captured once in the turn's
cleanup path, including failures. Cache reads and writes remain separate from uncached
input; reasoning remains unknown unless reported. An interrupted stream with missing
usage retains its cost reservation as an estimate and records that uncertainty in the
ledger and generation span. A real unpriced route refuses before sending. A configured
price reference for a model alias is an operator-verified rate, not an invoice.

The model receives only bounded data and read-only schemas for the current context.
Tool execution returns through Loom's authenticated assistant MCP endpoint under the
asker's delegated token. Private marking, authorization and cost delivery remain
server-owned. Model and tool producers are closed before final accounting. EOF without
the provider's terminal frame, a refusal or malformed usage cannot complete an answer.
See [assistant setup](../operations/assistant.md) for verification and retained-state
cutover limits.

## Goals and non-goals

| Goals                                                                                       | Non-goals                                                                           |
| ------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| Authorization and direct memory-write admission work without an LLM.                        | A general LLM gateway. Loom calls models for its own features only.                 |
| A keyless install boots and says clearly that it runs on fakes.                             | Provider-agnostic prompts. Prompts are tuned to a model and re-benched on a change. |
| Swapping the embedder does not silently miscalibrate recall.                                | Mixing vector spaces. Vectors from different models are never compared.             |
| Every provider call is attributed to its op or worker pass, with usage and cost when known. | Runtime prompt management. Prompts are code.                                        |

## Embedders

### Selection

`server/embedding/embedder.py` (`provider_for`, `get_embedder`) selects and caches the
served embedder from the active settings. Applying or clearing dashboard provider
configuration resets that cache. Changing the embedding space requires the
[rebuild procedure](#changing-the-embedder).

Selection follows this order:

1. A label resolves first. `prefix:<dim>:<model>` and `ctx[<variant>]:<model>` are views
   over the served embedder and cannot be the served model.
2. `LOOM_EMBEDDING_PROVIDER` (`fake`, `local`, `openai`, `gemini`, `compatible`,
   `bedrock`) when set; any other value raises.
3. Otherwise inferred from `LOOM_EMBEDDING_MODEL`: `fake-ngram*` is fake, `local` or
   `local:*` is local, `text-embedding-*` is OpenAI, `gemini*` is Gemini and `bedrock:*`
   is Bedrock. Any other name raises `unknown embedding model`; a compatible endpoint
   needs an explicit provider.

| Provider     | Module                           | Model names                                                                | Needs                                                                                           | Notes                                                                                                                    |
| ------------ | -------------------------------- | -------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `fake`       | `server/embedding/fake.py`       | `fake-ngram-<dim>`                                                         | nothing                                                                                         | Hashed character trigrams, L2-normalised. Deterministic; the dev default.                                                |
| `local`      | `server/embedding/local.py`      | `local` (`bge-small`), `local:bge-small`, `local:bge-base`, `local:minilm` | the `local-embedder` extra (`fastembed`)                                                        | CPU ONNX; 384, 768 and 384 dimensions. Inference is local; missing model files download on first use.                    |
| `openai`     | `server/embedding/openai.py`     | `text-embedding-3-small`, `text-embedding-3-large`                         | `OPENAI_API_KEY`                                                                                | Requests `dimensions=LOOM_EMBEDDING_DIM`.                                                                                |
| `gemini`     | `server/embedding/gemini.py`     | `gemini-embedding-001`                                                     | `GEMINI_API_KEY` or `GOOGLE_API_KEY`                                                            | Requests `outputDimensionality=LOOM_EMBEDDING_DIM` (up to 3072).                                                         |
| `compatible` | `server/embedding/compatible.py` | the endpoint's embedding model ID                                          | `LOOM_EMBEDDING_BASE_URL`, `LOOM_EMBEDDING_API_KEY` or configured workload-token authentication | [OpenAI-compatible embeddings](../getting-started/models-and-keys.md#claude-for-the-llm); optional dimensions parameter. |
| `bedrock`    | `server/embedding/bedrock.py`    | Cohere Embed v4 model or inference-profile ID                              | deployment AWS credentials                                                                      | [Native Bedrock](#native-bedrock); no API-key fallback.                                                                  |

**Width.** The served width is `LOOM_EMBEDDING_DIM` (default 3072, or 1536 for native
Bedrock when unset). OpenAI and Gemini are asked for that width; choose a model that
supports it. Local models emit their native width. Boot probes the real
width (`probe_embedding_dim`); a mismatch shows as `embedding_dim_mismatch` on
`/v1/health`.

**Image build.** The Docker image installs the local embedder and carries `bge-small`'s
files in `/app/models/bge-small/` and the `jina-v1-tiny` reranker's (`builtin:local`) in
`/app/models/rerank/jina-v1-tiny/`, each pinned to a revision and sha256
(`server/embedding/local_models.py`); the stack's `env.example` embeds with `bge-small`.

Local ONNX inference uses `LOOM_LOCAL_EMBEDDING_BATCH_SIZE` texts per batch
(default 16). This bounds the number of texts whose inference activations occupy
memory together; every input still receives a vector in input order. Larger batches
use more memory. The batch size changes neither the model nor the embedding space.

`loom code backfill --embed` is the one caller that does not batch. Each of its
processes embeds one text per inference, each inference on one thread, as many side by
side as its share of the CPUs, and every file in flight feeds them
([code index operations](../operations/code-index-operations.md#first-index)). A server
process keeps one session whose inference holds every thread the process has.

### Protocol and paths

The `Embedder` protocol is `model_name`, `dim`, `max_input_tokens`, `count_tokens(text)`,
`async embed(text)` and `async embed_many(texts)`.

| Path                 | Sends                      | Used by                                                                  |
| -------------------- | -------------------------- | ------------------------------------------------------------------------ |
| `embed` (query)      | Whitespace-normalised text | Search. Cached.                                                          |
| `embed_many` (write) | Raw text                   | Every stored vector: `memory.set`, extraction, ingest, recovery workers. |

- **Cache** (`server/embedding/_cache.py`). A query is served from the per-process LRU
  (`LOOM_EMBEDDING_CACHE_SIZE`, `LOOM_EMBEDDING_CACHE_TTL_S`), then an in-flight call for
  the same text, then `loom.embedding_cache` (texts up to
  `LOOM_EMBEDDING_CACHE_SHARED_MAX_CHARS`, matching `dim` only), then the provider. The
  key hashes the request's org, the model and the normalised text, so one org is never
  served another's vector, nor shares an in-flight call with it: a fast answer would tell
  it that another org embedded the same text. A call outside a request (a worker, a CLI,
  the startup probe) has no org to scope by and skips the cache: a worker's identity
  carries the org of the row it last worked on, which is no scope for the next text.
  Batch entries use a separate key over the raw text, so the paths never serve each
  other. A cache failure falls through to the provider. The local embedder reads it too:
  an inference holds every ONNX thread the process has, so the sections of one
  `context.pack` and the legs of one search, which embed the same query at the same
  moment, run one. Its entries are keyed by the model's alias and pinned revision. With
  `LOOM_EMBEDDING_CACHE_SHARED` on, a first-seen query costs it one read of
  `loom.embedding_cache` before the inference and one insert after it.
- **Batches.** An OpenAI request carries up to 2,000 inputs and 300,000 tokens, counted
  with tiktoken or, without it, as UTF-8 bytes, which no token count exceeds; a Gemini
  request carries up to 100 inputs. `memory.set` embeds value and key in one request.
- **Second vector legs.** `prefix:<dim>:<model>` (a Matryoshka prefix,
  `server/embedding/prefix.py`) and `ctx[<variant>]:<model>` (the served model over
  rewritten text, `server/embedding/alias.py`) are built only when listed in
  `LOOM_CODE_SEARCH_VECTOR_MODELS`. A secondary embedder never falls back to the fake; a
  missing key raises.

### Input limits

Every embedder counts an input's tokens its own way (`count_tokens`) and states the most
one input may hold (`max_input_tokens`). Nothing past the limit is cut silently:

| Embedder   | Counts with                                        | Limit                                                                                                   |
| ---------- | -------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| local      | the model's own tokenizer, special tokens counted  | pinned per model (`PinnedModel.max_input_tokens`): 512 for `bge-small` and `bge-base`, 256 for `minilm` |
| openai     | cl100k (tiktoken), else about 4 characters a token | 8191, the stated limit: cl100k is the model's own tokenizer                                             |
| gemini     | the same                                           | 0.8 of the stated 2048                                                                                  |
| bedrock    | the same                                           | 0.8 of the stated 128,000                                                                               |
| compatible | the same                                           | 0.8 of `LOOM_EMBEDDING_MAX_INPUT_TOKENS`; none when it is 0                                             |
| fake       | the same                                           | 8191                                                                                                    |

The 0.8 is a class constant (`COUNT_SHARE`): a provider whose tokenizer is not cl100k can
count more tokens than Loom does for the same text, and every reader of the limit keeps
that margin. The image build checks each local pin against the model's tokenizer files
(`python -m server.embedding.local_models fetch`); the limit is known without the files,
which only a count reads.

- **Refused.** `embed_many` refuses an input past the limit with `EmbedderInputTooLarge`
  before any call, never cutting it. A provider's answer to a request of one input whose
  own words name its length (a bare 400 does not) is refused the same way, as that
  input's failure, never retried. Its answer to a request of several inputs does not say
  which one, so it is raised as the provider's error; `_provider.length_refusal` names
  both kinds of length answer to a caller that sends many inputs. The Bedrock client
  keeps none of the provider's words, so for `bedrock` the check before the call is the
  only refusal. Each refusal counts `loom.embed.inputs_refused{model}`.
- **Cut.** A query, a memory, a code chunk, a tracker item, a conversation excerpt and a
  knowledge-gap head are cut to the limit before they are sent: the longest head that
  holds the mark `…[truncated for embedding]` within the limit by the embedder's own
  count (`server/core/token_counter.py`, `fit_text`). The sentence window a search
  narrows a hit to, cut from a stored chunk that another embedder or window setting
  sized, takes the same cut. A document window is sized in the embedder's tokens, its
  context included, so it fits and is never cut ([chunking](chunking.md)). A cut counts
  its text many times, so a batch is cut on a worker thread, off the event loop
  (`documents.fit_inputs`). Only what is embedded is cut; the stored text keeps its whole
  content. Each cut counts `loom.embed.inputs_cut{path}`, `path` naming who sent it
  (`query`, `memory`, `code`, `tracker`, `conversation`, `span`).

### Provider calls

OpenAI and Gemini share `server/embedding/_provider.py`:

| Concern      | Behaviour                                                                                                                                                                                                                   |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Retry        | Transport errors and 408, 409, 425, 429, 500, 502, 503, 504, retried within `LOOM_EMBEDDING_RETRY_TOTAL_S` (60 s) and the retry share; the rules are those of [LLM retries](#retries-timeouts-fallback).                    |
| Input guard  | Inputs are token-counted first against the embedder's limit ([input limits](#input-limits)); an oversize input raises instead of being truncated.                                                                           |
| Output guard | An empty vector, a width mismatch or a non-finite value raises `MalformedEmbedding`.                                                                                                                                        |
| Timeouts     | The shared HTTP client's `LOOM_HTTP_CLIENT_TIMEOUT_S` (20 s; `LOOM_HTTP_CLIENT_CONNECT_TIMEOUT_S`, 5 s, to connect). A search's embeds have their own bound: see [Search embeddings](failure-and-recovery.md#backpressure). |
| Health       | Calls report to `/v1/health`. A cancellation is not a provider failure.                                                                                                                                                     |

### Changing the embedder

Changing `LOOM_EMBEDDING_MODEL` or `LOOM_EMBEDDING_DIM` changes the vector space. Stored
vectors carry their `embedding_model`, and search never compares across models, so old
rows stop matching until they are re-embedded.

`loom reembed` (`server/memory/app/reembed.py`, `reembed_all`) rewrites every row whose
`embedding_model` differs from the served one in `memory_embeddings`, `entity_vectors`
and `conversation_embeddings`. It regenerates vectors from stored content and keeps every
other column. In `memory_embeddings` and `conversation_embeddings` the model is in the
sorting key, so old and new rows coexist until `--delete-old`. `entity_vectors`
(`ReplacingMergeTree(created_at)`) is replaced in place. Flags: `--org`, `--namespace`,
`--batch-size`, `--dry-run`, `--key-only`, `--resume`, and `--in-database <named
collection>`, which computes embeddings through ClickHouse's `aiEmbed`. Memory vectors
are published through embedding admission in bounded pages; other tables use one `INSERT
… SELECT` each. This mode needs a ClickHouse release that ships `aiEmbed` and is refused
while a customer or identity header is set or the gateway is required, since those calls
name no one and skip the gateway's check. See the [CLI reference](../reference/cli.md).

`embedding_worker` covers the rest. It embeds `embedding_dim = 0` stubs newest first; a
stub labelled with an older model is embedded under the served one and the old stub
tombstoned. A memory with no embedding row, once older than
`orphan_vector_reconcile_grace_seconds`, first gets a stub under the served model,
copying its `status`, `invalid_at` and attestation. The tracker pass re-embeds rows
another model wrote.

## Adaptive thresholds

A cosine of 0.4 means different things to different embedders. The search gates
(similarity floor, abstain, HyDE fallback, query rewrite, rerank skip) and the write gates
(conflict, duplicate) are cosine thresholds, so a model swap would move all of them.

With `LOOM_ADAPTIVE_THRESHOLDS` on (the default), `calibrate_embedder` in
`server/memory/app/embedder_calibration.py` derives them at boot. It embeds five built-in
corpora (paraphrase pairs, question-to-fact pairs, distractor pairs, and rule paraphrase and
rule distractor pairs) and reads their cosine distributions (`derive_thresholds`). Memory
paraphrases and both rule corpora use document/document vectors; question/fact and
distractor pairs use query/document vectors. `code.calibrate` explicitly uses
query/document vectors for its query/code positives in both positive
distributions, including the persisted conflict and duplicate gates, and keeps the built-in
rule corpora. Its probes come from
the namespace's documented functions (the doc comment's first paragraph as the query, the
function without it as the positive, a function in another language or another
directory two levels deep as the distractor, or another file when every function shares
one language and directory), or from a fixed corpus for a namespace that yields fewer
than 20 such probes or whose probes do not separate (below):

| Threshold         | Derived as                                           |
| ----------------- | ---------------------------------------------------- |
| noise floor       | distractor p90 + 0.02                                |
| abstain           | noise floor + 0.05                                   |
| query rewrite     | max(question-fact p10, noise floor + 0.01)           |
| HyDE fallback     | max(question-fact p25, query rewrite)                |
| rerank skip       | max(question-fact p75, HyDE fallback)                |
| conflict          | paraphrase p50                                       |
| duplicate         | paraphrase p75                                       |
| instruction close | max(rule paraphrase p10, rule distractor p90 + 0.02) |

The instruction close cut is the one `memory.instructions_plan` lists a rule as close to a
line of the repository's instruction file at
([repository instructions](../features/memory/repo-instructions.md)). A rule pair is a
short instruction-file rule and a reworded memory of it; a rule distractor pair is two
different rules of such a file. Rule lines are reworded harder than memory-shaped
paraphrases, so the conflict gate, the median of those, would let most reworded rules
through; the p10 lists most of them, and the distractor floor keeps an embedder that scores
any two rules high from listing every rule. A calibration published by a build before the
cut holds 0, and the plan compares with the conflict gate until a calibration writes one:
`loom recalibrate` or the weekly `recalibration` pass for the cluster's, `code.calibrate`
for a namespace's.

`code.calibrate` caps abstain at the 10th percentile of the query-to-function cosines
it measured on its probe pairs (up to `LOOM_CODE_CALIBRATE_PROBES`, 200 by default, or
the fixed corpus) and keeps the noise floor 0.05 under it; the trigger gates are then
clamped to that floor. When the distractors' 90th percentile reaches the pairs' 75th,
no cosine separates a right function from an unrelated one: a namespace's own probes are
then set aside for the fixed corpus, and on the fixed corpus the cap is skipped and the
calibration has no confidence scale. The 10th-percentile cap describes the probe
pairs, not the namespace: it places no bound on how often search abstains for a function the
sample did not draw, or for a query whose correct hit never enters the candidate set.

Each search, and each write's conflict check, resolves thresholds in three tiers:

1. a per-namespace calibration (`loom.namespace_calibration_result`, written by
   `code.calibrate`);
2. the cluster calibration (`loom.embedder_calibration`, one row per embedder model);
3. the scalar settings (`LOOM_MEMORY_SEARCH_MIN_SIMILARITY`,
   `LOOM_MEMORY_SEARCH_ABSTAIN_THRESHOLD`, `LOOM_MEMORY_SEARCH_HYDE_FALLBACK_THRESHOLD`,
   `LOOM_MEMORY_SEARCH_QUERY_REWRITE_THRESHOLD`, `LOOM_LLM_RERANK_SKIP_ABOVE`,
   `LOOM_CONFLICT_THRESHOLD`, `LOOM_DUPLICATE_THRESHOLD`).

Under the Postgres authority both calibrations are Postgres rows,
`loom.namespace_calibration` and `loom.embedder_calibration`, written by version and read by
key ([storage layout](storage-layout.md#how-a-table-moves)).

`calibration.get` shows the thresholds these tiers give a namespace and the tier that set
them, and `/v1/health` (`adaptive_thresholds`) the cluster calibration;
`adaptive_thresholds.calibration_hash` is equal on every replica serving the same gates. A
search's `min_similarity`, or the namespace's default for it, outranks the noise floor; a
memory type's `dedup_threshold` and the namespace's `conflict_threshold` outrank the
tiers' conflict threshold; and a duplicate threshold stored on the namespace row outranks
the tiers' duplicate threshold.

- Every replica serves one calibration. At boot a replica adopts the
  `loom.embedder_calibration` row of its embedder and probes only when there is none
  (the first replica to boot publishes its probe). Each replica re-reads the row every
  `LOOM_CALIBRATION_REFRESH_SECONDS` (60) and adopts a changed one; a replica whose boot
  probe failed probes again on that tick. Per-namespace rows are cached for 60 s, so a
  `code.calibrate` run on one replica serves on all of them within a minute.
- Fake embedders skip calibration and use the scalar gates. So does a failed probe; it
  never fails boot.
- With adaptivity off and a real embedder other than `text-embedding-3-small` (the model
  the scalar gates were tuned for), boot logs a warning. You own re-benching.
- The `recalibration` worker (weekly, `LOOM_RECALIBRATION_ENABLED`, on the leader)
  re-runs the probe, publishes the result as the cluster calibration and warns on a
  drift of 0.05 or more. Per-namespace calibrations come only from `code.calibrate`,
  which the `code_calibration` worker also runs (`LOOM_CODE_CALIBRATION_ENABLED`).

**Why.** Deriving thresholds from the model's own distribution makes an embedder swap a
configuration change. The cost: thresholds are statistical. A namespace corpus whose
"similar" pairs are revisions, not paraphrases, sets the conflict and duplicate gates too
low.

## LLM clients

### Selection

`resolve_llm_provider` in `server/core/llm_provider.py` picks the provider:

1. An explicit `LOOM_LLM_PROVIDER` is never overridden. `none`
   ([no server-side LLM](#no-server-side-llm)) is only ever explicit.
2. Else from `LOOM_LLM_MODEL`: `bedrock:*` is `bedrock`; `claude*` is `anthropic`; `gpt*`, `o1*`, `o3*`, `o4*`,
   `chatgpt*` are `openai`; `fake*` is `fake`.
3. Else from the key present: `OPENAI_API_KEY` gives `openai` with `gpt-6-luna`, then
   `ANTHROPIC_API_KEY` gives `anthropic` with `claude-sonnet-5-5`.
   An explicit deployment model or per-job model overrides this provider default.
4. Else `fake` (`fake-echo-1`).

`Settings` resolves it once at load; `settings.llm_provider` is always concrete, and
`llm_provider_inferred()` / `llm_provider_source()` say how. Boot logs one INFO line for
an inferred provider. `loom doctor`'s `llm_provider` line warns when the key is missing.
The stock `.env` pins `LOOM_LLM_PROVIDER=fake`.

| Provider    | Module                    | Key                                         |
| ----------- | ------------------------- | ------------------------------------------- |
| `openai`    | `server/llm/openai.py`    | `OPENAI_API_KEY`                            |
| `anthropic` | `server/llm/anthropic.py` | `ANTHROPIC_API_KEY`                         |
| `bedrock`   | `server/llm/bedrock.py`   | deployment AWS role or SDK credential chain |
| `local`     | `server/llm/local.py`     | none for a local chat completions server    |
| `fake`      | `server/llm/fake.py`      | none                                        |
| `none`      | none: no client is built  | none                                        |

Local jobs use the API root saved in **Models & keys** or, when the LLM follows
the environment, `LOOM_LOCAL_LLM_BASE_URL`. The exact-prompt cache includes the local
root in its key. A connection check learns model limits on its own client so testing
another server with the same model name leaves running calls alone.

Per-stage models (`LOOM_MEMORY_ASK_SYNTH_MODEL`, `LOOM_CODE_SUMMARY_MODEL` and the other
`*_model` settings) build their own client with `get_llm_client_for_model`, inferring
the provider from the name; the deployment's own `LOOM_LLM_MODEL` named again runs on
the resolved provider (`Settings.provider_of`), so a local model with a hosted-looking
name stays local.

### Native Bedrock

The server's `aws` extra supplies the AWS SDK; the server image includes it.
Activate native Bedrock only after all server and worker processes support this
provider; a process without the adapter cannot serve its configuration.
Bedrock uses the deployment's AWS credential chain, including role and web-identity
credential refresh. AWS access keys are not stored in the model-setup form or Loom's
saved provider credentials. The region comes from `LOOM_BEDROCK_REGION`, or from the
SDK's region configuration when that setting is empty.

Set `LOOM_LLM_PROVIDER=bedrock` and set `LOOM_LLM_MODEL` to a model or inference-profile
ID your role can invoke. There is no implicit Bedrock model. A stage override can
select native inference with `bedrock:<model-or-inference-profile-id>`, including
`LOOM_CODE_ASK_LLM_MODEL`; the local `bedrock:` routing prefix is stripped before the
request. The role needs `bedrock:InvokeModel` for the selected resources.

For text embeddings, select `LOOM_EMBEDDING_PROVIDER=bedrock` and set
`LOOM_EMBEDDING_MODEL` to a Cohere Embed v4 model or inference-profile ID available
in the selected region. For a US inference profile, use `us.cohere.embed-v4:0`.
Some regions require an inference profile rather than the direct model ID;
`aws bedrock list-inference-profiles --region <region> --type-equals SYSTEM_DEFINED`
lists the available profiles. The role must allow invocation of the chosen profile
and its destination models. Cohere Embed v4 supports dimensions 256, 512,
1024 and 1536; the native default is 1536 when `LOOM_EMBEDDING_DIM` is unset. Single-text
`embed()` requests use `search_query`; document batches use `search_document`, with at
most 96 texts per request. Each serialized UTF-8 JSON body is capped at 20,000,000
bytes, including escaping and metadata. An oversized item is refused before any model
request from its batch set. Requests refuse silent truncation. Calibration compares
write-time paraphrases as document/document pairs and retrieval probes as
query/document pairs, matching the vectors those operations use.

Changing embedding providers requires rebuilding existing vectors; model labels and
dimensions do not make vectors from different providers interchangeable. Re-index
code and run `code.calibrate` after the target index is ready. Thresholds remain
embedder-specific; a threshold measured for one model is not a deployment-wide default.

The Models & keys form can select Bedrock for either role and validates it using the
server's AWS credentials. Validation makes billable requests only after Test & apply.
A missing or expired credential is an error, never a fake-provider fallback.
Documented sampling restrictions omit temperature before the first request,
including regional model IDs and inference-profile ARNs that name a known model.
For other models, an explicitly rejected temperature parameter is omitted on one
bounded retry and later requests. Other validation errors and authorization
failures propagate unchanged. The elapsed deadline also covers this negotiation.
`bedrock:messages` and `bedrock:embeddings` feed the existing provider health report;
a successful later call clears a recorded failure.

The SDK resolves credentials and signs each request; Loom's async HTTP client sends
model content, so cancelling a request closes its HTTP response. Signed requests do not
follow redirects, and SDK endpoint overrides cannot redirect model content. The elapsed
deadline covers credential resolution, signing, retries, backoff and body consumption.
Credential work may finish after cancellation but cannot send model content. Native
Bedrock is refused when an inference gateway is required, including saved main, stage
and verification model routes. In that deployment, use the gateway's configured provider
endpoint.

LLM usage comes from the Converse response. Embedding usage is recorded only when the
provider reports it; an unavailable count is not estimated spend. A model missing from
the pricing table remains unpriced, not evidence of free inference.
Generation spans mark `loom.llm.cost_unknown`; embedding spans mark
`loom.embed.cost_unknown` and, when needed, `loom.embed.usage_unknown` instead of
publishing missing values as zero. Native request metadata records `cloud.region`
and `aws.bedrock.request.model_id`, including inference-profile IDs as requested.

The wire contracts follow [Converse](https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_Converse.html)
and [Cohere Embed v4](https://docs.aws.amazon.com/bedrock/latest/userguide/model-parameters-embed-v4.html).

### Vertex AI

The one-shot client uses Google's [generateContent API](https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/inference)
for Gemini publisher models. Set `LOOM_LLM_PROVIDER=vertex` with an explicit model,
project, and location, or use a `vertex:<model>` per-job override. The location
selects a global, regional, or multi-region Google endpoint. The deployment sets
these values.

The Google Auth library discovers and refreshes Application Default Credentials
off the event loop. Workload Identity Federation supplies short-lived credentials
on GKE. Loom sends the inference request through its shared HTTP client, without
redirects. A missing credential fails the model call. A deployment that requires
an inference gateway refuses the native Vertex route before credential lookup.

The client records prompt, cache, and output usage from the provider response,
including reasoning tokens when reported. The cost table uses standard regional
text rates for its listed Vertex models. A model outside that table has unknown cost.
See [Vertex setup](../getting-started/models-and-keys.md#vertex-ai) for deployment and
rollout.

The [native assistant](../operations/assistant.md) selects its own Vertex model
with `LOOM_ASSISTANT_PROVIDER=vertex` and uses `streamGenerateContent` with the
same project, location and credential source. It replays model-generated parts
with their thought signatures when returning tool results within an answer.
Stream usage comes from the provider's token counts, including cached input
and reasoning. The assistant uses the canonical `vertex:<model>` price key
to reserve budget and account for each turn.

### Protocol

`LLMClient` has `provider`, `model` and one method:

```python
async def complete(system, user, max_tokens=1024, response_format=None) -> LLMResult
```

`LLMResult` carries the text, input and output tokens, cached-input and cache-write
tokens, the answering provider and model, the stop reason and `from_cache`. There is no
tool-use path.

**OpenAI's two APIs.** The `openai` client calls the Responses API
(`POST <LOOM_OPENAI_BASE_URL>/responses`); the `local` client calls chat completions
(`server/llm/chat_completions.py`), which every OpenAI-compatible model server speaks.
Each owns its request and reply; the retries, the bearer and customer headers, the
learned request shape, the generation span, provider health (`openai:responses`,
`local:chat`), the cost report and the content capture are one call in
`server/llm/openai.py`. A Responses request:

- sends the system prompt as a `developer` message before the user message, not as
  `instructions`: a `json_object` format needs the word "json" in an input message;
- sets `store: false`, so the provider keeps no response to retrieve later, and carries
  no `previous_response_id`, `tools` or `prompt`;
- always carries an output cap, `max_output_tokens`, of at least 16 (the API's least).

Its reply's text is the `output_text` parts of the `message` items (reasoning items carry
none), and its status becomes the stop reason in chat completions' words: `completed` is
`stop`, `incomplete` for `max_output_tokens` is `length`, for `content_filter`
`content_filter`, and a `refusal` part is `refusal`.
A reply whose status is `failed` raises the HTTP error that its `error.code` stands for
(`server_error` a 500, `rate_limit_exceeded` a 429, any other code a 400), so the
retries, the fallback and provider health treat it as that error.

**Structured output.** Callers pass `response_format={"type": "json_object"}` (or a
`json_schema` format) in chat completions' shape. The local client passes it through; the
OpenAI client sends it as the Responses `text.format`, a schema's `name`, `schema` and
`strict` beside its `type`. The Anthropic client sends a schema as the Messages API's
structured output (`output_config.format`, beside the effort) and writes it into a JSON
directive appended to the system prompt, so a model that refuses `output_config` still
answers in the schema's shape; a `json_object` format gets the directive alone. A refusal
that names one key of `output_config` drops that key alone for the model, so a refused
effort leaves the format in place and a refused format leaves the effort. A 400 that points
inside the sent schema (a keyword the API does not take) rejects that schema, not the
model's structured output: the call is re-sent without the format, the directive still
names the schema, and later requests send theirs. It strips code
fences and marks the system block cacheable, for the provider's default five minutes;
inside `cache_ttl` (the deferred-extraction worker's replays) the breakpoint asks for
the lifetime the scope names, one hour unless `LOOM_EXTRACTION_QUEUE_PROMPT_CACHE_TTL`
is `5m`, and a 400 that names the lifetime drops it for the model like any refused
field.
The caller parses (`server/llm/json_text.py`).

**Request shape per model.** `server/llm/traits.py` seeds documented sampling
restrictions for Claude Opus 4.7, 4.8, 5 and 5.5, Sonnet 5 and 5.5, and Haiku 5.5.
The OpenAI-compatible, Anthropic and Bedrock clients omit temperature for these
models before the first request, including after a process restart. Loom also uses
provider-default sampling for `gpt-6-luna`, including through a gateway. Other
models keep the caller's requested temperature. An opaque gateway alias or application
inference-profile ARN does not identify its backing model and receives no inferred
restriction.

The OpenAI-compatible and Anthropic clients build the rest of their requests (the lowest
reasoning effort and an output cap), and their providers' responses teach them other
traits once per model per process:

- a 400 naming a field the model does not take (`temperature`, `reasoning_effort` or
  `reasoning`, an `output_config`, a cap field under its other name, the prompt-cache
  lifetime) drops that field:
  the call is re-sent without it, and later calls leave it out. An error `param` that
  names a field the request cannot go without (`input`, `messages`, the Responses
  `max_output_tokens`) drops nothing;
- a 400 refusing a reasoning effort settles on the lowest one it lists
  (`LOOM_LLM_OPENAI_REASONING_EFFORT` pins one instead, never below that lowest); a
  refused effort above it, pinned or a client's own, drops the effort field;
- a 400 naming the model's output limit clamps caps to it;
- reasoning and thinking tokens count against the output cap, so the tokens a reply
  reports become the model's reserve (twice the most seen, at most
  `LOOM_LLM_HIDDEN_REASONING_RESERVE_MAX`), added to every caller's cap. A reply that hit
  the cap with no visible text is re-sent once with the ceiling as its reserve.

The Vertex AI client sends an output cap with the same hidden-reasoning reserve, sends
no reasoning effort and learns no other traits from its responses.

The native Bedrock client sends the caller's cap as `maxTokens` and learns only a
rejected `temperature` field. It does not add the reasoning reserves or negotiate
effort and cap limits described above.

An unrecognized model learns traits from its responses. Documented sampling
restrictions and provider-default sampling avoid an initial temperature request; learned traits supplement
them. `LOOM_LLM_ANTHROPIC_EFFORT` sends a thinking effort to Claude models.

### Retries, timeouts, fallback

- **Retry** (`server/clients/_retry.py`, through `server/llm/_retry.py`): transport
  errors and 408, 409, 425, 429, 500, 502, 503, 504, 529. A call's retries must start
  within `LOOM_LLM_RETRY_TOTAL_S` (120 s). The wait before a retry is the larger of an
  exponential backoff (0.5 s, doubling, capped at a sixth of the budget) and the answer's
  `Retry-After`; a wait that does not fit the budget ends the call at once with its last
  failure. After a read timeout a call is resent once at most. Retries to one provider
  also stay within its retry share (`LOOM_UPSTREAM_RETRY_BUDGET_RATIO`, see
  [failure and recovery](failure-and-recovery.md#errors-retries-and-idempotency)); past
  it the call fails `RETRY_BUDGET_EXHAUSTED` with no retry sent. Each retry decision
  counts `loom.provider.retries{upstream, outcome}`.
- **Timeouts.** The request timeout, `LOOM_LLM_REQUEST_TIMEOUT_S`, defaults to 300 s and
  bounds each attempt; the retry budget never cuts an attempt in flight. OpenAI and
  Anthropic clients apply HTTP request timeouts; Bedrock and Vertex AI also bound request
  and retry work with an elapsed deadline. Slow inference or long outputs can hit these
  limits. Callers that need less wrap the call (HyDE on `memory.search` waits
  `LOOM_MEMORY_SEARCH_HYDE_TIMEOUT_S`, 6 s); a retry such a timeout cancels during its
  wait was never sent, so it leaves the retry share as it was.
- **Fallback model.** `LOOM_LLM_FALLBACK_MODEL` wraps the client in `FallbackLLMClient`
  (`server/llm/fallback.py`). It hands the call to the second model on an outage the
  client's retries could not clear (`PROVIDER_UNAVAILABLE` or `RETRY_BUDGET_EXHAUSTED`: a
  transport error, a retryable status or a timeout on the last try) or a rejected request
  (400, 413, 422); 401, 403 and 404 propagate. Both models share the one retry budget:
  the primary's retries end at half of it (`PRIMARY_SHARE`), so the second model has time
  left, and the second model is not asked once the whole budget is spent. A provider
  that fails fast therefore ends within `LOOM_LLM_RETRY_TOTAL_S` plus one attempt. The
  one exception is a primary whose last attempt timed out: the request timeout (300 s) is
  longer than the budget, so a provider that never answers spends the budget in one
  attempt, and the second model is still asked, with no time left for its retries. Each
  hand-over is logged and counted (`loom.llm.fallback`), and the result names the model
  that answered. Fallbacks do not chain.
- **Missing API key.** An OpenAI or Anthropic client without its key uses the fake
  (`_build_llm_client`), logged at WARNING, unless configured workload-token
  authentication supplies credentials. Native Bedrock credential failures propagate instead.
- **One identity refused.** With identity headers set, an answer from a gateway host that
  `LOOM_INFERENCE_IDENTITY_REFUSALS_JSON` lists is the gateway refusing the call's identity or
  asking it to wait ([identity headers](#identity-headers)): never retried, never handed to the
  fallback model.

### Response cache

`CachedLLMClient` (`server/llm/cache.py`) caches completions in `loom.llm_response_cache`
(7-day TTL). The key is per model, over the org the client serves, the system prompt, user
prompt, `max_tokens`, `response_format` and extra arguments, so one org is never served
another's answer; a client built with no org calls the provider. Only a non-empty answer
from the requested model is stored, so a fallback answer is never cached. Each row records
the memory keys whose text the prompt carried (`window_keys`), so erasure and redaction can
delete it by key. A user erasure also deletes the rows that carried a summary of the
user's memories (tagged `consolidated` and `src:<key>`), since that summary quotes them
under another identity's key. A `memory.ask` whose plan source access marks answers
under [private work](live-broker.md#private-work) and `llm.cache.bypass()`, so its calls
neither read nor write the cache (`server/memory/app/ask/source_context.py`), as [the
mirror's rule](document-sources.md#the-mirror) asks of every cache shared across readers.

| User         | Switch                                                                                                    |
| ------------ | --------------------------------------------------------------------------------------------------------- |
| `memory.ask` | `LOOM_MEMORY_ASK_LLM_CACHE_DEFAULT` (on), `LOOM_MEMORY_ASK_LLM_CACHE_NAMESPACES`, per-request `llm_cache` |
| `code.ask`   | `LOOM_CODE_ASK_LLM_CACHE` (on); a non-zero temperature bypasses it                                        |
| Extraction   | Off, except where `LOOM_LLM_POLICY_BY_TRAFFIC_CLASS` enables it (the `bench` class by default)            |

## The customer of a model call

With `LOOM_INFERENCE_CUSTOMER_HEADER` set, every request to a model (chat, embedding, rerank,
classify) carries the org whose data it holds, and with `LOOM_INFERENCE_FEATURE_HEADER` the
feature that made it (`server/llm/customer.py`). The senders add the headers themselves:
the shared HTTP client also carries non-model calls, which name no customer.

- **Where the org comes from.** A request: the identity the transport records after the
  token is verified (`genai.admitted_org`), which is the org the op addresses. [Private
  work](live-broker.md#private-work) reads the same org, so the org's switch, the customer
  and identity headers and the endpoint check apply to its model calls as they do outside
  it. What differs: the embedding, query-entity and verb-synonym caches skip it
  (`genai.cache_org`), the response cache skips a `memory.ask` whose plan is marked
  (above), and its log lines and spans are dropped. A worker or a CLI:
  `customer.for_org(org)` around the call, from the rows it works on; a CLI command with
  `--org` is scoped to it. A worker's own identity never counts, since a pass stamps the
  org of the row it last worked on and the next row's call must not inherit it. The
  deployment's own calls (the startup embedder probe, the recalibration worker's fixed
  pairs, the provider checks) run under `customer.system()` and name
  `LOOM_INFERENCE_SYSTEM_CUSTOMER`. The sampled retrieval judge sends the judged org's
  query and memory text, so it names that org. `code.refresh` runs the poller's ingest
  pass, and its calls stay the caller's (its token's subject) where the poller's are the
  namespace's.
- **One customer per call.** A job that batches several orgs' rows (the embedding worker,
  `loom reembed`, a model rebuild) splits its batches by org before calling.
- **The gateway's names.** `LOOM_INFERENCE_CUSTOMER_FORMAT` turns an org id into the gateway's
  customer id, and `LOOM_INFERENCE_FEATURE_MAP_JSON` maps Loom's feature names to the gateway's.
  A cell that serves several customers sets `LOOM_INFERENCE_CUSTOMER_REQUIRED`, so it does not
  start without the header.
- **No customer, no call.** A call that names none raises `Unattributed`
  (`MODEL_CALL_UNATTRIBUTED`) before anything is sent. A missed call path fails loudly
  instead of being billed to no one. The embedding workers (memory and code) check first and
  give up on a row that names no org at once, recording that error with no model call, since a
  retry cannot help and the refusal is not a provider failure.

- **An org switched off makes no call.** `org.set_model_calls` writes `loom.org_model_calls`,
  a Postgres table under the Postgres authority (`server/core/pg_model_calls.py`);
  `customer.require()`, first in every sender (before the gateway token, the embedding caches
  and provider health), checks the call's org against each process's copy of the switched-off
  orgs (`customer.switched_off_orgs`). A cached vector or answer is refused too: the switch is
  a kill switch, so nothing model-made reaches the org. The copy is read at most every
  `LOOM_MODEL_CALLS_POLICY_REFRESH_SECONDS` and trusted no longer than
  `LOOM_MODEL_CALLS_POLICY_MAX_STALE_SECONDS`, past which every model call for an org is
  refused (`customer.SwitchUnread`). A job treats a SwitchUnread refusal as it treats a
  switch-off (`customer.HOLDS`): its rows stay as they are with no attempt spent, a rebuild
  step runs again, and a fail-open reranker, classifier or judge lets it through. A call made
  during a read waits for it when the copy is too old or a change made in this process has
  not been read yet; otherwise it is served the copy in hand. Every job leaves a
  switched-off org out when it selects work (in the query, so its rows neither spend attempts
  nor fill the batch ahead of other orgs); code ingest skips its repositories, freezing its
  whole code index. A conflict mark older than the sweep's hour when the org comes back is past
  the sweep, as a judge lost in an outage is: the write stands as made. The check runs in
  `require()`, before provider-health recording, so a refusal is never a provider failure. A
  job's batch of several orgs is one call per org (`customer.groups`), with or without a
  customer header: the usage meter bills each call's spend to the org it names, and the switch
  refuses one org's call while the others go on.

**Why headers, not a token per customer.** The gateway already knows Loom as one service
(its token); a credential per org would mean thousands to issue, rotate and revoke for no
gain in what the gateway can check. The org in the header is the org the request addresses,
as authorized for its token.

### Identity headers

`LOOM_INFERENCE_IDENTITY_HEADERS_JSON` names more of whom a call is for, for a gateway that
bills or limits each agent or person (`server/llm/identity.py`). It maps header names to
templates; `customer.require()` renders them from the call's attribution, and the senders add
them beside the customer header on every chat, embedding, rerank and classify request to the
gateway.

| Placeholder   | A request                                                                                                        | A job (`customer.for_org`)                                    |
| ------------- | ---------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| `{org}`       | the org it addresses                                                                                             | the row's org                                                 |
| `{namespace}` | the namespace the transport recorded                                                                             | the row's namespace                                           |
| `{subject}`   | the token's subject                                                                                              | the row's writer, else the agent whose own namespace it is in |
| `{agent}`     | `<agent>` of an agent's subject, `sa:<trust>:<agent>`                                                            | the same, of that subject                                     |
| `{tenant}`    | its trust's one required value of the claim `LOOM_INFERENCE_TENANT_CLAIM` names                                  | the same                                                      |
| `{email}`     | a person's address: the subject, or its verified directory spelling                                              | the same                                                      |
| `{user_id}`   | the user the request's op ledger row names (its `user_id`, or the user its token is pinned to), else the subject | the row's `user_id`, else the subject                         |

- **Empty is left out.** A header whose template renders empty is not sent, so a bare
  placeholder is left out when its value is unknown; text around a placeholder is sent as
  written. A value is percent-encoded only where a header cannot carry it (a space, `%`,
  anything outside printable ASCII). A prefix claim (`tenant_id=acme-*`) names no tenant.
- **The agent goes whole.** The headers whose templates name `{agent}` or `{tenant}` are sent
  together or not at all: when any placeholder of theirs renders empty (an agent whose trust
  requires no exact tenant, a trust's own token), none of them goes, and the gateway applies
  its default identity rather than refusing half of one. The other headers stand alone.
- **No org, no call.** With identity headers set, a call that names no org is refused
  (`MODEL_CALL_UNATTRIBUTED`, logged), as it is with the customer header, unless it is the
  deployment's own (`customer.system()`): a `loom` command run without `--org` or a request
  whose identity was not recorded never goes out as the gateway's default. A `loom` command
  names its `--namespace` too, so its calls are for the agent whose namespace it is; while
  the headers name the agent, a command's call with `--org` and no namespace is refused the
  same way rather than billed to the gateway's default agent.
- **Writer first.** A job's call is for the principal that wrote the row: the subject in its
  `actor` (`human:` or `process:` and a token's subject). A pipeline's own actor
  (`process:extraction-worker`, `process:cli:<command>`, `provenance.PIPELINE_ACTORS`) is no
  principal. A deferred `memory.set_from_messages` stores its enqueuer on the queue row; the
  entity extractor, the embedding worker, projection repair and the code-link judge read the
  writer of the memory they work on. Observe-extract, profile folds and structured profiles
  take the newest principal writer among the observations or facts eligible for their prompt.
  Version orders these writes, so an update counts as a new write. Reflection and the period
  digest take the newest writer of the session's memories (`memory_repo.session_writers`);
  the conflict resolver takes the current row's writer. Only a row that
  records no principal (a conversation turn, a shared-scope vector) takes the agent whose own
  namespace it is in (owned by `sa:<trust>:<agent>`, the home its trust made on the agent's
  first token exchange). Only the deployment's own calls (`customer.system()`) name no one.
- **One identity per call.** A job that batches rows (the embedding worker, `loom reembed`, a
  model rebuild) groups them by the identity they render (`customer.groups`), so one call never
  carries two agents' texts, and one agent's rows in several namespaces share a call. The
  entity extractor also groups by namespace, user and session: its cost cap and cost events
  count by namespace, and each answer is served to readers scoped to its row's user or
  session.
- **Reads.** A trust's claims (`loom.machine_identities`), a namespace's owner and an account's email are read at
  most once a minute per process. A failed read serves the copy in hand; with none the call is
  held (`identity.IdentityUnread`, one of `customer.HOLDS`): it waits rather than go out as
  someone else's, and a job leaves that work for 30 seconds, no attempt spent.
- **Only to the gateway.** The identity headers go only to a host
  `LOOM_INFERENCE_GATEWAY_HOSTS` lists, so setting them requires it. The model client's request
  hook (`server/clients/_http.py`) drops them from any other request, a redirect within the
  same origin included:
  an operator's reranker, a namespace's classifier, Cohere or a provider elsewhere never learns
  whom a call is for. The reranker and classifier post through the model client too.
- **One identity refused.** An answer from a gateway host that
  `LOOM_INFERENCE_IDENTITY_REFUSALS_JSON` lists is the gateway refusing that identity, not a
  provider failure. Each entry names a status and at least one of the error body's `code`,
  `type` or `message` (under `error`), each matched exactly; no word in a message counts. The
  default matches by code an agent over its budget (`budget_exceeded`), denied
  (`agent_denied`) or named incompletely (`identity_incomplete`, `identity_malformed`), and
  waits on `agent_request_limit`; the metering's Anthropic-shaped budget answer carries no
  code, so it is matched by its type and its whole message. An answer the gateway also gives
  for its own failure (`token_unavailable`, `identity_missing`) is left out, so health still
  sees an outage or a misconfiguration. The model client's response hook (`gateway.answered`)
  raises `ModelCallRefused` for an entry under `refused`, so the request answers 403
  `MODEL_CALL_REFUSED` with the gateway's `gateway_status` and `gateway_code`, and
  `ModelCallDeferred` for one under `wait`, answered 503 `MODEL_CALL_DEFERRED` with the
  gateway's `Retry-After`. A request's call asked to wait two seconds or less waits it out once
  and the shared model client sends it again before it is deferred, including after a redirect
  within the same origin.
  Neither answer is retried further or handed to the fallback model, `/v1/health` reads
  nothing from either, and the org's switch is untouched. Both are `customer.HOLDS`, so a job
  preserves the work without spending an attempt. A `code.search` whose listwise pick is
  the refused call does not answer them: it keeps its ranking and sets
  `retrieval_work.pick_failed`, as after a failed pick call, since the gateway refused
  the pick's model and no other call of the search. The call that writes the cause
  sentence after a confident pick is a stage of its own (`code_cause`) on the same
  model: refused, the search keeps its picks and sets `retrieval_work.cause_failed`.
- **A job's hold.** After that answer, a job's calls (`customer.for_org`) for the identity to
  the same origin, path and model are held: refused by the request hook (`gateway.sending`) with
  nothing sent, for `LOOM_INFERENCE_REFUSAL_COOLDOWN_SECONDS` after a refusal and the answer's
  `Retry-After` (at most 5 minutes) after a wait. Its calls to another model or to the
  embeddings go on, and so do other identities'. The customer header is part of the identity. A success at that path and model, from a
  request or a job, ends the hold. A request always asks the gateway, which may take the
  identity back at any time. Any other answer is the provider's, as before: another 403 is a
  provider failure, never retried, and another 429 a rate limit, retried.
- **Skip, not stall.** A job leaves held work out of its next selections while the hold
  lasts (`server/workers/holds.py`), so its batch goes to other identities' work instead of
  filling again with work that would only be held. The extraction queue marks the request
  as `held` with the reason until the hold ends, storing a `running` lease that older
  workers can reclaim after rollback. It claims none of that enqueuer's other
  requests in the namespace meanwhile (by its `enqueued_by` column). The profile fold reads
  four times its slots, gives a held identity's slot to the next one read, and leaves it out
  of its scan; the structured profile worker leaves a held user out until the hold ends.
  The embedding worker records each held stub's `embed_retry_at` without
  spending an attempt. Projection repair excludes held failure IDs before its limit.
  Embedding selection excludes held rows before either limit, including
  when a healthy writer uses the same namespace and agent label. The batch embedders (the
  embedding workers, `loom reembed`, a model rebuild) hold one group at a time (`customer.GROUP_HOLDS`: an org switched off, an
  identity refused, asked to wait or unread), and write the vectors the other groups' calls
  bought. A model rebuild stages those healthy vectors but retains the page's cursor and
  counters until every held row can be rebuilt. Its saved retry deadline survives a worker
  change and prevents provider calls before the hold ends. Verification still rejects a
  lost source vector before publication.

**Why the namespace's owner.** Some rows a job works on record no principal (a conversation
turn, a shared-scope vector), and an agent's token has its own namespace as its home, so the
namespace names the agent the work is for. A row of a shared namespace that records no writer
goes out with the headers that rendered and no agent.

**Why a table of answers.** A gateway's refusal of one identity and its own failure can share a
status (a 403 for an agent not allowed, and for Loom's credential not allowed to act for agents),
and a word in a message is no contract. The table lists the exact answers a gateway gives for
one identity, by their stable code wherever the gateway gives one, and only those hold the
identity rather than read as the provider down.

## Fake providers

The fakes let a keyless install boot, tests run offline and CI stay deterministic. Do not
serve from them. Every fallback is visible:

- It is logged (ERROR for the embedder, WARNING for the LLM).
- `/v1/health` and the dashboard show a `problems` entry: `fake_embedder`,
  `embedder_key_missing`, `fake_llm`, `llm_key_missing`, or `provider_failing:<name>`
  when a real provider's last call failed (`server/observability/problems.py`).
- With `LOOM_REQUIRE_REAL_PROVIDERS=true` the fake entries are errors and health reads
  `degraded`. The HTTP status stays 200; only a ClickHouse outage is 503.

LLM features on the fake answer from a deterministic echo; some skip themselves (the
conversation titler). `LOOM_LLM_PROVIDER=none` is not a fake: it reports none of these
problems ([no server-side LLM](#no-server-side-llm)).

## LLM-driven and deterministic parts

Authorization and direct `memory.set` admission do not call an LLM. The blacklist,
sensitivity checks, conflict and duplicate verdicts, ranking and abstain thresholds
use deterministic rules over the supplied content and retrieval scores.

Model jobs can change the content that reaches storage. Extraction produces facts; the
optional durability verifier filters coding-capture facts using model votes before
persistence. A fact is dropped as non-durable only when every verifier says drop, so a
failed secondary verifier blocks that drop. Same-claim folds, replacements of an earlier
fact and restatements of a stored memory come from the primary alone, so a successful
primary can still apply them. If the primary fails, the batch is kept. The conflict
resolver can revise stored content after a write. These model judgments do not replace
authorization or the direct write's admission checks. Answers, summaries and titles also
use models.

**Why.** A model-decided authorization or admission check cannot be reproduced,
audited or unit-tested, and it adds cost and latency to every write. The deterministic
checks run on the fake provider in CI through the production code path. The cost: a
cosine threshold cannot tell a revision from a contradiction, which is why the conflict
resolver exists. It judges after the write, on the leader, so the write's own admission
stays deterministic.

| Feature                                       | LLM?          | Switch (default)                                                                                                                                                                                                                                                                                                                                                                       |
| --------------------------------------------- | ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.set`, `memory.search` core            | No            | —                                                                                                                                                                                                                                                                                                                                                                                      |
| Conflict and duplicate verdicts               | No, cosine    | `LOOM_CONFLICT_THRESHOLD`                                                                                                                                                                                                                                                                                                                                                              |
| Conflict resolver (after the write)           | Yes           | `conflict_resolver` worker, `LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED` (on unless the LLM provider or the resolver model's provider is fake, or the LLM provider is `none`); `LOOM_CONFLICT_RESOLVER_MODEL` (`gpt-6.1-sol`)                                                                                                                                                               |
| `memory.set_from_messages` extraction         | Yes           | Always; deferred runs through the `extraction_queue` worker                                                                                                                                                                                                                                                                                                                            |
| Extraction verifier (coding captures)         | Yes           | `LOOM_MEMORY_EXTRACT_VERIFY_MODELS` (`claude-opus-5-5`; `""` turns it off); fails open                                                                                                                                                                                                                                                                                                 |
| Link and kind suggestions (coding captures)   | Yes           | `link_suggestions` worker, `LOOM_MEMORY_LINK_SUGGESTIONS_ENABLED` (off by default, and off without a key for `LOOM_MEMORY_LINK_SUGGESTIONS_MODEL`, `gpt-6.1-sol`) and the namespace's `link_suggestions` switch; [link suggestions](../features/memory/link-suggestions.md)                                                                                                            |
| `memory.ask` synthesis                        | Yes           | `LOOM_MEMORY_ASK_SYNTH_MODEL`, `LOOM_MEMORY_ASK_SYNTH_MODEL_CHEAP`, `LOOM_MEMORY_ASK_MID_MODEL`                                                                                                                                                                                                                                                                                        |
| `memory.search` HyDE and fallback helpers     | Yes, bounded  | Per-request `hyde`; `LOOM_MEMORY_SEARCH_FALLBACK_MAX_LLM_CALLS` (2); [none](../features/memory/search-and-ask.md#modes-and-recipes) under `retrieval_budget: "fast"`, `recipe: "fast"` or in `context.pack`                                                                                                                                                                            |
| `memory.search` rerank                        | Yes, opt-in   | Namespace `rerank_endpoint` or per-request `rerank` (`builtin:openai[:model]`, `builtin:cohere[:model]`, a `LOOM_RERANK_ENDPOINTS_JSON` name; `builtin:local[:alias]` is a cross-encoder in the server process, no LLM); `builtin:openai` makes [none](../features/memory/search-and-ask.md#modes-and-recipes) under `retrieval_budget: "fast"`, `recipe: "fast"` or in `context.pack` |
| `knowledge.search` rerank                     | Yes, opt-in   | Per-request `rerank` or `LOOM_KNOWLEDGE_SEARCH_RERANK_DEFAULT` (`builtin:local[:alias]` is a cross-encoder in the server process, no LLM); none in `memory.ask`, `context.pack` or `loom_search`'s repository-docs leg                                                                                                                                                                 |
| Entity extraction                             | Yes           | `entity_extractor` worker, `LOOM_ENTITY_EXTRACT_ENABLED` (on)                                                                                                                                                                                                                                                                                                                          |
| Conversation titles                           | Yes           | `conversation_titler` worker (on; skips on the fake LLM)                                                                                                                                                                                                                                                                                                                               |
| Observation mining, reflection, profile folds | Yes           | `observe_extract`, `reflection_distill`, `profile_consolidation` workers (off)                                                                                                                                                                                                                                                                                                         |
| Structured profiles                           | Yes           | `structured_profile` worker (on; only for a namespace with a profile schema), `LOOM_STRUCTURED_PROFILE_MODEL`                                                                                                                                                                                                                                                                          |
| Code summaries                                | Yes           | `code_summary` worker (off), `LOOM_CODE_SUMMARY_MODEL`                                                                                                                                                                                                                                                                                                                                 |
| `code.ask`                                    | Yes           | `LOOM_CODE_ASK_LLM_MODEL`                                                                                                                                                                                                                                                                                                                                                              |
| Session briefs (`session.brief_save`)         | Yes, optional | `LOOM_SESSION_BRIEF_LLM` (on), `LOOM_SESSION_BRIEF_LLM_MODEL`                                                                                                                                                                                                                                                                                                                          |
| Retrieval-quality judge                       | Yes, sampled  | `LOOM_RETRIEVAL_JUDGE_SAMPLE_RATE` (0)                                                                                                                                                                                                                                                                                                                                                 |
| Embedding recovery, calibration               | No            | —                                                                                                                                                                                                                                                                                                                                                                                      |

Whether an agent calls `memory.set` at all is the client model's decision. The MCP tool
descriptions (`server/transport/mcp_descriptions.py`) describe intent, not a syntax.

### LLM-free reads

`LOOM_READS_LLM_FREE=true` suppresses the generative read steps listed below.
Query embeddings and the explicitly selected rerankers described below can still
call providers, send query or candidate content and incur charges. The HTTP and MCP
transports mark each read request (`Operation.read_only`) while its handler runs
(`server/core/llm_free.py`). Memory search reads this mark through `_is_llm_free`,
the gate the fast posture and `context.pack` use. Of the other guards, the LLM legs check
`no_llm_call()`, which reads the same mark and also holds under `LOOM_LLM_PROVIDER=none`;
the asks' refusal, `memory.brief`, the default and namespace rerankers (which need not be an
LLM) and `namespace.tune` read `reads_llm_free()`. The steps an LLM-free read skips:

- `memory.search`, `search.query` (the MCP `loom_search` tool), `context.pack` and every read built on
  them: no HyDE, graph triples, retry judge, LLM count intent or verb synonyms. The
  spelling-fix and set-expansion embeddings are skipped, so a plain search or pack embeds its query once.
- `code.search`: no HyDE, model-named concept expansion or query expansion; its memo keeps LLM-free
  answers apart.
- Reranking: a reranker is a model call, and an LLM-free read makes only the ones it names. A
  namespace's `rerank_endpoint` and the code and knowledge search defaults
  (`LOOM_CODE_SEARCH_RERANK_DEFAULT`, `LOOM_KNOWLEDGE_SEARCH_RERANK_DEFAULT`) do not run; a
  reranker the request names runs, except `builtin:openai` and code.search's
  `builtin:pick`, which keep the fused order; with no pick there is no cause sentence.
- `tracker.duplicate_check` and `tracker.answer`: no rerank or uncertainty judge; `code.bisect_candidates`:
  no rerank. Each keeps the deterministic answer it already falls back to.
- `memory.ask` and `code.ask` answer 409 `READS_LLM_FREE` naming the setting unless the
  request sets `allow_synthesis=false` / `synthesize=false`, even when a deterministic
  route could answer it. These flags disable fresh synthesis. A `code.ask` cache hit can
  still return a previously synthesized answer. For an uncached retrieval-only
  `code.ask` response, set both `synthesize=false` and `no_cache=true`. `memory.brief`
  asks for the evidence alone and returns it with its unknowns, no answer.
- The sampled retrieval-quality judge queues nothing: both transports record a search's quality inside
  the same mark.
- `namespace.tune` with `draft_entity_types`: no type drafts and no read of their sample; `skipped`
  names the setting. Its other drafts call no model.

Writes (`memory.set_from_messages` extraction, the conflict judge, `knowledge.synthesize`, session briefs)
and the background workers still call models.

### No server-side LLM

`LOOM_LLM_PROVIDER=none` runs no server-side LLM job: the coding agent, or the operator's
own pipeline, is the only model in the loop. It is never inferred. It takes no model, so
`LOOM_LLM_MODEL` stays unset (a set one refuses the load, naming the variable), and the
per-job model settings build no client: `Settings.provider_of` answers `none` for any
model. The embedding model, and the dashboard's Ask AI on `LOOM_ASSISTANT_PROVIDER`, are
apart from it. Embeddings, the rerankers that are not an LLM (`builtin:cohere`, an
endpoint, and `builtin:local`, a cross-encoder in the server process) and a namespace's
`classify_endpoint` still run. Each but a local embedder and `builtin:local` sends its
text to the service it names. Audio and video transcription runs too
(`knowledge_transcribe` needs no LLM): the server sends the media to the transcriber that
`LOOM_DOCUMENT_EXTRACTORS_JSON` routes its format or media type to. Loom's extractor
service with `LOOM_EXTRACTOR_STT=on` recognizes speech itself (backend `local`); a
transcriber whose backend is `openai_compatible` sends the media on to a remote speech
model, and the server sends it media only while `LOOM_KNOWLEDGE_STT_PRICE_PER_MINUTE_USD`
is set (unset, its jobs fail `stt_unpriced`). With no route for an audio or video format
or media type (the keys `audio` and `video`, or one such as `audio/mpeg`), or with
`LOOM_KNOWLEDGE_TRANSCRIBE_ENABLED=false`, no media is sent
([transcription jobs](document-extraction.md#transcription-jobs)).

The three client factories (`get_llm_client`, `get_llm_client_for_model`,
`get_llm_client_without_fallback`) raise `LLMDisabledError`, 409 `LLM_DISABLED` (category
`configuration`, not retried), so a call site that no gate below stops fails closed
instead of reaching a provider. The gates read `Settings.llm_disabled()` when they run.

| Path                                                                           | Under `none`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `memory.set_from_messages`                                                     | Runs its pipeline with an extract step that asks no model, as a session capture does under `LOOM_MEMORY_EXTRACT_SESSION_CAPTURES=false`; `degraded` names `llm: extraction_skipped (LOOM_LLM_PROVIDER=none)`. What needs no model is written as on any capture: the turns as evidence and chunks, a coding session's stated fix record, a premise fact, a request to forget in the user's turns (`forgotten_keys`) with what the user said instead, and the capture-review expiry. No user correction is counted. A `record_schema` request writes its turns as evidence and nothing else: record mode never runs the pipeline, so a request to forget in its turns retires nothing, as with a model. Never a 409, so a client that sends every session keeps its place. |
| `defer=true`, the `extraction_queue` worker                                    | Queued and replayed as before; a replay runs the same steps. A window queued under an LLM and still pending when `none` takes effect is replayed that way too, and is not extracted later.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `observe.crystallize`                                                          | 200 with `enqueued: 0` and a `degraded` note. It marks nothing ready, so the session's observations stay pending: once an LLM is in force, `observe_extract` distils them only after the session is crystallized again, or once their text reaches `LOOM_OBSERVE_EXTRACT_BUFFER_CHARS` (0, off, by default). A session already marked ready when `none` took effect stays marked, and `observe_extract` distils it once an LLM is in force.                                                                                                                                                                                                                                                                                                                              |
| `memory.ask`                                                                   | `source: "retrieval_only"` with its evidence, `abstain_reason: "llm_disabled"` and a `degraded` note; it reads no budget and builds no client.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `memory.brief`                                                                 | Its evidence with `answer: ""` and the same `degraded` note.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `knowledge.synthesize`                                                         | Abstains with `abstain_reason: "llm_disabled"`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `code.ask`                                                                     | A cache hit serves the answer an earlier model wrote (`source: "cached"`, no note), since a cache read calls no model. Its key names the model in `LOOM_CODE_ASK_LLM_MODEL` (`LOOM_LLM_MODEL` is unset), so an entry is served only while that setting names the model that wrote it. On a miss that does not abstain, its units as citations with no answer (`source: "synthesized"`) and a `degraded` note; `no_cache=true` skips the read.                                                                                                                                                                                                                                                                                                                            |
| `conversation.compact`                                                         | Compacts nothing: `reason: "llm-disabled"`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `memory.consolidate`, `knowledge.gaps.draft`                                   | 409 `LLM_DISABLED` before any read or write. The dashboard offers neither **Preview merges** nor **Draft definition**, and says why.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| Reads                                                                          | No HyDE, graph triples, retry judge, LLM count intent, verb synonyms, query expansion, `builtin:openai` or `builtin:pick` rerank, tracker rerank or judge, `code.bisect_candidates` rerank or retrieval-quality judge, as under [LLM-free reads](#llm-free-reads). Unlike there, the spelling-fix and set-expansion embeddings run, and so does a namespace's or a default reranker that is not an LLM.                                                                                                                                                                                                                                                                                                                                                                  |
| `session.brief_save`, `code.draft_doc`, `memory.bulk_set` with `contextualize` | The deterministic brief and purpose; bulk entries are embedded as sent, with a `degraded` note where contexts would otherwise be written (`LOOM_MEMORY_BULK_CONTEXTUALIZE_ALLOWED` on and the batch within `LOOM_MEMORY_BULK_CONTEXTUALIZE_MAX_ENTRIES`); otherwise with no note, as with an LLM.                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Decision reads from documents and pull requests, the curator                   | Wait for a model, as on a missing key.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `namespace.tune` with `draft_entity_types`                                     | No type drafts; `skipped` names the setting.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| The code index                                                                 | Describes no chunk (`describe skipped: LOOM_LLM_PROVIDER=none`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Memory code links                                                              | A recheck grants no judgement, so a changed link stays due for one.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `loom code describe`, `loom code warm`, `loom period-digest --apply`           | Exit 2 unless an LLM saved in Models & keys is in force, read once the command has applied it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |

The workers whose purpose needs an LLM carry `needs_llm` on their registry row:
`conflict_resolver`, `link_suggestions`, `conversation_titler`, `query_history`,
`profile_consolidation`, `structured_profile`, `reflection_distill`, `observe_extract`
and `code_summary`. While the setting holds, the supervisor runs and records no pass of
theirs:

- It reads the setting before a pass and again once the pass is admitted, so a worker
  that waited at the model-work gate while a configuration that sets `none` was applied
  runs no pass either.
- It reads the setting again after the worker's idle interval, else its interval, a
  second at least and a minute at most. A pass that ends while `none` still holds waits
  that long in place of its interval, failed-leg retry or failure hold, so an LLM saved
  from the dashboard starts the running ones within a minute of being in force (for a
  save that queues an embedding rebuild, after the rebuild commits), without a restart.
- One held at boot skips its boot stagger, which runs up to an interval (a week for
  `code_summary`): its first look comes within that wait, offset by its name so an LLM
  coming into force does not start them all at once.
- A step of theirs that calls no model waits with them: `link_suggestions` ends no stale
  job, and the steps of `structured_profile`, `profile_consolidation` and `code_summary`
  that call no model wait too.
- `workers.status` reads a switched-on one as `effective: false` with
  `disabled_reason: "llm_disabled"`.

A pass already running when `none` takes effect (a reset that keeps the embedding applies
it at once, with no drain) takes no further item, since a client it built before then
still sends. An item already started finishes with that client, and the pass leaves the
item whose model step was refused as it was:

| Worker                  | What the pass leaves                                                                                                                                                                                                                                                                                                                                                                            |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `observe_extract`       | None of a session's observations is marked done when `none` kept its replay from extracting, so the session is taken again. A session whose replay returns after asking its model, that the defer list queued or that had no turns to send is marked done, and a note `none` keeps from its model counts as a failed extra, since a second extraction would write the facts again in new words. |
| `conversation_titler`   | The title in flight is written.                                                                                                                                                                                                                                                                                                                                                                 |
| `reflection_distill`    | The label or reflection in flight is written.                                                                                                                                                                                                                                                                                                                                                   |
| `code_summary`          | The cards in flight are written, and no failure is recorded.                                                                                                                                                                                                                                                                                                                                    |
| `link_suggestions`      | The claimed job gets its attempt back.                                                                                                                                                                                                                                                                                                                                                          |
| `structured_profile`    | The user is put back with no wait.                                                                                                                                                                                                                                                                                                                                                              |
| `conflict_resolver`     | The row stays owed.                                                                                                                                                                                                                                                                                                                                                                             |
| `profile_consolidation` | No failure is recorded.                                                                                                                                                                                                                                                                                                                                                                         |
| `query_history`         | No failure is recorded, and the definition draft keeps no claim.                                                                                                                                                                                                                                                                                                                                |

A code-index purge does not wait on `code_summary` while it is held: a card or tombstone
that a pass begun before `none` took effect still writes to the namespace being erased
fails `verify.residue`, and the saga is repeated
([code-index operations](../operations/code-index-operations.md)).

A held worker runs no pass that could end the failure streak its last passes left, so
`ops.incidents` and `ops.health`'s `workers` check leave it out, and its
`loom.worker.consecutive_failures` reads 0 from the moment `none` takes effect. The
process that applies the configuration publishes the zero for each worker it supervises
that `none` holds (`WorkerSupervisor.publish_llm_holds`), whatever wait the worker is in:
its interval, a failure hold, which can last the whole interval, or a failed-leg retry. A
held worker's look at the setting publishes nothing, and a pass that ends while `none`
still holds publishes 0. The supervisor reads the setting for that zero and for the held
wait when the pass ends, so a pass that `none` reached and that ends after an LLM is
configured again keeps its streak and waits its own interval.

`entity_extractor` has no `needs_llm`, since its mirror heal calls no model: under `none`
its pass reads no candidate and calls no model, so it stamps no sentinel on a row whose
value reads as high, and it still copies the entities onto a search row that missed
them, every `LOOM_ENTITY_HEAL_INTERVAL_SECONDS`.

Under `none` the conflict resolver's switch resolves off, and a load that also sets
`LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED=true` is refused. Unset, over an environment that
sets `none`, the switch follows the LLM a Models & keys configuration applies
(`Settings.follow_llm_configuration`) and goes back with a reset to the environment or a
save that keeps the environment's LLM (**No LLM (server environment)**), which leaves
`none` in force; over any other environment it keeps the answer it had at load. It follows
by the load's rule, which reads the providers of the LLM and of
`LOOM_CONFLICT_RESOLVER_MODEL` and no key, and the judge stays that model, which a
configuration does not set: once a saved LLM is in force over `none`, writes are marked
for the resolver, and they wait, unjudged, for that model's provider key as they would
after a start with the same LLM. A save is in force once it is applied, and one that also
queues an embedding rebuild is applied only when the rebuild commits: until then `none`
holds, the switch stays off and no write is marked. The supervisor reads the switches only
when it starts, so it starts the `conflict_resolver` worker also while its unset switch
waits for an LLM (the row's `starts_while`, `Settings.conflict_resolver_waits_for_llm`);
`needs_llm` holds its passes until the saved LLM is in force, and they run within a minute
of that, with no restart. Each pass reads the switch, so a saved LLM that leaves it off (a
fake `LOOM_CONFLICT_RESOLVER_MODEL`) leaves the started worker idle: it reads no row and
reports no model unavailable.

`/v1/health` reports `llm_jobs_enabled: false` and no `fake_llm` or `llm_key_missing`
problem, also under `LOOM_REQUIRE_REAL_PROVIDERS=true`; `loom doctor` passes its
`llm_provider` line and says what is off. The dashboard's Ask AI runs on
`LOOM_ASSISTANT_PROVIDER`, which this setting does not change. A build without `none`
refuses to load with it, so set it once every replica runs a build that takes it. Let the
extraction queue drain first, and in Models & keys before a reset to such an environment
or a save that keeps its LLM while a saved one is in force; the reset's confirmation and
the form ask for that drain when `GET /v1/admin/models` reports
`environment_llm_provider: "none"` beside another LLM: a deferred window still pending
when `none` takes effect is replayed without extraction and marked done, and an LLM
configured later does not extract it. `memory.extraction_status` reports `pending: 0` for
a namespace whose queue has drained (`loom memory extractions` prints `0 waiting`).

**Why.** A deployment that does not want the server to call a model (cost, data
residency, or an agent that already does the reasoning) gets a defined answer from every
path instead of a fake's echo or a missing-key fallback. The capture and read paths
degrade to their LLM-free parts and say so, because the clients that send them run
unattended; only the ops whose whole output is a model's refuse. The factory refusal is
the backstop that keeps a missed call site from reaching a provider. The cost: entity
tags, extracted facts, conflict verdicts and synthesized answers do not exist, and windows
captured or replayed under `none` are not extracted later unless they are sent again. A
session crystallized under `none` is distilled later only once it is crystallized again
(or its observations reach the buffer threshold), while one already marked ready when
`none` took effect is distilled once an LLM is in force.

## Prompts

Prompts are Python constants, versioned with the code:

| Prompt family                                                                  | Where                                                                                                                         |
| ------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| Fact extraction, judge, retry addendum                                         | `server/memory/domain/extraction_prompts.py`; assembled in `server/memory/app/extract/prompts.py`                             |
| Search helpers (HyDE, iterative judge, derived intent, triples, verb synonyms) | `server/memory/domain/search_prompts.py`                                                                                      |
| Rerank                                                                         | `server/memory/app/rerank.py`                                                                                                 |
| `memory.ask` synthesis                                                         | `server/memory/app/ask/prompts.py`                                                                                            |
| Worker prompts                                                                 | The worker modules (`code_summary`, `conversation_titler`, `profile_consolidation`, `structured_profile`, `entity_extractor`) |

Which model runs each job is set in one place, the `Models` section of `server/settings/catalog.py`
([models per job](../operations/deployment.md#models-per-job)). Recalled memory
inside a prompt is fenced as data ([security](security.md#prompt-safety)).

**Extraction output repair** (`extract_from_messages` in
`server/memory/app/extract/extract.py`):

- a parse failure that looks like truncation retries with double the token budget (up to
  8192), then keeps the complete fact objects;
- any other parse failure retries once with a stricter addendum;
- a non-trivial input that yields no facts gets one more retry.

**Langfuse.** `scripts/codegen/push_langfuse_prompts.py --write` (with
`LOOM_LANGFUSE_URL` and `LOOM_LANGFUSE_ADMIN_TOKEN`) publishes the prompt constants under
fixed names and records each prompt's text hash and version in
`server/observability/langfuse_prompts.lock.json`. Nothing fetches prompts at run time.
The lockfile lets generation spans carry the prompt's name, version and hash
(`server/observability/genai.py`).

**Why prompts are code.** A prompt change is a behaviour change measured by the
benchmarks. In the diff, it is reviewed, benched and rolled back with the code that
parses its output. Editing a prompt needs a deploy.

## Cost accounting

Provider clients report available usage to a per-op accumulator
(`server/observability/cost_accumulator.py`). Both transports bind it per request; the
worker supervisor binds it per pass. Prices come from `PRICE_PER_1K_TOKENS` in the same
module, with cache-read and cache-write multipliers. A request past its model's
long-context threshold (`_LONG_CONTEXT`, cached input counted) bills every token at that
tier's multiples of those rates. An unlisted model contributes a
zero cost estimate and logs one warning. Missing embedding usage also leaves the
numeric ledger incomplete. These zeros do not establish zero provider spend.

Generation spans omit unpriced cost and set `loom.llm.cost_unknown`. Embedding spans
set `loom.embed.cost_unknown` or `loom.embed.usage_unknown` when price or usage is
unavailable. Treat those gaps as unknown when comparing total deployment cost.

The op's `loom.agent_events` row carries `upstream_cost_usd`, `embedding_tokens`,
`input_tokens`, `output_tokens`, `llm_calls`, the dominant model (`model`, the LLM model
it spent most on) and `cost_by_model` (`emit_agent_event` in
`server/observability/ledger.py`). `cost_by_model` holds one entry per model the op
called, LLM or embedder, costliest first: its calls, its uncached input, cache reads and
writes, its output and its cost (`_Accumulator.breakdown`). Past eight models the rest
fold into one `(other)` entry, and the entries' costs sum to `upstream_cost_usd` to the
micro-dollar. Cache savings appear per answer
(`llm_cache_saved_usd` on `memory.ask`) and in the event's `args`
(`out_llm_cache_saved_usd`). See [cost and usage](../features/observability/cost-and-usage.md).

## Changing a default

The dev defaults are the fakes. Production sets `LOOM_EMBEDDING_MODEL` and
`LOOM_LLM_MODEL` explicitly; the commented provider block in `.env.example` uses
`text-embedding-3-large` at 3072 dimensions and `gpt-6-luna`.

**Run `make bench-quick` before changing either default** or opting into the Anthropic
provider. It runs a 30-question sample of the long-memory benchmark (`bench/longmemeval.py`)
against a running server with an answer judge and writes a CSV under `/tmp`. It needs
real providers. See [running benchmarks](../benchmarks/running.md).

## Invariants

- A process serves one embedder and one default LLM client at a time. Dashboard
  configuration can replace the cached clients; changing the embedding space requires a
  rebuild.
- Vectors of different `embedding_model` values are never compared.
- The served embedder falls back to the fake only when its key is missing, and says so on
  `/v1/health`. A secondary embedder never falls back.
- A search always has a threshold: namespace calibration, else boot calibration, else the
  scalar settings.
- Authorization and direct memory-write admission do not call an LLM; capture
  verification and later conflict resolution can filter or revise content.
- A fallback model's answer is never cached.
- Provider usage reported to the accumulator lands on the `agent_events` row of the
  op or pass that made it; unavailable usage and prices leave accounting gaps.

## Source entry points

| What                      | Where                                                                                                                         |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| Embedder selection        | `server/embedding/embedder.py` (`provider_for`, `get_embedder`, `probe_embedding_dim`)                                        |
| Embedding cache           | `server/embedding/_cache.py`                                                                                                  |
| Provider retry and guards | `server/embedding/_provider.py`, `server/llm/_retry.py`                                                                       |
| LLM selection             | `server/core/llm_provider.py` (`resolve_llm_provider`), `server/llm/client.py` (`get_llm_client`, `get_llm_client_for_model`) |
| No server-side LLM        | `Settings.llm_disabled`, `server/core/llm_free.py` (`no_llm_call`), `server/workers/registry.py` (`needs_llm`)                |
| Fallback model            | `server/llm/fallback.py` (`FallbackLLMClient`)                                                                                |
| Response cache            | `server/llm/cache.py` (`CachedLLMClient`)                                                                                     |
| Calibration               | `server/memory/app/embedder_calibration.py`, `server/memory/workers/recalibration.py`                                         |
| Re-embed                  | `server/memory/app/reembed.py` (`reembed_all`)                                                                                |
| Prompts                   | `server/memory/domain/extraction_prompts.py`, `server/memory/domain/search_prompts.py`                                        |
| Prompt publishing         | `scripts/codegen/push_langfuse_prompts.py`                                                                                    |
| Cost                      | `server/observability/cost_accumulator.py`, `server/observability/ledger.py`                                                  |
| Provider problems         | `server/observability/problems.py`                                                                                            |

## Related

- [Extraction](../features/memory/extraction.md): what the extractor produces.
- [Retrieval and ranking](../concepts/retrieval-and-ranking.md): where the thresholds act.
- [Langfuse](../features/integrations/langfuse.md): traces and prompt links.
- [Benchmarks](../benchmarks/overview.md): how changes are measured.
