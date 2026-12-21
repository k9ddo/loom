# Configure models and API keys

Your coding agent, Loom's internal LLM and Loom's embedding model are separate choices.
You can connect Claude Code to a Loom server using OpenAI models, or Codex to a server
using Claude. The agent does not need to use the same provider as Loom.

| Choice                                           | What it does                                                           | Where to configure it                                      |
| ------------------------------------------------ | ---------------------------------------------------------------------- | ---------------------------------------------------------- |
| Your agent: Claude Code, Codex or another client | Runs your coding or assistant workflow and calls Loom's tools.         | In that client; connect it with a Loom token.              |
| Loom's LLM                                       | Extracts facts, summarizes sessions and generates answers inside Loom. | The server's provider, model and API key settings.         |
| Loom's embedding model                           | Makes memories, documents and code searchable by meaning.              | The server's embedding model, dimensions and provider key. |

`LOOM_API_KEY` is a token for accessing **Loom**. It is different from
`OPENAI_API_KEY`, `ANTHROPIC_API_KEY` and `GEMINI_API_KEY`, which pay for the server's
model calls. Keep provider keys on the server; connecting an agent does not transfer its
subscription credentials or API keys to Loom.

## What works without provider keys?

The released Docker installation embeds with `local` (bge-small, 384 dimensions, on CPU
from files the image carries) and selects the `fake-echo-1` LLM, unless the installer
set a local model server ([a model server on your
machine](#a-model-server-on-your-machine-no-api-key)). It boots without provider keys or
network: storage, the dashboard, structural code indexing and semantic search work,
though a hosted embedder retrieves better on paraphrase-heavy questions. Searches can
rerank with `builtin:local`, a cross-encoder on the server's CPU from files the image
carries; its other alias, `jina-v1-turbo`, is served once `LOOM_LOCAL_RERANKERS` lists it
and needs network when first named
([reranker](../concepts/retrieval-and-ranking.md#the-rank-expression)). The fake LLM
does not produce meaningful extracted facts, summaries or generated answers. A
checkout's `.env` selects `fake-ngram-3072` embeddings, which match on character
overlap. An upgraded installation keeps the embedder its `~/.loom/.env` names; switching
it to `local` requires [rebuilding stored embeddings](#apply-changes-and-check-the-result).

To choose another embedding model, configure a supported local or hosted provider and
[evaluate retrieval on your content](evaluate.md). For automatic fact extraction,
summaries and generated answers, configure an LLM too. An LLM alone does not replace an
embedding model; an embedding model alone does not generate answers. With no embedding
configured, a checkout's server uses its fake embedder; it does not skip embedding.

Some hosted providers also fall back to fakes when their key is missing. Check
`fake_embedding`, `fake_llm`, `providers_degraded` and `problems` in `/v1/health`, then
save and retrieve a test fact and try an answer. An invalid key or inaccessible model can
still cause provider calls to fail; a running server is not proof of working model access.
Use `LOOM_REQUIRE_REAL_PROVIDERS=true` in environment-based deployments to make fake or
keyless providers a degraded-health condition.

## Choose a setup

| What your organization has                     | Loom LLM                                       | Embeddings                                                       |
| ---------------------------------------------- | ---------------------------------------------- | ---------------------------------------------------------------- |
| OpenAI API access                              | An available OpenAI model                      | OpenAI; one API key can serve both roles.                        |
| Anthropic plus an approved embedding provider  | An available Claude model                      | OpenAI, Gemini or a compatible endpoint, with its key.           |
| Anthropic API access only                      | An available Claude model                      | The bundled `local` embedder needs no additional API key.        |
| AWS role with Bedrock model access             | A permitted Bedrock model or inference profile | Cohere Embed v4 through Bedrock, or another configured embedder. |
| Google Cloud identity with Vertex AI access    | A permitted Gemini publisher model             | A separately configured embedder.                                |
| No provider key; a model server on the machine | A local model (`local`)                        | The `local` embedder the image carries.                          |

**One OpenAI API key is enough for both roles; an Anthropic key is not required.**
In Models & keys, choose a hosted LLM and leave the displayed per-job overrides blank
to use it for those jobs, including capture verification and retrieval judging.
Background settings such as the conflict resolver are configured separately; use the
[per-job recipe](#keep-every-llm-job-on-your-chosen-provider) to route them explicitly.

Choose the bundled `local` embedder, OpenAI, Google Gemini, [Bedrock](#amazon-bedrock)
or an **OpenAI-compatible embedding endpoint**. OpenAI embeddings use an embedding model
such as `text-embedding-3-large`, not a GPT chat model. Claude can handle Loom's LLM
jobs with a separately configured embedder. Hosted embedders use their supported
API-key, workload-token or AWS authentication. Anthropic does not provide its own
embedding model; Voyage is not a built-in Loom provider. See [Anthropic's embedding
guidance](https://platform.claude.com/docs/en/build-with-claude/embeddings).

Loom's internal model jobs can authenticate with provider API keys, gateway workload
tokens, deployment AWS credentials, or Google Application Default Credentials. Local
models can run without provider credentials.
Coding-agent CLI logins and subscriptions do not configure Loom's internal providers;
your external agent's choice of provider is independent.

## Set the server configuration

### Recommended: use the dashboard

As a platform administrator, open **Settings → Models & keys** (also available during Setup).
Choose your LLM and embedding provider, enter their model IDs and API keys, then click
**Test & apply**. With a local LLM, a blank list of verification models disables capture
verification. The [conflict resolver](#keep-every-llm-job-on-your-chosen-provider) keeps its separate setting.
Saved dashboard settings override the environment and are encrypted in ClickHouse.
**No Docker restart or Compose command is needed.** Key and LLM updates apply live;
embedding changes start the rebuild described below. **Use environment
configuration** removes those overrides and restores this server's startup settings;
it does not reload an edited `.env` file. Changing the embedding space requires a rebuild.

When the server starts with `LOOM_LLM_PROVIDER=local`, leave **LLM provider** on
**local (server environment)** to change only the embedder. Loom checks the embedder
and keeps the startup LLM, its live API root and its per-job settings, including a disabled
capture verifier. You can select this option again after saving another LLM without
resetting the embedder.

To set the LLM here, choose **Local model server (no key)**. Enter the model ID and
the HTTP or HTTPS API root as the Loom server sees it, such as
`http://localhost:11434/v1`. Leave out credentials, query parameters and fragments.
**Test & apply** sends a short request to `/chat/completions` under that root.
For a host outside loopback, list the host with a reason in
[`LOOM_MODEL_ENDPOINT_INSECURE_ALLOWED`](../architecture/security.md#model-endpoint-posture).
The deployment's inference gateway rules still apply. A local Ask AI keeps using
`LOOM_LOCAL_LLM_BASE_URL`. As in the [installer preset](#a-model-server-on-your-machine-no-api-key),
capture verification stays off unless you name verification models under **Advanced
models per job**. Choosing a model here leaves the conflict resolver's switch alone.

The dashboard's embedding choices are the hosted providers and the local models
(`local`, `local:bge-base`, `local:minilm`), which run on the server with no key. The
image carries `local`; the first check of another local model downloads its files into
`LOOM_LOCAL_EMBEDDING_MODEL_DIR`, which must be writable. Under the Helm chart's
read-only root filesystem that is a directory under `/app/var`, which then holds every
local model, `local` included: each new cache volume downloads them on first use (with
the chart's default `emptyDir`, every new pod) and needs egress to Hugging Face. To keep
the released stack's `local` embedder and add a real LLM, change only the LLM: the
embedding space is unchanged, so nothing is re-embedded. Before running an earlier image
after saving a local embedder, local LLM or embedding-only setup, reset the model settings to the environment
([rollback](../operations/upgrades.md#rollback)).

For dashboard embedding changes, Loom queues that rebuild automatically and keeps
data-plane requests paused until verification, publication and cleanup finish.
Models & keys shows the phase and progress; a failed job stays paused and offers
retry from its saved cursor, or, until it switched stored vectors to the new model,
discard, which keeps the models in force and resumes requests. Keep the ClickHouse volume and the original
`LOOM_JWT_SECRET`, which seals the stored provider keys, when recreating containers. Rebuilds make provider calls and may
take time and incur fees proportional to the indexed content. The rebuild publishes
to local MergeTree tables only. The first embedding choice on an install with no
stored vectors, such as a fresh install that has stored nothing yet, switches
directly with no rebuild. Once vectors exist on replicated or shared storage, such
as ClickHouse Cloud, Models & keys locks
the embedding fields and the server refuses an embedding change before pausing
anything: change the embedding model in the environment instead and re-embed each
index as described [below](#apply-changes-and-check-the-result). Lost remote-process recovery remains a documented limitation in
[provider reconfiguration](../architecture/provider-reconfiguration.md).

The token settings are separate: they configure agent access to Loom, not model-provider credentials.

### Alternative: configure the environment

For automated deployments, edit `~/.loom/.env` (or the directory selected with
`LOOM_INSTALL_DIR`). For a source checkout, edit the repository's `.env`.
Replace existing entries instead of appending duplicate keys. These settings are the
startup baseline. Saved dashboard overrides take precedence. After editing the file,
[apply the changes](#apply-changes-and-check-the-result). For an existing stack, keep
its vector width when the model supports it. For example, `text-embedding-3-large`
accepts `LOOM_EMBEDDING_DIM=384` on the released stack as well as the 3072 below.

### OpenAI for both roles

```dotenv
LOOM_LLM_PROVIDER=openai
LOOM_LLM_MODEL=gpt-6-luna
OPENAI_API_KEY=<your OpenAI API key>
LOOM_EMBEDDING_PROVIDER=openai
LOOM_EMBEDDING_MODEL=text-embedding-3-large
LOOM_EMBEDDING_DIM=3072
LOOM_REQUIRE_REAL_PROVIDERS=true
```

The examples use Loom's shipped model defaults. Choose a model enabled for your API
account. Setting a key alone does not change the stock installer configuration, which
names its providers explicitly (the local embedder and the fake LLM).

### Claude for the LLM

```dotenv
LOOM_LLM_PROVIDER=anthropic
LOOM_LLM_MODEL=claude-sonnet-5-5
ANTHROPIC_API_KEY=<your Anthropic API key>
LOOM_REQUIRE_REAL_PROVIDERS=true
```

Then choose an embedding configuration:

```dotenv
# OpenAI embeddings
LOOM_EMBEDDING_PROVIDER=openai
LOOM_EMBEDDING_MODEL=text-embedding-3-large
LOOM_EMBEDDING_DIM=3072
OPENAI_API_KEY=<your OpenAI API key>
```

```dotenv
# Or Gemini embeddings
LOOM_EMBEDDING_PROVIDER=gemini
LOOM_EMBEDDING_MODEL=gemini-embedding-001
LOOM_EMBEDDING_DIM=3072
GEMINI_API_KEY=<your Gemini API key>
```

```dotenv
# Or the bundled local embedder, with no embedding key
LOOM_EMBEDDING_PROVIDER=local
LOOM_EMBEDDING_MODEL=local
# Delete any LOOM_EMBEDDING_DIM line: a local model sets its own width (384 here).
```

The server image carries the local model; a source install needs the `local-embedder`
extra and downloads missing model files on first use. On the released stack it is
already the embedder ([keep it](#recommended-use-the-dashboard)).

For another service that implements the OpenAI embeddings API, configure its API
root, model ID and native output width:

```dotenv
LOOM_EMBEDDING_PROVIDER=compatible
LOOM_EMBEDDING_BASE_URL=https://embedding-provider.example/v1
LOOM_EMBEDDING_MODEL=your-embedding-model
LOOM_EMBEDDING_DIM=768
LOOM_EMBEDDING_API_KEY=<your embedding provider API key>
# Enable only if the endpoint accepts the optional dimensions parameter:
LOOM_EMBEDDING_SEND_DIMENSIONS=false
# The tokens one input may hold, as the model states its context; 0 = unknown:
LOOM_EMBEDDING_MAX_INPUT_TOKENS=8192
```

With a known limit, Loom refuses an input past 0.8 of it before the call and cuts a long
query or memory to fit, since its own token count is not the model's
([input limits](../architecture/llm-architecture.md#input-limits)). With 0, inputs are
sent whole.

The base URL is the API root; Loom appends `/embeddings`. Use HTTPS for remote services.
HTTP is supported for private self-hosted endpoints, but transmits the key and content
unencrypted. Compatibility requires indexed float-array responses with the configured
width; a provider using a different API needs its own adapter. [Rebuild existing
embeddings](../architecture/llm-architecture.md#changing-the-embedder) when changing the
embedding space. If a replacement endpoint serves different weights under the same model
ID, configure it to expose a distinct model ID and use that ID for the rebuild. The
re-embed command skips rows already labeled with the configured model ID; changing only
the endpoint does not rewrite those rows, even if the vectors differ at the same width.

### Amazon Bedrock

Native Amazon Bedrock uses the server's AWS SDK credential chain, including deployment
roles, and needs permission to invoke the selected models or inference profiles. The
server image includes the AWS SDK; a source install needs its `aws` extra. Activate the
provider only after every server and worker supports it. AWS credentials stay in the
deployment; they are not entered as model-provider API keys in Models & keys.

```dotenv
LOOM_LLM_PROVIDER=bedrock
LOOM_LLM_MODEL=<model-or-inference-profile-id>
LOOM_BEDROCK_REGION=us-east-1
LOOM_REQUIRE_REAL_PROVIDERS=true
```

Replace the model ID and region with ones your deployment can invoke; there is no
implicit Bedrock model. Keep the current embedder, or configure Cohere Embed v4
separately, using an available model or inference profile, for example:

```dotenv
LOOM_EMBEDDING_PROVIDER=bedrock
LOOM_EMBEDDING_MODEL=us.cohere.embed-v4:0
LOOM_EMBEDDING_DIM=1536
```

Changing the embedding provider requires rebuilding existing vectors. Missing or expired
AWS credentials fail rather than selecting a fake provider. Native Bedrock cannot be
used when an inference gateway is required. See [native Bedrock](../architecture/llm-architecture.md#native-bedrock)
for IAM resources, regional availability, supported dimensions and request limits, and
[per-job settings](#keep-every-llm-job-on-your-chosen-provider) for model overrides.

Bedrock model and inference-profile IDs are not in Loom's price table
([unpriced models](../features/observability/cost-and-usage.md#limits-and-failure-modes)),
so check their spend in AWS billing.

### Vertex AI

Use Vertex AI for Loom's text model calls, including memory extraction and synthesis.
Enable the Vertex AI API, then give the deployment identity
`aiplatform.endpoints.predict` on the target project. On GKE, use
[Workload Identity Federation](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/workload-identity).
On Cloud Run, assign the service account to the service. For a local source install,
`gcloud auth application-default login` supplies development credentials. The Loom
process must be able to discover those credentials through
[Application Default Credentials](https://docs.cloud.google.com/docs/authentication/provide-credentials-adc).

```dotenv
LOOM_LLM_PROVIDER=vertex
LOOM_LLM_MODEL=gemini-3.5-flash-lite
LOOM_VERTEX_PROJECT=<google-cloud-project-id>
LOOM_VERTEX_LOCATION=global
```

Select a region, `eu`, `us`, or `global` where the model is available. Choose an
endpoint that meets your data residency requirements. Activate Vertex AI or change
its location after all server and worker replicas support the selected configuration.
Before rolling back to a build that rejects that location, restore a location and
model the target build supports. If Models & keys has saved settings, use **Use
environment configuration** to restore the deployment settings. If the reset changes
the embedder, Loom rebuilds the vectors.

Vertex AI uses deployment credentials and requires no provider API key. Run
`loom doctor` to check the configuration, then try a Loom operation that makes a
model call to verify the identity can invoke the model. A per-job override can use
`vertex:gemini-3.5-flash-lite`. Configure embeddings separately.
See [Vertex AI architecture](../architecture/llm-architecture.md#vertex-ai)
and [GKE setup](../operations/kubernetes.md#vertex-ai-on-gke).

#### Use local credentials with Docker Compose

For local development on Linux, run `gcloud auth application-default login` on the
Docker host. The ADC file is owned by your host user and has mode `0600`. With
standard Docker Engine UID mapping, grant the Loom container's UID (`999`) read
access with `setfacl`.

```bash
setfacl -m u:999:r-- "${CLOUDSDK_CONFIG:-$HOME/.config/gcloud}/application_default_credentials.json"
```

If the filesystem lacks ACLs, mount a separate credential file owned by the mapped
container UID with mode `0600`. Keep access limited to the identities that need it.
With rootless Docker, user namespace remapping or Docker Desktop, check how the
container's UID maps to the host before granting access.

Add this to `compose.override.yaml` next to the stack's `compose.yaml`. If you use
explicit `-f` flags, include the override last. If you mount a separate
credential file, set `source` to its absolute path.

```yaml
services:
  loom:
    environment:
      GOOGLE_APPLICATION_CREDENTIALS: /run/gcloud/application_default_credentials.json
    volumes:
      - type: bind
        source: ${CLOUDSDK_CONFIG:-${HOME}/.config/gcloud}/application_default_credentials.json
        target: /run/gcloud/application_default_credentials.json
        read_only: true
        bind:
          create_host_path: false
```

From the Compose directory, recreate Loom and check that the container user can
read the file. If you regenerate the credentials, check the file permissions
again before recreating Loom.

```bash
docker compose up -d --force-recreate loom
docker compose exec -T loom sh -c 'test -r "$GOOGLE_APPLICATION_CREDENTIALS"'
```

#### Use Vertex AI for Ask AI

After all server replicas support Vertex AI for the assistant, add these settings
alongside `LOOM_VERTEX_PROJECT` and `LOOM_VERTEX_LOCATION`. The assistant uses the
deployment's Application Default Credentials. Restore the previous assistant settings
before rolling back to a build without this provider.

```dotenv
LOOM_ASSISTANT_ENABLED=true
LOOM_ASSISTANT_PROVIDER=vertex
LOOM_ASSISTANT_MODEL=gemini-3.5-flash-lite
```

See [native assistant setup](../operations/assistant.md#configuration) for the model
pricing and budget settings.

### Keep every LLM job on your chosen provider

Loom supports different models for different jobs, but you do not need accounts with
multiple LLM providers. Add these settings **after** `LOOM_LLM_MODEL` to have the
normally provider-specific jobs use your selected model:

```dotenv
LOOM_MEMORY_EXTRACT_VERIFY_MODELS=${LOOM_LLM_MODEL}
LOOM_CONFLICT_RESOLVER_MODEL=${LOOM_LLM_MODEL}
LOOM_SESSION_BRIEF_LLM_MODEL=
LOOM_CODE_BISECT_LLM_RERANK_MODEL=
LOOM_TRACKER_DUPCHECK_RERANK_MODEL=
LOOM_RETRIEVAL_JUDGE_MODEL=
```

Compose and Loom's dotenv loader expand the verifier's model from the earlier entry.
The empty values above inherit the main LLM. This keeps the capture verifier enabled;
an empty verifier list would disable it. Remove any other cross-provider model overrides
you added previously, including fallback, synthesis and reranking models.

The conflict resolver can retire superseded memories. Validate a replacement judge
against your own conflicts before automatic resolution; set
`LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED=false` while evaluating it.

These settings matter: some shipped advanced defaults name Claude or OpenAI models
explicitly, and an override with no provider key can fall back to the fake client.
Using one model across jobs is a convenience configuration, not the configuration behind
every published benchmark. Tune individual jobs later using
[models per job](../operations/deployment.md#models-per-job).

### A model server on your machine, no API key

`LOOM_LLM_PROVIDER=local` runs Loom's LLM jobs on a chat-completions server you run:
[Ollama](https://ollama.com), llama.cpp's `llama-server`, or any server that speaks the
OpenAI chat-completions format. Loom sends it no key. With the released stack's `local`
embedder, nothing leaves the machine.

A new install run from a terminal offers this when Ollama answers on `localhost:11434`;
`LOOM_LOCAL_MODELS=ollama` in front of `sh loom-install.sh` sets it without asking, on a
new install or an existing one, and `LOOM_LOCAL_MODELS=off` never offers it. Loom Lite
offers and writes the same preset ([on Loom Lite](#on-loom-lite)). The installer writes:

```dotenv
LOOM_LLM_PROVIDER=local
LOOM_LLM_MODEL=qwen3:4b-instruct-2507-q4_K_M
LOOM_LOCAL_LLM_BASE_URL=http://host.docker.internal:11434/v1
LOOM_MODEL_ENDPOINT_INSECURE_ALLOWED={"host.docker.internal":"the model server on this machine"}
LOOM_MEMORY_EXTRACT_VERIFY_MODELS=
LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED=false
LOOM_LLM_REQUEST_TIMEOUT_S=1800
LOOM_EXTRACTION_QUEUE_MAX_BATCHES_PER_PASS=1
LOOM_EXTRACTION_QUEUE_MAX_PASS_SECONDS=3600
LOOM_EXTRACTION_QUEUE_MAX_ATTEMPTS=2
LOOM_ENTITY_EXTRACT_ENABLED=false
LOOM_SESSION_BRIEF_LLM_MODEL=
LOOM_CODE_BISECT_LLM_RERANK_MODEL=
LOOM_TRACKER_DUPCHECK_RERANK_MODEL=
LOOM_RETRIEVAL_JUDGE_MODEL=
```

The preset turns off the two jobs that remove facts on a model's judgment, whose
thresholds were set on hosted models: the capture verifier, which drops a fact every
verifier model calls not durable, and the background
[conflict resolver](../features/memory/conflicts-and-refusal.md#the-conflict-resolver),
which retires an older row it judges replaced. A small model's misjudgment there would
lose facts. Writes still flag conflicts for the Review queue; set
`LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED=true` with the key for
`LOOM_CONFLICT_RESOLVER_MODEL` (`gpt-6.1-sol`, OpenAI) to judge them. On an existing
install, a configuration saved in Models & keys wins over `.env`, and so does an Admin →
Settings override of `LOOM_LOCAL_LLM_BASE_URL`,
`LOOM_EXTRACTION_QUEUE_MAX_BATCHES_PER_PASS` or `LOOM_EXTRACTION_QUEUE_MAX_ATTEMPTS`:
after the restart, choose **Use environment configuration** in Models & keys and reset
each such override in Admin → Settings for the preset to apply.

The container reaches the server over plain HTTP with no key, so the preset also allows
`host.docker.internal` to receive restricted content
([model endpoint posture](../architecture/security.md#model-endpoint-posture)); an
upgrade adds the same line to a `.env` whose local model is there and that holds no
allowance, and keeps one it holds. An Admin → Settings override of
`LOOM_MODEL_ENDPOINT_INSECURE_ALLOWED` wins over that line, so restricted content reaches
the local model only while the override names that host too.

Pull the model first (`ollama pull qwen3:4b-instruct-2507-q4_K_M`, about 2.5 GB). It is
Qwen3 4B Instruct, under Apache-2.0, pinned to its full tag: Ollama's bare `qwen3:4b` is a
thinking-only build (see **Thinking** below). Give Ollama a context window that holds
Loom's prompts: extraction sends about 15,000 tokens, and Ollama cuts a longer prompt to
its window without an error (its default on a CPU is 4,096 tokens), so run it with
`OLLAMA_CONTEXT_LENGTH=32768`. The model reads up to 262,144 tokens; at 32,768 it takes
about 8 GB of memory. A CPU can take many minutes to read a prompt that long, so the
preset waits `LOOM_LLM_REQUEST_TIMEOUT_S=1800` seconds for a reply rather than the hosted
default of 300. A call's retries must start within `LOOM_LLM_RETRY_TOTAL_S` (120 s by
default), and the budget never cuts an attempt in flight, so a call that timed out after
1800 s is not tried again: a server that timed out answers no faster a second time.
Retries to one provider are also held to its retry share
(`LOOM_UPSTREAM_RETRY_BUDGET_RATIO`), never fewer than 3 a minute, which is what a quiet
server gets. A fast failure, such as a model server still loading its model, is therefore
retried up to 3 times within about 4 s, and a server that takes longer to load fails the
call with 503 `RETRY_BUDGET_EXHAUSTED`, whose `Retry-After` says when to send it again.

The worker that replays the captures the coding plugins send gives a pass a deadline, so
the preset lets a deferred-extraction pass run an hour on one batch
(`LOOM_EXTRACTION_QUEUE_MAX_PASS_SECONDS`, by default four of its intervals, at least 60 s
and at most 900; a batch's lease is kept at least a minute longer). On a `local` provider
a capture cut short (at that deadline, or by Loom shutting down) or whose call ran out its
timeout spends one of its `LOOM_EXTRACTION_QUEUE_MAX_ATTEMPTS=2` attempts, so a session
too long for the machine ends `failed` (`memory.extraction_status` shows `cancelled` or
the timeout) instead of holding the queue: a long session can need several calls in a
row, each up to the timeout, and the hour holds one call that runs to the preset's
1800 s and a shorter second, or two that finish under it. On a server that answers one
request at a time the timeout also counts the wait behind other calls, and the assistant
and `memory.ask` share the server, so heavy use of them during a capture can fail it too;
raise `LOOM_EXTRACTION_QUEUE_MAX_ATTEMPTS` if it does. Entity
tagging (`LOOM_ENTITY_EXTRACT_ENABLED`) is off: it would queue behind extraction on a
server that answers one request at a time, and its pass, cut at its deadline, writes
nothing, so search does without entity matches. The other workers that call a model are
not tuned for a local one: observe extraction (off by default), whose pass of up to 10
sessions is cut at 900 s and starts again from the newest session, and conversation
titles and structured profiles, which run once conversation logging or a profile schema
is set up.

For llama.cpp, point `LOOM_LOCAL_LLM_BASE_URL` at its `/v1` root
(`http://host.docker.internal:8080/v1`) and set `LOOM_LLM_MODEL` to the name it serves.
A server run from a checkout reaches the model at `localhost`, the setting's default
(`http://localhost:11434/v1`).

A per-job model whose name starts with `gpt`, `o1`, `o3`, `o4`, `chatgpt` or `claude` goes
to that hosted provider whatever `LOOM_LLM_PROVIDER` says; a local model named that way
(`gpt-oss`) runs locally as `LOOM_LLM_MODEL`, and in a per-job setting only when that
setting names the same model.

- **Reaching the host.** The containers reach the machine as `host.docker.internal`. Docker
  Desktop forwards that to services on loopback; with Docker Engine on Linux, Ollama must
  listen beyond loopback (`OLLAMA_HOST=0.0.0.0`, with port 11434 closed to the network).
  Under the Helm chart with `networkPolicy.enabled`, add the server's port to
  `networkPolicy.extraEgress`.
- **The assistant.** Configure its native provider separately; see [assistant
  setup](../operations/assistant.md). With `LOOM_ASSISTANT_PROVIDER=local` on a server
  you run, its answers cost nothing and need no price reference. Behind an inference
  gateway (a workload token, userinfo in the base URL, a customer header, or a host
  `LOOM_INFERENCE_GATEWAY_HOSTS` lists) the server may bill, so the assistant needs a
  verified price reference in `LOOM_ASSISTANT_PRICE_MODEL`; a missing price refuses model
  calls rather than recording an unknown cost as zero.
- **Thinking.** Every model job but the assistant asks a local server for no reasoning
  (`reasoning_effort: none`) unless `LOOM_LLM_OPENAI_REASONING_EFFORT` pins one. Ollama
  0.12.4 or later, vLLM 0.22.0 or later and llama.cpp's `llama-server` from build b10121
  turn a hybrid model's thinking off for it, and an instruct build, such as the default,
  never thinks. A thinking-only build reasons anyway; Ollama's bare `qwen3:4b`
  (Qwen3-4B-Thinking-2507) is one. On Ollama its JSON-format replies skip the reasoning,
  but every call that asks for no format (memory rerank, `memory.ask` answers) spends
  hundreds to thousands of tokens on it, and Loom reads that reasoning as the answer
  ([how a reply is read](../architecture/llm-architecture.md#protocol)): rerank, cut at
  its cap inside the reasoning, keeps its input order, and a `memory.ask` answer holds
  the reasoning. Use an instruct build or a hybrid one; a
  `LOOM_LLM_OPENAI_REASONING_EFFORT` pin above `none` turns a hybrid model's thinking
  back on.
- **A reply cut in its reasoning.** A reply cut at its cap before any answer, with its
  reasoning in a field of its own or in a block it opened with `<think>`, is sent once
  more with the call's cap plus `LOOM_LLM_HIDDEN_REASONING_RESERVE_MAX` (16,384 tokens by
  default), so on a CPU the call holds one request cut at its cap and a second that can
  run to the request timeout (`LOOM_LLM_REQUEST_TIMEOUT_S`). A 400 to the second that
  names the model's output limit in the words OpenAI's API uses sends the call again
  within that limit. The model's later calls ask for 2,048 tokens of room over their cap
  (that setting, when it is lower), however often a reply is cut; on a server that
  reports reasoning tokens, the room is twice the most a reply spent when that is more,
  up to that setting. A call whose first request already carries the whole setting is
  not sent again when cut. Each Loom process keeps the room it learned (the server, and
  the worker process it starts by default) until that process restarts, and Loom fits no
  request to the model server's context window: on a server that refuses a request whose
  prompt and cap pass its window, a call whose prompt, cap and room pass it is refused,
  and fails or goes to a configured fallback model.
- **A larger model.** With 16 GB of memory or more, `LOOM_LLM_MODEL=qwen3:8b` (a 5.2 GB
  pull, about 10 GB of memory at a 32,768-token window) is the model Loom Lite's Ask AI
  runs, so where the assistant runs on the same Ollama, one loaded model serves both. It
  is a hybrid build, so it needs a server that turns thinking off for
  `reasoning_effort: none`, as above. The assistant sends no
  effort, so the model thinks on the assistant's turns.
- **Quality and speed.** Loom's prompts and thresholds are tuned on hosted models, and no
  published benchmark covers a local one, so treat a small model as a way to try Loom
  with no key or to keep everything on the machine, not as an equal: expect extraction,
  `memory.ask` answers and the assistant's tool use to be weaker, by an amount nobody
  has measured. A small model on a CPU is slow on long prompts such as extraction, so a
  busy capture queue backs up; a GPU, or a larger model on a machine with the memory for
  it, helps. For a team server, a hosted model answers better. Use the
  [evaluation procedure](evaluate.md) to compare named local and hosted candidates on
  your workload.

#### On Loom Lite

Loom Lite writes the same preset into its data directory's `loom.env`. Three things
write it:

| Trigger                                                                                     | In the Python SDK                           | Writes the preset                                                                                                                   |
| ------------------------------------------------------------------------------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| The `--local-llm ollama` option                                                             | `loom.lite.ephemeral(local_llm="ollama")`   | At every start given it, over any LLM `loom.env` chooses                                                                            |
| `LOOM_LOCAL_MODELS=ollama` in Lite's environment                                            | `loom.lite.start(local_llm="ollama")`       | On the first start of a new data directory with no LLM chosen                                                                       |
| A yes to the question a start from a terminal asks when Ollama answers on `localhost:11434` | Not offered: the SDK's Lite has no terminal | On the first start of a new data directory with no LLM chosen, when Lite reads its `loom.env` and its settings load with the preset |

No LLM is chosen while Lite's environment sets no `LOOM_LLM_PROVIDER`, an empty one
included, since the server reads it over the preset's line; neither that environment nor
the settings file it reads (`loom.env`, or the file `LOOM_ENV_FILE` names) sets a non-empty
`LOOM_LLM_PROVIDER`, `LOOM_LLM_MODEL`, `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`; and the
YAML file `LOOM_SETTINGS_FILE` names, if any, sets no provider or model. A key counts as
choosing its provider, but the server Lite starts chooses its provider before it copies the
settings file's keys into its environment, so with a key only in that file it runs the fake
LLM unless an LLM is saved in Models & keys: export the key, or set
`LOOM_LLM_PROVIDER=openai` (or `anthropic`) in that file beside it. The variable's note
says so. The variable and the question wait for a new directory because one Lite has served
can hold an LLM saved in Models & keys, which a start does not read. Once written, the
preset is the choice: later starts with the variable (or `local_llm="ollama"`) keep your
edits to its lines and the model you pulled; the option writes the preset again. `off`, as
the option or the variable, writes nothing and never asks. A start with no terminal (the
user service, the SDK's), in the background of a shell (`&`), ephemeral or with
`--stop-on-stdin-close` is never asked.

When the variable writes nothing, Lite says why and what to run instead (in `lite.log`
for a Lite the SDK starts); the
[Lite architecture page](../architecture/loom-lite.md#process-model) gives when that
note is left out. Where the preset cannot apply:

- With `LOOM_ENV_FILE` naming another file or empty, Lite edits no file: the option, and
  the variable where it would write, print the preset's lines to set in that file or in
  Lite's environment and stop the start with exit 2 (`loom.lite.start()` and
  `loom.lite.ephemeral()` raise `RuntimeError`). Once they are set, start Lite without
  the option. Where the variable would not write, its note names `LOOM_ENV_FILE` and
  the start goes on.
- A `LOOM_LLM_PROVIDER` that Lite's environment sets to a provider other than `local`,
  or to an empty value, wins over `loom.env`: the option stops the start with exit 2
  (`loom.lite.ephemeral()` raises `RuntimeError`), naming the variable to unset, and a
  `LOOM_LLM_MODEL` set beside it. The variable writes nothing, and the start goes on
  with a note naming them. A `LOOM_LLM_MODEL` there without such a provider runs on the
  preset's `local` provider: the option writes the preset and says that the variable
  wins over `loom.env`.
- Where Lite's settings refuse to load with the preset's lines, as under a required
  inference gateway whose `LOOM_INFERENCE_GATEWAY_HOSTS` does not list the preset's
  model server, the option, and the variable where it would write, stop the start with
  exit 2 (`loom.lite.start()` and `loom.lite.ephemeral()` raise `RuntimeError`),
  printing why the settings refuse, and leave `loom.env` as it was. A start from a
  terminal does not ask, and goes on.

On an ephemeral start (`--ephemeral`), the option, or the variable with no LLM chosen,
writes the preset into its new temporary directory: it applies to that run alone and is
removed with the directory.

Lite's server runs on the machine, so its preset sets
`LOOM_LOCAL_LLM_BASE_URL=http://localhost:11434/v1` and adds no
`LOOM_MODEL_ENDPOINT_INSECURE_ALLOWED` line: a model server on loopback may receive
restricted content without one
([model endpoint posture](../architecture/security.md#model-endpoint-posture)), and
Ollama needs no `OLLAMA_HOST`. Each preset key replaces that key's line in `loom.env`;
every other line, keys and comments included, stays as it is. A preset key that Lite's
environment sets to another value wins over `loom.env`, and Lite names it when it writes
the preset. On a directory Lite has served, a configuration saved in Models & keys
wins over `loom.env`, and so does an Admin → Settings override of
`LOOM_LOCAL_LLM_BASE_URL`, `LOOM_EXTRACTION_QUEUE_MAX_BATCHES_PER_PASS` or
`LOOM_EXTRACTION_QUEUE_MAX_ATTEMPTS`, which the directory's store keeps across restarts.
Lite says so when it writes the preset: once Lite runs with the new `loom.env`, choose
**Use environment configuration** in Models & keys and reset each such override in
Admin → Settings.

The user service reads `loom.env` when it starts. With the service running, run Lite
once more with `--local-llm ollama` and `--path` set to the `Data:` directory that
`service status` prints, then the `service restart` subcommand of the command that runs
Lite (`loom lite`, `clickhouse-loom-lite` or `npx @clickhouse/loom-lite`). With the
service stopped, that command writes the preset and starts Lite in the foreground: stop
it with Ctrl-C before `service start`.

Ask AI keeps its own model, `qwen3:8b`, while the model jobs run the default local
model, so Ollama loads two models: about 18 GB of memory together at a 32,768-token
window. `LOOM_LLM_MODEL=qwen3:8b` in `loom.env` runs one model for both (see **A larger
model** above).

### Through an inference gateway

Loom can use an inference gateway that serves the OpenAI Responses API (`openai`), the
Anthropic Messages API (`anthropic`) or Chat Completions (`local`). Select the provider
and a model the gateway serves, then configure its API root and key; a key alone does
not change an explicitly configured fake provider. For general LLM calls, the `openai`
provider uses the Responses API at `<root>/responses`. Use the [`local`
provider](#a-model-server-on-your-machine-no-api-key) for general LLM calls to a gateway
that only serves Chat Completions. It sends no static API key; it authenticates only
with a configured workload token. The [native
assistant](../operations/assistant.md#configuration) has its own provider and model
settings. Its `openai` route uses the Responses API too.

```dotenv
LOOM_LLM_PROVIDER=openai
LOOM_LLM_MODEL=<gateway-model-id>
LOOM_OPENAI_BASE_URL=https://gateway.example/v1   # <root>/responses and <root>/embeddings
LOOM_ANTHROPIC_BASE_URL=https://gateway.example   # Messages: <root>/v1/messages
OPENAI_API_KEY=<the key the gateway issued for Loom>
```

For an Anthropic-format gateway, select `LOOM_LLM_PROVIDER=anthropic`, its model ID
and `ANTHROPIC_API_KEY` instead. Configure embeddings separately using a supported
provider and its model; a chat endpoint does not imply embedding support. A gateway
model ID the price table does not list is
[unpriced](../features/observability/cost-and-usage.md#limits-and-failure-modes). Check
[per-job overrides](#keep-every-llm-job-on-your-chosen-provider) too. Both API roots
above must use an allowed host when the gateway is required, even for an unused provider.
A model call never follows a redirect to another scheme, host or port: a root that
answers one (an `http://` root that is upgraded to `https://`, for one) fails the call with
the redirect's status, so set the root to the address that answers.

Off its default, the Anthropic key is also sent as `Authorization: Bearer`, the
scheme gateways take. With a gateway key, require the gateway, so a wrong root can
never send prompts and the key anywhere else. A token exchange requires it by itself.

```bash
LOOM_INFERENCE_GATEWAY_REQUIRED=true
LOOM_INFERENCE_GATEWAY_HOSTS=gateway.example   # comma-separated; exact names, any case
```

While the gateway is required, model calls and the memory content Loom posts
to classifiers and rerankers go only to the hosts `LOOM_INFERENCE_GATEWAY_HOSTS`
lists. A host matches exactly: no wildcard, and `gateway.example` does not
admit `api.gateway.example` or `gateway.example.attacker.test`; an IP address
matches only if it is listed.

- **At start**, Loom refuses to load with no `LOOM_INFERENCE_GATEWAY_HOSTS`,
  or while `LOOM_OPENAI_BASE_URL`, `LOOM_ANTHROPIC_BASE_URL`,
  `LOOM_EMBEDDING_BASE_URL`, `LOOM_INFERENCE_TOKEN_URL` (and `LOOM_LOCAL_LLM_BASE_URL`
  while `LOOM_LLM_PROVIDER=local`) or an entry of
  `LOOM_RERANK_ENDPOINTS_JSON` names another host, while the embedder is
  Gemini's, or while `LOOM_CODE_SEARCH_RERANK_DEFAULT` or
  `LOOM_KNOWLEDGE_SEARCH_RERANK_DEFAULT` is `builtin:cohere`.
  Both API roots count, the one for a provider you do not use included (their
  defaults are the providers' own APIs): a model named per request may be
  either provider's.
- **At call time**, a model call to any other host is refused before it
  leaves, whatever named it: a model named per request, a
  `LOOM_CODE_SEARCH_VECTOR_MODELS` entry. A redirect to another host is not
  followed, so no call leaves for it. A refused call is not retried, and
  `/v1/health` reports the provider as failing.
- **Namespaces**: `namespace.register` refuses a `classify_endpoint` that is not
  https at the default port of a listed host (422), and one stored before is
  never called: memory.set keeps the caller's type, with a warning in the log.
  `builtin:cohere` is refused as a rerank choice (422), and a namespace that
  stored it reranks with nothing, with a warning in the log. `builtin:local`
  reranks in the server process and is allowed.
- **Dashboard**: saving a model configuration with an endpoint at another host
  (or the Gemini embedder) answers 422, and the model check answers
  `gateway_required`. A stored one that the check refuses is not applied, its
  serving vector settings included, and `/v1/health` reports
  `model_configuration_refused`. The check reads only the embedding, so a refused
  configuration always embeds differently from the settings in force, and the
  vector tables may hold that other space: every data-plane request on that
  server is refused (503 `GATEWAY_REQUIRED`, which neither SDK retries, with no
  `Retry-After`) and the server is not ready, until a configuration the check
  accepts replaces it or it is reset to the environment's. A rolling restart then
  stops at that server: replace the configuration before rolling.
- **Rolling it out:** a previous build ignores both settings, so turn them on
  once every replica runs this one. A deployment that already exchanges a token
  refuses to start on this build until `LOOM_INFERENCE_GATEWAY_HOSTS` lists its
  gateway, and while it embeds with Gemini, names a rerank endpoint at another
  host or defaults code search to `builtin:cohere`; requests naming
  `builtin:cohere` get a 422, and namespaces that stored it or an off-gateway
  `classify_endpoint` stop reranking or classifying until it is changed. Set the
  hosts and move the embedder behind the gateway (`LOOM_EMBEDDING_PROVIDER=compatible`,
  `LOOM_EMBEDDING_BASE_URL` at the gateway) first, or the rollout stops at the
  first upgraded replica.

A gateway that accepts workload identity (RFC 8693 token
exchange) needs no key at all: Loom exchanges its workload's OIDC token there,
renews the answer five minutes before it runs out (halfway, for one living
under ten minutes), and sends it with every call. With no key to infer them
from, name the provider and the models:

```bash
LOOM_INFERENCE_TOKEN_URL=https://gateway.example/oauth/token         # https
LOOM_INFERENCE_GATEWAY_HOSTS=gateway.example                         # every root's host
LOOM_INFERENCE_WORKLOAD_TOKEN_FILE=/var/run/secrets/tokens/gateway   # rotated by the platform
LOOM_INFERENCE_TOKEN_SCOPE="chat embeddings"                         # if the gateway asks for one
LOOM_OPENAI_BASE_URL=https://gateway.example/v1                      # both roots required:
LOOM_ANTHROPIC_BASE_URL=https://gateway.example                      # the token is the gateway's
LOOM_LLM_PROVIDER=openai
LOOM_LLM_MODEL=gpt-6-luna
LOOM_EMBEDDING_MODEL=text-embedding-3-large
```

Loom refuses to start while either provider's root, or the token endpoint,
is at a host `LOOM_INFERENCE_GATEWAY_HOSTS` does not list: a model named per
request may be either provider's, and the gateway's token would go there. In
the dashboard, model changes are checked through the gateway too.

On Kubernetes the token file is a projected service-account token with the
gateway's audience; the gateway must trust the cluster's OIDC issuer and match
Loom's service account (`system:serviceaccount:<namespace>:<name>`), not just
the issuer, since every pod of the cluster can get a token from it.

A gateway that verifies the workload's token itself takes it as the bearer, with no
exchange: set the bearer mode instead of a token endpoint. Loom reads the file at most
once a minute, and again at once when the gateway answers 401, so a rotated token is
picked up without a restart:

```bash
LOOM_INFERENCE_WORKLOAD_TOKEN_MODE=bearer
LOOM_INFERENCE_WORKLOAD_TOKEN_FILE=/var/run/secrets/tokens/gateway   # sent as it is
LOOM_INFERENCE_GATEWAY_HOSTS=gateway.example                         # required, as with the exchange
LOOM_OPENAI_BASE_URL=https://gateway.example/v1
LOOM_ANTHROPIC_BASE_URL=https://gateway.example
LOOM_EMBEDDING_PROVIDER=compatible                                   # embeddings through the gateway too
LOOM_EMBEDDING_BASE_URL=https://gateway.example/v1
```

Name the provider and the models as in the exchange example. The token goes only to the
gateway's hosts: the bearer mode requires the gateway, as the exchange does. A compatible
embedding endpoint given its own `LOOM_EMBEDDING_API_KEY` sends that key instead.

#### Naming the customer on every call

A gateway that meters or budgets per customer reads the customer from a header.
Name the headers, and every chat, embedding, rerank and classify request carries
the org whose data it holds, and the feature that made it:

```bash
LOOM_INFERENCE_CUSTOMER_HEADER=X-Customer-Id   # the org
LOOM_INFERENCE_FEATURE_HEADER=X-Feature        # optional, with the customer header: hyde, memory.search, worker.embedding
LOOM_INFERENCE_SYSTEM_CUSTOMER=loom            # calls that belong to no org
LOOM_INFERENCE_CUSTOMER_REQUIRED=true          # a cell serving several customers: refuse to start without the header
LOOM_INFERENCE_CUSTOMER_FORMAT='cloud:{org}'   # the gateway's customer id for an org; default the org id
LOOM_INFERENCE_FEATURE_MAP_JSON='{"hyde": "search", "*": "memory"}'  # Loom's feature names to the gateway's
```

- A request names the org it addresses, as authorized for its token; a caller
  cannot name an org its token does not reach.
- A background job names the org of the rows it works on, and makes one call
  per org: the embedding worker, `loom reembed` and a model rebuild split their
  batches by org.
- The deployment's own calls (the startup check of the embedder, the
  recalibration worker's fixed pairs, the dashboard's provider check) name
  `LOOM_INFERENCE_SYSTEM_CUSTOMER`.
- The sampled retrieval judge (`LOOM_RETRIEVAL_JUDGE_SAMPLE_RATE`) sends the
  judged org's query and memories, so each judged search adds a call that
  names that org.
- With the customer header set, a model call that names no org is refused
  (`MODEL_CALL_UNATTRIBUTED`) instead of being sent: it is a call path that
  forgot its org, and the gateway would bill it to no one.
- An org id is sent percent-encoded where it needs to be.

An embedding or completion served from Loom's embedding or completion cache
avoids that provider call and is not metered again by the gateway. Serving a
cached `code.ask` answer can still require a query-embedding call. The customer
is checked before these caches, so a path that names none is refused even on a hit.

#### Naming the agent on every call

A gateway that bills or limits each agent reads whom a call is for from headers. Map each
header to a template, and every chat, embedding, rerank and classify request to the gateway
carries it:

```bash
LOOM_INFERENCE_IDENTITY_HEADERS_JSON='{"X-Tenant": "{tenant}", "X-Agent": "{agent}", "X-Actor": "{email}"}'
LOOM_INFERENCE_GATEWAY_HOSTS=gateway.example   # required: identity headers go only to these hosts
LOOM_INFERENCE_TENANT_CLAIM=tenant_id   # the workload trust claim {tenant} names (the default)
```

- The placeholders are `{org}`, `{namespace}`, `{subject}`, `{user_id}`, `{agent}` (the agent
  of a workload trust's token, `sa:<trust>:<agent>`), `{tenant}` (the value that trust requires
  of its `LOOM_INFERENCE_TENANT_CLAIM` claim) and `{email}` (a signed-in person's address).
- A header whose template renders empty is not sent: with bare placeholders, a call with no
  agent behind it (a person's, or the deployment's own) carries no agent header. The headers
  naming `{agent}` or `{tenant}` go together or not at all, so an agent never goes without its
  tenant.
- A call that names no org is refused (`MODEL_CALL_UNATTRIBUTED`) unless it is the deployment's
  own: run `loom` commands that call models with `--org`, and with `--namespace` while the
  headers name the agent (one with no namespace is refused rather than billed to the
  gateway's default agent).
- Background jobs name the identity of the rows they work on: the writer of a memory or of a
  deferred extraction, else the agent whose own namespace the row is in. A job batching rows
  makes one call per identity.
- No other host gets the identity headers: a reranker, a classifier or a provider outside
  `LOOM_INFERENCE_GATEWAY_HOSTS` never learns whom a call is for.
- `LOOM_INFERENCE_IDENTITY_REFUSALS_JSON` lists the answers your gateway gives for one
  identity, each by its status and the exact `code`, `type` or `message` of its error body
  (under `error`). Match by `code` where the gateway gives one. The default matches an
  inference proxy's per-agent codes and the budget refusal of the metering behind it:

  ```json
  {
    "refused": [
      { "status": 429, "code": "budget_exceeded" },
      { "status": 429, "type": "rate_limit_error", "message": "budget exceeded" },
      { "status": 403, "code": "agent_denied" },
      { "status": 400, "code": "identity_incomplete" },
      { "status": 400, "code": "identity_malformed" }
    ],
    "wait": [{ "status": 429, "code": "agent_request_limit" }]
  }
  ```

  The second entry is matched by type and message because the metering's Anthropic-shaped
  answer on `/v1/messages` carries no code.

- Never list an answer the gateway also gives for its own failure: `token_unavailable` (it
  cannot fetch a credential, which a credential-service outage also answers) or
  `identity_missing` (the request named no agent and the gateway has no default, a
  configuration problem). Listed, `/v1/health` would stop seeing the outage or the
  misconfiguration. Deployment-level answers stay provider failures too: `caller_*`,
  `scope_not_granted` (a route the token's scopes do not cover), `route_not_found`,
  `upstream_*`, `misconfigured`, `no_identity`.
- An answer under `refused` makes that request answer 403 `MODEL_CALL_REFUSED`, and one under
  `wait` 503 `MODEL_CALL_DEFERRED` with the gateway's `Retry-After`; a wait of two seconds or
  less is waited out once first, and the call asked again. Nothing retries either answer,
  `/v1/health` does not read them as a provider failure, and background jobs hold that
  identity's calls to the same model, for `LOOM_INFERENCE_REFUSAL_COOLDOWN_SECONDS` (10
  minutes by default) after a refusal and the `Retry-After` after a wait, while other work
  goes on. When the call so answered is the model pick of a `code.search`, the search
  returns its ranking and sets `retrieval_work.pick_failed`; when it is the call that
  writes the cause sentence after a confident pick, the search returns its picks and
  sets `retrieval_work.cause_failed`; a query embedding so answered still fails it. Any
  answer the table does not list is the provider's, as always.
- How each value is found: [identity headers](../architecture/llm-architecture.md#identity-headers).

#### Switching an org's model calls off

An org admin can stop every model call for the org's data, with or without a
gateway, from the dashboard's Guardrails page or over the API:

```bash
curl -s -X POST "$LOOM_BASE_URL/v1/org.set_model_calls" -H "Authorization: Bearer $ORG_ADMIN_TOKEN" \
  -d '{"org":"acme","enabled":false,"reason":"customer turned AI off"}'
```

- While off, no chat, embedding, rerank or classify request is sent for the
  org, and no cached vector or answer is served to it either: the switch is a
  kill switch. A request that needs one is refused (403 `MODEL_CALLS_DISABLED`):
  `memory.set` of a memory that is embedded on write, or in a namespace with a
  classify endpoint, `memory.search`, and `tracker.similar`,
  `tracker.duplicate_check` and `code.bisect_candidates` when they embed, judge
  or rerank, among them. A read by key (`memory.get`) and a delete make no
  model call and answer.
  The local embedder and the local reranker (`builtin:local`) run in-process and
  send nothing, but they are switched off too. A call that names the org is checked
  even when Loom makes it for itself; only its own calls that name no org (the
  startup check, calibration) go on.
- `"enabled": true` switches it back on, and the waiting work runs.
- **A platform admin's lock.** A platform admin can add `"locked": true`: the
  org's own admins can then still switch it off, but switching it back on or
  unlocking it is refused (403, naming who locked it) until a platform admin
  sends `"locked": false`. A platform admin's change that sends no `locked`
  keeps the lock. [`org.model_calls`](../reference/operations/org.md#orgmodel_calls)
  reads the setting, the lock and who set it.
- **Offboarding an org** is manual: a platform admin sends
  `"enabled": false, "locked": true`. The org's cached query vectors expire
  after 30 days. No Loom path switches an org off by itself.
- Every server applies a change within `LOOM_MODEL_CALLS_POLICY_REFRESH_SECONDS`
  (default 10; the process that took it, on its next call). A server that
  cannot read the switch for longer than
  `LOOM_MODEL_CALLS_POLICY_MAX_STALE_SECONDS` (default 60, 15 to 300) makes no
  model call for any org until it can.
- Switch an org off only once every replica runs a build that knows the
  switch: an older one keeps calling models for the org.

What waits, and for how long, while an org is off:

| Work                                                                                                      | While the org is off                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| --------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Memory embeddings (the embedding worker)                                                                  | Not picked: the memories stay, without a vector, and are embedded once the org is back on. Never dropped.                                                                                                                                                                                                                                                                                                                                                        |
| Extraction requests (the extraction queue)                                                                | Stay pending, unclaimed. Once a request has waited `LOOM_MODEL_CALLS_OFF_MAX_WAIT_DAYS` (default 7, 1 to 29) since it was queued and since the org was switched off, it is marked failed with a `memory_drops` record, reason `model_calls_off`. The record is written synchronously first: a request whose record cannot be written stays pending. The limit stays under 30 days because the queue's 30-day TTL would remove the request first, with no record. |
| Entity tagging, profile folds, period digests, conversation titles, reflections, observation distillation | Not selected; done once the org is back on. They are derived from rows that stay, so nothing is dropped.                                                                                                                                                                                                                                                                                                                                                         |
| Projection repairs                                                                                        | Not scanned; retried once the org is back on.                                                                                                                                                                                                                                                                                                                                                                                                                    |
| Pending conflict judgements                                                                               | Not re-judged. One older than the sweep's hour when the org comes back is past the sweep, as a judgement lost in an outage is: the write stands as made.                                                                                                                                                                                                                                                                                                         |
| Code ingest, code summaries, code embedding recovery                                                      | The org's repositories are skipped, so its whole code index, lexical search included, stays as it was. A stub the recovery scan moved past is found by its periodic full scan.                                                                                                                                                                                                                                                                                   |
| Code-link judgements                                                                                      | Left due.                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Tracker embeddings, tracker link scoring                                                                  | The namespace is skipped before its cursor moves.                                                                                                                                                                                                                                                                                                                                                                                                                |
| Retrieval-judge samples                                                                                   | Dropped: a sample is not owed work.                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `loom reembed`                                                                                            | The org's rows are left out, counted (`skipped_switched_off`) and reported; run it again once the org is back on. `--delete-old` keeps the old vectors of every org whose rows it left.                                                                                                                                                                                                                                                                          |
| A model change's rebuild                                                                                  | Completes; the org's rows are staged without a vector and counted in the rebuild's progress (`rows_waiting`). Once the org is back on, memory embeddings, code chunks and code summaries are embedded again by their recovery workers; a row of any other table has no vector until it is written again or a later rebuild covers it.                                                                                                                            |

#### Without a workload token

Where the platform gives Loom no token (a VM, a container host), Loom signs
its own: set an audience instead of the token file, and the gateway trusts Loom
as an issuer.

```bash
LOOM_INFERENCE_TOKEN_URL=https://gateway.example/oauth/token
LOOM_INFERENCE_GATEWAY_HOSTS=gateway.example
LOOM_INFERENCE_TOKEN_AUDIENCE=loom-inference   # what the gateway's entry for Loom names
LOOM_PUBLIC_BASE_URL=https://loom.example      # the issuer is <this>/v1
LOOM_OPENAI_BASE_URL=https://gateway.example/v1
LOOM_ANTHROPIC_BASE_URL=https://gateway.example
LOOM_LLM_PROVIDER=openai
LOOM_LLM_MODEL=gpt-6-luna
LOOM_EMBEDDING_MODEL=text-embedding-3-large
```

Each exchange sends a new token that lives five minutes: issuer
`<LOOM_PUBLIC_BASE_URL>/v1`, subject `loom`, the audience above, signed RS256
with the newest RS256 key of the signing keyring. Create one first with `loom
signing-key rotate --algorithm RS256`, unless `LOOM_JWT_SECRET` is an RSA key,
which signs as RS256 already. That key signs Loom's own tokens too from then
on, which every Loom of the deployment verifies; an HS256 secret is never used,
since the gateway could not verify it. Spend is attributed to that one subject.

The gateway's entry for Loom names that issuer, the audience, subject `loom`,
RS256, and the keys at `<LOOM_PUBLIC_BASE_URL>/v1/.well-known/jwks.json` (OIDC
discovery is at `/v1/.well-known/openid-configuration`). The gateway must be
able to fetch that URL over https; where it cannot reach Loom, publish a copy of
the key set somewhere it can. Each Loom publishes a key at its next keyring
refresh after `rotate` writes it, and the key signs only `--activate-in` later
(300 s by default): rotate with an `--activate-in` longer than the gateway
keeps its copy of the keys, or than copying them takes. A retired key stays
trusted at the gateway until its copy is refreshed. `loom signing-key retire`
refuses to retire the last active RS256 key when `LOOM_INFERENCE_TOKEN_AUDIENCE`
is set in its own environment, so run it with the servers'. Loom (the server
and every `loom` command) refuses these settings without an https
`LOOM_PUBLIC_BASE_URL`, with `LOOM_JWT_AUDIENCE` as the audience, or with an
issuer its own verifier trusts, and its own verifier never accepts a token with
the gateway's audience.

## Apply changes and check the result

**Dashboard changes:** wait for Models & keys to report the active configuration. If a
rebuild is running, follow its progress there; retry or discard a failed job from the
same page.
Do not recreate containers to apply a dashboard change.

### Environment changes on one server

Use this procedure when the environment controls the models. If you saved a setup
in **Models & keys**, change the embedder there. A saved setup overrides the
environment. Selecting **Use environment configuration** records the embedding
settings at the time of the reset. If a later edit prevents startup because those
settings differ, restore the environment used for the reset, recreate the server
and change the model in **Models & keys**.

Both Compose stacks compare the server's environment with a snapshot in ClickHouse.
When the embedding settings differ, `config_drift` makes the server fail its readiness
check and prevents it from taking the workers lease. Extraction waits. If you run
multiple servers, follow [the replica procedure](../operations/replicas.md#configuration-drift).

1. **Recreate the server** to load the edited `.env`. A plain restart reuses the
   container's environment. Keep the volumes and the original `LOOM_JWT_SECRET`.
   For a native server, restart it with the edited environment.

   ```bash
   # Released stack
   docker compose --project-directory "$HOME/.loom" up -d --no-deps --force-recreate loom

   # Or, from the checkout
   docker compose --env-file .env -f compose.yaml -f dev/docker-compose.dev.yml --profile bundled up -d --no-deps --force-recreate loom
   ```

2. **Check what differs.** Start here if the container already reports `config_drift`
   or `workers_lease_absent`. Use your installation directory and port if different.

   ```bash
   curl -sS http://localhost:7777/v1/health | jq '{deployment_config, fake_embedding, fake_llm, providers_degraded, problems}'
   ```

   If you only changed the LLM or rotated a working API key, skip publication and
   re-embedding. Adding a missing embedding key can switch the server from the fake
   embedder to the configured model without drift. If `fake_embedding` changed from
   true to false and there is no drift, skip publication and rebuild the stored
   vectors in step 4.
   If an unexpected setting differs, especially `LOOM_JWT_SECRET`, restore it and
   recreate the container.

   For `coded_width_mismatch`, check which [coded columns](../operations/maintenance.md#re-embed-and-re-extract)
   the report names. Each needs a model that can emit its stored width.

   - For a routed code table, correct its label's `dim` in `LOOM_CODE_VECTOR_TABLES`
     and check the model for that label. The main embedding model can stay as configured.
   - For a column the main model writes, restore the original embedding settings.
     **Settings → Models & keys** can rebuild at another width only when local
     MergeTree tables already hold vectors. An empty installation skips the rebuild,
     and shared or replicated tables with vectors refuse it.

   Recreate the container and check the widths again before publishing.

3. **Publish an intentional embedding change** from inside the recreated server.
   Skip this step if there is no drift. Publish only if the differences match your
   edit. Publication replaces the entire snapshot. The server checks it again on its next
   heartbeat and can then take the workers lease.

   ```bash
   # Released stack
   docker compose --project-directory "$HOME/.loom" exec loom loom deployment publish --yes

   # Or, from the checkout
   docker compose --env-file .env -f compose.yaml -f dev/docker-compose.dev.yml exec loom loom deployment publish --yes
   ```

4. **Check readiness and rebuild stored vectors.** Wait for the readiness probe
   to return HTTP 200 and check that `config_drift` clears. Verify that
   `fake_embedding` is false when you selected a real embedder. Publishing alone
   leaves existing vectors unchanged, even when the model width stays the same.

   ```bash
   curl -fsS http://localhost:7777/v1/health/ready

   # Released stack
   docker compose --project-directory "$HOME/.loom" exec loom loom reembed

   # Or, from the checkout
   docker compose --env-file .env -f compose.yaml -f dev/docker-compose.dev.yml exec loom loom reembed
   ```

   `loom reembed` calls the provider for memory, entity and conversation vectors
   labeled with a different model ID. It can incur charges. Use a distinct model ID
   for a different embedding space. The [tracker worker](../architecture/llm-architecture.md#changing-the-embedder)
   re-embeds tracker items separately. [Rechunk documents](../operations/maintenance.md#re-embed-and-re-extract)
   and [rebuild the code index](../operations/code-index-operations.md) if you use them.

Check health again, save and retrieve a test fact and try an answer to confirm that
your account can call the chosen models.

### Diagnose silent model or provider failures

Read the response body, not just the HTTP status:

```bash
curl -sS "$LOOM_BASE_URL/v1/health" | jq '{status, fake_llm, fake_embedding, providers_degraded, providers, problems}'
```

The HTTP status checks ClickHouse availability; it does not prove model access.
`fake_llm` and `fake_embedding` expose configured fakes or missing-key fallbacks.
They can both be false while a real provider fails: inspect `providers_degraded`, each
provider's `failing` and `last_error`, and the fixes in `problems`.

Provider outcomes are passive, process-local observations of actual calls; polling
health makes no model request. No recorded outcome is not proof of working inference.
A later recorded success clears that provider's failure. The `compatible` embedding
provider does not populate `providers`, so `providers_degraded: false` does not validate
that endpoint. Check its request errors and exercise retrieval.

After checking configuration, use the [end-to-end
smoke](../operations/monitoring.md#smoke-test) with fresh authorized input. For the
search request, use `curl --include` and omit the `jq` pipe so you can read
`X-Trace-Id`. For providers that emit embedding spans, find a successful
[`embed.provider` span](../features/observability/telemetry.md#traces-and-logs) on that
trace for the intended provider and model. A search hit or a successful span alone does
not prove a provider call: Loom may have served the embedding from its cache. Look for a
call indicator such as `langfuse.observation.type=embedding` (an Embedding observation
in Langfuse). For this single-query probe, `loom.embed.cache_misses=1` indicates a miss
in the instrumented embedding cache. If the trace lacks evidence of a provider call,
leave the call unverified.

The `compatible` adapter does not emit `embed.provider`. Instead, check the endpoint's
request logs for a successful embedding request for the configured model during the
fresh probe. Use an isolated probe window so you can distinguish its request from
other traffic without logging the input. If you cannot attribute an endpoint request
to the probe, leave the call unverified.

The `local` embedder makes no provider call and emits no `embed.provider` span. Check
that `/v1/health` reports `fake_embedding: false` and that a search for a known test
memory returns it.

To check the LLM, use [repository Q&A](../guides/repository-questions.md) on a readable
indexed namespace with `synthesize: true` and `no_cache: true`. When
`LOOM_READS_LLM_FREE=true`, this request returns HTTP 409 `READS_LLM_FREE` without
synthesis. A spend cap can skip synthesis while retrieval still returns results. An
abstention can also skip synthesis. The probe bypasses answer cache reads, but Loom can
still store an eligible answer. Use a separate indexed test namespace if the probe must
not affect shared cache entries. Use the response's `X-Trace-Id` to find a successful
[generation span](../features/observability/telemetry.md#traces-and-logs) for the
intended provider and model with `loom.llm.stage=code_answer`. A request span alone does
not prove the model ran, and a successful call before synthesis verifies provider access
only. Without a successful synthesis span, leave answer synthesis unverified.

For a memory-only installation, call
[`memory.ask`](../reference/operations/memory.md#memoryask) with a fresh question about
a known test memory in an authorized namespace. Set `namespace_scope: "this"`,
`allow_synthesis: true`, `reinforce: false`, `knowledge: false`, `precedents: false` and
`llm_cache: false`. On the response's `X-Trace-Id`, look for a successful non-fake
generation span for the intended provider and model with `loom.llm.stage` set to
`ask_synthesize`, `ask_synthesize_cheap`, `ask_synthesize_mid`, `ask_synthesize_strong`
or `ask_synthesize_deep`. `LOOM_READS_LLM_FREE=true` refuses the request with HTTP 409.
A spend cap can return `source: retrieval_only` with `abstain_reason: budget_capped`,
and insufficient evidence can skip synthesis. A retrieval hit or a helper model call
does not verify synthesis. Without the matching span, leave the call unverified.

These probes make model calls and can incur charges. For a stored memory missing from
search, also check the embedding backlog described in the smoke guide.
